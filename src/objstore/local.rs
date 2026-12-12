//! `LocalFsStore`: armazenamento em diretório local.
//!
//! - Chaves são validadas (sem `..`, caminhos absolutos, `\`, `:`, segmentos ocultos), logo
//!   nenhum caminho escapa da raiz. Links simbólicos são ignorados nas listagens.
//! - Escrita: arquivo temporário em `<raiz>/.tmp`, `fsync`, `rename` atômico e `fsync` do
//!   diretório (best effort). Leitores nunca veem escrita parcial.
//! - Escritas são serializadas por um `Mutex` interno (atomicidade das operações condicionais
//!   entre threads do mesmo processo; não há garantia entre processos).
//! - O etag é calculado lendo o conteúdo (`head`/`list` custam O(tamanho)).

use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard};

use super::error::{ObjStoreError, Result};
use super::types::{
    check_part_number, content_etag, format_upload_id, parse_upload_id, range_bounds,
    validate_completion, validate_key, validate_prefix, CompletedPart, ListPage, ObjectMeta,
    StoreLimits,
};
use super::ObjectStore;

const TMP_DIR: &str = ".tmp";
const MP_DIR: &str = ".multipart";

static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Armazenamento de objetos em um diretório do sistema de arquivos.
#[derive(Debug)]
pub struct LocalFsStore {
    root: PathBuf,
    limits: StoreLimits,
    write_lock: Mutex<()>,
    next_upload: AtomicU64,
}

fn sync_dir(dir: &Path) {
    if let Ok(f) = File::open(dir) {
        let _ = f.sync_all();
    }
}

fn is_missing(e: &std::io::Error) -> bool {
    matches!(
        e.kind(),
        std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
    )
}

impl LocalFsStore {
    /// Abre (criando se preciso) um armazenamento na raiz dada, com limites padrão.
    pub fn open(root: impl AsRef<Path>) -> Result<Self> {
        Self::open_with_limits(root, StoreLimits::default())
    }

    /// Abre com limites customizados (validados).
    pub fn open_with_limits(root: impl AsRef<Path>, limits: StoreLimits) -> Result<Self> {
        limits.validate()?;
        let root = root.as_ref().to_path_buf();
        fs::create_dir_all(root.join(TMP_DIR))?;
        fs::create_dir_all(root.join(MP_DIR))?;
        let mut next = 0u64;
        for ent in fs::read_dir(root.join(MP_DIR))? {
            let ent = ent?;
            if let Some(n) = ent.file_name().to_str().and_then(parse_upload_id) {
                next = next.max(n.saturating_add(1));
            }
        }
        Ok(Self {
            root,
            limits,
            write_lock: Mutex::new(()),
            next_upload: AtomicU64::new(next),
        })
    }

    /// Diretório raiz.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Limites em vigor.
    pub fn limits(&self) -> &StoreLimits {
        &self.limits
    }

    /// Remove temporários órfãos de escritas interrompidas. Chame apenas sem escritores ativos.
    pub fn cleanup_tmp(&self) -> Result<usize> {
        let _g = self.lock();
        let mut n = 0;
        for ent in fs::read_dir(self.root.join(TMP_DIR))? {
            let ent = ent?;
            if ent.file_type()?.is_file() {
                fs::remove_file(ent.path())?;
                n += 1;
            }
        }
        Ok(n)
    }

    /// Número de uploads multiparte em andamento.
    pub fn pending_uploads(&self) -> Result<usize> {
        let mut n = 0;
        for ent in fs::read_dir(self.root.join(MP_DIR))? {
            ent?;
            n += 1;
        }
        Ok(n)
    }

    fn lock(&self) -> MutexGuard<'_, ()> {
        self.write_lock.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn path_for(&self, key: &str) -> Result<PathBuf> {
        validate_key(key, self.limits.max_key_len)?;
        let mut p = self.root.clone();
        for seg in key.split('/') {
            p.push(seg);
        }
        Ok(p)
    }

    fn check_size(&self, size: u64) -> Result<()> {
        if size > self.limits.max_object_size {
            return Err(ObjStoreError::TooLarge {
                size,
                max: self.limits.max_object_size,
            });
        }
        Ok(())
    }

    fn write_atomic(&self, dest: &Path, data: &[u8]) -> Result<()> {
        let mut cur = dest.parent();
        while let Some(p) = cur {
            if p == self.root {
                break;
            }
            if p.is_file() {
                return Err(ObjStoreError::InvalidKey(
                    "conflito com objeto existente em um prefixo".into(),
                ));
            }
            cur = p.parent();
        }
        if dest.is_dir() {
            return Err(ObjStoreError::InvalidKey(
                "a chave é prefixo de outros objetos".into(),
            ));
        }
        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent)?;
        }
        let tmp_dir = self.root.join(TMP_DIR);
        let mut attempt = 0;
        let (tmp, mut file) = loop {
            let n = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
            let p = tmp_dir.join(format!("w-{n}.tmp"));
            match OpenOptions::new().write(true).create_new(true).open(&p) {
                Ok(f) => break (p, f),
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists && attempt < 8 => {
                    attempt += 1;
                }
                Err(e) => return Err(e.into()),
            }
        };
        let wrote = file.write_all(data).and_then(|_| file.sync_all());
        drop(file);
        if let Err(e) = wrote {
            let _ = fs::remove_file(&tmp);
            return Err(e.into());
        }
        if let Err(e) = fs::rename(&tmp, dest) {
            let _ = fs::remove_file(&tmp);
            return Err(e.into());
        }
        if let Some(parent) = dest.parent() {
            sync_dir(parent);
        }
        Ok(())
    }

    fn stat(&self, key: &str, path: &Path) -> Result<fs::Metadata> {
        match fs::metadata(path) {
            Ok(m) if m.is_file() => Ok(m),
            Ok(_) => Err(ObjStoreError::NotFound(key.to_string())),
            Err(e) if is_missing(&e) => Err(ObjStoreError::NotFound(key.to_string())),
            Err(e) => Err(e.into()),
        }
    }

    fn read_obj(&self, key: &str) -> Result<Vec<u8>> {
        let path = self.path_for(key)?;
        let m = self.stat(key, &path)?;
        self.check_size(m.len())?;
        let data = match fs::read(&path) {
            Ok(d) => d,
            Err(e) if is_missing(&e) => return Err(ObjStoreError::NotFound(key.to_string())),
            Err(e) => return Err(e.into()),
        };
        self.check_size(data.len() as u64)?;
        Ok(data)
    }

    fn meta_of(key: &str, data: &[u8]) -> ObjectMeta {
        ObjectMeta {
            key: key.to_string(),
            size: data.len() as u64,
            etag: content_etag(data),
        }
    }

    fn collect_keys(&self, prefix: &str) -> Result<Vec<String>> {
        let mut out = Vec::new();
        let mut stack = vec![(self.root.clone(), String::new())];
        while let Some((dir, rel)) = stack.pop() {
            let rd = match fs::read_dir(&dir) {
                Ok(r) => r,
                Err(e) if is_missing(&e) => continue,
                Err(e) => return Err(e.into()),
            };
            for ent in rd {
                let ent = ent?;
                let Ok(name) = ent.file_name().into_string() else {
                    continue;
                };
                if name.starts_with('.') {
                    continue;
                }
                let key = if rel.is_empty() {
                    name
                } else {
                    format!("{rel}/{name}")
                };
                let ft = ent.file_type()?;
                if ft.is_dir() {
                    let dp = format!("{key}/");
                    if dp.starts_with(prefix) || prefix.starts_with(&dp) {
                        stack.push((ent.path(), key));
                    }
                } else if ft.is_file() && key.starts_with(prefix) {
                    if out.len() >= self.limits.max_list_scan {
                        return Err(ObjStoreError::LimitExceeded(
                            "varredura de listagem acima de max_list_scan".into(),
                        ));
                    }
                    out.push(key);
                }
            }
        }
        out.sort();
        Ok(out)
    }

    fn upload_dir(&self, key: &str, upload_id: &str) -> Result<PathBuf> {
        let no = || ObjStoreError::NoSuchUpload(upload_id.to_string());
        let n = parse_upload_id(upload_id).ok_or_else(no)?;
        let dir = self.root.join(MP_DIR).join(format_upload_id(n));
        match fs::read_to_string(dir.join("key")) {
            Ok(k) if k == key => Ok(dir),
            Ok(_) => Err(no()),
            Err(e) if is_missing(&e) => Err(no()),
            Err(e) => Err(e.into()),
        }
    }

    fn prune_empty_parents(&self, path: &Path) {
        let mut cur = path.parent();
        while let Some(p) = cur {
            if p == self.root || fs::remove_dir(p).is_err() {
                break;
            }
            cur = p.parent();
        }
    }
}

impl ObjectStore for LocalFsStore {
    fn put(&self, key: &str, data: &[u8]) -> Result<ObjectMeta> {
        let path = self.path_for(key)?;
        self.check_size(data.len() as u64)?;
        let _g = self.lock();
        self.write_atomic(&path, data)?;
        Ok(Self::meta_of(key, data))
    }

    fn get(&self, key: &str) -> Result<Vec<u8>> {
        self.read_obj(key)
    }

    fn get_range(&self, key: &str, start: u64, len: u64) -> Result<Vec<u8>> {
        let path = self.path_for(key)?;
        let m = self.stat(key, &path)?;
        let (s, e) = range_bounds(start, len, m.len())?;
        let n = e - s;
        self.check_size(n)?;
        let mut f = match File::open(&path) {
            Ok(f) => f,
            Err(e) if is_missing(&e) => return Err(ObjStoreError::NotFound(key.to_string())),
            Err(e) => return Err(e.into()),
        };
        f.seek(SeekFrom::Start(s))?;
        let mut buf = vec![0u8; n as usize];
        f.read_exact(&mut buf)?;
        Ok(buf)
    }

    fn head(&self, key: &str) -> Result<ObjectMeta> {
        let data = self.read_obj(key)?;
        Ok(Self::meta_of(key, &data))
    }

    fn list(&self, prefix: &str, token: Option<&str>, limit: usize) -> Result<ListPage> {
        validate_prefix(prefix, self.limits.max_key_len)?;
        let limit = limit.clamp(1, self.limits.max_list_page);
        let keys = self.collect_keys(prefix)?;
        let from = token.map_or(0, |t| keys.partition_point(|k| k.as_str() <= t));
        let mut entries = Vec::new();
        let mut more = false;
        for k in &keys[from..] {
            if entries.len() == limit {
                more = true;
                break;
            }
            match self.read_obj(k) {
                Ok(d) => entries.push(Self::meta_of(k, &d)),
                Err(e) if e.is_not_found() => {}
                Err(e) => return Err(e),
            }
        }
        let next_token = if more {
            entries.last().map(|m| m.key.clone())
        } else {
            None
        };
        Ok(ListPage {
            entries,
            next_token,
        })
    }

    fn delete(&self, key: &str) -> Result<bool> {
        let path = self.path_for(key)?;
        let _g = self.lock();
        if self.stat(key, &path).is_err() {
            return Ok(false);
        }
        match fs::remove_file(&path) {
            Ok(()) => {
                self.prune_empty_parents(&path);
                Ok(true)
            }
            Err(e) if is_missing(&e) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    fn put_if_match(&self, key: &str, data: &[u8], expected_etag: &str) -> Result<ObjectMeta> {
        let path = self.path_for(key)?;
        self.check_size(data.len() as u64)?;
        let _g = self.lock();
        let current = self.read_obj(key)?;
        if content_etag(&current) != expected_etag {
            return Err(ObjStoreError::PreconditionFailed(key.to_string()));
        }
        self.write_atomic(&path, data)?;
        Ok(Self::meta_of(key, data))
    }

    fn put_if_absent(&self, key: &str, data: &[u8]) -> Result<ObjectMeta> {
        let path = self.path_for(key)?;
        self.check_size(data.len() as u64)?;
        let _g = self.lock();
        if self.stat(key, &path).is_ok() {
            return Err(ObjStoreError::PreconditionFailed(key.to_string()));
        }
        self.write_atomic(&path, data)?;
        Ok(Self::meta_of(key, data))
    }

    fn create_multipart(&self, key: &str) -> Result<String> {
        validate_key(key, self.limits.max_key_len)?;
        let _g = self.lock();
        if self.pending_uploads()? >= self.limits.max_uploads {
            return Err(ObjStoreError::LimitExceeded(format!(
                "uploads simultâneos acima de {}",
                self.limits.max_uploads
            )));
        }
        let n = self.next_upload.fetch_add(1, Ordering::Relaxed);
        let id = format_upload_id(n);
        let dir = self.root.join(MP_DIR).join(&id);
        fs::create_dir(&dir)?;
        if let Err(e) = self.write_atomic(&dir.join("key"), key.as_bytes()) {
            let _ = fs::remove_dir_all(&dir);
            return Err(e);
        }
        Ok(id)
    }

    fn upload_part(
        &self,
        key: &str,
        upload_id: &str,
        part_number: u32,
        data: &[u8],
    ) -> Result<String> {
        validate_key(key, self.limits.max_key_len)?;
        check_part_number(part_number, &self.limits)?;
        let size = data.len() as u64;
        if size > self.limits.max_part_size {
            return Err(ObjStoreError::TooLarge {
                size,
                max: self.limits.max_part_size,
            });
        }
        let _g = self.lock();
        let dir = self.upload_dir(key, upload_id)?;
        self.write_atomic(&dir.join(format!("part-{part_number}")), data)?;
        Ok(content_etag(data))
    }

    fn complete_multipart(
        &self,
        key: &str,
        upload_id: &str,
        parts: &[CompletedPart],
    ) -> Result<ObjectMeta> {
        let path = self.path_for(key)?;
        validate_completion(parts, &self.limits)?;
        let _g = self.lock();
        let dir = self.upload_dir(key, upload_id)?;
        let mut buf: Vec<u8> = Vec::new();
        for p in parts {
            let data = match fs::read(dir.join(format!("part-{}", p.part_number))) {
                Ok(d) => d,
                Err(e) if is_missing(&e) => {
                    return Err(ObjStoreError::InvalidPart(format!(
                        "parte {} ausente",
                        p.part_number
                    )))
                }
                Err(e) => return Err(e.into()),
            };
            if content_etag(&data) != p.etag {
                return Err(ObjStoreError::InvalidPart(format!(
                    "etag da parte {} não confere",
                    p.part_number
                )));
            }
            self.check_size((buf.len() as u64).saturating_add(data.len() as u64))?;
            buf.extend_from_slice(&data);
        }
        self.write_atomic(&path, &buf)?;
        let _ = fs::remove_dir_all(&dir);
        Ok(Self::meta_of(key, &buf))
    }

    fn abort_multipart(&self, key: &str, upload_id: &str) -> Result<()> {
        validate_key(key, self.limits.max_key_len)?;
        let _g = self.lock();
        let dir = self.upload_dir(key, upload_id)?;
        fs::remove_dir_all(&dir)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store() -> (tempfile::TempDir, LocalFsStore) {
        let d = tempfile::tempdir().unwrap();
        let s = LocalFsStore::open_with_limits(
            d.path().join("root"),
            StoreLimits {
                max_object_size: 32,
                max_part_size: 8,
                max_parts: 4,
                max_uploads: 2,
                max_list_page: 3,
                ..StoreLimits::default()
            },
        )
        .unwrap();
        (d, s)
    }

    #[test]
    fn roundtrip_and_overwrite() {
        let (_d, s) = store();
        let m = s.put("a/b/c", b"hello").unwrap();
        assert_eq!(s.get("a/b/c").unwrap(), b"hello");
        assert_eq!(s.head("a/b/c").unwrap(), m);
        s.put("a/b/c", b"bye").unwrap();
        assert_eq!(s.get("a/b/c").unwrap(), b"bye");
        assert!(s.get("nope").unwrap_err().is_not_found());
        assert!(s.get("a/b").unwrap_err().is_not_found());
        s.put("empty", b"").unwrap();
        assert_eq!(s.get("empty").unwrap(), b"");
        // nenhum temporário sobra
        assert_eq!(fs::read_dir(s.root().join(TMP_DIR)).unwrap().count(), 0);
    }

    #[test]
    fn traversal_keys_rejected_and_nothing_escapes() {
        let (d, s) = store();
        for k in [
            "../evil",
            "a/../../evil",
            "/abs",
            "a\\..\\evil",
            ".tmp/x",
            "C:/evil",
            "a//b",
        ] {
            assert!(
                matches!(s.put(k, b"x"), Err(ObjStoreError::InvalidKey(_))),
                "{k}"
            );
            assert!(s.get(k).is_err());
            assert!(s.delete(k).is_err());
        }
        assert!(!d.path().join("evil").exists());
        assert!(s.list("../", None, 5).is_err());
        assert!(s.create_multipart("../x").is_err());
    }

    #[test]
    fn prefix_conflicts_are_errors() {
        let (_d, s) = store();
        s.put("a/b", b"1").unwrap();
        assert!(matches!(
            s.put("a", b"2"),
            Err(ObjStoreError::InvalidKey(_))
        ));
        assert!(matches!(
            s.put("a/b/c", b"2"),
            Err(ObjStoreError::InvalidKey(_))
        ));
        assert_eq!(s.get("a/b").unwrap(), b"1");
    }

    #[test]
    fn range_reads() {
        let (_d, s) = store();
        s.put("k", b"0123456789").unwrap();
        assert_eq!(s.get_range("k", 2, 3).unwrap(), b"234");
        assert_eq!(s.get_range("k", 8, 100).unwrap(), b"89");
        assert_eq!(s.get_range("k", 10, 1).unwrap(), b"");
        assert!(matches!(
            s.get_range("k", 11, 1),
            Err(ObjStoreError::InvalidRange(_))
        ));
        assert!(s.get_range("zz", 0, 1).unwrap_err().is_not_found());
    }

    #[test]
    fn delete_prunes_directories() {
        let (_d, s) = store();
        s.put("x/y/z", b"1").unwrap();
        assert!(s.delete("x/y/z").unwrap());
        assert!(!s.delete("x/y/z").unwrap());
        assert!(!s.root().join("x").exists());
        s.put("x/keep", b"1").unwrap();
        s.put("x/y/z", b"1").unwrap();
        s.delete("x/y/z").unwrap();
        assert!(s.root().join("x").exists());
    }

    #[test]
    fn list_pagination_nested() {
        let (_d, s) = store();
        for k in ["a/1", "a/2", "a/sub/3", "a/4", "b/1", "a0"] {
            s.put(k, b"x").unwrap();
        }
        let p1 = s.list("a/", None, 10).unwrap();
        let keys: Vec<_> = p1.entries.iter().map(|e| e.key.as_str()).collect();
        assert_eq!(keys, ["a/1", "a/2", "a/4"]);
        assert_eq!(p1.next_token.as_deref(), Some("a/4"));
        let p2 = s.list("a/", p1.next_token.as_deref(), 10).unwrap();
        assert_eq!(p2.entries.len(), 1);
        assert_eq!(p2.entries[0].key, "a/sub/3");
        assert!(p2.next_token.is_none());
        let all: Vec<_> = s
            .list("", None, 3)
            .unwrap()
            .entries
            .into_iter()
            .map(|e| e.key)
            .collect();
        assert_eq!(all, ["a/1", "a/2", "a/4"]);
        assert_eq!(s.list("a", None, 10).unwrap().entries.len(), 3);
        assert!(s.list("zz", None, 5).unwrap().entries.is_empty());
        // ocultos e internos nunca aparecem
        assert!(s.list(".", None, 5).is_err());
    }

    #[test]
    fn conditional_writes() {
        let (_d, s) = store();
        let m = s.put_if_absent("k", b"v1").unwrap();
        assert!(s
            .put_if_absent("k", b"v2")
            .unwrap_err()
            .is_precondition_failed());
        assert!(s
            .put_if_match("no", b"x", &m.etag)
            .unwrap_err()
            .is_not_found());
        assert!(s
            .put_if_match("k", b"x", "bad")
            .unwrap_err()
            .is_precondition_failed());
        s.put_if_match("k", b"v2", &m.etag).unwrap();
        assert_eq!(s.get("k").unwrap(), b"v2");
        assert!(s.put_if_match("k", b"v3", &m.etag).is_err());
    }

    #[test]
    fn size_caps() {
        let (_d, s) = store();
        assert!(matches!(
            s.put("k", &[0u8; 33]),
            Err(ObjStoreError::TooLarge { size: 33, max: 32 })
        ));
        assert!(s.put_if_absent("k", &[0u8; 33]).is_err());
        assert!(s.get("k").unwrap_err().is_not_found());
        s.put("k", &[0u8; 32]).unwrap();
    }

    #[test]
    fn multipart_flow_and_errors() {
        let (_d, s) = store();
        let id = s.create_multipart("big/obj").unwrap();
        let e2 = s.upload_part("big/obj", &id, 2, b"world").unwrap();
        let e1 = s.upload_part("big/obj", &id, 1, b"hello ").unwrap();
        assert!(s.upload_part("big/obj", &id, 5, b"x").is_err());
        assert!(s.upload_part("big/obj", &id, 1, &[0u8; 9]).is_err());
        assert!(s.upload_part("other", &id, 1, b"x").is_err());
        assert!(s.upload_part("big/obj", "../..", 1, b"x").is_err());
        let bad = [CompletedPart {
            part_number: 1,
            etag: "zz".into(),
        }];
        assert!(s.complete_multipart("big/obj", &id, &bad).is_err());
        let parts = [
            CompletedPart {
                part_number: 1,
                etag: e1,
            },
            CompletedPart {
                part_number: 2,
                etag: e2,
            },
        ];
        let m = s.complete_multipart("big/obj", &id, &parts).unwrap();
        assert_eq!(m.size, 11);
        assert_eq!(s.get("big/obj").unwrap(), b"hello world");
        assert_eq!(s.pending_uploads().unwrap(), 0);
        assert!(s.complete_multipart("big/obj", &id, &parts).is_err());
    }

    #[test]
    fn multipart_abort_cap_and_reopen() {
        let (d, s) = store();
        let a = s.create_multipart("a").unwrap();
        let b = s.create_multipart("b").unwrap();
        assert!(matches!(
            s.create_multipart("c"),
            Err(ObjStoreError::LimitExceeded(_))
        ));
        s.abort_multipart("a", &a).unwrap();
        assert!(s.abort_multipart("a", &a).is_err());
        drop(s);
        let s2 = LocalFsStore::open(d.path().join("root")).unwrap();
        let c = s2.create_multipart("c").unwrap();
        assert_ne!(c, b);
        assert_ne!(c, a);
        assert_eq!(s2.pending_uploads().unwrap(), 2);
    }

    #[test]
    fn persistence_and_tmp_cleanup() {
        let (d, s) = store();
        s.put("p/q", b"data").unwrap();
        fs::write(s.root().join(TMP_DIR).join("w-stale.tmp"), b"junk").unwrap();
        assert_eq!(s.cleanup_tmp().unwrap(), 1);
        drop(s);
        let s2 = LocalFsStore::open(d.path().join("root")).unwrap();
        assert_eq!(s2.get("p/q").unwrap(), b"data");
        assert!(s2.list("", None, 10).unwrap().entries.len() == 1);
    }

    #[test]
    fn invalid_limits_rejected() {
        let d = tempfile::tempdir().unwrap();
        let r = LocalFsStore::open_with_limits(
            d.path(),
            StoreLimits {
                max_parts: 0,
                ..StoreLimits::default()
            },
        );
        assert!(matches!(r, Err(ObjStoreError::InvalidConfig(_))));
    }
}
