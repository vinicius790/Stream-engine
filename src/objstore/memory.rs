//! `MemoryStore`: armazenamento em memória com injeção determinística de falhas.
//!
//! As falhas são regras ([`FaultRule`]) consumidas em ordem de chamada: cada regra ignora as
//! primeiras `skip` operações que casam e dispara nas `times` seguintes. Não há aleatoriedade.

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::{Mutex, MutexGuard};

use super::error::{ObjStoreError, Result};
use super::types::{
    check_part_number, content_etag, format_upload_id, parse_upload_id, range_bounds,
    validate_completion, validate_key, validate_prefix, CompletedPart, ListPage, ObjectMeta,
    StoreLimits,
};
use super::ObjectStore;

/// Operação alvo de uma regra de falha.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FaultOp {
    /// Qualquer operação.
    Any,
    /// `put`.
    Put,
    /// `get`.
    Get,
    /// `get_range`.
    GetRange,
    /// `head`.
    Head,
    /// `list`.
    List,
    /// `delete`.
    Delete,
    /// `put_if_match` e `put_if_absent`.
    Conditional,
    /// `create_multipart`.
    CreateMultipart,
    /// `upload_part`.
    UploadPart,
    /// `complete_multipart`.
    CompleteMultipart,
    /// `abort_multipart`.
    AbortMultipart,
}

/// Tipo de falha injetada.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FaultKind {
    /// Devolve erro sem aplicar a operação.
    FailBefore,
    /// Aplica a operação mas devolve erro (resultado ambíguo, como um timeout após o commit).
    FailAfter,
    /// Em `get`/`get_range`, devolve os dados com o primeiro byte alterado.
    CorruptRead,
}

/// Regra de falha determinística.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FaultRule {
    /// Operação alvo.
    pub op: FaultOp,
    /// Só casa com chaves (ou prefixos, em `list`) que começam com este texto.
    pub key_prefix: String,
    /// Quantas operações casadas ignorar antes de disparar.
    pub skip: u64,
    /// Quantas vezes disparar (a regra some ao esgotar).
    pub times: u64,
    /// Tipo de falha.
    pub kind: FaultKind,
}

impl FaultRule {
    /// Regra que dispara uma vez na próxima operação `op`.
    pub fn new(op: FaultOp, kind: FaultKind) -> Self {
        Self {
            op,
            key_prefix: String::new(),
            skip: 0,
            times: 1,
            kind,
        }
    }

    /// Restringe a chaves com o prefixo dado.
    pub fn with_prefix(mut self, prefix: &str) -> Self {
        self.key_prefix = prefix.to_string();
        self
    }

    /// Ignora as primeiras `skip` operações casadas.
    pub fn with_skip(mut self, skip: u64) -> Self {
        self.skip = skip;
        self
    }

    /// Dispara `times` vezes.
    pub fn with_times(mut self, times: u64) -> Self {
        self.times = times;
        self
    }
}

#[derive(Debug)]
struct Stored {
    data: Vec<u8>,
    etag: String,
}

#[derive(Debug)]
struct Upload {
    key: String,
    parts: BTreeMap<u32, (String, Vec<u8>)>,
}

fn upload_bytes(u: &Upload) -> u64 {
    u.parts
        .values()
        .fold(0u64, |acc, (_, d)| acc.saturating_add(d.len() as u64))
}

#[derive(Debug, Default)]
struct Inner {
    objects: BTreeMap<String, Stored>,
    uploads: BTreeMap<u64, Upload>,
    next_upload: u64,
    total_bytes: u64,
    faults: Vec<FaultRule>,
    fired: u64,
}

impl Inner {
    fn take_fault(&mut self, op: FaultOp, key: &str) -> Option<FaultKind> {
        let mut hit = None;
        for r in self.faults.iter_mut() {
            if r.times == 0
                || !(r.op == FaultOp::Any || r.op == op)
                || !key.starts_with(&r.key_prefix)
            {
                continue;
            }
            if r.skip > 0 {
                r.skip -= 1;
                continue;
            }
            r.times -= 1;
            hit = Some(r.kind);
            break;
        }
        self.faults.retain(|r| r.times > 0);
        if hit.is_some() {
            self.fired = self.fired.saturating_add(1);
        }
        hit
    }

    fn adjust(&mut self, add: u64, sub: u64, max: u64) -> Result<()> {
        let base = self.total_bytes.saturating_sub(sub);
        let new = base
            .checked_add(add)
            .ok_or_else(|| ObjStoreError::LimitExceeded("overflow de bytes totais".into()))?;
        if new > max {
            return Err(ObjStoreError::LimitExceeded(format!(
                "bytes totais {new} excedem o limite {max}"
            )));
        }
        self.total_bytes = new;
        Ok(())
    }

    fn put_obj(
        &mut self,
        key: &str,
        data: &[u8],
        limits: &StoreLimits,
        extra_sub: u64,
    ) -> Result<ObjectMeta> {
        let size = data.len() as u64;
        if size > limits.max_object_size {
            return Err(ObjStoreError::TooLarge {
                size,
                max: limits.max_object_size,
            });
        }
        let old = self.objects.get(key).map_or(0, |o| o.data.len() as u64);
        self.adjust(size, old.saturating_add(extra_sub), limits.max_total_bytes)?;
        let etag = content_etag(data);
        self.objects.insert(
            key.to_string(),
            Stored {
                data: data.to_vec(),
                etag: etag.clone(),
            },
        );
        Ok(ObjectMeta {
            key: key.to_string(),
            size,
            etag,
        })
    }

    fn upload_for(&self, key: &str, upload_id: &str) -> Result<(u64, &Upload)> {
        let no = || ObjStoreError::NoSuchUpload(upload_id.to_string());
        let id = parse_upload_id(upload_id).ok_or_else(no)?;
        let up = self
            .uploads
            .get(&id)
            .filter(|u| u.key == key)
            .ok_or_else(no)?;
        Ok((id, up))
    }
}

/// Armazenamento de objetos em memória, com limites e falhas injetáveis.
///
/// Thread-safe (um `Mutex` interno). Toda operação é atômica.
#[derive(Debug, Default)]
pub struct MemoryStore {
    inner: Mutex<Inner>,
    limits: StoreLimits,
}

impl MemoryStore {
    /// Cria um armazenamento com os limites padrão.
    pub fn new() -> Self {
        Self::default()
    }

    /// Cria um armazenamento com limites customizados (validados).
    pub fn with_limits(limits: StoreLimits) -> Result<Self> {
        limits.validate()?;
        Ok(Self {
            inner: Mutex::new(Inner::default()),
            limits,
        })
    }

    /// Limites em vigor.
    pub fn limits(&self) -> &StoreLimits {
        &self.limits
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Registra uma regra de falha.
    pub fn inject(&self, rule: FaultRule) {
        self.lock().faults.push(rule);
    }

    /// Remove todas as regras pendentes.
    pub fn clear_faults(&self) {
        self.lock().faults.clear();
    }

    /// Quantas falhas já foram disparadas.
    pub fn faults_fired(&self) -> u64 {
        self.lock().fired
    }

    /// Número de objetos armazenados.
    pub fn object_count(&self) -> usize {
        self.lock().objects.len()
    }

    /// Bytes retidos (objetos + partes pendentes).
    pub fn total_bytes(&self) -> u64 {
        self.lock().total_bytes
    }

    /// Uploads multiparte em andamento.
    pub fn pending_uploads(&self) -> usize {
        self.lock().uploads.len()
    }

    fn key_ok(&self, key: &str) -> Result<()> {
        validate_key(key, self.limits.max_key_len)
    }

    fn exec<T>(
        &self,
        op: FaultOp,
        key: &str,
        f: impl FnOnce(&mut Inner) -> Result<T>,
        corrupt: impl FnOnce(&mut T),
    ) -> Result<T> {
        let mut g = self.lock();
        let fault = g.take_fault(op, key);
        if fault == Some(FaultKind::FailBefore) {
            return Err(ObjStoreError::Injected(format!("{op:?} {key}: antes")));
        }
        let mut out = f(&mut g)?;
        match fault {
            Some(FaultKind::FailAfter) => {
                Err(ObjStoreError::Injected(format!("{op:?} {key}: depois")))
            }
            Some(FaultKind::CorruptRead) => {
                corrupt(&mut out);
                Ok(out)
            }
            _ => Ok(out),
        }
    }
}

fn flip_first(d: &mut [u8]) {
    if let Some(b) = d.first_mut() {
        *b ^= 0xff;
    }
}

impl ObjectStore for MemoryStore {
    fn put(&self, key: &str, data: &[u8]) -> Result<ObjectMeta> {
        self.key_ok(key)?;
        let lim = &self.limits;
        self.exec(FaultOp::Put, key, |g| g.put_obj(key, data, lim, 0), |_| {})
    }

    fn get(&self, key: &str) -> Result<Vec<u8>> {
        self.key_ok(key)?;
        self.exec(
            FaultOp::Get,
            key,
            |g| {
                g.objects
                    .get(key)
                    .map(|o| o.data.clone())
                    .ok_or_else(|| ObjStoreError::NotFound(key.to_string()))
            },
            |d: &mut Vec<u8>| flip_first(d),
        )
    }

    fn get_range(&self, key: &str, start: u64, len: u64) -> Result<Vec<u8>> {
        self.key_ok(key)?;
        self.exec(
            FaultOp::GetRange,
            key,
            |g| {
                let o = g
                    .objects
                    .get(key)
                    .ok_or_else(|| ObjStoreError::NotFound(key.to_string()))?;
                let (s, e) = range_bounds(start, len, o.data.len() as u64)?;
                o.data
                    .get(s as usize..e as usize)
                    .map(<[u8]>::to_vec)
                    .ok_or_else(|| ObjStoreError::InvalidRange("fora dos limites".into()))
            },
            |d: &mut Vec<u8>| flip_first(d),
        )
    }

    fn head(&self, key: &str) -> Result<ObjectMeta> {
        self.key_ok(key)?;
        self.exec(
            FaultOp::Head,
            key,
            |g| {
                g.objects
                    .get(key)
                    .map(|o| ObjectMeta {
                        key: key.to_string(),
                        size: o.data.len() as u64,
                        etag: o.etag.clone(),
                    })
                    .ok_or_else(|| ObjStoreError::NotFound(key.to_string()))
            },
            |_| {},
        )
    }

    fn list(&self, prefix: &str, token: Option<&str>, limit: usize) -> Result<ListPage> {
        validate_prefix(prefix, self.limits.max_key_len)?;
        let limit = limit.clamp(1, self.limits.max_list_page);
        self.exec(
            FaultOp::List,
            prefix,
            |g| {
                let lower = match token {
                    Some(t) if t >= prefix => Bound::Excluded(t.to_string()),
                    _ => Bound::Included(prefix.to_string()),
                };
                let mut entries = Vec::new();
                let mut more = false;
                for (k, o) in g.objects.range((lower, Bound::Unbounded)) {
                    if !k.starts_with(prefix) {
                        break;
                    }
                    if entries.len() == limit {
                        more = true;
                        break;
                    }
                    entries.push(ObjectMeta {
                        key: k.clone(),
                        size: o.data.len() as u64,
                        etag: o.etag.clone(),
                    });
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
            },
            |_| {},
        )
    }

    fn delete(&self, key: &str) -> Result<bool> {
        self.key_ok(key)?;
        self.exec(
            FaultOp::Delete,
            key,
            |g| match g.objects.remove(key) {
                Some(o) => {
                    g.total_bytes = g.total_bytes.saturating_sub(o.data.len() as u64);
                    Ok(true)
                }
                None => Ok(false),
            },
            |_| {},
        )
    }

    fn put_if_match(&self, key: &str, data: &[u8], expected_etag: &str) -> Result<ObjectMeta> {
        self.key_ok(key)?;
        let lim = &self.limits;
        self.exec(
            FaultOp::Conditional,
            key,
            |g| {
                let current = g.objects.get(key).map(|o| o.etag.clone());
                match current {
                    None => Err(ObjStoreError::NotFound(key.to_string())),
                    Some(e) if e != expected_etag => {
                        Err(ObjStoreError::PreconditionFailed(key.to_string()))
                    }
                    Some(_) => g.put_obj(key, data, lim, 0),
                }
            },
            |_| {},
        )
    }

    fn put_if_absent(&self, key: &str, data: &[u8]) -> Result<ObjectMeta> {
        self.key_ok(key)?;
        let lim = &self.limits;
        self.exec(
            FaultOp::Conditional,
            key,
            |g| {
                if g.objects.contains_key(key) {
                    Err(ObjStoreError::PreconditionFailed(key.to_string()))
                } else {
                    g.put_obj(key, data, lim, 0)
                }
            },
            |_| {},
        )
    }

    fn create_multipart(&self, key: &str) -> Result<String> {
        self.key_ok(key)?;
        let max = self.limits.max_uploads;
        self.exec(
            FaultOp::CreateMultipart,
            key,
            |g| {
                if g.uploads.len() >= max {
                    return Err(ObjStoreError::LimitExceeded(format!(
                        "uploads simultâneos acima de {max}"
                    )));
                }
                let id = g.next_upload;
                g.next_upload = id
                    .checked_add(1)
                    .ok_or_else(|| ObjStoreError::LimitExceeded("ids esgotados".into()))?;
                g.uploads.insert(
                    id,
                    Upload {
                        key: key.to_string(),
                        parts: BTreeMap::new(),
                    },
                );
                Ok(format_upload_id(id))
            },
            |_| {},
        )
    }

    fn upload_part(
        &self,
        key: &str,
        upload_id: &str,
        part_number: u32,
        data: &[u8],
    ) -> Result<String> {
        self.key_ok(key)?;
        let lim = &self.limits;
        check_part_number(part_number, lim)?;
        let size = data.len() as u64;
        if size > lim.max_part_size {
            return Err(ObjStoreError::TooLarge {
                size,
                max: lim.max_part_size,
            });
        }
        self.exec(
            FaultOp::UploadPart,
            key,
            |g| {
                let (id, up) = g.upload_for(key, upload_id)?;
                let old = up
                    .parts
                    .get(&part_number)
                    .map_or(0, |(_, d)| d.len() as u64);
                g.adjust(size, old, lim.max_total_bytes)?;
                let etag = content_etag(data);
                if let Some(up) = g.uploads.get_mut(&id) {
                    up.parts.insert(part_number, (etag.clone(), data.to_vec()));
                }
                Ok(etag)
            },
            |_| {},
        )
    }

    fn complete_multipart(
        &self,
        key: &str,
        upload_id: &str,
        parts: &[CompletedPart],
    ) -> Result<ObjectMeta> {
        self.key_ok(key)?;
        let lim = &self.limits;
        validate_completion(parts, lim)?;
        self.exec(
            FaultOp::CompleteMultipart,
            key,
            |g| {
                let (id, up) = g.upload_for(key, upload_id)?;
                let mut buf: Vec<u8> = Vec::new();
                for p in parts {
                    let (etag, data) = up.parts.get(&p.part_number).ok_or_else(|| {
                        ObjStoreError::InvalidPart(format!("parte {} ausente", p.part_number))
                    })?;
                    if *etag != p.etag {
                        return Err(ObjStoreError::InvalidPart(format!(
                            "etag da parte {} não confere",
                            p.part_number
                        )));
                    }
                    let total = (buf.len() as u64).saturating_add(data.len() as u64);
                    if total > lim.max_object_size {
                        return Err(ObjStoreError::TooLarge {
                            size: total,
                            max: lim.max_object_size,
                        });
                    }
                    buf.extend_from_slice(data);
                }
                let freed = upload_bytes(up);
                let meta = g.put_obj(key, &buf, lim, freed)?;
                g.uploads.remove(&id);
                Ok(meta)
            },
            |_| {},
        )
    }

    fn abort_multipart(&self, key: &str, upload_id: &str) -> Result<()> {
        self.key_ok(key)?;
        self.exec(
            FaultOp::AbortMultipart,
            key,
            |g| {
                let (id, up) = g.upload_for(key, upload_id)?;
                let freed = upload_bytes(up);
                g.uploads.remove(&id);
                g.total_bytes = g.total_bytes.saturating_sub(freed);
                Ok(())
            },
            |_| {},
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn small() -> MemoryStore {
        MemoryStore::with_limits(StoreLimits {
            max_object_size: 16,
            max_part_size: 8,
            max_parts: 4,
            max_uploads: 2,
            max_list_page: 3,
            max_total_bytes: 40,
            ..StoreLimits::default()
        })
        .unwrap()
    }

    #[test]
    fn put_get_head_delete() {
        let s = MemoryStore::new();
        let m = s.put("a/b", b"hello").unwrap();
        assert_eq!(m.size, 5);
        assert_eq!(s.get("a/b").unwrap(), b"hello");
        assert_eq!(s.head("a/b").unwrap(), m);
        assert!(s.get("zzz").unwrap_err().is_not_found());
        assert!(s.delete("a/b").unwrap());
        assert!(!s.delete("a/b").unwrap());
        assert_eq!(s.total_bytes(), 0);
        assert!(s.put("../x", b"1").is_err());
        s.put("e", b"").unwrap();
        assert_eq!(s.get("e").unwrap(), b"");
    }

    #[test]
    fn overwrite_adjusts_accounting() {
        let s = MemoryStore::new();
        s.put("k", b"12345").unwrap();
        s.put("k", b"12").unwrap();
        assert_eq!(s.total_bytes(), 2);
        assert_eq!(s.object_count(), 1);
    }

    #[test]
    fn range_reads() {
        let s = MemoryStore::new();
        s.put("k", b"0123456789").unwrap();
        assert_eq!(s.get_range("k", 2, 3).unwrap(), b"234");
        assert_eq!(s.get_range("k", 8, 100).unwrap(), b"89");
        assert_eq!(s.get_range("k", 10, 5).unwrap(), b"");
        assert!(matches!(
            s.get_range("k", 11, 1),
            Err(ObjStoreError::InvalidRange(_))
        ));
        assert!(s.get_range("nope", 0, 1).unwrap_err().is_not_found());
    }

    #[test]
    fn list_pagination() {
        let s = small();
        for k in ["a/1", "a/2", "a/3", "a/4", "a/5", "b/1"] {
            s.put(k, b"x").unwrap();
        }
        let p1 = s.list("a/", None, 100).unwrap();
        assert_eq!(p1.entries.len(), 3);
        assert_eq!(p1.next_token.as_deref(), Some("a/3"));
        let p2 = s.list("a/", p1.next_token.as_deref(), 3).unwrap();
        let keys: Vec<_> = p2.entries.iter().map(|e| e.key.as_str()).collect();
        assert_eq!(keys, ["a/4", "a/5"]);
        assert!(p2.next_token.is_none());
        let all = s.list("", None, 1).unwrap();
        assert_eq!(all.entries.len(), 1);
        assert_eq!(s.list("c/", None, 5).unwrap().entries.len(), 0);
        // token anterior ao prefixo recomeça no prefixo
        let p = s.list("b/", Some("a/zzz"), 5).unwrap();
        assert_eq!(p.entries.len(), 1);
        assert!(s.list("../", None, 1).is_err());
    }

    #[test]
    fn exact_page_boundary_has_no_next_token() {
        let s = small();
        for k in ["k1", "k2", "k3"] {
            s.put(k, b"x").unwrap();
        }
        let p = s.list("k", None, 3).unwrap();
        assert_eq!(p.entries.len(), 3);
        assert!(p.next_token.is_none());
    }

    #[test]
    fn conditional_writes() {
        let s = MemoryStore::new();
        let m = s.put_if_absent("k", b"v1").unwrap();
        assert!(s
            .put_if_absent("k", b"v2")
            .unwrap_err()
            .is_precondition_failed());
        assert!(s
            .put_if_match("nope", b"x", &m.etag)
            .unwrap_err()
            .is_not_found());
        assert!(s
            .put_if_match("k", b"v2", "bad")
            .unwrap_err()
            .is_precondition_failed());
        let m2 = s.put_if_match("k", b"v2", &m.etag).unwrap();
        assert_ne!(m.etag, m2.etag);
        assert!(s
            .put_if_match("k", b"v3", &m.etag)
            .unwrap_err()
            .is_precondition_failed());
        assert_eq!(s.get("k").unwrap(), b"v2");
    }

    #[test]
    fn size_caps() {
        let s = small();
        assert!(matches!(
            s.put("k", &[0u8; 17]),
            Err(ObjStoreError::TooLarge { size: 17, max: 16 })
        ));
        s.put("a", &[0u8; 16]).unwrap();
        s.put("b", &[0u8; 16]).unwrap();
        // 32 retidos; 16 a mais ultrapassa 40
        assert!(matches!(
            s.put("c", &[0u8; 16]),
            Err(ObjStoreError::LimitExceeded(_))
        ));
        assert_eq!(s.total_bytes(), 32);
        assert!(s.put("a", &[0u8; 16]).is_ok());
    }

    #[test]
    fn multipart_roundtrip() {
        let s = small();
        let id = s.create_multipart("big").unwrap();
        let e2 = s.upload_part("big", &id, 2, b"world").unwrap();
        let e1 = s.upload_part("big", &id, 1, b"hello ").unwrap();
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
        let m = s.complete_multipart("big", &id, &parts).unwrap();
        assert_eq!(m.size, 11);
        assert_eq!(s.get("big").unwrap(), b"hello world");
        assert_eq!(s.pending_uploads(), 0);
        assert_eq!(s.total_bytes(), 11);
        assert!(matches!(
            s.complete_multipart("big", &id, &parts),
            Err(ObjStoreError::NoSuchUpload(_))
        ));
    }

    #[test]
    fn multipart_errors() {
        let s = small();
        let id = s.create_multipart("k").unwrap();
        assert!(matches!(
            s.upload_part("k", &id, 0, b"x"),
            Err(ObjStoreError::InvalidPart(_))
        ));
        assert!(matches!(
            s.upload_part("k", &id, 5, b"x"),
            Err(ObjStoreError::InvalidPart(_))
        ));
        assert!(matches!(
            s.upload_part("k", &id, 1, &[0u8; 9]),
            Err(ObjStoreError::TooLarge { .. })
        ));
        assert!(matches!(
            s.upload_part("other", &id, 1, b"x"),
            Err(ObjStoreError::NoSuchUpload(_))
        ));
        assert!(matches!(
            s.upload_part("k", "bogus", 1, b"x"),
            Err(ObjStoreError::NoSuchUpload(_))
        ));
        let e = s.upload_part("k", &id, 1, b"abc").unwrap();
        let bad = [CompletedPart {
            part_number: 1,
            etag: "zz".into(),
        }];
        assert!(matches!(
            s.complete_multipart("k", &id, &bad),
            Err(ObjStoreError::InvalidPart(_))
        ));
        let missing = [CompletedPart {
            part_number: 2,
            etag: e,
        }];
        assert!(s.complete_multipart("k", &id, &missing).is_err());
        assert!(s.complete_multipart("k", &id, &[]).is_err());
        // objeto montado maior que o limite
        let e1 = s.upload_part("k", &id, 1, &[1u8; 8]).unwrap();
        let e2 = s.upload_part("k", &id, 2, &[2u8; 8]).unwrap();
        let e3 = s.upload_part("k", &id, 3, &[3u8; 8]).unwrap();
        let ps: Vec<_> = [(1, e1), (2, e2), (3, e3)]
            .into_iter()
            .map(|(n, etag)| CompletedPart {
                part_number: n,
                etag,
            })
            .collect();
        assert!(matches!(
            s.complete_multipart("k", &id, &ps),
            Err(ObjStoreError::TooLarge { .. })
        ));
        assert_eq!(s.pending_uploads(), 1);
    }

    #[test]
    fn multipart_abort_and_upload_cap() {
        let s = small();
        let a = s.create_multipart("a").unwrap();
        let _b = s.create_multipart("b").unwrap();
        assert!(matches!(
            s.create_multipart("c"),
            Err(ObjStoreError::LimitExceeded(_))
        ));
        s.upload_part("a", &a, 1, b"12345").unwrap();
        assert_eq!(s.total_bytes(), 5);
        s.abort_multipart("a", &a).unwrap();
        assert_eq!(s.total_bytes(), 0);
        assert!(s.abort_multipart("a", &a).is_err());
        assert!(s.create_multipart("c").is_ok());
    }

    #[test]
    fn part_replacement_adjusts_bytes() {
        let s = small();
        let id = s.create_multipart("k").unwrap();
        s.upload_part("k", &id, 1, b"12345678").unwrap();
        s.upload_part("k", &id, 1, b"12").unwrap();
        assert_eq!(s.total_bytes(), 2);
    }

    #[test]
    fn fault_fail_before_has_no_effect() {
        let s = MemoryStore::new();
        s.inject(FaultRule::new(FaultOp::Put, FaultKind::FailBefore));
        assert!(matches!(s.put("k", b"1"), Err(ObjStoreError::Injected(_))));
        assert!(s.get("k").unwrap_err().is_not_found());
        s.put("k", b"1").unwrap();
        assert_eq!(s.faults_fired(), 1);
    }

    #[test]
    fn fault_fail_after_applies_effect() {
        let s = MemoryStore::new();
        s.inject(FaultRule::new(FaultOp::Put, FaultKind::FailAfter));
        assert!(s.put("k", b"1").is_err());
        assert_eq!(s.get("k").unwrap(), b"1");
    }

    #[test]
    fn fault_skip_times_and_prefix() {
        let s = MemoryStore::new();
        s.inject(
            FaultRule::new(FaultOp::Put, FaultKind::FailBefore)
                .with_prefix("x/")
                .with_skip(1)
                .with_times(2),
        );
        s.put("y/1", b"a").unwrap(); // prefixo não casa
        s.put("x/1", b"a").unwrap(); // ignorada (skip)
        assert!(s.put("x/2", b"a").is_err());
        assert!(s.put("x/3", b"a").is_err());
        s.put("x/4", b"a").unwrap(); // regra esgotada
        assert_eq!(s.faults_fired(), 2);
    }

    #[test]
    fn fault_corrupt_read_and_any() {
        let s = MemoryStore::new();
        s.put("k", b"abc").unwrap();
        s.inject(FaultRule::new(FaultOp::Get, FaultKind::CorruptRead));
        assert_ne!(s.get("k").unwrap(), b"abc");
        assert_eq!(s.get("k").unwrap(), b"abc");
        s.inject(FaultRule::new(FaultOp::GetRange, FaultKind::CorruptRead));
        assert_ne!(s.get_range("k", 0, 3).unwrap(), b"abc");
        s.inject(FaultRule::new(FaultOp::Any, FaultKind::FailBefore).with_times(3));
        assert!(s.head("k").is_err());
        assert!(s.list("", None, 1).is_err());
        assert!(s.delete("k").is_err());
        assert!(s.head("k").is_ok());
        s.inject(FaultRule::new(FaultOp::Any, FaultKind::FailBefore).with_times(9));
        s.clear_faults();
        assert!(s.head("k").is_ok());
    }

    #[test]
    fn fault_on_multipart_ops() {
        let s = MemoryStore::new();
        s.inject(FaultRule::new(
            FaultOp::CreateMultipart,
            FaultKind::FailBefore,
        ));
        assert!(s.create_multipart("k").is_err());
        let id = s.create_multipart("k").unwrap();
        s.inject(FaultRule::new(FaultOp::UploadPart, FaultKind::FailBefore));
        assert!(s.upload_part("k", &id, 1, b"a").is_err());
        let e = s.upload_part("k", &id, 1, b"a").unwrap();
        s.inject(FaultRule::new(
            FaultOp::CompleteMultipart,
            FaultKind::FailAfter,
        ));
        let parts = [CompletedPart {
            part_number: 1,
            etag: e,
        }];
        assert!(s.complete_multipart("k", &id, &parts).is_err());
        assert_eq!(s.get("k").unwrap(), b"a");
        assert_eq!(s.pending_uploads(), 0);
    }

    #[test]
    fn invalid_limits_rejected() {
        let r = MemoryStore::with_limits(StoreLimits {
            max_uploads: 0,
            ..StoreLimits::default()
        });
        assert!(matches!(r, Err(ObjStoreError::InvalidConfig(_))));
    }
}
