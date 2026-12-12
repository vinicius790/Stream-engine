//! `ChunkStore`: chunks endereçados por conteúdo, manifestos, refcounts e GC para checkpoints
//! incrementais.
//!
//! Um blob é dividido em chunks de tamanho fixo; cada chunk é gravado uma única vez sob
//! `<ns>/chunks/<hash64>-<crc32>-<len>` (deduplicação por `put_if_absent`). Um manifesto em
//! `<ns>/manifests/<nome>` lista os chunks (com CRC32 próprio). Ao ler, hash, CRC e tamanho de
//! cada chunk são verificados.
//!
//! A verdade sobre referências são os manifestos: [`ChunkStore::refcounts`] os varre. O GC
//! (*mark-and-sweep*) marca os chunks de todos os manifestos, varre os chunks do namespace e
//! remove apenas os não marcados; se qualquer manifesto for ilegível o GC aborta sem apagar nada.
//! Os candidatos são reconferidos contra os manifestos imediatamente antes de apagar, e o modo
//! `two_phase` só apaga chunks que já eram candidatos na execução anterior (proteção contra
//! escritores de outros processos). Dentro do processo, `put_blob` e `gc` se excluem por um
//! `RwLock`.
//!
//! ```text
//! let cs = ChunkStore::new(Arc::new(MemoryStore::new()), ChunkConfig::default())?;
//! cs.put_blob("step-100", &bytes, BTreeMap::new(), &WriteMode::Overwrite)?;
//! cs.delete_manifest("step-50")?;
//! let rep = cs.gc(&GcOptions::default())?;
//! ```

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::{Arc, RwLock};

use super::error::{ObjStoreError, Result};
use super::types::{stable_hash64, validate_key, ObjectMeta};
use super::ObjectStore;

const MAGIC: &[u8; 4] = b"OSM1";
const MAX_META_ENTRIES: usize = 256;
const MAX_META_LEN: usize = 4096;
const LIST_PAGE: usize = 1000;

fn bad(m: &str) -> ObjStoreError {
    ObjStoreError::BadManifest(m.to_string())
}

/// Identidade de um chunk: hash estável de 64 bits, CRC32 e tamanho.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ChunkId {
    /// Hash estável de 64 bits do conteúdo.
    pub hash: u64,
    /// CRC32 do conteúdo.
    pub crc: u32,
    /// Tamanho em bytes.
    pub len: u32,
}

impl ChunkId {
    /// Calcula o id de um conteúdo (erro se maior que `u32::MAX`).
    pub fn of(data: &[u8]) -> Result<Self> {
        let len = u32::try_from(data.len()).map_err(|_| ObjStoreError::TooLarge {
            size: data.len() as u64,
            max: u64::from(u32::MAX),
        })?;
        Ok(Self {
            hash: stable_hash64(data),
            crc: crc32fast::hash(data),
            len,
        })
    }

    /// Confere o conteúdo contra tamanho, hash e CRC.
    pub fn verify(&self, data: &[u8]) -> Result<()> {
        if data.len() as u64 != u64::from(self.len) {
            return Err(ObjStoreError::Corrupt(format!(
                "chunk {self}: tamanho {} != {}",
                data.len(),
                self.len
            )));
        }
        if crc32fast::hash(data) != self.crc {
            return Err(ObjStoreError::Corrupt(format!(
                "chunk {self}: CRC32 difere"
            )));
        }
        if stable_hash64(data) != self.hash {
            return Err(ObjStoreError::Corrupt(format!("chunk {self}: hash difere")));
        }
        Ok(())
    }

    /// Nome canônico: `<hash:016x>-<crc:08x>-<len:x>`.
    pub fn to_name(&self) -> String {
        format!("{:016x}-{:08x}-{:x}", self.hash, self.crc, self.len)
    }

    /// Interpreta um nome canônico (formas não canônicas são rejeitadas).
    pub fn parse(s: &str) -> Result<Self> {
        let err = || ObjStoreError::InvalidKey(format!("id de chunk inválido: {s}"));
        let mut it = s.split('-');
        let (h, c, l) = match (it.next(), it.next(), it.next(), it.next()) {
            (Some(h), Some(c), Some(l), None) => (h, c, l),
            _ => return Err(err()),
        };
        let id = Self {
            hash: u64::from_str_radix(h, 16).map_err(|_| err())?,
            crc: u32::from_str_radix(c, 16).map_err(|_| err())?,
            len: u32::from_str_radix(l, 16).map_err(|_| err())?,
        };
        if id.to_name() == s {
            Ok(id)
        } else {
            Err(err())
        }
    }
}

impl fmt::Display for ChunkId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_name())
    }
}

/// Manifesto: lista ordenada de chunks que compõem um blob, mais metadados do usuário.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Manifest {
    /// Tamanho total do blob.
    pub total_len: u64,
    /// Tamanho de chunk usado na gravação.
    pub chunk_size: u32,
    /// Chunks em ordem.
    pub chunks: Vec<ChunkId>,
    /// Metadados livres (por exemplo, passo de treino).
    pub meta: BTreeMap<String, String>,
}

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self.pos.checked_add(n).ok_or_else(|| bad("overflow"))?;
        let s = self.buf.get(self.pos..end).ok_or_else(|| bad("truncado"))?;
        self.pos = end;
        Ok(s)
    }

    fn u32(&mut self) -> Result<u32> {
        let b: [u8; 4] = self.take(4)?.try_into().map_err(|_| bad("u32"))?;
        Ok(u32::from_le_bytes(b))
    }

    fn u64(&mut self) -> Result<u64> {
        let b: [u8; 8] = self.take(8)?.try_into().map_err(|_| bad("u64"))?;
        Ok(u64::from_le_bytes(b))
    }

    fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    fn string(&mut self) -> Result<String> {
        let n = self.u32()? as usize;
        if n > MAX_META_LEN {
            return Err(bad("texto de metadado longo demais"));
        }
        String::from_utf8(self.take(n)?.to_vec()).map_err(|_| bad("UTF-8 inválido"))
    }
}

impl Manifest {
    fn check(&self) -> Result<()> {
        let mut sum: u64 = 0;
        for c in &self.chunks {
            if c.len == 0 || c.len > self.chunk_size {
                return Err(bad("tamanho de chunk fora do limite"));
            }
            sum = sum
                .checked_add(u64::from(c.len))
                .ok_or_else(|| bad("overflow de tamanho"))?;
        }
        if sum != self.total_len {
            return Err(bad("soma dos chunks difere de total_len"));
        }
        Ok(())
    }

    /// Serializa: magic, corpo e CRC32 do corpo.
    pub fn encode(&self) -> Result<Vec<u8>> {
        self.check()?;
        if self.meta.len() > MAX_META_ENTRIES {
            return Err(bad("metadados demais"));
        }
        let mut body = Vec::with_capacity(16 + self.chunks.len().saturating_mul(16));
        body.extend_from_slice(&self.total_len.to_le_bytes());
        body.extend_from_slice(&self.chunk_size.to_le_bytes());
        let n = u32::try_from(self.chunks.len()).map_err(|_| bad("chunks demais"))?;
        body.extend_from_slice(&n.to_le_bytes());
        for c in &self.chunks {
            body.extend_from_slice(&c.hash.to_le_bytes());
            body.extend_from_slice(&c.crc.to_le_bytes());
            body.extend_from_slice(&c.len.to_le_bytes());
        }
        body.extend_from_slice(&(self.meta.len() as u32).to_le_bytes());
        for (k, v) in &self.meta {
            if k.len() > MAX_META_LEN || v.len() > MAX_META_LEN {
                return Err(bad("metadado longo demais"));
            }
            for s in [k, v] {
                body.extend_from_slice(&(s.len() as u32).to_le_bytes());
                body.extend_from_slice(s.as_bytes());
            }
        }
        let mut out = Vec::with_capacity(body.len() + 8);
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&body);
        out.extend_from_slice(&crc32fast::hash(&body).to_le_bytes());
        Ok(out)
    }

    /// Desserializa com verificação de magic, CRC32 e limites (sem alocações guiadas por
    /// contagens não validadas).
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() < 8 || &bytes[..4] != MAGIC {
            return Err(bad("magic ausente ou arquivo curto"));
        }
        let body = &bytes[4..bytes.len() - 4];
        let mut crc = [0u8; 4];
        crc.copy_from_slice(&bytes[bytes.len() - 4..]);
        if crc32fast::hash(body) != u32::from_le_bytes(crc) {
            return Err(bad("CRC32 do manifesto difere"));
        }
        let mut r = Reader { buf: body, pos: 0 };
        let total_len = r.u64()?;
        let chunk_size = r.u32()?;
        let n = r.u32()? as usize;
        if n.checked_mul(16).is_none_or(|b| b > r.remaining()) {
            return Err(bad("contagem de chunks incompatível com o tamanho"));
        }
        let mut chunks = Vec::with_capacity(n);
        for _ in 0..n {
            chunks.push(ChunkId {
                hash: r.u64()?,
                crc: r.u32()?,
                len: r.u32()?,
            });
        }
        let m = r.u32()? as usize;
        if m > MAX_META_ENTRIES || m.checked_mul(8).is_none_or(|b| b > r.remaining()) {
            return Err(bad("contagem de metadados inválida"));
        }
        let mut meta = BTreeMap::new();
        for _ in 0..m {
            let k = r.string()?;
            let v = r.string()?;
            meta.insert(k, v);
        }
        if r.remaining() != 0 {
            return Err(bad("bytes excedentes"));
        }
        let man = Self {
            total_len,
            chunk_size,
            chunks,
            meta,
        };
        man.check()?;
        Ok(man)
    }

    /// Quantos chunks deste manifesto também aparecem em `other` (medida de incrementalidade).
    pub fn shared_chunks(&self, other: &Manifest) -> usize {
        let set: BTreeSet<&ChunkId> = other.chunks.iter().collect();
        self.chunks.iter().filter(|c| set.contains(c)).count()
    }
}

/// Configuração do `ChunkStore`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkConfig {
    /// Prefixo (chave válida) sob o qual tudo é gravado.
    pub namespace: String,
    /// Tamanho de chunk em bytes (1..=2^30).
    pub chunk_size: usize,
    /// Tamanho máximo de um blob.
    pub max_blob_size: u64,
    /// Máximo de objetos considerados ao listar chunks/manifestos.
    pub max_list_entries: usize,
}

impl Default for ChunkConfig {
    fn default() -> Self {
        Self {
            namespace: "ckpt".into(),
            chunk_size: 1 << 20,
            max_blob_size: 256 << 20,
            max_list_entries: 1_000_000,
        }
    }
}

/// Como o manifesto é gravado ao fim de `put_blob`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum WriteMode {
    /// Substitui qualquer manifesto existente.
    #[default]
    Overwrite,
    /// Falha com `PreconditionFailed` se o manifesto já existir.
    IfAbsent,
    /// Substitui apenas se o etag atual do manifesto for este.
    IfMatch(String),
}

/// Resultado de `put_blob`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PutReport {
    /// Manifesto gravado.
    pub manifest: Manifest,
    /// Etag do objeto de manifesto.
    pub etag: String,
    /// Chunks novos gravados.
    pub new_chunks: u64,
    /// Chunks já existentes (deduplicados).
    pub reused_chunks: u64,
    /// Bytes de chunks efetivamente enviados.
    pub bytes_uploaded: u64,
}

/// Opções do GC.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GcOptions {
    /// Apenas conta o que seria apagado.
    pub dry_run: bool,
    /// Só apaga chunks que já eram candidatos na execução anterior.
    pub two_phase: bool,
    /// Máximo de chunks apagados por execução (o resto fica adiado).
    pub max_deletes: usize,
}

impl Default for GcOptions {
    fn default() -> Self {
        Self {
            dry_run: false,
            two_phase: false,
            max_deletes: 1_000_000,
        }
    }
}

/// Relatório do GC.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct GcReport {
    /// Chunks examinados no namespace.
    pub scanned_chunks: usize,
    /// Chunks distintos referenciados por algum manifesto.
    pub live_chunks: usize,
    /// Chunks sem referência encontrados.
    pub unreferenced_chunks: usize,
    /// Chunks apagados (ou que seriam, em `dry_run`).
    pub deleted_chunks: usize,
    /// Bytes liberados (ou que seriam).
    pub deleted_bytes: u64,
    /// Candidatos salvos por uma referência surgida entre as duas marcações.
    pub rescued_chunks: usize,
    /// Candidatos adiados por `max_deletes`.
    pub deferred_chunks: usize,
    /// Objetos no prefixo de chunks com nome desconhecido (nunca apagados).
    pub skipped_unknown: usize,
    /// Se foi uma execução a seco.
    pub dry_run: bool,
}

/// Armazém de chunks endereçados por conteúdo sobre um [`ObjectStore`].
pub struct ChunkStore {
    store: Arc<dyn ObjectStore>,
    cfg: ChunkConfig,
    gate: RwLock<()>,
}

impl fmt::Debug for ChunkStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ChunkStore")
            .field("cfg", &self.cfg)
            .finish()
    }
}

impl ChunkStore {
    /// Cria o armazém, validando a configuração.
    pub fn new(store: Arc<dyn ObjectStore>, cfg: ChunkConfig) -> Result<Self> {
        validate_key(&cfg.namespace, 128)?;
        if cfg.chunk_size == 0 || cfg.chunk_size > (1 << 30) {
            return Err(ObjStoreError::InvalidConfig(
                "chunk_size deve estar em 1..=2^30".into(),
            ));
        }
        if cfg.max_blob_size == 0 || cfg.max_list_entries == 0 {
            return Err(ObjStoreError::InvalidConfig(
                "max_blob_size e max_list_entries devem ser positivos".into(),
            ));
        }
        Ok(Self {
            store,
            cfg,
            gate: RwLock::new(()),
        })
    }

    /// Armazenamento subjacente.
    pub fn store(&self) -> &Arc<dyn ObjectStore> {
        &self.store
    }

    /// Configuração.
    pub fn config(&self) -> &ChunkConfig {
        &self.cfg
    }

    fn chunk_prefix(&self) -> String {
        format!("{}/chunks/", self.cfg.namespace)
    }

    fn manifest_prefix(&self) -> String {
        format!("{}/manifests/", self.cfg.namespace)
    }

    fn chunk_key(&self, id: &ChunkId) -> String {
        format!("{}{}", self.chunk_prefix(), id)
    }

    fn manifest_key(&self, name: &str) -> Result<String> {
        validate_key(name, 256)?;
        Ok(format!("{}{}", self.manifest_prefix(), name))
    }

    fn list_all(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
        let mut out = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let page = self.store.list(prefix, token.as_deref(), LIST_PAGE)?;
            for e in page.entries {
                if out.len() >= self.cfg.max_list_entries {
                    return Err(ObjStoreError::LimitExceeded(
                        "listagem acima de max_list_entries".into(),
                    ));
                }
                out.push(e);
            }
            match page.next_token {
                Some(t) if token.as_deref() != Some(t.as_str()) => token = Some(t),
                Some(_) => return Err(ObjStoreError::Corrupt("token de listagem repetido".into())),
                None => return Ok(out),
            }
        }
    }

    fn load_chunk(&self, id: &ChunkId) -> Result<Vec<u8>> {
        let data = self.store.get(&self.chunk_key(id))?;
        id.verify(&data)?;
        Ok(data)
    }

    /// Divide `data` em chunks, grava os novos e confirma o manifesto conforme `mode`.
    pub fn put_blob(
        &self,
        name: &str,
        data: &[u8],
        meta: BTreeMap<String, String>,
        mode: &WriteMode,
    ) -> Result<PutReport> {
        let key = self.manifest_key(name)?;
        let size = data.len() as u64;
        if size > self.cfg.max_blob_size {
            return Err(ObjStoreError::TooLarge {
                size,
                max: self.cfg.max_blob_size,
            });
        }
        let chunk_size = u32::try_from(self.cfg.chunk_size)
            .map_err(|_| ObjStoreError::InvalidConfig("chunk_size".into()))?;
        let _g = self.gate.read().unwrap_or_else(|e| e.into_inner());
        let (mut new_chunks, mut reused_chunks, mut bytes_uploaded) = (0u64, 0u64, 0u64);
        let mut chunks = Vec::new();
        for piece in data.chunks(self.cfg.chunk_size) {
            let id = ChunkId::of(piece)?;
            match self.store.put_if_absent(&self.chunk_key(&id), piece) {
                Ok(_) => {
                    new_chunks += 1;
                    bytes_uploaded = bytes_uploaded.saturating_add(piece.len() as u64);
                }
                Err(e) if e.is_precondition_failed() => reused_chunks += 1,
                Err(e) => return Err(e),
            }
            chunks.push(id);
        }
        let manifest = Manifest {
            total_len: size,
            chunk_size,
            chunks,
            meta,
        };
        let bytes = manifest.encode()?;
        let m = match mode {
            WriteMode::Overwrite => self.store.put(&key, &bytes)?,
            WriteMode::IfAbsent => self.store.put_if_absent(&key, &bytes)?,
            WriteMode::IfMatch(etag) => self.store.put_if_match(&key, &bytes, etag)?,
        };
        Ok(PutReport {
            manifest,
            etag: m.etag,
            new_chunks,
            reused_chunks,
            bytes_uploaded,
        })
    }

    /// Lê e valida um manifesto.
    pub fn read_manifest(&self, name: &str) -> Result<Manifest> {
        let key = self.manifest_key(name)?;
        Manifest::decode(&self.store.get(&key)?)
    }

    /// Etag atual do manifesto (para `WriteMode::IfMatch`).
    pub fn manifest_etag(&self, name: &str) -> Result<String> {
        Ok(self.store.head(&self.manifest_key(name)?)?.etag)
    }

    /// Reconstrói o blob verificando cada chunk.
    pub fn get_blob(&self, name: &str) -> Result<Vec<u8>> {
        let _g = self.gate.read().unwrap_or_else(|e| e.into_inner());
        let m = self.read_manifest(name)?;
        if m.total_len > self.cfg.max_blob_size {
            return Err(ObjStoreError::TooLarge {
                size: m.total_len,
                max: self.cfg.max_blob_size,
            });
        }
        let mut out = Vec::with_capacity(m.total_len as usize);
        for id in &m.chunks {
            out.extend_from_slice(&self.load_chunk(id)?);
        }
        Ok(out)
    }

    /// Lê `len` bytes a partir de `start` do blob (truncando ao fim), verificando só os chunks
    /// tocados.
    pub fn read_range(&self, name: &str, start: u64, len: u64) -> Result<Vec<u8>> {
        let _g = self.gate.read().unwrap_or_else(|e| e.into_inner());
        let m = self.read_manifest(name)?;
        if start > m.total_len {
            return Err(ObjStoreError::InvalidRange(format!(
                "início {start} além de {}",
                m.total_len
            )));
        }
        let end = start.saturating_add(len).min(m.total_len);
        let mut out = Vec::new();
        let mut off: u64 = 0;
        for id in &m.chunks {
            if off >= end {
                break;
            }
            let cend = off
                .checked_add(u64::from(id.len))
                .ok_or_else(|| bad("overflow"))?;
            if cend > start {
                let data = self.load_chunk(id)?;
                let s = (start.max(off) - off) as usize;
                let e = (end.min(cend) - off) as usize;
                out.extend_from_slice(
                    data.get(s..e)
                        .ok_or_else(|| ObjStoreError::Corrupt("fatia fora do chunk".into()))?,
                );
            }
            off = cend;
        }
        Ok(out)
    }

    /// Verifica todos os chunks do blob sem acumulá-los; devolve os bytes verificados.
    pub fn verify_blob(&self, name: &str) -> Result<u64> {
        let _g = self.gate.read().unwrap_or_else(|e| e.into_inner());
        let m = self.read_manifest(name)?;
        let mut n = 0u64;
        for id in &m.chunks {
            self.load_chunk(id)?;
            n = n.saturating_add(u64::from(id.len));
        }
        Ok(n)
    }

    /// Nomes dos manifestos que começam com `prefix`, em ordem.
    pub fn list_manifests(&self, prefix: &str) -> Result<Vec<String>> {
        let base = self.manifest_prefix();
        let all = self.list_all(&format!("{base}{prefix}"))?;
        Ok(all
            .into_iter()
            .filter_map(|m| m.key.strip_prefix(&base).map(str::to_string))
            .collect())
    }

    /// Remove um manifesto (os chunks só saem no próximo GC). Devolve se existia.
    pub fn delete_manifest(&self, name: &str) -> Result<bool> {
        let key = self.manifest_key(name)?;
        let _g = self.gate.read().unwrap_or_else(|e| e.into_inner());
        self.store.delete(&key)
    }

    /// Contagem de referências de cada chunk, varrendo todos os manifestos. Qualquer manifesto
    /// ilegível faz a chamada falhar.
    pub fn refcounts(&self) -> Result<BTreeMap<ChunkId, u64>> {
        let mut counts: BTreeMap<ChunkId, u64> = BTreeMap::new();
        for e in self.list_all(&self.manifest_prefix())? {
            let m = Manifest::decode(&self.store.get(&e.key)?)?;
            for c in m.chunks {
                let n = counts.entry(c).or_insert(0);
                *n = n.saturating_add(1);
            }
        }
        Ok(counts)
    }

    /// Referências de um chunk específico.
    pub fn refcount(&self, id: &ChunkId) -> Result<u64> {
        Ok(self.refcounts()?.get(id).copied().unwrap_or(0))
    }

    fn load_candidates(&self, key: &str) -> BTreeSet<ChunkId> {
        match self.store.get(key) {
            Ok(b) => String::from_utf8(b)
                .map(|s| s.lines().filter_map(|l| ChunkId::parse(l).ok()).collect())
                .unwrap_or_default(),
            Err(_) => BTreeSet::new(),
        }
    }

    /// Coleta de lixo *mark-and-sweep*. Nunca apaga chunks referenciados por manifestos legíveis;
    /// falha sem apagar nada se algum manifesto não puder ser lido.
    pub fn gc(&self, opts: &GcOptions) -> Result<GcReport> {
        let _g = self.gate.write().unwrap_or_else(|e| e.into_inner());
        let live = self.refcounts()?;
        let prefix = self.chunk_prefix();
        let all = self.list_all(&prefix)?;
        let mut rep = GcReport {
            scanned_chunks: all.len(),
            live_chunks: live.len(),
            dry_run: opts.dry_run,
            ..GcReport::default()
        };
        let mut unmarked: Vec<(ChunkId, String, u64)> = Vec::new();
        for m in all {
            let id = m
                .key
                .strip_prefix(&prefix)
                .and_then(|n| ChunkId::parse(n).ok());
            match id {
                Some(id) if !live.contains_key(&id) => unmarked.push((id, m.key, m.size)),
                Some(_) => {}
                None => rep.skipped_unknown += 1,
            }
        }
        rep.unreferenced_chunks = unmarked.len();
        let cand_key = format!("{}/gc/candidates", self.cfg.namespace);
        let prev = if opts.two_phase {
            self.load_candidates(&cand_key)
        } else {
            BTreeSet::new()
        };
        let eligible: Vec<&(ChunkId, String, u64)> = unmarked
            .iter()
            .filter(|u| !opts.two_phase || prev.contains(&u.0))
            .collect();
        let live2 = if eligible.is_empty() {
            BTreeMap::new()
        } else {
            self.refcounts()?
        };
        let mut gone: BTreeSet<ChunkId> = BTreeSet::new();
        let mut rescued: BTreeSet<ChunkId> = BTreeSet::new();
        for (id, key, size) in eligible {
            if live2.contains_key(id) {
                rep.rescued_chunks += 1;
                rescued.insert(*id);
                continue;
            }
            if rep.deleted_chunks >= opts.max_deletes {
                rep.deferred_chunks += 1;
                continue;
            }
            if opts.dry_run || self.store.delete(key)? {
                rep.deleted_chunks += 1;
                rep.deleted_bytes = rep.deleted_bytes.saturating_add(*size);
                gone.insert(*id);
            }
        }
        if opts.two_phase && !opts.dry_run {
            let text: Vec<String> = unmarked
                .iter()
                .filter(|u| !gone.contains(&u.0) && !rescued.contains(&u.0))
                .map(|u| u.0.to_name())
                .collect();
            self.store.put(&cand_key, text.join("\n").as_bytes())?;
        }
        Ok(rep)
    }
}

#[cfg(test)]
mod tests {
    use super::super::memory::{FaultKind, FaultOp, FaultRule, MemoryStore};
    use super::*;

    fn cs_with(mem: &Arc<MemoryStore>, chunk: usize) -> ChunkStore {
        ChunkStore::new(
            mem.clone(),
            ChunkConfig {
                chunk_size: chunk,
                max_blob_size: 1024,
                ..ChunkConfig::default()
            },
        )
        .unwrap()
    }

    fn put(cs: &ChunkStore, name: &str, data: &[u8]) -> PutReport {
        cs.put_blob(name, data, BTreeMap::new(), &WriteMode::Overwrite)
            .unwrap()
    }

    #[test]
    fn chunk_id_roundtrip_and_verify() {
        let id = ChunkId::of(b"abcd").unwrap();
        assert_eq!(ChunkId::parse(&id.to_name()).unwrap(), id);
        assert!(id.verify(b"abcd").is_ok());
        assert!(matches!(id.verify(b"abce"), Err(ObjStoreError::Corrupt(_))));
        assert!(matches!(id.verify(b"abc"), Err(ObjStoreError::Corrupt(_))));
        for s in [
            "",
            "x",
            "1-2",
            "1-2-3-4",
            "zz-00000000-1",
            &id.to_name().to_uppercase(),
        ] {
            assert!(ChunkId::parse(s).is_err(), "{s}");
        }
        let mut forged = id;
        forged.crc ^= 1;
        assert!(forged.verify(b"abcd").is_err());
    }

    #[test]
    fn manifest_roundtrip_and_corruption() {
        let a = ChunkId::of(b"aaaa").unwrap();
        let b = ChunkId::of(b"bb").unwrap();
        let mut meta = BTreeMap::new();
        meta.insert("step".to_string(), "42".to_string());
        let m = Manifest {
            total_len: 6,
            chunk_size: 4,
            chunks: vec![a, b],
            meta,
        };
        let bytes = m.encode().unwrap();
        assert_eq!(Manifest::decode(&bytes).unwrap(), m);
        for i in 0..bytes.len() {
            let mut c = bytes.clone();
            c[i] ^= 0x01;
            assert!(Manifest::decode(&c).is_err(), "byte {i}");
        }
        for n in 0..bytes.len() {
            assert!(Manifest::decode(&bytes[..n]).is_err(), "trunc {n}");
        }
        assert!(Manifest::decode(b"").is_err());
        let empty = Manifest::default();
        assert_eq!(Manifest::decode(&empty.encode().unwrap()).unwrap(), empty);
        let wrong = Manifest {
            total_len: 7,
            ..m.clone()
        };
        assert!(wrong.encode().is_err());
        assert_eq!(
            m.shared_chunks(&Manifest {
                chunks: vec![b],
                ..m.clone()
            }),
            1
        );
    }

    #[test]
    fn manifest_huge_counts_do_not_allocate() {
        // corpo forjado com contagem gigante e CRC válido
        let mut body = Vec::new();
        body.extend_from_slice(&0u64.to_le_bytes());
        body.extend_from_slice(&4u32.to_le_bytes());
        body.extend_from_slice(&u32::MAX.to_le_bytes());
        let mut bytes = MAGIC.to_vec();
        bytes.extend_from_slice(&body);
        bytes.extend_from_slice(&crc32fast::hash(&body).to_le_bytes());
        assert!(matches!(
            Manifest::decode(&bytes),
            Err(ObjStoreError::BadManifest(_))
        ));
    }

    #[test]
    fn put_get_dedup_and_ranges() {
        let mem = Arc::new(MemoryStore::new());
        let cs = cs_with(&mem, 4);
        let r1 = put(&cs, "a", b"aaaabbbbcc");
        assert_eq!(
            (r1.new_chunks, r1.reused_chunks, r1.bytes_uploaded),
            (3, 0, 10)
        );
        let r2 = put(&cs, "b", b"aaaabbbbdd");
        assert_eq!((r2.new_chunks, r2.reused_chunks), (1, 2));
        assert_eq!(r2.manifest.shared_chunks(&r1.manifest), 2);
        assert_eq!(cs.get_blob("a").unwrap(), b"aaaabbbbcc");
        assert_eq!(cs.get_blob("b").unwrap(), b"aaaabbbbdd");
        assert_eq!(cs.read_range("a", 2, 4).unwrap(), b"aabb");
        assert_eq!(cs.read_range("a", 8, 100).unwrap(), b"cc");
        assert_eq!(cs.read_range("a", 10, 1).unwrap(), b"");
        assert_eq!(cs.read_range("a", 0, 0).unwrap(), b"");
        assert!(cs.read_range("a", 11, 1).is_err());
        assert_eq!(cs.verify_blob("a").unwrap(), 10);
        let rep = put(&cs, "rep", b"xxxxxxxx");
        assert_eq!((rep.new_chunks, rep.reused_chunks), (1, 1));
        assert_eq!(cs.list_manifests("").unwrap(), ["a", "b", "rep"]);
        assert_eq!(cs.list_manifests("r").unwrap(), ["rep"]);
    }

    #[test]
    fn empty_blob_and_caps() {
        let mem = Arc::new(MemoryStore::new());
        let cs = cs_with(&mem, 4);
        let r = put(&cs, "e", b"");
        assert_eq!(r.manifest.chunks.len(), 0);
        assert_eq!(cs.get_blob("e").unwrap(), b"");
        let big = vec![0u8; 1025];
        assert!(matches!(
            cs.put_blob("big", &big, BTreeMap::new(), &WriteMode::Overwrite),
            Err(ObjStoreError::TooLarge { .. })
        ));
        assert!(cs.get_blob("nope").unwrap_err().is_not_found());
        assert!(cs.read_manifest("../x").is_err());
        let bad_cfg = |c: ChunkConfig| ChunkStore::new(mem.clone(), c).is_err();
        assert!(bad_cfg(ChunkConfig {
            chunk_size: 0,
            ..ChunkConfig::default()
        }));
        assert!(bad_cfg(ChunkConfig {
            namespace: "../x".into(),
            ..ChunkConfig::default()
        }));
        assert!(bad_cfg(ChunkConfig {
            max_blob_size: 0,
            ..ChunkConfig::default()
        }));
    }

    #[test]
    fn write_modes() {
        let mem = Arc::new(MemoryStore::new());
        let cs = cs_with(&mem, 4);
        let m = BTreeMap::new();
        cs.put_blob("n", b"1111", m.clone(), &WriteMode::IfAbsent)
            .unwrap();
        assert!(cs
            .put_blob("n", b"2222", m.clone(), &WriteMode::IfAbsent)
            .unwrap_err()
            .is_precondition_failed());
        let etag = cs.manifest_etag("n").unwrap();
        assert!(cs
            .put_blob("n", b"3333", m.clone(), &WriteMode::IfMatch("x".into()))
            .unwrap_err()
            .is_precondition_failed());
        cs.put_blob("n", b"4444", m, &WriteMode::IfMatch(etag))
            .unwrap();
        assert_eq!(cs.get_blob("n").unwrap(), b"4444");
    }

    #[test]
    fn refcounts_and_gc_keep_referenced() {
        let mem = Arc::new(MemoryStore::new());
        let cs = cs_with(&mem, 4);
        put(&cs, "a", b"aaaabbbbcccc");
        put(&cs, "b", b"aaaabbbbdddd");
        let ida = ChunkId::of(b"aaaa").unwrap();
        let idc = ChunkId::of(b"cccc").unwrap();
        assert_eq!(cs.refcount(&ida).unwrap(), 2);
        assert_eq!(cs.refcount(&idc).unwrap(), 1);
        let rep = cs.gc(&GcOptions::default()).unwrap();
        assert_eq!((rep.deleted_chunks, rep.unreferenced_chunks), (0, 0));
        assert!(cs.delete_manifest("a").unwrap());
        assert!(!cs.delete_manifest("a").unwrap());
        assert_eq!(cs.refcount(&idc).unwrap(), 0);
        assert_eq!(cs.refcount(&ida).unwrap(), 1);
        let dry = cs
            .gc(&GcOptions {
                dry_run: true,
                ..GcOptions::default()
            })
            .unwrap();
        assert_eq!(
            (dry.deleted_chunks, dry.deleted_bytes, dry.dry_run),
            (1, 4, true)
        );
        assert_eq!(
            mem.list("ckpt/chunks/", None, 100).unwrap().entries.len(),
            4
        );
        let rep = cs.gc(&GcOptions::default()).unwrap();
        assert_eq!((rep.scanned_chunks, rep.live_chunks), (4, 3));
        assert_eq!((rep.deleted_chunks, rep.deleted_bytes), (1, 4));
        assert_eq!(cs.get_blob("b").unwrap(), b"aaaabbbbdddd");
        assert_eq!(
            mem.list("ckpt/chunks/", None, 100).unwrap().entries.len(),
            3
        );
        // idempotente
        assert_eq!(cs.gc(&GcOptions::default()).unwrap().deleted_chunks, 0);
        // tudo removido
        cs.delete_manifest("b").unwrap();
        assert_eq!(cs.gc(&GcOptions::default()).unwrap().deleted_chunks, 3);
    }

    #[test]
    fn gc_max_deletes_and_unknown_objects() {
        let mem = Arc::new(MemoryStore::new());
        let cs = cs_with(&mem, 2);
        put(&cs, "a", b"aabbccdd");
        cs.delete_manifest("a").unwrap();
        mem.put("ckpt/chunks/not-a-chunk", b"?").unwrap();
        let rep = cs
            .gc(&GcOptions {
                max_deletes: 3,
                ..GcOptions::default()
            })
            .unwrap();
        assert_eq!(
            (rep.deleted_chunks, rep.deferred_chunks, rep.skipped_unknown),
            (3, 1, 1)
        );
        assert!(mem.head("ckpt/chunks/not-a-chunk").is_ok());
        assert_eq!(cs.gc(&GcOptions::default()).unwrap().deleted_chunks, 1);
    }

    #[test]
    fn gc_two_phase() {
        let mem = Arc::new(MemoryStore::new());
        let cs = cs_with(&mem, 4);
        put(&cs, "a", b"aaaabbbb");
        cs.delete_manifest("a").unwrap();
        let opts = GcOptions {
            two_phase: true,
            ..GcOptions::default()
        };
        let r1 = cs.gc(&opts).unwrap();
        assert_eq!((r1.unreferenced_chunks, r1.deleted_chunks), (2, 0));
        // reaparece uma referência a "aaaa" entre as execuções
        put(&cs, "c", b"aaaa");
        let r2 = cs.gc(&opts).unwrap();
        assert_eq!(r2.deleted_chunks, 1);
        assert_eq!(cs.get_blob("c").unwrap(), b"aaaa");
    }

    #[test]
    fn gc_aborts_on_corrupt_manifest_or_listing_failure() {
        let mem = Arc::new(MemoryStore::new());
        let cs = cs_with(&mem, 4);
        put(&cs, "a", b"aaaa");
        put(&cs, "b", b"bbbb");
        cs.delete_manifest("b").unwrap();
        mem.put("ckpt/manifests/zzz", b"lixo").unwrap();
        assert!(cs.gc(&GcOptions::default()).is_err());
        assert_eq!(
            mem.list("ckpt/chunks/", None, 100).unwrap().entries.len(),
            2
        );
        mem.delete("ckpt/manifests/zzz").unwrap();
        mem.inject(FaultRule::new(FaultOp::List, FaultKind::FailBefore).with_skip(1));
        assert!(cs.gc(&GcOptions::default()).is_err());
        assert_eq!(
            mem.list("ckpt/chunks/", None, 100).unwrap().entries.len(),
            2
        );
        assert_eq!(cs.get_blob("a").unwrap(), b"aaaa");
    }

    #[test]
    fn corrupt_reads_are_detected() {
        let mem = Arc::new(MemoryStore::new());
        let cs = cs_with(&mem, 4);
        put(&cs, "a", b"aaaabbbb");
        mem.inject(
            FaultRule::new(FaultOp::Get, FaultKind::CorruptRead)
                .with_prefix("ckpt/chunks/")
                .with_skip(1),
        );
        assert!(matches!(cs.get_blob("a"), Err(ObjStoreError::Corrupt(_))));
        // dado realmente adulterado no armazenamento
        let id = ChunkId::of(b"bbbb").unwrap();
        mem.put(&format!("ckpt/chunks/{id}"), b"bXbb").unwrap();
        assert!(matches!(
            cs.verify_blob("a"),
            Err(ObjStoreError::Corrupt(_))
        ));
        assert!(cs.read_range("a", 0, 4).is_ok());
        assert!(cs.read_range("a", 4, 4).is_err());
    }

    #[test]
    fn missing_chunk_is_error_and_put_survives_faults() {
        let mem = Arc::new(MemoryStore::new());
        let cs = cs_with(&mem, 4);
        mem.inject(FaultRule::new(FaultOp::Conditional, FaultKind::FailBefore).with_skip(1));
        assert!(cs
            .put_blob("a", b"aaaabbbb", BTreeMap::new(), &WriteMode::Overwrite)
            .is_err());
        // sem manifesto, os chunks gravados são lixo coletável
        assert!(cs.get_blob("a").unwrap_err().is_not_found());
        assert_eq!(cs.gc(&GcOptions::default()).unwrap().deleted_chunks, 1);
        put(&cs, "a", b"aaaabbbb");
        let id = ChunkId::of(b"aaaa").unwrap();
        mem.delete(&format!("ckpt/chunks/{id}")).unwrap();
        assert!(cs.get_blob("a").unwrap_err().is_not_found());
    }
}
