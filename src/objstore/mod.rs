//! Armazenamento de objetos: trait `ObjectStore`, implementações local e em memória,
//! e `ChunkStore` para checkpoints incrementais endereçados por conteúdo.
//!
//! # Visão geral
//!
//! - [`ObjectStore`]: `put`, `get`, `get_range`, `head`, `list` (prefixo + paginação),
//!   `delete`, escritas condicionais por etag (`put_if_match`, `put_if_absent`) e upload
//!   multiparte (`create_multipart`, `upload_part`, `complete_multipart`, `abort_multipart`).
//! - [`LocalFsStore`]: sistema de arquivos com validação de chaves contra *path traversal* e
//!   escrita `tmp + fsync + rename` atômica.
//! - [`MemoryStore`]: em memória, com falhas injetáveis (determinísticas) para testes.
//! - [`ChunkStore`]: chunks endereçados por conteúdo (hash64 + CRC32), manifestos,
//!   contagem de referências e GC *mark-and-sweep* que nunca remove chunks referenciados.
//!
//! Todos os tamanhos são limitados por [`StoreLimits`] / [`ChunkConfig`].
//!
//! ```text
//! let store = MemoryStore::new();
//! store.put("a/b", b"dados")?;
//! assert_eq!(store.get("a/b")?, b"dados");
//! let page = store.list("a/", None, 100)?;
//! ```

pub mod chunk;
pub mod error;
pub mod local;
pub mod memory;
pub mod types;

pub use chunk::{
    ChunkConfig, ChunkId, ChunkStore, GcOptions, GcReport, Manifest, PutReport, WriteMode,
};
pub use error::{ObjStoreError, Result};
pub use local::LocalFsStore;
pub use memory::{FaultKind, FaultOp, FaultRule, MemoryStore};
pub use types::{
    content_etag, stable_hash64, validate_key, validate_prefix, CompletedPart, ListPage,
    ObjectMeta, StoreLimits,
};

/// Interface de armazenamento de objetos (semântica estilo S3, com chaves hierárquicas).
///
/// Implementações devem ser seguras entre threads. Chaves inválidas resultam em
/// [`ObjStoreError::InvalidKey`].
pub trait ObjectStore: Send + Sync {
    /// Grava (ou substitui) um objeto e devolve seus metadados.
    fn put(&self, key: &str, data: &[u8]) -> Result<ObjectMeta>;

    /// Lê o objeto inteiro.
    fn get(&self, key: &str) -> Result<Vec<u8>>;

    /// Lê `len` bytes a partir de `start`; o fim é truncado ao tamanho do objeto.
    /// `start` além do tamanho é [`ObjStoreError::InvalidRange`].
    fn get_range(&self, key: &str, start: u64, len: u64) -> Result<Vec<u8>>;

    /// Metadados do objeto.
    fn head(&self, key: &str) -> Result<ObjectMeta>;

    /// Lista objetos cujo nome começa com `prefix`, em ordem lexicográfica.
    /// `token` é o `next_token` da página anterior; `limit` é limitado a `1..=max_list_page`.
    fn list(&self, prefix: &str, token: Option<&str>, limit: usize) -> Result<ListPage>;

    /// Remove o objeto (idempotente). Devolve `true` se existia.
    fn delete(&self, key: &str) -> Result<bool>;

    /// Substitui o objeto somente se o etag atual for `expected_etag`.
    /// Objeto ausente: `NotFound`; etag diferente: `PreconditionFailed`.
    fn put_if_match(&self, key: &str, data: &[u8], expected_etag: &str) -> Result<ObjectMeta>;

    /// Cria o objeto somente se ainda não existir (senão `PreconditionFailed`).
    fn put_if_absent(&self, key: &str, data: &[u8]) -> Result<ObjectMeta>;

    /// Inicia um upload multiparte e devolve seu id.
    fn create_multipart(&self, key: &str) -> Result<String>;

    /// Envia a parte `part_number` (1..=max_parts); reenviar substitui. Devolve o etag da parte.
    fn upload_part(
        &self,
        key: &str,
        upload_id: &str,
        part_number: u32,
        data: &[u8],
    ) -> Result<String>;

    /// Conclui o upload montando as partes na ordem dada (estritamente crescente).
    fn complete_multipart(
        &self,
        key: &str,
        upload_id: &str,
        parts: &[CompletedPart],
    ) -> Result<ObjectMeta>;

    /// Cancela o upload descartando suas partes.
    fn abort_multipart(&self, key: &str, upload_id: &str) -> Result<()>;
}
