//! Tipos e funções compartilhados: metadados, limites, validação de chaves, hash estável.

use super::error::{ObjStoreError, Result};

/// Metadados de um objeto.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ObjectMeta {
    /// Chave do objeto.
    pub key: String,
    /// Tamanho em bytes.
    pub size: u64,
    /// Etag derivado do conteúdo (hash de 64 bits + CRC32, em hexadecimal).
    pub etag: String,
}

/// Uma página de listagem.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ListPage {
    /// Entradas em ordem lexicográfica de chave.
    pub entries: Vec<ObjectMeta>,
    /// Token para pedir a página seguinte; `None` quando acabou.
    pub next_token: Option<String>,
}

/// Parte confirmada ao completar um upload multiparte.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CompletedPart {
    /// Número da parte (a partir de 1).
    pub part_number: u32,
    /// Etag devolvido por `upload_part`.
    pub etag: String,
}

/// Limites de recursos de um armazenamento.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoreLimits {
    /// Tamanho máximo de um objeto.
    pub max_object_size: u64,
    /// Tamanho máximo de uma parte multiparte.
    pub max_part_size: u64,
    /// Número máximo de partes por upload (e maior número de parte válido).
    pub max_parts: u32,
    /// Comprimento máximo de uma chave, em bytes.
    pub max_key_len: usize,
    /// Máximo de uploads multiparte simultâneos.
    pub max_uploads: usize,
    /// Máximo de entradas por página de listagem.
    pub max_list_page: usize,
    /// Máximo de chaves examinadas por listagem (apenas `LocalFsStore`).
    pub max_list_scan: usize,
    /// Máximo de bytes totais retidos (apenas `MemoryStore`).
    pub max_total_bytes: u64,
}

impl Default for StoreLimits {
    fn default() -> Self {
        Self {
            max_object_size: 64 << 20,
            max_part_size: 16 << 20,
            max_parts: 1000,
            max_key_len: 512,
            max_uploads: 128,
            max_list_page: 1000,
            max_list_scan: 1_000_000,
            max_total_bytes: 512 << 20,
        }
    }
}

impl StoreLimits {
    /// Valida que todos os limites são positivos e razoáveis.
    pub fn validate(&self) -> Result<()> {
        if self.max_object_size == 0
            || self.max_part_size == 0
            || self.max_parts == 0
            || self.max_key_len == 0
            || self.max_uploads == 0
            || self.max_list_page == 0
            || self.max_list_scan == 0
            || self.max_total_bytes == 0
        {
            return Err(ObjStoreError::InvalidConfig(
                "todos os limites devem ser positivos".into(),
            ));
        }
        if self.max_key_len > 1024 {
            return Err(ObjStoreError::InvalidConfig(
                "max_key_len acima de 1024".into(),
            ));
        }
        Ok(())
    }
}

/// Hash estável de 64 bits (FNV-1a com finalização tipo splitmix64). Não criptográfico.
pub fn stable_hash64(data: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in data {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h ^= data.len() as u64;
    h = (h ^ (h >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    h = (h ^ (h >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    h ^ (h >> 31)
}

/// Etag determinístico do conteúdo: `hash64` (16 hex) + `crc32` (8 hex).
pub fn content_etag(data: &[u8]) -> String {
    format!("{:016x}{:08x}", stable_hash64(data), crc32fast::hash(data))
}

fn bad_key(msg: &str) -> ObjStoreError {
    ObjStoreError::InvalidKey(msg.to_string())
}

fn allowed_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'=' | b'+' | b'@' | b',')
}

fn is_reserved_name(seg: &str) -> bool {
    let stem = seg.split('.').next().unwrap_or(seg).to_ascii_lowercase();
    matches!(stem.as_str(), "con" | "prn" | "aux" | "nul")
        || ((stem.starts_with("com") || stem.starts_with("lpt"))
            && stem.len() == 4
            && stem.as_bytes().get(3).is_some_and(|b| b.is_ascii_digit()))
}

/// Valida uma chave: segmentos separados por `/`, sem segmentos vazios, ocultos (iniciados
/// por `.`), terminados em `.`, nomes reservados do Windows, nem caracteres fora de
/// `[A-Za-z0-9-_.=+@,]`. Isso bloqueia `..`, caminhos absolutos, `\`, `:` e bytes nulos.
pub fn validate_key(key: &str, max_len: usize) -> Result<()> {
    if key.is_empty() {
        return Err(bad_key("chave vazia"));
    }
    if key.len() > max_len {
        return Err(bad_key("chave longa demais"));
    }
    for seg in key.split('/') {
        if seg.is_empty() {
            return Err(bad_key("segmento vazio (barra inicial, final ou dupla)"));
        }
        if seg.len() > 255 {
            return Err(bad_key("segmento longo demais"));
        }
        if seg.starts_with('.') {
            return Err(bad_key("segmento iniciado por '.' (inclui '.' e '..')"));
        }
        if seg.ends_with('.') {
            return Err(bad_key("segmento terminado em '.'"));
        }
        if !seg.bytes().all(allowed_byte) {
            return Err(bad_key("caractere não permitido"));
        }
        if is_reserved_name(seg) {
            return Err(bad_key("nome reservado"));
        }
    }
    Ok(())
}

/// Valida um prefixo de listagem (pode ser vazio, parcial ou terminar em `/`).
pub fn validate_prefix(prefix: &str, max_len: usize) -> Result<()> {
    if prefix.is_empty() {
        return Ok(());
    }
    if prefix.len() > max_len {
        return Err(bad_key("prefixo longo demais"));
    }
    if prefix.starts_with('/') || prefix.contains("//") {
        return Err(bad_key("prefixo com barras inválidas"));
    }
    if prefix.starts_with('.') || prefix.contains("/.") {
        return Err(bad_key("prefixo com segmento oculto"));
    }
    if !prefix.bytes().all(|b| allowed_byte(b) || b == b'/') {
        return Err(bad_key("caractere não permitido no prefixo"));
    }
    Ok(())
}

/// Calcula `[início, fim)` de uma leitura parcial, truncando o fim ao tamanho do objeto.
pub fn range_bounds(start: u64, len: u64, size: u64) -> Result<(u64, u64)> {
    if start > size {
        return Err(ObjStoreError::InvalidRange(format!(
            "início {start} além do tamanho {size}"
        )));
    }
    Ok((start, start.saturating_add(len).min(size)))
}

/// Valida o número de uma parte contra `max_parts`.
pub fn check_part_number(n: u32, limits: &StoreLimits) -> Result<()> {
    if n == 0 || n > limits.max_parts {
        return Err(ObjStoreError::InvalidPart(format!(
            "número de parte {n} fora de 1..={}",
            limits.max_parts
        )));
    }
    Ok(())
}

/// Valida a lista de partes de `complete_multipart`: não vazia, estritamente crescente.
pub fn validate_completion(parts: &[CompletedPart], limits: &StoreLimits) -> Result<()> {
    if parts.is_empty() {
        return Err(ObjStoreError::InvalidPart("lista de partes vazia".into()));
    }
    let mut last = 0u32;
    for p in parts {
        check_part_number(p.part_number, limits)?;
        if p.part_number <= last {
            return Err(ObjStoreError::InvalidPart(
                "partes devem estar em ordem estritamente crescente".into(),
            ));
        }
        last = p.part_number;
    }
    Ok(())
}

/// Formata um id de upload.
pub fn format_upload_id(n: u64) -> String {
    format!("up-{n}")
}

/// Interpreta um id de upload canônico (`up-<n>`); `None` se malformado.
pub fn parse_upload_id(id: &str) -> Option<u64> {
    let n: u64 = id.strip_prefix("up-")?.parse().ok()?;
    if format_upload_id(n) == id {
        Some(n)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hash_is_stable_and_sensitive() {
        assert_eq!(stable_hash64(b"abc"), stable_hash64(b"abc"));
        assert_ne!(stable_hash64(b"abc"), stable_hash64(b"abd"));
        assert_ne!(stable_hash64(b""), stable_hash64(b"\0"));
        assert_eq!(content_etag(b"x").len(), 24);
        assert_ne!(content_etag(b"x"), content_etag(b"y"));
    }

    #[test]
    fn valid_keys() {
        for k in ["a", "a/b/c.txt", "ckpt/chunks/0a-1", "x=1,y+2@z", "Aa_9-.b"] {
            assert!(validate_key(k, 512).is_ok(), "{k}");
        }
    }

    #[test]
    fn invalid_keys() {
        let long = "a".repeat(600);
        for k in [
            "",
            "/a",
            "a/",
            "a//b",
            "../x",
            "a/../b",
            "a/./b",
            ".hidden",
            "a/.tmp",
            "a\\b",
            "C:/x",
            "a:b",
            "a.",
            "con",
            "NUL.txt",
            "com1",
            "lpt9.x",
            "a b",
            "é",
            "a\0b",
            long.as_str(),
        ] {
            assert!(
                matches!(validate_key(k, 512), Err(ObjStoreError::InvalidKey(_))),
                "{k:?}"
            );
        }
        assert!(validate_key("com10", 512).is_ok());
        assert!(validate_key("abc", 2).is_err());
    }

    #[test]
    fn prefixes() {
        for p in ["", "a", "a/", "a/b", "ckpt/chunks/"] {
            assert!(validate_prefix(p, 512).is_ok(), "{p}");
        }
        for p in ["/", "/a", "a//", ".", "..", "a/..", "a/.x", "a\\", "é"] {
            assert!(validate_prefix(p, 512).is_err(), "{p}");
        }
    }

    #[test]
    fn ranges() {
        assert_eq!(range_bounds(2, 3, 10).unwrap(), (2, 5));
        assert_eq!(range_bounds(8, 100, 10).unwrap(), (8, 10));
        assert_eq!(range_bounds(10, 5, 10).unwrap(), (10, 10));
        assert_eq!(range_bounds(1, u64::MAX, 10).unwrap(), (1, 10));
        assert!(range_bounds(11, 1, 10).is_err());
    }

    #[test]
    fn completion_rules() {
        let l = StoreLimits {
            max_parts: 3,
            ..StoreLimits::default()
        };
        let p = |n: u32| CompletedPart {
            part_number: n,
            etag: String::new(),
        };
        assert!(validate_completion(&[p(1), p(3)], &l).is_ok());
        assert!(validate_completion(&[], &l).is_err());
        assert!(validate_completion(&[p(2), p(1)], &l).is_err());
        assert!(validate_completion(&[p(1), p(1)], &l).is_err());
        assert!(validate_completion(&[p(0)], &l).is_err());
        assert!(validate_completion(&[p(4)], &l).is_err());
    }

    #[test]
    fn upload_ids() {
        assert_eq!(parse_upload_id(&format_upload_id(42)), Some(42));
        for bad in [
            "", "up-", "up-x", "up-007", "../x", "up--1", "UP-1", "up-1/..",
        ] {
            assert_eq!(parse_upload_id(bad), None, "{bad}");
        }
    }

    #[test]
    fn limits_validation() {
        assert!(StoreLimits::default().validate().is_ok());
        let l = StoreLimits {
            max_parts: 0,
            ..StoreLimits::default()
        };
        assert!(l.validate().is_err());
        let l = StoreLimits {
            max_key_len: 5000,
            ..StoreLimits::default()
        };
        assert!(l.validate().is_err());
    }
}
