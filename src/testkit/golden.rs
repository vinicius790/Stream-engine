//! Arquivos *golden*: comparação e atualização de saídas esperadas em disco.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use super::error::{Result, TestkitError};

/// Tamanho máximo padrão de um arquivo golden (16 MiB).
const DEFAULT_MAX_BYTES: usize = 16 * 1024 * 1024;

/// Modo de operação do golden.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum GoldenMode {
    /// Compara e falha se divergir ou se o arquivo não existir.
    #[default]
    Compare,
    /// Cria ou sobrescreve o arquivo com o conteúdo atual.
    Update,
}

/// Resultado de uma verificação bem-sucedida.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GoldenOutcome {
    /// Conteúdo idêntico ao golden.
    Matched,
    /// Golden criado (não existia; modo `Update`).
    Created,
    /// Golden sobrescrito (divergia; modo `Update`).
    Updated,
}

/// Diretório de goldens.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GoldenStore {
    root: PathBuf,
    max_bytes: usize,
}

fn io_err(e: io::Error) -> TestkitError {
    TestkitError::Io(e.to_string())
}

/// Normaliza quebras de linha para `\n`.
fn normalize(s: &str) -> String {
    s.replace("\r\n", "\n")
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && !name.starts_with('.')
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
}

/// Primeira linha divergente (base 1) com os textos esperado e obtido.
fn first_diff(expected: &str, actual: &str) -> (usize, String, String) {
    let e: Vec<&str> = expected.split('\n').collect();
    let a: Vec<&str> = actual.split('\n').collect();
    for i in 0..e.len().max(a.len()) {
        let el = e.get(i).copied();
        let al = a.get(i).copied();
        if el != al {
            return (
                i + 1,
                el.unwrap_or("<fim>").to_string(),
                al.unwrap_or("<fim>").to_string(),
            );
        }
    }
    (0, String::new(), String::new())
}

impl GoldenStore {
    /// Usa `root` como diretório (criado se necessário).
    pub fn new(root: impl Into<PathBuf>) -> Result<Self> {
        let root = root.into();
        fs::create_dir_all(&root).map_err(io_err)?;
        Ok(GoldenStore {
            root,
            max_bytes: DEFAULT_MAX_BYTES,
        })
    }

    /// Cria `temp_dir()/testkit_golden/<label>`.
    pub fn in_temp(label: &str) -> Result<Self> {
        if !valid_name(label) {
            return Err(TestkitError::InvalidName(label.to_string()));
        }
        Self::new(std::env::temp_dir().join("testkit_golden").join(label))
    }

    /// Define o tamanho máximo aceito para um golden.
    pub fn with_max_bytes(mut self, max_bytes: usize) -> Self {
        self.max_bytes = max_bytes;
        self
    }

    /// Diretório raiz.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Caminho do golden `name` (extensão `.golden`); rejeita nomes com separadores.
    pub fn path_for(&self, name: &str) -> Result<PathBuf> {
        if !valid_name(name) {
            return Err(TestkitError::InvalidName(name.to_string()));
        }
        Ok(self.root.join(format!("{name}.golden")))
    }

    fn read_optional(&self, path: &Path) -> Result<Option<String>> {
        match fs::metadata(path) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(io_err(e)),
            Ok(m) => {
                if m.len() > self.max_bytes as u64 {
                    return Err(TestkitError::CapacityExceeded {
                        limit: self.max_bytes,
                    });
                }
                let text = fs::read_to_string(path).map_err(io_err)?;
                Ok(Some(normalize(&text)))
            }
        }
    }

    /// Lê o golden `name`, se existir.
    pub fn read(&self, name: &str) -> Result<Option<String>> {
        let path = self.path_for(name)?;
        self.read_optional(&path)
    }

    /// Compara `actual` com o golden `name` ou o atualiza, conforme `mode`.
    pub fn check(&self, name: &str, actual: &str, mode: GoldenMode) -> Result<GoldenOutcome> {
        let path = self.path_for(name)?;
        let actual = normalize(actual);
        if actual.len() > self.max_bytes {
            return Err(TestkitError::CapacityExceeded {
                limit: self.max_bytes,
            });
        }
        match self.read_optional(&path)? {
            Some(expected) if expected == actual => Ok(GoldenOutcome::Matched),
            Some(expected) => match mode {
                GoldenMode::Compare => {
                    let (line, e, a) = first_diff(&expected, &actual);
                    Err(TestkitError::GoldenMismatch {
                        name: name.to_string(),
                        line,
                        expected: e,
                        actual: a,
                    })
                }
                GoldenMode::Update => {
                    fs::write(&path, actual).map_err(io_err)?;
                    Ok(GoldenOutcome::Updated)
                }
            },
            None => match mode {
                GoldenMode::Compare => Err(TestkitError::GoldenMissing(path.display().to_string())),
                GoldenMode::Update => {
                    fs::write(&path, actual).map_err(io_err)?;
                    Ok(GoldenOutcome::Created)
                }
            },
        }
    }

    /// Remove o diretório inteiro (limpeza de testes).
    pub fn cleanup(&self) -> Result<()> {
        match fs::remove_dir_all(&self.root) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => Err(io_err(e)),
            _ => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store(tag: &str) -> GoldenStore {
        GoldenStore::in_temp(&format!("unit_{}_{tag}", std::process::id())).unwrap()
    }

    #[test]
    fn create_match_update_cycle() {
        let s = store("cycle");
        assert_eq!(
            s.check("a", "x\ny", GoldenMode::Update).unwrap(),
            GoldenOutcome::Created
        );
        assert_eq!(
            s.check("a", "x\ny", GoldenMode::Compare).unwrap(),
            GoldenOutcome::Matched
        );
        assert_eq!(
            s.check("a", "x\nz", GoldenMode::Update).unwrap(),
            GoldenOutcome::Updated
        );
        assert_eq!(s.read("a").unwrap().as_deref(), Some("x\nz"));
        s.cleanup().unwrap();
        s.cleanup().unwrap();
    }

    #[test]
    fn compare_errors() {
        let s = store("errors");
        assert!(matches!(
            s.check("m", "v", GoldenMode::Compare),
            Err(TestkitError::GoldenMissing(_))
        ));
        s.check("m", "l1\nl2\nl3", GoldenMode::Update).unwrap();
        match s.check("m", "l1\nXX\nl3", GoldenMode::Compare) {
            Err(TestkitError::GoldenMismatch {
                line,
                expected,
                actual,
                ..
            }) => {
                assert_eq!((line, expected.as_str(), actual.as_str()), (2, "l2", "XX"));
            }
            other => panic!("inesperado: {other:?}"),
        }
        // arquivo mais curto: diferença no fim
        match s.check("m", "l1\nl2", GoldenMode::Compare) {
            Err(TestkitError::GoldenMismatch { line, actual, .. }) => {
                assert_eq!((line, actual.as_str()), (3, "<fim>"));
            }
            other => panic!("inesperado: {other:?}"),
        }
        s.cleanup().unwrap();
    }

    #[test]
    fn crlf_is_normalized() {
        let s = store("crlf");
        s.check("c", "a\r\nb", GoldenMode::Update).unwrap();
        assert_eq!(
            s.check("c", "a\nb", GoldenMode::Compare).unwrap(),
            GoldenOutcome::Matched
        );
        s.cleanup().unwrap();
    }

    #[test]
    fn invalid_names_are_rejected() {
        let s = store("names");
        for bad in ["", "../x", "a/b", "a\\b", ".hidden", "sp ace"] {
            assert!(matches!(s.path_for(bad), Err(TestkitError::InvalidName(_))));
        }
        assert!(GoldenStore::in_temp("../evil").is_err());
        assert!(s.path_for("ok_name-1.v2").is_ok());
        assert!(s.root().starts_with(std::env::temp_dir()));
        s.cleanup().unwrap();
    }

    #[test]
    fn size_cap_is_enforced() {
        let s = store("cap").with_max_bytes(4);
        assert_eq!(
            s.check("big", "12345", GoldenMode::Update),
            Err(TestkitError::CapacityExceeded { limit: 4 })
        );
        let big = store("cap2");
        big.check("g", "123456", GoldenMode::Update).unwrap();
        let small = GoldenStore::new(big.root()).unwrap().with_max_bytes(3);
        assert!(matches!(
            small.read("g"),
            Err(TestkitError::CapacityExceeded { .. })
        ));
        s.cleanup().unwrap();
        big.cleanup().unwrap();
    }

    #[test]
    fn default_mode_is_compare() {
        assert_eq!(GoldenMode::default(), GoldenMode::Compare);
    }
}
