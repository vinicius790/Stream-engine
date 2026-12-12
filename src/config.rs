//! Configuração opcional de pipeline em arquivo (TOML ou JSON).
//!
//! O formato é escolhido pela extensão: `.json` → JSON; qualquer outra → TOML.
//! Todos os campos são opcionais; flags explícitas da CLI têm precedência.
//! Campos desconhecidos são rejeitados (`deny_unknown_fields`) e a validação devolve
//! erros tipados ([`ConfigError`]), convertidos em `StreamError::Pipeline` na API pública.
//!
//! ```toml
//! window = "tumbling"     # "tumbling" | "sliding" | "session"
//! window_ms = 1000          # tamanho (tumbling/sliding)
//! # slide_ms = 500          # obrigatório (e só aceito) com window = "sliding"
//! # session_gap_ms = 300    # obrigatório (e só aceito) com window = "session"
//! agg = "sum"                # "count" | "sum" | "min" | "max" | "avg"
//! allowed_lateness_ms = 200
//! out_of_orderness_ms = 100
//! auto_watermark = true
//! checkpoint_every = 500
//! checkpoint_dir = "data/checkpoints"
//! output = "out.ndjson"
//! offsets = "data/offsets/offsets.json"
//!
//! [source]
//! kind = "file"              # "file" | "socket"
//! path = "data/input.ndjson"
//! ```

use crate::error::{Result, StreamError};
use crate::operator::AggregateFn;
use crate::pipeline::{PipelineConfig, WindowKind};
use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use thiserror::Error;

/// Tamanho máximo de um arquivo de config (bytes). Arquivos maiores nem são lidos.
pub const MAX_CONFIG_BYTES: u64 = 1 << 20;

/// Máximo de janelas sliding simultâneas por elemento (`window_ms / slide_ms`).
///
/// Cada record é atribuído a `ceil(window_ms / slide_ms)` janelas; sem teto, uma config
/// como `window_ms = 10^12, slide_ms = 1` faria cada record criar 10^12 entradas de estado.
pub const MAX_PANES: i64 = 10_000;

/// Erro tipado de configuração.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ConfigError {
    #[error("config: arquivo grande demais ({size} bytes; máximo {max})")]
    TooLarge { size: u64, max: u64 },
    #[error("config: {format} inválido: {message}")]
    Parse {
        format: &'static str,
        message: String,
    },
    #[error("config: {field} deve ser {expected} (recebido {value})")]
    OutOfRange {
        field: &'static str,
        expected: &'static str,
        value: i64,
    },
    #[error("config: {field} é obrigatório com {context}")]
    Missing {
        field: &'static str,
        context: &'static str,
    },
    #[error("config: {field} não se aplica com {context}")]
    NotApplicable {
        field: &'static str,
        context: &'static str,
    },
    #[error("config: slide_ms ({slide_ms}) não pode exceder window_ms ({window_ms})")]
    SlideExceedsWindow { slide_ms: i64, window_ms: i64 },
    #[error("config: window_ms/slide_ms = {panes} janelas por elemento (máximo {max})")]
    TooManyPanes { panes: i64, max: i64 },
}

impl From<ConfigError> for StreamError {
    fn from(e: ConfigError) -> Self {
        StreamError::Pipeline(e.to_string())
    }
}

/// Agregação aceita no arquivo de config.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AggKind {
    Count,
    Sum,
    Min,
    Max,
    Avg,
}

impl From<AggKind> for AggregateFn {
    fn from(a: AggKind) -> Self {
        match a {
            AggKind::Count => AggregateFn::Count,
            AggKind::Sum => AggregateFn::Sum,
            AggKind::Min => AggregateFn::Min,
            AggKind::Max => AggregateFn::Max,
            AggKind::Avg => AggregateFn::Avg,
        }
    }
}

/// Tipo de janela no arquivo de config.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WindowKindCfg {
    #[default]
    Tumbling,
    Sliding,
    Session,
}

/// Versão tipada de [`resolve_window_kind`].
pub fn check_window_kind(
    kind: WindowKindCfg,
    window_ms: i64,
    slide_ms: Option<i64>,
    session_gap_ms: Option<i64>,
) -> std::result::Result<WindowKind, ConfigError> {
    if window_ms <= 0 {
        return Err(ConfigError::OutOfRange {
            field: "window_ms",
            expected: "> 0",
            value: window_ms,
        });
    }
    match kind {
        WindowKindCfg::Tumbling => Ok(WindowKind::Tumbling),
        WindowKindCfg::Sliding => {
            let s = slide_ms.ok_or(ConfigError::Missing {
                field: "slide_ms",
                context: "window = \"sliding\"",
            })?;
            if s <= 0 {
                return Err(ConfigError::OutOfRange {
                    field: "slide_ms",
                    expected: "> 0",
                    value: s,
                });
            }
            if s > window_ms {
                return Err(ConfigError::SlideExceedsWindow {
                    slide_ms: s,
                    window_ms,
                });
            }
            // ceil(window_ms / slide_ms) sem overflow (ambos > 0).
            let panes = window_ms / s + i64::from(window_ms % s != 0);
            if panes > MAX_PANES {
                return Err(ConfigError::TooManyPanes {
                    panes,
                    max: MAX_PANES,
                });
            }
            Ok(WindowKind::Sliding { slide_ms: s })
        }
        WindowKindCfg::Session => {
            let g = session_gap_ms.ok_or(ConfigError::Missing {
                field: "session_gap_ms",
                context: "window = \"session\"",
            })?;
            if g <= 0 {
                return Err(ConfigError::OutOfRange {
                    field: "session_gap_ms",
                    expected: "> 0",
                    value: g,
                });
            }
            Ok(WindowKind::Session { gap_ms: g })
        }
    }
}

/// Resolve `WindowKind` a partir do tipo + parâmetros, validando a combinação.
/// Compartilhado por config e CLI.
pub fn resolve_window_kind(
    kind: WindowKindCfg,
    window_ms: i64,
    slide_ms: Option<i64>,
    session_gap_ms: Option<i64>,
) -> Result<WindowKind> {
    Ok(check_window_kind(
        kind,
        window_ms,
        slide_ms,
        session_gap_ms,
    )?)
}

/// Tipo de fonte no arquivo de config.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SourceKindCfg {
    #[default]
    File,
    Socket,
}

/// Seção `[source]`.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceConfig {
    #[serde(default)]
    pub kind: SourceKindCfg,
    /// Arquivo NDJSON (kind = "file").
    pub path: Option<PathBuf>,
    /// host:port (kind = "socket").
    pub addr: Option<String>,
}

/// Conteúdo do arquivo de config (todos os campos opcionais).
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileConfig {
    pub window: Option<WindowKindCfg>,
    pub window_ms: Option<i64>,
    pub slide_ms: Option<i64>,
    pub session_gap_ms: Option<i64>,
    pub agg: Option<AggKind>,
    pub allowed_lateness_ms: Option<i64>,
    pub out_of_orderness_ms: Option<i64>,
    pub auto_watermark: Option<bool>,
    pub checkpoint_every: Option<usize>,
    pub checkpoint_dir: Option<PathBuf>,
    pub output: Option<PathBuf>,
    pub offsets: Option<PathBuf>,
    pub source: Option<SourceConfig>,
}

impl FileConfig {
    /// Carrega de arquivo (TOML, ou JSON se extensão `.json`) e valida.
    ///
    /// Arquivos acima de [`MAX_CONFIG_BYTES`] são rejeitados antes da leitura.
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let file = fs::File::open(path)?;
        let size = file.metadata()?.len();
        if size > MAX_CONFIG_BYTES {
            return Err(ConfigError::TooLarge {
                size,
                max: MAX_CONFIG_BYTES,
            }
            .into());
        }
        // `take` protege também contra arquivos que crescem entre o stat e a leitura.
        let mut raw = String::new();
        file.take(MAX_CONFIG_BYTES + 1).read_to_string(&mut raw)?;
        if raw.len() as u64 > MAX_CONFIG_BYTES {
            return Err(ConfigError::TooLarge {
                size: raw.len() as u64,
                max: MAX_CONFIG_BYTES,
            }
            .into());
        }
        let is_json = path
            .extension()
            .is_some_and(|e| e.eq_ignore_ascii_case("json"));
        let cfg = if is_json {
            Self::from_json_str(&raw)?
        } else {
            Self::from_toml_str(&raw)?
        };
        cfg.validate()?;
        Ok(cfg)
    }

    /// Faz o parse de TOML (sem validar a semântica).
    pub fn from_toml_str(s: &str) -> Result<Self> {
        toml::from_str(s).map_err(|e| {
            ConfigError::Parse {
                format: "TOML",
                message: e.to_string(),
            }
            .into()
        })
    }

    /// Faz o parse de JSON (sem validar a semântica).
    pub fn from_json_str(s: &str) -> Result<Self> {
        serde_json::from_str(s).map_err(|e| {
            ConfigError::Parse {
                format: "JSON",
                message: e.to_string(),
            }
            .into()
        })
    }

    /// Checagens semânticas (sem tocar no sistema de arquivos).
    pub fn validate(&self) -> Result<()> {
        Ok(self.check()?)
    }

    /// Versão tipada de [`Self::validate`].
    pub fn check(&self) -> std::result::Result<(), ConfigError> {
        let kind = self.window.unwrap_or_default();
        check_window_kind(
            kind,
            self.window_ms
                .unwrap_or(PipelineConfig::default().window_ms),
            self.slide_ms,
            self.session_gap_ms,
        )?;
        if self.slide_ms.is_some() && kind != WindowKindCfg::Sliding {
            return Err(ConfigError::NotApplicable {
                field: "slide_ms",
                context: "window diferente de \"sliding\"",
            });
        }
        if self.session_gap_ms.is_some() && kind != WindowKindCfg::Session {
            return Err(ConfigError::NotApplicable {
                field: "session_gap_ms",
                context: "window diferente de \"session\"",
            });
        }
        for (field, value) in [
            ("allowed_lateness_ms", self.allowed_lateness_ms),
            ("out_of_orderness_ms", self.out_of_orderness_ms),
        ] {
            if let Some(v) = value.filter(|v| *v < 0) {
                return Err(ConfigError::OutOfRange {
                    field,
                    expected: ">= 0",
                    value: v,
                });
            }
        }
        if self.checkpoint_every == Some(0) {
            return Err(ConfigError::OutOfRange {
                field: "checkpoint_every",
                expected: "> 0",
                value: 0,
            });
        }
        if let Some(src) = &self.source {
            match src.kind {
                SourceKindCfg::File if src.path.is_none() => {
                    return Err(ConfigError::Missing {
                        field: "source.path",
                        context: "kind = \"file\"",
                    })
                }
                SourceKindCfg::File if src.addr.is_some() => {
                    return Err(ConfigError::NotApplicable {
                        field: "source.addr",
                        context: "kind = \"file\"",
                    })
                }
                SourceKindCfg::Socket if src.addr.is_none() => {
                    return Err(ConfigError::Missing {
                        field: "source.addr",
                        context: "kind = \"socket\"",
                    })
                }
                SourceKindCfg::Socket if src.path.is_some() => {
                    return Err(ConfigError::NotApplicable {
                        field: "source.path",
                        context: "kind = \"socket\"",
                    })
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Aplica sobre os defaults de `PipelineConfig`.
    ///
    /// Assume `validate()` ok; uma combinação de janela inválida cai em tumbling
    /// (`load` sempre valida antes).
    pub fn to_pipeline_config(&self) -> PipelineConfig {
        let d = PipelineConfig::default();
        let window_ms = self.window_ms.unwrap_or(d.window_ms);
        PipelineConfig {
            window: check_window_kind(
                self.window.unwrap_or_default(),
                window_ms,
                self.slide_ms,
                self.session_gap_ms,
            )
            .unwrap_or_default(),
            window_ms,
            agg: self.agg.map(Into::into).unwrap_or(d.agg),
            auto_watermark: self.auto_watermark.unwrap_or(d.auto_watermark),
            allowed_lateness_ms: self.allowed_lateness_ms.unwrap_or(d.allowed_lateness_ms),
            out_of_orderness_ms: self.out_of_orderness_ms.unwrap_or(d.out_of_orderness_ms),
            checkpoint_every: self
                .checkpoint_every
                .or(self.checkpoint_dir.as_ref().map(|_| 1000)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn checked(toml_src: &str) -> std::result::Result<(), ConfigError> {
        let c = FileConfig::from_toml_str(toml_src).expect("parse");
        c.check()
    }

    #[test]
    fn parse_toml_full() {
        let c = FileConfig::from_toml_str(
            "window_ms = 500\nagg = \"sum\"\ncheckpoint_every = 10\n[source]\nkind = \"file\"\npath = \"in.ndjson\"\n",
        )
        .unwrap();
        c.validate().unwrap();
        let p = c.to_pipeline_config();
        assert_eq!(p.window_ms, 500);
        assert_eq!(p.agg, AggregateFn::Sum);
        assert_eq!(p.checkpoint_every, Some(10));
    }

    #[test]
    fn parse_json_and_defaults() {
        let c = FileConfig::from_json_str(r#"{"agg":"count"}"#).unwrap();
        let p = c.to_pipeline_config();
        assert_eq!(p.window_ms, PipelineConfig::default().window_ms);
    }

    #[test]
    fn all_aggregations_are_accepted() {
        for (name, agg) in [
            ("count", AggregateFn::Count),
            ("sum", AggregateFn::Sum),
            ("min", AggregateFn::Min),
            ("max", AggregateFn::Max),
            ("avg", AggregateFn::Avg),
        ] {
            let c = FileConfig::from_toml_str(&format!("agg = \"{name}\"")).unwrap();
            assert_eq!(c.to_pipeline_config().agg, agg);
        }
        assert!(FileConfig::from_toml_str("agg = \"median\"").is_err());
    }

    #[test]
    fn window_kinds_parse_and_validate() {
        let c = FileConfig::from_toml_str("window = \"sliding\"\nwindow_ms = 1000\nslide_ms = 250")
            .unwrap();
        c.validate().unwrap();
        assert_eq!(
            c.to_pipeline_config().window,
            WindowKind::Sliding { slide_ms: 250 }
        );
        let c = FileConfig::from_json_str(r#"{"window":"session","session_gap_ms":300}"#).unwrap();
        c.validate().unwrap();
        assert_eq!(
            c.to_pipeline_config().window,
            WindowKind::Session { gap_ms: 300 }
        );
        for bad in [
            "window = \"sliding\"",
            "window = \"sliding\"\nwindow_ms = 100\nslide_ms = 200",
            "window = \"sliding\"\nslide_ms = 0",
            "window = \"session\"",
            "window = \"session\"\nsession_gap_ms = -1",
            "window = \"hopping\"",
        ] {
            let r = FileConfig::from_toml_str(bad).and_then(|c| c.validate());
            assert!(r.is_err(), "deveria rejeitar: {bad}");
        }
        assert_eq!(
            FileConfig::default().to_pipeline_config().window,
            WindowKind::Tumbling
        );
    }

    #[test]
    fn typed_errors_for_each_rule() {
        assert_eq!(
            checked("window_ms = 0"),
            Err(ConfigError::OutOfRange {
                field: "window_ms",
                expected: "> 0",
                value: 0
            })
        );
        assert_eq!(
            checked("window = \"sliding\""),
            Err(ConfigError::Missing {
                field: "slide_ms",
                context: "window = \"sliding\""
            })
        );
        assert_eq!(
            checked("window = \"sliding\"\nwindow_ms = 100\nslide_ms = 200"),
            Err(ConfigError::SlideExceedsWindow {
                slide_ms: 200,
                window_ms: 100
            })
        );
        assert!(matches!(
            checked("slide_ms = 100"),
            Err(ConfigError::NotApplicable {
                field: "slide_ms",
                ..
            })
        ));
        assert!(matches!(
            checked("allowed_lateness_ms = -1"),
            Err(ConfigError::OutOfRange {
                field: "allowed_lateness_ms",
                value: -1,
                ..
            })
        ));
        assert!(matches!(
            checked("checkpoint_every = 0"),
            Err(ConfigError::OutOfRange {
                field: "checkpoint_every",
                ..
            })
        ));
        assert!(matches!(
            checked("[source]\nkind = \"file\"\npath = \"a\"\naddr = \"h:1\""),
            Err(ConfigError::NotApplicable {
                field: "source.addr",
                ..
            })
        ));
        assert!(matches!(
            FileConfig::from_toml_str("nope = 1").map(|_| ()),
            Err(StreamError::Pipeline(_))
        ));
    }

    #[test]
    fn sliding_pane_count_is_bounded() {
        assert_eq!(
            check_window_kind(WindowKindCfg::Sliding, 1_000_000_000_000, Some(1), None),
            Err(ConfigError::TooManyPanes {
                panes: 1_000_000_000_000,
                max: MAX_PANES
            })
        );
        // No limite exato é aceito; ceil conta janelas parciais.
        assert!(check_window_kind(WindowKindCfg::Sliding, MAX_PANES, Some(1), None).is_ok());
        assert!(matches!(
            check_window_kind(WindowKindCfg::Sliding, MAX_PANES * 2 + 1, Some(2), None),
            Err(ConfigError::TooManyPanes { panes, .. }) if panes == MAX_PANES + 1
        ));
        assert!(resolve_window_kind(WindowKindCfg::Sliding, i64::MAX, Some(1), None).is_err());
    }

    #[test]
    fn rejects_bad_values() {
        assert!(FileConfig::from_toml_str("window_ms = 0")
            .unwrap()
            .validate()
            .is_err());
        assert!(FileConfig::from_toml_str("[source]\nkind = \"socket\"")
            .unwrap()
            .validate()
            .is_err());
        assert!(FileConfig::from_toml_str("unknown_field = 1").is_err());
        assert!(FileConfig::from_toml_str("[source]\npath = \"x\"\nextra = 1").is_err());
    }

    #[test]
    fn load_rejects_oversized_file_before_parsing() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("big.toml");
        let mut body = String::from("window_ms = 1000\n");
        while (body.len() as u64) <= MAX_CONFIG_BYTES {
            body.push_str("# preenchimento .............................................\n");
        }
        fs::write(&p, body).unwrap();
        let err = FileConfig::load(&p).unwrap_err();
        assert!(matches!(err, StreamError::Pipeline(_)), "{err:?}");
    }
}
