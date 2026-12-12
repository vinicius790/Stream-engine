//! Jobs declarativos em TOML: especificação, validação, planejamento,
//! exportação (DOT/Mermaid) e interpretação sobre registros JSON em memória.
//!
//! O fluxo típico é:
//!
//! ```text
//! let spec = JobSpec::from_toml(texto)?;            // parsing (serde + toml)
//! let dag = Dag::build(&spec, &Limits::default())?; // validação -> DAG
//! let plano = dag.plan();                           // ordem topológica
//! let dot = dag.to_dot();                           // exportação estável
//! let saida = run(&dag, &RunConfig::default())?;    // execução com watermarks
//! ```
//!
//! Formato do arquivo: uma chave `name` e uma lista `[[nodes]]`. Cada nó tem
//! `id`, `kind` (`source`, `map`, `filter`, `key_by`, `window`, `union`,
//! `sink`) e `inputs` (ids dos nós de que consome).

pub mod dag;
pub mod error;
pub mod export;
pub mod interp;
pub mod spec;

pub use self::dag::{Dag, Limits, Node, Op, PlanStep};
pub use self::error::{JobError, Result};
pub use self::interp::{run, RunConfig, RunOutput, RunStats};
pub use self::spec::{
    AggKind, CmpOp, JobSpec, NodeKind, NodeSpec, SinkKind, SourceKind, WindowKind,
};
