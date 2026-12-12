//! Computação incremental no estilo DBSP.
//!
//! Coleções são representadas por [`ZSet`]s (mapas chave -> peso `i64`, onde
//! inserções têm peso positivo e remoções peso negativo). Um operador
//! incremental recebe *deltas* (Z-sets de mudanças) e emite deltas de saída,
//! de modo que a integral das saídas é igual a recomputar a consulta sobre a
//! integral das entradas.
//!
//! - Operadores lineares (`map`, `filter`, `flat_map`) são aplicados
//!   diretamente ao delta.
//! - O join é bilinear: `Δ(A⋈B) = ΔA⋈B + A⋈ΔB + ΔA⋈ΔB`.
//! - `distinct` e agregações por grupo mantêm estado e emitem apenas as
//!   mudanças (com retrações).
//! - [`MaterializedView`] integra os deltas e expõe o resultado corrente.
//!
//! ```text
//! let mut j = IncrementalJoin::<u32, i64, i64>::default();
//! let out = j.step(&da, &db)?;   // delta do join
//! view.apply(&out)?;             // vista materializada
//! ```
//!
//! Toda a aritmética de pesos é verificada e o estado tem limites
//! configuráveis de entradas; falhas deixam o operador inalterado.

mod agg;
mod ops;
mod view;
mod zset;

pub use agg::{aggregate, Aggregate, GroupAggregate, IncrementalDistinct};
pub use ops::{join, Differentiator, IncrementalJoin, Integrator};
pub use view::MaterializedView;
pub use zset::{ZSet, DEFAULT_MAX_ENTRIES};

use thiserror::Error;

/// Erros da computação incremental.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum IncrementalError {
    /// Overflow aritmético ao combinar pesos ou valores.
    #[error("overflow aritmético ao combinar pesos")]
    WeightOverflow,
    /// O estado ou a saída excederia o limite de entradas configurado.
    #[error("limite de {limit} entradas excedido (seriam {requested})")]
    CapacityExceeded {
        /// Limite configurado.
        limit: usize,
        /// Quantidade de entradas que resultaria da operação.
        requested: usize,
    },
    /// Peso negativo onde se exige um multiconjunto (agregações).
    #[error("peso negativo ({weight}) onde um multiconjunto é exigido")]
    NegativeWeight {
        /// Peso negativo encontrado.
        weight: i64,
    },
}

/// Alias de resultado do módulo.
pub type Result<T> = std::result::Result<T, IncrementalError>;
