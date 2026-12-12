//! Verificação formal leve: model checker de estados explícitos.
//!
//! O módulo oferece um verificador de modelos por busca em largura (BFS) com
//! hashing de estados, limite de estados, reconstrução do contraexemplo mais
//! curto, detecção de deadlock e liveness limitada ("eventualmente em até k
//! passos"). Acompanha modelos de protocolos do motor, cada um com uma
//! variante deliberadamente defeituosa que o verificador deve refutar:
//!
//! - [`barrier`]: alinhamento de barreiras estilo Chandy-Lamport (2 entradas);
//! - [`two_phase`]: sink com commit em duas fases, com crash e recuperação;
//! - [`watermark`]: monotonicidade do watermark ao fundir canais.
//!
//! ```text
//! let modelo = BarrierModel::new([1, 1], [1, 1], BarrierVariant::Aligned)?;
//! let relatorio = Checker::default().check(&modelo)?;
//! assert!(relatorio.is_verified());
//! ```

pub mod barrier;
pub mod checker;
pub mod model;
pub mod two_phase;
pub mod watermark;

pub use barrier::{BarrierAction, BarrierModel, BarrierState, BarrierVariant};
pub use checker::{
    validate_trace, Checker, CheckerConfig, Report, Stats, Trace, Verdict, Violation, ViolationKind,
};
pub use model::{Eventually, Model, Property};
pub use two_phase::{TpcAction, TpcState, TpcVariant, TwoPhaseModel, Txn};
pub use watermark::{WatermarkModel, WmAction, WmState, WmVariant};

use thiserror::Error;

/// Erros do módulo de verificação.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum VerifyError {
    /// Configuração do verificador inválida.
    #[error("configuração inválida: {0}")]
    InvalidConfig(String),
    /// Modelo mal formado (parâmetros fora de faixa ou sem estados iniciais).
    #[error("modelo inválido: {0}")]
    InvalidModel(String),
}

/// Alias de resultado do módulo.
pub type Result<T> = std::result::Result<T, VerifyError>;

#[cfg(test)]
#[allow(clippy::items_after_test_module)]
mod tests {
    use super::*;

    #[test]
    fn erros_tem_mensagem_e_igualdade() {
        let a = VerifyError::InvalidConfig("x".into());
        assert_eq!(a, a.clone());
        assert_ne!(a, VerifyError::InvalidModel("x".into()));
        let r: Result<()> = Err(a);
        assert!(r.is_err());
    }
}
