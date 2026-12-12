//! # mvcc — armazenamento chave-valor multi-versão para estado de streaming
//!
//! Implementa isolamento por *snapshot* sobre um mapa ordenado de versões:
//!
//! - **Timestamps lógicos monotônicos** fornecidos por um [`Oracle`] injetado
//!   (nenhum relógio de parede é lido);
//! - **Versões por chave** em `BTreeMap<Ts, Option<valor>>`, onde `None` é um *tombstone*;
//! - **Transações** com leituras em snapshot, escritas bufferizadas e detecção de
//!   conflito escrita-escrita *first-committer-wins* no commit;
//! - **Snapshots somente-leitura** para estado consultável (*queryable state*);
//! - **Varreduras por intervalo** no snapshot, com leitura das próprias escritas;
//! - **Coleta de lixo** de versões anteriores ao snapshot ativo mais antigo, sem nunca
//!   violar snapshots ativos;
//! - **Limites de memória** (versões por chave, versões totais, transações ativas,
//!   escritas por transação) configuráveis em [`MvccConfig`];
//! - **Wrapper thread-safe** [`SharedStore`] (`Arc<RwLock<..>>`) com transações RAII.
//!
//! ```text
//! let store = SharedStore::with_defaults();
//! let mut t = store.begin()?;
//! t.put(b"k", b"v")?;
//! t.commit()?;
//! let snap = store.snapshot()?;
//! assert_eq!(snap.get(b"k")?, Some(b"v".to_vec()));
//! ```

mod shared;
mod store;

pub use shared::{SharedStore, SharedTxn};
pub use store::{GcStats, MvccStore, StoreStats};

use thiserror::Error;

/// Timestamp lógico monotônico.
pub type Ts = u64;
/// Identificador de transação ou snapshot.
pub type TxnId = u64;

/// Erros do módulo `mvcc`.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum MvccError {
    /// Conflito escrita-escrita: outra transação confirmou a chave após o snapshot de leitura.
    #[error("conflito de escrita na chave {key:?}: versão mais nova que o snapshot")]
    Conflict {
        /// Chave em conflito.
        key: Vec<u8>,
    },
    /// Transação ou snapshot desconhecido (já finalizado ou inexistente).
    #[error("transação desconhecida: {0}")]
    UnknownTxn(TxnId),
    /// Escrita tentada em snapshot somente-leitura.
    #[error("transação somente-leitura não aceita escritas")]
    ReadOnly,
    /// Limite de versões por chave excedido (versões ainda necessárias a snapshots ativos).
    #[error("limite de {cap} versões por chave excedido na chave {key:?}")]
    KeyVersionCap {
        /// Chave afetada.
        key: Vec<u8>,
        /// Limite configurado.
        cap: usize,
    },
    /// Limite total de versões excedido mesmo após coleta de lixo.
    #[error("limite total de {cap} versões excedido")]
    TotalVersionCap {
        /// Limite configurado.
        cap: usize,
    },
    /// Número máximo de transações/snapshots ativos atingido.
    #[error("limite de {cap} transações ativas atingido")]
    TooManyTxns {
        /// Limite configurado.
        cap: usize,
    },
    /// Buffer de escritas da transação cheio.
    #[error("limite de {cap} escritas por transação atingido")]
    TxnWriteCap {
        /// Limite configurado.
        cap: usize,
    },
    /// Intervalo de varredura inválido (início maior que o fim).
    #[error("intervalo de varredura inválido")]
    InvalidRange,
    /// Configuração inválida.
    #[error("configuração inválida: {0}")]
    InvalidConfig(String),
    /// O oráculo devolveu um timestamp não monotônico.
    #[error("oráculo não monotônico: último {last}, recebido {got}")]
    NonMonotonicOracle {
        /// Último timestamp confirmado.
        last: Ts,
        /// Timestamp devolvido pelo oráculo.
        got: Ts,
    },
    /// Estouro do espaço de timestamps ou de identificadores.
    #[error("estouro de timestamp ou identificador")]
    Overflow,
    /// Lock envenenado no wrapper thread-safe.
    #[error("lock envenenado")]
    Poisoned,
}

/// Alias de resultado do módulo.
pub type Result<T> = std::result::Result<T, MvccError>;

/// Fonte injetada de timestamps lógicos monotônicos.
pub trait Oracle: Send + Sync {
    /// Próximo timestamp (estritamente maior que todos os anteriores).
    fn next_ts(&mut self) -> Result<Ts>;
    /// Último timestamp emitido (0 se nenhum).
    fn last_ts(&self) -> Ts;
}

/// Oráculo padrão: contador lógico determinístico.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LogicalOracle {
    last: Ts,
}

impl LogicalOracle {
    /// Cria um oráculo que continuará a partir de `last` (o próximo será `last + 1`).
    pub fn starting_at(last: Ts) -> Self {
        Self { last }
    }
}

impl Oracle for LogicalOracle {
    fn next_ts(&mut self) -> Result<Ts> {
        self.last = self.last.checked_add(1).ok_or(MvccError::Overflow)?;
        Ok(self.last)
    }
    fn last_ts(&self) -> Ts {
        self.last
    }
}

/// Configuração e limites de memória do store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MvccConfig {
    /// Máximo de versões retidas por chave.
    pub max_versions_per_key: usize,
    /// Máximo de versões retidas no total.
    pub max_total_versions: usize,
    /// Máximo de transações e snapshots ativos simultâneos.
    pub max_active_txns: usize,
    /// Máximo de chaves distintas no buffer de escrita de uma transação.
    pub max_txn_writes: usize,
    /// Executa GC automático a cada N commits (0 desativa).
    pub gc_every_commits: u64,
}

impl Default for MvccConfig {
    fn default() -> Self {
        Self {
            max_versions_per_key: 64,
            max_total_versions: 1_000_000,
            max_active_txns: 1024,
            max_txn_writes: 100_000,
            gc_every_commits: 0,
        }
    }
}

impl MvccConfig {
    /// Valida a configuração: todos os limites devem ser positivos.
    pub fn validate(&self) -> Result<()> {
        let checks = [
            (self.max_versions_per_key, "max_versions_per_key"),
            (self.max_total_versions, "max_total_versions"),
            (self.max_active_txns, "max_active_txns"),
            (self.max_txn_writes, "max_txn_writes"),
        ];
        for (v, name) in checks {
            if v == 0 {
                return Err(MvccError::InvalidConfig(format!("{name} deve ser > 0")));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[allow(clippy::items_after_test_module)]
mod tests {
    use super::*;

    #[test]
    fn oracle_is_monotonic() {
        let mut o = LogicalOracle::default();
        assert_eq!(o.last_ts(), 0);
        assert_eq!(o.next_ts().unwrap(), 1);
        assert_eq!(o.next_ts().unwrap(), 2);
        assert_eq!(o.last_ts(), 2);
    }

    #[test]
    fn oracle_overflow() {
        let mut o = LogicalOracle::starting_at(u64::MAX);
        assert_eq!(o.next_ts(), Err(MvccError::Overflow));
    }

    #[test]
    fn config_validation() {
        assert!(MvccConfig::default().validate().is_ok());
        let c = MvccConfig {
            max_versions_per_key: 0,
            ..Default::default()
        };
        assert!(matches!(c.validate(), Err(MvccError::InvalidConfig(_))));
        let c = MvccConfig {
            max_txn_writes: 0,
            ..Default::default()
        };
        assert!(c.validate().is_err());
    }

    #[test]
    fn error_display_is_portuguese() {
        let e = MvccError::Conflict { key: vec![1] };
        assert!(e.to_string().contains("conflito"));
    }
}
