//! Simulação determinística no estilo FoundationDB.
//!
//! Todo o "mundo" (relógio, rede, discos, falhas de nós e aleatoriedade) é
//! simulado a partir de uma única semente. Executar duas vezes com a mesma
//! semente produz exatamente o mesmo traço de eventos (mesmo hash), o que
//! permite reproduzir bugs raros de sistemas distribuídos.
//!
//! Componentes:
//! - [`rng`]: PRNG xoshiro256** semeado por splitmix64;
//! - [`queue`]: fila de eventos ordenada por tempo virtual;
//! - [`net`]: rede simulada (latência, perda, duplicação, reordenação, partições);
//! - [`disk`]: disco simulado (escritas rasgadas, fsync perdido, semântica pós-crash);
//! - [`actor`]: trait [`Actor`] e contexto [`Ctx`] dos processos simulados;
//! - [`trace`]: gravação do traço e hash para replay por semente;
//! - [`simulation`]: o laço principal ([`Simulation`]) com crash/restart e caos;
//! - [`counter`]: protocolo de demonstração (contador replicado) verificado sob falhas.
//!
//! ```text
//! let mut sim = Simulation::new(SimConfig::with_seed(42))?;
//! sim.add_node(0, true, Box::new(|id| Box::new(MeuAtor::new(id))))?;
//! sim.run_until(10_000)?;
//! println!("{:016x}", sim.trace_hash());
//! ```

use thiserror::Error;

pub mod actor;
pub mod counter;
pub mod disk;
pub mod net;
pub mod queue;
pub mod rng;
pub mod simulation;
pub mod trace;

pub use self::actor::{Actor, Ctx};
pub use self::counter::{
    parse_log, run_counter_scenario, CounterClient, CounterScenario, ReplicatedCounter,
    ScenarioReport,
};
pub use self::disk::{CrashReport, DiskConfig, SimDisk};
pub use self::net::{DropReason, NetConfig, Plan, SimNetwork};
pub use self::queue::EventQueue;
pub use self::rng::{SimRng, SplitMix64};
pub use self::simulation::{ActorFactory, ChaosConfig, SimConfig, SimStats, Simulation};
pub use self::trace::{fingerprint, Trace, TraceEvent};

/// Identificador de um nó (processo simulado).
pub type NodeId = u32;
/// Tempo virtual em ticks (unidade arbitrária, determinística).
pub type Time = u64;

/// Erros da simulação.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum SimError {
    /// Nó inexistente.
    #[error("nó desconhecido: {0}")]
    UnknownNode(NodeId),
    /// Nó já registrado.
    #[error("nó duplicado: {0}")]
    DuplicateNode(NodeId),
    /// Configuração inválida.
    #[error("configuração inválida: {0}")]
    InvalidConfig(String),
    /// Mensagem maior que o limite configurado.
    #[error("mensagem grande demais: {0} bytes")]
    MessageTooLarge(usize),
    /// Arquivo simulado excederia o tamanho máximo.
    #[error("arquivo grande demais: {0} bytes")]
    FileTooLarge(usize),
    /// Algum limite de memória/trabalho foi excedido.
    #[error("limite excedido: {0}")]
    LimitExceeded(&'static str),
}

/// Alias de resultado do módulo.
pub type Result<T> = std::result::Result<T, SimError>;
