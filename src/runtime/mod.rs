//! Runtime distribuído: alinhamento de barreiras Chandy-Lamport, Key-Groups, controle de fluxo por créditos, escalonador, watermarks multi-canal e migrador de savepoints.

pub mod barrier_aligner;
pub mod credit_flow;
pub mod key_group;
pub mod savepoint_migrator;
pub mod scheduler;
pub mod watermark_aligner;

pub use barrier_aligner::*;
pub use credit_flow::*;
pub use key_group::*;
pub use scheduler::*;
pub use watermark_aligner::*;

pub mod unaligned_checkpoint;
