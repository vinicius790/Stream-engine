//! Coordenação de cluster distribuído: consenso Raft, SWIM gossip + Phi-Accrual, JobManager, TaskManager, Autoscaler, catálogo de Savepoints e enumerador de Splits FLIP-27.

pub mod job_manager;
pub mod membership;
pub mod raft_log;
pub mod resource_autoscaler;
pub mod savepoint_catalog;
pub mod split_enumerator;
pub mod task_manager;

pub mod live_cluster;
