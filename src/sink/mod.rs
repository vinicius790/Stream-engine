//! Sinks: memória, arquivo, função, 2PC e Transactional Outbox com compactação.

mod file;
mod memory;
pub mod outbox_compactor;
#[cfg(feature = "postgres")]
mod postgres;
mod print;
mod two_phase;

pub use file::FileSink;
pub use memory::MemorySink;
pub use outbox_compactor::*;
#[cfg(feature = "postgres")]
pub use postgres::PostgresWindowSink;
pub use print::{PrintFormat, PrintSink};
pub use two_phase::{
    FileTwoPhaseSink, FileTxn, TwoPhaseCommitDriver, TwoPhaseCommitSink, TwoPhaseSinkAdapter,
    TxnState,
};

use crate::error::Result;
use crate::types::WindowResult;

pub trait Sink<K, V> {
    fn invoke(&mut self, result: &WindowResult<K, V>) -> Result<()>;
    fn flush(&mut self) -> Result<()> {
        Ok(())
    }
    /// Whether the pipeline must commit this sink only after a durable checkpoint.
    fn checkpoint_managed(&self) -> bool {
        false
    }
    fn on_checkpoint(&mut self, _checkpoint_id: u64) -> Result<()> {
        Ok(())
    }
    fn on_checkpoint_complete(&mut self, _checkpoint_id: u64) -> Result<()> {
        Ok(())
    }
    fn on_checkpoint_aborted(&mut self, _checkpoint_id: u64) -> Result<()> {
        Ok(())
    }
    /// Called after a pipeline error; abort uncheckpointed work but preserve
    /// transactions that may belong to a durable completed checkpoint.
    fn on_pipeline_failure(&mut self) -> Result<()> {
        Ok(())
    }
    fn name(&self) -> &str;
}

pub struct FnSink<F> {
    name: String,
    f: F,
}

impl<F> FnSink<F> {
    pub fn new(name: impl Into<String>, f: F) -> Self {
        Self {
            name: name.into(),
            f,
        }
    }
}

impl<K, V, F> Sink<K, V> for FnSink<F>
where
    F: FnMut(&WindowResult<K, V>) -> Result<()>,
{
    fn invoke(&mut self, result: &WindowResult<K, V>) -> Result<()> {
        (self.f)(result)
    }
    fn name(&self) -> &str {
        &self.name
    }
}
