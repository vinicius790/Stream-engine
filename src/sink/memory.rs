use crate::error::Result;
use crate::sink::Sink;
use crate::types::WindowResult;

#[derive(Debug, Default)]
pub struct MemorySink<K, V> {
    pub results: Vec<WindowResult<K, V>>,
}

impl<K, V> MemorySink<K, V> {
    pub fn new() -> Self {
        Self {
            results: Vec::new(),
        }
    }
}

impl<K: Clone, V: Clone> Sink<K, V> for MemorySink<K, V> {
    fn invoke(&mut self, result: &WindowResult<K, V>) -> Result<()> {
        self.results.push(result.clone());
        Ok(())
    }
    fn name(&self) -> &str {
        "memory-sink"
    }
}
