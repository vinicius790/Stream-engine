//! Vista materializada: integra deltas e expõe o resultado corrente.

use super::zset::{ZSet, DEFAULT_MAX_ENTRIES};
use super::Result;

/// Vista materializada de uma consulta incremental.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaterializedView<K: Ord> {
    state: ZSet<K>,
    last_delta: ZSet<K>,
    version: u64,
    max_entries: usize,
}

impl<K: Ord + Clone> Default for MaterializedView<K> {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_ENTRIES)
    }
}

impl<K: Ord + Clone> MaterializedView<K> {
    /// Cria uma vista vazia com limite de entradas.
    pub fn new(max_entries: usize) -> Self {
        Self {
            state: ZSet::new(),
            last_delta: ZSet::new(),
            version: 0,
            max_entries,
        }
    }

    /// Aplica um delta (atômico). A versão só avança em caso de sucesso.
    pub fn apply(&mut self, delta: &ZSet<K>) -> Result<()> {
        self.state.apply_delta(delta, self.max_entries)?;
        self.last_delta = delta.clone();
        self.version = self.version.saturating_add(1);
        Ok(())
    }

    /// Conteúdo corrente com pesos.
    pub fn state(&self) -> &ZSet<K> {
        &self.state
    }

    /// Último delta aplicado com sucesso.
    pub fn last_delta(&self) -> &ZSet<K> {
        &self.last_delta
    }

    /// Número de deltas aplicados.
    pub fn version(&self) -> u64 {
        self.version
    }

    /// Peso corrente de uma chave.
    pub fn get(&self, key: &K) -> i64 {
        self.state.weight(key)
    }

    /// Linhas `(chave, peso)` com peso positivo, em ordem de chave.
    pub fn rows(&self) -> Vec<(K, i64)> {
        self.state
            .iter()
            .filter(|(_, w)| *w > 0)
            .map(|(k, w)| (k.clone(), w))
            .collect()
    }

    /// Número de chaves distintas na vista.
    pub fn len(&self) -> usize {
        self.state.len()
    }

    /// Indica se a vista está vazia.
    pub fn is_empty(&self) -> bool {
        self.state.is_empty()
    }

    /// Verifica se a vista é igual a uma recomputação completa.
    pub fn matches(&self, full: &ZSet<K>) -> bool {
        &self.state == full
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn apply_tracks_version_and_rows() {
        let mut v = MaterializedView::<&str>::default();
        assert!(v.is_empty());
        v.apply(&ZSet::from_pairs([("a", 2), ("b", 1)]).unwrap())
            .unwrap();
        v.apply(&ZSet::from_pairs([("b", -1), ("c", -1)]).unwrap())
            .unwrap();
        assert_eq!(v.version(), 2);
        assert_eq!(v.rows(), vec![("a", 2)]);
        assert_eq!(v.get(&"c"), -1);
        assert_eq!(v.len(), 2);
        assert_eq!(v.last_delta().len(), 2);
        let full = v.state().clone();
        assert!(v.matches(&full));
    }

    #[test]
    fn failed_apply_keeps_state_and_version() {
        let mut v = MaterializedView::<i32>::new(1);
        v.apply(&ZSet::singleton(1, 1)).unwrap();
        assert!(v.apply(&ZSet::singleton(2, 1)).is_err());
        assert_eq!(v.version(), 1);
        assert_eq!(v.len(), 1);
        assert_eq!(v.last_delta(), &ZSet::singleton(1, 1));
    }
}
