//! Z-sets: coleções com pesos inteiros (grupo abeliano livre).

use std::collections::btree_map::Entry;
use std::collections::BTreeMap;

use super::{IncrementalError, Result};

/// Limite padrão de entradas de estado/saída.
pub const DEFAULT_MAX_ENTRIES: usize = 1_000_000;

/// Mapa chave -> peso não nulo. Entradas com peso zero nunca são armazenadas
/// (forma consolidada).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ZSet<K: Ord> {
    entries: BTreeMap<K, i64>,
}

impl<K: Ord> Default for ZSet<K> {
    fn default() -> Self {
        Self {
            entries: BTreeMap::new(),
        }
    }
}

impl<K: Ord + Clone> ZSet<K> {
    /// Cria um Z-set vazio.
    pub fn new() -> Self {
        Self::default()
    }

    /// Cria um Z-set com uma única chave (vazio se `weight == 0`).
    pub fn singleton(key: K, weight: i64) -> Self {
        let mut z = Self::new();
        if weight != 0 {
            z.entries.insert(key, weight);
        }
        z
    }

    /// Constrói a partir de pares, consolidando pesos com soma verificada.
    pub fn from_pairs<I: IntoIterator<Item = (K, i64)>>(pairs: I) -> Result<Self> {
        let mut z = Self::new();
        for (k, w) in pairs {
            z.insert(k, w)?;
        }
        Ok(z)
    }

    /// Soma `weight` ao peso de `key`; remove a entrada se o resultado for 0.
    pub fn insert(&mut self, key: K, weight: i64) -> Result<()> {
        if weight == 0 {
            return Ok(());
        }
        match self.entries.entry(key) {
            Entry::Vacant(v) => {
                v.insert(weight);
            }
            Entry::Occupied(mut o) => {
                let nw = o
                    .get()
                    .checked_add(weight)
                    .ok_or(IncrementalError::WeightOverflow)?;
                if nw == 0 {
                    o.remove();
                } else {
                    *o.get_mut() = nw;
                }
            }
        }
        Ok(())
    }

    /// Peso de `key` (0 se ausente).
    pub fn weight(&self, key: &K) -> i64 {
        self.entries.get(key).copied().unwrap_or(0)
    }

    /// Número de chaves com peso não nulo.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Indica se não há entradas.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Itera `(chave, peso)` em ordem de chave.
    pub fn iter(&self) -> impl Iterator<Item = (&K, i64)> {
        self.entries.iter().map(|(k, w)| (k, *w))
    }

    /// Soma de todos os pesos (verificada).
    pub fn total_weight(&self) -> Result<i64> {
        self.entries.values().try_fold(0i64, |acc, &w| {
            acc.checked_add(w).ok_or(IncrementalError::WeightOverflow)
        })
    }

    /// Negação (`-self`); falha se algum peso for `i64::MIN`.
    pub fn neg(&self) -> Result<Self> {
        let mut entries = BTreeMap::new();
        for (k, &w) in &self.entries {
            let n = w.checked_neg().ok_or(IncrementalError::WeightOverflow)?;
            entries.insert(k.clone(), n);
        }
        Ok(Self { entries })
    }

    /// Soma de Z-sets (verificada); `self` e `other` não são alterados.
    pub fn add(&self, other: &Self) -> Result<Self> {
        let mut out = self.clone();
        for (k, w) in other.iter() {
            out.insert(k.clone(), w)?;
        }
        Ok(out)
    }

    /// Diferença `self - other` (verificada).
    pub fn sub(&self, other: &Self) -> Result<Self> {
        let mut out = self.clone();
        for (k, w) in other.iter() {
            let n = w.checked_neg().ok_or(IncrementalError::WeightOverflow)?;
            out.insert(k.clone(), n)?;
        }
        Ok(out)
    }

    /// Multiplica todos os pesos por `factor` (verificado).
    pub fn scale(&self, factor: i64) -> Result<Self> {
        let mut out = Self::new();
        for (k, w) in self.iter() {
            let n = w
                .checked_mul(factor)
                .ok_or(IncrementalError::WeightOverflow)?;
            out.insert(k.clone(), n)?;
        }
        Ok(out)
    }

    /// Mantém entradas cujo predicado é verdadeiro (operador linear).
    pub fn filter<F: FnMut(&K) -> bool>(&self, mut pred: F) -> Self {
        Self {
            entries: self
                .entries
                .iter()
                .filter(|(k, _)| pred(k))
                .map(|(k, &w)| (k.clone(), w))
                .collect(),
        }
    }

    /// Aplica `f` a cada chave, somando pesos de colisões (operador linear).
    pub fn map<L: Ord + Clone, F: FnMut(&K) -> L>(&self, mut f: F) -> Result<ZSet<L>> {
        let mut out = ZSet::new();
        for (k, w) in self.iter() {
            out.insert(f(k), w)?;
        }
        Ok(out)
    }

    /// Expande cada chave em zero ou mais chaves, cada uma com o peso da origem.
    pub fn flat_map<L, I, F>(&self, mut f: F) -> Result<ZSet<L>>
    where
        L: Ord + Clone,
        I: IntoIterator<Item = L>,
        F: FnMut(&K) -> I,
    {
        let mut out = ZSet::new();
        for (k, w) in self.iter() {
            for l in f(k) {
                out.insert(l, w)?;
            }
        }
        Ok(out)
    }

    /// Conjunto de suporte: peso 1 para cada chave de peso positivo
    /// (recomputação completa de `distinct`).
    pub fn distinct(&self) -> Self {
        Self {
            entries: self
                .entries
                .iter()
                .filter(|(_, &w)| w > 0)
                .map(|(k, _)| (k.clone(), 1))
                .collect(),
        }
    }

    /// Verifica, sem alterar nada, se aplicar `delta` é possível (sem overflow
    /// e respeitando `max_entries`).
    pub fn check_delta(&self, delta: &Self, max_entries: usize) -> Result<()> {
        let mut len = self.entries.len();
        for (k, w) in delta.iter() {
            let old = self.weight(k);
            let nw = old.checked_add(w).ok_or(IncrementalError::WeightOverflow)?;
            if old == 0 && nw != 0 {
                len = len.saturating_add(1);
            } else if old != 0 && nw == 0 {
                len = len.saturating_sub(1);
            }
        }
        if len > max_entries {
            return Err(IncrementalError::CapacityExceeded {
                limit: max_entries,
                requested: len,
            });
        }
        Ok(())
    }

    /// Aplica `delta` atomicamente: em caso de erro o Z-set fica intacto.
    pub fn apply_delta(&mut self, delta: &Self, max_entries: usize) -> Result<()> {
        self.check_delta(delta, max_entries)?;
        self.commit(delta);
        Ok(())
    }

    /// Aplica `delta` já validado por [`ZSet::check_delta`].
    pub(super) fn commit(&mut self, delta: &Self) {
        for (k, w) in delta.iter() {
            match self.entries.entry(k.clone()) {
                Entry::Vacant(v) => {
                    v.insert(w);
                }
                Entry::Occupied(mut o) => {
                    let nw = o.get().saturating_add(w);
                    if nw == 0 {
                        o.remove();
                    } else {
                        *o.get_mut() = nw;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn z(p: &[(i32, i64)]) -> ZSet<i32> {
        ZSet::from_pairs(p.iter().copied()).unwrap()
    }

    #[test]
    fn consolidation_removes_zero() {
        let s = z(&[(1, 2), (1, -2), (2, 3), (3, 0)]);
        assert_eq!(s.len(), 1);
        assert_eq!(s.weight(&1), 0);
        assert_eq!(s.weight(&2), 3);
        assert!(ZSet::<i32>::singleton(5, 0).is_empty());
    }

    #[test]
    fn add_sub_neg_laws() {
        let a = z(&[(1, 1), (2, 2)]);
        let b = z(&[(2, -2), (3, 5)]);
        let s = a.add(&b).unwrap();
        assert_eq!(s, z(&[(1, 1), (3, 5)]));
        assert_eq!(s.sub(&b).unwrap(), a);
        assert!(a.add(&a.neg().unwrap()).unwrap().is_empty());
        assert_eq!(a.add(&b).unwrap(), b.add(&a).unwrap());
    }

    #[test]
    fn overflow_is_error_and_atomic() {
        let mut s = z(&[(1, i64::MAX)]);
        assert_eq!(s.insert(1, 1), Err(IncrementalError::WeightOverflow));
        assert_eq!(s.weight(&1), i64::MAX);
        let big = z(&[(1, 1)]);
        assert_eq!(
            s.apply_delta(&big, 10),
            Err(IncrementalError::WeightOverflow)
        );
        assert_eq!(s.weight(&1), i64::MAX);
        assert!(z(&[(1, i64::MIN)]).neg().is_err());
        assert!(z(&[(1, i64::MAX)]).scale(2).is_err());
        assert!(z(&[(1, i64::MAX), (2, 1)]).total_weight().is_err());
    }

    #[test]
    fn capacity_is_enforced_atomically() {
        let mut s = z(&[(1, 1), (2, 1)]);
        let d = z(&[(3, 1), (1, -1)]);
        assert!(s.apply_delta(&d, 2).is_ok());
        assert_eq!(s, z(&[(2, 1), (3, 1)]));
        let d2 = z(&[(4, 1)]);
        assert_eq!(
            s.apply_delta(&d2, 2),
            Err(IncrementalError::CapacityExceeded {
                limit: 2,
                requested: 3
            })
        );
        assert_eq!(s, z(&[(2, 1), (3, 1)]));
    }

    #[test]
    fn linear_operators() {
        let s = z(&[(1, 2), (2, -1), (3, 4)]);
        let f = s.filter(|k| k % 2 == 1);
        assert_eq!(f, z(&[(1, 2), (3, 4)]));
        let m = s.map(|k| k % 2).unwrap();
        assert_eq!(m, z(&[(1, 6), (0, -1)]));
        let fm = s.flat_map(|&k| vec![k, k + 10]).unwrap();
        assert_eq!(fm.weight(&13), 4);
        assert_eq!(fm.len(), 6);
        let none = s.flat_map(|_| Vec::<i32>::new()).unwrap();
        assert!(none.is_empty());
    }

    #[test]
    fn linearity_of_map() {
        let a = z(&[(1, 1), (2, 2)]);
        let b = z(&[(2, -1), (3, 1)]);
        let lhs = a.add(&b).unwrap().map(|k| k / 2).unwrap();
        let rhs = a
            .map(|k| k / 2)
            .unwrap()
            .add(&b.map(|k| k / 2).unwrap())
            .unwrap();
        assert_eq!(lhs, rhs);
    }

    #[test]
    fn distinct_and_scale() {
        let s = z(&[(1, 3), (2, -1), (3, 1)]);
        assert_eq!(s.distinct(), z(&[(1, 1), (3, 1)]));
        assert_eq!(s.scale(0).unwrap(), ZSet::new());
        assert_eq!(s.scale(-2).unwrap().weight(&1), -6);
        assert_eq!(s.total_weight().unwrap(), 3);
    }
}
