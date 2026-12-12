//! [`ORMap`]: mapa observed-remove de CRDTs aninhados.
//!
//! A presença de uma chave é governada por dots (add-wins, como em
//! [`ORSet`](super::ORSet)); o valor aninhado é sempre unido com `merge`.
//! Remover uma chave apenas a oculta: o estado aninhado é retido (para manter
//! a junção um semirreticulado correto) até um [`ORMap::purge_hidden`]
//! executado em estado quiescente.

use super::clock::{join_dots, CausalContext, Dot};
use super::error::{CrdtError, Result};
use super::set::DEFAULT_LIMIT;
use super::Crdt;
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::collections::BTreeMap;

/// Entrada do mapa: chave, dots de presença e valor aninhado.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MapEntry<K, V> {
    /// Chave.
    pub key: K,
    /// Dots de presença vivos (vazio = chave oculta).
    pub dots: Vec<Dot>,
    /// Estado do CRDT aninhado.
    pub value: V,
}

/// Mapa OR de CRDTs aninhados, com mutadores delta.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ORMap<K, V> {
    entries: Vec<MapEntry<K, V>>,
    ctx: CausalContext,
    limit: usize,
}

impl<K: PartialEq, V: PartialEq> PartialEq for ORMap<K, V> {
    fn eq(&self, other: &Self) -> bool {
        self.entries == other.entries && self.ctx == other.ctx
    }
}

impl<K: Eq, V: Eq> Eq for ORMap<K, V> {}

impl<K, V> Default for ORMap<K, V> {
    fn default() -> Self {
        Self {
            entries: Vec::new(),
            ctx: CausalContext::new(),
            limit: DEFAULT_LIMIT,
        }
    }
}

impl<K: Ord + Clone, V: Crdt> ORMap<K, V> {
    /// Mapa vazio com limite padrão.
    pub fn new() -> Self {
        Self::default()
    }

    /// Mapa vazio com limite de chaves (incluindo ocultas) para `apply`.
    pub fn with_limit(limit: usize) -> Self {
        Self {
            limit,
            ..Self::default()
        }
    }

    /// Número de chaves visíveis.
    pub fn len(&self) -> usize {
        self.entries.iter().filter(|e| !e.dots.is_empty()).count()
    }

    /// `true` se não há chave visível.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Número de chaves ocultas com estado retido.
    pub fn hidden_len(&self) -> usize {
        self.entries.len() - self.len()
    }

    /// Valor aninhado da chave, se visível.
    pub fn get(&self, key: &K) -> Option<&V> {
        match self.find(key) {
            Ok(i) if !self.entries[i].dots.is_empty() => Some(&self.entries[i].value),
            _ => None,
        }
    }

    /// `true` se a chave está visível.
    pub fn contains_key(&self, key: &K) -> bool {
        self.get(key).is_some()
    }

    /// Itera chaves visíveis em ordem.
    pub fn keys(&self) -> impl Iterator<Item = &K> {
        self.entries
            .iter()
            .filter(|e| !e.dots.is_empty())
            .map(|e| &e.key)
    }

    /// Contexto causal.
    pub fn context(&self) -> &CausalContext {
        &self.ctx
    }

    fn find(&self, key: &K) -> std::result::Result<usize, usize> {
        self.entries.binary_search_by(|e| e.key.cmp(key))
    }

    /// Atualiza `key`: `f` recebe o valor atual (se visível ou retido) e
    /// devolve o *delta* do CRDT aninhado, que é aplicado e propagado.
    pub fn apply<F>(&mut self, replica: &str, key: K, f: F) -> Result<Self>
    where
        F: FnOnce(Option<&V>) -> Result<V>,
    {
        let found = self.find(&key);
        if found.is_err() && self.entries.len() >= self.limit {
            return Err(CrdtError::CapacityExceeded { limit: self.limit });
        }
        let current = found.ok().map(|i| &self.entries[i]);
        let vdelta = f(current.map(|e| &e.value))?;
        let old: Vec<Dot> = current.map(|e| e.dots.clone()).unwrap_or_default();
        let dot = self.ctx.next_dot(replica)?;
        let mut ctx = CausalContext::from_dots(old);
        ctx.insert(dot.clone());
        let delta = Self {
            entries: vec![MapEntry {
                key,
                dots: vec![dot],
                value: vdelta,
            }],
            ctx,
            limit: self.limit,
        };
        self.merge(&delta);
        Ok(delta)
    }

    /// Oculta a chave (observed-remove); devolve o delta.
    pub fn remove(&mut self, key: &K) -> Self {
        let dots = match self.find(key) {
            Ok(i) => self.entries[i].dots.clone(),
            Err(_) => Vec::new(),
        };
        let delta = Self {
            entries: Vec::new(),
            ctx: CausalContext::from_dots(dots),
            limit: self.limit,
        };
        self.merge(&delta);
        delta
    }

    /// Descarta o estado retido das chaves ocultas. Só é seguro em estado
    /// quiescente (todas as réplicas já convergiram); caso contrário réplicas
    /// podem divergir no estado aninhado de chaves ocultas.
    pub fn purge_hidden(&mut self) -> usize {
        let before = self.entries.len();
        self.entries.retain(|e| !e.dots.is_empty());
        before - self.entries.len()
    }
}

impl<K: Ord + Clone, V: Crdt> Crdt for ORMap<K, V> {
    type Value = BTreeMap<K, V::Value>;

    fn merge(&mut self, other: &Self) {
        let out = {
            let (a, b) = (&self.entries, &other.entries);
            let (ac, bc) = (&self.ctx, &other.ctx);
            let mut out: Vec<MapEntry<K, V>> = Vec::with_capacity(a.len().max(b.len()));
            let (mut i, mut j) = (0, 0);
            loop {
                let ord = match (a.get(i), b.get(j)) {
                    (None, None) => break,
                    (Some(_), None) => Ordering::Less,
                    (None, Some(_)) => Ordering::Greater,
                    (Some(x), Some(y)) => x.key.cmp(&y.key),
                };
                let entry = match ord {
                    Ordering::Less => {
                        let x = &a[i];
                        i += 1;
                        MapEntry {
                            key: x.key.clone(),
                            dots: join_dots(&x.dots, ac, &[], bc),
                            value: x.value.clone(),
                        }
                    }
                    Ordering::Greater => {
                        let y = &b[j];
                        j += 1;
                        MapEntry {
                            key: y.key.clone(),
                            dots: join_dots(&[], ac, &y.dots, bc),
                            value: y.value.clone(),
                        }
                    }
                    Ordering::Equal => {
                        let (x, y) = (&a[i], &b[j]);
                        i += 1;
                        j += 1;
                        let mut value = x.value.clone();
                        value.merge(&y.value);
                        MapEntry {
                            key: x.key.clone(),
                            dots: join_dots(&x.dots, ac, &y.dots, bc),
                            value,
                        }
                    }
                };
                out.push(entry);
            }
            out
        };
        self.entries = out;
        self.ctx.join(&other.ctx);
    }

    fn value(&self) -> Self::Value {
        self.entries
            .iter()
            .filter(|e| !e.dots.is_empty())
            .map(|e| (e.key.clone(), e.value.value()))
            .collect()
    }

    fn normalize(&mut self) {
        self.entries.sort_by(|a, b| a.key.cmp(&b.key));
        let mut merged: Vec<MapEntry<K, V>> = Vec::with_capacity(self.entries.len());
        for mut e in std::mem::take(&mut self.entries) {
            e.dots.sort();
            e.dots.dedup();
            e.value.normalize();
            match merged.last_mut() {
                Some(last) if last.key == e.key => {
                    last.dots.extend(e.dots);
                    last.dots.sort();
                    last.dots.dedup();
                    last.value.merge(&e.value);
                }
                _ => merged.push(e),
            }
        }
        self.ctx.normalize();
        for e in &merged {
            for d in &e.dots {
                self.ctx.insert(d.clone());
            }
        }
        self.entries = merged;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crdt::counter::GCounter;
    use crate::crdt::set::ORSet;

    #[test]
    fn nested_counters() {
        let mut a: ORMap<String, GCounter> = ORMap::new();
        let mut b: ORMap<String, GCounter> = ORMap::new();
        let d1 = a
            .apply("a", "k".into(), |_| GCounter::new().inc("a", 2))
            .unwrap();
        let d2 = b
            .apply("b", "k".into(), |_| GCounter::new().inc("b", 3))
            .unwrap();
        a.merge(&d2);
        b.merge(&d1);
        assert_eq!(a, b);
        assert_eq!(a.value().get("k"), Some(&5));
        assert_eq!(a.len(), 1);
    }

    #[test]
    fn apply_sees_existing_value() {
        let mut m: ORMap<u8, GCounter> = ORMap::new();
        m.apply("a", 1, |_| GCounter::new().inc("a", 1)).unwrap();
        m.apply("a", 1, |cur| {
            let mut c = cur.cloned().unwrap_or_default();
            c.inc("a", 1)
        })
        .unwrap();
        assert_eq!(m.get(&1).map(|c| c.total()), Some(2));
    }

    #[test]
    fn remove_hides_and_add_wins() {
        let mut a: ORMap<u8, GCounter> = ORMap::new();
        a.apply("a", 1, |_| GCounter::new().inc("a", 1)).unwrap();
        let mut b = a.clone();
        let rem = a.remove(&1);
        assert!(!a.contains_key(&1));
        assert_eq!(a.hidden_len(), 1);
        let add = b.apply("b", 1, |_| GCounter::new().inc("b", 1)).unwrap();
        a.merge(&add);
        b.merge(&rem);
        assert_eq!(a, b);
        assert!(a.contains_key(&1));
        assert_eq!(a.value().get(&1), Some(&2));
    }

    #[test]
    fn purge_hidden_after_quiescence() {
        let mut m: ORMap<u8, GCounter> = ORMap::new();
        m.apply("a", 1, |_| GCounter::new().inc("a", 1)).unwrap();
        m.remove(&1);
        assert!(m.is_empty());
        assert_eq!(m.purge_hidden(), 1);
        assert_eq!(m.hidden_len(), 0);
    }

    #[test]
    fn nested_set_and_limit() {
        let mut m: ORMap<u8, ORSet<u8>> = ORMap::with_limit(1);
        m.apply("a", 1, |_| ORSet::new().add("a", 9)).unwrap();
        let err = m.apply("a", 2, |_| ORSet::new().add("a", 9));
        assert!(matches!(err, Err(CrdtError::CapacityExceeded { limit: 1 })));
        assert_eq!(m.keys().count(), 1);
    }

    #[test]
    fn closure_error_leaves_state_untouched() {
        let mut m: ORMap<u8, GCounter> = ORMap::new();
        let r = m.apply("a", 1, |_| Err(CrdtError::Codec("x".into())));
        assert!(r.is_err());
        assert!(m.is_empty());
        assert_eq!(m.context().version_vector().get("a"), 0);
    }

    #[test]
    fn normalize_merges_duplicates() {
        let mut m: ORMap<u8, GCounter> = ORMap {
            entries: vec![
                MapEntry {
                    key: 2,
                    dots: vec![Dot::new("a", 1)],
                    value: GCounter::new(),
                },
                MapEntry {
                    key: 2,
                    dots: vec![Dot::new("a", 2)],
                    value: GCounter::new(),
                },
            ],
            ctx: CausalContext::new(),
            limit: 4,
        };
        m.normalize();
        assert_eq!(m.entries.len(), 1);
        assert_eq!(m.entries[0].dots.len(), 2);
        assert!(m.context().contains(&Dot::new("a", 2)));
    }
}
