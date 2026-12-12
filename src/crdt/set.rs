//! [`ORSet`]: conjunto observed-remove com semântica *add-wins*.
//!
//! Cada adição recebe um dot único. Uma remoção apenas registra no contexto
//! causal os dots observados, de modo que não há tombstones: o estado guarda
//! somente elementos vivos e o contexto compacto.

use super::clock::{join_dots, CausalContext, Dot};
use super::error::{CrdtError, Result};
use super::Crdt;
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::collections::BTreeSet;

/// Limite padrão de elementos distintos por conjunto (mutadores locais).
pub const DEFAULT_LIMIT: usize = 1 << 20;

/// Elemento com seus dots vivos (ordenados).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetEntry<T> {
    /// Elemento.
    pub elem: T,
    /// Dots de adição ainda vivos.
    pub dots: Vec<Dot>,
}

/// Conjunto OR (add-wins) com mutadores delta.
///
/// O limite de elementos vale apenas para mutadores locais (`add`); o merge
/// nunca falha, pois descartar elementos recebidos quebraria a convergência.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ORSet<T> {
    entries: Vec<SetEntry<T>>,
    ctx: CausalContext,
    limit: usize,
}

impl<T: PartialEq> PartialEq for ORSet<T> {
    fn eq(&self, other: &Self) -> bool {
        self.entries == other.entries && self.ctx == other.ctx
    }
}

impl<T: Eq> Eq for ORSet<T> {}

impl<T> Default for ORSet<T> {
    fn default() -> Self {
        Self {
            entries: Vec::new(),
            ctx: CausalContext::new(),
            limit: DEFAULT_LIMIT,
        }
    }
}

impl<T: Ord + Clone> ORSet<T> {
    /// Conjunto vazio com o limite padrão.
    pub fn new() -> Self {
        Self::default()
    }

    /// Conjunto vazio com limite de elementos distintos para `add`.
    pub fn with_limit(limit: usize) -> Self {
        Self {
            limit,
            ..Self::default()
        }
    }

    /// Número de elementos vivos.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// `true` se vazio.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// `true` se o elemento está presente.
    pub fn contains(&self, elem: &T) -> bool {
        self.find(elem).is_ok()
    }

    /// Itera elementos em ordem.
    pub fn iter(&self) -> impl Iterator<Item = &T> {
        self.entries.iter().map(|e| &e.elem)
    }

    /// Contexto causal.
    pub fn context(&self) -> &CausalContext {
        &self.ctx
    }

    fn find(&self, elem: &T) -> std::result::Result<usize, usize> {
        self.entries.binary_search_by(|e| e.elem.cmp(elem))
    }

    fn empty_delta(&self, ctx: CausalContext) -> Self {
        Self {
            entries: Vec::new(),
            ctx,
            limit: self.limit,
        }
    }

    /// Adiciona `elem` a partir da réplica; devolve o delta.
    pub fn add(&mut self, replica: &str, elem: T) -> Result<Self> {
        let found = self.find(&elem);
        if found.is_err() && self.entries.len() >= self.limit {
            return Err(CrdtError::CapacityExceeded { limit: self.limit });
        }
        let dot = self.ctx.next_dot(replica)?;
        let old: Vec<Dot> = match found {
            Ok(i) => self.entries[i].dots.clone(),
            Err(_) => Vec::new(),
        };
        let mut ctx = CausalContext::from_dots(old);
        ctx.insert(dot.clone());
        let mut delta = self.empty_delta(ctx);
        delta.entries.push(SetEntry {
            elem,
            dots: vec![dot],
        });
        self.merge(&delta);
        Ok(delta)
    }

    /// Remove `elem` (apenas as adições observadas); devolve o delta.
    pub fn remove(&mut self, elem: &T) -> Self {
        let dots = match self.find(elem) {
            Ok(i) => self.entries[i].dots.clone(),
            Err(_) => Vec::new(),
        };
        let delta = self.empty_delta(CausalContext::from_dots(dots));
        self.merge(&delta);
        delta
    }

    /// Remove todos os elementos observados; devolve o delta.
    pub fn clear(&mut self) -> Self {
        let dots: Vec<Dot> = self
            .entries
            .iter()
            .flat_map(|e| e.dots.iter().cloned())
            .collect();
        let delta = self.empty_delta(CausalContext::from_dots(dots));
        self.merge(&delta);
        delta
    }
}

impl<T: Ord + Clone> Crdt for ORSet<T> {
    type Value = BTreeSet<T>;

    fn merge(&mut self, other: &Self) {
        let out = {
            let (a, b) = (&self.entries, &other.entries);
            let (ac, bc) = (&self.ctx, &other.ctx);
            let mut out: Vec<SetEntry<T>> = Vec::with_capacity(a.len().max(b.len()));
            let (mut i, mut j) = (0, 0);
            loop {
                let ord = match (a.get(i), b.get(j)) {
                    (None, None) => break,
                    (Some(_), None) => Ordering::Less,
                    (None, Some(_)) => Ordering::Greater,
                    (Some(x), Some(y)) => x.elem.cmp(&y.elem),
                };
                let (elem, dots) = match ord {
                    Ordering::Less => {
                        let x = &a[i];
                        i += 1;
                        (x.elem.clone(), join_dots(&x.dots, ac, &[], bc))
                    }
                    Ordering::Greater => {
                        let y = &b[j];
                        j += 1;
                        (y.elem.clone(), join_dots(&[], ac, &y.dots, bc))
                    }
                    Ordering::Equal => {
                        let (x, y) = (&a[i], &b[j]);
                        i += 1;
                        j += 1;
                        (x.elem.clone(), join_dots(&x.dots, ac, &y.dots, bc))
                    }
                };
                if !dots.is_empty() {
                    out.push(SetEntry { elem, dots });
                }
            }
            out
        };
        self.entries = out;
        self.ctx.join(&other.ctx);
    }

    fn value(&self) -> BTreeSet<T> {
        self.iter().cloned().collect()
    }

    fn normalize(&mut self) {
        self.entries.sort_by(|a, b| a.elem.cmp(&b.elem));
        let mut merged: Vec<SetEntry<T>> = Vec::with_capacity(self.entries.len());
        for mut e in std::mem::take(&mut self.entries) {
            e.dots.sort();
            e.dots.dedup();
            match merged.last_mut() {
                Some(last) if last.elem == e.elem => {
                    last.dots.extend(e.dots);
                    last.dots.sort();
                    last.dots.dedup();
                }
                _ => merged.push(e),
            }
        }
        merged.retain(|e| !e.dots.is_empty());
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

    #[test]
    fn add_remove_basic() {
        let mut s = ORSet::new();
        s.add("a", 1u8).unwrap();
        s.add("a", 2).unwrap();
        assert!(s.contains(&1));
        s.remove(&1);
        assert!(!s.contains(&1));
        assert_eq!(s.value(), BTreeSet::from([2]));
        assert_eq!(s.len(), 1);
        assert!(!s.is_empty());
        s.remove(&99);
        assert_eq!(s.iter().count(), 1);
    }

    #[test]
    fn add_wins_over_concurrent_remove() {
        let mut a = ORSet::new();
        a.add("a", 7u8).unwrap();
        let mut b = a.clone();
        let rem = a.remove(&7);
        let add = b.add("b", 7).unwrap();
        a.merge(&add);
        b.merge(&rem);
        assert_eq!(a, b);
        assert!(a.contains(&7));
    }

    #[test]
    fn observed_remove_applies_everywhere() {
        let mut a = ORSet::new();
        let d = a.add("a", 1u8).unwrap();
        let mut b = ORSet::new();
        b.merge(&d);
        let rem = b.remove(&1);
        a.merge(&rem);
        assert!(a.is_empty());
        assert_eq!(a, b);
    }

    #[test]
    fn tombstone_free() {
        let mut s = ORSet::new();
        for i in 0..100u8 {
            s.add("a", i).unwrap();
            s.remove(&i);
        }
        assert!(s.is_empty());
        assert_eq!(s.context().cloud_len(), 0);
        assert_eq!(s.context().version_vector().get("a"), 100);
    }

    #[test]
    fn readd_prunes_old_dots() {
        let mut s = ORSet::new();
        s.add("a", 1u8).unwrap();
        s.add("a", 1).unwrap();
        assert_eq!(s.entries[0].dots.len(), 1);
    }

    #[test]
    fn delta_out_of_order_converges() {
        let mut a = ORSet::new();
        let d1 = a.add("a", 1u8).unwrap();
        let d2 = a.add("a", 2).unwrap();
        let d3 = a.remove(&1);
        let mut r = ORSet::new();
        r.merge(&d3);
        r.merge(&d2);
        r.merge(&d1);
        r.merge(&d2);
        assert_eq!(r, a);
        assert_eq!(r.value(), BTreeSet::from([2]));
    }

    #[test]
    fn clear_and_limit() {
        let mut s = ORSet::with_limit(2);
        s.add("a", 1u8).unwrap();
        s.add("a", 2).unwrap();
        assert!(matches!(
            s.add("a", 3),
            Err(CrdtError::CapacityExceeded { limit: 2 })
        ));
        assert!(s.add("a", 2).is_ok());
        s.clear();
        assert!(s.is_empty());
        assert!(s.add("a", 3).is_ok());
    }

    #[test]
    fn dot_overflow_is_error() {
        let mut s: ORSet<u8> = ORSet::new();
        s.ctx.insert(Dot::new("a", u64::MAX));
        assert!(matches!(s.add("a", 1), Err(CrdtError::Overflow { .. })));
    }

    #[test]
    fn normalize_repairs_untrusted_state() {
        let mut s = ORSet {
            entries: vec![
                SetEntry {
                    elem: 2u8,
                    dots: vec![Dot::new("b", 1)],
                },
                SetEntry {
                    elem: 1u8,
                    dots: vec![Dot::new("a", 2), Dot::new("a", 1), Dot::new("a", 1)],
                },
                SetEntry {
                    elem: 1u8,
                    dots: vec![],
                },
                SetEntry {
                    elem: 3u8,
                    dots: vec![],
                },
            ],
            ctx: CausalContext::new(),
            limit: 10,
        };
        s.normalize();
        assert_eq!(s.len(), 2);
        assert_eq!(s.entries[0].dots.len(), 2);
        assert!(s.context().contains(&Dot::new("b", 1)));
    }
}
