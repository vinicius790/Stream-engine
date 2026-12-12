//! Contadores: [`GCounter`] (só cresce) e [`PNCounter`] (incrementa e decrementa).

use super::clock::ReplicaId;
use super::error::{CrdtError, Result};
use super::Crdt;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Contador de crescimento apenas; um slot `u64` por réplica.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct GCounter {
    counts: BTreeMap<ReplicaId, u64>,
}

impl GCounter {
    /// Contador vazio.
    pub fn new() -> Self {
        Self::default()
    }

    /// Contribuição local da réplica.
    pub fn local(&self, replica: &str) -> u64 {
        self.counts.get(replica).copied().unwrap_or(0)
    }

    /// Soma total (em `u128`, nunca estoura).
    pub fn total(&self) -> u128 {
        self.counts.values().map(|&c| u128::from(c)).sum()
    }

    /// Incrementa `by` na réplica (aritmética checada) e devolve o delta.
    pub fn inc(&mut self, replica: &str, by: u64) -> Result<GCounter> {
        let mut delta = GCounter::new();
        if by == 0 {
            return Ok(delta);
        }
        let new = self
            .local(replica)
            .checked_add(by)
            .ok_or_else(|| CrdtError::Overflow {
                replica: replica.to_string(),
            })?;
        self.counts.insert(replica.to_string(), new);
        delta.counts.insert(replica.to_string(), new);
        Ok(delta)
    }
}

impl Crdt for GCounter {
    type Value = u128;

    fn merge(&mut self, other: &Self) {
        for (r, &c) in &other.counts {
            let slot = self.counts.entry(r.clone()).or_insert(0);
            if c > *slot {
                *slot = c;
            }
        }
    }

    fn value(&self) -> u128 {
        self.total()
    }

    fn normalize(&mut self) {
        self.counts.retain(|_, c| *c > 0);
    }
}

/// Contador que aceita incrementos e decrementos (par de [`GCounter`]).
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct PNCounter {
    pos: GCounter,
    neg: GCounter,
}

impl PNCounter {
    /// Contador zerado.
    pub fn new() -> Self {
        Self::default()
    }

    /// Soma `by` (aritmética checada) e devolve o delta.
    pub fn inc(&mut self, replica: &str, by: u64) -> Result<PNCounter> {
        Ok(PNCounter {
            pos: self.pos.inc(replica, by)?,
            neg: GCounter::new(),
        })
    }

    /// Subtrai `by` (aritmética checada) e devolve o delta.
    pub fn dec(&mut self, replica: &str, by: u64) -> Result<PNCounter> {
        Ok(PNCounter {
            pos: GCounter::new(),
            neg: self.neg.inc(replica, by)?,
        })
    }
}

impl Crdt for PNCounter {
    type Value = i128;

    fn merge(&mut self, other: &Self) {
        self.pos.merge(&other.pos);
        self.neg.merge(&other.neg);
    }

    fn value(&self) -> i128 {
        // Cada total cabe em u128; saturamos ao converter para i128.
        let p = i128::try_from(self.pos.total()).unwrap_or(i128::MAX);
        let n = i128::try_from(self.neg.total()).unwrap_or(i128::MAX);
        p.saturating_sub(n)
    }

    fn normalize(&mut self) {
        self.pos.normalize();
        self.neg.normalize();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gcounter_basic_and_merge() {
        let mut a = GCounter::new();
        let mut b = GCounter::new();
        a.inc("a", 3).unwrap();
        b.inc("b", 4).unwrap();
        b.inc("a", 1).unwrap();
        a.merge(&b);
        assert_eq!(a.value(), 3 + 4);
        let again = a.clone();
        a.merge(&again);
        assert_eq!(a.value(), 7);
        assert_eq!(a.local("a"), 3);
    }

    #[test]
    fn gcounter_delta_equals_state_effect() {
        let mut a = GCounter::new();
        let mut remote = GCounter::new();
        let d1 = a.inc("a", 2).unwrap();
        let d2 = a.inc("a", 5).unwrap();
        remote.merge(&d2);
        remote.merge(&d1);
        assert_eq!(remote, a);
        assert_eq!(a.inc("a", 0).unwrap(), GCounter::new());
    }

    #[test]
    fn gcounter_overflow_is_error_and_atomic() {
        let mut a = GCounter::new();
        a.inc("a", u64::MAX).unwrap();
        assert!(matches!(a.inc("a", 1), Err(CrdtError::Overflow { .. })));
        assert_eq!(a.local("a"), u64::MAX);
        a.inc("b", u64::MAX).unwrap();
        assert_eq!(a.total(), 2 * u128::from(u64::MAX));
    }

    #[test]
    fn pncounter_signs() {
        let mut a = PNCounter::new();
        let mut b = PNCounter::new();
        a.inc("a", 10).unwrap();
        b.dec("b", 15).unwrap();
        a.merge(&b);
        assert_eq!(a.value(), -5);
        b.merge(&a);
        assert_eq!(a, b);
    }

    #[test]
    fn pncounter_overflow_checked() {
        let mut a = PNCounter::new();
        a.dec("a", u64::MAX).unwrap();
        assert!(a.dec("a", 1).is_err());
        assert!(a.inc("a", 1).is_ok());
        assert_eq!(a.value(), 1 - i128::from(u64::MAX));
    }

    #[test]
    fn normalize_removes_zero_slots() {
        let mut g = GCounter::new();
        g.counts.insert("x".into(), 0);
        g.normalize();
        assert_eq!(g, GCounter::new());
    }
}
