//! Relógios causais: [`Dot`], [`VersionVector`] e [`CausalContext`].
//!
//! Um *dot* identifica unicamente um evento (réplica + contador). O vetor de
//! versões resume um prefixo contíguo de dots por réplica; o contexto causal
//! adiciona uma "nuvem" de dots fora de ordem (necessária para deltas), sempre
//! compactada para uma forma canônica.

use super::error::{CrdtError, Result};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

/// Identificador de réplica.
pub type ReplicaId = String;

/// Evento único: contador `counter` gerado pela réplica `replica`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Dot {
    /// Réplica geradora.
    pub replica: ReplicaId,
    /// Sequência (começa em 1).
    pub counter: u64,
}

impl Dot {
    /// Cria um dot.
    pub fn new(replica: impl Into<ReplicaId>, counter: u64) -> Self {
        Self {
            replica: replica.into(),
            counter,
        }
    }
}

/// Vetor de versões com ordem parcial.
#[derive(Debug, Clone, PartialEq, Eq, Default, Hash, Serialize, Deserialize)]
pub struct VersionVector {
    entries: BTreeMap<ReplicaId, u64>,
}

impl VersionVector {
    /// Vetor vazio.
    pub fn new() -> Self {
        Self::default()
    }

    /// Contador conhecido para a réplica (0 se desconhecida).
    pub fn get(&self, replica: &str) -> u64 {
        self.entries.get(replica).copied().unwrap_or(0)
    }

    /// Número de réplicas com entrada.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// `true` se vazio.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Itera `(réplica, contador)` em ordem.
    pub fn iter(&self) -> impl Iterator<Item = (&ReplicaId, u64)> {
        self.entries.iter().map(|(r, c)| (r, *c))
    }

    /// Eleva o contador da réplica para pelo menos `counter` (zero é ignorado).
    pub fn set_max(&mut self, replica: &str, counter: u64) {
        if counter == 0 {
            return;
        }
        let slot = self.entries.entry(replica.to_string()).or_insert(0);
        if counter > *slot {
            *slot = counter;
        }
    }

    /// Gera o próximo dot da réplica; falha em caso de estouro.
    pub fn increment(&mut self, replica: &str) -> Result<Dot> {
        let next = self
            .get(replica)
            .checked_add(1)
            .ok_or_else(|| CrdtError::Overflow {
                replica: replica.to_string(),
            })?;
        self.entries.insert(replica.to_string(), next);
        Ok(Dot::new(replica, next))
    }

    /// `true` se o dot está coberto (contador <= conhecido).
    pub fn contains(&self, dot: &Dot) -> bool {
        dot.counter <= self.get(&dot.replica)
    }

    /// Junção (máximo por réplica).
    pub fn merge(&mut self, other: &Self) {
        for (r, c) in &other.entries {
            self.set_max(r, *c);
        }
    }

    /// Comparação parcial: `None` quando os vetores são concorrentes.
    pub fn compare(&self, other: &Self) -> Option<Ordering> {
        let mut less = false;
        let mut greater = false;
        for (r, &c) in &self.entries {
            match c.cmp(&other.get(r)) {
                Ordering::Greater => greater = true,
                Ordering::Less => less = true,
                Ordering::Equal => {}
            }
        }
        for (r, &o) in &other.entries {
            if o > 0 && !self.entries.contains_key(r) {
                less = true;
            }
        }
        match (less, greater) {
            (false, false) => Some(Ordering::Equal),
            (true, false) => Some(Ordering::Less),
            (false, true) => Some(Ordering::Greater),
            (true, true) => None,
        }
    }

    /// `true` se `self >= other` em todas as réplicas.
    pub fn dominates(&self, other: &Self) -> bool {
        matches!(
            self.compare(other),
            Some(Ordering::Greater) | Some(Ordering::Equal)
        )
    }

    /// `true` se nenhum domina o outro.
    pub fn is_concurrent(&self, other: &Self) -> bool {
        self.compare(other).is_none()
    }

    /// Remove entradas zeradas (forma canônica após desserializar).
    pub fn normalize(&mut self) {
        self.entries.retain(|_, c| *c > 0);
    }
}

impl PartialOrd for VersionVector {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        self.compare(other)
    }
}

/// Contexto causal: vetor de versões + nuvem de dots fora de ordem.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct CausalContext {
    vv: VersionVector,
    cloud: BTreeSet<Dot>,
}

impl CausalContext {
    /// Contexto vazio.
    pub fn new() -> Self {
        Self::default()
    }

    /// Contexto formado por um conjunto de dots.
    pub fn from_dots<I: IntoIterator<Item = Dot>>(dots: I) -> Self {
        let mut c = Self::new();
        for d in dots {
            c.insert(d);
        }
        c
    }

    /// Vetor de versões compactado (prefixo contíguo).
    pub fn version_vector(&self) -> &VersionVector {
        &self.vv
    }

    /// Quantidade de dots fora de ordem pendentes.
    pub fn cloud_len(&self) -> usize {
        self.cloud.len()
    }

    /// `true` se o dot já foi observado.
    pub fn contains(&self, dot: &Dot) -> bool {
        self.vv.contains(dot) || self.cloud.contains(dot)
    }

    /// Registra um dot e recompacta.
    pub fn insert(&mut self, dot: Dot) {
        if self.vv.contains(&dot) || dot.counter == 0 {
            return;
        }
        self.cloud.insert(dot);
        self.compact();
    }

    /// Próximo dot livre para a réplica (acima de tudo que o contexto conhece).
    pub fn next_dot(&self, replica: &str) -> Result<Dot> {
        let mut max = self.vv.get(replica);
        for d in self.cloud.range(Dot::new(replica, 0)..) {
            if d.replica != replica {
                break;
            }
            max = max.max(d.counter);
        }
        let next = max.checked_add(1).ok_or_else(|| CrdtError::Overflow {
            replica: replica.to_string(),
        })?;
        Ok(Dot::new(replica, next))
    }

    /// Junção (união de conjuntos de dots).
    pub fn join(&mut self, other: &Self) {
        self.vv.merge(&other.vv);
        self.cloud.extend(other.cloud.iter().cloned());
        self.compact();
    }

    /// Canonicaliza vetor e nuvem (útil após desserializar).
    pub fn normalize(&mut self) {
        self.vv.normalize();
        self.cloud.retain(|d| d.counter > 0);
        self.compact();
    }

    fn compact(&mut self) {
        loop {
            let mut progressed = false;
            let snapshot: Vec<Dot> = self.cloud.iter().cloned().collect();
            for d in snapshot {
                let cur = self.vv.get(&d.replica);
                if d.counter <= cur {
                    self.cloud.remove(&d);
                } else if cur.checked_add(1) == Some(d.counter) {
                    self.vv.set_max(&d.replica, d.counter);
                    self.cloud.remove(&d);
                    progressed = true;
                }
            }
            if !progressed {
                break;
            }
        }
    }
}

/// Junção de dots de uma entrada (ambos os lados ordenados): mantém dots
/// presentes nos dois lados ou não vistos pelo contexto do outro lado.
pub(super) fn join_dots(
    a: &[Dot],
    a_ctx: &CausalContext,
    b: &[Dot],
    b_ctx: &CausalContext,
) -> Vec<Dot> {
    let mut out: Vec<Dot> = a
        .iter()
        .filter(|d| b.binary_search(d).is_ok() || !b_ctx.contains(d))
        .cloned()
        .collect();
    out.extend(
        b.iter()
            .filter(|d| a.binary_search(d).is_err() && !a_ctx.contains(d))
            .cloned(),
    );
    out.sort();
    out.dedup();
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vv(items: &[(&str, u64)]) -> VersionVector {
        let mut v = VersionVector::new();
        for (r, c) in items {
            v.set_max(r, *c);
        }
        v
    }

    #[test]
    fn partial_order() {
        let a = vv(&[("a", 1), ("b", 2)]);
        let b = vv(&[("a", 2), ("b", 2)]);
        assert_eq!(a.compare(&b), Some(Ordering::Less));
        assert_eq!(b.compare(&a), Some(Ordering::Greater));
        assert_eq!(a.compare(&a), Some(Ordering::Equal));
        let d = vv(&[("a", 1), ("c", 1)]);
        assert!(a.is_concurrent(&d));
        assert_eq!(a.partial_cmp(&d), None);
        assert!(b.dominates(&a));
        assert!(!a.dominates(&b));
        assert!(VersionVector::new() < a);
    }

    #[test]
    fn increment_and_overflow() {
        let mut v = VersionVector::new();
        assert_eq!(v.increment("a").unwrap(), Dot::new("a", 1));
        assert_eq!(v.increment("a").unwrap(), Dot::new("a", 2));
        v.set_max("z", u64::MAX);
        assert!(matches!(v.increment("z"), Err(CrdtError::Overflow { .. })));
        assert_eq!(v.get("z"), u64::MAX);
    }

    #[test]
    fn merge_is_max() {
        let mut a = vv(&[("a", 3), ("b", 1)]);
        a.merge(&vv(&[("a", 2), ("b", 5), ("c", 1)]));
        assert_eq!(a, vv(&[("a", 3), ("b", 5), ("c", 1)]));
        assert_eq!(a.len(), 3);
        assert!(!a.is_empty());
        assert_eq!(a.iter().count(), 3);
    }

    #[test]
    fn context_compacts_cloud() {
        let mut c = CausalContext::new();
        c.insert(Dot::new("a", 2));
        assert_eq!(c.cloud_len(), 1);
        assert!(c.contains(&Dot::new("a", 2)));
        assert!(!c.contains(&Dot::new("a", 1)));
        c.insert(Dot::new("a", 1));
        assert_eq!(c.cloud_len(), 0);
        assert_eq!(c.version_vector().get("a"), 2);
        c.insert(Dot::new("a", 0));
        assert_eq!(c.cloud_len(), 0);
    }

    #[test]
    fn context_canonical_equality() {
        let x = CausalContext::from_dots(vec![Dot::new("a", 2), Dot::new("a", 1)]);
        let y = CausalContext::from_dots(vec![Dot::new("a", 1), Dot::new("a", 2)]);
        assert_eq!(x, y);
    }

    #[test]
    fn next_dot_accounts_for_cloud() {
        let mut c = CausalContext::new();
        c.insert(Dot::new("a", 1));
        c.insert(Dot::new("a", 5));
        c.insert(Dot::new("b", 9));
        assert_eq!(c.next_dot("a").unwrap(), Dot::new("a", 6));
        assert_eq!(c.next_dot("b").unwrap(), Dot::new("b", 10));
        assert_eq!(c.next_dot("zz").unwrap(), Dot::new("zz", 1));
        c.insert(Dot::new("m", u64::MAX));
        assert!(c.next_dot("m").is_err());
    }

    #[test]
    fn join_is_union() {
        let mut x = CausalContext::from_dots(vec![Dot::new("a", 1), Dot::new("a", 3)]);
        let y = CausalContext::from_dots(vec![Dot::new("a", 2), Dot::new("b", 4)]);
        x.join(&y);
        assert_eq!(x.version_vector().get("a"), 3);
        assert!(x.contains(&Dot::new("b", 4)));
        assert!(!x.contains(&Dot::new("b", 3)));
    }

    #[test]
    fn join_dots_rules() {
        let a = vec![Dot::new("a", 1), Dot::new("a", 2)];
        let a_ctx = CausalContext::from_dots(a.clone());
        let b = vec![Dot::new("a", 2), Dot::new("b", 1)];
        let b_ctx = CausalContext::from_dots(b.clone());
        let r = join_dots(&a, &a_ctx, &b, &b_ctx);
        assert_eq!(
            r,
            vec![Dot::new("a", 1), Dot::new("a", 2), Dot::new("b", 1)]
        );
        let b_ctx2 = CausalContext::from_dots(vec![Dot::new("a", 1), Dot::new("a", 2)]);
        let r2 = join_dots(&a, &a_ctx, &[], &b_ctx2);
        assert!(r2.is_empty());
    }

    #[test]
    fn normalize_drops_zero() {
        let mut v = VersionVector::new();
        v.entries.insert("a".into(), 0);
        v.normalize();
        assert!(v.is_empty());
    }
}
