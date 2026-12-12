//! Registradores: [`LWWRegister`] (último escritor vence) e [`MVRegister`]
//! (multi-valor: preserva escritas concorrentes).

use super::clock::{CausalContext, Dot, ReplicaId};
use super::error::Result;
use super::Crdt;
use serde::{Deserialize, Serialize};

/// Escrita de um [`LWWRegister`]. A ordem derivada é
/// `(timestamp, replica, value)`: o maior vence; empates de timestamp são
/// desempatados pelo id da réplica e, por último, pelo valor (determinismo).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct LwwEntry<T> {
    /// Timestamp lógico/físico injetado pelo chamador.
    pub timestamp: u64,
    /// Réplica autora da escrita.
    pub replica: ReplicaId,
    /// Valor escrito.
    pub value: T,
}

/// Registrador "último escritor vence" com desempate por id de réplica.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LWWRegister<T> {
    entry: Option<LwwEntry<T>>,
}

impl<T> Default for LWWRegister<T> {
    fn default() -> Self {
        Self { entry: None }
    }
}

impl<T: Ord + Clone> LWWRegister<T> {
    /// Registrador vazio.
    pub fn new() -> Self {
        Self::default()
    }

    /// Valor atual, se houver.
    pub fn get(&self) -> Option<&T> {
        self.entry.as_ref().map(|e| &e.value)
    }

    /// Escrita vencedora atual (com metadados).
    pub fn entry(&self) -> Option<&LwwEntry<T>> {
        self.entry.as_ref()
    }

    /// Escreve `value` com o timestamp dado e devolve o delta. Uma escrita
    /// mais antiga que a atual não altera o estado (o delta ainda é válido).
    pub fn set(&mut self, value: T, timestamp: u64, replica: &str) -> Self {
        let delta = Self {
            entry: Some(LwwEntry {
                timestamp,
                replica: replica.to_string(),
                value,
            }),
        };
        self.merge(&delta);
        delta
    }
}

impl<T: Ord + Clone> Crdt for LWWRegister<T> {
    type Value = Option<T>;

    fn merge(&mut self, other: &Self) {
        if other.entry > self.entry {
            self.entry = other.entry.clone();
        }
    }

    fn value(&self) -> Option<T> {
        self.get().cloned()
    }
}

/// Valor de um [`MVRegister`] tagueado com o dot que o criou.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MvEntry<T> {
    /// Dot da escrita.
    pub dot: Dot,
    /// Valor escrito.
    pub value: T,
}

/// Registrador multi-valor. Cada escrita substitui todos os valores que a
/// réplica havia observado; escritas concorrentes coexistem até que uma nova
/// escrita (que as tenha visto) as resolva. O contexto causal contém o vetor
/// de versões das escritas observadas (mais uma nuvem para deltas fora de
/// ordem).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MVRegister<T> {
    entries: Vec<MvEntry<T>>,
    ctx: CausalContext,
}

impl<T> Default for MVRegister<T> {
    fn default() -> Self {
        Self {
            entries: Vec::new(),
            ctx: CausalContext::new(),
        }
    }
}

impl<T: Ord + Clone> MVRegister<T> {
    /// Registrador vazio.
    pub fn new() -> Self {
        Self::default()
    }

    /// Valores concorrentes atuais, ordenados e sem repetição.
    pub fn values(&self) -> Vec<T> {
        let mut v: Vec<T> = self.entries.iter().map(|e| e.value.clone()).collect();
        v.sort();
        v.dedup();
        v
    }

    /// Número de escritas concorrentes vivas.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// `true` se não há valor.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Contexto causal (vetor de versões observado).
    pub fn context(&self) -> &CausalContext {
        &self.ctx
    }

    /// Escreve `value` a partir da réplica, superando tudo que foi observado
    /// aqui. Devolve o delta.
    pub fn set(&mut self, replica: &str, value: T) -> Result<Self> {
        let dot = self.ctx.next_dot(replica)?;
        let mut ctx = self.ctx.clone();
        ctx.insert(dot.clone());
        let delta = Self {
            entries: vec![MvEntry { dot, value }],
            ctx,
        };
        self.merge(&delta);
        Ok(delta)
    }

    /// Apaga o valor observado (delta sem entradas, com o contexto atual).
    pub fn clear(&mut self) -> Self {
        let delta = Self {
            entries: Vec::new(),
            ctx: self.ctx.clone(),
        };
        self.merge(&delta);
        delta
    }
}

impl<T: Ord + Clone> Crdt for MVRegister<T> {
    type Value = Vec<T>;

    fn merge(&mut self, other: &Self) {
        let mut out: Vec<MvEntry<T>> = Vec::new();
        for e in &self.entries {
            match other.entries.binary_search_by(|o| o.dot.cmp(&e.dot)) {
                Ok(i) => {
                    let o = &other.entries[i];
                    let value = if o.value > e.value {
                        o.value.clone()
                    } else {
                        e.value.clone()
                    };
                    out.push(MvEntry {
                        dot: e.dot.clone(),
                        value,
                    });
                }
                Err(_) => {
                    if !other.ctx.contains(&e.dot) {
                        out.push(e.clone());
                    }
                }
            }
        }
        for o in &other.entries {
            let known = self.entries.binary_search_by(|e| e.dot.cmp(&o.dot)).is_ok();
            if !known && !self.ctx.contains(&o.dot) {
                out.push(o.clone());
            }
        }
        out.sort_by(|a, b| a.dot.cmp(&b.dot));
        self.entries = out;
        self.ctx.join(&other.ctx);
    }

    fn value(&self) -> Vec<T> {
        self.values()
    }

    fn normalize(&mut self) {
        self.entries.sort_by(|a, b| a.dot.cmp(&b.dot));
        self.entries.dedup_by(|a, b| a.dot == b.dot);
        self.ctx.normalize();
        for e in &self.entries {
            self.ctx.insert(e.dot.clone());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lww_latest_timestamp_wins() {
        let mut a = LWWRegister::new();
        let mut b = LWWRegister::new();
        a.set(1u8, 10, "a");
        b.set(2u8, 20, "b");
        a.merge(&b);
        b.merge(&a);
        assert_eq!(a.get(), Some(&2));
        assert_eq!(a, b);
        a.set(9, 5, "a");
        assert_eq!(a.get(), Some(&2));
    }

    #[test]
    fn lww_replica_tiebreak_is_symmetric() {
        let mut a = LWWRegister::new();
        let mut b = LWWRegister::new();
        a.set(1u8, 7, "a");
        b.set(2u8, 7, "b");
        let mut x = a.clone();
        x.merge(&b);
        let mut y = b.clone();
        y.merge(&a);
        assert_eq!(x, y);
        assert_eq!(x.get(), Some(&2));
        assert_eq!(x.entry().map(|e| e.replica.as_str()), Some("b"));
    }

    #[test]
    fn lww_same_ts_same_replica_uses_value() {
        let mut a = LWWRegister::new();
        let mut b = LWWRegister::new();
        a.set(1u8, 3, "r");
        b.set(5u8, 3, "r");
        let mut x = a.clone();
        x.merge(&b);
        let mut y = b.clone();
        y.merge(&a);
        assert_eq!(x, y);
    }

    #[test]
    fn lww_empty() {
        let r: LWWRegister<u8> = LWWRegister::new();
        assert_eq!(r.value(), None);
        let mut s = r.clone();
        s.set(1, 0, "a");
        let mut t = r.clone();
        t.merge(&s);
        assert_eq!(t.value(), Some(1));
    }

    #[test]
    fn mv_concurrent_writes_coexist() {
        let mut a = MVRegister::new();
        let mut b = MVRegister::new();
        a.set("a", 1u8).unwrap();
        b.set("b", 2u8).unwrap();
        let (sa, sb) = (a.clone(), b.clone());
        a.merge(&sb);
        b.merge(&sa);
        assert_eq!(a, b);
        assert_eq!(a.values(), vec![1, 2]);
        assert_eq!(a.len(), 2);
    }

    #[test]
    fn mv_write_after_merge_resolves() {
        let mut a = MVRegister::new();
        let mut b = MVRegister::new();
        a.set("a", 1u8).unwrap();
        b.set("b", 2u8).unwrap();
        a.merge(&b);
        let d = a.set("a", 3).unwrap();
        b.merge(&d);
        assert_eq!(a.values(), vec![3]);
        assert_eq!(b, a);
    }

    #[test]
    fn mv_delta_out_of_order_and_duplicates() {
        let mut a = MVRegister::new();
        let d1 = a.set("a", 1u8).unwrap();
        let d2 = a.set("a", 2).unwrap();
        let mut r = MVRegister::new();
        r.merge(&d2);
        r.merge(&d1);
        r.merge(&d2);
        assert_eq!(r, a);
        assert_eq!(r.values(), vec![2]);
    }

    #[test]
    fn mv_clear_and_empty() {
        let mut a = MVRegister::new();
        assert!(a.is_empty());
        a.set("a", 1u8).unwrap();
        let mut b = a.clone();
        let d = a.clear();
        assert!(a.is_empty());
        b.merge(&d);
        assert!(b.is_empty());
        assert_eq!(b.context().version_vector().get("a"), 1);
    }

    #[test]
    fn mv_concurrent_clear_loses_to_write() {
        let mut a = MVRegister::new();
        a.set("a", 1u8).unwrap();
        let mut b = a.clone();
        let dc = a.clear();
        let dw = b.set("b", 2).unwrap();
        a.merge(&dw);
        b.merge(&dc);
        assert_eq!(a, b);
        assert_eq!(a.values(), vec![2]);
    }

    #[test]
    fn mv_normalize_sorts_and_dedups() {
        let mut r = MVRegister {
            entries: vec![
                MvEntry {
                    dot: Dot::new("b", 1),
                    value: 2u8,
                },
                MvEntry {
                    dot: Dot::new("a", 1),
                    value: 1u8,
                },
                MvEntry {
                    dot: Dot::new("a", 1),
                    value: 1u8,
                },
            ],
            ctx: CausalContext::new(),
        };
        r.normalize();
        assert_eq!(r.len(), 2);
        assert!(r.context().contains(&Dot::new("b", 1)));
    }
}
