//! `distinct` incremental e agregações por grupo com retrações.

use std::collections::BTreeMap;

use super::zset::{ZSet, DEFAULT_MAX_ENTRIES};
use super::{IncrementalError, Result};

/// `distinct` incremental: emite +1 quando a chave passa a ter peso positivo
/// e -1 quando deixa de ter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncrementalDistinct<K: Ord> {
    state: ZSet<K>,
    max_entries: usize,
}

impl<K: Ord + Clone> Default for IncrementalDistinct<K> {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_ENTRIES)
    }
}

impl<K: Ord + Clone> IncrementalDistinct<K> {
    /// Cria o operador com limite de entradas de estado.
    pub fn new(max_entries: usize) -> Self {
        Self {
            state: ZSet::new(),
            max_entries,
        }
    }

    /// Estado integrado (pesos acumulados da entrada).
    pub fn state(&self) -> &ZSet<K> {
        &self.state
    }

    /// Processa um delta de entrada e devolve o delta do conjunto distinto.
    pub fn step(&mut self, delta: &ZSet<K>) -> Result<ZSet<K>> {
        self.state.check_delta(delta, self.max_entries)?;
        let mut out = ZSet::new();
        for (k, dw) in delta.iter() {
            let old = self.state.weight(k);
            let new = old
                .checked_add(dw)
                .ok_or(IncrementalError::WeightOverflow)?;
            let change = i64::from(new > 0) - i64::from(old > 0);
            out.insert(k.clone(), change)?;
        }
        self.state.commit(delta);
        Ok(out)
    }
}

/// Função de agregação suportada.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Aggregate {
    /// Soma dos pesos (cardinalidade do multiconjunto).
    Count,
    /// Soma `valor * peso`.
    Sum,
    /// Menor valor presente.
    Min,
    /// Maior valor presente.
    Max,
}

impl Aggregate {
    /// Avalia o agregado de um grupo (`valor -> peso > 0`); `None` se vazio.
    fn eval(self, group: &BTreeMap<i64, i64>) -> Result<Option<i64>> {
        if group.is_empty() {
            return Ok(None);
        }
        let v = match self {
            Aggregate::Count => group.values().try_fold(0i64, |a, &w| {
                a.checked_add(w).ok_or(IncrementalError::WeightOverflow)
            })?,
            Aggregate::Sum => group.iter().try_fold(0i64, |a, (&v, &w)| {
                let p = v.checked_mul(w).ok_or(IncrementalError::WeightOverflow)?;
                a.checked_add(p).ok_or(IncrementalError::WeightOverflow)
            })?,
            Aggregate::Min => group.keys().next().copied().unwrap_or_default(),
            Aggregate::Max => group.keys().next_back().copied().unwrap_or_default(),
        };
        Ok(Some(v))
    }
}

/// Agrupa um Z-set `(grupo, valor)` em multiconjuntos, rejeitando pesos negativos.
fn group_up<G: Ord + Clone>(z: &ZSet<(G, i64)>) -> Result<BTreeMap<G, BTreeMap<i64, i64>>> {
    let mut groups: BTreeMap<G, BTreeMap<i64, i64>> = BTreeMap::new();
    for ((g, v), w) in z.iter() {
        if w < 0 {
            return Err(IncrementalError::NegativeWeight { weight: w });
        }
        groups.entry(g.clone()).or_default().insert(*v, w);
    }
    Ok(groups)
}

/// Agregação completa (recomputação): saída `{(grupo, agregado): 1}`.
pub fn aggregate<G: Ord + Clone>(z: &ZSet<(G, i64)>, agg: Aggregate) -> Result<ZSet<(G, i64)>> {
    let mut out = ZSet::new();
    for (g, m) in group_up(z)? {
        if let Some(v) = agg.eval(&m)? {
            out.insert((g, v), 1)?;
        }
    }
    Ok(out)
}

/// Agregação incremental por grupo. Entrada: Z-set de `(grupo, valor)`;
/// saída: delta de `(grupo, agregado)` com retração da linha antiga e
/// inserção da nova. Min/Max mantêm o multiconjunto do grupo e por isso
/// suportam remoções do extremo atual.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupAggregate<G: Ord> {
    agg: Aggregate,
    groups: BTreeMap<G, BTreeMap<i64, i64>>,
    entries: usize,
    max_entries: usize,
}

impl<G: Ord + Clone> GroupAggregate<G> {
    /// Cria o operador para `agg` com limite de pares `(grupo, valor)` retidos.
    pub fn new(agg: Aggregate, max_entries: usize) -> Self {
        Self {
            agg,
            groups: BTreeMap::new(),
            entries: 0,
            max_entries,
        }
    }

    /// Cria o operador com o limite padrão.
    pub fn with_default_limit(agg: Aggregate) -> Self {
        Self::new(agg, DEFAULT_MAX_ENTRIES)
    }

    /// Número de grupos não vazios.
    pub fn group_count(&self) -> usize {
        self.groups.len()
    }

    /// Número de pares `(grupo, valor)` retidos.
    pub fn state_len(&self) -> usize {
        self.entries
    }

    /// Agregado corrente de um grupo, se existir.
    pub fn current(&self, group: &G) -> Result<Option<i64>> {
        match self.groups.get(group) {
            Some(m) => self.agg.eval(m),
            None => Ok(None),
        }
    }

    /// Processa um delta. Atômico: erros (overflow, peso negativo, capacidade)
    /// deixam o estado intacto.
    pub fn step(&mut self, delta: &ZSet<(G, i64)>) -> Result<ZSet<(G, i64)>> {
        let mut changes: BTreeMap<&G, Vec<(i64, i64)>> = BTreeMap::new();
        for ((g, v), w) in delta.iter() {
            changes.entry(g).or_default().push((*v, w));
        }
        let mut out = ZSet::new();
        let mut staged: Vec<(G, BTreeMap<i64, i64>)> = Vec::with_capacity(changes.len());
        let mut entries = self.entries;
        for (g, list) in changes {
            let old_group = self.groups.get(g);
            let old_agg = match old_group {
                Some(m) => self.agg.eval(m)?,
                None => None,
            };
            let mut m = old_group.cloned().unwrap_or_default();
            let old_len = m.len();
            for (v, dw) in list {
                let nw = m
                    .get(&v)
                    .copied()
                    .unwrap_or(0)
                    .checked_add(dw)
                    .ok_or(IncrementalError::WeightOverflow)?;
                if nw < 0 {
                    return Err(IncrementalError::NegativeWeight { weight: nw });
                }
                if nw == 0 {
                    m.remove(&v);
                } else {
                    m.insert(v, nw);
                }
            }
            entries = entries.saturating_sub(old_len).saturating_add(m.len());
            let new_agg = self.agg.eval(&m)?;
            if old_agg != new_agg {
                if let Some(o) = old_agg {
                    out.insert((g.clone(), o), -1)?;
                }
                if let Some(n) = new_agg {
                    out.insert((g.clone(), n), 1)?;
                }
            }
            staged.push((g.clone(), m));
        }
        if entries > self.max_entries {
            return Err(IncrementalError::CapacityExceeded {
                limit: self.max_entries,
                requested: entries,
            });
        }
        for (g, m) in staged {
            if m.is_empty() {
                self.groups.remove(&g);
            } else {
                self.groups.insert(g, m);
            }
        }
        self.entries = entries;
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn z(p: &[(i32, i64)]) -> ZSet<i32> {
        ZSet::from_pairs(p.iter().copied()).unwrap()
    }
    fn g(p: &[((u8, i64), i64)]) -> ZSet<(u8, i64)> {
        ZSet::from_pairs(p.iter().copied()).unwrap()
    }

    #[test]
    fn distinct_emits_only_transitions() {
        let mut d = IncrementalDistinct::<i32>::default();
        assert_eq!(d.step(&z(&[(1, 1)])).unwrap(), z(&[(1, 1)]));
        assert!(d.step(&z(&[(1, 2)])).unwrap().is_empty());
        assert!(d.step(&z(&[(1, -2)])).unwrap().is_empty());
        assert_eq!(d.step(&z(&[(1, -1)])).unwrap(), z(&[(1, -1)]));
        assert!(d.state().is_empty());
    }

    #[test]
    fn distinct_handles_negative_then_positive() {
        let mut d = IncrementalDistinct::<i32>::default();
        assert!(d.step(&z(&[(1, -1)])).unwrap().is_empty());
        assert!(d.step(&z(&[(1, 1)])).unwrap().is_empty());
        assert_eq!(d.step(&z(&[(1, 1)])).unwrap(), z(&[(1, 1)]));
    }

    #[test]
    fn distinct_capacity_and_overflow_atomic() {
        let mut d = IncrementalDistinct::<i32>::new(1);
        d.step(&z(&[(1, i64::MAX)])).unwrap();
        assert!(d.step(&z(&[(2, 1)])).is_err());
        assert_eq!(d.step(&z(&[(1, 1)])), Err(IncrementalError::WeightOverflow));
        assert_eq!(d.state().weight(&1), i64::MAX);
    }

    #[test]
    fn count_and_sum_with_retraction() {
        let mut c = GroupAggregate::<u8>::with_default_limit(Aggregate::Count);
        let o = c.step(&g(&[((1, 5), 1), ((1, 7), 1)])).unwrap();
        assert_eq!(o, g(&[((1, 2), 1)]));
        let o = c.step(&g(&[((1, 5), -1)])).unwrap();
        assert_eq!(o, g(&[((1, 2), -1), ((1, 1), 1)]));
        let o = c.step(&g(&[((1, 7), -1)])).unwrap();
        assert_eq!(o, g(&[((1, 1), -1)]));
        assert_eq!(c.group_count(), 0);
        assert_eq!(c.state_len(), 0);

        let mut s = GroupAggregate::<u8>::with_default_limit(Aggregate::Sum);
        s.step(&g(&[((1, 5), 2), ((2, 3), 1)])).unwrap();
        assert_eq!(s.current(&1).unwrap(), Some(10));
        let o = s.step(&g(&[((1, 5), -1)])).unwrap();
        assert_eq!(o, g(&[((1, 10), -1), ((1, 5), 1)]));
        assert_eq!(s.current(&9).unwrap(), None);
    }

    #[test]
    fn min_max_recover_after_extreme_removed() {
        let mut mn = GroupAggregate::<u8>::with_default_limit(Aggregate::Min);
        let mut mx = GroupAggregate::<u8>::with_default_limit(Aggregate::Max);
        let ins = g(&[((1, 3), 1), ((1, 9), 1), ((1, 5), 1)]);
        mn.step(&ins).unwrap();
        mx.step(&ins).unwrap();
        assert_eq!(mn.current(&1).unwrap(), Some(3));
        assert_eq!(mx.current(&1).unwrap(), Some(9));
        let del = g(&[((1, 3), -1), ((1, 9), -1)]);
        assert_eq!(mn.step(&del).unwrap(), g(&[((1, 3), -1), ((1, 5), 1)]));
        assert_eq!(mx.step(&del).unwrap(), g(&[((1, 9), -1), ((1, 5), 1)]));
        // Valor não-extremo não gera saída.
        assert!(mn.step(&g(&[((1, 8), 1)])).unwrap().is_empty());
    }

    #[test]
    fn unchanged_aggregate_emits_nothing() {
        let mut s = GroupAggregate::<u8>::with_default_limit(Aggregate::Sum);
        s.step(&g(&[((1, 4), 1), ((1, 6), 1)])).unwrap();
        // Troca {4, 6} por {7, 3}: a soma continua 10.
        let o = s
            .step(&g(&[((1, 7), 1), ((1, 3), 1), ((1, 4), -1), ((1, 6), -1)]))
            .unwrap();
        assert!(o.is_empty());
        assert_eq!(s.current(&1).unwrap(), Some(10));
    }

    #[test]
    fn errors_leave_state_untouched() {
        let mut c = GroupAggregate::<u8>::new(Aggregate::Count, 2);
        c.step(&g(&[((1, 1), 1)])).unwrap();
        let before = c.clone();
        // Peso negativo (retração de algo inexistente).
        assert_eq!(
            c.step(&g(&[((2, 1), -1)])),
            Err(IncrementalError::NegativeWeight { weight: -1 })
        );
        assert_eq!(c, before);
        // Capacidade: 1 + 2 novos > 2.
        let e = c.step(&g(&[((2, 1), 1), ((2, 2), 1)])).unwrap_err();
        assert!(matches!(e, IncrementalError::CapacityExceeded { .. }));
        assert_eq!(c, before);
        // Overflow na soma.
        let mut s = GroupAggregate::<u8>::with_default_limit(Aggregate::Sum);
        s.step(&g(&[((1, i64::MAX), 1)])).unwrap();
        let before = s.clone();
        assert_eq!(
            s.step(&g(&[((1, 1), 1)])),
            Err(IncrementalError::WeightOverflow)
        );
        assert_eq!(s, before);
    }

    #[test]
    fn full_aggregate_matches_definition() {
        let s = g(&[((1, 2), 3), ((1, 8), 1), ((2, -4), 2)]);
        assert_eq!(
            aggregate(&s, Aggregate::Count).unwrap(),
            g(&[((1, 4), 1), ((2, 2), 1)])
        );
        assert_eq!(
            aggregate(&s, Aggregate::Sum).unwrap(),
            g(&[((1, 14), 1), ((2, -8), 1)])
        );
        assert_eq!(
            aggregate(&s, Aggregate::Min).unwrap(),
            g(&[((1, 2), 1), ((2, -4), 1)])
        );
        assert_eq!(
            aggregate(&s, Aggregate::Max).unwrap(),
            g(&[((1, 8), 1), ((2, -4), 1)])
        );
        let bad = g(&[((1, 1), -1)]);
        assert!(aggregate(&bad, Aggregate::Count).is_err());
    }
}
