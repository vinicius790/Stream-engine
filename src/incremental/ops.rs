//! Operadores de integração/diferenciação e join bilinear incremental.

use std::collections::BTreeMap;

use super::zset::{ZSet, DEFAULT_MAX_ENTRIES};
use super::{IncrementalError, Result};

fn mul(a: i64, b: i64) -> Result<i64> {
    a.checked_mul(b).ok_or(IncrementalError::WeightOverflow)
}

fn check_cap(len: usize, max: usize) -> Result<()> {
    if len > max {
        Err(IncrementalError::CapacityExceeded {
            limit: max,
            requested: len,
        })
    } else {
        Ok(())
    }
}

/// Integração `I`: acumula deltas, produzindo a coleção completa.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Integrator<K: Ord> {
    state: ZSet<K>,
    max_entries: usize,
}

impl<K: Ord + Clone> Default for Integrator<K> {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_ENTRIES)
    }
}

impl<K: Ord + Clone> Integrator<K> {
    /// Cria um integrador com limite de entradas.
    pub fn new(max_entries: usize) -> Self {
        Self {
            state: ZSet::new(),
            max_entries,
        }
    }

    /// Soma `delta` ao acumulado (atômico) e devolve o novo total.
    pub fn step(&mut self, delta: &ZSet<K>) -> Result<&ZSet<K>> {
        self.state.apply_delta(delta, self.max_entries)?;
        Ok(&self.state)
    }

    /// Valor acumulado corrente.
    pub fn state(&self) -> &ZSet<K> {
        &self.state
    }

    /// Zera o acumulado.
    pub fn reset(&mut self) {
        self.state = ZSet::new();
    }
}

/// Diferenciação `D`: converte uma sequência de coleções em deltas.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Differentiator<K: Ord> {
    prev: ZSet<K>,
}

impl<K: Ord + Clone> Default for Differentiator<K> {
    fn default() -> Self {
        Self { prev: ZSet::new() }
    }
}

impl<K: Ord + Clone> Differentiator<K> {
    /// Cria um diferenciador cuja coleção anterior é vazia.
    pub fn new() -> Self {
        Self::default()
    }

    /// Devolve `input - anterior` e memoriza `input`.
    pub fn step(&mut self, input: &ZSet<K>) -> Result<ZSet<K>> {
        let d = input.sub(&self.prev)?;
        self.prev = input.clone();
        Ok(d)
    }

    /// Coleção da entrada anterior.
    pub fn previous(&self) -> &ZSet<K> {
        &self.prev
    }
}

/// Índice chave -> (valor -> peso), com contagem de entradas.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Index<K: Ord, V: Ord> {
    map: BTreeMap<K, BTreeMap<V, i64>>,
    entries: usize,
}

impl<K: Ord + Clone, V: Ord + Clone> Index<K, V> {
    fn new() -> Self {
        Self {
            map: BTreeMap::new(),
            entries: 0,
        }
    }

    fn from_zset(z: &ZSet<(K, V)>) -> Self {
        let mut idx = Self::new();
        idx.commit(z);
        idx
    }

    fn get(&self, k: &K) -> Option<&BTreeMap<V, i64>> {
        self.map.get(k)
    }

    fn weight(&self, k: &K, v: &V) -> i64 {
        self.map.get(k).and_then(|m| m.get(v)).copied().unwrap_or(0)
    }

    fn check_delta(&self, delta: &ZSet<(K, V)>, max: usize) -> Result<()> {
        let mut len = self.entries;
        for ((k, v), w) in delta.iter() {
            let old = self.weight(k, v);
            let nw = old.checked_add(w).ok_or(IncrementalError::WeightOverflow)?;
            if old == 0 && nw != 0 {
                len = len.saturating_add(1);
            } else if old != 0 && nw == 0 {
                len = len.saturating_sub(1);
            }
        }
        check_cap(len, max)
    }

    fn commit(&mut self, delta: &ZSet<(K, V)>) {
        for ((k, v), w) in delta.iter() {
            let inner = self.map.entry(k.clone()).or_default();
            let old = inner.get(v).copied().unwrap_or(0);
            let nw = old.saturating_add(w);
            if nw == 0 {
                if old != 0 {
                    inner.remove(v);
                    self.entries = self.entries.saturating_sub(1);
                }
            } else {
                if old == 0 {
                    self.entries = self.entries.saturating_add(1);
                }
                inner.insert(v.clone(), nw);
            }
            if inner.is_empty() {
                self.map.remove(k);
            }
        }
    }
}

/// Join (equi-join por chave) completo: `{(k,a,b): wa*wb}`. Usado como
/// referência de recomputação.
pub fn join<K, A, B>(a: &ZSet<(K, A)>, b: &ZSet<(K, B)>) -> Result<ZSet<(K, A, B)>>
where
    K: Ord + Clone,
    A: Ord + Clone,
    B: Ord + Clone,
{
    let idx = Index::from_zset(b);
    let mut out = ZSet::new();
    join_into(a, &idx, &mut out)?;
    Ok(out)
}

/// Acumula em `out` o join do Z-set `left` com o índice `right`.
fn join_into<K, A, B>(
    left: &ZSet<(K, A)>,
    right: &Index<K, B>,
    out: &mut ZSet<(K, A, B)>,
) -> Result<()>
where
    K: Ord + Clone,
    A: Ord + Clone,
    B: Ord + Clone,
{
    for ((k, a), wa) in left.iter() {
        if let Some(bs) = right.get(k) {
            for (b, &wb) in bs {
                out.insert((k.clone(), a.clone(), b.clone()), mul(wa, wb)?)?;
            }
        }
    }
    Ok(())
}

/// Join incremental bilinear:
/// `Δ(A⋈B) = ΔA⋈B + A⋈ΔB + ΔA⋈ΔB`, onde `A` e `B` são os estados anteriores.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncrementalJoin<K: Ord, A: Ord, B: Ord> {
    left: Index<K, A>,
    right: Index<K, B>,
    max_entries: usize,
}

impl<K: Ord + Clone, A: Ord + Clone, B: Ord + Clone> Default for IncrementalJoin<K, A, B> {
    fn default() -> Self {
        Self::new(DEFAULT_MAX_ENTRIES)
    }
}

impl<K: Ord + Clone, A: Ord + Clone, B: Ord + Clone> IncrementalJoin<K, A, B> {
    /// Cria o join com limite de entradas por lado (e para cada delta de saída).
    pub fn new(max_entries: usize) -> Self {
        Self {
            left: Index::new(),
            right: Index::new(),
            max_entries,
        }
    }

    /// Entradas atualmente retidas (lado esquerdo, lado direito).
    pub fn state_len(&self) -> (usize, usize) {
        (self.left.entries, self.right.entries)
    }

    /// Processa os deltas `da` e `db` e devolve o delta do join. Atômico:
    /// em caso de erro o estado permanece como estava.
    pub fn step(&mut self, da: &ZSet<(K, A)>, db: &ZSet<(K, B)>) -> Result<ZSet<(K, A, B)>> {
        self.left.check_delta(da, self.max_entries)?;
        self.right.check_delta(db, self.max_entries)?;
        let mut out = ZSet::new();
        // ΔA ⋈ B
        join_into(da, &self.right, &mut out)?;
        check_cap(out.len(), self.max_entries)?;
        // A ⋈ ΔB
        for ((k, b), wb) in db.iter() {
            if let Some(as_) = self.left.get(k) {
                for (a, &wa) in as_ {
                    out.insert((k.clone(), a.clone(), b.clone()), mul(wa, wb)?)?;
                }
            }
        }
        check_cap(out.len(), self.max_entries)?;
        // ΔA ⋈ ΔB
        let db_idx = Index::from_zset(db);
        join_into(da, &db_idx, &mut out)?;
        check_cap(out.len(), self.max_entries)?;
        self.left.commit(da);
        self.right.commit(db);
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type L = ZSet<(u8, i32)>;
    type R = ZSet<(u8, char)>;

    fn l(p: &[((u8, i32), i64)]) -> L {
        ZSet::from_pairs(p.iter().copied()).unwrap()
    }
    fn r(p: &[((u8, char), i64)]) -> R {
        ZSet::from_pairs(p.iter().copied()).unwrap()
    }

    #[test]
    fn integrate_differentiate_roundtrip() {
        let mut i = Integrator::<i32>::default();
        let mut d = Differentiator::<i32>::new();
        let deltas = [
            ZSet::from_pairs([(1, 1), (2, 2)]).unwrap(),
            ZSet::from_pairs([(1, -1), (3, 1)]).unwrap(),
            ZSet::new(),
        ];
        for delta in &deltas {
            let total = i.step(delta).unwrap().clone();
            assert_eq!(&d.step(&total).unwrap(), delta);
            assert_eq!(d.previous(), &total);
        }
        assert_eq!(i.state().len(), 2);
        i.reset();
        assert!(i.state().is_empty());
    }

    #[test]
    fn integrator_capacity() {
        let mut i = Integrator::<i32>::new(1);
        i.step(&ZSet::singleton(1, 1)).unwrap();
        let e = i.step(&ZSet::singleton(2, 1)).unwrap_err();
        assert_eq!(
            e,
            IncrementalError::CapacityExceeded {
                limit: 1,
                requested: 2
            }
        );
        assert_eq!(i.state().len(), 1);
    }

    #[test]
    fn full_join_multiplies_weights() {
        let a = l(&[((1, 10), 2), ((2, 20), 1)]);
        let b = r(&[((1, 'x'), 3), ((3, 'y'), 1)]);
        let j = join(&a, &b).unwrap();
        assert_eq!(j.len(), 1);
        assert_eq!(j.weight(&(1, 10, 'x')), 6);
    }

    #[test]
    fn bilinear_terms_all_needed() {
        let mut j = IncrementalJoin::<u8, i32, char>::default();
        // Ambos os deltas chegam juntos: só o termo ΔA⋈ΔB produz saída.
        let out = j.step(&l(&[((1, 10), 1)]), &r(&[((1, 'x'), 1)])).unwrap();
        assert_eq!(out.weight(&(1, 10, 'x')), 1);
        // Delta só à direita: termo A⋈ΔB.
        let out = j.step(&L::new(), &r(&[((1, 'y'), 2)])).unwrap();
        assert_eq!(out.weight(&(1, 10, 'y')), 2);
        // Delta só à esquerda: termo ΔA⋈B.
        let out = j.step(&l(&[((1, 11), 1)]), &R::new()).unwrap();
        assert_eq!(out.len(), 2);
        assert_eq!(out.weight(&(1, 11, 'y')), 2);
        // Retração.
        let out = j.step(&l(&[((1, 10), -1)]), &R::new()).unwrap();
        assert_eq!(out.weight(&(1, 10, 'x')), -1);
        assert_eq!(out.weight(&(1, 10, 'y')), -2);
        assert_eq!(j.state_len(), (1, 2));
    }

    #[test]
    fn retraction_in_same_step_cancels() {
        let mut j = IncrementalJoin::<u8, i32, char>::default();
        j.step(&l(&[((1, 1), 1)]), &R::new()).unwrap();
        // Remove A e insere B no mesmo passo: ΔA⋈ΔB = -1, ΔA⋈B = 0, A⋈ΔB = +1.
        let out = j.step(&l(&[((1, 1), -1)]), &r(&[((1, 'q'), 1)])).unwrap();
        assert!(out.is_empty());
        assert_eq!(j.state_len(), (0, 1));
    }

    #[test]
    fn overflow_leaves_state_untouched() {
        let mut j = IncrementalJoin::<u8, i32, char>::default();
        j.step(&l(&[((1, 1), i64::MAX)]), &R::new()).unwrap();
        let before = j.clone();
        let e = j.step(&L::new(), &r(&[((1, 'a'), 2)])).unwrap_err();
        assert_eq!(e, IncrementalError::WeightOverflow);
        assert_eq!(j, before);
    }

    #[test]
    fn capacity_limits_state_and_output() {
        let mut j = IncrementalJoin::<u8, i32, char>::new(2);
        let e = j
            .step(&l(&[((1, 1), 1), ((1, 2), 1), ((1, 3), 1)]), &R::new())
            .unwrap_err();
        assert!(matches!(e, IncrementalError::CapacityExceeded { .. }));
        assert_eq!(j.state_len(), (0, 0));
        j.step(&l(&[((1, 1), 1), ((1, 2), 1)]), &R::new()).unwrap();
        // Saída teria 4 entradas (2 x 2 > 2? 2 a's x 2 b's): excede o limite.
        let e = j
            .step(&L::new(), &r(&[((1, 'a'), 1), ((1, 'b'), 1)]))
            .unwrap_err();
        assert!(matches!(e, IncrementalError::CapacityExceeded { .. }));
        assert_eq!(j.state_len(), (2, 0));
    }
}
