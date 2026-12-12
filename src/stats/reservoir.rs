//! Amostragem em reservatório com semente injetada: Algoritmo R, Algoritmo L e A-Res.
//!
//! - [`ReservoirR`] (Vitter, Algoritmo R): após `n` itens, cada item tem probabilidade
//!   exata `k/n` de estar na amostra; custo de um sorteio por item.
//! - [`ReservoirL`] (Li, 1994, Algoritmo L): mesma distribuição, mas *pula* itens por
//!   sorteios geométricos; só `O(k·(1 + log(n/k)))` sorteios no total.
//!   [`ReservoirL::pending_skip`] diz quantos itens serão descartados (o chamador pode
//!   até evitar produzi-los).
//! - [`WeightedReservoir`] (Efraimidis-Spirakis, A-Res): amostra sem reposição com
//!   chaves `u^(1/w)`; guarda-se o `ln` da chave (`ln(u)/w`, monótono) para não perder
//!   resolução com pesos pequenos. Com `k = 1` o item `i` é escolhido com probabilidade
//!   `wᵢ / Σw`.
//!
//! Memória limitada por `capacity ≤ MAX_RESERVOIR_CAPACITY`. Toda aleatoriedade vem da
//! semente (mesma semente + mesma entrada ⇒ mesma amostra).
//!
//! ```text
//! let mut r = ReservoirL::new(100, 42)?;
//! for item in fluxo { r.push(item)?; }
//! let amostra = r.items();
//! ```

use std::cmp::{Ordering, Reverse};
use std::collections::BinaryHeap;

use super::error::{Result, StatsError};
use super::rng::SplitMix64;

/// Capacidade máxima aceita por qualquer reservatório (limite explícito de memória).
pub const MAX_RESERVOIR_CAPACITY: usize = 1 << 24;

fn check_capacity(capacity: usize) -> Result<()> {
    if capacity == 0 || capacity > MAX_RESERVOIR_CAPACITY {
        return Err(StatsError::InvalidConfig(format!(
            "capacidade {capacity} fora de [1, {MAX_RESERVOIR_CAPACITY}]"
        )));
    }
    Ok(())
}

fn bump(seen: u64) -> Result<u64> {
    seen.checked_add(1).ok_or(StatsError::Overflow)
}

/// Reservatório uniforme pelo Algoritmo R de Vitter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReservoirR<T> {
    capacity: usize,
    seen: u64,
    items: Vec<T>,
    rng: SplitMix64,
}

impl<T> ReservoirR<T> {
    /// Cria um reservatório de `capacity` itens (1..=[`MAX_RESERVOIR_CAPACITY`]) com a semente dada.
    pub fn new(capacity: usize, seed: u64) -> Result<Self> {
        check_capacity(capacity)?;
        Ok(Self {
            capacity,
            seen: 0,
            items: Vec::with_capacity(capacity.min(4096)),
            rng: SplitMix64::new(seed),
        })
    }

    /// Oferece um item ao reservatório.
    pub fn push(&mut self, item: T) -> Result<()> {
        let seen = bump(self.seen)?;
        self.seen = seen;
        if self.items.len() < self.capacity {
            self.items.push(item);
        } else {
            let j = self.rng.next_below(seen);
            if let Some(slot) = usize::try_from(j).ok().and_then(|j| self.items.get_mut(j)) {
                *slot = item;
            }
        }
        Ok(())
    }

    /// Itens atualmente amostrados (ordem interna, não a de chegada).
    pub fn items(&self) -> &[T] {
        &self.items
    }

    /// Consome o reservatório devolvendo a amostra.
    pub fn into_items(self) -> Vec<T> {
        self.items
    }

    /// Quantidade de itens oferecidos até agora.
    pub fn seen(&self) -> u64 {
        self.seen
    }

    /// Capacidade configurada.
    pub fn capacity(&self) -> usize {
        self.capacity
    }
}

/// Reservatório uniforme pelo Algoritmo L de Li (com saltos geométricos).
#[derive(Debug, Clone, PartialEq)]
pub struct ReservoirL<T> {
    capacity: usize,
    seen: u64,
    items: Vec<T>,
    rng: SplitMix64,
    /// Estatística `W` do algoritmo (válida depois de o reservatório encher).
    w: f64,
    /// Itens que ainda serão descartados antes da próxima substituição.
    skip: u64,
}

impl<T> ReservoirL<T> {
    /// Cria um reservatório de `capacity` itens (1..=[`MAX_RESERVOIR_CAPACITY`]) com a semente dada.
    pub fn new(capacity: usize, seed: u64) -> Result<Self> {
        check_capacity(capacity)?;
        Ok(Self {
            capacity,
            seen: 0,
            items: Vec::with_capacity(capacity.min(4096)),
            rng: SplitMix64::new(seed),
            w: 0.0,
            skip: 0,
        })
    }

    fn draw_skip(&mut self) {
        let u = self.rng.next_open01();
        // ln_1p(-w) < 0 para w em (0,1); w == 1 dá -inf (salto 0) e w == 0 dá +inf (satura).
        let s = (u.ln() / (-self.w).ln_1p()).floor();
        self.skip = s as u64;
    }

    fn advance_w(&mut self) {
        let u = self.rng.next_open01();
        self.w *= (u.ln() / self.capacity as f64).exp();
    }

    /// Oferece um item ao reservatório.
    pub fn push(&mut self, item: T) -> Result<()> {
        self.seen = bump(self.seen)?;
        if self.items.len() < self.capacity {
            self.items.push(item);
            if self.items.len() == self.capacity {
                self.w = 1.0;
                self.advance_w();
                self.draw_skip();
            }
            return Ok(());
        }
        if self.skip > 0 {
            self.skip -= 1;
            return Ok(());
        }
        let j = self.rng.next_below(self.capacity as u64);
        if let Some(slot) = usize::try_from(j).ok().and_then(|j| self.items.get_mut(j)) {
            *slot = item;
        }
        self.advance_w();
        self.draw_skip();
        Ok(())
    }

    /// Quantidade de próximos itens que serão descartados sem sorteio (0 enquanto enche).
    pub fn pending_skip(&self) -> u64 {
        if self.items.len() < self.capacity {
            0
        } else {
            self.skip
        }
    }

    /// Itens atualmente amostrados (ordem interna, não a de chegada).
    pub fn items(&self) -> &[T] {
        &self.items
    }

    /// Consome o reservatório devolvendo a amostra.
    pub fn into_items(self) -> Vec<T> {
        self.items
    }

    /// Quantidade de itens oferecidos até agora.
    pub fn seen(&self) -> u64 {
        self.seen
    }

    /// Capacidade configurada.
    pub fn capacity(&self) -> usize {
        self.capacity
    }
}

#[derive(Debug, Clone)]
struct Entry<T> {
    key: f64,
    seq: u64,
    item: T,
}

impl<T> PartialEq for Entry<T> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl<T> Eq for Entry<T> {}

impl<T> PartialOrd for Entry<T> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<T> Ord for Entry<T> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.key
            .total_cmp(&other.key)
            .then_with(|| self.seq.cmp(&other.seq))
    }
}

/// Reservatório ponderado A-Res (Efraimidis-Spirakis): amostra sem reposição proporcional aos pesos.
#[derive(Debug, Clone)]
pub struct WeightedReservoir<T> {
    capacity: usize,
    seen: u64,
    heap: BinaryHeap<Reverse<Entry<T>>>,
    rng: SplitMix64,
}

impl<T> WeightedReservoir<T> {
    /// Cria um reservatório de `capacity` itens (1..=[`MAX_RESERVOIR_CAPACITY`]) com a semente dada.
    pub fn new(capacity: usize, seed: u64) -> Result<Self> {
        check_capacity(capacity)?;
        Ok(Self {
            capacity,
            seen: 0,
            heap: BinaryHeap::with_capacity(capacity.min(4096) + 1),
            rng: SplitMix64::new(seed),
        })
    }

    /// Oferece um item com peso `weight` (finito e `> 0`, senão [`StatsError::InvalidWeight`]).
    pub fn push(&mut self, item: T, weight: f64) -> Result<()> {
        if !weight.is_finite() || weight <= 0.0 {
            return Err(StatsError::InvalidWeight);
        }
        let seq = bump(self.seen)?;
        self.seen = seq;
        let key = self.rng.next_open01().ln() / weight;
        if self.heap.len() < self.capacity {
            self.heap.push(Reverse(Entry { key, seq, item }));
        } else if let Some(mut menor) = self.heap.peek_mut() {
            if key > menor.0.key {
                *menor = Reverse(Entry { key, seq, item });
            }
        }
        Ok(())
    }

    /// Itens amostrados, em ordem de chegada.
    pub fn items(&self) -> Vec<&T> {
        let mut v: Vec<&Entry<T>> = self.heap.iter().map(|r| &r.0).collect();
        v.sort_by_key(|e| e.seq);
        v.into_iter().map(|e| &e.item).collect()
    }

    /// Consome o reservatório devolvendo os itens em ordem de chegada.
    pub fn into_items(self) -> Vec<T> {
        let mut v: Vec<Entry<T>> = self.heap.into_iter().map(|r| r.0).collect();
        v.sort_by_key(|e| e.seq);
        v.into_iter().map(|e| e.item).collect()
    }

    /// Quantidade de itens atualmente guardados (`≤ capacity`).
    pub fn len(&self) -> usize {
        self.heap.len()
    }

    /// Indica se ainda não há itens.
    pub fn is_empty(&self) -> bool {
        self.heap.is_empty()
    }

    /// Quantidade de itens oferecidos até agora.
    pub fn seen(&self) -> u64 {
        self.seen
    }

    /// Capacidade configurada.
    pub fn capacity(&self) -> usize {
        self.capacity
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const N: usize = 100;
    const K: usize = 10;
    const TENTATIVAS: u64 = 4_000;

    /// Frequência de inclusão de cada item de `0..N` ao longo de várias sementes.
    fn frequencias(f: impl Fn(u64) -> Vec<usize>) -> Vec<f64> {
        let mut cont = vec![0u32; N];
        for seed in 0..TENTATIVAS {
            let amostra = f(seed);
            assert_eq!(amostra.len(), K);
            for i in amostra {
                cont[i] += 1;
            }
        }
        cont.into_iter()
            .map(|c| f64::from(c) / TENTATIVAS as f64)
            .collect()
    }

    fn amostra_r(seed: u64) -> Vec<usize> {
        let mut r = ReservoirR::new(K, seed).unwrap();
        (0..N).for_each(|i| r.push(i).unwrap());
        r.into_items()
    }

    fn amostra_l(seed: u64) -> Vec<usize> {
        let mut r = ReservoirL::new(K, seed).unwrap();
        (0..N).for_each(|i| r.push(i).unwrap());
        r.into_items()
    }

    #[test]
    fn configuracao_invalida() {
        assert!(ReservoirR::<u8>::new(0, 1).is_err());
        assert!(ReservoirL::<u8>::new(0, 1).is_err());
        assert!(WeightedReservoir::<u8>::new(0, 1).is_err());
        assert!(ReservoirR::<u8>::new(MAX_RESERVOIR_CAPACITY + 1, 1).is_err());
        assert!(ReservoirR::<u8>::new(MAX_RESERVOIR_CAPACITY, 1).is_ok());
    }

    #[test]
    fn menos_itens_que_a_capacidade_guarda_todos() {
        let mut r = ReservoirR::new(10, 1).unwrap();
        let mut l = ReservoirL::new(10, 1).unwrap();
        for i in 0..4 {
            r.push(i).unwrap();
            l.push(i).unwrap();
        }
        assert_eq!(r.items(), &[0, 1, 2, 3]);
        assert_eq!(l.items(), &[0, 1, 2, 3]);
        assert_eq!(
            (r.seen(), l.seen(), r.capacity(), l.pending_skip()),
            (4, 4, 10, 0)
        );
    }

    #[test]
    fn algoritmo_r_e_uniforme() {
        for f in frequencias(amostra_r) {
            assert!((f - 0.1).abs() < 0.035, "frequência {f}");
        }
    }

    #[test]
    fn algoritmo_l_e_uniforme() {
        for f in frequencias(amostra_l) {
            assert!((f - 0.1).abs() < 0.035, "frequência {f}");
        }
    }

    #[test]
    fn amostras_validas_e_deterministicas() {
        for amostra in [amostra_r, amostra_l] {
            let a = amostra(77);
            let mut ordenada = a.clone();
            ordenada.sort_unstable();
            ordenada.dedup();
            assert_eq!(ordenada.len(), K, "sem repetição");
            assert!(a.iter().all(|&i| i < N));
            assert_eq!(a, amostra(77), "mesma semente, mesma amostra");
            assert_ne!(a, amostra(78));
        }
    }

    #[test]
    fn algoritmo_l_pula_itens() {
        let mut r = ReservoirL::new(5, 9).unwrap();
        let mut puladas = 0u64;
        for i in 0..100_000u32 {
            puladas += u64::from(r.pending_skip() > 0);
            r.push(i).unwrap();
        }
        assert_eq!(r.items().len(), 5);
        assert!(
            puladas > 99_000,
            "quase todos os itens são pulados: {puladas}"
        );
    }

    #[test]
    fn ponderado_respeita_capacidade_e_ordem_de_chegada() {
        let mut w = WeightedReservoir::new(3, 5).unwrap();
        assert!(w.is_empty());
        for i in 0..50u32 {
            w.push(i, 1.0 + f64::from(i)).unwrap();
            assert!(w.len() <= 3);
        }
        assert_eq!((w.len(), w.seen(), w.capacity()), (3, 50, 3));
        let itens: Vec<u32> = w.items().into_iter().copied().collect();
        assert!(itens.windows(2).all(|p| p[0] < p[1]));
        assert_eq!(itens, w.clone().into_items());
    }

    #[test]
    fn ponderado_rejeita_pesos_invalidos() {
        let mut w = WeightedReservoir::new(2, 1).unwrap();
        for ruim in [0.0, -1.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert_eq!(w.push(1, ruim), Err(StatsError::InvalidWeight));
        }
        assert_eq!((w.len(), w.seen()), (0, 0));
    }

    #[test]
    fn ponderado_com_k_1_segue_proporcao_dos_pesos() {
        let pesos = [1.0, 2.0, 7.0];
        let tentativas = 6_000u64;
        let mut cont = [0u32; 3];
        for seed in 0..tentativas {
            let mut w = WeightedReservoir::new(1, seed).unwrap();
            for (i, &p) in pesos.iter().enumerate() {
                w.push(i, p).unwrap();
            }
            cont[w.into_items()[0]] += 1;
        }
        for (c, p) in cont.iter().zip(pesos) {
            let f = f64::from(*c) / tentativas as f64;
            assert!((f - p / 10.0).abs() < 0.04, "frequência {f} para peso {p}");
        }
    }

    #[test]
    fn pesos_minusculos_e_enormes_continuam_validos() {
        let mut w = WeightedReservoir::new(2, 3).unwrap();
        for (i, p) in [1e-300, 1e300, 5e-324, 1.0, 1e300].into_iter().enumerate() {
            w.push(i, p).unwrap();
        }
        assert_eq!(w.len(), 2);
    }
}
