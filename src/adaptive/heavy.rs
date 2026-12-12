//! Detector de heavy hitters Space-Saving com cotas de erro.
//!
//! Mantém no máximo `capacity` contadores. Ao chegar uma chave nova com a tabela cheia, o
//! contador de menor valor `m` é substituído: a nova chave recebe `m + peso` e registra
//! `error = m` (o quanto a contagem pode estar superestimada).
//!
//! Garantias (com `n` = soma de todos os pesos e `c` = capacidade):
//! - para toda chave rastreada, `count - error <= frequência real <= count`;
//! - a soma dos contadores é exatamente `n`, logo todo `error <= n / c`;
//! - toda chave com frequência real `> n / c` está rastreada.
//!
//! A substituição varre os contadores (`O(c)`); em empates remove-se o mais antigo, mantendo
//! o comportamento determinístico.
//!
//! ```text
//! let mut ss = SpaceSaving::new(64)?;
//! ss.insert(&"a".to_string(), 1)?;
//! let quentes = ss.heavy_hitters(0.05)?;
//! ```

use std::collections::HashMap;
use std::hash::Hash;

use super::error::{AdaptiveError, Result};

/// Capacidade máxima aceita (limita a memória do detector).
pub const MAX_CAPACITY: usize = 10_000_000;

#[derive(Debug, Clone, PartialEq, Eq)]
struct Entry {
    count: u64,
    error: u64,
    seq: u64,
}

/// Item reportado pelo detector, com sua contagem estimada e cota de erro.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeavyHitter<K> {
    /// Chave rastreada.
    pub key: K,
    /// Contagem estimada (limite superior da frequência real).
    pub count: u64,
    /// Superestimação máxima: a frequência real é no mínimo `count - error`.
    pub error: u64,
    /// `true` se a frequência real certamente atinge o limiar pedido (`count - error >= limiar`).
    pub guaranteed: bool,
}

impl<K> HeavyHitter<K> {
    /// Limite inferior garantido da frequência real.
    pub fn guaranteed_count(&self) -> u64 {
        self.count.saturating_sub(self.error)
    }
}

/// Sketch Space-Saving de memória limitada.
#[derive(Debug, Clone)]
pub struct SpaceSaving<K> {
    capacity: usize,
    entries: HashMap<K, Entry>,
    total: u64,
    seq: u64,
}

impl<K: Hash + Eq + Clone> SpaceSaving<K> {
    /// Cria o detector com `capacity` contadores (`1..=MAX_CAPACITY`).
    pub fn new(capacity: usize) -> Result<Self> {
        if capacity == 0 || capacity > MAX_CAPACITY {
            return Err(AdaptiveError::InvalidConfig(format!(
                "capacidade deve estar em 1..={MAX_CAPACITY}"
            )));
        }
        Ok(Self {
            capacity,
            entries: HashMap::new(),
            total: 0,
            seq: 0,
        })
    }

    /// Capacidade configurada.
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Quantidade de chaves atualmente rastreadas.
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// `true` se nada foi rastreado ainda.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Soma dos pesos observados (`n`).
    pub fn total(&self) -> u64 {
        self.total
    }

    /// Maior erro possível de qualquer contagem: `0` enquanto houver espaço livre, senão `n / capacidade`.
    pub fn max_error(&self) -> u64 {
        if self.entries.len() < self.capacity {
            0
        } else {
            self.total / self.capacity as u64
        }
    }

    /// Registra `weight` ocorrências de `key`. Peso zero é ignorado. Em estouro de `u64`
    /// devolve erro sem alterar o estado.
    pub fn insert(&mut self, key: &K, weight: u64) -> Result<()> {
        if weight == 0 {
            return Ok(());
        }
        let new_total = self
            .total
            .checked_add(weight)
            .ok_or(AdaptiveError::Overflow("total do Space-Saving"))?;
        if let Some(e) = self.entries.get_mut(key) {
            e.count = e
                .count
                .checked_add(weight)
                .ok_or(AdaptiveError::Overflow("contador do Space-Saving"))?;
        } else if self.entries.len() < self.capacity {
            let seq = self.next_seq();
            self.entries.insert(
                key.clone(),
                Entry {
                    count: weight,
                    error: 0,
                    seq,
                },
            );
        } else {
            let (victim, min) = self
                .entries
                .iter()
                .min_by_key(|(_, e)| (e.count, e.seq))
                .map(|(k, e)| (k.clone(), e.count))
                .ok_or(AdaptiveError::InvalidInput("tabela vazia".into()))?;
            let count = min
                .checked_add(weight)
                .ok_or(AdaptiveError::Overflow("contador do Space-Saving"))?;
            self.entries.remove(&victim);
            let seq = self.next_seq();
            self.entries.insert(
                key.clone(),
                Entry {
                    count,
                    error: min,
                    seq,
                },
            );
        }
        self.total = new_total;
        Ok(())
    }

    fn next_seq(&mut self) -> u64 {
        self.seq = self.seq.wrapping_add(1);
        self.seq
    }

    /// Contagem estimada e erro de uma chave, se rastreada.
    pub fn estimate(&self, key: &K) -> Option<(u64, u64)> {
        self.entries.get(key).map(|e| (e.count, e.error))
    }

    fn sorted(&self) -> Vec<(&K, &Entry)> {
        let mut v: Vec<(&K, &Entry)> = self.entries.iter().collect();
        v.sort_by(|a, b| b.1.count.cmp(&a.1.count).then(a.1.seq.cmp(&b.1.seq)));
        v
    }

    /// Os `n` itens de maior contagem estimada (empates: o mais antigo primeiro).
    /// `guaranteed` é sempre `false` aqui, pois não há limiar.
    pub fn top(&self, n: usize) -> Vec<HeavyHitter<K>> {
        self.sorted()
            .into_iter()
            .take(n)
            .map(|(k, e)| HeavyHitter {
                key: k.clone(),
                count: e.count,
                error: e.error,
                guaranteed: false,
            })
            .collect()
    }

    /// Candidatos a heavy hitter com frequência relativa `>= phi` (`0 < phi <= 1`).
    ///
    /// Sem falsos negativos quando `phi > 1 / capacidade`. Itens com `guaranteed == true`
    /// certamente atingem o limiar; os demais podem ser falsos positivos.
    pub fn heavy_hitters(&self, phi: f64) -> Result<Vec<HeavyHitter<K>>> {
        if !phi.is_finite() || phi <= 0.0 || phi > 1.0 {
            return Err(AdaptiveError::InvalidInput(
                "phi deve estar em (0, 1]".into(),
            ));
        }
        let threshold = (phi * self.total as f64).ceil() as u64;
        Ok(self
            .sorted()
            .into_iter()
            .filter(|(_, e)| e.count >= threshold)
            .map(|(k, e)| HeavyHitter {
                key: k.clone(),
                count: e.count,
                error: e.error,
                guaranteed: e.count.saturating_sub(e.error) >= threshold,
            })
            .collect())
    }

    /// Esquece tudo.
    pub fn clear(&mut self) {
        self.entries.clear();
        self.total = 0;
        self.seq = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lcg(s: &mut u64) -> u64 {
        *s = s
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        *s >> 33
    }

    #[test]
    fn capacidade_invalida() {
        assert!(SpaceSaving::<u32>::new(0).is_err());
        assert!(SpaceSaving::<u32>::new(MAX_CAPACITY + 1).is_err());
        assert!(SpaceSaving::<u32>::new(1).is_ok());
    }

    #[test]
    fn exato_enquanto_cabe() {
        let mut ss = SpaceSaving::new(8).unwrap();
        for k in [1u32, 2, 1, 3, 1, 2] {
            ss.insert(&k, 1).unwrap();
        }
        assert_eq!(ss.estimate(&1), Some((3, 0)));
        assert_eq!(ss.estimate(&2), Some((2, 0)));
        assert_eq!(ss.estimate(&9), None);
        assert_eq!(ss.total(), 6);
        assert_eq!(ss.max_error(), 0);
        assert_eq!(ss.len(), 3);
        assert!(!ss.is_empty());
    }

    #[test]
    fn substituicao_registra_erro() {
        let mut ss = SpaceSaving::new(2).unwrap();
        ss.insert(&"a", 1).unwrap();
        ss.insert(&"b", 1).unwrap();
        ss.insert(&"a", 1).unwrap(); // a=2, b=1
        ss.insert(&"c", 1).unwrap(); // substitui b: c=2, error=1
        assert_eq!(ss.estimate(&"b"), None);
        assert_eq!(ss.estimate(&"c"), Some((2, 1)));
        assert_eq!(ss.max_error(), 2); // total 4 / 2
        assert_eq!(ss.len(), 2);
    }

    #[test]
    fn empate_remove_o_mais_antigo() {
        let mut ss = SpaceSaving::new(2).unwrap();
        ss.insert(&1u8, 1).unwrap();
        ss.insert(&2u8, 1).unwrap();
        ss.insert(&3u8, 1).unwrap();
        assert_eq!(ss.estimate(&1), None);
        assert!(ss.estimate(&2).is_some());
        assert_eq!(ss.estimate(&3), Some((2, 1)));
    }

    #[test]
    fn peso_zero_ignorado_e_pesos_grandes() {
        let mut ss = SpaceSaving::new(2).unwrap();
        ss.insert(&1u8, 0).unwrap();
        assert!(ss.is_empty());
        assert_eq!(ss.total(), 0);
        ss.insert(&1u8, 10).unwrap();
        assert_eq!(ss.estimate(&1), Some((10, 0)));
    }

    #[test]
    fn overflow_nao_altera_estado() {
        let mut ss = SpaceSaving::new(2).unwrap();
        ss.insert(&1u8, u64::MAX - 1).unwrap();
        let antes = (ss.total(), ss.estimate(&1));
        assert_eq!(
            ss.insert(&1u8, 5),
            Err(AdaptiveError::Overflow("total do Space-Saving"))
        );
        assert_eq!(antes, (ss.total(), ss.estimate(&1)));
        assert!(ss.insert(&2u8, 2).is_err());
        assert_eq!(ss.len(), 1);
    }

    #[test]
    fn invariantes_em_fluxo_enviesado() {
        let cap = 16usize;
        let mut ss = SpaceSaving::new(cap).unwrap();
        let mut exato: HashMap<u32, u64> = HashMap::new();
        let mut s = 42u64;
        for _ in 0..20_000 {
            let r = lcg(&mut s);
            let k = if r & 1 == 0 { 0 } else { (r % 200) as u32 };
            ss.insert(&k, 1).unwrap();
            *exato.entry(k).or_insert(0) += 1;
        }
        let soma: u64 = ss.entries.values().map(|e| e.count).sum();
        assert_eq!(soma, ss.total());
        assert_eq!(ss.len(), cap);
        let bound = ss.max_error();
        for (k, e) in &ss.entries {
            let real = exato.get(k).copied().unwrap_or(0);
            assert!(e.count >= real, "count >= real");
            assert!(e.count - e.error <= real, "count-error <= real");
            assert!(e.error <= bound, "error <= n/c");
        }
        // Toda chave com frequência > n/c está rastreada.
        for (k, &real) in &exato {
            if real > ss.total() / cap as u64 {
                assert!(ss.estimate(k).is_some());
            }
        }
        // A chave 0 (~50%) lidera e é garantida.
        let hh = ss.heavy_hitters(0.3).unwrap();
        assert_eq!(hh[0].key, 0);
        assert!(hh[0].guaranteed);
        assert_eq!(hh[0].guaranteed_count(), hh[0].count - hh[0].error);
    }

    #[test]
    fn heavy_hitters_validacao_e_ordem() {
        let mut ss = SpaceSaving::new(4).unwrap();
        for _ in 0..5 {
            ss.insert(&"x", 1).unwrap();
        }
        for _ in 0..3 {
            ss.insert(&"y", 1).unwrap();
        }
        ss.insert(&"z", 1).unwrap();
        assert!(ss.heavy_hitters(0.0).is_err());
        assert!(ss.heavy_hitters(1.5).is_err());
        assert!(ss.heavy_hitters(f64::NAN).is_err());
        let hh = ss.heavy_hitters(0.3).unwrap(); // limiar ceil(2.7)=3
        let chaves: Vec<_> = hh.iter().map(|h| h.key).collect();
        assert_eq!(chaves, vec!["x", "y"]);
        let top = ss.top(2);
        assert_eq!(top.len(), 2);
        assert_eq!(top[0].key, "x");
        assert!(!top[0].guaranteed);
        assert_eq!(ss.top(0).len(), 0);
        assert_eq!(ss.top(100).len(), 3);
    }

    #[test]
    fn clear_zera_tudo() {
        let mut ss = SpaceSaving::new(2).unwrap();
        ss.insert(&1u8, 3).unwrap();
        ss.clear();
        assert!(ss.is_empty());
        assert_eq!(ss.total(), 0);
        assert_eq!(ss.capacity(), 2);
    }
}
