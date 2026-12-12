//! Métricas de distância, vizinhos ordenáveis e o trait [`VectorIndex`].

use std::cmp::Ordering;
use std::collections::BinaryHeap;

use serde::{Deserialize, Serialize};

use super::error::{Result, VectorError};

/// Métrica de distância. Em todas, menor valor significa mais próximo.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub enum Metric {
    /// Distância cosseno: `1 - cos(a, b)` em `[0, 2]`. Vetor de norma zero
    /// tem distância `1.0` a qualquer outro.
    #[default]
    Cosine,
    /// Distância euclidiana (raiz da soma dos quadrados).
    L2,
    /// Produto interno negado (`-a·b`), para busca por maior produto interno.
    Dot,
}

impl Metric {
    /// Calcula a distância entre `a` e `b`, verificando que têm o mesmo tamanho.
    pub fn distance(self, a: &[f32], b: &[f32]) -> Result<f32> {
        if a.len() != b.len() {
            return Err(VectorError::DimensionMismatch {
                expected: a.len(),
                got: b.len(),
            });
        }
        Ok(self.raw(a, b))
    }

    /// Distância sem verificação de tamanho (usa o menor comprimento).
    pub(super) fn raw(self, a: &[f32], b: &[f32]) -> f32 {
        match self {
            Metric::Cosine => {
                let (mut dot, mut na, mut nb) = (0f64, 0f64, 0f64);
                for (x, y) in a.iter().zip(b) {
                    let (x, y) = (f64::from(*x), f64::from(*y));
                    dot += x * y;
                    na += x * x;
                    nb += y * y;
                }
                if na == 0.0 || nb == 0.0 {
                    return 1.0;
                }
                let cos = dot / (na.sqrt() * nb.sqrt());
                (1.0 - cos.clamp(-1.0, 1.0)) as f32
            }
            Metric::L2 => {
                let mut s = 0f64;
                for (x, y) in a.iter().zip(b) {
                    let d = f64::from(*x) - f64::from(*y);
                    s += d * d;
                }
                s.sqrt() as f32
            }
            Metric::Dot => {
                let mut s = 0f64;
                for (x, y) in a.iter().zip(b) {
                    s += f64::from(*x) * f64::from(*y);
                }
                (-s) as f32
            }
        }
    }
}

/// Valida um vetor: dimensão igual a `expected` e todos os valores finitos.
pub fn validate_vector(v: &[f32], expected: usize) -> Result<()> {
    if v.len() != expected {
        return Err(VectorError::DimensionMismatch {
            expected,
            got: v.len(),
        });
    }
    if let Some(p) = v.iter().position(|x| !x.is_finite()) {
        return Err(VectorError::NonFinite(p));
    }
    Ok(())
}

/// Resultado de busca: id e distância. Ordena por distância e depois por id.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct Neighbor {
    /// Identificador do vetor.
    pub id: u64,
    /// Distância à consulta (menor é mais próximo).
    pub distance: f32,
}

impl PartialEq for Neighbor {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for Neighbor {}
impl PartialOrd for Neighbor {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Neighbor {
    fn cmp(&self, other: &Self) -> Ordering {
        self.distance
            .total_cmp(&other.distance)
            .then(self.id.cmp(&other.id))
    }
}

/// Acumulador dos `k` menores vizinhos (heap máximo limitado).
pub(super) struct TopK {
    k: usize,
    heap: BinaryHeap<Neighbor>,
}

impl TopK {
    pub(super) fn new(k: usize) -> Self {
        Self {
            k,
            heap: BinaryHeap::new(),
        }
    }

    pub(super) fn push(&mut self, n: Neighbor) {
        if self.k == 0 {
            return;
        }
        if self.heap.len() < self.k {
            self.heap.push(n);
        } else if self.heap.peek().is_some_and(|top| n < *top) {
            self.heap.pop();
            self.heap.push(n);
        }
    }

    /// Devolve os vizinhos em ordem crescente de distância.
    pub(super) fn into_sorted(self) -> Vec<Neighbor> {
        self.heap.into_sorted_vec()
    }
}

/// Interface comum dos índices vetoriais.
pub trait VectorIndex {
    /// Dimensão dos vetores.
    fn dim(&self) -> usize;
    /// Métrica usada.
    fn metric(&self) -> Metric;
    /// Número de vetores vivos.
    fn len(&self) -> usize;
    /// `true` se não há vetores vivos.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    /// `true` se o id está presente.
    fn contains(&self, id: u64) -> bool;
    /// Insere um vetor com id único.
    fn insert(&mut self, id: u64, vector: &[f32]) -> Result<()>;
    /// Remove um vetor pelo id.
    fn delete(&mut self, id: u64) -> Result<()>;
    /// Busca os `k` vizinhos mais próximos, em ordem crescente de distância.
    fn search(&self, query: &[f32], k: usize) -> Result<Vec<Neighbor>>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cosine_basico() {
        let d = Metric::Cosine.distance(&[1.0, 0.0], &[1.0, 0.0]).unwrap();
        assert!(d.abs() < 1e-6);
        let d = Metric::Cosine.distance(&[1.0, 0.0], &[0.0, 1.0]).unwrap();
        assert!((d - 1.0).abs() < 1e-6);
        let d = Metric::Cosine.distance(&[1.0, 0.0], &[-1.0, 0.0]).unwrap();
        assert!((d - 2.0).abs() < 1e-6);
    }

    #[test]
    fn cosine_norma_zero() {
        let d = Metric::Cosine.distance(&[0.0, 0.0], &[1.0, 2.0]).unwrap();
        assert_eq!(d, 1.0);
    }

    #[test]
    fn l2_e_dot() {
        let d = Metric::L2.distance(&[0.0, 0.0], &[3.0, 4.0]).unwrap();
        assert!((d - 5.0).abs() < 1e-6);
        let d = Metric::Dot.distance(&[1.0, 2.0], &[3.0, 4.0]).unwrap();
        assert!((d + 11.0).abs() < 1e-6);
    }

    #[test]
    fn dimensao_incompativel() {
        let e = Metric::L2.distance(&[1.0], &[1.0, 2.0]).unwrap_err();
        assert_eq!(
            e,
            VectorError::DimensionMismatch {
                expected: 1,
                got: 2
            }
        );
    }

    #[test]
    fn valores_extremos_nao_geram_nan() {
        let big = [f32::MAX, f32::MAX];
        for m in [Metric::Cosine, Metric::L2, Metric::Dot] {
            assert!(!m.distance(&big, &big).unwrap().is_nan());
        }
    }

    #[test]
    fn validacao_rejeita_nan_e_inf() {
        assert_eq!(
            validate_vector(&[1.0, f32::NAN], 2),
            Err(VectorError::NonFinite(1))
        );
        assert_eq!(
            validate_vector(&[f32::INFINITY, 0.0], 2),
            Err(VectorError::NonFinite(0))
        );
        assert!(validate_vector(&[1.0, 2.0], 2).is_ok());
        assert!(validate_vector(&[1.0], 2).is_err());
    }

    #[test]
    fn topk_mantem_menores_ordenados() {
        let mut t = TopK::new(3);
        for (i, d) in [5.0f32, 1.0, 4.0, 2.0, 3.0, 0.5].iter().enumerate() {
            t.push(Neighbor {
                id: i as u64,
                distance: *d,
            });
        }
        let ids: Vec<u64> = t.into_sorted().iter().map(|n| n.id).collect();
        assert_eq!(ids, vec![5, 1, 3]);
    }

    #[test]
    fn topk_zero_e_desempate_por_id() {
        let mut t = TopK::new(0);
        t.push(Neighbor {
            id: 1,
            distance: 0.0,
        });
        assert!(t.into_sorted().is_empty());
        let mut t = TopK::new(2);
        for id in [9u64, 3, 7] {
            t.push(Neighbor { id, distance: 1.0 });
        }
        let ids: Vec<u64> = t.into_sorted().iter().map(|n| n.id).collect();
        assert_eq!(ids, vec![3, 7]);
    }
}
