//! Índice exato por força bruta.

use std::collections::HashMap;

use super::error::{Result, VectorError};
use super::metric::{validate_vector, Metric, Neighbor, TopK, VectorIndex};

/// Índice exato: compara a consulta com todos os vetores. Serve como
/// referência de corretude para índices aproximados.
#[derive(Debug, Clone)]
pub struct FlatIndex {
    metric: Metric,
    dim: usize,
    capacity: usize,
    ids: Vec<u64>,
    data: Vec<f32>,
    pos: HashMap<u64, usize>,
}

impl FlatIndex {
    /// Cria um índice com dimensão `dim` e no máximo `capacity` vetores.
    pub fn new(metric: Metric, dim: usize, capacity: usize) -> Result<Self> {
        if dim == 0 {
            return Err(VectorError::InvalidConfig("dim deve ser >= 1".into()));
        }
        if capacity == 0 {
            return Err(VectorError::InvalidConfig("capacity deve ser >= 1".into()));
        }
        Ok(Self {
            metric,
            dim,
            capacity,
            ids: Vec::new(),
            data: Vec::new(),
            pos: HashMap::new(),
        })
    }

    /// Capacidade máxima configurada.
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Vetor armazenado para o id, se existir.
    pub fn get(&self, id: u64) -> Option<&[f32]> {
        let i = *self.pos.get(&id)?;
        self.data
            .get(i.saturating_mul(self.dim)..i.saturating_add(1).saturating_mul(self.dim))
    }
}

impl VectorIndex for FlatIndex {
    fn dim(&self) -> usize {
        self.dim
    }

    fn metric(&self) -> Metric {
        self.metric
    }

    fn len(&self) -> usize {
        self.ids.len()
    }

    fn contains(&self, id: u64) -> bool {
        self.pos.contains_key(&id)
    }

    fn insert(&mut self, id: u64, vector: &[f32]) -> Result<()> {
        validate_vector(vector, self.dim)?;
        if self.pos.contains_key(&id) {
            return Err(VectorError::DuplicateId(id));
        }
        if self.ids.len() >= self.capacity {
            return Err(VectorError::CapacityExceeded(self.capacity));
        }
        self.pos.insert(id, self.ids.len());
        self.ids.push(id);
        self.data.extend_from_slice(vector);
        Ok(())
    }

    fn delete(&mut self, id: u64) -> Result<()> {
        let idx = self.pos.remove(&id).ok_or(VectorError::NotFound(id))?;
        let last = self.ids.len().saturating_sub(1);
        self.ids.swap_remove(idx);
        if idx != last {
            self.data
                .copy_within(last * self.dim..(last + 1) * self.dim, idx * self.dim);
            if let Some(moved) = self.ids.get(idx) {
                self.pos.insert(*moved, idx);
            }
        }
        self.data.truncate(last * self.dim);
        Ok(())
    }

    fn search(&self, query: &[f32], k: usize) -> Result<Vec<Neighbor>> {
        validate_vector(query, self.dim)?;
        let mut top = TopK::new(k);
        for (id, v) in self.ids.iter().zip(self.data.chunks_exact(self.dim)) {
            top.push(Neighbor {
                id: *id,
                distance: self.metric.raw(query, v),
            });
        }
        Ok(top.into_sorted())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn idx() -> FlatIndex {
        FlatIndex::new(Metric::L2, 2, 4).unwrap()
    }

    #[test]
    fn config_invalida() {
        assert!(FlatIndex::new(Metric::L2, 0, 4).is_err());
        assert!(FlatIndex::new(Metric::L2, 2, 0).is_err());
    }

    #[test]
    fn vazio_retorna_vazio() {
        let i = idx();
        assert!(i.is_empty());
        assert!(i.search(&[0.0, 0.0], 3).unwrap().is_empty());
    }

    #[test]
    fn busca_exata_ordenada() {
        let mut i = idx();
        i.insert(1, &[0.0, 0.0]).unwrap();
        i.insert(2, &[1.0, 0.0]).unwrap();
        i.insert(3, &[5.0, 5.0]).unwrap();
        let r = i.search(&[0.9, 0.0], 2).unwrap();
        assert_eq!(r.iter().map(|n| n.id).collect::<Vec<_>>(), vec![2, 1]);
    }

    #[test]
    fn k_maior_que_n_e_k_zero() {
        let mut i = idx();
        i.insert(1, &[0.0, 0.0]).unwrap();
        i.insert(2, &[1.0, 1.0]).unwrap();
        assert_eq!(i.search(&[0.0, 0.0], 10).unwrap().len(), 2);
        assert!(i.search(&[0.0, 0.0], 0).unwrap().is_empty());
    }

    #[test]
    fn erros_de_insercao() {
        let mut i = idx();
        assert!(matches!(
            i.insert(1, &[1.0]),
            Err(VectorError::DimensionMismatch { .. })
        ));
        assert_eq!(
            i.insert(1, &[f32::NAN, 0.0]),
            Err(VectorError::NonFinite(0))
        );
        i.insert(1, &[0.0, 0.0]).unwrap();
        assert_eq!(i.insert(1, &[1.0, 1.0]), Err(VectorError::DuplicateId(1)));
        for id in 2..=4 {
            i.insert(id, &[0.0, 0.0]).unwrap();
        }
        assert_eq!(
            i.insert(9, &[0.0, 0.0]),
            Err(VectorError::CapacityExceeded(4))
        );
    }

    #[test]
    fn remocao_mantem_consistencia() {
        let mut i = idx();
        i.insert(1, &[1.0, 1.0]).unwrap();
        i.insert(2, &[2.0, 2.0]).unwrap();
        i.insert(3, &[3.0, 3.0]).unwrap();
        i.delete(1).unwrap();
        assert_eq!(i.len(), 2);
        assert_eq!(i.get(3), Some(&[3.0, 3.0][..]));
        assert_eq!(i.get(2), Some(&[2.0, 2.0][..]));
        assert_eq!(i.delete(1), Err(VectorError::NotFound(1)));
        i.delete(3).unwrap();
        i.delete(2).unwrap();
        assert!(i.is_empty());
        i.insert(1, &[0.0, 0.0]).unwrap();
        assert!(i.contains(1));
    }

    #[test]
    fn duplicatas_de_vetor_com_ids_distintos() {
        let mut i = idx();
        i.insert(5, &[1.0, 1.0]).unwrap();
        i.insert(4, &[1.0, 1.0]).unwrap();
        let r = i.search(&[1.0, 1.0], 2).unwrap();
        assert_eq!(r.iter().map(|n| n.id).collect::<Vec<_>>(), vec![4, 5]);
    }

    #[test]
    fn consulta_invalida() {
        let i = idx();
        assert!(i.search(&[1.0], 1).is_err());
        assert!(i.search(&[f32::INFINITY, 0.0], 1).is_err());
    }
}
