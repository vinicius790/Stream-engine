//! *Join* kNN de fluxo: para cada evento de consulta, top-k do índice.

use serde::{Deserialize, Serialize};

use super::error::{Result, VectorError};
use super::metric::{Neighbor, VectorIndex};

/// Evento de consulta do fluxo.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QueryEvent {
    /// Identificador do evento.
    pub id: u64,
    /// Instante do evento (ms, fornecido pelo chamador).
    pub timestamp: i64,
    /// Vetor de consulta.
    pub vector: Vec<f32>,
}

/// Evento enriquecido com os vizinhos encontrados.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JoinedEvent {
    /// Identificador do evento de consulta.
    pub id: u64,
    /// Instante do evento de consulta.
    pub timestamp: i64,
    /// Vizinhos em ordem crescente de distância.
    pub neighbors: Vec<Neighbor>,
}

/// Contadores do join.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct JoinStats {
    /// Eventos processados com sucesso.
    pub processed: u64,
    /// Eventos rejeitados (vetor inválido).
    pub failed: u64,
    /// Total de vizinhos emitidos.
    pub matches: u64,
}

/// Join kNN sobre qualquer [`VectorIndex`].
#[derive(Debug, Clone)]
pub struct KnnJoin<I: VectorIndex> {
    index: I,
    k: usize,
    max_distance: Option<f32>,
    stats: JoinStats,
}

impl<I: VectorIndex> KnnJoin<I> {
    /// Cria o join com `k >= 1` vizinhos por evento.
    pub fn new(index: I, k: usize) -> Result<Self> {
        if k == 0 {
            return Err(VectorError::InvalidConfig("k deve ser >= 1".into()));
        }
        Ok(Self {
            index,
            k,
            max_distance: None,
            stats: JoinStats::default(),
        })
    }

    /// Descarta vizinhos com distância maior que `d` (deve ser finita).
    pub fn with_max_distance(mut self, d: f32) -> Result<Self> {
        if !d.is_finite() {
            return Err(VectorError::InvalidConfig(
                "max_distance deve ser finita".into(),
            ));
        }
        self.max_distance = Some(d);
        Ok(self)
    }

    /// Acesso de leitura ao índice.
    pub fn index(&self) -> &I {
        &self.index
    }

    /// Acesso mutável ao índice (para inserir/remover entre eventos).
    pub fn index_mut(&mut self) -> &mut I {
        &mut self.index
    }

    /// Consome o join e devolve o índice.
    pub fn into_index(self) -> I {
        self.index
    }

    /// Contadores acumulados.
    pub fn stats(&self) -> JoinStats {
        self.stats
    }

    /// Processa um evento de consulta.
    pub fn process(&mut self, ev: &QueryEvent) -> Result<JoinedEvent> {
        match self.index.search(&ev.vector, self.k) {
            Ok(mut neighbors) => {
                if let Some(max) = self.max_distance {
                    neighbors.retain(|n| n.distance <= max);
                }
                self.stats.processed = self.stats.processed.saturating_add(1);
                self.stats.matches = self.stats.matches.saturating_add(neighbors.len() as u64);
                Ok(JoinedEvent {
                    id: ev.id,
                    timestamp: ev.timestamp,
                    neighbors,
                })
            }
            Err(e) => {
                self.stats.failed = self.stats.failed.saturating_add(1);
                Err(e)
            }
        }
    }

    /// Transforma um fluxo de eventos em um fluxo de resultados (preguiçoso).
    pub fn run<It>(&mut self, events: It) -> KnnJoinIter<'_, I, It::IntoIter>
    where
        It: IntoIterator<Item = QueryEvent>,
    {
        KnnJoinIter {
            join: self,
            events: events.into_iter(),
        }
    }
}

/// Iterador devolvido por [`KnnJoin::run`].
pub struct KnnJoinIter<'a, I: VectorIndex, It> {
    join: &'a mut KnnJoin<I>,
    events: It,
}

impl<I: VectorIndex, It: Iterator<Item = QueryEvent>> Iterator for KnnJoinIter<'_, I, It> {
    type Item = Result<JoinedEvent>;

    fn next(&mut self) -> Option<Self::Item> {
        let ev = self.events.next()?;
        Some(self.join.process(&ev))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vector::{FlatIndex, Metric};

    fn join() -> KnnJoin<FlatIndex> {
        let mut f = FlatIndex::new(Metric::L2, 1, 10).unwrap();
        for i in 0..5u64 {
            f.insert(i, &[i as f32]).unwrap();
        }
        KnnJoin::new(f, 2).unwrap()
    }

    fn ev(id: u64, x: f32) -> QueryEvent {
        QueryEvent {
            id,
            timestamp: id as i64 * 10,
            vector: vec![x],
        }
    }

    #[test]
    fn k_zero_invalido() {
        let f = FlatIndex::new(Metric::L2, 1, 1).unwrap();
        assert!(KnnJoin::new(f, 0).is_err());
    }

    #[test]
    fn processa_evento() {
        let mut j = join();
        let r = j.process(&ev(1, 3.2)).unwrap();
        assert_eq!(r.id, 1);
        assert_eq!(r.timestamp, 10);
        assert_eq!(
            r.neighbors.iter().map(|n| n.id).collect::<Vec<_>>(),
            vec![3, 4]
        );
        assert_eq!(j.stats().processed, 1);
        assert_eq!(j.stats().matches, 2);
    }

    #[test]
    fn fluxo_com_erro_contabilizado() {
        let mut j = join();
        let evs = vec![ev(1, 0.0), ev(2, f32::NAN), ev(3, 4.0)];
        let out: Vec<_> = j.run(evs).collect();
        assert_eq!(out.len(), 3);
        assert!(out[0].is_ok() && out[1].is_err() && out[2].is_ok());
        assert_eq!(j.stats().failed, 1);
        assert_eq!(j.stats().processed, 2);
    }

    #[test]
    fn limite_de_distancia() {
        let mut j = join().with_max_distance(0.5).unwrap();
        let r = j.process(&ev(1, 2.0)).unwrap();
        assert_eq!(r.neighbors.len(), 1);
        assert!(join().with_max_distance(f32::NAN).is_err());
    }

    #[test]
    fn indice_pode_mudar_entre_eventos() {
        let mut j = join();
        j.index_mut().insert(99, &[100.0]).unwrap();
        let r = j.process(&ev(1, 100.0)).unwrap();
        assert_eq!(r.neighbors[0].id, 99);
        assert_eq!(j.into_index().len(), 6);
    }

    #[test]
    fn indice_vazio_gera_vizinhos_vazios() {
        let f = FlatIndex::new(Metric::L2, 1, 1).unwrap();
        let mut j = KnnJoin::new(f, 3).unwrap();
        assert!(j.process(&ev(1, 0.0)).unwrap().neighbors.is_empty());
    }
}
