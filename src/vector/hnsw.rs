//! Índice HNSW (Hierarchical Navigable Small World) determinístico.
//!
//! O nível de cada nó vem de um PRNG com semente (SplitMix64), então duas
//! execuções com a mesma semente e a mesma sequência de operações produzem o
//! mesmo grafo. Remoções marcam *tombstones*; quando a fração de removidos
//! passa de `compact_ratio` o grafo é reconstruído só com os nós vivos.

use std::cmp::{Ordering, Reverse};
use std::collections::{BinaryHeap, HashMap, HashSet};

use super::error::{Result, VectorError};
use super::metric::{validate_vector, Metric, Neighbor, TopK, VectorIndex};

/// Nível máximo permitido a um nó.
const MAX_LEVEL: usize = 32;
/// Dimensão máxima aceita.
const MAX_DIM: usize = 65_536;

/// Configuração do índice [`Hnsw`].
#[derive(Debug, Clone, PartialEq)]
pub struct HnswConfig {
    /// Métrica de distância.
    pub metric: Metric,
    /// Dimensão dos vetores (>= 1).
    pub dim: usize,
    /// Vizinhos por nó nas camadas acima de 0 (`M`, >= 2); a camada 0 usa `2*M`.
    pub m: usize,
    /// Largura da busca durante a inserção (>= `m`).
    pub ef_construction: usize,
    /// Largura padrão da busca (>= 1).
    pub ef_search: usize,
    /// Semente do PRNG de níveis.
    pub seed: u64,
    /// Máximo de vetores vivos.
    pub capacity: usize,
    /// Fração de tombstones que dispara compactação, em `(0, 1]`.
    pub compact_ratio: f32,
}

impl Default for HnswConfig {
    fn default() -> Self {
        Self {
            metric: Metric::Cosine,
            dim: 128,
            m: 16,
            ef_construction: 200,
            ef_search: 64,
            seed: 0x5EED_u64,
            capacity: 1_000_000,
            compact_ratio: 0.3,
        }
    }
}

impl HnswConfig {
    fn validate(&self) -> Result<()> {
        let bad = |s: &str| Err(VectorError::InvalidConfig(s.to_string()));
        if self.dim == 0 || self.dim > MAX_DIM {
            return bad("dim deve estar em 1..=65536");
        }
        if self.m < 2 {
            return bad("m deve ser >= 2");
        }
        if self.ef_construction < self.m {
            return bad("ef_construction deve ser >= m");
        }
        if self.ef_search == 0 {
            return bad("ef_search deve ser >= 1");
        }
        if self.capacity == 0 || self.capacity > (u32::MAX / 2) as usize {
            return bad("capacity deve estar em 1..=u32::MAX/2");
        }
        if !(self.compact_ratio > 0.0 && self.compact_ratio <= 1.0) {
            return bad("compact_ratio deve estar em (0, 1]");
        }
        Ok(())
    }
}

/// PRNG SplitMix64 (determinístico).
#[derive(Debug, Clone)]
struct SplitMix64(u64);

impl SplitMix64 {
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}

/// Candidato (distância, índice do nó) com ordem total.
#[derive(Debug, Clone, Copy)]
struct Cand {
    d: f32,
    idx: u32,
}
impl PartialEq for Cand {
    fn eq(&self, o: &Self) -> bool {
        self.cmp(o) == Ordering::Equal
    }
}
impl Eq for Cand {}
impl PartialOrd for Cand {
    fn partial_cmp(&self, o: &Self) -> Option<Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for Cand {
    fn cmp(&self, o: &Self) -> Ordering {
        self.d.total_cmp(&o.d).then(self.idx.cmp(&o.idx))
    }
}

#[derive(Debug, Clone)]
struct Node {
    id: u64,
    level: usize,
    deleted: bool,
    links: Vec<Vec<u32>>,
}

/// Índice vetorial aproximado HNSW.
#[derive(Debug, Clone)]
pub struct Hnsw {
    cfg: HnswConfig,
    nodes: Vec<Node>,
    data: Vec<f32>,
    pos: HashMap<u64, u32>,
    entry: Option<u32>,
    max_level: usize,
    tombstones: usize,
    rng: SplitMix64,
    level_mult: f64,
}

impl Hnsw {
    /// Cria um índice vazio validando a configuração.
    pub fn new(cfg: HnswConfig) -> Result<Self> {
        cfg.validate()?;
        let level_mult = 1.0 / (cfg.m as f64).ln();
        Ok(Self {
            rng: SplitMix64(cfg.seed),
            cfg,
            nodes: Vec::new(),
            data: Vec::new(),
            pos: HashMap::new(),
            entry: None,
            max_level: 0,
            tombstones: 0,
            level_mult,
        })
    }

    /// Configuração em uso.
    pub fn config(&self) -> &HnswConfig {
        &self.cfg
    }

    /// Ajusta `ef_search` (>= 1).
    pub fn set_ef_search(&mut self, ef: usize) -> Result<()> {
        if ef == 0 {
            return Err(VectorError::InvalidConfig("ef_search deve ser >= 1".into()));
        }
        self.cfg.ef_search = ef;
        Ok(())
    }

    /// Número de tombstones ainda no grafo.
    pub fn tombstones(&self) -> usize {
        self.tombstones
    }

    /// Camada mais alta do grafo.
    pub fn max_level(&self) -> usize {
        self.max_level
    }

    /// Vetor armazenado para o id, se estiver vivo.
    pub fn get(&self, id: u64) -> Option<&[f32]> {
        let idx = *self.pos.get(&id)?;
        Some(self.vec_of(idx))
    }

    fn vec_of(&self, idx: u32) -> &[f32] {
        let s = (idx as usize).saturating_mul(self.cfg.dim);
        self.data
            .get(s..s.saturating_add(self.cfg.dim))
            .unwrap_or(&[])
    }

    fn dist_q(&self, q: &[f32], idx: u32) -> f32 {
        self.cfg.metric.raw(q, self.vec_of(idx))
    }

    fn dist_n(&self, a: u32, b: u32) -> f32 {
        self.cfg.metric.raw(self.vec_of(a), self.vec_of(b))
    }

    fn random_level(&mut self) -> usize {
        let u = ((self.rng.next_u64() >> 11) as f64 + 1.0) / (1u64 << 53) as f64;
        let l = (-u.ln() * self.level_mult).floor();
        if l.is_finite() && l > 0.0 {
            (l as usize).min(MAX_LEVEL)
        } else {
            0
        }
    }

    fn links_of(&self, idx: u32, layer: usize) -> &[u32] {
        self.nodes
            .get(idx as usize)
            .and_then(|n| n.links.get(layer))
            .map_or(&[][..], |v| v.as_slice())
    }

    /// Descida gulosa (ef = 1) em uma camada.
    fn greedy(&self, q: &[f32], start: u32, layer: usize) -> u32 {
        let mut ep = start;
        let mut best = self.dist_q(q, ep);
        loop {
            let mut next = ep;
            for &nb in self.links_of(ep, layer) {
                let d = self.dist_q(q, nb);
                if d < best {
                    best = d;
                    next = nb;
                }
            }
            if next == ep {
                return ep;
            }
            ep = next;
        }
    }

    /// Busca em uma camada; devolve até `ef` candidatos em ordem crescente.
    fn search_layer(&self, q: &[f32], eps: &[Cand], ef: usize, layer: usize) -> Vec<Cand> {
        let ef = ef.max(1);
        let mut visited: HashSet<u32> = HashSet::new();
        let mut cands: BinaryHeap<Reverse<Cand>> = BinaryHeap::new();
        let mut results: BinaryHeap<Cand> = BinaryHeap::new();
        for &e in eps {
            if visited.insert(e.idx) {
                cands.push(Reverse(e));
                results.push(e);
                if results.len() > ef {
                    results.pop();
                }
            }
        }
        while let Some(Reverse(c)) = cands.pop() {
            if let Some(worst) = results.peek() {
                if results.len() >= ef && c.d > worst.d {
                    break;
                }
            }
            for &nb in self.links_of(c.idx, layer) {
                if !visited.insert(nb) {
                    continue;
                }
                let d = self.dist_q(q, nb);
                let admit = results.len() < ef || results.peek().is_some_and(|w| d < w.d);
                if admit {
                    let cand = Cand { d, idx: nb };
                    cands.push(Reverse(cand));
                    results.push(cand);
                    if results.len() > ef {
                        results.pop();
                    }
                }
            }
        }
        results.into_sorted_vec()
    }

    /// Heurística de seleção: prefere candidatos mais próximos da base do que
    /// de qualquer vizinho já escolhido; completa com descartados (keepPruned).
    fn select_neighbors(&self, sorted: &[Cand], m: usize) -> Vec<Cand> {
        let mut selected: Vec<Cand> = Vec::with_capacity(m);
        let mut discarded: Vec<Cand> = Vec::new();
        for &c in sorted {
            if selected.len() >= m {
                break;
            }
            if selected.iter().all(|s| c.d < self.dist_n(c.idx, s.idx)) {
                selected.push(c);
            } else {
                discarded.push(c);
            }
        }
        for c in discarded {
            if selected.len() >= m {
                break;
            }
            selected.push(c);
        }
        selected
    }

    fn max_links(&self, layer: usize) -> usize {
        if layer == 0 {
            self.cfg.m.saturating_mul(2)
        } else {
            self.cfg.m
        }
    }

    /// Adiciona o link `from -> to` e reduz com a heurística se passar do máximo.
    fn link_back(&mut self, from: u32, to: u32, layer: usize) {
        let mmax = self.max_links(layer);
        let current: Vec<u32> = {
            let Some(links) = self
                .nodes
                .get_mut(from as usize)
                .and_then(|n| n.links.get_mut(layer))
            else {
                return;
            };
            if links.contains(&to) {
                return;
            }
            links.push(to);
            if links.len() <= mmax {
                return;
            }
            links.clone()
        };
        let mut cands: Vec<Cand> = current
            .iter()
            .map(|&n| Cand {
                d: self.dist_n(from, n),
                idx: n,
            })
            .collect();
        cands.sort();
        let kept: Vec<u32> = self
            .select_neighbors(&cands, mmax)
            .iter()
            .map(|c| c.idx)
            .collect();
        if let Some(links) = self
            .nodes
            .get_mut(from as usize)
            .and_then(|n| n.links.get_mut(layer))
        {
            *links = kept;
        }
    }

    /// Insere um nó com nível já definido (sem checagens de capacidade).
    fn insert_internal(&mut self, id: u64, v: &[f32], level: usize) {
        let idx = self.nodes.len() as u32;
        self.data.extend_from_slice(v);
        self.nodes.push(Node {
            id,
            level,
            deleted: false,
            links: vec![Vec::new(); level + 1],
        });
        self.pos.insert(id, idx);
        let Some(entry) = self.entry else {
            self.entry = Some(idx);
            self.max_level = level;
            return;
        };
        let mut ep = entry;
        for lc in ((level + 1)..=self.max_level).rev() {
            ep = self.greedy(v, ep, lc);
        }
        let mut eps = vec![Cand {
            d: self.dist_q(v, ep),
            idx: ep,
        }];
        for lc in (0..=level.min(self.max_level)).rev() {
            let found = self.search_layer(v, &eps, self.cfg.ef_construction, lc);
            let selected = self.select_neighbors(&found, self.cfg.m);
            if let Some(links) = self
                .nodes
                .get_mut(idx as usize)
                .and_then(|n| n.links.get_mut(lc))
            {
                *links = selected.iter().map(|c| c.idx).collect();
            }
            for c in &selected {
                self.link_back(c.idx, idx, lc);
            }
            eps = found;
        }
        if level > self.max_level {
            self.entry = Some(idx);
            self.max_level = level;
        }
    }

    /// Reconstrói o grafo apenas com os nós vivos, preservando níveis e ordem.
    pub fn compact(&mut self) {
        if self.tombstones == 0 {
            return;
        }
        let old_nodes = std::mem::take(&mut self.nodes);
        let old_data = std::mem::take(&mut self.data);
        self.pos.clear();
        self.entry = None;
        self.max_level = 0;
        self.tombstones = 0;
        let dim = self.cfg.dim;
        for (i, n) in old_nodes.iter().enumerate() {
            if n.deleted {
                continue;
            }
            let s = i.saturating_mul(dim);
            if let Some(v) = old_data.get(s..s.saturating_add(dim)) {
                self.insert_internal(n.id, v, n.level);
            }
        }
    }

    fn maybe_compact(&mut self) {
        if self.tombstones > 0
            && self.tombstones as f64 >= f64::from(self.cfg.compact_ratio) * self.nodes.len() as f64
        {
            self.compact();
        }
    }

    /// Busca exata entre os nós vivos (usada quando `k >= len`).
    fn exact(&self, q: &[f32], k: usize) -> Vec<Neighbor> {
        let mut top = TopK::new(k);
        for (i, n) in self.nodes.iter().enumerate() {
            if !n.deleted {
                top.push(Neighbor {
                    id: n.id,
                    distance: self.dist_q(q, i as u32),
                });
            }
        }
        top.into_sorted()
    }

    /// Busca com `ef` explícito (efetivamente `max(ef, k)`).
    pub fn search_ef(&self, query: &[f32], k: usize, ef: usize) -> Result<Vec<Neighbor>> {
        validate_vector(query, self.cfg.dim)?;
        let live = self.len();
        if k == 0 || live == 0 {
            return Ok(Vec::new());
        }
        if k >= live {
            return Ok(self.exact(query, k));
        }
        let Some(entry) = self.entry else {
            return Ok(Vec::new());
        };
        let mut ep = entry;
        for lc in (1..=self.max_level).rev() {
            ep = self.greedy(query, ep, lc);
        }
        let width = ef
            .max(k)
            .saturating_add(self.tombstones)
            .min(self.nodes.len());
        let eps = [Cand {
            d: self.dist_q(query, ep),
            idx: ep,
        }];
        let found = self.search_layer(query, &eps, width, 0);
        let mut out = Vec::with_capacity(k);
        for c in found {
            if let Some(n) = self.nodes.get(c.idx as usize) {
                if !n.deleted {
                    out.push(Neighbor {
                        id: n.id,
                        distance: c.d,
                    });
                    if out.len() == k {
                        break;
                    }
                }
            }
        }
        Ok(out)
    }
}

impl VectorIndex for Hnsw {
    fn dim(&self) -> usize {
        self.cfg.dim
    }

    fn metric(&self) -> Metric {
        self.cfg.metric
    }

    fn len(&self) -> usize {
        self.nodes.len().saturating_sub(self.tombstones)
    }

    fn contains(&self, id: u64) -> bool {
        self.pos.contains_key(&id)
    }

    fn insert(&mut self, id: u64, vector: &[f32]) -> Result<()> {
        validate_vector(vector, self.cfg.dim)?;
        if self.pos.contains_key(&id) {
            return Err(VectorError::DuplicateId(id));
        }
        if self.len() >= self.cfg.capacity {
            return Err(VectorError::CapacityExceeded(self.cfg.capacity));
        }
        if self.nodes.len() >= self.cfg.capacity.saturating_mul(2) {
            self.compact();
        }
        let level = self.random_level();
        self.insert_internal(id, vector, level);
        Ok(())
    }

    fn delete(&mut self, id: u64) -> Result<()> {
        let idx = self.pos.remove(&id).ok_or(VectorError::NotFound(id))?;
        if let Some(n) = self.nodes.get_mut(idx as usize) {
            n.deleted = true;
        }
        self.tombstones = self.tombstones.saturating_add(1);
        if self.len() == 0 {
            self.nodes.clear();
            self.data.clear();
            self.entry = None;
            self.max_level = 0;
            self.tombstones = 0;
        } else {
            self.maybe_compact();
        }
        Ok(())
    }

    fn search(&self, query: &[f32], k: usize) -> Result<Vec<Neighbor>> {
        self.search_ef(query, k, self.cfg.ef_search)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vector::FlatIndex;

    fn gen(n: usize, dim: usize, seed: u64) -> Vec<Vec<f32>> {
        let mut r = SplitMix64(seed);
        (0..n)
            .map(|_| {
                (0..dim)
                    .map(|_| (r.next_u64() >> 40) as f32 / (1u64 << 24) as f32 * 2.0 - 1.0)
                    .collect()
            })
            .collect()
    }

    fn cfg(dim: usize) -> HnswConfig {
        HnswConfig {
            dim,
            m: 12,
            ef_construction: 100,
            ef_search: 64,
            capacity: 10_000,
            ..HnswConfig::default()
        }
    }

    #[test]
    fn config_invalida() {
        let base = cfg(4);
        for bad in [
            HnswConfig {
                dim: 0,
                ..base.clone()
            },
            HnswConfig {
                m: 1,
                ..base.clone()
            },
            HnswConfig {
                ef_construction: 1,
                ..base.clone()
            },
            HnswConfig {
                ef_search: 0,
                ..base.clone()
            },
            HnswConfig {
                capacity: 0,
                ..base.clone()
            },
            HnswConfig {
                compact_ratio: 0.0,
                ..base.clone()
            },
            HnswConfig {
                compact_ratio: f32::NAN,
                ..base.clone()
            },
        ] {
            assert!(Hnsw::new(bad).is_err());
        }
        assert!(Hnsw::new(base).is_ok());
    }

    #[test]
    fn vazio_e_k_zero() {
        let mut h = Hnsw::new(cfg(2)).unwrap();
        assert!(h.search(&[0.0, 0.0], 5).unwrap().is_empty());
        h.insert(1, &[1.0, 0.0]).unwrap();
        assert!(h.search(&[0.0, 0.0], 0).unwrap().is_empty());
    }

    #[test]
    fn k_maior_que_n_devolve_todos_ordenados() {
        let mut h = Hnsw::new(HnswConfig {
            metric: Metric::L2,
            ..cfg(1)
        })
        .unwrap();
        for (i, x) in [3.0f32, 1.0, 2.0].iter().enumerate() {
            h.insert(i as u64, &[*x]).unwrap();
        }
        let r = h.search(&[0.0], 10).unwrap();
        assert_eq!(r.iter().map(|n| n.id).collect::<Vec<_>>(), vec![1, 2, 0]);
    }

    #[test]
    fn erros_de_entrada() {
        let mut h = Hnsw::new(cfg(2)).unwrap();
        assert!(matches!(
            h.insert(1, &[1.0]),
            Err(VectorError::DimensionMismatch { .. })
        ));
        assert_eq!(
            h.insert(1, &[f32::NAN, 1.0]),
            Err(VectorError::NonFinite(0))
        );
        h.insert(1, &[1.0, 1.0]).unwrap();
        assert_eq!(h.insert(1, &[2.0, 2.0]), Err(VectorError::DuplicateId(1)));
        assert_eq!(h.delete(7), Err(VectorError::NotFound(7)));
        assert!(h.search(&[1.0], 1).is_err());
        assert!(h.set_ef_search(0).is_err());
    }

    #[test]
    fn capacidade_respeitada_e_liberada_por_delete() {
        let mut h = Hnsw::new(HnswConfig {
            capacity: 3,
            ..cfg(2)
        })
        .unwrap();
        for i in 0..3u64 {
            h.insert(i, &[i as f32, 1.0]).unwrap();
        }
        assert_eq!(
            h.insert(9, &[0.0, 0.0]),
            Err(VectorError::CapacityExceeded(3))
        );
        h.delete(1).unwrap();
        h.insert(9, &[0.0, 0.0]).unwrap();
        assert_eq!(h.len(), 3);
    }

    #[test]
    fn duplicatas_de_vetor() {
        let mut h = Hnsw::new(HnswConfig {
            metric: Metric::L2,
            ..cfg(2)
        })
        .unwrap();
        for id in 0..50u64 {
            h.insert(id, &[1.0, 1.0]).unwrap();
        }
        h.insert(100, &[9.0, 9.0]).unwrap();
        let r = h.search(&[1.0, 1.0], 10).unwrap();
        assert_eq!(r.len(), 10);
        assert!(r.iter().all(|n| n.distance == 0.0 && n.id < 50));
    }

    #[test]
    fn determinismo_com_mesma_semente() {
        let data = gen(300, 8, 1);
        let build = |seed| {
            let mut h = Hnsw::new(HnswConfig { seed, ..cfg(8) }).unwrap();
            for (i, v) in data.iter().enumerate() {
                h.insert(i as u64, v).unwrap();
            }
            h
        };
        let (a, b) = (build(7), build(7));
        assert_eq!(a.max_level(), b.max_level());
        for q in gen(10, 8, 2) {
            assert_eq!(a.search(&q, 5).unwrap(), b.search(&q, 5).unwrap());
        }
    }

    #[test]
    fn niveis_seguem_distribuicao_geometrica() {
        let mut h = Hnsw::new(cfg(2)).unwrap();
        let n = 4000;
        let acima0 = (0..n).filter(|_| h.random_level() > 0).count();
        // P(nível > 0) = 1/m = 1/12 ~ 333 em 4000.
        assert!(acima0 > 200 && acima0 < 480, "acima0 = {acima0}");
    }

    #[test]
    fn recall_alto_contra_forca_bruta() {
        let (n, dim) = (800, 8);
        let data = gen(n, dim, 11);
        for metric in [Metric::L2, Metric::Cosine, Metric::Dot] {
            let mut h = Hnsw::new(HnswConfig { metric, ..cfg(dim) }).unwrap();
            let mut f = FlatIndex::new(metric, dim, n).unwrap();
            for (i, v) in data.iter().enumerate() {
                h.insert(i as u64, v).unwrap();
                f.insert(i as u64, v).unwrap();
            }
            let (mut hit, mut tot) = (0usize, 0usize);
            for q in gen(40, dim, 99) {
                let truth: HashSet<u64> = f.search(&q, 10).unwrap().iter().map(|x| x.id).collect();
                let got = h.search_ef(&q, 10, 128).unwrap();
                hit += got.iter().filter(|x| truth.contains(&x.id)).count();
                tot += 10;
            }
            let recall = hit as f64 / tot as f64;
            assert!(recall >= 0.9, "{metric:?}: recall {recall}");
        }
    }

    #[test]
    fn delete_oculta_e_compacta() {
        let (n, dim) = (200, 6);
        let data = gen(n, dim, 5);
        let mut h = Hnsw::new(HnswConfig {
            metric: Metric::L2,
            compact_ratio: 0.5,
            ..cfg(dim)
        })
        .unwrap();
        for (i, v) in data.iter().enumerate() {
            h.insert(i as u64, v).unwrap();
        }
        for id in 0..40u64 {
            h.delete(id).unwrap();
        }
        assert_eq!(h.len(), 160);
        assert_eq!(h.tombstones(), 40);
        for q in gen(10, dim, 6) {
            assert!(h.search(&q, 10).unwrap().iter().all(|x| x.id >= 40));
        }
        for id in 40..100u64 {
            h.delete(id).unwrap();
        }
        // 100 removidos de 200 slots dispara compactação (ratio 0.5).
        assert_eq!(h.tombstones(), 0);
        assert_eq!(h.len(), 100);
        let r = h.search(&data[150], 1).unwrap();
        assert_eq!(r[0].id, 150);
        assert!(!h.contains(3));
        h.insert(3, &data[3]).unwrap();
        assert_eq!(h.search(&data[3], 1).unwrap()[0].id, 3);
    }

    #[test]
    fn esvaziar_e_reutilizar() {
        let mut h = Hnsw::new(cfg(2)).unwrap();
        for i in 0..5u64 {
            h.insert(i, &[i as f32, 0.5]).unwrap();
        }
        for i in 0..5u64 {
            h.delete(i).unwrap();
        }
        assert!(h.is_empty());
        assert!(h.search(&[0.0, 0.0], 3).unwrap().is_empty());
        h.insert(1, &[1.0, 1.0]).unwrap();
        assert_eq!(h.search(&[0.0, 0.0], 3).unwrap().len(), 1);
    }

    #[test]
    fn get_retorna_vetor() {
        let mut h = Hnsw::new(cfg(2)).unwrap();
        h.insert(4, &[0.5, 0.25]).unwrap();
        assert_eq!(h.get(4), Some(&[0.5, 0.25][..]));
        assert_eq!(h.get(5), None);
    }
}
