//! Testes de integração do módulo `vector`.

use std::collections::HashSet;

use stream_engine::vector::{
    FlatIndex, Hnsw, HnswConfig, KnnJoin, Metric, QueryEvent, VectorError, VectorIndex,
};

fn lcg(state: &mut u64) -> f32 {
    *state = state
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    ((*state >> 40) as f32) / (1u64 << 24) as f32 * 2.0 - 1.0
}

fn dataset(n: usize, dim: usize, seed: u64) -> Vec<Vec<f32>> {
    let mut s = seed;
    (0..n)
        .map(|_| (0..dim).map(|_| lcg(&mut s)).collect())
        .collect()
}

fn hnsw(metric: Metric, dim: usize) -> Hnsw {
    Hnsw::new(HnswConfig {
        metric,
        dim,
        m: 16,
        ef_construction: 200,
        ef_search: 128,
        seed: 42,
        capacity: 5000,
        compact_ratio: 0.3,
    })
    .unwrap()
}

fn recall(metric: Metric) -> f64 {
    let (n, dim) = (1500, 12);
    let data = dataset(n, dim, 2024);
    let mut h = hnsw(metric, dim);
    let mut f = FlatIndex::new(metric, dim, n).unwrap();
    for (i, v) in data.iter().enumerate() {
        h.insert(i as u64, v).unwrap();
        f.insert(i as u64, v).unwrap();
    }
    let (mut hit, mut tot) = (0usize, 0usize);
    for q in dataset(60, dim, 777) {
        let truth: HashSet<u64> = f.search(&q, 10).unwrap().iter().map(|x| x.id).collect();
        let got = h.search(&q, 10).unwrap();
        assert_eq!(got.len(), 10);
        hit += got.iter().filter(|x| truth.contains(&x.id)).count();
        tot += 10;
    }
    hit as f64 / tot as f64
}

#[test]
fn recall_at_10_l2() {
    let r = recall(Metric::L2);
    assert!(r >= 0.9, "recall@10 L2 = {r}");
}

#[test]
fn recall_at_10_cosine() {
    let r = recall(Metric::Cosine);
    assert!(r >= 0.9, "recall@10 cosine = {r}");
}

#[test]
fn recall_at_10_dot() {
    let r = recall(Metric::Dot);
    assert!(r >= 0.9, "recall@10 dot = {r}");
}

#[test]
fn recall_apos_remocoes_e_compactacao() {
    let (n, dim) = (1000, 10);
    let data = dataset(n, dim, 5);
    let mut h = hnsw(Metric::L2, dim);
    let mut f = FlatIndex::new(Metric::L2, dim, n).unwrap();
    for (i, v) in data.iter().enumerate() {
        h.insert(i as u64, v).unwrap();
        f.insert(i as u64, v).unwrap();
    }
    for id in (0..n as u64).filter(|i| i % 3 == 0) {
        h.delete(id).unwrap();
        f.delete(id).unwrap();
    }
    assert_eq!(h.len(), f.len());
    let (mut hit, mut tot) = (0usize, 0usize);
    for q in dataset(40, dim, 31) {
        let truth: HashSet<u64> = f.search(&q, 10).unwrap().iter().map(|x| x.id).collect();
        let got = h.search(&q, 10).unwrap();
        assert!(got.iter().all(|x| x.id % 3 != 0));
        hit += got.iter().filter(|x| truth.contains(&x.id)).count();
        tot += 10;
    }
    assert!(hit as f64 / tot as f64 >= 0.9);
}

#[test]
fn indice_vazio_e_k_maior_que_n() {
    let mut h = hnsw(Metric::L2, 3);
    assert!(h.search(&[0.0; 3], 10).unwrap().is_empty());
    h.insert(1, &[1.0, 0.0, 0.0]).unwrap();
    h.insert(2, &[2.0, 0.0, 0.0]).unwrap();
    let r = h.search(&[0.0; 3], 10).unwrap();
    assert_eq!(r.iter().map(|n| n.id).collect::<Vec<_>>(), vec![1, 2]);
}

#[test]
fn duplicatas_e_erros() {
    let mut h = hnsw(Metric::Cosine, 2);
    h.insert(1, &[1.0, 1.0]).unwrap();
    h.insert(2, &[1.0, 1.0]).unwrap();
    assert_eq!(h.insert(1, &[0.0, 1.0]), Err(VectorError::DuplicateId(1)));
    assert_eq!(
        h.insert(3, &[f32::NAN, 0.0]),
        Err(VectorError::NonFinite(0))
    );
    assert!(matches!(
        h.insert(3, &[1.0]),
        Err(VectorError::DimensionMismatch { .. })
    ));
    let r = h.search(&[1.0, 1.0], 2).unwrap();
    assert!(r.iter().all(|n| n.distance.abs() < 1e-6));
}

#[test]
fn join_de_fluxo_com_hnsw() {
    let dim = 8;
    let data = dataset(300, dim, 8);
    let mut h = hnsw(Metric::L2, dim);
    for (i, v) in data.iter().enumerate() {
        h.insert(i as u64, v).unwrap();
    }
    let mut join = KnnJoin::new(h, 3).unwrap();
    let events: Vec<QueryEvent> = (0..20)
        .map(|i| QueryEvent {
            id: i,
            timestamp: i as i64,
            vector: data[i as usize * 10].clone(),
        })
        .collect();
    let mut exatos = 0;
    for (i, r) in join.run(events).enumerate() {
        let r = r.unwrap();
        assert_eq!(r.neighbors.len(), 3);
        if r.neighbors[0].id == i as u64 * 10 {
            exatos += 1;
        }
    }
    assert!(exatos >= 18, "exatos = {exatos}");
    assert_eq!(join.stats().processed, 20);
}

#[test]
fn join_rejeita_evento_invalido_sem_parar() {
    let f = FlatIndex::new(Metric::L2, 2, 4).unwrap();
    let mut join = KnnJoin::new(f, 1).unwrap();
    join.index_mut().insert(1, &[0.0, 0.0]).unwrap();
    let bad = QueryEvent {
        id: 1,
        timestamp: 0,
        vector: vec![0.0],
    };
    let good = QueryEvent {
        id: 2,
        timestamp: 1,
        vector: vec![0.1, 0.0],
    };
    let out: Vec<_> = join.run(vec![bad, good]).collect();
    assert!(out[0].is_err());
    assert_eq!(out[1].as_ref().unwrap().neighbors[0].id, 1);
    assert_eq!(join.stats().failed, 1);
}
