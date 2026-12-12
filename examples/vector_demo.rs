//! Demonstração do módulo `vector`: HNSW vs força bruta e join kNN de fluxo.

use std::collections::HashSet;

use stream_engine::vector::{
    FlatIndex, Hnsw, HnswConfig, KnnJoin, Metric, QueryEvent, VectorIndex,
};

fn rand_vec(state: &mut u64, dim: usize) -> Vec<f32> {
    (0..dim)
        .map(|_| {
            *state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            ((*state >> 40) as f32) / (1u64 << 24) as f32 * 2.0 - 1.0
        })
        .collect()
}

fn main() {
    let (n, dim) = (2000usize, 16usize);
    let mut seed = 1u64;
    let data: Vec<Vec<f32>> = (0..n).map(|_| rand_vec(&mut seed, dim)).collect();

    let cfg = HnswConfig {
        metric: Metric::Cosine,
        dim,
        capacity: n,
        ..HnswConfig::default()
    };
    let mut hnsw = Hnsw::new(cfg).expect("config válida");
    let mut flat = FlatIndex::new(Metric::Cosine, dim, n).expect("config válida");
    for (i, v) in data.iter().enumerate() {
        hnsw.insert(i as u64, v).expect("insert hnsw");
        flat.insert(i as u64, v).expect("insert flat");
    }

    let (mut hit, mut tot) = (0usize, 0usize);
    for _ in 0..50 {
        let q = rand_vec(&mut seed, dim);
        let truth: HashSet<u64> = flat
            .search(&q, 10)
            .expect("busca flat")
            .iter()
            .map(|x| x.id)
            .collect();
        let got = hnsw.search(&q, 10).expect("busca hnsw");
        hit += got.iter().filter(|x| truth.contains(&x.id)).count();
        tot += 10;
    }
    println!(
        "vetores: {n}, dim: {dim}, camadas: {}",
        hnsw.max_level() + 1
    );
    println!("recall@10 HNSW vs exato: {:.3}", hit as f64 / tot as f64);

    for id in 0..300u64 {
        hnsw.delete(id).expect("delete");
    }
    println!(
        "após remover 300: vivos={}, tombstones={}",
        hnsw.len(),
        hnsw.tombstones()
    );

    let mut join = KnnJoin::new(hnsw, 3).expect("k válido");
    let events: Vec<QueryEvent> = (0..5)
        .map(|i| QueryEvent {
            id: i,
            timestamp: 1_000 + i as i64,
            vector: rand_vec(&mut seed, dim),
        })
        .collect();
    for r in join.run(events) {
        match r {
            Ok(j) => {
                let ids: Vec<u64> = j.neighbors.iter().map(|n| n.id).collect();
                println!("evento {} (t={}): vizinhos {:?}", j.id, j.timestamp, ids);
            }
            Err(e) => println!("evento rejeitado: {e}"),
        }
    }
    println!("estatísticas do join: {:?}", join.stats());
}
