//! Demonstração da API fluente: janelas tumbling com paralelismo e checkpoints.

use stream_engine::api::{Environment, ExecConfig, LocalExecutor};

fn main() {
    let env = Environment::new().with_parallelism(2);
    let eventos: Vec<(u32, i64)> = (0..1000).map(|i| (i % 7, i64::from(i) * 5)).collect();
    let saida = env
        .from_vec_with_ts(eventos, |e| e.1)
        .filter(|e| e.0 != 3)
        .key_by(|e| e.0)
        .window_tumbling(1000)
        .count()
        .parallelism(3)
        .collect();
    if let Ok(plano) = env.explain() {
        for linha in plano {
            println!("{linha}");
        }
    }
    let cfg = ExecConfig {
        channel_capacity: 4,
        checkpoint_every: 100,
        ..ExecConfig::default()
    };
    match LocalExecutor::new(cfg).execute(&env) {
        Ok(rep) => {
            let mut janelas = saida.take();
            janelas.sort_by_key(|w| (w.start, w.key));
            let total: u64 = janelas.iter().map(|w| w.value).sum();
            println!("janelas: {}, total contado: {total}", janelas.len());
            println!(
                "checkpoints completos: {:?}, atrasados: {}",
                rep.completed_checkpoints, rep.late_dropped
            );
        }
        Err(e) => println!("falha na execução: {e}"),
    }
}
