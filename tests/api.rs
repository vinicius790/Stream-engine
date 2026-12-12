//! Testes de integração da API fluente e do executor local.

use stream_engine::api::{ApiError, Environment, ExecConfig, LocalExecutor, Windowed};

fn det() -> ExecConfig {
    ExecConfig {
        deterministic: true,
        channel_capacity: 1,
        ..ExecConfig::default()
    }
}

#[test]
fn contagem_de_palavras_por_janela() {
    let env = Environment::new();
    let linhas = vec![("a b a", 1i64), ("b c", 4), ("a", 11), ("c c", 13)];
    let h = env
        .from_vec_with_ts(linhas, |l| l.1)
        .flat_map(|l| {
            l.0.split(' ')
                .map(|w| (w.to_string(), l.1))
                .collect::<Vec<_>>()
        })
        .key_by(|w| w.0.clone())
        .window_tumbling(10)
        .count()
        .collect();
    LocalExecutor::new(det()).execute(&env).unwrap();
    let mut r: Vec<(String, i64, u64)> = h
        .take()
        .into_iter()
        .map(|w: Windowed<String, u64>| (w.key, w.start, w.value))
        .collect();
    r.sort();
    assert_eq!(
        r,
        vec![
            ("a".to_string(), 0, 2),
            ("a".to_string(), 10, 1),
            ("b".to_string(), 0, 2),
            ("c".to_string(), 0, 1),
            ("c".to_string(), 10, 2),
        ]
    );
}

#[test]
fn saida_deterministica_se_repete() {
    let build = || {
        let env = Environment::new();
        let a = env.from_vec((0..50).collect::<Vec<i32>>());
        let b = env.from_vec((100..120).collect::<Vec<i32>>());
        let h = a
            .union(b)
            .unwrap()
            .map(|x| x * 3)
            .filter(|x| x % 2 == 0)
            .collect();
        LocalExecutor::new(det()).execute(&env).unwrap();
        h.take()
    };
    let first = build();
    assert_eq!(first, build());
    assert_eq!(first[0], 0);
}

#[test]
fn paralelismo_e_watermark_minimo_nao_perdem_dados() {
    let env = Environment::new().with_parallelism(3);
    let items: Vec<i64> = (0..600).collect();
    let h = env
        .from_vec_with_ts(items, |x| *x)
        .key_by(|x| *x % 5)
        .window_tumbling(200)
        .sum(|x| *x)
        .parallelism(4)
        .collect();
    let cfg = ExecConfig {
        channel_capacity: 1,
        checkpoint_every: 25,
        ..ExecConfig::default()
    };
    let rep = LocalExecutor::new(cfg).execute(&env).unwrap();
    assert_eq!(rep.late_dropped, 0);
    assert!(!rep.completed_checkpoints.is_empty());
    let total: i64 = h.take().iter().map(|w| w.value).sum();
    assert_eq!(total, (0..600).sum::<i64>());
}

#[test]
fn erros_de_configuracao() {
    let env = Environment::new();
    env.from_vec(vec![1]).parallelism(2).for_each(|_| {});
    assert_eq!(
        LocalExecutor::new(det()).execute(&env).err(),
        Some(ApiError::DeterministicRequiresSerial)
    );
    let env = Environment::new();
    let _ = env.from_vec(vec![1]).map(|x| x);
    assert!(matches!(
        LocalExecutor::default().execute(&env),
        Err(ApiError::DanglingNode(_))
    ));
}

#[test]
fn explain_mostra_cadeias() {
    let env = Environment::new();
    let _h = env
        .from_vec(vec![1, 2])
        .map(|x| x + 1)
        .key_by(|x| *x)
        .reduce(|a, b| a + b)
        .collect();
    let plan = env.explain().unwrap();
    assert_eq!(plan.len(), 2);
    assert!(plan[0].contains("source -> map -> key_by"));
}
