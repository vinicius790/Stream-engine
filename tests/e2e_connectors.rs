//! Testes E2E opcionais contra serviços reais (`docker-compose.e2e.yml`).
//!
//! Todos os testes externos estão marcados com `#[ignore]` para que `cargo test --all-targets`
//! funcione 100% offline. Com o stack ativo (`docker compose -f docker-compose.e2e.yml up -d`),
//! execute: `cargo test --test e2e_connectors --all-features -- --ignored`.

#[cfg(feature = "postgres")]
#[test]
#[ignore = "requer PostgreSQL ativo (docker-compose.e2e.yml)"]
fn e2e_postgres_idempotent_batch_upsert() {
    use std::time::Duration;
    use stream_engine::sink::PostgresWindowSink;
    use stream_engine::types::{Offset, WindowResult};

    let url = std::env::var("STREAM_ENGINE_PG_URL").unwrap_or_else(|_| {
        "postgres://stream_engine:stream_engine_dev@localhost:5432/stream_engine".into()
    });
    let mut sink =
        PostgresWindowSink::connect_with_retry(&url, "e2e-batch", 5, Duration::from_millis(200))
            .expect("conectar no PostgreSQL");
    let rows = vec![
        WindowResult {
            key: "sku:A".to_string(),
            window_start: 0,
            window_end: 1000,
            aggregate: 42i64,
            max_offset: Offset::new(0, 10),
        },
        WindowResult {
            key: "sku:B".to_string(),
            window_start: 0,
            window_end: 1000,
            aggregate: 17i64,
            max_offset: Offset::new(0, 11),
        },
    ];
    let _ = sink.invoke_batch(&rows).expect("primeiro batch");
    let dup = sink.invoke_batch(&rows).expect("replay idempotente");
    assert_eq!(dup, 0, "replay não deve duplicar linhas");
}

#[cfg(feature = "arrow-columnar")]
#[test]
fn arrow_window_results_parquet_roundtrip_offline() {
    use stream_engine::columnar::arrow_interop::{
        read_parquet_batches, write_window_results_parquet,
    };
    use stream_engine::types::{Offset, WindowResult};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("windows.parquet");
    let rows = vec![WindowResult {
        key: "sku:A".to_string(),
        window_start: 0,
        window_end: 1000,
        aggregate: 99,
        max_offset: Offset::new(0, 5),
    }];
    write_window_results_parquet(&path, &rows).unwrap();
    let batches = read_parquet_batches(&path).unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_rows(), 1);
}
