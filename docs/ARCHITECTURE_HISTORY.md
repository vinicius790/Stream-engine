# Histórico Arquitetural — `02-03-stream-engine`

| Fase | Versão | Entregas Reais Consolidadas |
|---|---|---|
| **Fundação** | `0.1.0` – `0.2.0` | Núcleo síncrono single-node: janelas tumbling/sliding/session/count, watermarks, side output, joins, cogroup, offsets e checkpoints. |
| **Durabilidade & Ômega V5** | `1.0.0` | WAL v1 (`DurableKeyedState`), sink 2PC local, `KeyedProcessFunction` + timers, CLI `clap`, MSRV 1.85 e 23 módulos autocontidos V5. |
| **Expansão Industrial** | `2.0.0-alpha.1` – `10.0.0` | Two-Stacks SABA $O(1)$, `LsmStateBackend`, módulos locais de cluster, columnar, SQL, analytics e security. |
| **Evolução Completa (Ondas 1–6)** | `Unreleased` | Feature `cli`, `FileSink::append`/`with_max_bytes`, `StreamingUnionSource` $O(K)$, checkpoints para SABA/IntervalJoin/CoGroup/AsyncIo, `DiskLsmStateBackend` real em disco (`.sst` + `manifest.json` + rotação de WAL + cache LRU) + `OwnedStateBackend` + `BackedTumblingWindow`, pontes unificadas (`src/pipeline/extensions.rs`: PII/DQ/Audit/UDF, JobSpec, SQL NDJSON, Control Plane Bearer/OpenMetrics, `execute_parallel_tumbling`), conectores endurecidos (`window_results_to_arrow`, `PostgresWindowSink::invoke_batch`/`connect_with_retry`, `KafkaJsonSource::assign_from_offset_store`, `IcebergRestSink::append_window_results`), `docker-compose.e2e.yml`, doctests reais e automação 100% executável em Rust. |
