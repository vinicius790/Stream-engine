# Estrutura Arquitetural e Organização do Projeto — `02-03-stream-engine` (v10.0.0)

Este documento define o mapa oficial de organização de diretórios, camadas de dependência, módulos de código-fonte, suítes de verificação, SDKs multilíngues e infraestrutura de implantação do **Stream Engine v10.0**.

---

## 1. Visão Geral dos Diretórios de Topo

```text
02-03-stream-engine/
├── Cargo.toml                  # Manifesto da crate (MSRV 1.85, features modulares, bins e benches)
├── Cargo.lock                  # Dependências travadas e reproduzíveis
├── README.md                   # Visão geral, matriz de funcionalidades e comandos rápidos
├── PROJECT_STRUCTURE.md        # Mapa completo da arquitetura e organização do repositório
├── CHANGELOG.md                # Histórico cronológico de evoluções (v0.1 -> v10.0)
├── CONTRIBUTING.md             # Padrões de qualidade, estilo e checklist de PR
├── LICENSE                     # Licença MIT
├── Dockerfile                  # Build multi-stage determinístico com usuário não-root
├── docker-compose.e2e.yml      # Stack local para testes E2E (Postgres, Redpanda/Kafka, Iceberg REST)
├── docker-compose.prod.yml     # Stack de produção (Stream Engine + Prometheus + Grafana)
│
├── src/                        # Código-fonte Rust organizado em 41 módulos por domínio (8 camadas)
├── tests/                      # 44 suítes de testes de integração, propriedades, caos e recuperação
├── examples/                   # 42 exemplos executáveis cobrindo todos os subsistemas
├── benches/                    # 4 harnesses de micro-benchmarking (SABA, LSM, SIMD, Dataflow, SQL, Platform)
├── specs/                      # Especificações formais TLA+ (Chandy-Lamport, 2PC, Watermark Monotonicity)
├── web/                        # Console Web interativa embarcada (servida em GET / pelo Control Plane)
├── include/                    # Headers nativos C11 (stream_engine.h) e C++17 RAII (stream_engine.hpp)
├── bindings/                   # SDKs oficiais para Python (ctypes + HTTP), Go (cgo) e TypeScript
├── deploy/                     # Manifests Kubernetes, Helm Chart, Terraform e Prometheus/Grafana
├── scripts/                    # Scripts de automação, smoke tests, chaos drills e benchmarks (PS1 + SH)
├── tools/                      # Ferramentas Python de verificação (vetores FNV-1a, ACs e auditoria estrutural)
├── qa/                         # Matriz de critérios de aceitação, fixtures e auditoria forense
├── fixtures/                   # Vetores binários canônicos (512 vetores FNV-1a-64)
└── data/                       # Datasets NDJSON de amostra (sales.jsonl, sample.jsonl, telemetry.jsonl)
```

---

## 2. Organização em 8 Camadas dentro de `src/`

| Camada | Módulos (`src/`) | Responsabilidade Arquitetural |
|---|---|---|
| **1. Núcleo Event-Time & Janelas** | `types.rs`, `watermark.rs`, `late.rs`, `operator/` (`window`, `sliding`, `session`, `count_window`, `saba`, `backed_windows`, `process`, `join`, `cogroup`, `async_io`, `union`, `connect`, `cep`, `match_recognize`, `changelog`, `dedup`, `dynamic_filter`, `sketches`, `temporal_join`, `timer_wheel`, `top_n`, `trigger_evictor`, `side_output`) | Modelo de dados (`Record`, `Offset`, `StreamElement`, `WindowResult`), watermarks monotônicos, *side output*, janelas event-time em memória e persistentes, Two-Stacks SABA $O(1)$ e operadores CEP/temporais. |
| **2. Pipelines & Orquestração** | `pipeline/` (`builder`, `runner`, `dataflow`, `runtime`, `platform`, `extensions`, `process`, `channel`, `graph`, `union_connect`), `api/`, `jobspec/`, `incremental/` | Execução single-node (`Pipeline`), multi-thread particionada por key-groups (`DataflowEngine`), runtime unificado (`StreamRuntime`), API fluente (`DataStream`), DAGs TOML (`jobspec`) e views incrementais DBSP/Z-sets. |
| **3. Armazenamento & Checkpoints** | `state/` (`backend`, `keyed`, `durable`, `lsm`, `lsm_disk`, `changelog_backend`, `checkpoint_store`, `bloom_cache`, `broadcast`, `incremental_ckpt`, `ttl`), `checkpoint.rs`, `offset.rs`, `objstore/`, `mvcc/`, `compression/`, `fs_support.rs` | Persistência durável: WAL v1 (`SEWL`), LSM-Tree em disco `SST2` com compressão LZ77 e cache LRU $O(1)$, `ChangelogStateBackend` (`SECL`), MVCC com Snapshot Isolation, `IncrementalCheckpointStore` CAS, `SavepointV2` e codecs sem perdas (Varint, Delta, Gorilla, RLE, BitPack, LZ77). |
| **4. Formato Colunar & SIMD** | `format/` (`schema`, `meta`, `codec`, `writer`, `reader`, `predicate`), `columnar/` (`arrow_batch`, `simd_kernels`, `api_bridge`, `streaming_engine`, `abi`, `arrow_interop`, `dictionary_encoding`, `executor`, `external_sort`, `hash_aggregation`, `memory_arena`, `vectorized_join`) | Formato colunar `SEF1` com poda por estatísticas (`min`/`max`/`null_count`), execução vetorizada SIMD sobre `RecordBatch` e interoperabilidade zero-copy via Apache Arrow C Data ABI. |
| **5. Streaming SQL CBO** | `sql/` (`lexer_parser`, `optimizer`, `physical_planner`, `sef_catalog`, `streaming_engine`, `window_tvf`, `over_window`, `expr`) | Compilação de SQL contínuo, otimização baseada em custo alimentada por metadados `SEF1` (`SefCatalogStatsBridge`) e execução incremental com emissão de changelog (`+I`, `-U`, `+U`, `-D`). |
| **6. Cluster, Runtime & Roteamento** | `cluster/` (`live_cluster`, `raft_log`, `membership`, `job_manager`, `task_manager`, `resource_autoscaler`, `savepoint_catalog`, `split_enumerator`), `runtime/` (`unaligned_checkpoint`, `barrier_aligner`, `credit_flow`, `key_group`, `savepoint_migrator`, `scheduler`, `watermark_aligner`), `codec/`, `resilience/`, `router/` | Cluster TCP real (`LiveCluster` + framing `SEWF` + failover FLIP-27), consenso Raft, SWIM gossip, checkpoints não alinhados (`UnalignedCheckpointCoordinator`), controle de fluxo por créditos e roteamento pub/sub com curingas MQTT. |
| **7. Segurança & Inteligência Online** | `security/` (`rbac_acl`, `envelope_crypto`, `quota_governor`, `data_quality`, `pii_masker`, `audit_ledger`), `analytics/`, `feature_store/`, `vector/`, `geo/`, `timeseries/`, `text/`, `stats/`, `crdt/`, `adaptive/`, `alerting/` | Governança Zero-Trust multi-tenant, auditoria Merkle, ML online (SGD+ADWIN), previsão Holt-Winters, KMeans, grafos dinâmicos, Matrix Profile, HNSW kNN, Feature Store *point-in-time*, geofencing, séries temporais, NLP/LSH e CRDTs. |
| **8. Plataforma, FFI & Verificação** | `platform/` (`unified_platform`, `security_governance`, `ingestion_lakehouse`, `realtime_intelligence`, `distributed_observability`), `ffi.rs`, `rest/`, `queryable/`, `telemetry/`, `sim/`, `verify/`, `testkit/`, `source/`, `sink/`, `config.rs`, `metrics.rs`, `error.rs`, `main.rs` | Orquestrador mestre `StreamPlatform`, C11/C++17 ABI (`ffi.rs`), plano de controle HTTP/OpenMetrics, model checking BFS (`verify`), simulação determinística (`sim`) e fuzzing contínuo de parsers (`ParserFuzzSuite`). |

---

## 3. Pontos de Entrada e Comandos de Verificação

* **Auditoria estrutural e vetores (Python):** `python3 tools/dev.py audit`
* **Suíte completa Rust (Linux/macOS):** `bash scripts/verify_all.sh`
* **Suíte completa Rust (Windows PowerShell):** `powershell -ExecutionPolicy Bypass -File scripts/verify_all.ps1`
* **Servidor Control Plane + Console Web:** `# defina antes STREAM_ENGINE_TOKEN com 16+ caracteres
cargo run -- serve --bind 127.0.0.1:8080 --token-env STREAM_ENGINE_TOKEN`
