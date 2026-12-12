# Stream Engine v15.0 — Industrial Stream Processing & Lakehouse Platform (Rust)

Plataforma industrial completa de processamento de streams em *event-time* e Lakehouse analítico em Rust, estruturada em **8 camadas arquiteturais** ([`PROJECT_STRUCTURE.md`](PROJECT_STRUCTURE.md)), unificando núcleo determinístico, armazenamento LSM-Tree `SST2` com compressão LZ77, `ChangelogStateBackend`, checkpoints alinhados e não alinhados, savepoints incrementais CAS com rescale elástico, SQL contínuo baseado em custo (CBO) com estatísticas `SEF1`, execução vetorizada SIMD, cluster TCP com failover FLIP-27, governança Zero-Trust, inteligência online (ML/HNSW/CEP/Grafos), especificações formais TLA+, console web embarcado, SDKs C11/C++17/Python/Go/TypeScript e stack de deploy Kubernetes/Helm/Terraform.

[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)
[![Version: 15.0.0](https://img.shields.io/badge/version-15.0.0-blue.svg)](Cargo.toml)
[![Vectors: 512/512 PASS](https://img.shields.io/badge/vectors-512%2F512%20PASS-success.svg)](tools/verify_vectors.py)
[![MSRV: Rust 1.85](https://img.shields.io/badge/MSRV-Rust%201.85-orange.svg)](Cargo.toml)

---

## Matriz de Subsistemas e Evidências

| Camada | Subsistema | Módulos Principais | Testes & Exemplos |
|---|---|---|---|
| **1. Event-Time & Janelas** | Tumbling, Sliding, Session, Count, SABA $O(1)$, `Backed*Window`, Timers, Joins, CEP | `src/operator/`, `src/watermark.rs`, `src/late.rs` | `tests/windows_pipeline.rs`, `tests/two_stacks_saba.rs`, `examples/{sliding,session,count}_window.rs` |
| **2. Pipelines & API** | `Pipeline`, `DataflowEngine` multi-thread, `StreamRuntime`, API fluente, `JobSpec`, Z-Sets | `src/pipeline/`, `src/api/`, `src/jobspec/`, `src/incremental/` | `tests/api.rs`, `tests/jobspec.rs`, `tests/incremental.rs`, `examples/api_demo.rs` |
| **3. Estado & Checkpoints** | WAL v1 (`SEWL`), Disk LSM `SST2` (LZ77+Bloom+LRU), `ChangelogStateBackend`, `UnalignedCheckpointCoordinator`, `SavepointV2` CAS, `MVCC` | `src/state/`, `src/checkpoint.rs`, `src/runtime/unaligned_checkpoint.rs`, `src/objstore/`, `src/mvcc/` | `tests/crash_recovery.rs`, `tests/checkpoint_windows.rs`, `tests/platform_full_stack.rs` |
| **4. Colunar & SIMD** | Formato `SEF1` com pushdown, `RecordBatch`, kernels SIMD, `VectorizedDataStreamExecutor`, Arrow C ABI | `src/format/`, `src/columnar/` | `tests/format.rs`, `tests/supreme_cluster_columnar.rs`, `examples/format_demo.rs` |
| **5. Streaming SQL CBO** | Parser AST, `PhysicalPlanner` CBO, `SefCatalogStatsBridge`, `ContinuousSqlEngine`, Window TVFs & `OVER` | `src/sql/` | `tests/hyper_operators_sql.rs`, `examples/streaming_sql_cbo_workbench.rs` |
| **6. Cluster & Runtime** | `LiveCluster` TCP/`SEWF` + FLIP-27 failover, Raft, SWIM gossip, `JobManager`, `TaskManager`, Pub/Sub | `src/cluster/`, `src/runtime/`, `src/codec/`, `src/router/` | `tests/platform_full_stack.rs`, `examples/distributed_cluster_live.rs` |
| **7. Zero-Trust & ML** | RBAC/ABAC/RLS, Envelope KMS, Quotas DRR, PII/DQ, Merkle Audit, SGD+ADWIN, Holt-Winters, KMeans, HNSW, Geo | `src/security/`, `src/analytics/`, `src/vector/`, `src/geo/`, `src/feature_store/` | `tests/supreme_analytics_security.rs`, `examples/realtime_ml_pipeline.rs` |
| **8. Plataforma & SDKs** | `StreamPlatform`, Console Web (`web/dashboard.html`), C11/C++17 ABI (`src/ffi.rs`), SDKs Python/Go/TS, TLA+ (`specs/`), Deploy K8s/Helm/TF | `src/platform/`, `src/ffi.rs`, `include/`, `bindings/`, `specs/`, `deploy/` | `tests/platform_full_stack.rs`, `tests/sim_fault_injection.rs`, `examples/full_platform_showcase.rs` |

---

## Comandos Rápidos

```bash
# Auditoria estrutural, vetores canônicos, C11/C++17 headers e Python SDK
python3 tools/dev.py audit

# Verificação completa da crate Rust (biblioteca pura + testes + doctests + clippy)
cargo check --lib --no-default-features --locked
cargo test --all-targets --locked
cargo test --doc --locked

# CLI e Demonstrações da Plataforma
cargo run -- platform-demo --tenant acme-corp -n 50
cargo run -- fuzz-parsers -n 500
cargo run -- saba -n 10000 --window 100 --slide 10
cargo run -- live-cluster --workers 3 --splits 6
cargo run -- sql-stream
# defina antes STREAM_ENGINE_TOKEN com 16+ caracteres (o token nunca vai na linha de comando)
cargo run -- serve --bind 127.0.0.1:8080 --token-env STREAM_ENGINE_TOKEN

# Script completo de verificação no Windows PowerShell
powershell -ExecutionPolicy Bypass -File scripts/verify_all.ps1
```

## Documentação
[`PROJECT_STRUCTURE`](PROJECT_STRUCTURE.md) · [`PLATFORM_MASTER_GUIDE`](docs/PLATFORM_MASTER_GUIDE.md) · [`ARQUITETURA`](docs/ARQUITETURA.md) · [`FLINK_PARITY`](docs/FLINK_PARITY.md) · [`lsm-format`](docs/lsm-format.md) · [`wal-format`](docs/wal-format.md) · [`Guia do Usuário`](docs/guide/README.md) · [`CHANGELOG`](CHANGELOG.md)

## Servidor REST e implantação

Sobe a API de controle (`/health`, `/metrics`, `/jobs`):

```bash
stream-engine serve                      # padrão: somente 127.0.0.1:8080
export STREAM_ENGINE_TOKEN='um-token-com-16+-caracteres'
# Em produção, o TLS fica no proxy (compose: serviço `tls`, porta 8443; Helm: ingress.enabled=true).
stream-engine serve --bind 0.0.0.0:8080 --token-env STREAM_ENGINE_TOKEN   # fora do loopback exige token
# /health é público (probes); demais rotas exigem Authorization: Bearer <token>. Sem TLS: use gateway/mesh.
```

Contêiner: `docker build -t stream-engine . && docker run -p 127.0.0.1:8080:8080 stream-engine`.

Observabilidade e implantação: `docker-compose.prod.yml` (exige `GRAFANA_ADMIN_PASSWORD`), `deploy/k8s/` e `deploy/helm/stream-engine/`. Terraform (`deploy/terraform/main.tf`) é apenas um esqueleto: depende de escolha de provedor.

## Bindings

Os bindings usam a biblioteca nativa. Gere-a com `cargo build --release --lib` (produz `target/release/libstream_engine.so`/`.a`, ou `stream_engine.dll` no Windows).

- Python: `bindings/python/stream_engine_sdk.py` (carrega a `.so`/`.dll` via `ctypes`).
- Go: `bindings/go` (cgo; exige a `.a` gerada acima).
- C/C++: `include/stream_engine.h` e `stream_engine.hpp`.
- TypeScript (cliente REST de controle): `cd bindings/typescript && npm run build`.

### Pipeline com plano de controle (`platform`)

Também pode receber NDJSON de produtores TCP, em vez de arquivo. `--max-connections N` aceita N conexões em sequência (padrão 1); cada conexão é um lote com janelas próprias:

```bash
cargo run -- platform --listen 127.0.0.1:9100 --output windows.jsonl --token-env STREAM_ENGINE_TOKEN --linger-secs 60
# em outro terminal: nc 127.0.0.1 9100 < data/sales.jsonl
```

`--input` e `--listen` são mutuamente exclusivos; `--follow` só vale para `--input`.

```bash
export STREAM_ENGINE_TOKEN='um-token-com-16+-caracteres'
# Em produção, o TLS fica no proxy (compose: serviço `tls`, porta 8443; Helm: ingress.enabled=true).
stream-engine platform -i data/sample.jsonl --print --window-ms 1000 --agg sum \
  --token-env STREAM_ENGINE_TOKEN --control-addr 127.0.0.1:9090 --linger-secs 60
curl -H "Authorization: Bearer $STREAM_ENGINE_TOKEN" http://127.0.0.1:9090/metrics
curl -H "Authorization: Bearer $STREAM_ENGINE_TOKEN" http://127.0.0.1:9090/state/sku:A
```

As métricas `stream_engine_records_in_total`, `windows_closed`, `checkpoints_completed`, `sink_writes`, `offset_commits` e `records_filtered` vêm daqui (alertas e painéis do Grafana dependem do alvo `stream-engine-pipeline`). Eventos atrasados também são contados (`late_dropped`, `late_accepted`).

## Documentação

- [Arquitetura](docs/ARCHITECTURE.md): fluxo de dados, observabilidade e plano de controle.
- [Formato de dados](docs/DATA_FORMAT.md): contrato NDJSON de entrada e saída (schemas em `schemas/`).
- [Operação](docs/OPERATIONS.md): alertas, procedimentos (rotação de token) e limites conhecidos.
- [API](docs/openapi.yaml): contrato OpenAPI 3.0 das rotas de `serve` e `platform`.
- [Estado do projeto](docs/STATUS.md): pendências, bloqueios e o que falta para cada uma.
- [Segurança](SECURITY.md): modelo de segurança e como reportar vulnerabilidades.

### Kafka (feature opcional)

Com a feature `kafka` (requer CMake para compilar `librdkafka`), o `kafka-platform` lê NDJSON de um tópico e retoma do último offset gravado:

```bash
cargo run --features kafka -- kafka-platform --brokers localhost:9092 --topic eventos --group stream-engine \
  --output windows.jsonl --token-env STREAM_ENGINE_TOKEN
```

### CLI de controle (`tools/streamctl.py`)

```bash
export STREAM_ENGINE_TOKEN='um-token-com-16+-caracteres'
python3 tools/streamctl.py --url http://127.0.0.1:8080 health
python3 tools/streamctl.py --url http://127.0.0.1:8080 jobs create --name vendas --kind ndjson --label input=vendas.jsonl
python3 tools/streamctl.py --url http://127.0.0.1:8080 jobs wait 1 --timeout 120
python3 tools/streamctl.py --url http://127.0.0.1:8080 jobs cancel 1
```

### Separar registros inválidos (DLQ por classe de erro)

```bash
python3 tools/ndjson_dlq.py data/sales.jsonl --out data/vendas
# gera data/vendas.valid.jsonl (para o platform) e data/vendas.dlq.jsonl (com classe e linha original)
```

### Analisar a entrada antes do `platform`

```bash
python3 tools/ndjson_profile.py data/sales.jsonl --out-of-orderness 0 --allowed-lateness 0
# mostra registros atrasados e descartados e sugere a tolerância que evita qualquer descarte
```

### Reprocessar a DLQ depois de corrigir

```bash
python3 tools/ndjson_replay.py --dlq data/vendas.dlq.jsonl --fixes correcoes.json --out data/vendas
# correcoes.json: {"<linha original>": "<JSON corrigido>"}; gera data/vendas.replayed.jsonl e data/vendas.still-dlq.jsonl
```

### Estimar a memória de estado

```bash
python3 tools/ndjson_cardinality.py data/sales.jsonl --window-ms 1000 --allowed-lateness 2000
# estimativa: entradas de estado = chaves x janelas abertas; o overhead por entrada é um parâmetro
```

