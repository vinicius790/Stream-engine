# Tecnologias — Stream Engine

## Toolchain
| Item | Escolha |
|---|---|
| Linguagem | Rust, edition 2021 |
| MSRV | 1.85 (`rust-version` no `Cargo.toml`); CI executa `cargo check` e `cargo test --all-targets --locked` em Rust 1.85 |
| Execução do núcleo | **Síncrona**, nó único, sem runtime async obrigatório |

## Dependências (`Cargo.toml`)
| Crate | Escopo | Uso |
|---|---|---|
| `serde`, `serde_json` | Núcleo | Records NDJSON, offsets, snapshots `chk-<id>.json`, `manifest.json` |
| `toml` | Núcleo | Configuração (`src/config.rs`) e `jobspec` |
| `bincode` | Núcleo | Serialização binária do WAL v1 e SSTables `SST1` |
| `crc32fast` | Núcleo | Checksum IEEE 802.3 CRC-32 de frames WAL e arquivos `.sst` |
| `thiserror` | Núcleo | Erros tipados (`StreamError`, `StreamEngineError`) |
| `tracing` | Núcleo | Instrumentação e logs estruturados |
| `clap`, `anyhow`, `tracing-subscriber` | Feature `cli` (padrão) | Binário CLI `stream-engine` |
| `arrow-*`, `parquet` (55.2) | Feature `arrow-columnar` | Interoperabilidade Arrow IPC e Parquet |
| `iceberg`, `iceberg-catalog-rest` (0.6.0), `futures` | Feature `lakehouse` | Sink Iceberg REST |
| `rdkafka` (0.39), `futures` | Feature `kafka` | `KafkaJsonSource` e `KafkaJsonSink` |
| `postgres` (0.19) | Feature `postgres` | `PostgresWindowSink` bloqueante |
| `tempfile` | `dev-dependencies` | Testes em disco |
