# Guia Mestre da Plataforma — Stream Engine v10.0

Consolida todas as frentes em `stream_engine`:
- **Plataforma Unificada (`src/platform/`):** `ZeroTrustGovernancePlane`, `HybridLakehousePipeline`, `RealtimeIntelligenceHub`, `DistributedTelemetryMesh` e `StreamPlatform`.
- **Armazenamento & Checkpoints:** `DiskLsmStateBackend` (`SST2` + LZ77 + Bloom + LRU), `ChangelogStateBackend` (`src/state/changelog_backend.rs`), `UnalignedCheckpointCoordinator` (`src/runtime/unaligned_checkpoint.rs`), `IncrementalCheckpointStore` e `SavepointV2`.
- **SQL CBO, Vetorização SIMD, Cluster TCP & Fuzzing:** `SefCatalogStatsBridge` (`src/sql/sef_catalog.rs`) + `ContinuousSqlEngine` (`src/sql/streaming_engine.rs`), `VectorizedDataStreamExecutor` (`src/columnar/api_bridge.rs`) + `ColumnarStreamEngine` (`src/columnar/streaming_engine.rs`), `LiveCluster` (`src/cluster/live_cluster.rs`) e `ParserFuzzSuite` (`src/testkit/fuzz_parsers.rs`).
- **Interoperabilidade, Verificação & Deploy:** Especificações TLA+ (`specs/*.tla`), C11/C++17 ABI (`src/ffi.rs`, `include/stream_engine.{h,hpp}`), SDKs Python/Go/TypeScript (`bindings/`), console web (`web/dashboard.html`) e deploy Kubernetes/Helm/Terraform/Prometheus/Grafana (`deploy/`, `Dockerfile`, `docker-compose.prod.yml`).
