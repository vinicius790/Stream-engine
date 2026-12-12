//! # Stream Engine v15.0 (`stream_engine`)
//!
//! Plataforma industrial de processamento de streams em event-time e Lakehouse analítico em Rust,
//! organizada em **8 camadas arquiteturais coesas**:
//!
//! 1. **Núcleo Event-Time & Janelas (`types`, `watermark`, `late`, `operator`):**
//!    registros, offsets monotônicos, watermarks heurísticos e explícitos, roteamento de atrasos
//!    (*side output*), janelas Tumbling, Sliding, Session, Count, Two-Stacks SABA $O(1)$
//!    ([`SabaSlidingWindow`]), janelas persistentes ([`BackedTumblingWindow`],
//!    [`BackedSlidingWindow`], [`BackedSessionWindow`]), `KeyedProcessFunction` + timers,
//!    `IntervalJoin`, `WindowedCoGroup`, `AsyncIo`, `CepOperator` e `MatchRecognizeOperator`.
//! 2. **Pipelines & Orquestração (`pipeline`, `api`, `jobspec`, `incremental`):**
//!    `Pipeline` single-node, `DataflowEngine` multi-thread particionado por key-groups,
//!    `StreamRuntime` unificado, API fluente `Environment`/`DataStream`/`KeyedStream`,
//!    DAGs declarativos TOML (`jobspec`) e computação incremental via Z-sets (`incremental`).
//! 3. **Armazenamento Durável & Checkpoints (`state`, `checkpoint`, `offset`, `objstore`, `mvcc`, `compression`):**
//!    `KeyedState`, WAL v1 (`DurableKeyedState`), LSM-Tree em disco `SST2` com compressão LZ77
//!    (`DiskLsmStateBackend`), `ChangelogStateBackend`, isolamento por snapshot (`MvccStateBackend`),
//!    checkpoints coordenados `chk-<id>.json`, checkpoints não alinhados (`UnalignedCheckpointCoordinator`),
//!    checkpoints incrementais CAS (`IncrementalCheckpointStore`) e `SavepointV2` com rescale elástico.
//! 4. **Formato Colunar & Execução Vetorizada SIMD (`columnar`, `format`):**
//!    formato colunar `SEF1` com *predicate pushdown*, `RecordBatch`, kernels SIMD
//!    (`simd_kernels`), [`VectorizedDataStreamExecutor`], [`ColumnarStreamEngine`],
//!    [`SefWindowSink`] e Apache Arrow C Data ABI (`ArrowSchemaFFI` / `ArrowArrayFFI`).
//! 5. **Streaming SQL Baseado em Custo (`sql`):**
//!    lexer/parser AST, planejador lógico e físico CBO (`PhysicalPlanner`), estatísticas de catálogo
//!    `SEF1` ([`SefCatalogStatsBridge`]), Window TVFs, janelas `OVER` e motor contínuo
//!    ([`ContinuousSqlEngine`]) com emissão incremental de changelog.
//! 6. **Cluster Distribuído & Runtime (`cluster`, `runtime`, `codec`, `resilience`, `router`):**
//!    consenso Raft, SWIM gossip + $\Phi$-Accrual, `JobManager`, `TaskManager`, `SplitEnumerator`
//!    FLIP-27, cluster TCP real ([`LiveCluster`]) com framing binário `SEWF`, controle de fluxo por
//!    créditos, alinhamento de watermarks, migração multi-hop de savepoints e pub/sub por tópicos.
//! 7. **Segurança Zero-Trust, Inteligência & Domínios (`security`, `analytics`, `feature_store`, `vector`, `geo`, `timeseries`, `text`, `stats`, `crdt`, `adaptive`, `alerting`):**
//!    RBAC/ABAC/RLS, envelope crypto ChaCha20+SipHash, cotas DRR, firewall de qualidade de dados,
//!    mascaramento PII, ledger Merkle, SGD+ADWIN, Holt-Winters, KMeans, grafos, Matrix Profile,
//!    HNSW kNN, Feature Store *point-in-time*, Geo, séries temporais, TF-IDF/MinHash/SimHash,
//!    quantis online, CRDTs e controle adaptativo PID.
//! 8. **Plataforma Unificada, Plano de Controle, FFI & Verificação (`platform`, `rest`, `queryable`, `telemetry`, `ffi`, `sim`, `verify`, `testkit`):**
//!    orquestrador mestre [`StreamPlatform`], console web + API REST autenticada, estado consultável,
//!    observabilidade SRE/SLO/HDR/flamegraphs, C11/C++17 ABI (`ffi`), model checking BFS (`verify`),
//!    simulação determinística (`sim`) e fuzzing de parsers ([`ParserFuzzSuite`]).

#![allow(clippy::module_inception)]

// --- Camada 1: Núcleo Event-Time, Operadores & Janelas ---
pub mod late;
pub mod operator;
pub mod types;
pub mod watermark;

// --- Camada 2: Pipelines, API Fluente, JobSpec & Computação Incremental ---
pub mod api;
pub mod incremental;
pub mod jobspec;
pub mod pipeline;

// --- Camada 3: Armazenamento Durável, Checkpoints, MVCC, ObjectStore & Compressão ---
pub mod checkpoint;
pub mod compression;
pub(crate) mod fs_support;
pub mod mvcc;
pub mod objstore;
pub mod offset;
pub mod state;

// --- Camada 4: Formato Colunar SEF1 & Execução Vetorizada SIMD ---
pub mod columnar;
pub mod format;

// --- Camada 5: Streaming SQL Baseado em Custo (CBO) ---
pub mod sql;

// --- Camada 6: Cluster Distribuído, Runtime, Codec, Resiliência & Roteamento ---
pub mod cluster;
pub mod codec;
pub mod resilience;
pub mod router;
pub mod runtime;

// --- Camada 7: Segurança Zero-Trust, Inteligência Online & Domínios Especializados ---
pub mod adaptive;
pub mod alerting;
pub mod analytics;
pub mod crdt;
pub mod feature_store;
pub mod geo;
pub mod security;
pub mod stats;
pub mod text;
pub mod timeseries;
pub mod vector;

// --- Camada 8: Plataforma Unificada, Plano de Controle, Conectores, FFI & Verificação ---
pub mod config;
pub mod connector;
pub mod error;
pub mod ffi;
pub mod metrics;
pub mod platform;
pub mod queryable;
pub mod rest;
pub mod sim;
pub mod sink;
pub mod source;
pub mod telemetry;
pub mod testkit;
pub mod verify;

// --- Re-exports Canônicos da Raiz ---
pub use checkpoint::{
    latest_valid_snapshot, read_snapshot, restore_offsets, restore_window_state, write_snapshot,
    CheckpointBarrier, CheckpointCoordinator, CheckpointSnapshot, WindowStateSnapshot,
};
pub use cluster::live_cluster::{LiveCluster, LiveClusterReport, LiveWorkerNode};
pub use columnar::api_bridge::{VectorizedApiBatchReport, VectorizedDataStreamExecutor};
pub use columnar::streaming_engine::{ColumnarEngineStats, ColumnarStreamEngine, SefWindowSink};
pub use config::FileConfig;
pub use error::{EngineResult, Result, StreamEngineError, StreamError};
pub use metrics::{Metrics, MetricsSnapshot};
pub use offset::OffsetStore;
pub use operator::{
    filter, fold_by_key, key_by, map, reduce_by_key, rolling_reduce, route_late,
    route_late_bounded, AggregateFn, BackedSessionWindow, BackedSlidingWindow,
    BackedTumblingWindow, LatePolicy, Lateness, MinMax, RunningStats, SabaSlidingWindow,
    SideOutputResult, TumblingWindow, TwoStacksQueue, TwoStacksWindowAccumulator, ValueAsI64,
    WindowAcc,
};
pub use pipeline::{
    run_word_count_pipeline, BoundedChannel, BoundedReceiver, BoundedSender, ChannelMetrics,
    ControlPlaneHandle, CrdtPartitionMerger, DataflowConfig, DataflowEngine, DataflowReport,
    DebeziumCdcBridge, EdgeDescriptor, ExecutionGraph, GeofenceStreamProcessor, LateEvent,
    MvccStateBackend, NodeDescriptor, NodeKind, Pipeline, PipelineConfig, PipelineStats, RunStats,
    RuntimeConfig, RuntimeReport, StateBackendMode, StatsSummary, StreamRuntime,
    StreamingStatsMonitor, TimeSeriesChangeDetector, TopicRouterSink, TrendingTextMonitor,
    VectorKnnEnricher, WorkerMetrics, WorkerStateMode,
};
pub use platform::{
    DistributedTelemetryMesh, GovernedRecordOutcome, HybridLakehousePipeline, MlInferenceReport,
    PlatformHealthReport, RealtimeIntelligenceHub, StreamPlatform, ZeroTrustGovernancePlane,
};
pub use runtime::unaligned_checkpoint::{
    InFlightRecord, UnalignedCheckpointCoordinator, UnalignedCheckpointSnapshot,
};
#[cfg(feature = "postgres")]
pub use sink::PostgresWindowSink;
pub use sink::{FileSink, FnSink, MemorySink, PrintFormat, PrintSink, Sink};
pub use source::{
    drain_records, FileSource, InMemoryTopic, MemorySource, SocketSource, Source, TopicMessage,
};
pub use sql::sef_catalog::SefCatalogStatsBridge;
pub use sql::streaming_engine::{ContinuousSqlEngine, ExplainAnalyzeReport};
pub use state::{
    open_disk_lsm_state_backend, open_file_state_backend, open_lsm_state_backend,
    open_persistent_lsm_state_backend, BlockCompression, BlockLruCache, ChangelogBackendStats,
    ChangelogStateBackend, CompactionStats, DiskLsmConfig, DiskLsmManifest, DiskLsmStateBackend,
    DiskLsmStats, DurableKeyedState, FileStateBackend, FsStateBackend, IncrementalCheckpointStore,
    IncrementalSaveReport, KeyGroupStateEntry, KeyedState, LruValueCache, LsmStateBackend,
    MemoryStateBackend, OwnedStateBackend, RecoveryPolicy, RecoveryStats, SavepointV2,
    SstBloomFilter, StateBackend, StateChangelogEntry, StateMutationOp, ValueState,
};
pub use testkit::{ParserFuzzReport, ParserFuzzSuite};
pub use types::{Offset, Record, StreamElement, WindowResult};
pub use watermark::{EventTimeliness, WatermarkTracker, WATERMARK_END};
