//! Orquestração de pipelines (`Pipeline`, `DataflowEngine`, `StreamRuntime`) e pontes de domínio.

mod builder;
pub mod channel;
pub mod dataflow;
pub mod extensions;
pub mod graph;
pub mod platform;
mod process;
mod runner;
pub mod runtime;
mod union_connect;

pub use builder::{LateEvent, Pipeline, PipelineConfig, RunStats, WindowKind};
pub use channel::{BoundedChannel, BoundedReceiver, BoundedSender, ChannelMetrics};
pub use dataflow::{DataflowConfig, DataflowEngine, DataflowReport, WorkerMetrics, WorkerStateMode};
pub use extensions::{
    build_authenticated_control_router, execute_parallel_tumbling, execute_sql_over_ndjson,
    json_object_to_sql_row, render_engine_openmetrics, run_jobspec_file, run_jobspec_toml,
    sql_row_to_json, AuditLedgerInterceptor, DataQualityInterceptor, InterceptedSource,
    PiiMaskingInterceptor, RecordInterceptor, UdfFilterInterceptor, EMBEDDED_DASHBOARD_HTML,
};
pub use graph::{EdgeDescriptor, ExecutionGraph, NodeDescriptor, NodeKind};
pub use platform::{
    CrdtPartitionMerger, DebeziumCdcBridge, GeofenceStreamProcessor, MvccStateBackend,
    StatsSummary, StreamingStatsMonitor, TimeSeriesChangeDetector, TopicRouterSink,
    TrendingTextMonitor, VectorKnnEnricher,
};
pub use process::{CommitMode, ProcessPipeline, ProcessPipelineConfig, ProcessRunStats};
pub use runner::{
    checkpoint_window, execute_streaming_sql_query, restore_latest,
    run_distributed_cluster_simulation, run_enterprise_lakehouse_pipeline, run_word_count_pipeline,
    ClusterSimulationReport, EnterprisePipelineReport, PipelineStats, SqlStreamingReport,
};
pub use runtime::{ControlPlaneHandle, RuntimeConfig, RuntimeReport, StateBackendMode, StreamRuntime};
pub use union_connect::{
    run_pipeline_union_collect, StreamingUnionSource, UnionMode, UnionPipelineOutcome,
    VecElementSource,
};
