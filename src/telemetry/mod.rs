//! Observabilidade avançada: exportador Prometheus/OpenMetrics, histogramas de latência, linhagem de dados, flamegraph profiler, amostrador de backpressure, inspetor de checkpoints e monitor de SLO.

pub mod backpressure_sampler;
pub mod checkpoint_inspector;
pub mod exporter;
pub mod lineage_profiler;
pub mod slo_monitor;

pub use exporter::*;
pub use lineage_profiler::*;
