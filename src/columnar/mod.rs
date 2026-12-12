//! Execução vetorizada e gerenciamento de memória. `arrow_batch` é o formato
//! interno; `arrow_interop` (feature `arrow-columnar`) fornece Arrow IPC/Parquet.

pub mod abi;
pub mod arrow_batch;
#[cfg(feature = "arrow-columnar")]
pub mod arrow_interop;
pub mod dictionary_encoding;
pub mod executor;
pub mod external_sort;
pub mod hash_aggregation;
pub mod memory_arena;
pub mod simd_kernels;
pub mod vectorized_join;

pub use abi::{
    export_column_to_arrow_c_abi, export_field_to_arrow_c_abi, export_record_batch_to_arrow_c_abi,
    import_record_batch_from_arrow_c_abi, ArrowArrayFFI, ArrowSchemaFFI,
    BatchAccumulatorColumnarOperator, ColumnarOperator, FilterColumnarOperator,
    LateDataDropperColumnarOperator, PassThroughColumnarOperator, ProjectColumnarOperator,
    RecordBatch, Schema, SchemaRef, StreamBatch,
};
pub use executor::{VectorizedExecutionStats, VectorizedPipeline};

pub mod api_bridge;
pub mod streaming_engine;
