//! Apache Iceberg REST catalog writer backed by the official Iceberg Rust SDK.

use std::collections::HashMap;

use arrow_array::RecordBatch as ArrowRecordBatch;
use iceberg::catalog::{Catalog, NamespaceIdent, TableCreation, TableIdent};
use iceberg::spec::DataFileFormat;
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg_catalog_rest::{RestCatalog, RestCatalogConfig};
use parquet::file::properties::WriterProperties;

use crate::error::{Result, StreamError};

fn iceberg_error(error: impl std::fmt::Display) -> StreamError {
    StreamError::Execution(format!("Iceberg: {error}"))
}

/// Async writer for interoperable Iceberg tables managed by a REST catalog.
///
/// The catalog and table's configured `FileIO` determine authentication and
/// storage. No credentials are logged or embedded by this adapter.
pub struct IcebergRestSink {
    catalog: RestCatalog,
}

impl IcebergRestSink {
    /// Connects to an Iceberg REST catalog using its URI and warehouse.
    pub fn connect(uri: impl Into<String>, warehouse: impl Into<String>) -> Result<Self> {
        Self::connect_with_properties(uri, warehouse, HashMap::new())
    }

    /// Connects with additional REST catalog properties, for example
    /// authentication settings provided by the caller's secret manager.
    pub fn connect_with_properties(
        uri: impl Into<String>,
        warehouse: impl Into<String>,
        properties: HashMap<String, String>,
    ) -> Result<Self> {
        let config = RestCatalogConfig::builder()
            .uri(uri.into())
            .warehouse(warehouse.into())
            .props(properties)
            .build()
            .map_err(iceberg_error)?;
        Ok(Self::from_config(config))
    }

    /// Creates a sink from a fully configured REST catalog, including custom
    /// authentication and HTTP client settings.
    pub fn from_config(config: RestCatalogConfig) -> Self {
        Self {
            catalog: RestCatalog::new(config),
        }
    }

    /// Creates a table in an existing namespace.
    pub async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        creation: TableCreation,
    ) -> Result<Table> {
        self.catalog
            .create_table(namespace, creation)
            .await
            .map_err(iceberg_error)
    }

    /// Appends an Apache Arrow batch as Parquet data files and commits a real
    /// Iceberg snapshot through the REST catalog.
    pub async fn append_arrow_batch(
        &self,
        table_ident: &TableIdent,
        batch: ArrowRecordBatch,
    ) -> Result<Table> {
        if batch.num_rows() == 0 {
            return Err(StreamError::Execution(
                "cannot append an empty Arrow batch to Iceberg".into(),
            ));
        }
        let table = self
            .catalog
            .load_table(table_ident)
            .await
            .map_err(iceberg_error)?;

        let location_generator =
            DefaultLocationGenerator::new(table.metadata().clone()).map_err(iceberg_error)?;
        let file_name_generator = DefaultFileNameGenerator::new(
            "stream-engine".to_string(),
            None,
            DataFileFormat::Parquet,
        );
        let parquet_writer = ParquetWriterBuilder::new(
            WriterProperties::default(),
            table.metadata().current_schema().clone(),
            table.file_io().clone(),
            location_generator,
            file_name_generator,
        );
        let writer_builder = DataFileWriterBuilder::new(parquet_writer, None, 0);
        let mut writer = writer_builder.build().await.map_err(iceberg_error)?;
        writer.write(batch).await.map_err(iceberg_error)?;
        let data_files = writer.close().await.map_err(iceberg_error)?;

        if data_files.is_empty() {
            return Err(StreamError::Execution(
                "Iceberg writer produced no data files for a non-empty append".into(),
            ));
        }

        let transaction = Transaction::new(&table);
        let transaction = transaction
            .fast_append()
            .add_data_files(data_files)
            .apply(transaction)
            .map_err(iceberg_error)?;
        transaction
            .commit(&self.catalog)
            .await
            .map_err(iceberg_error)
    }

    /// Converts the engine's primitive batch and appends it to an Iceberg table.
    pub async fn append_engine_batch(
        &self,
        table_ident: &TableIdent,
        batch: &crate::columnar::arrow_batch::RecordBatch,
    ) -> Result<Table> {
        let batch =
            crate::columnar::arrow_interop::to_arrow_record_batch(batch).map_err(iceberg_error)?;
        self.append_arrow_batch(table_ident, batch).await
    }

    /// Loads a table's current metadata from the catalog.
    pub async fn load_table(&self, table_ident: &TableIdent) -> Result<Table> {
        self.catalog
            .load_table(table_ident)
            .await
            .map_err(iceberg_error)
    }
}

impl IcebergRestSink {
    /// Converts engine [`crate::types::WindowResult`] items to Apache Arrow and appends them
    /// as a committed Iceberg v2 snapshot through the REST catalog.
    pub async fn append_window_results(
        &self,
        table_ident: &TableIdent,
        results: &[crate::types::WindowResult<String, i64>],
    ) -> Result<Table> {
        let batch = crate::columnar::arrow_interop::window_results_to_arrow(results)
            .map_err(|e| StreamError::Execution(format!("Arrow conversion failed: {e}")))?;
        self.append_arrow_batch(table_ident, batch).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn empty_batches_are_rejected_before_catalog_access() {
        let config = RestCatalogConfig::builder()
            .uri("http://localhost:8181")
            .warehouse("file:///tmp/iceberg-warehouse")
            .props(HashMap::new())
            .build()
            .unwrap();
        let sink = IcebergRestSink::from_config(config);
        let batch = ArrowRecordBatch::new_empty(Arc::new(arrow_schema::Schema::empty()));
        let ident = TableIdent::from_strs(["ns", "table"]).unwrap();

        assert!(matches!(
            futures::executor::block_on(sink.append_arrow_batch(&ident, batch)),
            Err(StreamError::Execution(message)) if message.contains("empty Arrow batch")
        ));
    }
}
