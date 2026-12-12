//! Interoperability with the official Apache Arrow IPC and Parquet crates.

use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch as ArrowRecordBatch,
    StringArray,
};
use arrow_ipc::{reader::StreamReader, writer::StreamWriter};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use parquet::arrow::{arrow_reader::ParquetRecordBatchReaderBuilder, ArrowWriter};

use super::arrow_batch::RecordBatch;
use super::arrow_batch::{concat_batches, BatchError, ColumnArray, ColumnType, FieldSpec};

fn ipc_error(error: impl std::fmt::Display) -> BatchError {
    BatchError::IpcError(error.to_string())
}

/// Converts the engine's supported primitive batch into an Apache Arrow batch.
pub fn to_arrow_record_batch(batch: &RecordBatch) -> Result<ArrowRecordBatch, BatchError> {
    let fields = batch
        .schema()
        .iter()
        .map(|field| {
            let data_type = match field.data_type {
                ColumnType::Int64 => DataType::Int64,
                ColumnType::Float64 => DataType::Float64,
                ColumnType::Bool => DataType::Boolean,
                ColumnType::Utf8 => DataType::Utf8,
            };
            Field::new(field.name.as_str(), data_type, field.nullable)
        })
        .collect();

    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns());
    for (field, column) in batch.schema().iter().zip(batch.columns()) {
        let array: ArrayRef = match column {
            ColumnArray::Int64 { values, validity } => Arc::new(Int64Array::from(
                values
                    .iter()
                    .enumerate()
                    .map(|(index, value)| validity.is_valid(index).then_some(*value))
                    .collect::<Vec<_>>(),
            )),
            ColumnArray::Float64 { values, validity } => Arc::new(Float64Array::from(
                values
                    .iter()
                    .enumerate()
                    .map(|(index, value)| validity.is_valid(index).then_some(*value))
                    .collect::<Vec<_>>(),
            )),
            ColumnArray::Bool { values, validity } => Arc::new(BooleanArray::from(
                values
                    .iter()
                    .enumerate()
                    .map(|(index, value)| validity.is_valid(index).then_some(*value))
                    .collect::<Vec<_>>(),
            )),
            ColumnArray::Utf8 {
                offsets,
                data,
                validity,
            } => {
                if offsets.len() != validity.len().saturating_add(1) {
                    return Err(ipc_error(format!(
                        "UTF-8 offsets for '{}' do not match its row count",
                        field.name
                    )));
                }
                let mut values = Vec::with_capacity(validity.len());
                for index in 0..validity.len() {
                    let start = usize::try_from(offsets[index]).map_err(ipc_error)?;
                    let end = usize::try_from(offsets[index + 1]).map_err(ipc_error)?;
                    if start > end || end > data.len() {
                        return Err(ipc_error(format!(
                            "invalid UTF-8 offsets in column '{}'",
                            field.name
                        )));
                    }
                    let value = if validity.is_valid(index) {
                        Some(std::str::from_utf8(&data[start..end]).map_err(ipc_error)?)
                    } else {
                        None
                    };
                    values.push(value);
                }
                Arc::new(StringArray::from(values))
            }
        };
        arrays.push(array);
    }

    ArrowRecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), arrays).map_err(ipc_error)
}

/// Converts a supported Apache Arrow primitive batch into an engine batch.
pub fn from_arrow_record_batch(batch: &ArrowRecordBatch) -> Result<RecordBatch, BatchError> {
    let mut fields = Vec::with_capacity(batch.num_columns());
    let mut columns = Vec::with_capacity(batch.num_columns());

    for (field, array) in batch.schema().fields().iter().zip(batch.columns()) {
        let field_type = match field.data_type() {
            DataType::Int64 => ColumnType::Int64,
            DataType::Float64 => ColumnType::Float64,
            DataType::Boolean => ColumnType::Bool,
            DataType::Utf8 => ColumnType::Utf8,
            other => {
                return Err(ipc_error(format!(
                    "unsupported Arrow type {other:?} for field '{}'",
                    field.name()
                )));
            }
        };

        let column = match field_type {
            ColumnType::Int64 => {
                let array = array
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or_else(|| ipc_error("Arrow Int64 array has an unexpected layout"))?;
                ColumnArray::from_opt_i64(
                    &(0..array.len())
                        .map(|row| (!array.is_null(row)).then(|| array.value(row)))
                        .collect::<Vec<_>>(),
                )
            }
            ColumnType::Float64 => {
                let array = array
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .ok_or_else(|| ipc_error("Arrow Float64 array has an unexpected layout"))?;
                ColumnArray::from_opt_f64(
                    &(0..array.len())
                        .map(|row| (!array.is_null(row)).then(|| array.value(row)))
                        .collect::<Vec<_>>(),
                )
            }
            ColumnType::Bool => {
                let array = array
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .ok_or_else(|| ipc_error("Arrow Boolean array has an unexpected layout"))?;
                ColumnArray::from_opt_bool(
                    &(0..array.len())
                        .map(|row| (!array.is_null(row)).then(|| array.value(row)))
                        .collect::<Vec<_>>(),
                )
            }
            ColumnType::Utf8 => {
                let array = array
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| ipc_error("Arrow UTF-8 array has an unexpected layout"))?;
                ColumnArray::from_opt_utf8(
                    &(0..array.len())
                        .map(|row| (!array.is_null(row)).then(|| array.value(row)))
                        .collect::<Vec<_>>(),
                )
            }
        };

        fields.push(FieldSpec::new(
            field.name(),
            field_type,
            field.is_nullable(),
        ));
        columns.push(column);
    }

    RecordBatch::try_new(fields, columns)
}

/// Encodes one engine batch as a standards-compliant Arrow IPC stream.
pub fn to_arrow_ipc_bytes(batch: &RecordBatch) -> Result<Vec<u8>, BatchError> {
    let batch = to_arrow_record_batch(batch)?;
    let mut bytes = Vec::new();
    {
        let mut writer =
            StreamWriter::try_new(&mut bytes, batch.schema().as_ref()).map_err(ipc_error)?;
        writer.write(&batch).map_err(ipc_error)?;
        writer.finish().map_err(ipc_error)?;
    }
    Ok(bytes)
}

/// Decodes all record batches in an Arrow IPC stream and concatenates them.
pub fn from_arrow_ipc_bytes(bytes: &[u8]) -> Result<RecordBatch, BatchError> {
    let cursor = std::io::Cursor::new(bytes);
    let reader = StreamReader::try_new(cursor, None).map_err(ipc_error)?;
    let empty_batch = ArrowRecordBatch::new_empty(reader.schema());
    let batches = reader
        .map(|batch| {
            batch
                .map_err(ipc_error)
                .and_then(|b| from_arrow_record_batch(&b))
        })
        .collect::<Result<Vec<_>, _>>()?;
    if batches.is_empty() {
        return from_arrow_record_batch(&empty_batch);
    }
    let refs = batches.iter().collect::<Vec<_>>();
    concat_batches(&refs)
}

/// Writes a standards-compliant Parquet file from an engine batch.
pub fn write_parquet(path: impl AsRef<Path>, batch: &RecordBatch) -> Result<(), BatchError> {
    let batch = to_arrow_record_batch(batch)?;
    let file = File::create(path).map_err(ipc_error)?;
    let mut writer = ArrowWriter::try_new(file, batch.schema(), None).map_err(ipc_error)?;
    writer.write(&batch).map_err(ipc_error)?;
    writer.close().map_err(ipc_error)?;
    Ok(())
}

/// Reads every record batch in a Parquet file into engine batches.
pub fn read_parquet_batches(path: impl AsRef<Path>) -> Result<Vec<RecordBatch>, BatchError> {
    let file = File::open(path).map_err(ipc_error)?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(ipc_error)?
        .build()
        .map_err(ipc_error)?;
    reader
        .map(|batch| {
            batch
                .map_err(ipc_error)
                .and_then(|b| from_arrow_record_batch(&b))
        })
        .collect()
}


/// Converts engine [`crate::types::WindowResult`] rows (`String` key, `i64` aggregate)
/// directly into an official Apache Arrow [`ArrowRecordBatch`].
pub fn window_results_to_arrow(
    results: &[crate::types::WindowResult<String, i64>],
) -> Result<ArrowRecordBatch, BatchError> {
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("key", DataType::Utf8, false),
        Field::new("window_start", DataType::Int64, false),
        Field::new("window_end", DataType::Int64, false),
        Field::new("aggregate", DataType::Int64, false),
        Field::new("source_partition", DataType::Int64, false),
        Field::new("source_offset", DataType::Int64, false),
    ]));
    let keys: Vec<&str> = results.iter().map(|r| r.key.as_str()).collect();
    let starts: Vec<i64> = results.iter().map(|r| r.window_start).collect();
    let ends: Vec<i64> = results.iter().map(|r| r.window_end).collect();
    let aggs: Vec<i64> = results.iter().map(|r| r.aggregate).collect();
    let parts: Vec<i64> = results.iter().map(|r| i64::from(r.max_offset.partition)).collect();
    let offs: Vec<i64> = results
        .iter()
        .map(|r| i64::try_from(r.max_offset.offset).unwrap_or(i64::MAX))
        .collect();

    ArrowRecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(keys)) as ArrayRef,
            Arc::new(Int64Array::from(starts)) as ArrayRef,
            Arc::new(Int64Array::from(ends)) as ArrayRef,
            Arc::new(Int64Array::from(aggs)) as ArrayRef,
            Arc::new(Int64Array::from(parts)) as ArrayRef,
            Arc::new(Int64Array::from(offs)) as ArrayRef,
        ],
    )
    .map_err(ipc_error)
}

/// Writes engine [`crate::types::WindowResult`] items directly to a Parquet file.
pub fn write_window_results_parquet(
    path: impl AsRef<Path>,
    results: &[crate::types::WindowResult<String, i64>],
) -> Result<(), BatchError> {
    let arrow_batch = window_results_to_arrow(results)?;
    let file = File::create(path).map_err(ipc_error)?;
    let mut writer = ArrowWriter::try_new(file, arrow_batch.schema(), None).map_err(ipc_error)?;
    writer.write(&arrow_batch).map_err(ipc_error)?;
    writer.close().map_err(ipc_error)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_ipc::reader::StreamReader;
    use std::io::Cursor;

    fn sample_batch() -> RecordBatch {
        RecordBatch::try_new(
            vec![
                FieldSpec::new("id", ColumnType::Int64, true),
                FieldSpec::new("name", ColumnType::Utf8, true),
                FieldSpec::new("active", ColumnType::Bool, false),
            ],
            vec![
                ColumnArray::from_opt_i64(&[Some(7), None]),
                ColumnArray::from_opt_utf8(&[Some("Ana"), Some("João")]),
                ColumnArray::from_bool(&[true, false]),
            ],
        )
        .unwrap()
    }

    #[test]
    fn ipc_stream_is_readable_by_apache_arrow() {
        let expected = sample_batch();
        let bytes = to_arrow_ipc_bytes(&expected).unwrap();
        let mut reader = StreamReader::try_new(Cursor::new(bytes), None).unwrap();
        let actual = from_arrow_record_batch(&reader.next().unwrap().unwrap()).unwrap();
        assert_eq!(actual, expected);
        assert!(reader.next().is_none());
    }

    #[test]
    fn empty_ipc_stream_preserves_its_schema() {
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            DataType::Int64,
            true,
        )]));
        let mut bytes = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut bytes, schema.as_ref()).unwrap();
            writer.finish().unwrap();
        }

        let actual = from_arrow_ipc_bytes(&bytes).unwrap();
        assert_eq!(actual.num_rows(), 0);
        assert_eq!(actual.schema()[0].name, "id");
    }

    #[test]
    fn parquet_roundtrip_preserves_nulls_and_values() {
        let expected = sample_batch();
        let file = tempfile::NamedTempFile::new().unwrap();
        write_parquet(file.path(), &expected).unwrap();

        let actual = read_parquet_batches(file.path()).unwrap();
        assert_eq!(actual, vec![expected]);
    }
}
