use crate::error::{Result, StreamError};
use crate::sink::Sink;
use crate::types::WindowResult;
use postgres::types::Json;
use postgres::{Client, NoTls, Statement};
use serde::Serialize;

const CREATE_TABLE: &str = "
    CREATE TABLE IF NOT EXISTS stream_engine_window_results (
        pipeline_id TEXT NOT NULL,
        window_start BIGINT NOT NULL,
        window_end BIGINT NOT NULL,
        key JSONB NOT NULL,
        aggregate JSONB NOT NULL,
        source_partition BIGINT NOT NULL,
        source_offset BIGINT NOT NULL,
        PRIMARY KEY (
            pipeline_id,
            window_start,
            window_end,
            key,
            source_partition,
            source_offset
        )
    )
";

const INSERT_RESULT: &str = "
    INSERT INTO stream_engine_window_results (
        pipeline_id,
        window_start,
        window_end,
        key,
        aggregate,
        source_partition,
        source_offset
    )
    VALUES ($1, $2, $3, $4, $5, $6, $7)
    ON CONFLICT (
        pipeline_id,
        window_start,
        window_end,
        key,
        source_partition,
        source_offset
    ) DO NOTHING
";

/// Blocking PostgreSQL sink with replay-safe window-result inserts.
///
/// The connection string should be loaded from a secret store or environment
/// variable by the caller and must never be logged.
pub struct PostgresWindowSink {
    client: Client,
    insert: Statement,
    pipeline_id: String,
}

impl PostgresWindowSink {
    /// Connects to PostgreSQL, creates the shared results table if needed, and
    /// prepares the idempotent insert statement.
    pub fn connect(connection_string: &str, pipeline_id: impl Into<String>) -> Result<Self> {
        let pipeline_id = pipeline_id.into();
        validate_pipeline_id(&pipeline_id)?;
        let client = Client::connect(connection_string, NoTls)
            .map_err(|error| postgres_error("connection failed", error))?;
        Self::from_client(client, pipeline_id)
    }

    /// Builds the sink from an existing client, allowing callers to configure
    /// TLS and authentication using their preferred PostgreSQL connector.
    pub fn from_client(mut client: Client, pipeline_id: impl Into<String>) -> Result<Self> {
        let pipeline_id = pipeline_id.into();
        validate_pipeline_id(&pipeline_id)?;
        client
            .batch_execute(CREATE_TABLE)
            .map_err(|error| postgres_error("table initialization failed", error))?;
        let insert = client
            .prepare(INSERT_RESULT)
            .map_err(|error| postgres_error("statement preparation failed", error))?;

        Ok(Self {
            client,
            insert,
            pipeline_id,
        })
    }

    /// Connects with bounded exponential backoff retries for transient startup failures.
    pub fn connect_with_retry(
        connection_string: &str,
        pipeline_id: impl Into<String>,
        max_attempts: usize,
        initial_backoff: std::time::Duration,
    ) -> Result<Self> {
        let pipeline_id = pipeline_id.into();
        validate_pipeline_id(&pipeline_id)?;
        let attempts = max_attempts.max(1);
        let mut backoff = initial_backoff.max(std::time::Duration::from_millis(10));
        let mut last_err = None;
        for attempt in 0..attempts {
            match Self::connect(connection_string, pipeline_id.clone()) {
                Ok(sink) => return Ok(sink),
                Err(err) => {
                    last_err = Some(err);
                    if attempt + 1 < attempts {
                        std::thread::sleep(backoff);
                        backoff = backoff.saturating_mul(2);
                    }
                }
            }
        }
        Err(last_err.unwrap_or_else(|| StreamError::Execution("PostgreSQL connection failed".into())))
    }

    /// Inserts a batch of window results atomically inside a single PostgreSQL transaction
    /// using the idempotent `ON CONFLICT DO NOTHING` prepared statement.
    pub fn invoke_batch<K, A>(&mut self, results: &[WindowResult<K, A>]) -> Result<usize>
    where
        K: Serialize + Sync,
        A: Serialize + Sync,
    {
        if results.is_empty() {
            return Ok(0);
        }
        let mut txn = self
            .client
            .transaction()
            .map_err(|error| postgres_error("transaction begin failed", error))?;
        let mut inserted = 0usize;
        for result in results {
            let partition = i64::from(result.max_offset.partition);
            let offset = i64::try_from(result.max_offset.offset)
                .map_err(|_| StreamError::Offset("PostgreSQL offset exceeds BIGINT".into()))?;
            let key = Json(serde_json::to_value(&result.key)?);
            let aggregate = Json(serde_json::to_value(&result.aggregate)?);
            let rows = txn
                .execute(
                    &self.insert,
                    &[
                        &self.pipeline_id,
                        &result.window_start,
                        &result.window_end,
                        &key,
                        &aggregate,
                        &partition,
                        &offset,
                    ],
                )
                .map_err(|error| postgres_error("batch insert failed", error))?;
            inserted += usize::try_from(rows).unwrap_or(0);
        }
        txn.commit()
            .map_err(|error| postgres_error("transaction commit failed", error))?;
        Ok(inserted)
    }

    /// The stable pipeline identifier used to partition rows in the shared table.
    pub fn pipeline_id(&self) -> &str {
        &self.pipeline_id
    }
}

impl<K, A> Sink<K, A> for PostgresWindowSink
where
    K: Serialize + Sync,
    A: Serialize + Sync,
{
    fn invoke(&mut self, result: &WindowResult<K, A>) -> Result<()> {
        let partition = i64::from(result.max_offset.partition);
        let offset = i64::try_from(result.max_offset.offset)
            .map_err(|_| StreamError::Offset("PostgreSQL offset exceeds BIGINT".into()))?;
        let key = Json(serde_json::to_value(&result.key)?);
        let aggregate = Json(serde_json::to_value(&result.aggregate)?);

        self.client
            .execute(
                &self.insert,
                &[
                    &self.pipeline_id,
                    &result.window_start,
                    &result.window_end,
                    &key,
                    &aggregate,
                    &partition,
                    &offset,
                ],
            )
            .map_err(|error| postgres_error("window result insert failed", error))?;
        Ok(())
    }

    fn name(&self) -> &str {
        "postgres-window-sink"
    }
}

fn validate_pipeline_id(pipeline_id: &str) -> Result<()> {
    if pipeline_id.trim().is_empty() || pipeline_id.len() > 128 {
        return Err(StreamError::Config(
            "PostgreSQL pipeline_id must contain 1..=128 bytes".into(),
        ));
    }
    Ok(())
}

fn postgres_error(operation: &str, error: postgres::Error) -> StreamError {
    StreamError::Execution(format!("PostgreSQL {operation}: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalid_pipeline_id_is_rejected_before_connection() {
        assert!(matches!(
            PostgresWindowSink::connect("", " "),
            Err(StreamError::Config(_))
        ));
    }

    #[test]
    fn pipeline_id_length_is_bounded() {
        assert!(matches!(
            validate_pipeline_id(&"x".repeat(129)),
            Err(StreamError::Config(_))
        ));
        assert!(validate_pipeline_id(&"x".repeat(128)).is_ok());
    }
}
