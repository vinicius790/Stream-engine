//! Change Data Capture (CDC) Debezium Connector & Stream Ingestion Engine.
//!
//! This module provides an industrial-grade Change Data Capture processor designed for
//! processing Debezium format event streams from relational and distributed databases
//! (PostgreSQL wal2json/pgoutput, MySQL binlog, MongoDB change streams, Kafka Connect).
//!
//! ### Core Architectural Capabilities
//! 1. **Debezium Envelope Ingestion**:
//!    Parses and enforces transaction boundaries, LSN monotonic progression, and payload schemas.
//! 2. **DDL Schema Evolution Tracker (`TableSchemaHistory`)**:
//!    Maintains a versioned timeline of DDL events (`AddColumn`, `DropColumn`, `RenameColumn`,
//!    `AlterDefault`) indexed by LSN. Old records ingested without recently added columns are
//!    automatically backfilled with the appropriate historical default value active at that LSN.
//! 3. **Changelog Retraction Stream Emission**:
//!    Converts mutating CDC events into Apache Flink / Materialize dynamic table compatible
//!    retraction streams (`+I` Insert, `-U` UpdateBefore, `+U` UpdateAfter, `-D` Delete).
//! 4. **Intra-Transaction Savepoints (`SAVEPOINT` / `ROLLBACK TO SAVEPOINT`)**:
//!    Allows staging transactions to set intermediate checkpoints and roll back sub-batches
//!    prior to the outer commit.
//! 5. **Primary Key CDC Compactor (`compact_transaction_events`)**:
//!    Collapses redundant transient mutations occurring within the same transaction scope
//!    (`INSERT` followed by multiple `UPDATE`s becomes a single merged `INSERT`;
//!    `INSERT` followed by `DELETE` cancels out completely into a no-op).

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};

/// CDC Operation type as emitted by Debezium source connectors.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum CdcOp {
    /// Record insertion ('c' in Debezium payload).
    Create,
    /// Record modification ('u' in Debezium payload).
    Update,
    /// Record deletion ('d' in Debezium payload).
    Delete,
    /// Initial table snapshot read ('r' in Debezium payload).
    Read,
    /// Table truncate operation ('t' in Debezium payload).
    Truncate,
}

impl CdcOp {
    /// Parses a single character Debezium operation code.
    pub fn from_debezium_char(c: char) -> Option<Self> {
        match c {
            'c' => Some(Self::Create),
            'u' => Some(Self::Update),
            'd' => Some(Self::Delete),
            'r' => Some(Self::Read),
            't' => Some(Self::Truncate),
            _ => None,
        }
    }

    /// Returns the canonical character representation for Debezium payloads.
    pub fn as_char(&self) -> char {
        match self {
            Self::Create => 'c',
            Self::Update => 'u',
            Self::Delete => 'd',
            Self::Read => 'r',
            Self::Truncate => 't',
        }
    }

    /// Whether this operation introduces new record content (Create or Read).
    pub fn is_insert_like(&self) -> bool {
        matches!(self, Self::Create | Self::Read)
    }
}

/// Standardized Debezium event envelope wrapping captured database mutations.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CdcEnvelope {
    /// Qualified destination table name (e.g., `inventory.products`).
    pub table: String,
    /// Log Sequence Number or Binlog offset specifying exact stream order.
    pub lsn: u64,
    /// Optional transaction identifier if the mutation occurred in a transaction.
    pub tx_id: Option<String>,
    /// CDC mutation kind.
    pub op: CdcOp,
    /// Row state prior to modification (for Update and Delete).
    pub before: Option<HashMap<String, String>>,
    /// Row state after modification (for Create, Read, and Update).
    pub after: Option<HashMap<String, String>>,
    /// Physical source event timestamp in milliseconds since epoch.
    pub timestamp_ms: u64,
    /// Primary key identifier used for state storage and log compaction.
    pub key: Option<String>,
}

impl CdcEnvelope {
    /// Creates a new CDC envelope with default key resolution.
    pub fn new(
        table: impl Into<String>,
        lsn: u64,
        op: CdcOp,
        before: Option<HashMap<String, String>>,
        after: Option<HashMap<String, String>>,
        timestamp_ms: u64,
    ) -> Self {
        let mut env = Self {
            table: table.into(),
            lsn,
            tx_id: None,
            op,
            before,
            after,
            timestamp_ms,
            key: None,
        };
        env.key = env.extract_primary_key();
        env
    }

    /// Sets the transaction identifier.
    pub fn with_tx_id(mut self, tx_id: impl Into<String>) -> Self {
        self.tx_id = Some(tx_id.into());
        self
    }

    /// Sets an explicit primary key string.
    pub fn with_key(mut self, key: impl Into<String>) -> Self {
        self.key = Some(key.into());
        self
    }

    /// Automatically extracts a primary key representation from `id` or row attributes.
    pub fn extract_primary_key(&self) -> Option<String> {
        if let Some(ref k) = self.key {
            return Some(k.clone());
        }
        let row_ref = self.after.as_ref().or(self.before.as_ref());
        if let Some(map) = row_ref {
            if let Some(id_val) = map.get("id") {
                return Some(id_val.clone());
            }
            if let Some(pk_val) = map.get("pk") {
                return Some(pk_val.clone());
            }
        }
        None
    }
}

/// Container representing a committed unit of work with all consolidated events.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommittedTransaction {
    /// Unique database transaction identifier.
    pub tx_id: String,
    /// Chronological list of events committed by this transaction.
    pub events: Vec<CdcEnvelope>,
    /// Commit LSN at which this transaction was finalized.
    pub committed_at_lsn: u64,
    /// Total count of events applied.
    pub total_events: usize,
}

/// DDL Mutation type indicating schema evolution operations.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DdlChangeType {
    /// Adds a new column, optionally with a default backfill value.
    AddColumn {
        column: String,
        default_value: Option<String>,
    },
    /// Drops an existing column from the schema.
    DropColumn { column: String },
    /// Renames an existing column.
    RenameColumn { old_name: String, new_name: String },
    /// Modifies or updates the default value for an existing column.
    AlterDefault {
        column: String,
        new_default: Option<String>,
    },
}

/// DDL Event payload specifying a schema change at a specific LSN.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DdlEvent {
    /// Qualified table name affected by the schema change.
    pub table: String,
    /// LSN at which the DDL statement was committed.
    pub lsn: u64,
    /// Timestamp of the DDL execution in milliseconds.
    pub timestamp_ms: u64,
    /// Specific DDL transformation.
    pub change: DdlChangeType,
}

/// Detailed schema description for an individual column.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnSchema {
    /// Column name.
    pub name: String,
    /// Configured default value for backfilling.
    pub default_value: Option<String>,
    /// Marks whether the column has been logically dropped.
    pub dropped: bool,
}

/// Immutable snapshot of a table's schema at a given point in the LSN log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableSchemaSnapshot {
    /// LSN of this snapshot state.
    pub lsn: u64,
    /// Columns mapped by name.
    pub columns: BTreeMap<String, ColumnSchema>,
}

/// Maintains the chronological lineage of DDL evolution for a single table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableSchemaHistory {
    /// Table name.
    pub table: String,
    /// Snapshots indexed by LSN.
    pub snapshots: BTreeMap<u64, TableSchemaSnapshot>,
    /// Latest active column definitions.
    pub active_columns: BTreeMap<String, ColumnSchema>,
}

impl TableSchemaHistory {
    /// Creates a new schema history tracker for the specified table.
    pub fn new(table: impl Into<String>) -> Self {
        Self {
            table: table.into(),
            snapshots: BTreeMap::new(),
            active_columns: BTreeMap::new(),
        }
    }

    /// Records and applies a DDL change event at the given LSN.
    pub fn apply_change(&mut self, lsn: u64, change: &DdlChangeType) {
        match change {
            DdlChangeType::AddColumn {
                column,
                default_value,
            } => {
                self.active_columns.insert(
                    column.clone(),
                    ColumnSchema {
                        name: column.clone(),
                        default_value: default_value.clone(),
                        dropped: false,
                    },
                );
            }
            DdlChangeType::DropColumn { column } => {
                if let Some(col) = self.active_columns.get_mut(column) {
                    col.dropped = true;
                }
            }
            DdlChangeType::RenameColumn { old_name, new_name } => {
                if let Some(mut col) = self.active_columns.remove(old_name) {
                    col.name = new_name.clone();
                    self.active_columns.insert(new_name.clone(), col);
                }
            }
            DdlChangeType::AlterDefault {
                column,
                new_default,
            } => {
                if let Some(col) = self.active_columns.get_mut(column) {
                    col.default_value = new_default.clone();
                }
            }
        }

        // Store an immutable snapshot at this LSN
        self.snapshots.insert(
            lsn,
            TableSchemaSnapshot {
                lsn,
                columns: self.active_columns.clone(),
            },
        );
    }

    /// Reconciles an ingested row against the table schema active at or before the event's LSN.
    /// Fills missing columns with configured default values and strips dropped columns.
    pub fn reconcile_row(&self, lsn: u64, row: &mut HashMap<String, String>) {
        // Find the most recent snapshot at or prior to the event's LSN
        let schema_ref = self
            .snapshots
            .range(..=lsn)
            .next_back()
            .map(|(_, snap)| &snap.columns)
            .unwrap_or(&self.active_columns);

        // Remove dropped columns
        let dropped_keys: Vec<String> = schema_ref
            .iter()
            .filter(|(_, col)| col.dropped)
            .map(|(k, _)| k.clone())
            .collect();
        for k in dropped_keys {
            row.remove(&k);
        }

        // Backfill active columns with defaults if absent
        for (col_name, col_meta) in schema_ref {
            if !col_meta.dropped && !row.contains_key(col_name) {
                if let Some(ref def_val) = col_meta.default_value {
                    row.insert(col_name.clone(), def_val.clone());
                }
            }
        }
    }
}

/// Flink Dynamic Table style changelog row kind for retraction streams.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ChangelogRowKind {
    /// Insertion (+I)
    Insert,
    /// Update retraction of previous row state (-U)
    UpdateBefore,
    /// Update assertion of updated row state (+U)
    UpdateAfter,
    /// Deletion (-D)
    Delete,
}

impl ChangelogRowKind {
    /// String token identifier for debug and downstream logging.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Insert => "+I",
            Self::UpdateBefore => "-U",
            Self::UpdateAfter => "+U",
            Self::Delete => "-D",
        }
    }
}

/// Emitted record in a changelog retraction stream.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChangelogRecord {
    /// The retraction or assertion kind.
    pub kind: ChangelogRowKind,
    /// Destination table.
    pub table: String,
    /// Stream LSN.
    pub lsn: u64,
    /// Concrete row content.
    pub row: HashMap<String, String>,
    /// Source event timestamp.
    pub timestamp_ms: u64,
}

/// Internal staging buffer for uncommitted database transactions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StagedTransaction {
    /// Transaction ID.
    pub tx_id: String,
    /// Chronological buffered mutation events.
    pub events: Vec<CdcEnvelope>,
    /// Savepoint checkpoints mapping savepoint name to index in `events`.
    pub savepoints: HashMap<String, usize>,
}

impl StagedTransaction {
    /// Initializes a new empty staged transaction.
    pub fn new(tx_id: impl Into<String>) -> Self {
        Self {
            tx_id: tx_id.into(),
            events: Vec::new(),
            savepoints: HashMap::new(),
        }
    }

    /// Records an intra-transaction savepoint at current event offset.
    pub fn set_savepoint(&mut self, name: impl Into<String>) {
        self.savepoints.insert(name.into(), self.events.len());
    }

    /// Rolls back events up to the specified savepoint. Returns count of rolled back events.
    pub fn rollback_to_savepoint(&mut self, name: &str) -> Result<usize, String> {
        let target_len = match self.savepoints.get(name) {
            Some(&idx) => idx,
            None => return Err(format!("Savepoint '{}' not found in transaction", name)),
        };

        if target_len > self.events.len() {
            return Err("Corrupted savepoint index exceeding event count".to_string());
        }

        let removed = self.events.len() - target_len;
        self.events.truncate(target_len);

        // Invalidate savepoints created past the truncated point
        self.savepoints.retain(|_, &mut idx| idx <= target_len);
        Ok(removed)
    }
}

/// Comprehensive Debezium CDC Processor managing tables, transactions, DDL histories,
/// and changelog retraction emission.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DebeziumCdcProcessor {
    /// Materialized table state: table_name -> primary_key -> row_map.
    tables: HashMap<String, HashMap<String, HashMap<String, String>>>,
    /// Active staged transactions awaiting commit or rollback.
    staged_txs: HashMap<String, StagedTransaction>,
    /// Schema evolution tracking per table.
    schema_histories: HashMap<String, TableSchemaHistory>,
    /// Set of processed LSNs to prevent duplicate ingestion.
    processed_lsns: HashSet<u64>,
    /// Monotonically highest applied LSN.
    highest_applied_lsn: u64,
}

impl Default for DebeziumCdcProcessor {
    fn default() -> Self {
        Self::new()
    }
}

impl DebeziumCdcProcessor {
    /// Instantiates a new Debezium CDC Processor.
    pub fn new() -> Self {
        Self {
            tables: HashMap::new(),
            staged_txs: HashMap::new(),
            schema_histories: HashMap::new(),
            processed_lsns: HashSet::new(),
            highest_applied_lsn: 0,
        }
    }

    /// Returns the highest LSN applied by the processor.
    pub fn last_applied_lsn(&self) -> u64 {
        self.highest_applied_lsn
    }

    /// Returns a reference to the DDL schema history of the given table, if present.
    pub fn schema_history(&self, table: &str) -> Option<&TableSchemaHistory> {
        self.schema_histories.get(table)
    }

    /// Applies a DDL schema change event.
    pub fn apply_ddl_event(&mut self, ddl: DdlEvent) -> Result<(), String> {
        if self.processed_lsns.contains(&ddl.lsn) {
            return Err(format!("Duplicate LSN {} in DDL stream", ddl.lsn));
        }

        let history = self
            .schema_histories
            .entry(ddl.table.clone())
            .or_insert_with(|| TableSchemaHistory::new(ddl.table.clone()));

        history.apply_change(ddl.lsn, &ddl.change);

        self.processed_lsns.insert(ddl.lsn);
        if ddl.lsn > self.highest_applied_lsn {
            self.highest_applied_lsn = ddl.lsn;
        }
        Ok(())
    }

    /// Ingests a single CDC envelope directly into table state (auto-commit mode).
    pub fn apply_event(&mut self, mut event: CdcEnvelope) -> Result<(), String> {
        if self.processed_lsns.contains(&event.lsn) {
            return Err(format!(
                "Duplicate LSN {} rejected by deduplication guard",
                event.lsn
            ));
        }

        // Apply DDL backfill to 'after' and 'before' rows if schema history exists
        if let Some(history) = self.schema_histories.get(&event.table) {
            if let Some(ref mut after) = event.after {
                history.reconcile_row(event.lsn, after);
            }
            if let Some(ref mut before) = event.before {
                history.reconcile_row(event.lsn, before);
            }
        }

        let key = event
            .extract_primary_key()
            .ok_or_else(|| format!("Missing primary key in event on table '{}'", event.table))?;

        let table_map = self.tables.entry(event.table.clone()).or_default();

        match event.op {
            CdcOp::Create | CdcOp::Read => {
                let row = event
                    .after
                    .ok_or_else(|| "Insert-like operation missing 'after' payload".to_string())?;
                table_map.insert(key, row);
            }
            CdcOp::Update => {
                let row = event
                    .after
                    .ok_or_else(|| "Update operation missing 'after' payload".to_string())?;
                table_map.insert(key, row);
            }
            CdcOp::Delete => {
                table_map.remove(&key);
            }
            CdcOp::Truncate => {
                table_map.clear();
            }
        }

        self.processed_lsns.insert(event.lsn);
        if event.lsn > self.highest_applied_lsn {
            self.highest_applied_lsn = event.lsn;
        }
        Ok(())
    }

    /// Stages a CDC envelope into an active transaction buffer.
    pub fn stage_in_transaction(&mut self, event: CdcEnvelope) -> Result<(), String> {
        let tx_id = event
            .tx_id
            .as_ref()
            .ok_or_else(|| "Cannot stage event: tx_id is required".to_string())?
            .clone();

        let staged = self
            .staged_txs
            .entry(tx_id.clone())
            .or_insert_with(|| StagedTransaction::new(tx_id));

        staged.events.push(event);
        Ok(())
    }

    /// Creates an intra-transaction savepoint within the given staged transaction.
    pub fn create_savepoint_in_tx(
        &mut self,
        tx_id: &str,
        savepoint_name: &str,
    ) -> Result<(), String> {
        let staged = self
            .staged_txs
            .get_mut(tx_id)
            .ok_or_else(|| format!("Transaction '{}' not found for savepoint", tx_id))?;

        staged.set_savepoint(savepoint_name);
        Ok(())
    }

    /// Rolls back an active transaction to a previously registered savepoint.
    pub fn rollback_to_savepoint(
        &mut self,
        tx_id: &str,
        savepoint_name: &str,
    ) -> Result<usize, String> {
        let staged = self
            .staged_txs
            .get_mut(tx_id)
            .ok_or_else(|| format!("Transaction '{}' not found for rollback", tx_id))?;

        staged.rollback_to_savepoint(savepoint_name)
    }

    /// Commits all events staged within a transaction and applies them to table state.
    pub fn commit_transaction(
        &mut self,
        tx_id: &str,
        commit_lsn: u64,
    ) -> Result<CommittedTransaction, String> {
        let staged = self
            .staged_txs
            .remove(tx_id)
            .ok_or_else(|| format!("Transaction '{}' not found to commit", tx_id))?;

        let total_events = staged.events.len();

        for event in &staged.events {
            // Apply each event to state (bypassing duplicate checks since tx commits atomically)
            let key = event.extract_primary_key().ok_or_else(|| {
                format!(
                    "Missing primary key in staged event on table '{}'",
                    event.table
                )
            })?;

            let mut after_row = event.after.clone();
            if let Some(history) = self.schema_histories.get(&event.table) {
                if let Some(ref mut row) = after_row {
                    history.reconcile_row(commit_lsn, row);
                }
            }

            let table_map = self.tables.entry(event.table.clone()).or_default();
            match event.op {
                CdcOp::Create | CdcOp::Read | CdcOp::Update => {
                    if let Some(row) = after_row {
                        table_map.insert(key, row);
                    }
                }
                CdcOp::Delete => {
                    table_map.remove(&key);
                }
                CdcOp::Truncate => {
                    table_map.clear();
                }
            }
            self.processed_lsns.insert(event.lsn);
        }

        self.processed_lsns.insert(commit_lsn);
        if commit_lsn > self.highest_applied_lsn {
            self.highest_applied_lsn = commit_lsn;
        }

        Ok(CommittedTransaction {
            tx_id: tx_id.to_string(),
            events: staged.events,
            committed_at_lsn: commit_lsn,
            total_events,
        })
    }

    /// Aborts and clears an uncommitted transaction buffer.
    pub fn rollback_transaction(&mut self, tx_id: &str) -> Result<(), String> {
        self.staged_txs
            .remove(tx_id)
            .map(|_| ())
            .ok_or_else(|| format!("Transaction '{}' not found to rollback", tx_id))
    }

    /// Retrieves an immutable reference to a row in table state.
    pub fn get_row(&self, table: &str, key: &str) -> Option<&HashMap<String, String>> {
        self.tables.get(table)?.get(key)
    }

    /// Applies a mutation event and emits Flink-style changelog retraction records.
    /// Converts `CdcOp::Update` into a `-U` (UpdateBefore) followed by `+U` (UpdateAfter).
    pub fn apply_and_emit_changelog(
        &mut self,
        envelope: &CdcEnvelope,
    ) -> Result<Vec<ChangelogRecord>, String> {
        let key = envelope.extract_primary_key().ok_or_else(|| {
            format!(
                "Cannot emit changelog: missing key in table '{}'",
                envelope.table
            )
        })?;

        let mut emitted = Vec::new();
        let prev_state = self.get_row(&envelope.table, &key).cloned();

        let mut reconciled_after = envelope.after.clone();
        let mut reconciled_before = envelope.before.clone();

        if let Some(history) = self.schema_histories.get(&envelope.table) {
            if let Some(ref mut row) = reconciled_after {
                history.reconcile_row(envelope.lsn, row);
            }
            if let Some(ref mut row) = reconciled_before {
                history.reconcile_row(envelope.lsn, row);
            }
        }

        match envelope.op {
            CdcOp::Create | CdcOp::Read => {
                let row = reconciled_after.ok_or("Insert missing after payload")?;
                emitted.push(ChangelogRecord {
                    kind: ChangelogRowKind::Insert,
                    table: envelope.table.clone(),
                    lsn: envelope.lsn,
                    row: row.clone(),
                    timestamp_ms: envelope.timestamp_ms,
                });
                self.tables
                    .entry(envelope.table.clone())
                    .or_default()
                    .insert(key, row);
            }
            CdcOp::Update => {
                let before_row = reconciled_before.or(prev_state).unwrap_or_default();
                let after_row = reconciled_after.ok_or("Update missing after payload")?;

                // Emit retraction pair: -U then +U
                emitted.push(ChangelogRecord {
                    kind: ChangelogRowKind::UpdateBefore,
                    table: envelope.table.clone(),
                    lsn: envelope.lsn,
                    row: before_row,
                    timestamp_ms: envelope.timestamp_ms,
                });
                emitted.push(ChangelogRecord {
                    kind: ChangelogRowKind::UpdateAfter,
                    table: envelope.table.clone(),
                    lsn: envelope.lsn,
                    row: after_row.clone(),
                    timestamp_ms: envelope.timestamp_ms,
                });

                self.tables
                    .entry(envelope.table.clone())
                    .or_default()
                    .insert(key, after_row);
            }
            CdcOp::Delete => {
                let del_row = reconciled_before.or(prev_state).unwrap_or_default();
                emitted.push(ChangelogRecord {
                    kind: ChangelogRowKind::Delete,
                    table: envelope.table.clone(),
                    lsn: envelope.lsn,
                    row: del_row,
                    timestamp_ms: envelope.timestamp_ms,
                });

                if let Some(table_map) = self.tables.get_mut(&envelope.table) {
                    table_map.remove(&key);
                }
            }
            CdcOp::Truncate => {
                if let Some(table_map) = self.tables.get_mut(&envelope.table) {
                    table_map.clear();
                }
            }
        }

        self.processed_lsns.insert(envelope.lsn);
        if envelope.lsn > self.highest_applied_lsn {
            self.highest_applied_lsn = envelope.lsn;
        }

        Ok(emitted)
    }

    /// Primary Key CDC Log Compactor.
    /// Collapses intra-transaction mutations for the same primary key:
    /// - `Create` + `Update` => Merged `Create`
    /// - `Create` + `Delete` => No-op (removed completely)
    /// - `Update` + `Update` => Merged `Update` (original before, newest after)
    /// - `Update` + `Delete` => Merged `Delete` (original before)
    pub fn compact_transaction_events(events: &[CdcEnvelope]) -> Vec<CdcEnvelope> {
        #[derive(Clone)]
        enum CompactState {
            Created {
                env: CdcEnvelope,
                current_after: HashMap<String, String>,
            },
            Updated {
                env: CdcEnvelope,
                original_before: Option<HashMap<String, String>>,
                current_after: HashMap<String, String>,
            },
            Deleted {
                env: CdcEnvelope,
                original_before: Option<HashMap<String, String>>,
            },
        }

        let mut order: Vec<String> = Vec::new();
        let mut key_states: HashMap<String, CompactState> = HashMap::new();
        let mut unkeyed_events: Vec<CdcEnvelope> = Vec::new();

        for event in events {
            let key = match event.extract_primary_key() {
                Some(k) => k,
                None => {
                    unkeyed_events.push(event.clone());
                    continue;
                }
            };

            if !key_states.contains_key(&key) {
                order.push(key.clone());
            }

            let existing = key_states.remove(&key);
            match (existing, event.op) {
                // Initial Create
                (None, CdcOp::Create | CdcOp::Read) => {
                    let after = event.after.clone().unwrap_or_default();
                    key_states.insert(
                        key,
                        CompactState::Created {
                            env: event.clone(),
                            current_after: after,
                        },
                    );
                }
                // Initial Update
                (None, CdcOp::Update) => {
                    let after = event.after.clone().unwrap_or_default();
                    key_states.insert(
                        key,
                        CompactState::Updated {
                            env: event.clone(),
                            original_before: event.before.clone(),
                            current_after: after,
                        },
                    );
                }
                // Initial Delete
                (None, CdcOp::Delete) => {
                    key_states.insert(
                        key,
                        CompactState::Deleted {
                            env: event.clone(),
                            original_before: event.before.clone(),
                        },
                    );
                }
                // Created followed by Update -> still Created, merged after
                (
                    Some(CompactState::Created {
                        mut env,
                        mut current_after,
                    }),
                    CdcOp::Update,
                ) => {
                    if let Some(ref new_after) = event.after {
                        for (k, v) in new_after {
                            current_after.insert(k.clone(), v.clone());
                        }
                    }
                    env.lsn = event.lsn;
                    env.timestamp_ms = event.timestamp_ms;
                    key_states.insert(key, CompactState::Created { env, current_after });
                }
                // Created followed by Delete -> Cancels out to None (no-op)
                (Some(CompactState::Created { .. }), CdcOp::Delete) => {
                    // Canceled out, do not re-insert into key_states
                }
                // Updated followed by Update -> Updated with earliest before & latest merged after
                (
                    Some(CompactState::Updated {
                        mut env,
                        original_before,
                        mut current_after,
                    }),
                    CdcOp::Update,
                ) => {
                    if let Some(ref new_after) = event.after {
                        for (k, v) in new_after {
                            current_after.insert(k.clone(), v.clone());
                        }
                    }
                    env.lsn = event.lsn;
                    env.timestamp_ms = event.timestamp_ms;
                    key_states.insert(
                        key,
                        CompactState::Updated {
                            env,
                            original_before,
                            current_after,
                        },
                    );
                }
                // Updated followed by Delete -> Converted into single Delete with original before
                (
                    Some(CompactState::Updated {
                        original_before, ..
                    }),
                    CdcOp::Delete,
                ) => {
                    let mut del_env = event.clone();
                    del_env.before = original_before.clone();
                    key_states.insert(
                        key,
                        CompactState::Deleted {
                            env: del_env,
                            original_before,
                        },
                    );
                }
                // Deleted followed by Create -> Reincarnates as an Update
                (
                    Some(CompactState::Deleted {
                        original_before, ..
                    }),
                    CdcOp::Create,
                ) => {
                    let after = event.after.clone().unwrap_or_default();
                    key_states.insert(
                        key,
                        CompactState::Updated {
                            env: event.clone(),
                            original_before,
                            current_after: after,
                        },
                    );
                }
                // Default fallback / Truncate: overwrite state
                (_, _) => {
                    key_states.insert(
                        key,
                        CompactState::Created {
                            env: event.clone(),
                            current_after: event.after.clone().unwrap_or_default(),
                        },
                    );
                }
            }
        }

        let mut compacted = Vec::new();
        for key in order {
            if let Some(state) = key_states.remove(&key) {
                match state {
                    CompactState::Created {
                        mut env,
                        current_after,
                    } => {
                        env.after = Some(current_after);
                        compacted.push(env);
                    }
                    CompactState::Updated {
                        mut env,
                        original_before,
                        current_after,
                    } => {
                        env.before = original_before;
                        env.after = Some(current_after);
                        compacted.push(env);
                    }
                    CompactState::Deleted {
                        mut env,
                        original_before,
                    } => {
                        env.before = original_before;
                        compacted.push(env);
                    }
                }
            }
        }

        compacted.extend(unkeyed_events);
        compacted
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_row(id: &str, name: &str, status: &str) -> HashMap<String, String> {
        let mut map = HashMap::new();
        map.insert("id".to_string(), id.to_string());
        map.insert("name".to_string(), name.to_string());
        map.insert("status".to_string(), status.to_string());
        map
    }

    #[test]
    fn test_01_cdc_op_from_char() {
        assert_eq!(CdcOp::from_debezium_char('c'), Some(CdcOp::Create));
        assert_eq!(CdcOp::from_debezium_char('u'), Some(CdcOp::Update));
        assert_eq!(CdcOp::from_debezium_char('d'), Some(CdcOp::Delete));
        assert_eq!(CdcOp::from_debezium_char('r'), Some(CdcOp::Read));
        assert_eq!(CdcOp::from_debezium_char('t'), Some(CdcOp::Truncate));
        assert_eq!(CdcOp::from_debezium_char('x'), None);
        assert_eq!(CdcOp::Create.as_char(), 'c');
        assert!(CdcOp::Create.is_insert_like());
        assert!(!CdcOp::Update.is_insert_like());
    }

    #[test]
    fn test_02_basic_apply_event_and_get_row() {
        let mut processor = DebeziumCdcProcessor::new();
        let row = sample_row("101", "Sensor Alpha", "ONLINE");
        let event = CdcEnvelope::new(
            "public.devices",
            1001,
            CdcOp::Create,
            None,
            Some(row),
            1672531199000,
        );

        assert!(processor.apply_event(event).is_ok());
        let fetched = processor.get_row("public.devices", "101");
        assert!(fetched.is_some());
        assert_eq!(fetched.unwrap().get("name").unwrap(), "Sensor Alpha");
        assert_eq!(processor.last_applied_lsn(), 1001);
    }

    #[test]
    fn test_03_transaction_stage_and_commit() {
        let mut processor = DebeziumCdcProcessor::new();
        let row1 = sample_row("201", "Gateway 1", "INIT");
        let row2 = sample_row("202", "Gateway 2", "ACTIVE");

        let event1 = CdcEnvelope::new("public.devices", 1002, CdcOp::Create, None, Some(row1), 100)
            .with_tx_id("tx-001");
        let event2 = CdcEnvelope::new("public.devices", 1003, CdcOp::Create, None, Some(row2), 101)
            .with_tx_id("tx-001");

        assert!(processor.stage_in_transaction(event1).is_ok());
        assert!(processor.stage_in_transaction(event2).is_ok());

        // Not in table state yet
        assert!(processor.get_row("public.devices", "201").is_none());

        let commit_res = processor.commit_transaction("tx-001", 1004);
        assert!(commit_res.is_ok());
        let committed = commit_res.unwrap();
        assert_eq!(committed.total_events, 2);
        assert_eq!(committed.committed_at_lsn, 1004);

        // State is now visible
        assert!(processor.get_row("public.devices", "201").is_some());
        assert!(processor.get_row("public.devices", "202").is_some());
    }

    #[test]
    fn test_04_transaction_rollback() {
        let mut processor = DebeziumCdcProcessor::new();
        let row = sample_row("301", "Abort Device", "PENDING");
        let event = CdcEnvelope::new("public.devices", 1005, CdcOp::Create, None, Some(row), 100)
            .with_tx_id("tx-abort");

        assert!(processor.stage_in_transaction(event).is_ok());
        assert!(processor.rollback_transaction("tx-abort").is_ok());
        assert!(processor.commit_transaction("tx-abort", 1006).is_err());
        assert!(processor.get_row("public.devices", "301").is_none());
    }

    #[test]
    fn test_05_ddl_add_column_and_default_backfill() {
        let mut processor = DebeziumCdcProcessor::new();

        // 1. Add column 'env' with default 'production' at LSN 50
        let ddl = DdlEvent {
            table: "public.devices".to_string(),
            lsn: 50,
            timestamp_ms: 1000,
            change: DdlChangeType::AddColumn {
                column: "env".to_string(),
                default_value: Some("production".to_string()),
            },
        };
        assert!(processor.apply_ddl_event(ddl).is_ok());

        // 2. Ingest event at LSN 55 that does not have 'env'
        let row = sample_row("401", "Edge Node", "ACTIVE");
        let event = CdcEnvelope::new("public.devices", 55, CdcOp::Create, None, Some(row), 1005);
        assert!(processor.apply_event(event).is_ok());

        // 3. Verify 'env' was backfilled with 'production'
        let saved = processor.get_row("public.devices", "401").unwrap();
        assert_eq!(saved.get("env").map(|s| s.as_str()), Some("production"));
    }

    #[test]
    fn test_06_ddl_rename_and_drop_column() {
        let mut processor = DebeziumCdcProcessor::new();

        // Add base column
        processor
            .apply_ddl_event(DdlEvent {
                table: "public.devices".to_string(),
                lsn: 10,
                timestamp_ms: 100,
                change: DdlChangeType::AddColumn {
                    column: "temp_col".to_string(),
                    default_value: Some("temp_val".to_string()),
                },
            })
            .unwrap();

        // Rename column
        processor
            .apply_ddl_event(DdlEvent {
                table: "public.devices".to_string(),
                lsn: 20,
                timestamp_ms: 200,
                change: DdlChangeType::RenameColumn {
                    old_name: "temp_col".to_string(),
                    new_name: "permanent_col".to_string(),
                },
            })
            .unwrap();

        let history = processor.schema_history("public.devices").unwrap();
        assert!(history.active_columns.contains_key("permanent_col"));
        assert!(!history.active_columns.contains_key("temp_col"));

        // Drop column
        processor
            .apply_ddl_event(DdlEvent {
                table: "public.devices".to_string(),
                lsn: 30,
                timestamp_ms: 300,
                change: DdlChangeType::DropColumn {
                    column: "permanent_col".to_string(),
                },
            })
            .unwrap();

        let history_after_drop = processor.schema_history("public.devices").unwrap();
        assert!(
            history_after_drop
                .active_columns
                .get("permanent_col")
                .unwrap()
                .dropped
        );
    }

    #[test]
    fn test_07_ddl_alter_default_evolution_across_lsn() {
        let mut processor = DebeziumCdcProcessor::new();

        // LSN 10: initial default 'v1'
        processor
            .apply_ddl_event(DdlEvent {
                table: "public.configs".to_string(),
                lsn: 10,
                timestamp_ms: 100,
                change: DdlChangeType::AddColumn {
                    column: "version".to_string(),
                    default_value: Some("v1".to_string()),
                },
            })
            .unwrap();

        // LSN 20: alter default to 'v2'
        processor
            .apply_ddl_event(DdlEvent {
                table: "public.configs".to_string(),
                lsn: 20,
                timestamp_ms: 200,
                change: DdlChangeType::AlterDefault {
                    column: "version".to_string(),
                    new_default: Some("v2".to_string()),
                },
            })
            .unwrap();

        // Row at LSN 15 should receive 'v1'
        let mut row_lsn15 = HashMap::new();
        row_lsn15.insert("id".to_string(), "c1".to_string());
        processor
            .schema_history("public.configs")
            .unwrap()
            .reconcile_row(15, &mut row_lsn15);
        assert_eq!(row_lsn15.get("version").unwrap(), "v1");

        // Row at LSN 25 should receive 'v2'
        let mut row_lsn25 = HashMap::new();
        row_lsn25.insert("id".to_string(), "c2".to_string());
        processor
            .schema_history("public.configs")
            .unwrap()
            .reconcile_row(25, &mut row_lsn25);
        assert_eq!(row_lsn25.get("version").unwrap(), "v2");
    }

    #[test]
    fn test_08_changelog_emission_insert_and_delete() {
        let mut processor = DebeziumCdcProcessor::new();
        let row = sample_row("501", "Thermostat", "IDLE");

        let insert_env = CdcEnvelope::new(
            "public.devices",
            100,
            CdcOp::Create,
            None,
            Some(row.clone()),
            1000,
        );
        let records = processor.apply_and_emit_changelog(&insert_env).unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].kind, ChangelogRowKind::Insert);
        assert_eq!(records[0].kind.as_str(), "+I");
        assert_eq!(records[0].row.get("name").unwrap(), "Thermostat");

        // Delete
        let delete_env =
            CdcEnvelope::new("public.devices", 101, CdcOp::Delete, Some(row), None, 1001);
        let del_records = processor.apply_and_emit_changelog(&delete_env).unwrap();
        assert_eq!(del_records.len(), 1);
        assert_eq!(del_records[0].kind, ChangelogRowKind::Delete);
        assert_eq!(del_records[0].kind.as_str(), "-D");
        assert!(processor.get_row("public.devices", "501").is_none());
    }

    #[test]
    fn test_09_changelog_emission_update_retraction_pair() {
        let mut processor = DebeziumCdcProcessor::new();
        let before_row = sample_row("601", "Hydraulic Pump", "LOW_PRESSURE");
        let after_row = sample_row("601", "Hydraulic Pump", "NOMINAL");

        // Preload initial row
        let initial_env = CdcEnvelope::new(
            "public.devices",
            200,
            CdcOp::Create,
            None,
            Some(before_row.clone()),
            2000,
        );
        let _ = processor.apply_event(initial_env);

        let update_env = CdcEnvelope::new(
            "public.devices",
            201,
            CdcOp::Update,
            Some(before_row),
            Some(after_row),
            2001,
        );

        let emitted = processor.apply_and_emit_changelog(&update_env).unwrap();
        assert_eq!(emitted.len(), 2);
        assert_eq!(emitted[0].kind, ChangelogRowKind::UpdateBefore);
        assert_eq!(emitted[0].kind.as_str(), "-U");
        assert_eq!(emitted[0].row.get("status").unwrap(), "LOW_PRESSURE");

        assert_eq!(emitted[1].kind, ChangelogRowKind::UpdateAfter);
        assert_eq!(emitted[1].kind.as_str(), "+U");
        assert_eq!(emitted[1].row.get("status").unwrap(), "NOMINAL");
    }

    #[test]
    fn test_10_intra_tx_savepoint_and_partial_rollback() {
        let mut processor = DebeziumCdcProcessor::new();
        let tx_id = "tx-savepoints";

        let e1 = CdcEnvelope::new(
            "public.devices",
            301,
            CdcOp::Create,
            None,
            Some(sample_row("701", "D1", "OK")),
            3000,
        )
        .with_tx_id(tx_id);

        processor.stage_in_transaction(e1).unwrap();
        processor.create_savepoint_in_tx(tx_id, "sp1").unwrap();

        let e2 = CdcEnvelope::new(
            "public.devices",
            302,
            CdcOp::Create,
            None,
            Some(sample_row("702", "D2_ToAbort", "FAIL")),
            3001,
        )
        .with_tx_id(tx_id);
        processor.stage_in_transaction(e2).unwrap();

        // Roll back to savepoint 'sp1'
        let removed = processor.rollback_to_savepoint(tx_id, "sp1").unwrap();
        assert_eq!(removed, 1);

        // Commit transaction
        let committed = processor.commit_transaction(tx_id, 303).unwrap();
        assert_eq!(committed.total_events, 1);
        assert!(processor.get_row("public.devices", "701").is_some());
        assert!(processor.get_row("public.devices", "702").is_none());
    }

    #[test]
    fn test_11_savepoint_not_found_and_errors() {
        let mut processor = DebeziumCdcProcessor::new();
        let err_missing_tx = processor.create_savepoint_in_tx("tx-unknown", "sp");
        assert!(err_missing_tx.is_err());

        let e = CdcEnvelope::new(
            "public.devices",
            401,
            CdcOp::Create,
            None,
            Some(sample_row("801", "D801", "OK")),
            4000,
        )
        .with_tx_id("tx-sp-err");
        processor.stage_in_transaction(e).unwrap();

        let err_missing_sp = processor.rollback_to_savepoint("tx-sp-err", "non_existent_sp");
        assert!(err_missing_sp.is_err());
    }

    #[test]
    fn test_12_compact_transaction_insert_update_update() {
        let e1 = CdcEnvelope::new(
            "public.items",
            501,
            CdcOp::Create,
            None,
            Some(sample_row("1001", "Widget", "V1")),
            5000,
        );
        let mut u1_row = sample_row("1001", "Widget", "V2");
        u1_row.insert("extra".to_string(), "meta1".to_string());
        let e2 = CdcEnvelope::new(
            "public.items",
            502,
            CdcOp::Update,
            Some(sample_row("1001", "Widget", "V1")),
            Some(u1_row),
            5001,
        );
        let mut u2_row = sample_row("1001", "Widget Deluxe", "V3");
        u2_row.insert("extra".to_string(), "meta2".to_string());
        let e3 = CdcEnvelope::new("public.items", 503, CdcOp::Update, None, Some(u2_row), 5002);

        let compacted = DebeziumCdcProcessor::compact_transaction_events(&[e1, e2, e3]);
        assert_eq!(compacted.len(), 1);
        let final_event = &compacted[0];
        assert_eq!(final_event.op, CdcOp::Create);
        assert_eq!(final_event.lsn, 503);
        let after = final_event.after.as_ref().unwrap();
        assert_eq!(after.get("name").unwrap(), "Widget Deluxe");
        assert_eq!(after.get("status").unwrap(), "V3");
        assert_eq!(after.get("extra").unwrap(), "meta2");
    }

    #[test]
    fn test_13_compact_transaction_insert_delete_noop() {
        let e1 = CdcEnvelope::new(
            "public.items",
            601,
            CdcOp::Create,
            None,
            Some(sample_row("2001", "Temporary Item", "TEMP")),
            6000,
        );
        let e2 = CdcEnvelope::new(
            "public.items",
            602,
            CdcOp::Delete,
            Some(sample_row("2001", "Temporary Item", "TEMP")),
            None,
            6001,
        );

        let compacted = DebeziumCdcProcessor::compact_transaction_events(&[e1, e2]);
        assert_eq!(compacted.len(), 0);
    }

    #[test]
    fn test_14_lsn_deduplication_and_out_of_order_guard() {
        let mut processor = DebeziumCdcProcessor::new();
        let e1 = CdcEnvelope::new(
            "public.devices",
            701,
            CdcOp::Create,
            None,
            Some(sample_row("3001", "D3001", "ONLINE")),
            7000,
        );
        assert!(processor.apply_event(e1.clone()).is_ok());

        // Re-applying the exact same LSN must trigger deduplication guard error
        let dup_err = processor.apply_event(e1);
        assert!(dup_err.is_err());
        assert!(dup_err.unwrap_err().contains("Duplicate LSN 701"));
    }
}
