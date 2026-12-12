//! Supreme Cluster & Columnar Integration Test Suite for Stream Engine.
//!
//! Validates distributed cluster coordination and columnar execution engine:
//! - `cluster::raft_log` (Consensus, Leader Election, AppendEntries, Snapshot)
//! - `cluster::membership` (SWIM Gossip, Phi-Accrual, DisseminationBuffer)
//! - `cluster::job_manager` (Job Lifecycle, ExecutionGraph, High Availability)
//! - `cluster::task_manager` (Slot allocation, Task deployment, Heartbeats)
//! - `cluster::resource_autoscaler` (Key-group alignment & traffic monitoring)
//! - `cluster::savepoint_catalog` (State block registry & retention)
//! - `cluster::split_enumerator` (FLIP-27 source split distribution)
//! - `columnar::arrow_batch` (RecordBatch, ColumnArray, FieldSpec)
//! - `columnar::simd_kernels` (SIMD vector operations, filters, hashes)
//! - `columnar::dictionary_encoding` (Dictionary & RLE encoding)
//! - `columnar::memory_arena` (Chunked Arena allocation & guards)
//! - `columnar::external_sort` (Bounded Top-K and external sort runs)
//! - `columnar::vectorized_join` (Grace Hash Join & Sort Merge Join)
//! - `columnar::hash_aggregation` (Vectorized multi-group aggregator)

use stream_engine::cluster::job_manager::{ExecutionVertex, JobDescriptor, JobManager};
use stream_engine::cluster::membership::{
    DisseminationBuffer, GossipEvent, PhiAccrualDetector, SwimMembership,
};
use stream_engine::cluster::raft_log::{AppendEntriesReq, RaftNode, RaftRole};
use stream_engine::cluster::resource_autoscaler::{align_to_key_group_divisor, AutoscalerConfig};
use stream_engine::cluster::savepoint_catalog::{RetentionPolicy, SavepointCatalog};
use stream_engine::cluster::split_enumerator::{SourceSplit, SplitEnumerator};
use stream_engine::cluster::task_manager::{MemorySegmentPool, MemoryType, TaskSlot};

use stream_engine::columnar::arrow_batch::{ColumnArray, ColumnType, FieldSpec, RecordBatch};
use stream_engine::columnar::dictionary_encoding::{DictionaryColumn, RleColumn};
use stream_engine::columnar::external_sort::{BoundedTopKSorter, SortRow};
use stream_engine::columnar::hash_aggregation::{GroupKey, VectorizedHashAggregator};
use stream_engine::columnar::memory_arena::{BumpByteArena, MemoryArena};
use stream_engine::columnar::simd_kernels::{
    dot_product_f64, filter_gt_i64, hash_i64_batch, sum_i64_selected,
};
use stream_engine::columnar::vectorized_join::{
    BatchRow, JoinType, VectorizedGraceHashJoin, VectorizedSortMergeJoin,
};

#[test]
fn test_raft_consensus_lifecycle() {
    let mut n1 = RaftNode::new(1, vec![2, 3]);
    let mut n2 = RaftNode::new(2, vec![1, 3]);
    let mut n3 = RaftNode::new(3, vec![1, 2]);

    // 1. Pre-Vote Phase
    let pre_reqs = n1.start_pre_vote();
    assert_eq!(pre_reqs.len(), 2);
    let pv2 = n2.handle_pre_vote(&pre_reqs[0].1);
    let pv3 = n3.handle_pre_vote(&pre_reqs[1].1);
    assert!(pv2.vote_granted);
    assert!(pv3.vote_granted);
    assert!(n1.handle_pre_vote_response(2, &pv2));

    // 2. Real Election
    let election_reqs = n1.start_election();
    assert_eq!(n1.role, RaftRole::Candidate);
    let rv2 = n2.handle_request_vote(&election_reqs[0].1);
    let rv3 = n3.handle_request_vote(&election_reqs[1].1);
    assert!(n1.handle_vote_response(2, &rv2));
    assert_eq!(n1.role, RaftRole::Leader);
    assert!(n1.handle_vote_response(3, &rv3));

    // 3. Log Propose and Append
    let idx = n1.propose(b"command-alpha".to_vec()).expect("propose ok");
    assert_eq!(idx, 1);
    let app_req = AppendEntriesReq {
        term: n1.current_term,
        leader_id: 1,
        prev_log_index: 0,
        prev_log_term: 0,
        entries: n1.log.clone(),
        leader_commit: 1,
    };
    let app_resp2 = n2.handle_append_entries(&app_req);
    assert!(app_resp2.success);
    assert!(n1.handle_append_response(2, &app_resp2));
    assert_eq!(n1.commit_index, 1);

    // 4. Snapshot Compaction
    assert!(n1.compact_to_snapshot(1, b"state-snapshot".to_vec()));
    assert_eq!(n1.last_included_index, 1);
}

#[test]
fn test_swim_gossip_and_failure_detector() {
    let mut swim = SwimMembership::new(1, "127.0.0.1:8001".into());
    swim.join(2, "127.0.0.1:8002".into());
    swim.join(3, "127.0.0.1:8003".into());
    swim.heartbeat(2, 100);
    swim.heartbeat(3, 100);

    let mut phi = PhiAccrualDetector::new(8.0);
    phi.record_heartbeat(100);
    phi.record_heartbeat(200);
    phi.record_heartbeat(300);
    assert!(phi.phi(350) < 8.0);
    assert!(phi.phi(20_000) > 8.0);

    let mut buf = DisseminationBuffer::new(16, 3.0);
    buf.add_event(
        GossipEvent::Alive {
            node_id: 2,
            incarnation: 1,
        },
        3,
        300,
    );
    assert_eq!(buf.len(), 1);
    let piggyback = buf.get_piggyback_events(5);
    assert_eq!(piggyback.len(), 1);
}

#[test]
fn test_job_and_task_managers() {
    let mut jm = JobManager::new();
    // submit_job rejects jobs without execution vertices by design, so the job needs one.
    let desc = JobDescriptor::new("job-v4", "name-v4", vec![ExecutionVertex::new("task", 1)]);
    assert!(jm.submit_job(desc).is_ok());

    let slot = TaskSlot::new(0);
    assert!(slot.is_free());
    assert!(!slot.is_active());

    let mut pool = MemorySegmentPool::new(MemoryType::HeapExecution, 10);
    assert_eq!(pool.free_pages_count(), 10);
    let seg = pool.allocate_segment().expect("alloc segment ok");
    assert_eq!(pool.free_pages_count(), 9);
    assert!(pool.release_segment(seg).is_ok());
    assert_eq!(pool.free_pages_count(), 10);
}

#[test]
fn test_autoscaler_savepoints_and_splits() {
    let aligned = align_to_key_group_divisor(7, 128, 2);
    assert!((2..=128).contains(&aligned));

    let cfg = AutoscalerConfig::default();
    assert_eq!(cfg.min_parallelism, 1);

    let catalog = SavepointCatalog::new(RetentionPolicy::default());
    assert_eq!(catalog.total_savepoints_count(), 0);

    let mut enumerator = SplitEnumerator::new();
    enumerator.register_reader("reader-1");
    enumerator.add_splits(vec![
        SourceSplit::new("s0", 0, 0, 1000, 4096),
        SourceSplit::new("s1", 1, 0, 1000, 4096),
    ]);
    let req = enumerator.request_split("reader-1");
    assert!(req.is_some());
}

#[test]
fn test_columnar_arrow_batch_and_simd() {
    let regions = vec!["US", "BR", "EU", "BR", "US"];
    let amounts = vec![100i64, 250, 50, 400, 300];
    let schema = vec![
        FieldSpec::new("region", ColumnType::Utf8, false),
        FieldSpec::new("amount", ColumnType::Int64, false),
    ];
    let batch = RecordBatch::try_new(
        schema,
        vec![
            ColumnArray::from_utf8(&regions),
            ColumnArray::from_i64(&amounts),
        ],
    )
    .expect("valid batch");
    assert_eq!(batch.num_rows(), 5);

    let sel = filter_gt_i64(&amounts, 150);
    let s = sum_i64_selected(&amounts, &sel);
    assert_eq!(s, 250 + 400 + 300);

    let mut hashes = vec![0u64; amounts.len()];
    hash_i64_batch(&amounts, &mut hashes);
    assert!(hashes[0] != 0);

    let v1 = vec![1.0, 2.0, 3.0];
    let v2 = vec![4.0, 5.0, 6.0];
    let dot = dot_product_f64(&v1, &v2);
    assert_eq!(dot, 32.0);
}

#[test]
fn test_dictionary_encoding_and_external_sort() {
    let categories = vec![
        "electronics",
        "clothing",
        "electronics",
        "groceries",
        "clothing",
    ];
    let dict = DictionaryColumn::encode(&categories);
    assert!(dict.lookup_code("electronics").is_some());
    assert_eq!(dict.decode(), categories);

    let nums = vec![10i64, 10, 10, 20, 20, 30];
    let rle = RleColumn::encode(&nums);
    assert_eq!(rle.run_count(), 3);
    assert_eq!(rle.decode(), nums);

    let mut sorter = BoundedTopKSorter::new(3);
    sorter.push(SortRow::new(50, "row-50", vec![]));
    sorter.push(SortRow::new(200, "row-200", vec![]));
    sorter.push(SortRow::new(10, "row-10", vec![]));
    sorter.push(SortRow::new(150, "row-150", vec![]));
    let top = sorter.finish();
    assert_eq!(top.len(), 3);
}

#[test]
fn test_vectorized_joins_and_hash_aggregation() {
    let mut grace = VectorizedGraceHashJoin::new(JoinType::Inner, 2);
    grace.build(vec![
        BatchRow::new(1, vec![10.0]),
        BatchRow::new(2, vec![20.0]),
    ]);
    let joined = grace.probe(vec![
        BatchRow::new(1, vec![100.0]),
        BatchRow::new(3, vec![300.0]),
    ]);
    assert_eq!(joined.len(), 1);

    let mut smj = VectorizedSortMergeJoin::new(JoinType::Inner);
    let smj_out = smj.join(
        &[BatchRow::new(5, vec![1.0]), BatchRow::new(10, vec![2.0])],
        &[BatchRow::new(5, vec![10.0]), BatchRow::new(10, vec![20.0])],
    );
    assert_eq!(smj_out.len(), 2);

    let mut agg = VectorizedHashAggregator::with_capacity(8);
    let keys = vec![
        GroupKey::Utf8("US".into()),
        GroupKey::Utf8("BR".into()),
        GroupKey::Utf8("US".into()),
    ];
    let counts = vec![1i64, 1, 1];
    let values = vec![10.0, 20.0, 30.0];
    agg.ingest_batch(&keys, &counts, &values);
    assert_eq!(agg.len(), 2);
}

#[test]
fn test_memory_arena_allocation() {
    let mut arena = MemoryArena::new(16 * 1024, 2048);
    let handle = arena.allocate(1, 1024).expect("allocate ok");
    arena.free(&handle);
    assert!(arena.audit_unfreed_handles().is_clean());

    let mut bump = BumpByteArena::new(1024);
    let off = bump.alloc_str("antigravity-stream").expect("bump str ok");
    assert_eq!(bump.read_str(off, 18), Some("antigravity-stream"));
}
