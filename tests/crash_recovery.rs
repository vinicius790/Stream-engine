//! Testes determinísticos de recuperação de falha (Crash Recovery E2E): 2PC Sink & WAL v1 (`SEWL`).

use std::io::Write;
use stream_engine::sink::{Sink, TwoPhaseSinkAdapter};
use stream_engine::state::backend::StateBackend;
use stream_engine::state::durable::{DurableKeyedState, RecoveryPolicy};
use stream_engine::{Offset, WindowResult};

#[test]
fn crash_before_pre_commit_leaves_no_committed_artifacts() {
    let d = tempfile::tempdir().unwrap();
    let mut s = TwoPhaseSinkAdapter::open(d.path()).unwrap();
    let wr = WindowResult {
        key: "a".to_string(),
        window_start: 0,
        window_end: 1000,
        aggregate: 30,
        max_offset: Offset::new(0, 1),
    };
    s.invoke(&wr).unwrap();
    drop(s);

    let mut s2 = TwoPhaseSinkAdapter::open(d.path()).unwrap();
    let (committed, aborted) = s2.driver_mut().recover(None).unwrap();
    assert_eq!(committed, 0);
    assert_eq!(aborted, 1);
    let content = std::fs::read_to_string(s2.output_path()).unwrap_or_default();
    assert!(content.is_empty(), "No committed artifacts should exist");
}

#[test]
fn crash_after_pre_commit_before_commit_recovers_without_duplicates() {
    let d = tempfile::tempdir().unwrap();
    let wr = WindowResult {
        key: "a".to_string(),
        window_start: 0,
        window_end: 1000,
        aggregate: 30,
        max_offset: Offset::new(0, 1),
    };
    {
        let mut s = TwoPhaseSinkAdapter::open(d.path()).unwrap();
        s.invoke(&wr).unwrap();
        s.on_checkpoint(1).unwrap();
    }

    let mut s2 = TwoPhaseSinkAdapter::open(d.path()).unwrap();
    let (committed, _) = s2.driver_mut().recover(Some(1)).unwrap();
    assert_eq!(committed, 1);

    let (committed2, _) = s2.driver_mut().recover(Some(1)).unwrap();
    assert_eq!(committed2, 0, "Second recovery must not duplicate commits");

    let content = std::fs::read_to_string(s2.output_path()).unwrap();
    assert_eq!(content.lines().count(), 1);
}

#[test]
fn crash_after_commit_is_idempotent_on_restart() {
    let d = tempfile::tempdir().unwrap();
    let wr = WindowResult {
        key: "a".to_string(),
        window_start: 0,
        window_end: 1000,
        aggregate: 30,
        max_offset: Offset::new(0, 1),
    };
    let mut s = TwoPhaseSinkAdapter::open(d.path()).unwrap();
    s.invoke(&wr).unwrap();
    s.on_checkpoint(1).unwrap();
    s.on_checkpoint_complete(1).unwrap();

    let lines_before = std::fs::read_to_string(s.output_path())
        .unwrap()
        .lines()
        .count();
    assert_eq!(lines_before, 1);

    let mut s2 = TwoPhaseSinkAdapter::open(d.path()).unwrap();
    let (_committed, _) = s2.driver_mut().recover(Some(1)).unwrap();
    let lines_after = std::fs::read_to_string(s2.output_path())
        .unwrap()
        .lines()
        .count();
    assert_eq!(lines_after, 1, "Idempotent on restart, no duplicate lines");
}

#[test]
fn wal_torn_tail_and_compaction_crash_recovery() {
    let d = tempfile::tempdir().unwrap();
    let wal_path = d.path().join("state.wal");

    {
        let mut backend: DurableKeyedState<String, Vec<u8>> =
            DurableKeyedState::open(&wal_path).unwrap();
        backend.put("key1".to_string(), b"val1".to_vec()).unwrap();
        backend.put("key2".to_string(), b"val2".to_vec()).unwrap();
        backend.flush().unwrap();
        backend.compact().unwrap();
    }

    // Append a torn incomplete frame at the tail of the WAL
    {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&wal_path)
            .unwrap();
        f.write_all(&[0xDE, 0xAD, 0xBE]).unwrap();
        f.sync_all().unwrap();
    }

    let backend_recovered: DurableKeyedState<String, Vec<u8>> =
        DurableKeyedState::open_with_policy(&wal_path, RecoveryPolicy::TruncateIncompleteTail)
            .unwrap();
    assert_eq!(
        backend_recovered.get(&"key1".to_string()).unwrap(),
        Some(b"val1".to_vec())
    );
    assert_eq!(
        backend_recovered.get(&"key2".to_string()).unwrap(),
        Some(b"val2".to_vec())
    );
}
