//! Checkpoint/restore de janelas sliding e session (via arquivo `chk-*.json`),
//! erros tipados de restore incompatível e sink 2PC exactly-once.

use stream_engine::checkpoint::{
    capture_session_state, capture_sliding_state, capture_window_state, checkpoint_error,
    latest_valid_snapshot, read_snapshot, restore_session_state, restore_sliding_state,
    restore_window_state, write_snapshot, CheckpointCoordinator, CheckpointError, StateBundle,
    SNAPSHOT_FORMAT_VERSION,
};
use stream_engine::operator::{AggregateFn, SessionWindow, SlidingWindow, TumblingWindow};
use stream_engine::pipeline::{Pipeline, PipelineConfig, WindowKind};
use stream_engine::sink::{
    FileTwoPhaseSink, MemorySink, TwoPhaseCommitDriver, TwoPhaseSinkAdapter,
};
use stream_engine::source::{InMemoryTopic, MemorySource, Source, TopicMessage};
use stream_engine::types::{Offset, Record, StreamElement, WindowResult};
use stream_engine::{OffsetStore, Result, Sink, StreamError};

type Triple = (String, i64, i64, i64);

fn topic(msgs: &[(&str, &str, i64)]) -> InMemoryTopic {
    let t = InMemoryTopic::new("t", 1);
    for (k, v, ts) in msgs {
        t.publish(TopicMessage::new(*k, *v, *ts)).unwrap();
    }
    t
}

fn triples(out: &[WindowResult<String, i64>]) -> Vec<Triple> {
    let mut v: Vec<Triple> = out
        .iter()
        .map(|w| (w.key.clone(), w.window_start, w.window_end, w.aggregate))
        .collect();
    v.sort();
    v
}

/// Fonte que "cai" (erro) ao pedir o próximo elemento depois de `records_left` records.
struct CrashAfter<S> {
    inner: S,
    records_left: usize,
}

impl<S: Source<String, String>> Source<String, String> for CrashAfter<S> {
    fn next_element(&mut self) -> Result<Option<StreamElement<String, String>>> {
        if self.records_left == 0 {
            return Err(StreamError::Source("crash simulado".into()));
        }
        let el = self.inner.next_element()?;
        if let Some(StreamElement::Record(_)) = &el {
            self.records_left -= 1;
        }
        Ok(el)
    }

    fn name(&self) -> &str {
        "crash-after"
    }
}

const WM_EVERY: usize = 2;

fn uninterrupted(cfg: &PipelineConfig, msgs: &[(&str, &str, i64)]) -> Vec<Triple> {
    let store = OffsetStore::in_memory();
    let mut src = MemorySource::new(topic(msgs), &store).with_watermarks(WM_EVERY, 0);
    let mut sink = MemorySink::new();
    let mut p = Pipeline::new(cfg.clone(), store);
    let out = p
        .execute(&mut src, |v| v, |_| true, |k, _| k.clone(), &mut sink)
        .unwrap();
    triples(&out)
}

/// Execução 1 cai logo após o checkpoint do record `crash_after`; a execução 2
/// restaura do arquivo e retoma a fonte das posições do checkpoint.
/// Retorna (emitido antes do crash, emitido após o restore).
fn crash_and_restore(
    cfg: &PipelineConfig,
    msgs: &[(&str, &str, i64)],
    crash_after: usize,
) -> (Vec<Triple>, Vec<Triple>) {
    let dir = tempfile::tempdir().unwrap();
    let run1_cfg = PipelineConfig {
        checkpoint_every: Some(crash_after),
        ..cfg.clone()
    };
    let store = OffsetStore::in_memory();
    let mut src = CrashAfter {
        inner: MemorySource::new(topic(msgs), &store).with_watermarks(WM_EVERY, 0),
        records_left: crash_after,
    };
    let mut sink = MemorySink::new();
    let mut p = Pipeline::new(run1_cfg, store).with_checkpoint_dir(dir.path());
    let err = p
        .execute(&mut src, |v| v, |_| true, |k, _| k.clone(), &mut sink)
        .unwrap_err();
    assert!(err.to_string().contains("crash simulado"), "{err}");
    assert_eq!(p.stats.checkpoints, 1);
    let before_crash = triples(&sink.results);

    let mut p2 =
        Pipeline::new(cfg.clone(), OffsetStore::in_memory()).with_checkpoint_dir(dir.path());
    assert_eq!(p2.restore_from_checkpoint_dir(dir.path()).unwrap(), Some(0));
    // Posição do checkpoint = último record processado antes da barreira.
    assert_eq!(p2.offsets.committed(0), Some(crash_after as u64 - 1));
    let mut src2 = MemorySource::new(topic(msgs), &p2.offsets).with_watermarks(WM_EVERY, 0);
    let mut sink2 = MemorySink::new();
    let out2 = p2
        .execute(&mut src2, |v| v, |_| true, |k, _| k.clone(), &mut sink2)
        .unwrap();
    assert_eq!(p2.stats.records_in as usize, msgs.len() - crash_after);
    (before_crash, triples(&out2))
}

fn merged(a: Vec<Triple>, b: Vec<Triple>) -> Vec<Triple> {
    let mut v: Vec<Triple> = a.into_iter().chain(b).collect();
    v.sort();
    v
}

#[test]
fn sliding_split_restore_equals_uninterrupted() {
    let cfg = PipelineConfig {
        window: WindowKind::Sliding { slide_ms: 500 },
        window_ms: 1000,
        agg: AggregateFn::Sum,
        ..Default::default()
    };
    // Em ordem, tempos distintos, incluindo negativos.
    let msgs = [
        ("a", "1", -1200),
        ("b", "2", -300),
        ("a", "3", 100),
        ("b", "4", 450),
        ("a", "5", 600),
        ("b", "6", 700),
        ("a", "7", 1100),
        ("b", "8", 1650),
        ("a", "9", 2300),
        ("b", "10", 2420),
    ];
    let full = uninterrupted(&cfg, &msgs);
    let (before, after) = crash_and_restore(&cfg, &msgs, 5);
    // Antes do crash: WM -300 fechou as duas janelas de t=-1200 e WM 450
    // fechou [-1000,0) de "b" (t=-300).
    assert_eq!(
        before,
        vec![
            ("a".to_string(), -2000, -1000, 1),
            ("a".to_string(), -1500, -500, 1),
            ("b".to_string(), -1000, 0, 2),
        ]
    );
    assert!(!after.is_empty());
    // [0,1000) de "a" = 3 + 5, metade antes e metade depois do checkpoint.
    assert!(after.contains(&("a".to_string(), 0, 1000, 8)));
    assert_eq!(merged(before, after), full);
}

const SESSION_MSGS: &[(&str, &str, i64)] = &[
    ("a", "1", 100),
    ("b", "2", 250),
    ("a", "3", 400),
    ("b", "4", 900),
    ("a", "5", 1000),
    ("a", "6", 1250),
    ("b", "7", 1500),
    ("a", "8", 2600),
    ("b", "9", 2700),
    ("a", "10", 2750),
];

#[test]
fn session_split_restore_equals_uninterrupted() {
    let cfg = PipelineConfig {
        window: WindowKind::Session { gap_ms: 400 },
        agg: AggregateFn::Sum,
        ..Default::default()
    };
    let full = uninterrupted(&cfg, SESSION_MSGS);
    assert_eq!(
        full,
        vec![
            ("a".to_string(), 100, 800, 4),
            ("a".to_string(), 1000, 1650, 11),
            ("a".to_string(), 2600, 3150, 18),
            ("b".to_string(), 250, 650, 2),
            ("b".to_string(), 900, 1300, 4),
            ("b".to_string(), 1500, 1900, 7),
            ("b".to_string(), 2700, 3100, 9),
        ]
    );
    let (before, after) = crash_and_restore(&cfg, SESSION_MSGS, 5);
    assert_eq!(
        before,
        vec![
            ("a".to_string(), 100, 800, 4),
            ("b".to_string(), 250, 650, 2)
        ]
    );
    // Sessão "a" aberta no checkpoint ([1000,1400) = 5) funde com t=1250 após o restore.
    assert!(after.contains(&("a".to_string(), 1000, 1650, 11)));
    assert_eq!(merged(before, after), full);
}

fn feed(w: &mut SessionWindow<String>, evs: &[(&str, i64, i64)]) -> Vec<WindowResult<String, i64>> {
    let mut out = Vec::new();
    for (i, (k, v, t)) in evs.iter().enumerate() {
        out.extend(w.on_record_no_auto_wm(&Record::new(
            k.to_string(),
            *v,
            *t,
            Offset::new(0, i as u64),
        )));
    }
    out
}

#[test]
fn session_watermark_restored_and_merge_after_restore() {
    let before: &[(&str, i64, i64)] = &[("a", 1, 100), ("a", 1, 400), ("b", 1, 300)];
    // t=200 é atrasado (< WM 350); 1600 abre sessão separada; 1200 une as duas de "a".
    let after: &[(&str, i64, i64)] =
        &[("a", 1, 200), ("a", 1, 850), ("a", 1, 1600), ("a", 1, 1200)];

    let mut full = SessionWindow::<String>::new(500, AggregateFn::Count);
    feed(&mut full, before);
    assert!(full.on_watermark(350).is_empty());
    let mut expected = feed(&mut full, after);
    expected.extend(full.on_watermark(2100));

    let mut part = SessionWindow::<String>::new(500, AggregateFn::Count);
    feed(&mut part, before);
    assert!(part.on_watermark(350).is_empty());
    let dir = tempfile::tempdir().unwrap();
    let mut coord = CheckpointCoordinator::new();
    let b = coord.trigger(350);
    let bundle = StateBundle::new().session(&part).unwrap();
    let snap = coord.complete_with_bundle(b, &OffsetStore::in_memory(), bundle);
    assert_eq!(snap.state_kind(), Some("session"));
    write_snapshot(dir.path(), &snap).unwrap();
    drop(part); // "crash"

    let (_, disk) = latest_valid_snapshot(dir.path()).unwrap().unwrap();
    let mut resumed = SessionWindow::<String>::new(500, AggregateFn::Count);
    restore_session_state(&mut resumed, disk.session_state.as_ref().unwrap()).unwrap();
    assert_eq!(resumed.watermark.current(), Some(350));
    assert_eq!(resumed.open_sessions(), 2);

    let mut got = feed(&mut resumed, after);
    assert_eq!(
        resumed.watermark.late_dropped, 1,
        "t=200 descartado pelo WM restaurado"
    );
    got.extend(resumed.on_watermark(2099));
    assert_eq!(
        triples(&got),
        vec![
            ("a".to_string(), 100, 2100, 5),
            ("b".to_string(), 300, 800, 1)
        ]
    );
    assert_eq!(triples(&got), triples(&expected));
}

#[test]
fn incompatible_restores_rejected_with_typed_errors() {
    let rec = |t: i64| Record::new("k".to_string(), 1i64, t, Offset::new(0, 0));

    let mut sl = SlidingWindow::<String>::new(1000, 500, AggregateFn::Sum);
    let _ = sl.on_record_no_auto_wm(&rec(100));
    let snap = capture_sliding_state(&sl).unwrap();

    let mut wrong_size = SlidingWindow::<String>::new(2000, 500, AggregateFn::Sum);
    let err = restore_sliding_state(&mut wrong_size, &snap).unwrap_err();
    assert_eq!(
        checkpoint_error(&err),
        Some(&CheckpointError::WindowSizeMismatch {
            expected: 2000,
            found: 1000
        })
    );
    assert_eq!(wrong_size.state_size(), 0);

    let mut wrong_slide = SlidingWindow::<String>::new(1000, 250, AggregateFn::Sum);
    let err = restore_sliding_state(&mut wrong_slide, &snap).unwrap_err();
    assert_eq!(
        checkpoint_error(&err),
        Some(&CheckpointError::SlideMismatch {
            expected: 250,
            found: 500
        })
    );

    let mut bad_version = snap.clone();
    bad_version.format_version = 99;
    let mut same = SlidingWindow::<String>::new(1000, 500, AggregateFn::Sum);
    let err = restore_sliding_state(&mut same, &bad_version).unwrap_err();
    assert_eq!(
        checkpoint_error(&err),
        Some(&CheckpointError::FormatVersion {
            found: 99,
            expected: SNAPSHOT_FORMAT_VERSION
        })
    );

    let mut misaligned = snap.clone();
    misaligned.entries[0].window_start += 1;
    let err = restore_sliding_state(&mut same, &misaligned).unwrap_err();
    assert!(matches!(
        checkpoint_error(&err),
        Some(CheckpointError::CorruptState(_))
    ));
    assert_eq!(same.state_size(), 0);

    let mut ses = SessionWindow::<String>::new(500, AggregateFn::Count);
    let _ = ses.on_record_no_auto_wm(&rec(10));
    let ses_snap = capture_session_state(&ses).unwrap();
    let mut wrong_gap = SessionWindow::<String>::new(300, AggregateFn::Count);
    let err = restore_session_state(&mut wrong_gap, &ses_snap).unwrap_err();
    assert_eq!(
        checkpoint_error(&err),
        Some(&CheckpointError::GapMismatch {
            expected: 300,
            found: 500
        })
    );

    let mut tw = TumblingWindow::<String>::new(1000, AggregateFn::Count);
    let _ = tw.on_record_no_auto_wm(&rec(10));
    let tw_snap = capture_window_state(&tw).unwrap();
    let mut wrong_ms = TumblingWindow::<String>::new(500, AggregateFn::Count);
    let err = restore_window_state(&mut wrong_ms, &tw_snap).unwrap_err();
    assert_eq!(
        checkpoint_error(&err),
        Some(&CheckpointError::WindowSizeMismatch {
            expected: 500,
            found: 1000
        })
    );

    // Pipeline: snapshot de session restaurado num pipeline sliding.
    let dir = tempfile::tempdir().unwrap();
    let store = OffsetStore::in_memory();
    let mut src = MemorySource::new(topic(&[("a", "1", 1)]), &store);
    let mut sink = MemorySink::new();
    let mut p = Pipeline::new(
        PipelineConfig {
            window: WindowKind::Session { gap_ms: 500 },
            checkpoint_every: Some(1),
            ..Default::default()
        },
        store,
    )
    .with_checkpoint_dir(dir.path());
    p.execute(&mut src, |v| v, |_| true, |k, _| k.clone(), &mut sink)
        .unwrap();
    let disk = read_snapshot(&dir.path().join("chk-0.json")).unwrap();
    let err = disk.ensure_state_kind("sliding").unwrap_err();
    assert_eq!(
        checkpoint_error(&err),
        Some(&CheckpointError::WindowKindMismatch {
            expected: "sliding",
            found: "session"
        })
    );

    let mut p2 = Pipeline::new(
        PipelineConfig {
            window: WindowKind::Sliding { slide_ms: 500 },
            ..Default::default()
        },
        OffsetStore::in_memory(),
    );
    assert_eq!(p2.restore_from_checkpoint_dir(dir.path()).unwrap(), Some(0));
    let mut src2 = MemorySource::new(InMemoryTopic::new("e", 1), &p2.offsets);
    let err = p2
        .execute(
            &mut src2,
            |v: String| v,
            |_| true,
            |k: &String, _| k.clone(),
            &mut sink,
        )
        .unwrap_err();
    assert_eq!(
        checkpoint_error(&err),
        Some(&CheckpointError::WindowKindMismatch {
            expected: "sliding",
            found: "session"
        })
    );
}

// ------------------------------------------------------------------- 2PC

fn visible_lines(path: &std::path::Path) -> Vec<String> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(String::from)
        .collect()
}

fn wr(key: &str, agg: i64, off: u64) -> WindowResult<String, i64> {
    WindowResult::new(key.to_string(), 0, 1000, agg, Offset::new(0, off))
}

#[test]
fn two_phase_visible_only_after_checkpoint_complete() {
    let d = tempfile::tempdir().unwrap();
    let chk = d.path().join("chk");
    let mut sink = TwoPhaseSinkAdapter::open(d.path().join("sink")).unwrap();

    // O adapter como sink do Pipeline: os resultados vão para a transação aberta.
    let store = OffsetStore::in_memory();
    let mut src = MemorySource::new(
        topic(&[("a", "1", 100), ("b", "2", 200), ("a", "3", 1500)]),
        &store,
    );
    let mut p = Pipeline::new(
        PipelineConfig {
            agg: AggregateFn::Sum,
            checkpoint_every: Some(2),
            ..Default::default()
        },
        store,
    )
    .with_checkpoint_dir(&chk);
    let results = p
        .execute(&mut src, |v| v, |_| true, |k, _| k.clone(), &mut sink)
        .unwrap();
    assert_eq!(results.len(), 3);
    assert_eq!(p.stats.checkpoints, 2); // checkpoint periódico + checkpoint final
    assert_eq!(p.offsets.committed(0), Some(2));
    let mut visible = visible_lines(sink.output_path());
    let mut expected: Vec<_> = results
        .iter()
        .map(|result| serde_json::to_string(result).unwrap())
        .collect();
    visible.sort();
    expected.sort();
    assert_eq!(visible, expected);
    assert!(latest_valid_snapshot(&chk).unwrap().is_some());
}

#[test]
fn two_phase_pipeline_requires_checkpoint_dir_and_aborts_failed_snapshot() {
    let d = tempfile::tempdir().unwrap();
    let store = OffsetStore::in_memory();
    let mut src = MemorySource::new(topic(&[("a", "1", 100)]), &store);
    let mut sink = TwoPhaseSinkAdapter::open(d.path().join("sink")).unwrap();
    let mut p = Pipeline::new(PipelineConfig::default(), store);
    let err = p
        .execute(&mut src, |v| v, |_| true, |k, _| k.clone(), &mut sink)
        .unwrap_err();
    assert!(err.to_string().contains("with_checkpoint_dir"));
    assert!(visible_lines(sink.output_path()).is_empty());

    let chk_file = d.path().join("not-a-directory");
    std::fs::write(&chk_file, b"file").unwrap();
    let store = OffsetStore::in_memory();
    let mut src = MemorySource::new(topic(&[("a", "1", 100)]), &store);
    let mut p = Pipeline::new(PipelineConfig::default(), store).with_checkpoint_dir(&chk_file);
    let err = p
        .execute(&mut src, |v| v, |_| true, |k, _| k.clone(), &mut sink)
        .unwrap_err();
    assert!(!err.to_string().is_empty());
    assert_eq!(p.stats.checkpoints, 0);
    assert!(visible_lines(sink.output_path()).is_empty());
    assert_eq!(
        std::fs::read_dir(sink.driver().sink().txn_dir())
            .unwrap()
            .count(),
        0
    );
}

#[test]
fn two_phase_crash_before_complete_then_recover_is_exactly_once() {
    let d = tempfile::tempdir().unwrap();
    let chk = d.path().join("chk");
    let sink_dir = d.path().join("sink");
    let all = [wr("a", 1, 0), wr("b", 2, 1), wr("c", 3, 2), wr("d", 4, 3)];
    {
        let mut sink = TwoPhaseSinkAdapter::open(&sink_dir).unwrap();
        let mut coord = CheckpointCoordinator::new();
        sink.invoke(&all[0]).unwrap();
        sink.invoke(&all[1]).unwrap();
        let b0 = coord.trigger(0);
        sink.on_checkpoint(b0.checkpoint_id).unwrap();
        write_snapshot(
            &chk,
            &coord.complete(b0.clone(), &OffsetStore::in_memory(), 0),
        )
        .unwrap();
        assert_eq!(sink.on_checkpoint_complete(b0.checkpoint_id).unwrap(), 1);

        sink.invoke(&all[2]).unwrap();
        let b1 = coord.trigger(1);
        sink.on_checkpoint(b1.checkpoint_id).unwrap();
        // Checkpoint 1 completa (snapshot gravado), mas o processo cai antes
        // de notificar o sink — e com um record de uma transação ainda aberta.
        write_snapshot(&chk, &coord.complete(b1, &OffsetStore::in_memory(), 0)).unwrap();
        sink.invoke(&all[3]).unwrap();
        Sink::<String, i64>::flush(&mut sink).unwrap();
        assert_eq!(visible_lines(sink.output_path()).len(), 2);
    }

    // Restart: o último checkpoint completo decide o destino das transações.
    let (_, snap) = latest_valid_snapshot(&chk).unwrap().unwrap();
    let restored = snap.barrier.checkpoint_id;
    assert_eq!(restored, 1);
    let mut sink = TwoPhaseSinkAdapter::open(&sink_dir).unwrap();
    assert_eq!(sink.recover(Some(restored)).unwrap(), (1, 1)); // commit chk1, aborta órfã
    assert_eq!(visible_lines(sink.output_path()).len(), 3);

    // Replay do que veio após o checkpoint 1 e próximo checkpoint.
    let mut coord = CheckpointCoordinator::new();
    coord.resume_after(restored);
    sink.invoke(&all[3]).unwrap();
    let b2 = coord.trigger(2);
    assert_eq!(b2.checkpoint_id, 2);
    sink.on_checkpoint(b2.checkpoint_id).unwrap();
    assert_eq!(sink.on_checkpoint_complete(b2.checkpoint_id).unwrap(), 1);

    let lines = visible_lines(sink.output_path());
    assert_eq!(lines.len(), all.len(), "{lines:?}");
    let mut unique = lines.clone();
    unique.sort();
    unique.dedup();
    assert_eq!(unique.len(), all.len(), "sem duplicatas: {lines:?}");
    let back: Vec<WindowResult<String, i64>> = lines
        .iter()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(back, all.to_vec());

    // Recuperar de novo é idempotente.
    let mut again = TwoPhaseSinkAdapter::open(&sink_dir).unwrap();
    assert_eq!(again.recover(Some(2)).unwrap(), (0, 0));
    assert_eq!(visible_lines(again.output_path()).len(), all.len());
}

#[test]
fn two_phase_out_of_order_rejected_failure_aborts_and_orphans_cleaned() {
    let d = tempfile::tempdir().unwrap();
    let mut drv = TwoPhaseCommitDriver::new(FileTwoPhaseSink::open(d.path()).unwrap());
    let out = drv.sink().output_path().to_path_buf();

    drv.invoke(b"x\n").unwrap();
    drv.on_checkpoint(5).unwrap();
    let err = drv.on_checkpoint(4).unwrap_err();
    assert_eq!(
        checkpoint_error(&err),
        Some(&CheckpointError::OutOfOrderCheckpoint { last: 5, got: 4 })
    );
    let err = drv.on_checkpoint_complete(6).unwrap_err();
    assert_eq!(
        checkpoint_error(&err),
        Some(&CheckpointError::UnknownCheckpoint { checkpoint_id: 6 })
    );

    // Checkpoint 5 falha: a transação é abortada e nunca fica visível.
    assert_eq!(drv.on_checkpoint_aborted(5).unwrap(), 1);
    assert!(drv.pending_checkpoints().is_empty());
    drv.invoke(b"y\n").unwrap();
    drv.on_checkpoint(6).unwrap();
    assert_eq!(drv.on_checkpoint_complete(6).unwrap(), 1);
    assert_eq!(visible_lines(&out), vec!["y".to_string()]);

    // Crash com transação aberta + pré-commit de checkpoint não completado.
    drv.invoke(b"z\n").unwrap();
    drv.on_checkpoint(7).unwrap();
    drv.invoke(b"w\n").unwrap();
    drv.flush().unwrap();
    let txn_dir = drv.sink().txn_dir().to_path_buf();
    drop(drv);
    assert_eq!(std::fs::read_dir(&txn_dir).unwrap().count(), 2);

    let mut drv = TwoPhaseCommitDriver::new(FileTwoPhaseSink::open(d.path()).unwrap());
    assert_eq!(drv.recover(Some(6)).unwrap(), (0, 2));
    assert_eq!(
        std::fs::read_dir(&txn_dir).unwrap().count(),
        0,
        "órfãos limpos"
    );
    assert_eq!(visible_lines(&out), vec!["y".to_string()]);
}
