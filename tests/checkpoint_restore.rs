use stream_engine::checkpoint::*;
use stream_engine::pipeline::{checkpoint_window, restore_latest};
use stream_engine::{AggregateFn, Metrics, Offset, OffsetStore, Record, TumblingWindow};

fn feed(w: &mut TumblingWindow<String>, evs: &[(&str, i64, i64, u32, u64)]) {
    for (k, v, t, p, o) in evs {
        let _ = w.on_record_no_auto_wm(&Record::new(k.to_string(), *v, *t, Offset::new(*p, *o)));
    }
}

const EVS: &[(&str, i64, i64, u32, u64)] = &[
    ("a", 5, 100, 0, 0),
    ("a", -2, 900, 0, 1),
    ("b", 7, 200, 1, 0),
    ("a", 10, 1500, 0, 2),
];

#[test]
fn roundtrip_file_restores_state_watermark_offsets() {
    let d = tempfile::tempdir().unwrap();
    let mut w = TumblingWindow::<String>::new(1000, AggregateFn::Sum).with_lateness(0, 0);
    feed(&mut w, EVS);
    w.on_watermark(50);
    let mut offs = OffsetStore::in_memory();
    offs.commit(Offset::new(0, 2)).unwrap();
    offs.commit(Offset::new(1, 0)).unwrap();
    let mut c = CheckpointCoordinator::new();
    let b = c.trigger(1);
    let snap = c.complete_with_state(b, &offs, &w).unwrap();
    assert_eq!(snap.keyed_state_size, 3);
    let p = write_snapshot(d.path(), &snap).unwrap();
    let back = read_snapshot(&p).unwrap();

    let mut w2 = TumblingWindow::<String>::new(1000, AggregateFn::Sum).with_lateness(0, 0);
    restore_window_state(&mut w2, back.window_state.as_ref().unwrap()).unwrap();
    let mut offs2 = OffsetStore::in_memory();
    restore_offsets(&mut offs2, &back).unwrap();
    assert_eq!(offs2.snapshot(), offs.snapshot());
    assert_eq!(w2.watermark.current(), Some(50));
    assert_eq!(
        capture_window_state(&w2).unwrap(),
        capture_window_state(&w).unwrap()
    );
    let mut a = w.close_all_sorted();
    let mut b2 = w2.close_all_sorted();
    a.sort_by_key(|r| (r.window_start, r.key.clone()));
    b2.sort_by_key(|r| (r.window_start, r.key.clone()));
    assert_eq!(a, b2);
    assert_eq!(
        b2.iter()
            .find(|r| r.key == "a" && r.window_start == 0)
            .unwrap()
            .aggregate,
        3
    );
}

#[test]
fn restored_state_continues_aggregation_like_uninterrupted() {
    // Rodada contínua vs. crash após 2 eventos + restore + resto.
    let mut full = TumblingWindow::<String>::new(1000, AggregateFn::Count);
    feed(&mut full, EVS);
    let mut part = TumblingWindow::<String>::new(1000, AggregateFn::Count);
    feed(&mut part, &EVS[..2]);
    let snap = capture_window_state(&part).unwrap();
    let json = serde_json::to_string(&snap).unwrap();
    let mut resumed = TumblingWindow::<String>::new(1000, AggregateFn::Count);
    restore_window_state(&mut resumed, &serde_json::from_str(&json).unwrap()).unwrap();
    feed(&mut resumed, &EVS[2..]);
    assert_eq!(full.close_all_sorted(), resumed.close_all_sorted());
}

#[test]
fn incompatible_window_ms_rejected() {
    let mut w = TumblingWindow::<String>::new(1000, AggregateFn::Count);
    feed(&mut w, EVS);
    let snap = capture_window_state(&w).unwrap();
    let mut other = TumblingWindow::<String>::new(500, AggregateFn::Count);
    assert!(restore_window_state(&mut other, &snap).is_err());
    let mut bad = snap.clone();
    bad.format_version = 99;
    let mut same = TumblingWindow::<String>::new(1000, AggregateFn::Count);
    assert!(restore_window_state(&mut same, &bad).is_err());
}

#[test]
fn runner_checkpoint_and_restore_latest_with_metrics() {
    let d = tempfile::tempdir().unwrap();
    let m = Metrics::new();
    let mut c = CheckpointCoordinator::new();
    let mut w = TumblingWindow::<String>::new(1000, AggregateFn::Max);
    let mut offs = OffsetStore::in_memory();
    feed(&mut w, &EVS[..1]);
    checkpoint_window(&mut c, &offs, &w, 1, d.path(), &m).unwrap();
    feed(&mut w, &EVS[1..]);
    offs.commit(Offset::new(0, 2)).unwrap();
    checkpoint_window(&mut c, &offs, &w, 2, d.path(), &m).unwrap();
    assert_eq!(m.snapshot().checkpoints, 2);
    assert_eq!(
        latest_snapshot(d.path())
            .unwrap()
            .unwrap()
            .file_name()
            .unwrap(),
        "chk-1.json"
    );

    let mut w2 = TumblingWindow::<String>::new(1000, AggregateFn::Max);
    let mut offs2 = OffsetStore::in_memory();
    assert_eq!(
        restore_latest(d.path(), &mut w2, &mut offs2).unwrap(),
        Some(1)
    );
    assert_eq!(w2.state_size(), 3);
    assert_eq!(offs2.committed(0), Some(2));
    assert_eq!(w.close_all_sorted(), w2.close_all_sorted());

    let empty = tempfile::tempdir().unwrap();
    assert_eq!(
        restore_latest(empty.path(), &mut w2, &mut offs2).unwrap(),
        None
    );
}

#[test]
fn metrics_in_word_count_pipeline() {
    use stream_engine::pipeline::run_word_count_pipeline;
    use stream_engine::TopicMessage;
    let msgs: Vec<TopicMessage> = vec![
        TopicMessage::new("x".to_string(), "1".to_string(), 100),
        TopicMessage::new("x".to_string(), "1".to_string(), 200),
        TopicMessage::new("y".to_string(), "1".to_string(), 1500),
    ];
    let st = run_word_count_pipeline(msgs, 1000, OffsetStore::in_memory()).unwrap();
    assert_eq!(st.metrics.records_in, 3);
    assert_eq!(st.metrics.windows_closed, st.run.windows_closed);
    assert_eq!(st.metrics.sink_writes, st.results.len() as u64);
    assert_eq!(st.metrics.late, st.run.late_dropped);
}
