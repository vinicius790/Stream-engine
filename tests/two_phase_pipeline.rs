use stream_engine::checkpoint::CheckpointCoordinator;
use stream_engine::sink::TwoPhaseSinkAdapter;
use stream_engine::{Offset, Sink, WindowResult};

fn wr(k: &str, a: i64) -> WindowResult<String, i64> {
    WindowResult {
        key: k.into(),
        window_start: 0,
        window_end: 10,
        aggregate: a,
        max_offset: Offset::new(0, 0),
    }
}

fn lines(s: &TwoPhaseSinkAdapter) -> usize {
    std::fs::read_to_string(s.output_path())
        .map(|t| t.lines().count())
        .unwrap_or(0)
}

#[test]
fn adapter_commits_only_after_checkpoint_complete() {
    let d = tempfile::tempdir().unwrap();
    let mut s = TwoPhaseSinkAdapter::open(d.path()).unwrap();
    let mut c = CheckpointCoordinator::new();
    s.invoke(&wr("a", 1)).unwrap();
    let b = c.trigger(1);
    s.on_checkpoint(b.checkpoint_id).unwrap();
    assert_eq!(lines(&s), 0);
    assert_eq!(s.on_checkpoint_complete(b.checkpoint_id).unwrap(), 1);
    assert_eq!(lines(&s), 1);
    let txt = std::fs::read_to_string(s.output_path()).unwrap();
    let back: WindowResult<String, i64> =
        serde_json::from_str(txt.lines().next().unwrap()).unwrap();
    assert_eq!(back, wr("a", 1));
}

#[test]
fn adapter_crash_before_complete_then_recover() {
    let d = tempfile::tempdir().unwrap();
    {
        let mut s = TwoPhaseSinkAdapter::open(d.path()).unwrap();
        s.invoke(&wr("a", 1)).unwrap();
        s.on_checkpoint(1).unwrap();
        s.invoke(&wr("b", 2)).unwrap(); // open txn lost on crash
    }
    let mut s = TwoPhaseSinkAdapter::open(d.path()).unwrap();
    assert_eq!(lines(&s), 0);
    let (committed, _) = s.driver_mut().recover(Some(1)).unwrap();
    assert_eq!(committed, 1);
    assert_eq!(lines(&s), 1);
}
