//! Pipeline + CLI com janelas sliding/session, restore por tipo de janela e
//! update-on-late (re-fire) de tumbling com allowed lateness.

use std::io::Write;
use std::process::Command;
use stream_engine::offset::OffsetStore;
use stream_engine::operator::AggregateFn;
use stream_engine::pipeline::{Pipeline, PipelineConfig, WindowKind};
use stream_engine::sink::MemorySink;
use stream_engine::source::{InMemoryTopic, MemorySource, TopicMessage};
use stream_engine::types::WindowResult;
use tempfile::tempdir;

fn topic(msgs: &[(&str, &str, i64)]) -> InMemoryTopic {
    let t = InMemoryTopic::new("t", 1);
    for (k, v, ts) in msgs {
        t.publish(TopicMessage::new(*k, *v, *ts)).unwrap();
    }
    t
}

fn run(
    cfg: PipelineConfig,
    msgs: &[(&str, &str, i64)],
    wm_every: usize,
) -> (Pipeline, Vec<WindowResult<String, i64>>) {
    let store = OffsetStore::in_memory();
    let mut src = MemorySource::new(topic(msgs), &store);
    if wm_every > 0 {
        src = src.with_watermarks(wm_every, 0);
    }
    let mut sink = MemorySink::new();
    let mut p = Pipeline::new(cfg, store);
    let mut out = p
        .execute(&mut src, |v| v, |_| true, |k, _| k.clone(), &mut sink)
        .unwrap();
    out.sort_by(|a, b| (a.window_start, &a.key).cmp(&(b.window_start, &b.key)));
    (p, out)
}

fn triples(out: &[WindowResult<String, i64>]) -> Vec<(String, i64, i64, i64)> {
    out.iter()
        .map(|w| (w.key.clone(), w.window_start, w.window_end, w.aggregate))
        .collect()
}

const EVENTS: &[(&str, &str, i64)] = &[
    ("a", "1", 100),
    ("a", "2", 600),
    ("b", "5", 700),
    ("a", "4", 1100),
];

#[test]
fn pipeline_sliding_end_to_end() {
    let cfg = PipelineConfig {
        window: WindowKind::Sliding { slide_ms: 500 },
        window_ms: 1000,
        agg: AggregateFn::Sum,
        ..Default::default()
    };
    let (p, out) = run(cfg, EVENTS, 0);
    assert_eq!(
        triples(&out),
        vec![
            ("a".into(), -500, 500, 1),
            ("a".into(), 0, 1000, 3),
            ("b".into(), 0, 1000, 5),
            ("a".into(), 500, 1500, 6),
            ("b".into(), 500, 1500, 5),
            ("a".into(), 1000, 2000, 4),
        ]
    );
    assert_eq!(p.stats.windows_closed, 6);
    assert_eq!(p.offsets.snapshot().get(&0), Some(&3));
}

#[test]
fn pipeline_session_end_to_end_with_watermarks() {
    let cfg = PipelineConfig {
        window: WindowKind::Session { gap_ms: 300 },
        agg: AggregateFn::Count,
        ..Default::default()
    };
    let msgs = [
        ("u", "x", 100),
        ("u", "x", 300),
        ("v", "x", 350),
        ("u", "x", 1000),
        ("u", "x", 1200),
        ("v", "x", 2000),
    ];
    let (p, out) = run(cfg, &msgs, 1);
    assert_eq!(
        triples(&out),
        vec![
            ("u".into(), 100, 600, 2),
            ("v".into(), 350, 650, 1),
            ("u".into(), 1000, 1500, 2),
            ("v".into(), 2000, 2300, 1),
        ]
    );
    assert_eq!(p.stats.records_in, 6);
    assert_eq!(p.offsets.snapshot().get(&0), Some(&5));
}

#[test]
fn invalid_window_configs_are_rejected() {
    for window in [
        WindowKind::Sliding { slide_ms: 0 },
        WindowKind::Sliding { slide_ms: 2000 },
        WindowKind::Session { gap_ms: 0 },
    ] {
        let cfg = PipelineConfig {
            window,
            ..Default::default()
        };
        let store = OffsetStore::in_memory();
        let mut src = MemorySource::new(topic(EVENTS), &store);
        let mut sink = MemorySink::new();
        let mut p = Pipeline::new(cfg, store);
        assert!(
            p.execute(&mut src, |v| v, |_| true, |k, _| k.clone(), &mut sink)
                .is_err(),
            "{window:?}"
        );
    }
}

type Results = Vec<WindowResult<String, i64>>;

fn checkpoint_then_restore(window: WindowKind) -> (Results, Results) {
    let dir = tempdir().unwrap();
    let cfg = PipelineConfig {
        window,
        window_ms: 1000,
        agg: AggregateFn::Sum,
        checkpoint_every: Some(3),
        ..Default::default()
    };
    let msgs = [("a", "1", 100), ("a", "2", 200), ("b", "3", 300)];
    let store = OffsetStore::in_memory();
    let mut src = MemorySource::new(topic(&msgs), &store);
    let mut sink = MemorySink::new();
    let mut p = Pipeline::new(cfg.clone(), store).with_checkpoint_dir(dir.path());
    let mut first = p
        .execute(&mut src, |v| v, |_| true, |k, _| k.clone(), &mut sink)
        .unwrap();
    assert_eq!(p.stats.checkpoints, 1);

    let mut p2 = Pipeline::new(
        PipelineConfig {
            checkpoint_every: None,
            ..cfg
        },
        OffsetStore::in_memory(),
    );
    assert_eq!(p2.restore_from_checkpoint_dir(dir.path()).unwrap(), Some(0));
    let empty = InMemoryTopic::new("e", 1);
    let mut src2 = MemorySource::new(empty, &p2.offsets);
    let mut sink2 = MemorySink::new();
    let mut second = p2
        .execute(
            &mut src2,
            |v: String| v,
            |_| true,
            |k: &String, _| k.clone(),
            &mut sink2,
        )
        .unwrap();
    assert!(p2.pending_sliding_state.is_none() && p2.pending_session_state.is_none());
    for v in [&mut first, &mut second] {
        v.sort_by(|a, b| (a.window_start, &a.key).cmp(&(b.window_start, &b.key)));
    }
    (first, second)
}

#[test]
fn sliding_state_survives_checkpoint_restore() {
    let (first, restored) = checkpoint_then_restore(WindowKind::Sliding { slide_ms: 500 });
    assert_eq!(triples(&first), triples(&restored));
    assert_eq!(restored.len(), 4); // a,b × {[-500,500), [0,1000)}
}

#[test]
fn session_state_survives_checkpoint_restore() {
    let (first, restored) = checkpoint_then_restore(WindowKind::Session { gap_ms: 500 });
    assert_eq!(triples(&first), triples(&restored));
    assert_eq!(
        triples(&restored),
        vec![("a".into(), 100, 700, 3), ("b".into(), 300, 800, 3)]
    );
}

#[test]
fn restore_rejects_snapshot_of_other_window_kind() {
    let dir = tempdir().unwrap();
    let cfg = PipelineConfig {
        window: WindowKind::Session { gap_ms: 500 },
        checkpoint_every: Some(1),
        ..Default::default()
    };
    let store = OffsetStore::in_memory();
    let mut src = MemorySource::new(topic(&[("a", "1", 1)]), &store);
    let mut sink = MemorySink::new();
    let mut p = Pipeline::new(cfg, store).with_checkpoint_dir(dir.path());
    p.execute(&mut src, |v| v, |_| true, |k, _| k.clone(), &mut sink)
        .unwrap();

    let mut p2 = Pipeline::new(PipelineConfig::default(), OffsetStore::in_memory());
    p2.restore_from_checkpoint_dir(dir.path()).unwrap();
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
    assert!(err.to_string().contains("session"), "{err}");
}

#[test]
fn tumbling_allowed_lateness_refires_in_pipeline() {
    let cfg = PipelineConfig {
        agg: AggregateFn::Sum,
        allowed_lateness_ms: 1000,
        auto_watermark: true,
        ..Default::default()
    };
    // t=1500 avança WM → dispara [0,1000)=1; t=900 é late aceito → re-fire 1+10.
    let msgs = [("k", "1", 100), ("k", "2", 1500), ("k", "10", 900)];
    let (p, out) = run(cfg, &msgs, 0);
    let w0: Vec<i64> = out
        .iter()
        .filter(|w| w.window_start == 0)
        .map(|w| w.aggregate)
        .collect();
    assert_eq!(w0, vec![1, 11], "disparo + update-on-late");
    assert_eq!(p.stats.late_firings, 1);
    assert_eq!(p.stats.late_accepted, 1);
    assert_eq!(p.stats.late_dropped, 0);
    assert_eq!(out.iter().filter(|w| w.window_start == 1000).count(), 1);
}

// ------------------------------------------------------------------- CLI

fn bin() -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_stream-engine"));
    c.env("RUST_LOG", "warn");
    c
}

fn cli_run(extra: &[&str]) -> (bool, String, String) {
    let dir = tempdir().unwrap();
    let input = dir.path().join("in.jsonl");
    let mut f = std::fs::File::create(&input).unwrap();
    for (k, t) in [("a", 100), ("a", 200), ("b", 300), ("a", 1100)] {
        writeln!(f, r#"{{"key":"{k}","value":1,"event_time":{t}}}"#).unwrap();
    }
    let out = bin()
        .args(["run", "-i"])
        .arg(&input)
        .arg("--offsets")
        .arg(dir.path().join("off.json"))
        .args(["--print", "json"])
        .args(extra)
        .output()
        .unwrap();
    (
        out.status.success(),
        String::from_utf8_lossy(&out.stdout).into_owned(),
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

#[test]
fn cli_default_is_tumbling() {
    let (ok, stdout, err) = cli_run(&[]);
    assert!(ok, "{err}");
    assert!(stdout.contains("ok: windows=3"), "{stdout}");
    assert!(stdout.contains("window: tumbling"), "{stdout}");
}

#[test]
fn cli_sliding_window() {
    let (ok, stdout, err) = cli_run(&[
        "--window",
        "sliding",
        "--window-ms",
        "1000",
        "--slide-ms",
        "500",
    ]);
    assert!(ok, "{err}");
    // a: [-500,500),[0,1000),[500,1500),[1000,2000); b: [-500,500),[0,1000)
    assert!(stdout.contains("ok: windows=6"), "{stdout}");
    assert!(stdout.contains("window: sliding(slide_ms=500)"), "{stdout}");
}

#[test]
fn cli_session_window() {
    let (ok, stdout, err) = cli_run(&["--window", "session", "--session-gap-ms", "500"]);
    assert!(ok, "{err}");
    // a: {100,200} e {1100}; b: {300}
    assert!(stdout.contains("ok: windows=3"), "{stdout}");
    assert!(
        stdout.contains(r#""window_start":100,"window_end":700"#),
        "{stdout}"
    );
}

#[test]
fn cli_window_flag_errors() {
    for args in [
        &["--window", "sliding"][..],
        &["--window", "sliding", "--slide-ms", "5000"][..],
        &["--window", "session"][..],
        &["--window", "hopping"][..],
    ] {
        let (ok, stdout, _) = cli_run(args);
        assert!(!ok, "{args:?} deveria falhar: {stdout}");
    }
}

#[test]
fn cli_validate_shows_window_kind() {
    let dir = tempdir().unwrap();
    let cfg = dir.path().join("s.toml");
    std::fs::write(&cfg, "window = \"session\"\nsession_gap_ms = 250\n").unwrap();
    let out = bin().args(["validate", "-c"]).arg(&cfg).output().unwrap();
    assert!(out.status.success());
    assert!(String::from_utf8_lossy(&out.stdout).contains("window=session(gap_ms=250)"));
    std::fs::write(&cfg, "window = \"sliding\"\n").unwrap();
    let out = bin().args(["validate", "-c"]).arg(&cfg).output().unwrap();
    assert!(!out.status.success());
}

#[test]
fn pipeline_sliding_rejects_excessive_pane_count() {
    let cfg = PipelineConfig {
        window: WindowKind::Sliding { slide_ms: 1 },
        window_ms: 1_000_000,
        ..Default::default()
    };
    let store = OffsetStore::in_memory();
    let mut src = MemorySource::new(topic(EVENTS), &store);
    let mut sink = MemorySink::new();
    let mut p = Pipeline::new(cfg, store);
    let err = p
        .execute(&mut src, |v| v, |_| true, |k, _| k.clone(), &mut sink)
        .unwrap_err();
    assert!(err.to_string().contains("janelas por evento"), "{err}");
    assert!(sink.results.is_empty());
}

#[test]
fn pipeline_session_restore_continues_checkpoint_numbering() {
    let dir = tempdir().unwrap();
    let cfg = PipelineConfig {
        window: WindowKind::Session { gap_ms: 500 },
        agg: AggregateFn::Sum,
        checkpoint_every: Some(3),
        ..Default::default()
    };
    let msgs = [
        ("a", "1", 100),
        ("a", "2", 200),
        ("b", "3", 300),
        ("a", "4", 400),
    ];
    let store = OffsetStore::in_memory();
    let mut src = MemorySource::new(topic(&msgs[..3]), &store);
    let mut sink = MemorySink::new();
    let mut p = Pipeline::new(cfg.clone(), store).with_checkpoint_dir(dir.path());
    p.execute(&mut src, |v| v, |_| true, |k, _| k.clone(), &mut sink)
        .unwrap();

    let mut p2 = Pipeline::new(
        PipelineConfig {
            checkpoint_every: Some(1),
            ..cfg
        },
        OffsetStore::in_memory(),
    )
    .with_checkpoint_dir(dir.path());
    assert_eq!(p2.restore_from_checkpoint_dir(dir.path()).unwrap(), Some(0));
    let mut src2 = MemorySource::new(topic(&msgs), &p2.offsets);
    let mut sink2 = MemorySink::new();
    let mut out = p2
        .execute(&mut src2, |v| v, |_| true, |k, _| k.clone(), &mut sink2)
        .unwrap();
    out.sort_by(|a, b| (a.window_start, &a.key).cmp(&(b.window_start, &b.key)));
    // Só o 4º record foi lido; a sessão "a" restaurada absorveu t=400.
    assert_eq!(p2.stats.records_in, 1);
    assert_eq!(
        triples(&out),
        vec![("a".into(), 100, 900, 7), ("b".into(), 300, 800, 3)]
    );
    // O novo checkpoint é o 1 (não sobrescreve o 0 restaurado) e vira o mais recente.
    let latest = stream_engine::checkpoint::latest_snapshot(dir.path())
        .unwrap()
        .unwrap();
    assert!(latest.ends_with("chk-1.json"), "{}", latest.display());
    let snap = stream_engine::checkpoint::read_snapshot(&latest).unwrap();
    assert_eq!(snap.committed_offsets.get(&0), Some(&3));
}
