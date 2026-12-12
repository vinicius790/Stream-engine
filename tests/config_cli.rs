//! Testes de config (TOML/JSON), CLI (`run --config`, `validate`, `bench`) e
//! extensões do Pipeline (flat_map, side output de late, commit por janela).

use std::io::Write;
use std::process::Command;
use stream_engine::config::FileConfig;
use stream_engine::offset::OffsetStore;
use stream_engine::operator::AggregateFn;
use stream_engine::pipeline::{Pipeline, PipelineConfig};
use stream_engine::sink::MemorySink;
use stream_engine::source::{InMemoryTopic, MemorySource, TopicMessage};
use tempfile::tempdir;

fn bin() -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_stream-engine"));
    c.env("RUST_LOG", "warn");
    c
}

fn write_input(path: &std::path::Path) {
    let mut f = std::fs::File::create(path).unwrap();
    for (k, t) in [("a", 100), ("a", 200), ("b", 300), ("a", 1100)] {
        writeln!(f, r#"{{"key":"{k}","value":1,"event_time":{t}}}"#).unwrap();
    }
}

#[test]
fn config_load_toml_and_json_files() {
    let dir = tempdir().unwrap();
    let t = dir.path().join("p.toml");
    std::fs::write(&t, "window_ms = 250\nagg = \"sum\"\n").unwrap();
    let c = FileConfig::load(&t).unwrap();
    assert_eq!(c.to_pipeline_config().window_ms, 250);
    assert_eq!(c.to_pipeline_config().agg, AggregateFn::Sum);

    let j = dir.path().join("p.json");
    std::fs::write(&j, r#"{"window_ms": 0}"#).unwrap();
    assert!(FileConfig::load(&j).is_err(), "window_ms=0 deve falhar");
}

#[test]
fn cli_run_with_config_and_print() {
    let dir = tempdir().unwrap();
    let input = dir.path().join("in.jsonl");
    write_input(&input);
    let cfg = dir.path().join("p.toml");
    std::fs::write(
        &cfg,
        format!(
            "window_ms = 1000\nagg = \"count\"\noffsets = {:?}\noutput = {:?}\n[source]\nkind = \"file\"\npath = {:?}\n",
            dir.path().join("off.json"),
            dir.path().join("out.jsonl"),
            input
        ),
    )
    .unwrap();
    let out = bin()
        .args(["run", "--config"])
        .arg(&cfg)
        .args(["--print", "json"])
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(stdout.contains("ok: windows=3"), "{stdout}");
    assert!(stdout.contains("committed={0: 3}"), "{stdout}");
    assert!(stdout.contains("offset_commits="), "{stdout}");
    let written = std::fs::read_to_string(dir.path().join("out.jsonl")).unwrap();
    assert_eq!(written.lines().count(), 3);
}

#[test]
fn cli_run_requires_output_or_print() {
    let dir = tempdir().unwrap();
    let input = dir.path().join("in.jsonl");
    write_input(&input);
    let out = bin().args(["run", "-i"]).arg(&input).output().unwrap();
    assert!(!out.status.success());
}

#[test]
fn cli_validate_ok_and_missing_input() {
    let dir = tempdir().unwrap();
    let input = dir.path().join("in.jsonl");
    write_input(&input);
    let good = dir.path().join("good.toml");
    std::fs::write(&good, format!("[source]\npath = {input:?}\n")).unwrap();
    let out = bin()
        .args(["validate", "--config"])
        .arg(&good)
        .output()
        .unwrap();
    assert!(out.status.success());
    assert!(String::from_utf8_lossy(&out.stdout).contains("valid: ok"));

    let bad = dir.path().join("bad.toml");
    std::fs::write(&bad, "[source]\npath = \"/definitely/not/here.jsonl\"\n").unwrap();
    let out = bin().args(["validate", "-c"]).arg(&bad).output().unwrap();
    assert!(!out.status.success());
}

#[test]
fn cli_bench_reports_throughput() {
    let out = bin()
        .args(["bench", "-n", "5000", "--keys", "4"])
        .output()
        .unwrap();
    assert!(out.status.success());
    let s = String::from_utf8_lossy(&out.stdout);
    assert!(s.contains("records/s"), "{s}");
    assert!(s.contains("records_in=5000"), "{s}");
}

fn topic(msgs: &[(&str, &str, i64)]) -> InMemoryTopic {
    let t = InMemoryTopic::new("t", 1);
    t.publish_batch(msgs.iter().map(|(k, v, ts)| TopicMessage::new(*k, *v, *ts)))
        .unwrap();
    t
}

#[test]
fn flat_map_splits_words_into_windows() {
    let offsets = OffsetStore::in_memory();
    let mut src = MemorySource::new(topic(&[("l1", "a b a", 10), ("l2", "b", 20)]), &offsets);
    let mut p = Pipeline::new(PipelineConfig::default(), offsets);
    let mut sink = MemorySink::new();
    let mut res = p
        .execute_flat(
            &mut src,
            |line: String| {
                line.split_whitespace()
                    .map(str::to_string)
                    .collect::<Vec<_>>()
            },
            |_| true,
            |_, w: &String| w.clone(),
            &mut sink,
        )
        .unwrap();
    res.sort_by(|a, b| a.key.cmp(&b.key));
    assert_eq!(
        res.iter()
            .map(|r| (r.key.as_str(), r.aggregate))
            .collect::<Vec<_>>(),
        [("a", 2), ("b", 2)]
    );
    assert_eq!(p.stats.records_in, 2);
    assert_eq!(p.stats.records_expanded, 4);
    assert_eq!(p.offsets.committed(0), Some(1));
}

#[test]
fn late_side_output_and_per_window_commit() {
    let offsets = OffsetStore::in_memory();
    // WM a cada 2 records: após (100, 1500) WM=1500 fecha [0,1000); 50 chega atrasado.
    let mut src = MemorySource::new(
        topic(&[
            ("k", "1", 100),
            ("k", "1", 1500),
            ("k", "1", 50),
            ("k", "1", 2600),
        ]),
        &offsets,
    )
    .with_watermarks(2, 0);
    let mut p = Pipeline::new(PipelineConfig::default(), offsets).with_late_side_output();
    let mut sink = MemorySink::new();
    p.execute(&mut src, |v| v, |_| true, |k, _| k.clone(), &mut sink)
        .unwrap();
    let late = p.late_events.as_ref().unwrap();
    assert_eq!(p.stats.late_dropped as usize, late.len());
    assert_eq!(late.len(), 1, "{late:?}");
    assert_eq!(late[0].event_time, 50);
    assert_eq!(p.offsets.committed(0), Some(3));
    assert!(p.stats.offset_commits >= 1);
}

#[test]
fn cli_restore_checkpoint_requires_dir() {
    let out = bin()
        .args(["run", "--restore-checkpoint", "--print", "human", "-i"])
        .arg("/tmp/does-not-matter.jsonl")
        .output()
        .unwrap();
    assert!(!out.status.success());
    let err = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stderr),
        String::from_utf8_lossy(&out.stdout)
    );
    assert!(
        err.contains("restore-checkpoint") || err.contains("checkpoint-dir"),
        "{err}"
    );
}

#[test]
fn cli_restore_checkpoint_e2e() {
    let dir = tempdir().unwrap();
    let input = dir.path().join("in.jsonl");
    write_input(&input);
    let chk = dir.path().join("chk");
    std::fs::create_dir_all(&chk).unwrap();
    let off1 = dir.path().join("off1.json");
    let out1 = dir.path().join("out1.jsonl");

    let first = bin()
        .args(["run", "--source", "file", "-i"])
        .arg(&input)
        .args(["-o"])
        .arg(&out1)
        .args(["--offsets"])
        .arg(&off1)
        .args(["--window-ms", "1000", "--checkpoint-dir"])
        .arg(&chk)
        .args(["--checkpoint-every", "2", "--print", "human"])
        .output()
        .unwrap();
    assert!(
        first.status.success(),
        "first: {}",
        String::from_utf8_lossy(&first.stderr)
    );
    let snaps: Vec<_> = std::fs::read_dir(&chk)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_name().to_string_lossy().starts_with("chk-"))
        .collect();
    assert!(!snaps.is_empty(), "expected chk-*.json after first run");

    let off2 = dir.path().join("off2.json");
    let out2 = dir.path().join("out2.jsonl");
    let second = bin()
        .args(["run", "--source", "file", "-i"])
        .arg(&input)
        .args(["-o"])
        .arg(&out2)
        .args(["--offsets"])
        .arg(&off2)
        .args(["--window-ms", "1000", "--checkpoint-dir"])
        .arg(&chk)
        .args(["--restore-checkpoint", "--print", "human"])
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&second.stdout);
    assert!(
        second.status.success(),
        "second: {}",
        String::from_utf8_lossy(&second.stderr)
    );
    assert!(stdout.contains("restored checkpoint id="), "{stdout}");
    assert!(stdout.contains("records_in=0"), "{stdout}");
    assert!(stdout.contains("committed={0: 3}"), "{stdout}");

    let mut first_lines: Vec<_> = std::fs::read_to_string(&out1)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect();
    let mut second_lines: Vec<_> = std::fs::read_to_string(&out2)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect();
    first_lines.sort();
    second_lines.sort();
    assert_eq!(
        second_lines, first_lines,
        "restore deve reutilizar o estado checkpointado sem replay"
    );
}
