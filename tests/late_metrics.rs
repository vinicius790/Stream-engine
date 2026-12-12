//! Eventos atrasados chegam às métricas do runtime (`late_records_dropped/accepted`).

use stream_engine::error::Result;
use stream_engine::pipeline::{RuntimeConfig, StreamRuntime};
use stream_engine::sink::Sink;
use stream_engine::source::FileSource;
use stream_engine::types::WindowResult;
use stream_engine::OffsetStore;

struct NullSink;

impl Sink<String, i64> for NullSink {
    fn invoke(&mut self, _result: &WindowResult<String, i64>) -> Result<()> {
        Ok(())
    }
}

/// Executa o runtime sobre `events` (event_time em ms) e devolve (descartados, aceitos).
fn run(name: &str, allowed_lateness_ms: i64, events: &[i64]) -> (u64, u64) {
    let dir = std::env::temp_dir().join(format!("se-late-{}-{name}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let input = dir.join("in.jsonl");
    let lines: Vec<String> = events
        .iter()
        .map(|t| format!("{{\"key\":\"k\",\"value\":1,\"event_time\":{t}}}"))
        .collect();
    std::fs::write(&input, lines.join("\n") + "\n").unwrap();

    let config = RuntimeConfig {
        window_ms: 1000,
        allowed_lateness_ms,
        auto_watermark: true,
        ..RuntimeConfig::default()
    };
    let offsets_path = dir.join("offsets.json");
    let store = OffsetStore::open(&offsets_path).unwrap();
    let mut runtime = StreamRuntime::new(config, store);
    let offsets = runtime.offsets.clone();
    let mut source = FileSource::open(&input, &offsets).unwrap();
    runtime.execute(&mut source, &mut NullSink).unwrap();
    let snap = runtime.metrics.snapshot();
    std::fs::remove_dir_all(&dir).ok();
    (snap.late_records_dropped, snap.late_records_accepted)
}

#[test]
fn late_record_after_window_purge_is_counted_as_dropped() {
    // t=5000 avança o watermark além da janela [0,1000); t=100 chega atrasado e é descartado.
    assert_eq!(run("drop", 0, &[100, 5000, 100]), (1, 0));
}

#[test]
fn late_record_within_allowed_lateness_is_counted_as_accepted() {
    // t=1500 dispara a janela [0,1000), retida por 2000 ms; t=200 é aceito como late update.
    assert_eq!(run("accept", 2000, &[100, 1500, 200]), (0, 1));
}

#[test]
fn in_order_stream_has_no_late_records() {
    assert_eq!(run("ordered", 0, &[100, 200, 1500, 2500]), (0, 0));
}
