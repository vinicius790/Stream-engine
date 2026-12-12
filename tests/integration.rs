//! Testes de integração do stream-engine.

use std::io::Write;
use stream_engine::checkpoint::CheckpointCoordinator;
use stream_engine::offset::OffsetStore;
use stream_engine::operator::{filter, key_by, map, AggregateFn, TumblingWindow};
use stream_engine::pipeline::{run_word_count_pipeline, Pipeline, PipelineConfig};
use stream_engine::sink::{FileSink, MemorySink, Sink};
use stream_engine::source::{drain_records, FileSource, InMemoryTopic, MemorySource, TopicMessage};
use stream_engine::types::{Offset, Record};
use stream_engine::watermark::{EventTimeliness, WatermarkTracker};
use tempfile::{tempdir, NamedTempFile};

#[test]
fn at_least_once_file_resume() {
    let dir = tempdir().unwrap();
    let input = dir.path().join("in.jsonl");
    {
        let mut f = std::fs::File::create(&input).unwrap();
        for (k, v, t) in [("a", 1, 100), ("a", 1, 200), ("b", 1, 300), ("a", 1, 1100)] {
            writeln!(f, r#"{{"key":"{k}","value":{v},"event_time":{t}}}"#).unwrap();
        }
    }
    let offsets_path = dir.path().join("offsets.json");
    let out1 = dir.path().join("out1.jsonl");

    {
        let store = OffsetStore::open(&offsets_path).unwrap();
        assert_eq!(store.next_offset(0), 0);
        let mut source = FileSource::open(&input, &store).unwrap();
        let mut sink = FileSink::create(&out1).unwrap();
        let mut pipeline = Pipeline::new(
            PipelineConfig {
                window_ms: 1000,
                agg: AggregateFn::Count,
                ..Default::default()
            },
            store,
        );
        let wins = pipeline
            .execute(&mut source, |v| v, |_| true, |k, _| k.clone(), &mut sink)
            .unwrap();
        assert_eq!(pipeline.stats.records_in, 4);
        assert!(wins.len() >= 2);
        assert_eq!(pipeline.offsets.committed(0), Some(3));
    }

    let out2 = dir.path().join("out2.jsonl");
    {
        let store = OffsetStore::open(&offsets_path).unwrap();
        assert_eq!(store.next_offset(0), 4);
        let mut source = FileSource::open(&input, &store).unwrap();
        let mut sink = FileSink::create(&out2).unwrap();
        let mut pipeline = Pipeline::new(
            PipelineConfig {
                window_ms: 1000,
                agg: AggregateFn::Count,
                ..Default::default()
            },
            store,
        );
        let wins = pipeline
            .execute(&mut source, |v| v, |_| true, |k, _| k.clone(), &mut sink)
            .unwrap();
        assert_eq!(pipeline.stats.records_in, 0);
        assert!(wins.is_empty());
    }
}

#[test]
fn tumbling_sum_via_pipeline() {
    let topic = InMemoryTopic::new("sales", 1);
    topic
        .publish_batch([
            TopicMessage::new("shop", "10", 50),
            TopicMessage::new("shop", "7", 80),
            TopicMessage::new("shop", "3", 1200),
        ])
        .unwrap();
    let store = OffsetStore::in_memory();
    let mut source = MemorySource::new(topic, &store);
    let mut sink = MemorySink::new();
    let mut pipeline = Pipeline::new(
        PipelineConfig {
            window_ms: 1000,
            agg: AggregateFn::Sum,
            ..Default::default()
        },
        store,
    );
    let wins = pipeline
        .execute(&mut source, |v| v, |_| true, |k, _| k.clone(), &mut sink)
        .unwrap();
    let w0 = wins.iter().find(|w| w.window_start == 0).unwrap();
    assert_eq!(w0.aggregate, 17);
    let w1 = wins.iter().find(|w| w.window_start == 1000).unwrap();
    assert_eq!(w1.aggregate, 3);
}

#[test]
fn filter_map_key_by_helpers() {
    let records = vec![
        Record::new("u", 1i64, 10, Offset::new(0, 0)),
        Record::new("u", -5i64, 20, Offset::new(0, 1)),
        Record::new("u", 3i64, 30, Offset::new(0, 2)),
    ];
    let filtered = filter(records, |r| r.value > 0);
    let mapped = map(filtered, |v| v * 2);
    assert_eq!(mapped.len(), 2);
    let mut op = TumblingWindow::new(1000, AggregateFn::Sum);
    for r in &mapped {
        let _ = op.on_record(r);
    }
    let out = op.close_all_sorted();
    assert_eq!(out[0].aggregate, 8);
}

#[test]
fn key_by_rekey() {
    let records = vec![
        Record::new("user:alice", 1i64, 1, Offset::new(0, 0)),
        Record::new("user:bob", 1i64, 1, Offset::new(0, 1)),
        Record::new("user:alice", 1i64, 2, Offset::new(0, 2)),
    ];
    let keyed = key_by(records, |k| k.split(':').nth(1).unwrap().to_string());
    let mut op = TumblingWindow::new(1000, AggregateFn::Count);
    for r in &keyed {
        let _ = op.on_record(r);
    }
    let out = op.close_all_sorted();
    assert_eq!(out.iter().find(|w| w.key == "alice").unwrap().aggregate, 2);
    assert_eq!(out.iter().find(|w| w.key == "bob").unwrap().aggregate, 1);
}

#[test]
fn memory_topic_resume() {
    let topic = InMemoryTopic::new("t", 1);
    for i in 0..5 {
        topic
            .publish(TopicMessage::new(format!("k{i}"), format!("{i}"), i * 100))
            .unwrap();
    }
    let mut store = OffsetStore::in_memory();
    store.commit(Offset::new(0, 1)).unwrap(); // next = 2
    let mut src = MemorySource::new(topic, &store);
    let recs = drain_records(&mut src).unwrap();
    assert_eq!(recs.len(), 3);
    assert_eq!(recs[0].offset.offset, 2);
}

#[test]
fn late_event_dropped() {
    let mut op = TumblingWindow::new(1000, AggregateFn::Count).with_lateness(0, 0);
    let _ = op.on_watermark(5000);
    let late = Record::new("k", 1i64, 100, Offset::new(0, 0));
    assert!(op.on_record_no_auto_wm(&late).is_empty());
    assert_eq!(op.watermark.late_dropped, 1);
}

#[test]
fn commit_after_sink() {
    let topic = InMemoryTopic::new("t", 1);
    topic
        .publish_batch([
            TopicMessage::new("a", "1", 1),
            TopicMessage::new("a", "1", 2),
        ])
        .unwrap();
    let store = OffsetStore::in_memory();
    let mut source = MemorySource::new(topic, &store);
    let mut sink = MemorySink::new();
    let mut pipeline = Pipeline::new(
        PipelineConfig {
            window_ms: 1000,
            agg: AggregateFn::Count,
            ..Default::default()
        },
        store,
    );
    let _ = pipeline
        .execute(&mut source, |v| v, |_| true, |k, _| k.clone(), &mut sink)
        .unwrap();
    assert_eq!(pipeline.offsets.committed(0), Some(1));
    assert!(!sink.results.is_empty());
    sink.flush().unwrap();
}

#[test]
fn stub_checkpoint() {
    let mut coord = CheckpointCoordinator::new();
    let mut store = OffsetStore::in_memory();
    store.commit(Offset::new(0, 9)).unwrap();
    let b = coord.trigger(12345);
    let snap = coord.complete(b, &store, 4);
    assert_eq!(snap.barrier.checkpoint_id, 0);
    assert!(snap.note.contains("stub"));
}

#[test]
fn watermark_classify() {
    let mut w = WatermarkTracker::new(100);
    w.advance(1000);
    assert_eq!(
        w.classify(&Record::new("k", 1, 1000, Offset::new(0, 0))),
        EventTimeliness::OnTime
    );
    assert_eq!(
        w.classify(&Record::new("k", 1, 950, Offset::new(0, 1))),
        EventTimeliness::LateButAccepted
    );
    assert_eq!(
        w.classify(&Record::new("k", 1, 800, Offset::new(0, 2))),
        EventTimeliness::Drop
    );
}

#[test]
fn word_count_helper() {
    let msgs = vec![
        TopicMessage::new("hello", "hello", 100),
        TopicMessage::new("world", "world", 200),
        TopicMessage::new("hello", "hello", 300),
        TopicMessage::new("hello", "hello", 1500),
    ];
    let stats = run_word_count_pipeline(msgs, 1000, OffsetStore::in_memory()).unwrap();
    assert!(stats.run.records_in >= 4);
    assert!(!stats.results.is_empty());
}

#[test]
fn file_ignores_comments() {
    let mut f = NamedTempFile::new().unwrap();
    writeln!(f, "# comentario").unwrap();
    writeln!(f).unwrap();
    writeln!(f, r#"{{"key":"x","value":1,"event_time":1}}"#).unwrap();
    f.flush().unwrap();
    let store = OffsetStore::in_memory();
    let mut src = FileSource::open(f.path(), &store).unwrap();
    let recs = drain_records(&mut src).unwrap();
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].key, "x");
}

#[test]
fn pipeline_filter_drops() {
    let topic = InMemoryTopic::new("t", 1);
    topic
        .publish_batch([
            TopicMessage::new("a", "1", 10),
            TopicMessage::new("b", "skip", 20),
            TopicMessage::new("a", "1", 30),
        ])
        .unwrap();
    let store = OffsetStore::in_memory();
    let mut source = MemorySource::new(topic, &store);
    let mut sink = MemorySink::new();
    let mut pipeline = Pipeline::new(
        PipelineConfig {
            window_ms: 1000,
            agg: AggregateFn::Count,
            ..Default::default()
        },
        store,
    );
    let wins = pipeline
        .execute(
            &mut source,
            |v| v,
            |r| r.value != "skip",
            |k, _| k.clone(),
            &mut sink,
        )
        .unwrap();
    assert_eq!(pipeline.stats.records_filtered, 1);
    let a = wins.iter().find(|w| w.key == "a").unwrap();
    assert_eq!(a.aggregate, 2);
}

fn three_msgs_topic() -> InMemoryTopic {
    let topic = InMemoryTopic::new("t", 1);
    topic
        .publish_batch([
            TopicMessage::new("a", "1", 10),
            TopicMessage::new("b", "2", 20),
            TopicMessage::new("a", "3", 30),
        ])
        .unwrap();
    topic
}

#[test]
fn all_filtered_still_commits_offsets() {
    let topic = three_msgs_topic();
    let store = OffsetStore::in_memory();
    let mut source = MemorySource::new(topic.clone(), &store);
    let mut sink = MemorySink::new();
    let mut pipeline = Pipeline::new(PipelineConfig::default(), store);
    let wins = pipeline
        .execute(&mut source, |v| v, |_| false, |k, _| k.clone(), &mut sink)
        .unwrap();
    assert!(wins.is_empty());
    assert_eq!(pipeline.stats.records_filtered, 3);
    assert_eq!(pipeline.offsets.committed(0), Some(2));
    // Restart: nada a reprocessar.
    let mut again = MemorySource::new(topic, &pipeline.offsets);
    assert!(drain_records(&mut again).unwrap().is_empty());
}

#[test]
fn operator_order_filter_sees_original_key() {
    let topic = three_msgs_topic();
    let store = OffsetStore::in_memory();
    let mut source = MemorySource::new(topic, &store);
    let mut sink = MemorySink::new();
    let mut pipeline = Pipeline::new(PipelineConfig::default(), store);
    let wins = pipeline
        .execute(
            &mut source,
            |v| v,
            |r| r.key == "a", // chave original, antes do rekey
            |_, _| "all".to_string(),
            &mut sink,
        )
        .unwrap();
    assert_eq!(pipeline.stats.records_filtered, 1);
    assert!(wins.iter().all(|w| w.key == "all"));
    assert_eq!(wins.iter().map(|w| w.aggregate).sum::<i64>(), 2);
}

#[test]
fn checkpoint_dir_writes_json() {
    let dir = tempdir().unwrap();
    let topic = three_msgs_topic();
    let store = OffsetStore::in_memory();
    let mut source = MemorySource::new(topic, &store).with_watermarks(1, 0);
    let mut sink = MemorySink::new();
    let mut pipeline = Pipeline::new(
        PipelineConfig {
            checkpoint_every: Some(1),
            ..Default::default()
        },
        store,
    )
    .with_checkpoint_dir(dir.path());
    pipeline
        .execute(&mut source, |v| v, |_| true, |k, _| k.clone(), &mut sink)
        .unwrap();
    assert!(pipeline.stats.checkpoints >= 1);
    let files: Vec<_> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|x| x == "json"))
        .collect();
    assert_eq!(files.len() as u64, pipeline.stats.checkpoints);
    let v: serde_json::Value = serde_json::from_slice(&std::fs::read(&files[0]).unwrap()).unwrap();
    assert!(v.get("barrier").is_some());
}

#[test]
fn socket_accept_once_roundtrip() {
    use stream_engine::source::SocketSource;
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let client = std::thread::spawn(move || {
        SocketSource::send_lines(
            addr,
            &[
                r#"{"key":"a","value":"1","event_time":5}"#,
                "# comment",
                "",
                r#"{"key":"b","value":"2","event_time":7}"#,
            ],
        )
        .unwrap();
    });
    let store = OffsetStore::in_memory();
    let mut src = SocketSource::accept_from(&listener, &store).unwrap();
    client.join().unwrap();
    let recs = drain_records(&mut src).unwrap();
    assert_eq!(recs.len(), 2);
    assert_eq!(recs[0].key, "a");
    assert_eq!(recs[1].key, "b");
}
