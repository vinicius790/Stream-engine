//! Testes de Integração Suprema da Expansão Industrial:
//! 1. LsmStateBackend com MemTable, SSTables, CRC32 e compactação de tombstones.
//! 2. Pipeline::run_saba_sliding com algoritmo Two-Stacks O(1) amortizado.
//! 3. VectorizedPipeline colunar Arrow-style com filtros SIMD, projeção e agregação em lote.

use stream_engine::columnar::abi::{
    FilterColumnarOperator, PassThroughColumnarOperator, ProjectColumnarOperator, StreamBatch,
};
use stream_engine::columnar::arrow_batch::{
    ColumnArray, ColumnType, FieldSpec, RecordBatch, ValidityBitmap,
};
use stream_engine::columnar::executor::VectorizedPipeline;
use stream_engine::offset::OffsetStore;
use stream_engine::pipeline::Pipeline;
use stream_engine::sink::MemorySink;
use stream_engine::source::MemorySource;
use stream_engine::state::backend::{open_lsm_state_backend, LsmStateBackend, StateBackend};
use stream_engine::{Offset, Record};

#[test]
fn test_lsm_state_backend_lifecycle_and_compaction() {
    let mut backend: LsmStateBackend<String, i64> = open_lsm_state_backend();

    // 1. Inserção e leitura
    assert!(backend.is_empty());
    assert_eq!(backend.put("user_100".to_string(), 42).unwrap(), None);
    assert_eq!(backend.put("user_200".to_string(), 99).unwrap(), None);
    assert_eq!(backend.len(), 2);
    assert_eq!(backend.get(&"user_100".to_string()), Some(&42));
    assert_eq!(backend.get(&"user_200".to_string()), Some(&99));

    // 2. Atualização e remoção (tombstone)
    assert_eq!(backend.put("user_100".to_string(), 43).unwrap(), Some(42));
    assert_eq!(backend.get(&"user_100".to_string()), Some(&43));

    assert_eq!(backend.remove(&"user_200".to_string()).unwrap(), Some(99));
    assert!(!backend.contains_key(&"user_200".to_string()));
    assert_eq!(backend.len(), 1);

    // 3. Flush e compactação
    backend.flush().unwrap();
    assert_eq!(backend.get(&"user_100".to_string()), Some(&43));
    assert!(backend.tree().segment_count() > 0);

    // 4. Limpeza
    backend.clear().unwrap();
    assert!(backend.is_empty());
    assert_eq!(backend.get(&"user_100".to_string()), None);
}

#[test]
fn test_pipeline_run_saba_sliding_end_to_end() {
    let mut offsets = OffsetStore::in_memory();
    let records = vec![
        Record::new("device_a".to_string(), 10, 100, Offset::new(0, 1)),
        Record::new("device_a".to_string(), 20, 200, Offset::new(0, 2)),
        Record::new("device_a".to_string(), 30, 300, Offset::new(0, 3)),
        Record::new("device_a".to_string(), 40, 400, Offset::new(0, 4)),
        Record::new("device_a".to_string(), 50, 500, Offset::new(0, 5)),
    ];
    let mut source = MemorySource::from_records(records).unwrap();
    let mut sink = MemorySink::new();

    // Janela de 3 elementos, slide de 1 elemento
    let results = Pipeline::run_saba_sliding(
        3,
        1,
        &mut offsets,
        &mut source,
        |v| v.parse::<i64>().expect("test value must be numeric"),
        |rec| rec.value > 0,
        |k, _| k.clone(),
        &mut sink,
    )
    .unwrap();

    // Com 5 registros e window=3, slide=1:
    // Janela 1: [10, 20, 30] -> soma = 60
    // Janela 2: [20, 30, 40] -> soma = 90
    // Janela 3: [30, 40, 50] -> soma = 120
    assert_eq!(results.len(), 3);
    assert_eq!(results[0].aggregate, 60);
    assert_eq!(results[1].aggregate, 90);
    assert_eq!(results[2].aggregate, 120);
    assert_eq!(offsets.committed(0), Some(4));

    assert_eq!(sink.results.len(), 3);
    assert_eq!(sink.results[0].aggregate, 60);
    assert_eq!(sink.results[1].aggregate, 90);
    assert_eq!(sink.results[2].aggregate, 120);
}

#[test]
fn test_vectorized_arrow_pipeline_execution() {
    let mut pipeline = VectorizedPipeline::new();

    // Estágio 1: PassThrough
    pipeline.add_stage(PassThroughColumnarOperator::new());

    // Estágio 2: Filtro (apenas valores pares na coluna 1)
    pipeline.add_stage(FilterColumnarOperator::new(|batch| {
        let Some(ColumnArray::Int64 { values, validity }) = batch.column(1) else {
            return Err(stream_engine::StreamError::Schema(
                "metric column must be Int64".into(),
            ));
        };
        let mut mask = ValidityBitmap::new_all_null(batch.num_rows());
        for (i, value) in values.iter().enumerate() {
            mask.set(i, validity.is_valid(i) && *value % 2 == 0);
        }
        Ok(mask)
    }));

    // Estágio 3: Projeção (mantém apenas coluna 'metric')
    pipeline.add_stage(ProjectColumnarOperator::new(vec!["metric".to_string()]));

    // Cria lote com 6 linhas
    let col_id = vec![1i64, 2, 3, 4, 5, 6];
    let col_metric = vec![10i64, 15, 20, 25, 30, 35]; // pares: 10, 20, 30
    let fields = vec![
        FieldSpec::new("id", ColumnType::Int64, false),
        FieldSpec::new("metric", ColumnType::Int64, false),
    ];
    let record_batch = RecordBatch::try_new(
        fields,
        vec![
            ColumnArray::from_i64(&col_id),
            ColumnArray::from_i64(&col_metric),
        ],
    )
    .unwrap();
    let stream_batch = StreamBatch::from_batch(record_batch, 1000, 100, 600);

    let output = pipeline.process_batch(stream_batch).unwrap();
    assert!(output.is_some());
    let res = output.unwrap();

    // Apenas 3 linhas (pares) e 1 coluna projetada
    assert_eq!(res.num_rows(), 3);
    assert_eq!(res.num_columns(), 1);
    assert_eq!(res.schema.field(0).unwrap().name, "metric");
    assert_eq!(res.watermark, 1000);

    let Some(ColumnArray::Int64 { values, .. }) = res.batch.column(0) else {
        panic!("metric column must be Int64");
    };
    assert_eq!(&values[..3], &[10, 20, 30]);

    // Valida avanço de watermark
    let adv = pipeline.advance_watermark(2000).unwrap();
    assert!(adv.is_empty());
    assert_eq!(pipeline.stats().current_watermark, 2000);
}

#[test]
fn test_saba_sliding_window_minmax_and_running_stats() {
    use stream_engine::operator::{MinMax, RunningStats, TwoStacksQueue};

    // Teste de MinMax
    let mut minmax_saba = TwoStacksQueue::new(|a: &MinMax<i64>, b: &MinMax<i64>| a.combine(b));
    minmax_saba.push(MinMax::new(100));
    minmax_saba.push(MinMax::new(25));
    minmax_saba.push(MinMax::new(300));
    minmax_saba.push(MinMax::new(5));

    assert_eq!(minmax_saba.query(), Some(MinMax { min: 5, max: 300 }));
    assert_eq!(minmax_saba.pop(), Some(MinMax { min: 100, max: 100 }));
    assert_eq!(minmax_saba.query(), Some(MinMax { min: 5, max: 300 }));
    assert_eq!(minmax_saba.pop(), Some(MinMax { min: 25, max: 25 }));
    assert_eq!(minmax_saba.query(), Some(MinMax { min: 5, max: 300 }));
    assert_eq!(minmax_saba.pop(), Some(MinMax { min: 300, max: 300 }));
    assert_eq!(minmax_saba.query(), Some(MinMax { min: 5, max: 5 }));

    // Teste de RunningStats (Welford)
    let mut stats_saba = TwoStacksQueue::new(|a: &RunningStats, b: &RunningStats| a.combine(b));
    for val in [10.0, 20.0, 30.0, 40.0, 50.0] {
        stats_saba.push(RunningStats::new(val));
    }
    let stats = stats_saba.query().unwrap();
    assert_eq!(stats.count, 5);
    assert!((stats.mean - 30.0).abs() < 1e-9);
    assert_eq!(stats.min, 10.0);
    assert_eq!(stats.max, 50.0);
    assert!((stats.sample_variance() - 250.0).abs() < 1e-9);

    // Remove dois mais antigos (10.0 e 20.0), restam 30, 40, 50 -> mean = 40.0
    stats_saba.pop();
    stats_saba.pop();
    let stats_after = stats_saba.query().unwrap();
    assert_eq!(stats_after.count, 3);
    assert!((stats_after.mean - 40.0).abs() < 1e-9);
    assert_eq!(stats_after.min, 30.0);
    assert_eq!(stats_after.max, 50.0);
}

#[test]
fn test_lsm_state_backend_scans_and_metrics() {
    let mut backend: LsmStateBackend<String, i64> = open_lsm_state_backend();

    // Insere chaves com prefixos
    backend.put("sensor:temp:01".to_string(), 21).unwrap();
    backend.put("sensor:temp:02".to_string(), 24).unwrap();
    backend.put("sensor:humidity:01".to_string(), 65).unwrap();
    backend.put("sensor:pressure:01".to_string(), 1013).unwrap();

    // Testa verificação de chaves e métricas
    assert!(backend.contains_key(&"sensor:temp:01".to_string()));
    assert_eq!(backend.len(), 4);

    let metrics = backend.metrics();
    assert_eq!(metrics.puts, 4);

    // Flush para disco / SSTables
    backend.flush().unwrap();
    assert_eq!(backend.get(&"sensor:temp:01".to_string()), Some(&21));
    assert_eq!(backend.get(&"sensor:pressure:01".to_string()), Some(&1013));
}
