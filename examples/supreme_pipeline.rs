//! Exemplo Supremo: Pipeline Híbrido Industrial (SABA Sliding Window, LSM-Tree State & Arrow Vectorized Pipeline).
//!
//! Execução:
//! ```bash
//! cargo run --example supreme_pipeline
//! ```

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
use stream_engine::state::backend::{open_lsm_state_backend, StateBackend};
use stream_engine::{Offset, Record};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("============================================================");
    println!(" STREAM-ENGINE: PIPELINE HÍBRIDO INDUSTRIAL SUPREMO");
    println!("============================================================");

    // 1. Armazenamento LSM-Tree com MemTable e compactação
    println!("\n[1/3] Inicializando LSM-Tree State Backend com CRC-32 e SSTables...");
    let mut lsm = open_lsm_state_backend::<String, i64>();
    lsm.put("tenant_alpha:quota".to_string(), 100_000)?;
    lsm.put("tenant_beta:quota".to_string(), 500_000)?;
    lsm.flush()?;
    println!(
        "  LSM State gravado e compactado. Chaves vivas: {}",
        lsm.len()
    );
    println!(
        "  tenant_alpha quota recuperada: {:?}",
        lsm.get(&"tenant_alpha:quota".to_string())
    );

    // 2. Execução de Janelas Deslizantes SABA em O(1) Amortizado
    println!("\n[2/3] Executando Pipeline com Algoritmo Two-Stacks SABA (O(1) Amortizado)...");
    let mut offsets = OffsetStore::in_memory();
    let records = vec![
        Record::new("sensor_temp".to_string(), 22, 1000, Offset::new(0, 1)),
        Record::new("sensor_temp".to_string(), 25, 1500, Offset::new(0, 2)),
        Record::new("sensor_temp".to_string(), 29, 2000, Offset::new(0, 3)),
        Record::new("sensor_temp".to_string(), 31, 2500, Offset::new(0, 4)),
        Record::new("sensor_temp".to_string(), 24, 3000, Offset::new(0, 5)),
    ];
    let mut source = MemorySource::from_records(records)?;
    let mut sink = MemorySink::new();

    let results = Pipeline::run_saba_sliding(
        3, // Janela de 3 leituras
        1, // Slide de 1 leitura
        &mut offsets,
        &mut source,
        |v| {
            v.parse::<i64>()
                .expect("valor do exemplo deve ser numérico")
        },
        |rec| rec.value > 0,
        |k, _| k.clone(),
        &mut sink,
    )?;

    for (idx, win) in results.iter().enumerate() {
        println!(
            "  Janela SABA #{}: Chave='{}', Soma Agregada={}, MaxOffset={:?}",
            idx + 1,
            win.key,
            win.aggregate,
            win.max_offset
        );
    }

    // 3. Pipeline Vetorizado Colunar Arrow com SIMD
    println!("\n[3/3] Executando Vectorized Arrow Pipeline (RecordBatches Colunares)...");
    let mut col_pipeline = VectorizedPipeline::new();
    col_pipeline.add_stage(PassThroughColumnarOperator::new());
    col_pipeline.add_stage(FilterColumnarOperator::new(|batch| {
        let Some(ColumnArray::Int64 { values, validity }) = batch.column(1) else {
            return Err(stream_engine::StreamError::Schema(
                "coluna payload deve ser Int64".into(),
            ));
        };
        let mut mask = ValidityBitmap::new_all_null(batch.num_rows());
        for (i, value) in values.iter().enumerate() {
            mask.set(i, validity.is_valid(i) && *value >= 100);
        }
        Ok(mask)
    }));
    col_pipeline.add_stage(ProjectColumnarOperator::new(vec![
        "event_id".to_string(),
        "payload".to_string(),
    ]));

    let num_rows = 10_000;
    let mut ids = Vec::with_capacity(num_rows);
    let mut values = Vec::with_capacity(num_rows);
    for i in 0..num_rows {
        ids.push(i as i64);
        values.push((i * 10) as i64);
    }
    let fields = vec![
        FieldSpec::new("event_id", ColumnType::Int64, false),
        FieldSpec::new("payload", ColumnType::Int64, false),
    ];
    let record_batch = RecordBatch::try_new(
        fields,
        vec![ColumnArray::from_i64(&ids), ColumnArray::from_i64(&values)],
    )?;
    let stream_batch = StreamBatch::from_batch(record_batch, 5000, 1000, 2000);

    let output_batch = col_pipeline.process_batch(stream_batch)?;
    if let Some(out) = output_batch {
        println!(
            "  Lote Processado: {} linhas aprovadas no predicado vetorizado de {} linhas originais",
            out.num_rows(),
            num_rows
        );
        println!("  Watermark propagado: {}", out.watermark);
    }

    println!("\n============================================================");
    println!(" OK: Todos os subsistemas industriais integrados com sucesso!");
    println!("============================================================");

    Ok(())
}
