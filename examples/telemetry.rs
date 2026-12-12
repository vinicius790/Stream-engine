//! Exemplo de processamento de telemetria de jogos a partir de arquivo NDJSON.
//!
//! Lê eventos de `data/telemetry.jsonl`, particiona por jogador e agrega
//! ações por janela de tempo (tumbling window).
//!
//! Execução:
//! ```bash
//! cargo run --example telemetry
//! ```

use std::path::Path;
use stream_engine::operator::AggregateFn;
use stream_engine::pipeline::{Pipeline, PipelineConfig};
use stream_engine::sink::MemorySink;
use stream_engine::source::FileSource;
use stream_engine::OffsetStore;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("=== Exemplo: Telemetria de Jogadores (FileSource NDJSON) ===");

    let telemetry_path = Path::new("data/telemetry.jsonl");
    if !telemetry_path.exists() {
        println!("Arquivo 'data/telemetry.jsonl' não encontrado no diretório atual.");
        return Ok(());
    }

    let offsets = OffsetStore::in_memory();
    let mut source = FileSource::open(telemetry_path, &offsets)?.with_eof_watermark();

    let config = PipelineConfig {
        window_ms: 1000,
        agg: AggregateFn::Count,
        auto_watermark: true,
        ..Default::default()
    };

    let mut pipeline = Pipeline::new(config, offsets);
    let mut sink = MemorySink::new();

    let results = pipeline.execute(&mut source, |v| v, |_| true, |_k, v| v.clone(), &mut sink)?;

    println!("Ações agregadas por jogador em janelas de 1000 ms:");
    for res in &results {
        println!(
            "  Jogador: {:<12} | Janela: [{}, {}) | Ações: {}",
            res.key, res.window_start, res.window_end, res.aggregate
        );
    }

    println!("Total de janelas processadas: {}", results.len());
    println!("OK: Telemetria processada com sucesso.");
    Ok(())
}
