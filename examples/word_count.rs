//! Exemplo clássico de WordCount com tumbling window em stream in-memory.
//!
//! Execução:
//! ```bash
//! cargo run --example word_count
//! ```

use stream_engine::pipeline::run_word_count_pipeline;
use stream_engine::source::TopicMessage;
use stream_engine::OffsetStore;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("=== Exemplo: Word Count (Tumbling Window) ===");

    let messages = vec![
        TopicMessage::new("rust", "rust", 1000),
        TopicMessage::new("flink", "flink", 1200),
        TopicMessage::new("rust", "rust", 1800),
        TopicMessage::new("stream", "stream", 2500),
        TopicMessage::new("rust", "rust", 3100),
    ];

    let offsets = OffsetStore::in_memory();
    let stats = run_word_count_pipeline(messages, 2000, offsets)?;

    println!("Resultados agregados por janela de 2000 ms:");
    for res in &stats.results {
        println!(
            "  Palavra: {:<8} | Janela: [{}, {}) | Ocorrências: {}",
            res.key, res.window_start, res.window_end, res.aggregate
        );
    }

    println!("Total de janelas emitidas: {}", stats.results.len());
    println!("Total de registros ingeridos: {}", stats.run.records_in);
    println!("OK: Word Count concluído com sucesso.");
    Ok(())
}
