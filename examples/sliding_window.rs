//! Exemplo de uso de `SlidingWindow` (event-time com sobreposição).
//!
//! Demonstra uma janela deslizante de 10s deslizando a cada 5s com agregação Sum.
//!
//! Execução:
//! ```bash
//! cargo run --example sliding_window
//! ```

use stream_engine::operator::sliding::SlidingWindow;
use stream_engine::operator::AggregateFn;
use stream_engine::types::{Offset, Record};

fn main() -> anyhow::Result<()> {
    println!("=== Exemplo: SlidingWindow (size=10s, slide=5s) ===");
    let mut window = SlidingWindow::new(10_000, 5_000, AggregateFn::Sum);

    // Evento em t=2000 (pertence às janelas [-5000, 5000) e [0, 10000))
    let r1 = Record::new("user_1".to_string(), 10, 2000, Offset::new(0, 0));
    window.on_record(&r1);

    // Evento em t=7000 (pertence a [0, 10000) e [5000, 15000))
    let r2 = Record::new("user_1".to_string(), 25, 7000, Offset::new(0, 1));
    window.on_record(&r2);

    // Avança watermark para 11_000 -> fecha janela [0, 10000)
    let results = window.on_watermark(11_000);
    println!("Janelas fechadas no avanço da watermark para t=11000:");
    for res in &results {
        println!(
            "  Chave: {} | Janela: [{}, {}) | Soma: {}",
            res.key, res.window_start, res.window_end, res.aggregate
        );
    }

    // Fecha todas as restantes ao final
    let rem = window.close_all();
    println!("Janelas restantes no encerramento (close_all):");
    for res in &rem {
        println!(
            "  Chave: {} | Janela: [{}, {}) | Soma: {}",
            res.key, res.window_start, res.window_end, res.aggregate
        );
    }

    println!("OK: SlidingWindow executada com sucesso.");
    Ok(())
}
