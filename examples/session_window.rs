//! Exemplo de uso de `SessionWindow` (janelas de sessão por inatividade).
//!
//! Demonstra o agrupamento dinâmico e merge de sessões com gap de 5000 ms.
//!
//! Execução:
//! ```bash
//! cargo run --example session_window
//! ```

use stream_engine::operator::session::SessionWindow;
use stream_engine::operator::AggregateFn;
use stream_engine::types::{Offset, Record};

fn main() -> anyhow::Result<()> {
    println!("=== Exemplo: SessionWindow (gap=5s) ===");
    let mut window = SessionWindow::new(5_000, AggregateFn::Count);

    // `on_record_no_auto_wm` não avança o watermark sozinho: o fechamento fica por conta de `on_watermark`.
    // Sessão 1: eventos próximos que se fundem (t=1000, t=3000 -> fim em 3000 + 5000 = 8000)
    let r1 = Record::new("session_user".to_string(), 1, 1_000, Offset::new(0, 0));
    let r2 = Record::new("session_user".to_string(), 1, 3_000, Offset::new(0, 1));
    window.on_record_no_auto_wm(&r1);
    window.on_record_no_auto_wm(&r2);

    // Sessão 2: evento após o gap (t=15000 -> fim em 15000 + 5000 = 20000)
    let r3 = Record::new("session_user".to_string(), 1, 15_000, Offset::new(0, 2));
    window.on_record_no_auto_wm(&r3);

    // Avança watermark para 10_000 -> fecha Sessão 1
    let results = window.on_watermark(10_000);
    println!("Sessões fechadas com watermark t=10000:");
    for s in &results {
        println!(
            "  Chave: {} | Duração: [{}, {}) | Eventos: {}",
            s.key, s.window_start, s.window_end, s.aggregate
        );
    }
    assert_eq!(results.len(), 1);

    // Encerra e fecha a Sessão 2
    let rem = window.close_all();
    println!("Sessões restantes fechadas no close_all:");
    for s in &rem {
        println!(
            "  Chave: {} | Duração: [{}, {}) | Eventos: {}",
            s.key, s.window_start, s.window_end, s.aggregate
        );
    }
    assert_eq!(rem.len(), 1);

    println!("OK: SessionWindow executada com sucesso.");
    Ok(())
}
