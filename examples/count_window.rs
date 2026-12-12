//! Exemplo de uso de `CountWindow` (janelas baseadas em contagem de elementos).
//!
//! Demonstra janelas de contagem tumbling e sliding por chave.
//!
//! Execução:
//! ```bash
//! cargo run --example count_window
//! ```

use stream_engine::operator::{AggregateFn, CountWindow};
use stream_engine::types::{Offset, Record};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("=== Exemplo: CountWindow (Tumbling e Sliding) ===");

    // 1. Tumbling Count Window de 3 elementos com agregação Sum
    println!("1. Tumbling Count Window (size=3, Sum)...");
    let mut tumbling = CountWindow::new(3, AggregateFn::Sum)?;
    let mut fired = Vec::new();

    for i in 1..=6i64 {
        let rec = Record::new("k1".to_string(), i * 10, i * 1000, Offset::new(0, i as u64));
        fired.extend(tumbling.on_record(&rec));
    }

    println!("   Janelas tumbling disparadas: {}", fired.len());
    for res in &fired {
        println!(
            "   Chave: {} | Elementos somados: {}",
            res.key, res.aggregate
        );
    }
    check(fired.len() == 2, "esperava 2 disparos tumbling")?;
    check(fired[0].aggregate == 10 + 20 + 30, "soma da 1ª janela")?;
    check(fired[1].aggregate == 40 + 50 + 60, "soma da 2ª janela")?;

    // 2. Sliding Count Window (size=4, slide=2) com agregação Max
    println!("2. Sliding Count Window (size=4, slide=2, Max)...");
    let mut sliding = CountWindow::sliding(4, 2, AggregateFn::Max)?;
    let mut sliding_fired = Vec::new();

    for i in 1..=5i64 {
        let rec = Record::new("k2".to_string(), i, i * 1000, Offset::new(0, i as u64));
        sliding_fired.extend(sliding.on_record(&rec));
    }

    println!("   Janelas sliding disparadas: {}", sliding_fired.len());
    for res in &sliding_fired {
        println!(
            "   Chave: {} | Máximo no intervalo: {}",
            res.key, res.aggregate
        );
    }
    check(sliding_fired.len() == 1, "esperava 1 disparo sliding")?;
    check(sliding_fired[0].aggregate == 4, "máximo de 1..4")?;

    // 3. Parâmetros inválidos viram erro (sem panic).
    check(
        CountWindow::<String>::sliding(2, 3, AggregateFn::Count).is_err(),
        "slide > size deveria ser rejeitado",
    )?;

    println!("OK: CountWindow executada com sucesso.");
    Ok(())
}

/// Falha o exemplo (código de saída != 0) se a condição não valer.
fn check(cond: bool, msg: &str) -> Result<(), Box<dyn std::error::Error>> {
    if cond {
        Ok(())
    } else {
        Err(msg.into())
    }
}
