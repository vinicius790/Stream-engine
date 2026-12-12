//! Exemplo de uso de `IntervalJoin` (junção temporal de streams por intervalo relativo).
//!
//! Demonstra o casamento entre pedidos (Stream A) e pagamentos (Stream B)
//! onde o pagamento ocorre no intervalo `[t_pedido - 1000, t_pedido + 5000]`.
//!
//! Execução:
//! ```bash
//! cargo run --example interval_join
//! ```

use stream_engine::operator::IntervalJoin;
use stream_engine::types::{Offset, Record};

fn main() {
    println!("=== Exemplo: IntervalJoin (Pedidos × Pagamentos) ===");
    // Intervalo relativo: pagamento entre t_pedido - 1000 e t_pedido + 5000 ms.
    // O limite por chave protege a memória caso o watermark pare de avançar.
    let mut join: IntervalJoin<String, String, String> =
        IntervalJoin::new(-1000, 5000).with_max_buffer_per_key(10_000);

    // Pedido para "order_123" em t = 2000.
    let order = Record::new(
        "order_123".to_string(),
        "Pedido R$ 150".to_string(),
        2000,
        Offset::new(0, 0),
    );
    let matches = join.on_left(&order);
    println!("Pedido inserido. Casamentos imediatos: {}", matches.len());
    assert!(matches.is_empty());

    // Pagamento para "order_123" em t = 4500 (dentro do intervalo [1000, 7000]).
    let payment = Record::new(
        "order_123".to_string(),
        "Pago via PIX".to_string(),
        4500,
        Offset::new(1, 0),
    );
    let matches = join.on_right(&payment);
    println!(
        "Pagamento recebido em t=4500. Casamentos encontrados: {}",
        matches.len()
    );
    assert_eq!(matches.len(), 1);

    for m in &matches {
        println!(
            "  CASAMENTO: Chave='{}' | Left='{}' (t={}) | Right='{}' (t={}) | EventTime={}",
            m.key, m.left, m.left_time, m.right, m.right_time, m.event_time
        );
    }

    // Pagamento de outra chave não casa (isolamento por chave).
    let other = Record::new(
        "order_999".to_string(),
        "Pago via boleto".to_string(),
        4600,
        Offset::new(1, 1),
    );
    assert!(join.on_right(&other).is_empty());

    // Watermark avança e expurga buffers que não podem mais casar.
    join.on_watermark(10_000);
    let (left_buf, right_buf) = join.buffered();
    println!("Itens em buffer após watermark 10000: left={left_buf}, right={right_buf}");
    assert_eq!((left_buf, right_buf), (0, 0));

    // Pagamento atrasado (t < watermark) é descartado.
    let late = Record::new(
        "order_123".to_string(),
        "Pagamento atrasado".to_string(),
        6000,
        Offset::new(1, 2),
    );
    assert!(join.on_right(&late).is_empty());
    println!("Atrasados descartados: {}", join.watermark.late_dropped);
    assert_eq!(join.watermark.late_dropped, 1);

    println!("OK: IntervalJoin executado com sucesso.");
}
