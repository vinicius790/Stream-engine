//! Demonstração do roteador por tópico e conteúdo (sem rede, sem arquivos).

use serde_json::{json, Value};
use stream_engine::router::{
    OverflowPolicy, Predicate, QueueConfig, Router, RouterConfig, SubscribeOptions,
};

/// Monta um objeto JSON `{chave: n}`.
fn campo(chave: &str, n: i64) -> Value {
    let mut m = serde_json::Map::new();
    m.insert(chave.to_string(), Value::from(n));
    Value::Object(m)
}

fn main() {
    if let Err(e) = run() {
        eprintln!("erro: {e}");
    }
}

fn run() -> Result<(), stream_engine::router::RouterError> {
    let mut r = Router::new(RouterConfig::default())?;
    r.register("painel", QueueConfig::new(8, OverflowPolicy::DropOldest))?;
    r.register("alarmes", QueueConfig::new(2, OverflowPolicy::Reject))?;
    r.register("w1", QueueConfig::new(16, OverflowPolicy::DropNewest))?;
    r.register("w2", QueueConfig::new(16, OverflowPolicy::DropNewest))?;

    r.subscribe("painel", "fabrica/+/temp", SubscribeOptions::default())?;
    r.subscribe(
        "alarmes",
        "fabrica/#",
        SubscribeOptions::default().with_predicate(Predicate::gt("valor", json!(80))),
    )?;
    r.subscribe_shared("w1", "pool", "jobs/#", SubscribeOptions::default())?;
    r.subscribe_shared("w2", "pool", "jobs/#", SubscribeOptions::default())?;

    // Retida publicada antes de existir assinante interessado.
    r.publish("fabrica/linha1/temp", json!({"valor": 70}), true, 1_000)?;
    for (i, v) in [75i64, 85, 95, 99].into_iter().enumerate() {
        let ts = 2_000 + 100 * i as u64;
        let rep = r.publish("fabrica/linha2/temp", campo("valor", v), false, ts)?;
        println!(
            "pub seq={} destinos={} entregues={} recusadas={:?}",
            rep.seq, rep.matched, rep.delivered, rep.rejected
        );
    }
    for i in 0..4i64 {
        r.publish("jobs/render", campo("id", i), false, 3_000)?;
    }
    println!(
        "round-robin: w1={} w2={}",
        r.pending("w1")?,
        r.pending("w2")?
    );
    println!(
        "casam em fabrica/x/temp: {:?}",
        r.match_topic("fabrica/x/temp")?
    );

    r.register("novo", QueueConfig::default())?;
    r.subscribe("novo", "fabrica/#", SubscribeOptions::default())?;
    for d in r.drain("novo", 10)? {
        println!(
            "retida entregue: {} retained={}",
            d.message.topic, d.retained
        );
    }
    println!("{}", r.metrics());
    Ok(())
}
