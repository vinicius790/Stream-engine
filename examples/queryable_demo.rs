//! Demonstração do estado consultável: sobe um servidor em 127.0.0.1:0 e o consulta.

use std::sync::Arc;

use stream_engine::queryable::{MemoryView, QueryClient, QueryServer, ServerConfig, StateRegistry};

fn main() {
    if let Err(e) = run() {
        eprintln!("erro: {e}");
        std::process::exit(1);
    }
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let registry = StateRegistry::default();
    let contagens = MemoryView::from_snapshot(
        1,
        [("maca", 3), ("manga", 5), ("uva", 8)]
            .into_iter()
            .map(|(k, v)| (k.to_string(), v.to_string())),
    )?;
    registry.register("contagens", Arc::new(contagens))?;

    let config = ServerConfig {
        bind: "127.0.0.1:0".into(),
        ..ServerConfig::default()
    };
    let server = QueryServer::start(registry.clone(), config)?;
    let addr = server.local_addr().to_string();
    println!("servidor em {addr}");

    let mut client = QueryClient::connect(&addr)?;
    println!("LIST  -> {:?}", client.list()?);
    println!("GET uva -> {:?}", client.get("contagens", "uva")?);
    println!("GET kiwi -> {:?}", client.get("contagens", "kiwi")?);
    let scan = client.scan("contagens", "ma", Some(10))?;
    println!(
        "SCAN ma -> {:?} (truncado: {})",
        scan.entries, scan.truncated
    );
    println!("STATS -> {:?}", client.stats("contagens")?);

    // Novo snapshot publicado: visível sem reiniciar o servidor.
    let novo = MemoryView::from_snapshot(2, [("uva".to_string(), "13".to_string())])?;
    registry.publish("contagens", Arc::new(novo))?;
    println!("após publish -> {:?}", client.stats("contagens")?);
    println!("visão inexistente -> {:?}", client.get("nada", "x"));

    drop(client);
    server.shutdown();
    println!("servidor encerrado");
    Ok(())
}
