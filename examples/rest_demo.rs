//! Demo do plano de controle HTTP: sobe um servidor em 127.0.0.1:0 e faz uma requisição a si mesmo.

use serde_json::json;
use std::net::SocketAddr;
use std::sync::Arc;
use stream_engine::rest::{
    build_router, Client, HttpMetrics, InMemoryJobRegistry, Server, ServerConfig,
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let registry = Arc::new(InMemoryJobRegistry::default());
    let metrics = Arc::new(HttpMetrics::default());
    let router = build_router(registry, metrics.clone())?;
    let config = ServerConfig::with_addr(SocketAddr::from(([127, 0, 0, 1], 0)));
    let server = Server::bind(config, router, metrics)?;
    let addr = server.local_addr()?;
    let flag = server.shutdown_flag();
    let handle = std::thread::spawn(move || server.serve());

    let client = Client::new(addr);
    let created = client.post_json("/jobs", &json!({"name": "demo", "kind": "pipeline"}))?;
    println!("POST /jobs -> {} {}", created.status, created.text());
    let health = client.get("/health")?;
    println!("GET /health -> {} {}", health.status, health.text());

    flag.request();
    match handle.join() {
        Ok(r) => r?,
        Err(_) => return Err("thread do servidor entrou em pânico".into()),
    }
    println!("servidor encerrado com sucesso");
    Ok(())
}
