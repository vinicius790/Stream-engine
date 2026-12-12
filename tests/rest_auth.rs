//! Integração: autenticação Bearer do servidor REST (servidor real em porta efêmera).

use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::thread;

use stream_engine::rest::{
    build_router, AuthToken, HttpMetrics, InMemoryJobRegistry, JobRegistry, Server, ServerConfig,
};

const TOKEN: &str = "0123456789abcdef";

/// Faz um GET HTTP/1.1 cru e devolve o status da resposta.
fn get(addr: SocketAddr, path: &str, bearer: Option<&str>) -> u16 {
    let mut stream = TcpStream::connect(addr).unwrap();
    let auth = bearer
        .map(|t| format!("Authorization: Bearer {t}\r\n"))
        .unwrap_or_default();
    write!(stream, "GET {path} HTTP/1.1\r\nHost: localhost\r\n{auth}\r\n").unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).unwrap();
    String::from_utf8_lossy(&raw)
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap()
}

/// Sobe o servidor com a configuração dada, executa `check` e o desliga.
fn with_server(auth_token: Option<AuthToken>, check: impl FnOnce(SocketAddr)) {
    let registry: Arc<dyn JobRegistry> = Arc::new(InMemoryJobRegistry::default());
    let metrics = Arc::new(HttpMetrics::default());
    let router = build_router(registry, metrics.clone()).unwrap();
    let config = ServerConfig {
        auth_token,
        ..ServerConfig::with_addr(SocketAddr::from(([127, 0, 0, 1], 0)))
    };
    let server = Server::bind(config, router, metrics).unwrap();
    let addr = server.local_addr().unwrap();
    let flag = server.shutdown_flag();
    let handle = thread::spawn(move || server.serve());
    check(addr);
    flag.request();
    handle.join().unwrap().unwrap();
}

#[test]
fn bearer_token_is_enforced_except_health() {
    with_server(Some(AuthToken::new(TOKEN).unwrap()), |addr| {
        assert_eq!(get(addr, "/health", None), 200);
        assert_eq!(get(addr, "/jobs", None), 401);
        assert_eq!(get(addr, "/jobs", Some("0123456789abcdeX")), 401);
        assert_eq!(get(addr, "/jobs", Some("0123456789abcdef-extra")), 401);
        assert_eq!(get(addr, "/jobs", Some(TOKEN)), 200);
        assert_eq!(get(addr, "/metrics", None), 401);
        assert_eq!(get(addr, "/metrics", Some(TOKEN)), 200);
    });
}

#[test]
fn without_token_configured_routes_stay_open() {
    with_server(None, |addr| {
        assert_eq!(get(addr, "/health", None), 200);
        assert_eq!(get(addr, "/jobs", None), 200);
    });
}
