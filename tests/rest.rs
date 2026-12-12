//! Teste de integração do plano de controle HTTP (`stream_engine::rest`).

use serde_json::{json, Value};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;
use stream_engine::rest::{
    build_router, Client, HttpMetrics, InMemoryJobRegistry, JobRegistry, JobState, Limits, Server,
    ServerConfig, ShutdownFlag,
};

struct Harness {
    addr: SocketAddr,
    flag: ShutdownFlag,
    handle: Option<JoinHandle<()>>,
    registry: Arc<InMemoryJobRegistry>,
}

impl Harness {
    fn start(config: ServerConfig) -> Harness {
        let registry = Arc::new(InMemoryJobRegistry::new(100));
        let metrics = Arc::new(HttpMetrics::default());
        let router = build_router(registry.clone(), metrics.clone()).unwrap();
        let server = Server::bind(config, router, metrics).unwrap();
        let addr = server.local_addr().unwrap();
        let flag = server.shutdown_flag();
        let handle = std::thread::spawn(move || {
            server.serve().unwrap();
        });
        Harness {
            addr,
            flag,
            handle: Some(handle),
            registry,
        }
    }

    fn default() -> Harness {
        Self::start(ServerConfig::with_addr(SocketAddr::from((
            [127, 0, 0, 1],
            0,
        ))))
    }

    fn client(&self) -> Client {
        Client::new(self.addr)
    }

    fn raw(&self, bytes: &[u8]) -> String {
        let mut s = TcpStream::connect(self.addr).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let _ = s.write_all(bytes);
        let mut out = Vec::new();
        let _ = s.read_to_end(&mut out);
        String::from_utf8_lossy(&out).into_owned()
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        self.flag.request();
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

#[test]
fn health_and_unknown_route() {
    let h = Harness::default();
    let r = h.client().get("/health").unwrap();
    assert_eq!(r.status, 200);
    assert_eq!(r.json().unwrap()["status"], "ok");
    assert_eq!(h.client().get("/nope").unwrap().status, 404);
    assert_eq!(h.client().post("/health").unwrap().status, 405);
}

#[test]
fn job_lifecycle() {
    let h = Harness::default();
    let c = h.client();
    let r = c
        .post_json(
            "/jobs",
            &json!({"name": "etl", "kind": "pipeline", "labels": {"env": "dev"}}),
        )
        .unwrap();
    assert_eq!(r.status, 201);
    assert_eq!(r.header("location"), Some("/jobs/1"));
    assert_eq!(r.json().unwrap()["state"], "queued");

    let got = c.get("/jobs/1").unwrap();
    assert_eq!(got.status, 200);
    assert_eq!(got.json().unwrap()["name"], "etl");

    let list = c.get("/jobs?state=queued").unwrap();
    assert_eq!(list.json().unwrap()["count"], 1);
    assert_eq!(
        c.get("/jobs?state=running").unwrap().json().unwrap()["count"],
        0
    );

    let cancelled = c.post("/jobs/1/cancel").unwrap();
    assert_eq!(cancelled.status, 200);
    assert_eq!(cancelled.json().unwrap()["state"], "cancelled");
    assert_eq!(c.post("/jobs/99/cancel").unwrap().status, 404);
    assert_eq!(c.get("/jobs/abc").unwrap().status, 400);

    let j = c.post_json("/jobs", &json!({"name": "b"})).unwrap();
    assert_eq!(j.status, 201);
    h.registry.transition(2, JobState::Running).unwrap();
    h.registry.transition(2, JobState::Succeeded).unwrap();
    assert_eq!(c.post("/jobs/2/cancel").unwrap().status, 409);
}

#[test]
fn invalid_job_bodies() {
    let h = Harness::default();
    let c = h.client();
    assert_eq!(c.post_json("/jobs", &json!({})).unwrap().status, 400);
    assert_eq!(c.post_json("/jobs", &json!([1, 2])).unwrap().status, 400);
    assert_eq!(c.post("/jobs").unwrap().status, 400);
}

#[test]
fn metrics_text_exposition() {
    let h = Harness::default();
    let c = h.client();
    c.post_json("/jobs", &json!({"name": "m"})).unwrap();
    c.get("/health").unwrap();
    let m = c.get("/metrics").unwrap();
    assert_eq!(m.status, 200);
    assert!(m.header("content-type").unwrap().starts_with("text/plain"));
    let t = m.text();
    assert!(t.contains("# TYPE stream_engine_rest_http_requests_total counter"));
    assert!(t.contains("stream_engine_rest_jobs{state=\"queued\"} 1"));
    assert!(t.contains("method=\"GET\",status=\"200\""));
}

#[test]
fn garbage_and_chunked_are_rejected() {
    let h = Harness::default();
    assert!(h
        .raw(b"\x00\xff\xfegarbage\r\n\r\n")
        .starts_with("HTTP/1.1 400"));
    assert!(h
        .raw(b"POST /jobs HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n")
        .starts_with("HTTP/1.1 501"));
    assert!(h.raw(b"GET / HTTP/9.9\r\n\r\n").starts_with("HTTP/1.1 505"));
    // Truncada: o cliente fecha a escrita antes do fim.
    let mut s = TcpStream::connect(h.addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    s.write_all(b"GET /health HTTP/1.1\r\nHo").unwrap();
    s.shutdown(std::net::Shutdown::Write).unwrap();
    let mut out = String::new();
    let _ = s.read_to_string(&mut out);
    assert!(out.starts_with("HTTP/1.1 400"), "{out}");
    // O servidor continua saudável.
    assert_eq!(h.client().get("/health").unwrap().status, 200);
}

#[test]
fn oversized_limits_are_enforced() {
    let mut cfg = ServerConfig::with_addr(SocketAddr::from(([127, 0, 0, 1], 0)));
    cfg.limits = Limits {
        max_header_bytes: 256,
        max_body_bytes: 16,
        ..Limits::default()
    };
    let h = Harness::start(cfg);
    let big_header = format!("GET /health HTTP/1.1\r\nX: {}\r\n\r\n", "a".repeat(1000));
    assert!(h.raw(big_header.as_bytes()).starts_with("HTTP/1.1 431"));
    let big_body = h.raw(b"POST /jobs HTTP/1.1\r\nContent-Length: 1000\r\n\r\n");
    assert!(big_body.starts_with("HTTP/1.1 413"));
}

#[test]
fn slow_client_times_out() {
    let mut cfg = ServerConfig::with_addr(SocketAddr::from(([127, 0, 0, 1], 0)));
    cfg.limits.read_timeout = Duration::from_millis(100);
    let h = Harness::start(cfg);
    let mut s = TcpStream::connect(h.addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    s.write_all(b"GET /health HTTP/1.1\r\n").unwrap();
    let mut out = String::new();
    let _ = s.read_to_string(&mut out);
    assert!(out.starts_with("HTTP/1.1 408"), "{out}");
}

#[test]
fn graceful_shutdown_stops_serving() {
    let h = Harness::default();
    let addr = h.addr;
    assert_eq!(h.client().get("/health").unwrap().status, 200);
    drop(h);
    let r = Client::new(addr)
        .with_timeout(Duration::from_millis(300))
        .get("/health");
    assert!(r.is_err());
}

#[test]
fn concurrent_clients() {
    let h = Harness::default();
    let addr = h.addr;
    let threads: Vec<_> = (0..8)
        .map(|i| {
            std::thread::spawn(move || {
                let c = Client::new(addr);
                let mut body = serde_json::Map::new();
                body.insert("name".to_string(), Value::String(format!("job{i}")));
                let r = c.post_json("/jobs", &Value::Object(body)).unwrap();
                assert_eq!(r.status, 201);
            })
        })
        .collect();
    for t in threads {
        t.join().unwrap();
    }
    assert_eq!(h.registry.list().len(), 8);
}
