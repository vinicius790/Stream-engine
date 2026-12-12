//! Ponta a ponta: `stream-engine platform` executa um NDJSON e expõe as métricas reais do motor
//! atrás de token Bearer.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::process::{Command, Stdio};

const TOKEN: &str = "0123456789abcdef";

fn http_get(addr: &str, path: &str, bearer: Option<&str>) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).unwrap();
    let auth = bearer
        .map(|t| format!("Authorization: Bearer {t}\r\n"))
        .unwrap_or_default();
    write!(stream, "GET {path} HTTP/1.1\r\nHost: localhost\r\n{auth}\r\n").unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).unwrap();
    let text = String::from_utf8_lossy(&raw).into_owned();
    let status: u16 = text.split_whitespace().nth(1).unwrap().parse().unwrap();
    let body = text.split("\r\n\r\n").nth(1).unwrap_or_default().to_string();
    (status, body)
}

#[test]
fn platform_exposes_engine_metrics_behind_bearer_token() {
    let dir = std::env::temp_dir().join(format!("se-platform-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let input = dir.join("in.jsonl");
    std::fs::write(
        &input,
        "{\"key\":\"sku:A\",\"value\":10,\"event_time\":100}\n\
         {\"key\":\"sku:A\",\"value\":5,\"event_time\":200}\n\
         {\"key\":\"sku:B\",\"value\":7,\"event_time\":300}\n",
    )
    .unwrap();
    let offsets = dir.join("offsets.json");

    let mut child = Command::new(env!("CARGO_BIN_EXE_stream-engine"))
        .args(["platform", "--input"])
        .arg(&input)
        .arg("--offsets")
        .arg(&offsets)
        .args([
            "--print",
            "--control-addr",
            "127.0.0.1:0",
            "--token-env",
            "SE_TEST_TOKEN",
            "--linger-secs",
            "30",
        ])
        .env("SE_TEST_TOKEN", TOKEN)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();

    let mut reader = BufReader::new(child.stdout.take().unwrap());
    let (mut addr, mut finished) = (None, false);
    let mut line = String::new();
    while !(addr.is_some() && finished) {
        line.clear();
        if reader.read_line(&mut line).unwrap() == 0 {
            break;
        }
        if let Some(rest) = line.trim().strip_prefix("plano de controle em http://") {
            addr = Some(rest.to_string());
        }
        if line.starts_with("ok:") {
            finished = true;
        }
    }
    let addr = addr.expect("endereço do plano de controle não foi impresso");
    assert!(finished, "a execução não terminou");

    assert_eq!(http_get(&addr, "/health", None).0, 200);
    assert_eq!(http_get(&addr, "/metrics", None).0, 401);
    let (status, body) = http_get(&addr, "/metrics", Some(TOKEN));
    assert_eq!(status, 200);
    let records_in = body
        .lines()
        .find(|l| l.starts_with("stream_engine_records_in_total"))
        .unwrap_or_else(|| panic!("métrica ausente: {body}"));
    assert!(
        records_in.ends_with(" 3") || records_in.ends_with(" 3.0"),
        "linha inesperada: {records_in}"
    );

    // Estado consultável: sum por chave das janelas emitidas (sku:A = 10 + 5 = 15).
    let (status, body) = http_get(&addr, "/state/sku:A", Some(TOKEN));
    assert_eq!(status, 200, "estado: {body}");
    assert!(body.contains(r#""value":"15""#), "valor inesperado: {body}");
    assert_eq!(http_get(&addr, "/state/sku:A", None).0, 401);
    assert_eq!(http_get(&addr, "/state/inexistente", Some(TOKEN)).0, 404);

    child.kill().unwrap();
    child.wait().unwrap();
    std::fs::remove_dir_all(&dir).ok();
}
