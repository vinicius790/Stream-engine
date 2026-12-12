//! Testes de integração do estado consultável (TCP em 127.0.0.1, porta efêmera).

use std::io::{BufReader, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::Duration;

use stream_engine::queryable::{
    read_line, ErrorCode, MemoryView, QueryClient, QueryError, QueryServer, Response, ServerConfig,
    ServerHandle, StateRegistry,
};

fn view(version: u64, n: usize) -> MemoryView {
    MemoryView::from_snapshot(
        version,
        (0..n).map(|i| (format!("user:{i:02}"), format!("valor{i}"))),
    )
    .unwrap()
}

fn start(config: ServerConfig) -> (ServerHandle, StateRegistry) {
    let registry = StateRegistry::default();
    registry
        .register("usuarios", Arc::new(view(1, 10)))
        .unwrap();
    registry
        .register("vazia", Arc::new(MemoryView::default()))
        .unwrap();
    let cfg = ServerConfig {
        bind: "127.0.0.1:0".into(),
        read_timeout: Duration::from_secs(5),
        write_timeout: Duration::from_secs(5),
        ..config
    };
    let h = QueryServer::start(registry.clone(), cfg).unwrap();
    (h, registry)
}

fn addr(h: &ServerHandle) -> String {
    h.local_addr().to_string()
}

fn read_response(r: &mut BufReader<TcpStream>) -> Response {
    let bytes = read_line(r, 1 << 20).unwrap().unwrap();
    Response::parse_bytes(&bytes).unwrap()
}

#[test]
fn get_scan_list_stats() {
    let (h, _) = start(ServerConfig::default());
    let mut c = QueryClient::connect(&addr(&h)).unwrap();
    assert_eq!(
        c.get("usuarios", "user:03").unwrap().as_deref(),
        Some("valor3")
    );
    assert_eq!(c.get("usuarios", "nada").unwrap(), None);
    assert_eq!(c.list().unwrap(), ["usuarios", "vazia"]);
    let s = c.stats("usuarios").unwrap();
    assert_eq!((s.entries, s.version), (10, 1));
    let r = c.scan("usuarios", "user:0", Some(4)).unwrap();
    assert_eq!(r.entries.len(), 4);
    assert!(r.truncated);
    assert_eq!(r.entries[0].0, "user:00");
    let r = c.scan("usuarios", "user:09", None).unwrap();
    assert_eq!(r.entries.len(), 1);
    assert!(!r.truncated);
    assert!(c.scan("vazia", "", None).unwrap().entries.is_empty());
    h.shutdown();
}

#[test]
fn visao_desconhecida_e_scan_limit_zero() {
    let (h, _) = start(ServerConfig::default());
    let mut c = QueryClient::connect(&addr(&h)).unwrap();
    assert!(matches!(
        c.get("nao-existe", "k"),
        Err(QueryError::Remote {
            code: ErrorCode::UnknownView,
            ..
        })
    ));
    assert!(matches!(
        c.scan("usuarios", "", Some(0)),
        Err(QueryError::Remote {
            code: ErrorCode::BadRequest,
            ..
        })
    ));
    // A conexão continua utilizável após erros.
    assert_eq!(c.list().unwrap().len(), 2);
    h.shutdown();
}

#[test]
fn publicar_novo_snapshot_e_visivel() {
    let (h, reg) = start(ServerConfig::default());
    let mut c = QueryClient::connect(&addr(&h)).unwrap();
    assert_eq!(c.stats("usuarios").unwrap().version, 1);
    reg.publish("usuarios", Arc::new(view(2, 3))).unwrap();
    let s = c.stats("usuarios").unwrap();
    assert_eq!((s.entries, s.version), (3, 2));
    reg.publish("nova", Arc::new(view(5, 1))).unwrap();
    assert_eq!(c.list().unwrap().len(), 3);
    reg.remove("nova");
    assert!(c.get("nova", "x").is_err());
    h.shutdown();
}

#[test]
fn linha_malformada_nao_derruba_conexao() {
    let (h, _) = start(ServerConfig::default());
    let s = TcpStream::connect(h.local_addr()).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let mut w = s.try_clone().unwrap();
    let mut r = BufReader::new(s);
    w.write_all(b"isso nao e json\n").unwrap();
    assert!(matches!(
        read_response(&mut r),
        Response::Error {
            code: ErrorCode::BadRequest,
            ..
        }
    ));
    w.write_all(b"{\"op\":\"EXPLODE\"}\n").unwrap();
    assert!(matches!(
        read_response(&mut r),
        Response::Error {
            code: ErrorCode::UnknownOp,
            ..
        }
    ));
    w.write_all(b"{\"v\":9,\"op\":\"LIST\"}\n").unwrap();
    assert!(matches!(
        read_response(&mut r),
        Response::Error {
            code: ErrorCode::UnsupportedVersion,
            ..
        }
    ));
    w.write_all(&[0xff, 0xfe, b'\n']).unwrap();
    assert!(matches!(
        read_response(&mut r),
        Response::Error {
            code: ErrorCode::BadRequest,
            ..
        }
    ));
    w.write_all(b"{\"op\":\"LIST\"}\n").unwrap();
    assert!(matches!(read_response(&mut r), Response::Views(_)));
    h.shutdown();
}

#[test]
fn requisicao_em_pedacos_e_pipelining() {
    let (h, _) = start(ServerConfig::default());
    let s = TcpStream::connect(h.local_addr()).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let mut w = s.try_clone().unwrap();
    let mut r = BufReader::new(s);
    w.write_all(b"{\"op\":\"GET\",\"vi").unwrap();
    w.flush().unwrap();
    std::thread::sleep(Duration::from_millis(50));
    w.write_all(b"ew\":\"usuarios\",\"key\":\"user:01\"}\n{\"op\":\"LIST\"}\n")
        .unwrap();
    assert_eq!(
        read_response(&mut r),
        Response::Value(Some("valor1".into()))
    );
    assert!(matches!(read_response(&mut r), Response::Views(_)));
    h.shutdown();
}

#[test]
fn linha_longa_demais_e_recusada_e_fecha() {
    let cfg = ServerConfig {
        max_line_len: 64,
        ..ServerConfig::default()
    };
    let (h, _) = start(cfg);
    let s = TcpStream::connect(h.local_addr()).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let mut w = s.try_clone().unwrap();
    let mut r = BufReader::new(s);
    let mut lixo = vec![b'a'; 200];
    lixo.push(b'\n');
    w.write_all(&lixo).unwrap();
    assert!(matches!(
        read_response(&mut r),
        Response::Error {
            code: ErrorCode::LineTooLong,
            ..
        }
    ));
    assert_eq!(read_line(&mut r, 1024).unwrap(), None);
    h.shutdown();
}

#[test]
fn limite_de_conexoes_responde_busy() {
    let cfg = ServerConfig {
        max_connections: 1,
        ..ServerConfig::default()
    };
    let (h, _) = start(cfg);
    let mut a = QueryClient::connect(&addr(&h)).unwrap();
    assert_eq!(a.list().unwrap().len(), 2);
    assert_eq!(h.active_connections(), 1);

    let s = TcpStream::connect(h.local_addr()).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let mut r = BufReader::new(s);
    assert!(matches!(
        read_response(&mut r),
        Response::Error {
            code: ErrorCode::Busy,
            ..
        }
    ));
    // A primeira conexão segue funcionando.
    assert_eq!(a.list().unwrap().len(), 2);
    h.shutdown();
}

#[test]
fn varios_clientes_concorrentes() {
    let (h, _) = start(ServerConfig::default());
    let a = addr(&h);
    let threads: Vec<_> = (0..8)
        .map(|i| {
            let a = a.clone();
            std::thread::spawn(move || {
                let mut c = QueryClient::connect(&a).unwrap();
                for _ in 0..20 {
                    let k = format!("user:{:02}", i % 10);
                    assert_eq!(
                        c.get("usuarios", &k).unwrap(),
                        Some(format!("valor{}", i % 10))
                    );
                }
            })
        })
        .collect();
    for t in threads {
        t.join().unwrap();
    }
    h.shutdown();
}

#[test]
fn bind_padrao_e_loopback() {
    assert!(ServerConfig::default().bind.starts_with("127.0.0.1:"));
}

#[test]
fn conexao_ociosa_expira() {
    let cfg = ServerConfig {
        read_timeout: Duration::from_millis(200),
        ..ServerConfig::default()
    };
    let registry = StateRegistry::default();
    let h = QueryServer::start(
        registry,
        ServerConfig {
            bind: "127.0.0.1:0".into(),
            ..cfg
        },
    )
    .unwrap();
    let s = TcpStream::connect(h.local_addr()).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let mut r = BufReader::new(s);
    // Sem enviar nada, o servidor fecha por timeout: EOF limpo.
    assert_eq!(read_line(&mut r, 1024).unwrap(), None);
    h.shutdown();
}
