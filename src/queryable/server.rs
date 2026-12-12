//! Servidor TCP do estado consultável (`std::net`), uma thread por conexão.
//!
//! Limites explícitos: tamanho máximo de linha, número máximo de conexões
//! simultâneas (excedentes recebem `BUSY` e são fechadas), timeouts de leitura
//! e escrita por conexão e limite de entradas por `SCAN`.

use super::error::{QueryError, Result};
use super::protocol::{read_line, write_line, ErrorCode, Request, Response};
use super::state::StateRegistry;
use std::io::{self, BufReader, Read};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

/// Configuração do servidor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerConfig {
    /// Endereço de escuta (padrão `127.0.0.1:7878`; use porta 0 para efêmera).
    pub bind: String,
    /// Tamanho máximo de uma linha de requisição, em bytes.
    pub max_line_len: usize,
    /// Máximo de conexões simultâneas (também o teto de threads de conexão).
    pub max_connections: usize,
    /// Tempo máximo de espera por dados de um cliente ocioso.
    pub read_timeout: Duration,
    /// Tempo máximo para escrever uma resposta.
    pub write_timeout: Duration,
    /// Limite de entradas por `SCAN` quando o cliente não informa `limit`.
    pub default_scan_limit: usize,
    /// Teto de entradas por `SCAN`.
    pub max_scan_limit: usize,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind: "127.0.0.1:7878".to_owned(),
            max_line_len: 64 * 1024,
            max_connections: 64,
            read_timeout: Duration::from_secs(30),
            write_timeout: Duration::from_secs(10),
            default_scan_limit: 100,
            max_scan_limit: 1000,
        }
    }
}

impl ServerConfig {
    /// Valida a configuração.
    pub fn validate(&self) -> Result<()> {
        let bad = |m: &str| Err(QueryError::InvalidInput(m.to_owned()));
        if self.bind.trim().is_empty() {
            return bad("bind vazio");
        }
        if self.max_line_len == 0 {
            return bad("max_line_len deve ser >= 1");
        }
        if self.max_connections == 0 {
            return bad("max_connections deve ser >= 1");
        }
        if self.read_timeout.is_zero() || self.write_timeout.is_zero() {
            return bad("timeouts devem ser > 0");
        }
        if self.default_scan_limit == 0 || self.max_scan_limit == 0 {
            return bad("limites de scan devem ser >= 1");
        }
        if self.default_scan_limit > self.max_scan_limit {
            return bad("default_scan_limit excede max_scan_limit");
        }
        Ok(())
    }
}

/// Executa uma requisição contra o registro (função pura, sem E/S).
pub fn execute(registry: &StateRegistry, config: &ServerConfig, request: &Request) -> Response {
    let unknown = |view: &str| {
        Response::error(
            ErrorCode::UnknownView,
            format!("visão desconhecida: {view}"),
        )
    };
    match request {
        Request::Get { view, key } => match registry.get(view) {
            Some(v) => Response::Value(v.get(key)),
            None => unknown(view),
        },
        Request::Scan {
            view,
            prefix,
            limit,
        } => {
            let Some(v) = registry.get(view) else {
                return unknown(view);
            };
            let effective = match limit {
                None => config.default_scan_limit,
                Some(0) => return Response::error(ErrorCode::BadRequest, "limit deve ser >= 1"),
                Some(n) => (*n).min(config.max_scan_limit),
            };
            let mut entries = v.scan(prefix, effective.saturating_add(1));
            let truncated = entries.len() > effective;
            entries.truncate(effective);
            Response::Entries { entries, truncated }
        }
        Request::List => Response::Views(registry.names()),
        Request::Stats { view } => match registry.get(view) {
            Some(v) => Response::Stats {
                view: view.clone(),
                stats: v.stats(),
            },
            None => unknown(view),
        },
    }
}

fn error_response(e: &QueryError) -> Response {
    match e {
        QueryError::Protocol { code, message } => Response::error(*code, message.clone()),
        QueryError::LineTooLong { max } => {
            Response::error(ErrorCode::LineTooLong, format!("linha excede {max} bytes"))
        }
        other => Response::error(ErrorCode::Internal, other.to_string()),
    }
}

/// Decrementa o contador de conexões ativas ao sair de escopo.
struct ConnGuard(Arc<AtomicUsize>);

impl Drop for ConnGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Ponto de entrada para iniciar o servidor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct QueryServer;

impl QueryServer {
    /// Faz o bind e inicia a thread de aceitação; devolve o handle de controle.
    pub fn start(registry: StateRegistry, config: ServerConfig) -> Result<ServerHandle> {
        config.validate()?;
        let listener = TcpListener::bind(&config.bind)
            .map_err(|e| QueryError::Io(format!("bind {}: {e}", config.bind)))?;
        let addr = listener
            .local_addr()
            .map_err(|e| QueryError::Io(e.to_string()))?;
        let stop = Arc::new(AtomicBool::new(false));
        let active = Arc::new(AtomicUsize::new(0));
        let (stop2, active2) = (stop.clone(), active.clone());
        let accept = thread::Builder::new()
            .name("queryable-accept".to_owned())
            .spawn(move || accept_loop(listener, registry, config, stop2, active2))
            .map_err(|e| QueryError::Io(e.to_string()))?;
        Ok(ServerHandle {
            addr,
            stop,
            active,
            accept: Some(accept),
        })
    }
}

fn accept_loop(
    listener: TcpListener,
    registry: StateRegistry,
    config: ServerConfig,
    stop: Arc<AtomicBool>,
    active: Arc<AtomicUsize>,
) {
    let config = Arc::new(config);
    for incoming in listener.incoming() {
        if stop.load(Ordering::SeqCst) {
            break;
        }
        let mut stream = match incoming {
            Ok(s) => s,
            Err(_) => {
                thread::sleep(Duration::from_millis(10));
                continue;
            }
        };
        if stream.set_read_timeout(Some(config.read_timeout)).is_err()
            || stream
                .set_write_timeout(Some(config.write_timeout))
                .is_err()
        {
            continue;
        }
        let _ = stream.set_nodelay(true);
        let previous = active.fetch_add(1, Ordering::SeqCst);
        if previous >= config.max_connections {
            active.fetch_sub(1, Ordering::SeqCst);
            let busy = Response::error(ErrorCode::Busy, "limite de conexões atingido");
            let _ = write_line(&mut stream, &busy.to_line());
            let _ = stream.shutdown(Shutdown::Both);
            continue;
        }
        let guard = ConnGuard(active.clone());
        let (reg, cfg, stop2) = (registry.clone(), config.clone(), stop.clone());
        // Se o spawn falhar, o closure (e o guard) são descartados: contador restaurado.
        let _ = thread::Builder::new()
            .name("queryable-conn".to_owned())
            .spawn(move || {
                let _guard = guard;
                serve_connection(stream, &reg, &cfg, &stop2);
            });
    }
}

fn serve_connection(
    stream: TcpStream,
    registry: &StateRegistry,
    cfg: &ServerConfig,
    stop: &AtomicBool,
) {
    let Ok(read_half) = stream.try_clone() else {
        return;
    };
    let mut reader = BufReader::with_capacity(8192, read_half);
    let mut writer = stream;
    while !stop.load(Ordering::SeqCst) {
        let (response, fatal) = match read_line(&mut reader, cfg.max_line_len) {
            Ok(None) => break,
            Ok(Some(bytes)) => match Request::parse_bytes(&bytes) {
                Ok(req) => (execute(registry, cfg, &req), false),
                Err(e) => (error_response(&e), false),
            },
            Err(e @ QueryError::LineTooLong { .. }) => (error_response(&e), true),
            Err(_) => break,
        };
        if write_line(&mut writer, &response.to_line()).is_err() {
            break;
        }
        if fatal {
            // Encerra a escrita e descarta (com limite) o que o cliente ainda enviar,
            // para que o fechamento não vire RST antes de ele ler o erro.
            let _ = writer.shutdown(Shutdown::Write);
            let _ = io::copy(&mut reader.by_ref().take(64 * 1024), &mut io::sink());
            break;
        }
    }
}

/// Controle de um servidor em execução. Ao ser descartado, o servidor é parado.
#[derive(Debug)]
pub struct ServerHandle {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    active: Arc<AtomicUsize>,
    accept: Option<JoinHandle<()>>,
}

impl ServerHandle {
    /// Endereço efetivo de escuta (útil com porta 0).
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    /// Número de conexões atualmente ativas.
    pub fn active_connections(&self) -> usize {
        self.active.load(Ordering::SeqCst)
    }

    /// Para de aceitar conexões e aguarda a thread de aceitação.
    ///
    /// Conexões já abertas terminam quando o cliente fecha, por timeout ou na
    /// próxima requisição.
    pub fn shutdown(mut self) {
        self.stop_inner();
    }

    fn stop_inner(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(handle) = self.accept.take() {
            let mut wake = self.addr;
            if wake.ip().is_unspecified() {
                wake.set_ip(match wake {
                    SocketAddr::V4(_) => IpAddr::V4(Ipv4Addr::LOCALHOST),
                    SocketAddr::V6(_) => IpAddr::V6(Ipv6Addr::LOCALHOST),
                });
            }
            let _ = TcpStream::connect_timeout(&wake, Duration::from_secs(1));
            let _ = handle.join();
        }
    }
}

impl Drop for ServerHandle {
    fn drop(&mut self) {
        self.stop_inner();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::queryable::state::MemoryView;

    fn registry() -> StateRegistry {
        let r = StateRegistry::default();
        let v = MemoryView::from_snapshot(3, (0..5).map(|i| (format!("k{i}"), format!("v{i}"))))
            .unwrap();
        r.register("v", Arc::new(v)).unwrap();
        r
    }

    fn cfg() -> ServerConfig {
        ServerConfig {
            default_scan_limit: 2,
            max_scan_limit: 3,
            ..ServerConfig::default()
        }
    }

    #[test]
    fn config_padrao_e_valida_e_local() {
        let c = ServerConfig::default();
        assert!(c.validate().is_ok());
        assert!(c.bind.starts_with("127.0.0.1"));
    }

    #[test]
    fn config_invalida() {
        let base = ServerConfig::default();
        let casos = [
            ServerConfig {
                bind: " ".into(),
                ..base.clone()
            },
            ServerConfig {
                max_line_len: 0,
                ..base.clone()
            },
            ServerConfig {
                max_connections: 0,
                ..base.clone()
            },
            ServerConfig {
                read_timeout: Duration::ZERO,
                ..base.clone()
            },
            ServerConfig {
                write_timeout: Duration::ZERO,
                ..base.clone()
            },
            ServerConfig {
                default_scan_limit: 0,
                ..base.clone()
            },
            ServerConfig {
                max_scan_limit: 0,
                ..base.clone()
            },
            ServerConfig {
                default_scan_limit: 10,
                max_scan_limit: 5,
                ..base.clone()
            },
        ];
        for c in casos {
            assert!(
                matches!(c.validate(), Err(QueryError::InvalidInput(_))),
                "{c:?}"
            );
        }
    }

    #[test]
    fn get_existente_ausente_e_visao_desconhecida() {
        let (r, c) = (registry(), cfg());
        let get = |view: &str, key: &str| {
            execute(
                &r,
                &c,
                &Request::Get {
                    view: view.into(),
                    key: key.into(),
                },
            )
        };
        assert_eq!(get("v", "k1"), Response::Value(Some("v1".into())));
        assert_eq!(get("v", "zz"), Response::Value(None));
        assert!(matches!(
            get("nada", "k1"),
            Response::Error {
                code: ErrorCode::UnknownView,
                ..
            }
        ));
    }

    #[test]
    fn scan_limites_e_truncamento() {
        let (r, c) = (registry(), cfg());
        let scan = |limit: Option<usize>| {
            execute(
                &r,
                &c,
                &Request::Scan {
                    view: "v".into(),
                    prefix: "k".into(),
                    limit,
                },
            )
        };
        match scan(None) {
            Response::Entries { entries, truncated } => {
                assert_eq!(entries.len(), 2);
                assert!(truncated);
            }
            o => panic!("{o:?}"),
        }
        match scan(Some(100)) {
            Response::Entries { entries, truncated } => {
                assert_eq!(entries.len(), 3);
                assert!(truncated);
            }
            o => panic!("{o:?}"),
        }
        match scan(Some(5)) {
            Response::Entries { .. } => {}
            o => panic!("{o:?}"),
        }
        assert!(matches!(
            scan(Some(0)),
            Response::Error {
                code: ErrorCode::BadRequest,
                ..
            }
        ));
        let c2 = ServerConfig {
            default_scan_limit: 10,
            max_scan_limit: 10,
            ..ServerConfig::default()
        };
        match execute(
            &r,
            &c2,
            &Request::Scan {
                view: "v".into(),
                prefix: "k".into(),
                limit: None,
            },
        ) {
            Response::Entries { entries, truncated } => {
                assert_eq!(entries.len(), 5);
                assert!(!truncated);
            }
            o => panic!("{o:?}"),
        }
    }

    #[test]
    fn list_e_stats() {
        let (r, c) = (registry(), cfg());
        assert_eq!(
            execute(&r, &c, &Request::List),
            Response::Views(vec!["v".into()])
        );
        match execute(&r, &c, &Request::Stats { view: "v".into() }) {
            Response::Stats { view, stats } => {
                assert_eq!(view, "v");
                assert_eq!(stats.entries, 5);
                assert_eq!(stats.version, 3);
            }
            o => panic!("{o:?}"),
        }
        assert!(matches!(
            execute(&r, &c, &Request::Stats { view: "x".into() }),
            Response::Error {
                code: ErrorCode::UnknownView,
                ..
            }
        ));
    }

    #[test]
    fn error_response_mapeia_codigos() {
        let e = QueryError::Protocol {
            code: ErrorCode::UnknownOp,
            message: "m".into(),
        };
        assert_eq!(
            error_response(&e),
            Response::error(ErrorCode::UnknownOp, "m")
        );
        assert!(matches!(
            error_response(&QueryError::LineTooLong { max: 4 }),
            Response::Error {
                code: ErrorCode::LineTooLong,
                ..
            }
        ));
        assert!(matches!(
            error_response(&QueryError::Timeout),
            Response::Error {
                code: ErrorCode::Internal,
                ..
            }
        ));
    }

    #[test]
    fn bind_invalido_falha() {
        let c = ServerConfig {
            bind: "endereco-invalido".into(),
            ..ServerConfig::default()
        };
        assert!(matches!(
            QueryServer::start(StateRegistry::default(), c),
            Err(QueryError::Io(_))
        ));
        let c = ServerConfig {
            max_connections: 0,
            ..ServerConfig::default()
        };
        assert!(matches!(
            QueryServer::start(StateRegistry::default(), c),
            Err(QueryError::InvalidInput(_))
        ));
    }
}
