//! Servidor HTTP bloqueante (uma thread por conexão, com teto de conexões) e
//! sinalizador de desligamento gracioso.

use super::error::{RestError, Result};
use super::http::{Limits, Method, RequestParser, Response};
use super::metrics::HttpMetrics;
use super::router::Router;
use std::collections::HashMap;
use std::io::{ErrorKind, Read, Write};
use std::net::{IpAddr, Shutdown, SocketAddr, TcpListener, TcpStream};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

/// Intervalo de espera entre tentativas de `accept` (permite checar o desligamento).
const ACCEPT_POLL: Duration = Duration::from_millis(10);

/// Configuração do servidor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerConfig {
    /// Endereço de bind (padrão `127.0.0.1:8080`, somente loopback).
    pub bind_addr: SocketAddr,
    /// Limites por conexão.
    pub limits: Limits,
    /// Máximo de conexões simultâneas; excedentes recebem 503.
    pub max_connections: usize,
    /// Token Bearer exigido em todas as rotas, exceto `/health`. `None` desativa a autenticação.
    pub auth_token: Option<AuthToken>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind_addr: SocketAddr::from(([127, 0, 0, 1], 8080)),
            limits: Limits::default(),
            max_connections: 64,
            auth_token: None,
        }
    }
}

impl ServerConfig {
    /// Configuração padrão com outro endereço (ex.: porta 0 para testes).
    pub fn with_addr(bind_addr: SocketAddr) -> Self {
        Self {
            bind_addr,
            ..Self::default()
        }
    }

    /// Valida limites e `max_connections`.
    pub fn validate(&self) -> Result<()> {
        self.limits.validate()?;
        if self.max_connections == 0 {
            return Err(RestError::Config("max_connections deve ser > 0".into()));
        }
        Ok(())
    }
}

/// Token Bearer exigido pela API. O `Debug` nunca revela o valor.
#[derive(Clone, PartialEq, Eq)]
pub struct AuthToken(String);

impl AuthToken {
    /// Cria o token; exige ao menos 16 caracteres.
    pub fn new(token: impl Into<String>) -> Result<Self> {
        let t = token.into();
        if t.len() < 16 {
            return Err(RestError::Config(
                "token deve ter ao menos 16 caracteres".into(),
            ));
        }
        Ok(Self(t))
    }

    /// Compara em tempo constante (em relação ao conteúdo) com o valor enviado pelo cliente.
    fn matches(&self, candidate: &str) -> bool {
        let b = candidate.as_bytes();
        let mut diff = self.0.len() ^ b.len();
        for (i, x) in self.0.as_bytes().iter().enumerate() {
            diff |= usize::from(x ^ b.get(i).copied().unwrap_or(0));
        }
        diff == 0
    }
}

impl std::fmt::Debug for AuthToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AuthToken(<redigido>)")
    }
}

/// Sinalizador compartilhado de desligamento gracioso.
#[derive(Debug, Clone, Default)]
pub struct ShutdownFlag(Arc<AtomicBool>);

impl ShutdownFlag {
    /// Cria um sinalizador desativado.
    pub fn new() -> Self {
        Self::default()
    }

    /// Pede o desligamento.
    pub fn request(&self) {
        self.0.store(true, Ordering::SeqCst);
    }

    /// `true` se o desligamento foi pedido.
    pub fn is_requested(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}

/// Decrementa o contador de conexões ao sair de escopo.
struct ConnGuard(Arc<AtomicUsize>);

impl Drop for ConnGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Servidor HTTP do plano de controle.
#[derive(Debug)]
/// Bloqueio temporário por IP após muitas falhas de autenticação (proteção contra força bruta).
pub(crate) struct AuthGuard {
    failures: Mutex<HashMap<IpAddr, (u32, Instant)>>,
}

const MAX_AUTH_FAILURES: u32 = 10;
const AUTH_WINDOW: Duration = Duration::from_secs(60);

impl AuthGuard {
    pub(crate) fn new() -> Self {
        Self {
            failures: Mutex::new(HashMap::new()),
        }
    }

    /// `true` se o IP ainda pode tentar autenticar (abaixo do limite ou fora da janela de bloqueio).
    pub(crate) fn allowed(&self, ip: IpAddr) -> bool {
        let map = self.failures.lock().unwrap_or_else(|e| e.into_inner());
        match map.get(&ip) {
            Some((count, since)) => *count < MAX_AUTH_FAILURES || since.elapsed() >= AUTH_WINDOW,
            None => true,
        }
    }

    /// Registra o resultado de uma tentativa. Sucesso zera o contador do IP.
    pub(crate) fn record(&self, ip: IpAddr, ok: bool) {
        let mut map = self.failures.lock().unwrap_or_else(|e| e.into_inner());
        if ok {
            map.remove(&ip);
            return;
        }
        if map.len() > 10_000 {
            map.retain(|_, (_, since)| since.elapsed() < AUTH_WINDOW);
        }
        let entry = map.entry(ip).or_insert((0, Instant::now()));
        if entry.1.elapsed() >= AUTH_WINDOW {
            *entry = (0, Instant::now());
        }
        entry.0 = entry.0.saturating_add(1);
    }
}

pub struct Server {
    listener: TcpListener,
    router: Arc<Router>,
    config: ServerConfig,
    metrics: Arc<HttpMetrics>,
    shutdown: ShutdownFlag,
    attempts: Arc<AuthGuard>,
}

impl Server {
    /// Faz o bind e prepara o servidor (ainda não aceita conexões).
    pub fn bind(config: ServerConfig, router: Router, metrics: Arc<HttpMetrics>) -> Result<Self> {
        config.validate()?;
        let listener = TcpListener::bind(config.bind_addr)?;
        listener.set_nonblocking(true)?;
        Ok(Self {
            listener,
            router: Arc::new(router),
            config,
            metrics,
            shutdown: ShutdownFlag::new(),
            attempts: Arc::new(AuthGuard::new()),
        })
    }

    /// Endereço efetivo (útil com porta 0).
    pub fn local_addr(&self) -> Result<SocketAddr> {
        Ok(self.listener.local_addr()?)
    }

    /// Cópia do sinalizador de desligamento.
    pub fn shutdown_flag(&self) -> ShutdownFlag {
        self.shutdown.clone()
    }

    /// Aceita conexões até o desligamento ser pedido; depois aguarda as conexões ativas.
    pub fn serve(&self) -> Result<()> {
        let active = Arc::new(AtomicUsize::new(0));
        let mut handles: Vec<JoinHandle<()>> = Vec::new();
        while !self.shutdown.is_requested() {
            match self.listener.accept() {
                Ok((stream, _peer)) => {
                    handles.retain(|h| !h.is_finished());
                    self.spawn_connection(stream, &active, &mut handles);
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => std::thread::sleep(ACCEPT_POLL),
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e)
                    if matches!(
                        e.kind(),
                        ErrorKind::ConnectionAborted | ErrorKind::ConnectionReset
                    ) => {}
                Err(e) => {
                    self.shutdown.request();
                    join_all(handles);
                    return Err(e.into());
                }
            }
        }
        join_all(handles);
        Ok(())
    }

    fn spawn_connection(
        &self,
        mut stream: TcpStream,
        active: &Arc<AtomicUsize>,
        handles: &mut Vec<JoinHandle<()>>,
    ) {
        let limits = self.config.limits.clone();
        // Sockets aceitos podem herdar o modo não bloqueante em algumas plataformas.
        let _ = stream.set_nonblocking(false);
        if active.fetch_add(1, Ordering::SeqCst) >= self.config.max_connections {
            let guard = ConnGuard(active.clone());
            self.metrics.record_rejected();
            self.metrics.record(None, 503);
            let _ = stream.set_write_timeout(Some(limits.write_timeout));
            let _ = stream.write_all(&Response::error(503, "servidor ocupado").to_bytes());
            drop(guard);
            return;
        }
        let guard = ConnGuard(active.clone());
        let router = self.router.clone();
        let metrics = self.metrics.clone();
        let auth = self.config.auth_token.clone();
        let attempts = Arc::clone(&self.attempts);
        let spawned = std::thread::Builder::new()
            .name("rest-conn".into())
            .spawn(move || {
                let _guard = guard;
                handle_connection(stream, &router, &limits, &metrics, auth.as_ref(), &attempts);
            });
        if let Ok(h) = spawned {
            handles.push(h);
        }
    }
}

fn join_all(handles: Vec<JoinHandle<()>>) {
    for h in handles {
        let _ = h.join();
    }
}

/// Com token configurado, todas as rotas exigem `Authorization: Bearer`, exceto `/health` (probes).
fn authorized(auth: Option<&AuthToken>, req: &super::http::Request) -> bool {
    let Some(token) = auth else {
        return true;
    };
    if req.path == "/health" {
        return true;
    }
    req.header("authorization")
        .and_then(|v| v.strip_prefix("Bearer "))
        .is_some_and(|candidate| token.matches(candidate))
}

fn unauthorized() -> Response {
    match Response::error(401, "não autorizado").with_header("WWW-Authenticate", "Bearer") {
        Ok(r) => r,
        Err(_) => Response::error(401, "não autorizado"),
    }
}

/// Lê uma requisição, despacha e responde (sempre fecha a conexão depois).
fn handle_connection(
    mut stream: TcpStream,
    router: &Router,
    limits: &Limits,
    metrics: &HttpMetrics,
    auth: Option<&AuthToken>,
    attempts: &AuthGuard,
) {
    if stream.set_read_timeout(Some(limits.read_timeout)).is_err()
        || stream
            .set_write_timeout(Some(limits.write_timeout))
            .is_err()
    {
        return;
    }
    let started = Instant::now();
    let mut parser = RequestParser::new(limits.clone());
    let mut chunk = [0u8; 4096];
    let outcome: Option<(Option<Method>, Response)> = loop {
        if started.elapsed() > limits.request_timeout {
            break Some((None, Response::error(408, "tempo esgotado")));
        }
        match stream.read(&mut chunk) {
            Ok(0) => {
                break match parser.finish() {
                    Ok(()) => None,
                    Err(e) => Some((None, e.to_response())),
                };
            }
            Ok(n) => match parser.feed(chunk.get(..n).unwrap_or(&[])) {
                Ok(Some(req)) => {
                    let method = req.method;
                    let client = stream.peer_addr().ok().map(|addr| addr.ip());
                    let resp = match client {
                        Some(ip) if auth.is_some() && !attempts.allowed(ip) => {
                            Response::error(429, "muitas tentativas de autenticação; aguarde")
                        }
                        _ if authorized(auth, &req) => {
                            if let Some(ip) = client {
                                attempts.record(ip, true);
                            }
                            catch_unwind(AssertUnwindSafe(|| router.dispatch(&req)))
                                .unwrap_or_else(|_| Response::error(500, "erro interno"))
                        }
                        _ => {
                            if let Some(ip) = client {
                                attempts.record(ip, false);
                            }
                            unauthorized()
                        }
                    };
                    break Some((Some(method), resp));
                }
                Ok(None) => {}
                Err(e) => break Some((None, e.to_response())),
            },
            Err(e) if e.kind() == ErrorKind::Interrupted => {}
            Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {
                break if parser.is_empty() {
                    None
                } else {
                    Some((None, Response::error(408, "tempo esgotado")))
                };
            }
            Err(_) => break None,
        }
    };
    if let Some((method, resp)) = outcome {
        metrics.record(method, resp.status);
        let _ = stream.write_all(&resp.to_bytes());
        let _ = stream.flush();
    }
    let _ = stream.shutdown(Shutdown::Write);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn default_binds_loopback() {
        let c = ServerConfig::default();
        assert!(c.bind_addr.ip().is_loopback());
        assert_eq!(c.bind_addr.port(), 8080);
        assert!(c.validate().is_ok());
    }

    #[test]
    fn config_validation() {
        let c = ServerConfig {
            max_connections: 0,
            ..ServerConfig::default()
        };
        assert!(c.validate().is_err());
        let mut c = ServerConfig::default();
        c.limits.write_timeout = Duration::ZERO;
        assert!(c.validate().is_err());
        assert!(Server::bind(c, Router::new(), Arc::new(HttpMetrics::default())).is_err());
    }

    #[test]
    fn auth_token_rules() {
        assert!(AuthToken::new("curto").is_err());
        let t = AuthToken::new("0123456789abcdef").unwrap();
        assert!(t.matches("0123456789abcdef"));
        assert!(!t.matches("0123456789abcdeX"));
        assert!(!t.matches("0123456789abcde"));
        assert!(!t.matches("0123456789abcdefg"));
        assert!(!format!("{t:?}").contains("0123456789"));
    }

    #[test]
    fn auth_guard_blocks_after_threshold_and_resets_on_success() {
        let guard = AuthGuard::new();
        let ip: IpAddr = "10.0.0.1".parse().unwrap();
        for _ in 0..MAX_AUTH_FAILURES {
            assert!(guard.allowed(ip));
            guard.record(ip, false);
        }
        assert!(!guard.allowed(ip));
        assert!(guard.allowed("10.0.0.2".parse().unwrap()));
        guard.record(ip, true);
        assert!(guard.allowed(ip));
    }

    #[test]
    fn shutdown_flag_is_shared() {
        let f = ShutdownFlag::new();
        let g = f.clone();
        assert!(!g.is_requested());
        f.request();
        assert!(g.is_requested());
    }

    #[test]
    fn serve_returns_promptly_after_shutdown() {
        let s = Server::bind(
            ServerConfig::with_addr(SocketAddr::from(([127, 0, 0, 1], 0))),
            Router::new(),
            Arc::new(HttpMetrics::default()),
        )
        .unwrap();
        assert!(s.local_addr().unwrap().port() != 0);
        s.shutdown_flag().request();
        assert!(s.serve().is_ok());
    }
}
