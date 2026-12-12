//! Plano de controle HTTP/1.1 mínimo sobre `std::net`.
//!
//! O módulo oferece, sem dependências extras:
//! - um parser **incremental** de requisições ([`RequestParser`]) com limites explícitos
//!   (bytes de cabeçalho, quantidade de cabeçalhos, corpo, timeouts) que rejeita
//!   `Transfer-Encoding` (chunked);
//! - um roteador com parâmetros de caminho ([`Router`]);
//! - respostas JSON via `serde_json` ([`Response`]);
//! - um registro de jobs ([`JobRegistry`]) com implementação em memória;
//! - endpoints `GET /health`, `GET|POST /jobs`, `GET /jobs/{id}`,
//!   `POST /jobs/{id}/cancel` e `GET /metrics` (exposição de texto Prometheus);
//! - um servidor bloqueante com desligamento gracioso ([`Server`], [`ShutdownFlag`]);
//! - um cliente bloqueante minúsculo ([`Client`]).
//!
//! O endereço padrão de bind é `127.0.0.1:8080` (somente loopback). Expor o plano de
//! controle em outras interfaces exige configurar `ServerConfig::bind_addr` de forma
//! explícita; não há autenticação nem TLS.
//!
//! ```text
//! let registry = Arc::new(InMemoryJobRegistry::default());
//! let metrics = Arc::new(HttpMetrics::default());
//! let router = build_router(registry, metrics.clone())?;
//! let server = Server::bind(ServerConfig::default(), router, metrics)?;
//! server.serve()?; // bloqueia até ShutdownFlag::request()
//! ```

pub mod api;
pub mod client;
pub mod error;
pub mod http;
pub mod jobs;
pub mod metrics;
pub mod router;
pub mod runner;
pub mod server;

pub use self::api::build_router;
pub use self::client::{Client, ClientResponse};
pub use self::error::{RestError, Result};
pub use self::http::{Limits, Method, ParseError, Request, RequestParser, Response};
pub use self::jobs::{InMemoryJobRegistry, Job, JobRegistry, JobSpec, JobState, RegistryError};
pub use self::metrics::{HttpMetrics, MetricFamily, MetricKind, Sample};
pub use self::router::{Handler, Params, RouteMatch, Router};
pub use self::server::{AuthToken, Server, ServerConfig, ShutdownFlag};
