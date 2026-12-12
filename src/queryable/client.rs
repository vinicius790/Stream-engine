//! Cliente bloqueante do protocolo de estado consultável.

use super::error::{QueryError, Result};
use super::protocol::{read_line, write_line, ErrorCode, Request, Response};
use super::state::StateStats;
use std::io::BufReader;
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

/// Configuração do cliente.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientConfig {
    /// Timeout de conexão, leitura e escrita.
    pub timeout: Duration,
    /// Tamanho máximo aceito para uma linha de resposta, em bytes.
    pub max_line_len: usize,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(5),
            max_line_len: 4 * 1024 * 1024,
        }
    }
}

/// Resultado de um `SCAN`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ScanResult {
    /// Pares chave/valor em ordem de chave.
    pub entries: Vec<(String, String)>,
    /// Havia mais entradas além do limite.
    pub truncated: bool,
}

/// Cliente de uma conexão TCP persistente.
#[derive(Debug)]
pub struct QueryClient {
    reader: BufReader<TcpStream>,
    writer: TcpStream,
    max_line_len: usize,
}

impl QueryClient {
    /// Conecta com a configuração padrão.
    pub fn connect(addr: &str) -> Result<Self> {
        Self::connect_with(addr, ClientConfig::default())
    }

    /// Conecta com a configuração dada.
    pub fn connect_with(addr: &str, config: ClientConfig) -> Result<Self> {
        if config.timeout.is_zero() || config.max_line_len == 0 {
            return Err(QueryError::InvalidInput(
                "timeout e max_line_len devem ser > 0".into(),
            ));
        }
        let target = addr
            .to_socket_addrs()
            .map_err(|e| QueryError::Io(format!("endereço {addr}: {e}")))?
            .next()
            .ok_or_else(|| QueryError::InvalidInput(format!("endereço sem resolução: {addr}")))?;
        let stream = TcpStream::connect_timeout(&target, config.timeout)
            .map_err(|e| QueryError::Io(e.to_string()))?;
        let io = |e: std::io::Error| QueryError::Io(e.to_string());
        stream.set_read_timeout(Some(config.timeout)).map_err(io)?;
        stream.set_write_timeout(Some(config.timeout)).map_err(io)?;
        let _ = stream.set_nodelay(true);
        let read_half = stream.try_clone().map_err(io)?;
        Ok(Self {
            reader: BufReader::new(read_half),
            writer: stream,
            max_line_len: config.max_line_len,
        })
    }

    /// Envia uma requisição e devolve a resposta bruta (inclusive `Response::Error`).
    pub fn request(&mut self, request: &Request) -> Result<Response> {
        write_line(&mut self.writer, &request.to_line())?;
        match read_line(&mut self.reader, self.max_line_len)? {
            Some(bytes) => Response::parse_bytes(&bytes),
            None => Err(QueryError::Io("conexão encerrada pelo servidor".into())),
        }
    }

    fn call(&mut self, request: &Request) -> Result<Response> {
        match self.request(request)? {
            Response::Error { code, message } => Err(QueryError::Remote { code, message }),
            other => Ok(other),
        }
    }

    fn unexpected() -> QueryError {
        QueryError::Protocol {
            code: ErrorCode::Internal,
            message: "tipo de resposta inesperado".into(),
        }
    }

    /// `GET`: valor da chave, ou `None` se ausente.
    pub fn get(&mut self, view: &str, key: &str) -> Result<Option<String>> {
        match self.call(&Request::Get {
            view: view.into(),
            key: key.into(),
        })? {
            Response::Value(v) => Ok(v),
            _ => Err(Self::unexpected()),
        }
    }

    /// `SCAN`: entradas com o prefixo dado.
    pub fn scan(&mut self, view: &str, prefix: &str, limit: Option<usize>) -> Result<ScanResult> {
        match self.call(&Request::Scan {
            view: view.into(),
            prefix: prefix.into(),
            limit,
        })? {
            Response::Entries { entries, truncated } => Ok(ScanResult { entries, truncated }),
            _ => Err(Self::unexpected()),
        }
    }

    /// `LIST`: nomes das visões.
    pub fn list(&mut self) -> Result<Vec<String>> {
        match self.call(&Request::List)? {
            Response::Views(v) => Ok(v),
            _ => Err(Self::unexpected()),
        }
    }

    /// `STATS`: estatísticas de uma visão.
    pub fn stats(&mut self, view: &str) -> Result<StateStats> {
        match self.call(&Request::Stats { view: view.into() })? {
            Response::Stats { stats, .. } => Ok(stats),
            _ => Err(Self::unexpected()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, Write};
    use std::net::TcpListener;
    use std::thread;

    /// Servidor falso que responde `reply` a uma linha recebida.
    fn fake(reply: &'static str) -> (String, thread::JoinHandle<()>) {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = l.local_addr().unwrap().to_string();
        let h = thread::spawn(move || {
            if let Ok((s, _)) = l.accept() {
                let mut r = std::io::BufReader::new(s.try_clone().unwrap());
                let mut line = String::new();
                let _ = r.read_line(&mut line);
                let mut w = s;
                let _ = w.write_all(reply.as_bytes());
            }
        });
        (addr, h)
    }

    #[test]
    fn config_padrao() {
        let c = ClientConfig::default();
        assert!(!c.timeout.is_zero());
        assert!(c.max_line_len > 0);
    }

    #[test]
    fn config_invalida_e_endereco_ruim() {
        let c = ClientConfig {
            timeout: Duration::ZERO,
            ..ClientConfig::default()
        };
        assert!(matches!(
            QueryClient::connect_with("127.0.0.1:1", c),
            Err(QueryError::InvalidInput(_))
        ));
        assert!(matches!(
            QueryClient::connect("sem-porta"),
            Err(QueryError::Io(_))
        ));
    }

    #[test]
    fn erro_remoto_vira_remote() {
        let (addr, h) =
            fake("{\"v\":1,\"ok\":false,\"code\":\"UNKNOWN_VIEW\",\"message\":\"x\"}\n");
        let mut c = QueryClient::connect(&addr).unwrap();
        assert_eq!(
            c.get("v", "k"),
            Err(QueryError::Remote {
                code: ErrorCode::UnknownView,
                message: "x".into()
            })
        );
        h.join().unwrap();
    }

    #[test]
    fn resposta_de_tipo_errado_e_lixo() {
        let (addr, h) = fake("{\"v\":1,\"ok\":true,\"type\":\"views\",\"views\":[]}\n");
        let mut c = QueryClient::connect(&addr).unwrap();
        assert!(matches!(c.get("v", "k"), Err(QueryError::Protocol { .. })));
        h.join().unwrap();

        let (addr, h) = fake("isto nao e json\n");
        let mut c = QueryClient::connect(&addr).unwrap();
        assert!(c.list().is_err());
        h.join().unwrap();
    }

    #[test]
    fn conexao_fechada_sem_resposta() {
        let (addr, h) = fake("");
        let mut c = QueryClient::connect(&addr).unwrap();
        assert!(matches!(c.list(), Err(QueryError::Io(_))));
        h.join().unwrap();
    }

    #[test]
    fn resposta_enorme_e_rejeitada() {
        let (addr, h) = fake("{\"v\":1,\"ok\":true,\"type\":\"views\",\"views\":[\"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"]}\n");
        let cfg = ClientConfig {
            max_line_len: 16,
            ..ClientConfig::default()
        };
        let mut c = QueryClient::connect_with(&addr, cfg).unwrap();
        assert_eq!(c.list(), Err(QueryError::LineTooLong { max: 16 }));
        h.join().unwrap();
    }
}
