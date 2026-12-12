//! Cliente HTTP/1.1 bloqueante minúsculo (uma requisição por conexão).

use super::error::{RestError, Result};
use super::http::Method;
use serde_json::Value;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;

/// Resposta recebida pelo cliente.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientResponse {
    /// Código de status.
    pub status: u16,
    /// Cabeçalhos com nomes em minúsculas.
    pub headers: Vec<(String, String)>,
    /// Corpo.
    pub body: Vec<u8>,
}

impl ClientResponse {
    /// Primeiro valor do cabeçalho `name` (case-insensitive).
    pub fn header(&self, name: &str) -> Option<&str> {
        let lower = name.to_ascii_lowercase();
        self.headers
            .iter()
            .find(|(k, _)| *k == lower)
            .map(|(_, v)| v.as_str())
    }

    /// Corpo como texto (UTF-8 com substituição).
    pub fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }

    /// Corpo interpretado como JSON.
    pub fn json(&self) -> Result<Value> {
        serde_json::from_slice::<Value>(&self.body).map_err(|e| RestError::Json(e.to_string()))
    }
}

/// Cliente bloqueante para o plano de controle.
#[derive(Debug, Clone)]
pub struct Client {
    addr: SocketAddr,
    timeout: Duration,
    max_response_bytes: usize,
}

impl Client {
    /// Cria um cliente para `addr` (timeout de 5 s, resposta de até 4 MiB).
    pub fn new(addr: SocketAddr) -> Self {
        Self {
            addr,
            timeout: Duration::from_secs(5),
            max_response_bytes: 4 * 1024 * 1024,
        }
    }

    /// Define o timeout de conexão, leitura e escrita (mínimo de 1 ms).
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout.max(Duration::from_millis(1));
        self
    }

    /// Define o tamanho máximo aceito para a resposta completa.
    pub fn with_max_response_bytes(mut self, max: usize) -> Self {
        self.max_response_bytes = max;
        self
    }

    /// `GET path`.
    pub fn get(&self, path: &str) -> Result<ClientResponse> {
        self.request(Method::Get, path, None, &[])
    }

    /// `POST path` com corpo JSON.
    pub fn post_json(&self, path: &str, body: &Value) -> Result<ClientResponse> {
        let bytes = serde_json::to_vec(body).map_err(|e| RestError::Json(e.to_string()))?;
        self.request(Method::Post, path, Some("application/json"), &bytes)
    }

    /// `POST path` sem corpo.
    pub fn post(&self, path: &str) -> Result<ClientResponse> {
        self.request(Method::Post, path, None, &[])
    }

    /// Envia uma requisição e lê a resposta até o fim da conexão.
    pub fn request(
        &self,
        method: Method,
        path: &str,
        content_type: Option<&str>,
        body: &[u8],
    ) -> Result<ClientResponse> {
        let path_ok = path.starts_with('/') && path.bytes().all(|b| b > 0x20 && b < 0x7f);
        if !path_ok {
            return Err(RestError::InvalidRoute(format!(
                "caminho inválido: {path:?}"
            )));
        }
        if let Some(ct) = content_type {
            if ct.bytes().any(|b| b < 0x20 || b == 0x7f) {
                return Err(RestError::InvalidHeader("content-type".into()));
            }
        }
        let mut stream = TcpStream::connect_timeout(&self.addr, self.timeout)?;
        stream.set_read_timeout(Some(self.timeout))?;
        stream.set_write_timeout(Some(self.timeout))?;
        let mut head = format!(
            "{} {} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n",
            method.as_str(),
            path,
            self.addr
        );
        if let Some(ct) = content_type {
            head.push_str(&format!("Content-Type: {ct}\r\n"));
        }
        if !body.is_empty() || method == Method::Post {
            head.push_str(&format!("Content-Length: {}\r\n", body.len()));
        }
        head.push_str("\r\n");
        stream.write_all(head.as_bytes())?;
        stream.write_all(body)?;
        stream.flush()?;

        let limit = u64::try_from(self.max_response_bytes)
            .unwrap_or(u64::MAX)
            .saturating_add(1);
        let mut raw = Vec::new();
        stream.take(limit).read_to_end(&mut raw)?;
        if raw.len() > self.max_response_bytes {
            return Err(RestError::InvalidResponse("resposta grande demais".into()));
        }
        parse_response(&raw)
    }
}

/// Interpreta uma resposta HTTP/1.x completa (sem chunked).
pub fn parse_response(raw: &[u8]) -> Result<ClientResponse> {
    let bad = |m: &str| RestError::InvalidResponse(m.to_string());
    let end = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| bad("cabeçalho incompleto"))?;
    let head = std::str::from_utf8(raw.get(..end).unwrap_or(&[]))
        .map_err(|_| bad("cabeçalho não é UTF-8"))?;
    let mut lines = head.split("\r\n");
    let status_line = lines.next().unwrap_or("");
    let mut parts = status_line.splitn(3, ' ');
    let version = parts.next().unwrap_or("");
    if version != "HTTP/1.1" && version != "HTTP/1.0" {
        return Err(bad("versão inesperada"));
    }
    let status = parts
        .next()
        .filter(|s| s.len() == 3)
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| bad("status inválido"))?;
    let mut headers = Vec::new();
    let mut content_length: Option<usize> = None;
    for line in lines {
        let (k, v) = line
            .split_once(':')
            .ok_or_else(|| bad("cabeçalho sem ':'"))?;
        let k = k.trim().to_ascii_lowercase();
        let v = v.trim().to_string();
        if k == "transfer-encoding" {
            return Err(bad("Transfer-Encoding não suportado"));
        }
        if k == "content-length" {
            content_length = Some(
                v.parse::<usize>()
                    .map_err(|_| bad("Content-Length inválido"))?,
            );
        }
        headers.push((k, v));
    }
    let rest = raw.get(end + 4..).unwrap_or(&[]);
    let body = match content_length {
        Some(n) => {
            if rest.len() < n {
                return Err(bad("corpo truncado"));
            }
            rest.get(..n).unwrap_or(&[]).to_vec()
        }
        None => rest.to_vec(),
    };
    Ok(ClientResponse {
        status,
        headers,
        body,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_basic_response() {
        let r =
            parse_response(b"HTTP/1.1 201 Created\r\nContent-Length: 2\r\nX-A: b\r\n\r\nokEXTRA")
                .unwrap();
        assert_eq!(r.status, 201);
        assert_eq!(r.body, b"ok");
        assert_eq!(r.header("X-A"), Some("b"));
        assert_eq!(r.text(), "ok");
    }

    #[test]
    fn body_without_length_reads_to_end() {
        let r = parse_response(b"HTTP/1.0 200 OK\r\n\r\nabc").unwrap();
        assert_eq!(r.body, b"abc");
    }

    #[test]
    fn rejects_bad_responses() {
        let cases: Vec<&[u8]> = vec![
            b"",
            b"HTTP/1.1 200 OK\r\n",
            b"FOO 200 OK\r\n\r\n",
            b"HTTP/1.1 2000 OK\r\n\r\n",
            b"HTTP/1.1 abc OK\r\n\r\n",
            b"HTTP/1.1 200 OK\r\nNoColon\r\n\r\n",
            b"HTTP/1.1 200 OK\r\nContent-Length: x\r\n\r\n",
            b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nab",
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n",
            b"\xff\xfe\r\n\r\n",
        ];
        for c in cases {
            assert!(
                parse_response(c).is_err(),
                "{:?}",
                String::from_utf8_lossy(c)
            );
        }
    }

    #[test]
    fn json_body() {
        let r = parse_response(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}").unwrap();
        assert!(r.json().is_ok());
    }

    #[test]
    fn rejects_invalid_paths_without_connecting() {
        let c = Client::new(SocketAddr::from(([127, 0, 0, 1], 1)));
        for p in ["x", "/a b", "/a\r\nB: c", "", "/é"] {
            assert!(matches!(c.get(p), Err(RestError::InvalidRoute(_))), "{p:?}");
        }
    }

    #[test]
    fn builder_clamps_timeout() {
        let c = Client::new(SocketAddr::from(([127, 0, 0, 1], 1)))
            .with_timeout(Duration::ZERO)
            .with_max_response_bytes(10);
        assert_eq!(c.timeout, Duration::from_millis(1));
        assert_eq!(c.max_response_bytes, 10);
    }
}
