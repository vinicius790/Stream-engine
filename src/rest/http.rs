//! Tipos HTTP/1.1: limites, método, requisição, parser incremental e resposta.
//!
//! O parser aceita bytes em pedaços arbitrários ([`RequestParser::feed`]) e devolve a
//! requisição quando cabeçalhos e corpo (`Content-Length`) estiverem completos.
//! `Transfer-Encoding` (incluindo chunked) é rejeitado com 501 para evitar ambiguidades
//! de enquadramento (request smuggling).

use super::error::{RestError, Result};
use serde_json::Value;
use std::time::Duration;
use thiserror::Error;

/// Quantidade máxima de pares na query string.
const MAX_QUERY_PAIRS: usize = 128;

/// Limites de recursos aplicados a cada conexão.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Limits {
    /// Máximo de bytes da linha de requisição mais cabeçalhos (inclui o CRLF final).
    pub max_header_bytes: usize,
    /// Máximo de campos de cabeçalho.
    pub max_headers: usize,
    /// Máximo de bytes do corpo (`Content-Length`).
    pub max_body_bytes: usize,
    /// Máximo de bytes do alvo da requisição (caminho + query).
    pub max_target_bytes: usize,
    /// Timeout de cada leitura do socket.
    pub read_timeout: Duration,
    /// Timeout de cada escrita no socket.
    pub write_timeout: Duration,
    /// Prazo total para receber a requisição completa (proteção contra slowloris).
    pub request_timeout: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_header_bytes: 16 * 1024,
            max_headers: 64,
            max_body_bytes: 1024 * 1024,
            max_target_bytes: 2048,
            read_timeout: Duration::from_secs(5),
            write_timeout: Duration::from_secs(5),
            request_timeout: Duration::from_secs(15),
        }
    }
}

impl Limits {
    /// Valida que limites de cabeçalho e timeouts são positivos.
    pub fn validate(&self) -> Result<()> {
        let zero = self.max_header_bytes == 0
            || self.max_headers == 0
            || self.max_target_bytes == 0
            || self.read_timeout.is_zero()
            || self.write_timeout.is_zero()
            || self.request_timeout.is_zero();
        if zero {
            return Err(RestError::Config(
                "limites e timeouts devem ser maiores que zero".into(),
            ));
        }
        Ok(())
    }
}

/// Erro de parsing de requisição, com o status HTTP correspondente.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ParseError {
    /// Sintaxe inválida (linha de requisição, cabeçalho, codificação).
    #[error("requisição malformada: {0}")]
    Malformed(String),
    /// Cabeçalhos excedem `max_header_bytes`.
    #[error("cabeçalhos grandes demais")]
    HeadersTooLarge,
    /// Cabeçalhos excedem `max_headers`.
    #[error("cabeçalhos demais")]
    TooManyHeaders,
    /// Corpo excede `max_body_bytes`.
    #[error("corpo grande demais")]
    BodyTooLarge,
    /// Alvo excede `max_target_bytes`.
    #[error("alvo da requisição longo demais")]
    UriTooLong,
    /// Método não suportado.
    #[error("método não suportado: {0}")]
    UnsupportedMethod(String),
    /// Versão HTTP não suportada.
    #[error("versão HTTP não suportada")]
    UnsupportedVersion,
    /// `Transfer-Encoding` (chunked) não é suportado.
    #[error("Transfer-Encoding não suportado")]
    ChunkedUnsupported,
    /// `Content-Length` inválido ou conflitante.
    #[error("Content-Length inválido")]
    InvalidContentLength,
    /// Conexão encerrada antes de a requisição estar completa.
    #[error("requisição truncada")]
    Incomplete,
}

impl ParseError {
    /// Status HTTP adequado para responder a este erro.
    pub fn status(&self) -> u16 {
        match self {
            ParseError::Malformed(_)
            | ParseError::InvalidContentLength
            | ParseError::Incomplete => 400,
            ParseError::HeadersTooLarge | ParseError::TooManyHeaders => 431,
            ParseError::BodyTooLarge => 413,
            ParseError::UriTooLong => 414,
            ParseError::UnsupportedMethod(_) | ParseError::ChunkedUnsupported => 501,
            ParseError::UnsupportedVersion => 505,
        }
    }

    /// Converte o erro em uma resposta JSON `{"error": ...}`.
    pub fn to_response(&self) -> Response {
        Response::error(self.status(), &self.to_string())
    }
}

/// Método HTTP reconhecido.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Method {
    /// `GET`.
    Get,
    /// `POST`.
    Post,
    /// `PUT`.
    Put,
    /// `DELETE`.
    Delete,
    /// `HEAD`.
    Head,
    /// `OPTIONS`.
    Options,
    /// `PATCH`.
    Patch,
}

impl Method {
    /// Nome canônico do método.
    pub fn as_str(&self) -> &'static str {
        match self {
            Method::Get => "GET",
            Method::Post => "POST",
            Method::Put => "PUT",
            Method::Delete => "DELETE",
            Method::Head => "HEAD",
            Method::Options => "OPTIONS",
            Method::Patch => "PATCH",
        }
    }

    /// Converte um token (sensível a maiúsculas, como em HTTP) em método.
    pub fn from_token(token: &str) -> Option<Method> {
        Some(match token {
            "GET" => Method::Get,
            "POST" => Method::Post,
            "PUT" => Method::Put,
            "DELETE" => Method::Delete,
            "HEAD" => Method::Head,
            "OPTIONS" => Method::Options,
            "PATCH" => Method::Patch,
            _ => return None,
        })
    }
}

/// Requisição HTTP completa e validada.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    /// Método.
    pub method: Method,
    /// Caminho bruto (ainda com percent-encoding, já validado).
    pub path: String,
    /// Pares da query string, decodificados.
    pub query: Vec<(String, String)>,
    /// Versão menor do HTTP (`0` para 1.0, `1` para 1.1).
    pub minor_version: u8,
    /// Cabeçalhos com nomes em minúsculas, na ordem recebida.
    pub headers: Vec<(String, String)>,
    /// Corpo (`Content-Length` bytes).
    pub body: Vec<u8>,
}

impl Request {
    /// Primeiro valor do cabeçalho `name` (comparação case-insensitive).
    pub fn header(&self, name: &str) -> Option<&str> {
        let lower = name.to_ascii_lowercase();
        self.headers
            .iter()
            .find(|(k, _)| *k == lower)
            .map(|(_, v)| v.as_str())
    }

    /// Primeiro valor do parâmetro de query `name`.
    pub fn query_param(&self, name: &str) -> Option<&str> {
        self.query
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }

    /// Interpreta o corpo como JSON.
    pub fn json(&self) -> Result<Value> {
        serde_json::from_slice::<Value>(&self.body).map_err(|e| RestError::Json(e.to_string()))
    }
}

/// Dados do cabeçalho já analisado, à espera do corpo.
#[derive(Debug, Clone)]
struct Head {
    method: Method,
    path: String,
    query: Vec<(String, String)>,
    minor: u8,
    headers: Vec<(String, String)>,
    content_length: usize,
    header_end: usize,
}

/// Parser incremental de requisições HTTP/1.1 (uma requisição por instância).
///
/// A memória retida é limitada por `max_header_bytes + max_body_bytes` mais o tamanho do
/// maior pedaço entregue a [`RequestParser::feed`]. Bytes além do fim da requisição
/// (pipelining) são descartados.
#[derive(Debug, Clone)]
pub struct RequestParser {
    limits: Limits,
    buf: Vec<u8>,
    scanned: usize,
    head: Option<Head>,
    done: bool,
}

impl RequestParser {
    /// Cria um parser com os limites dados.
    pub fn new(limits: Limits) -> Self {
        Self {
            limits,
            buf: Vec::new(),
            scanned: 0,
            head: None,
            done: false,
        }
    }

    /// `true` se nenhum byte foi recebido ainda.
    pub fn is_empty(&self) -> bool {
        self.buf.is_empty() && !self.done
    }

    /// Informa que a conexão chegou ao fim: `Err(Incomplete)` se havia bytes pendentes.
    pub fn finish(&self) -> std::result::Result<(), ParseError> {
        if self.done || self.buf.is_empty() {
            Ok(())
        } else {
            Err(ParseError::Incomplete)
        }
    }

    /// Alimenta o parser. Devolve `Ok(Some(req))` quando a requisição está completa e
    /// `Ok(None)` se faltam bytes.
    pub fn feed(&mut self, data: &[u8]) -> std::result::Result<Option<Request>, ParseError> {
        if self.done {
            return Err(ParseError::Malformed("parser já concluído".into()));
        }
        self.buf.extend_from_slice(data);
        if self.head.is_none() {
            let from = self.scanned.saturating_sub(3);
            match find_head_end(&self.buf, from) {
                Some(pos) => {
                    let end = pos.saturating_add(4);
                    if end > self.limits.max_header_bytes {
                        return Err(ParseError::HeadersTooLarge);
                    }
                    let raw = self.buf.get(..end).unwrap_or(&[]);
                    self.head = Some(parse_head(raw, &self.limits)?);
                }
                None => {
                    self.scanned = self.buf.len();
                    if self.buf.len() > self.limits.max_header_bytes {
                        return Err(ParseError::HeadersTooLarge);
                    }
                    return Ok(None);
                }
            }
        }
        let (start, total) = match self.head.as_ref() {
            Some(h) => match h.header_end.checked_add(h.content_length) {
                Some(t) => (h.header_end, t),
                None => return Err(ParseError::BodyTooLarge),
            },
            None => return Ok(None),
        };
        if self.buf.len() < total {
            return Ok(None);
        }
        let Some(head) = self.head.take() else {
            return Ok(None);
        };
        let body = self.buf.get(start..total).unwrap_or(&[]).to_vec();
        self.buf = Vec::new();
        self.done = true;
        Ok(Some(Request {
            method: head.method,
            path: head.path,
            query: head.query,
            minor_version: head.minor,
            headers: head.headers,
            body,
        }))
    }
}

/// Posição do início de `\r\n\r\n` a partir de `from`.
fn find_head_end(buf: &[u8], from: usize) -> Option<usize> {
    buf.get(from..)?
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .map(|p| p + from)
}

/// `true` se `s` é um token HTTP (RFC 9110) não vazio.
fn is_token(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
}

fn malformed(msg: &str) -> ParseError {
    ParseError::Malformed(msg.to_string())
}

/// Analisa linha de requisição e cabeçalhos (`raw` termina em `\r\n\r\n`).
fn parse_head(raw: &[u8], limits: &Limits) -> std::result::Result<Head, ParseError> {
    let text_bytes = raw.get(..raw.len().saturating_sub(4)).unwrap_or(&[]);
    let text = std::str::from_utf8(text_bytes).map_err(|_| malformed("cabeçalho não é UTF-8"))?;
    for line in text.split("\r\n") {
        let bad = line
            .bytes()
            .any(|b| b == b'\r' || b == b'\n' || (b < 0x20 && b != b'\t') || b == 0x7f);
        if bad {
            return Err(malformed("caractere de controle no cabeçalho"));
        }
    }
    let mut lines = text.split("\r\n");
    let first = lines.next().unwrap_or("");
    let mut parts = first.split(' ');
    let (m, target, ver) = match (parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some(m), Some(t), Some(v), None) => (m, t, v),
        _ => return Err(malformed("linha de requisição inválida")),
    };
    if !is_token(m) {
        return Err(malformed("método inválido"));
    }
    let method = Method::from_token(m)
        .ok_or_else(|| ParseError::UnsupportedMethod(m.chars().take(32).collect()))?;
    let minor = match ver {
        "HTTP/1.1" => 1,
        "HTTP/1.0" => 0,
        v if v.starts_with("HTTP/") => return Err(ParseError::UnsupportedVersion),
        _ => return Err(malformed("versão ausente")),
    };
    if target.len() > limits.max_target_bytes {
        return Err(ParseError::UriTooLong);
    }
    if !target.starts_with('/') {
        return Err(malformed("apenas origin-form é aceito"));
    }
    if target.bytes().any(|b| b <= 0x20 || b >= 0x7f || b == b'#') {
        return Err(malformed("caractere inválido no alvo"));
    }
    let (path, raw_query) = match target.split_once('?') {
        Some((p, q)) => (p, q),
        None => (target, ""),
    };
    if percent_decode(path, false).is_none() {
        return Err(malformed("percent-encoding inválido no caminho"));
    }
    let mut query = Vec::new();
    for pair in raw_query.split('&').filter(|p| !p.is_empty()) {
        if query.len() >= MAX_QUERY_PAIRS {
            return Err(malformed("query com pares demais"));
        }
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        match (percent_decode(k, true), percent_decode(v, true)) {
            (Some(k), Some(v)) => query.push((k, v)),
            _ => return Err(malformed("percent-encoding inválido na query")),
        }
    }

    let mut headers: Vec<(String, String)> = Vec::new();
    let mut content_length: Option<u64> = None;
    for line in lines {
        if headers.len() >= limits.max_headers {
            return Err(ParseError::TooManyHeaders);
        }
        if line.starts_with(' ') || line.starts_with('\t') {
            return Err(malformed("obs-fold não é aceito"));
        }
        let (name, value) = line
            .split_once(':')
            .ok_or_else(|| malformed("cabeçalho sem ':'"))?;
        if !is_token(name) {
            return Err(malformed("nome de cabeçalho inválido"));
        }
        let name = name.to_ascii_lowercase();
        let value = value.trim_matches(|c| c == ' ' || c == '\t');
        if name == "content-length" {
            let ok =
                !value.is_empty() && value.len() <= 20 && value.bytes().all(|b| b.is_ascii_digit());
            if !ok {
                return Err(ParseError::InvalidContentLength);
            }
            let n = value
                .parse::<u64>()
                .map_err(|_| ParseError::InvalidContentLength)?;
            if content_length.is_some_and(|prev| prev != n) {
                return Err(ParseError::InvalidContentLength);
            }
            content_length = Some(n);
        }
        headers.push((name, value.to_string()));
    }
    if headers.iter().any(|(k, _)| k == "transfer-encoding") {
        return Err(ParseError::ChunkedUnsupported);
    }
    let content_length = match content_length {
        Some(n) => usize::try_from(n).map_err(|_| ParseError::BodyTooLarge)?,
        None => 0,
    };
    if content_length > limits.max_body_bytes {
        return Err(ParseError::BodyTooLarge);
    }
    Ok(Head {
        method,
        path: path.to_string(),
        query,
        minor,
        headers,
        content_length,
        header_end: raw.len(),
    })
}

/// Decodifica percent-encoding (e `+` como espaço se `plus`). Devolve `None` para escapes
/// inválidos, `%00` ou UTF-8 inválido.
pub fn percent_decode(s: &str, plus: bool) -> Option<String> {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'%' => {
                let hi = (*b.get(i + 1)? as char).to_digit(16)?;
                let lo = (*b.get(i + 2)? as char).to_digit(16)?;
                out.push((hi * 16 + lo) as u8);
                i += 3;
            }
            b'+' if plus => {
                out.push(b' ');
                i += 1;
            }
            c => {
                out.push(c);
                i += 1;
            }
        }
    }
    String::from_utf8(out).ok().filter(|s| !s.contains('\0'))
}

/// Frase de status HTTP para os códigos usados pelo módulo.
pub fn reason_phrase(status: u16) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        204 => "No Content",
        400 => "Bad Request",
        404 => "Not Found",
        405 => "Method Not Allowed",
        408 => "Request Timeout",
        409 => "Conflict",
        413 => "Payload Too Large",
        414 => "URI Too Long",
        431 => "Request Header Fields Too Large",
        500 => "Internal Server Error",
        501 => "Not Implemented",
        503 => "Service Unavailable",
        505 => "HTTP Version Not Supported",
        _ => "Unknown",
    }
}

/// Resposta HTTP.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Response {
    /// Código de status.
    pub status: u16,
    /// Cabeçalhos adicionais (`Content-Length` e `Connection` são gerados na serialização).
    pub headers: Vec<(String, String)>,
    /// Corpo.
    pub body: Vec<u8>,
}

impl Response {
    /// Resposta vazia com o status dado.
    pub fn new(status: u16) -> Self {
        Self {
            status,
            headers: Vec::new(),
            body: Vec::new(),
        }
    }

    /// Resposta com corpo JSON.
    pub fn json(status: u16, value: &Value) -> Self {
        match serde_json::to_vec(value) {
            Ok(body) => Self {
                status,
                headers: vec![("Content-Type".into(), "application/json".into())],
                body,
            },
            Err(_) => Self {
                status: 500,
                headers: vec![("Content-Type".into(), "application/json".into())],
                body: br#"{"error":"falha ao serializar JSON"}"#.to_vec(),
            },
        }
    }

    /// Resposta de erro `{"error": mensagem}`.
    pub fn error(status: u16, message: &str) -> Self {
        let mut map = serde_json::Map::new();
        map.insert("error".to_string(), Value::String(message.to_string()));
        Self::json(status, &Value::Object(map))
    }

    /// Resposta de texto puro com o `Content-Type` dado.
    pub fn text(status: u16, content_type: &str, body: String) -> Self {
        Self {
            status,
            headers: vec![("Content-Type".into(), content_type.to_string())],
            body: body.into_bytes(),
        }
    }

    /// Adiciona um cabeçalho, rejeitando nomes/valores que permitiriam injeção de CRLF.
    pub fn with_header(mut self, name: &str, value: &str) -> Result<Self> {
        let bad_value = value.bytes().any(|b| (b < 0x20 && b != b'\t') || b == 0x7f);
        if !is_token(name) || bad_value {
            return Err(RestError::InvalidHeader(name.to_string()));
        }
        self.headers.push((name.to_string(), value.to_string()));
        Ok(self)
    }

    /// Serializa a resposta (sempre `Connection: close`).
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = format!(
            "HTTP/1.1 {} {}\r\n",
            self.status,
            reason_phrase(self.status)
        );
        for (k, v) in &self.headers {
            let lk = k.to_ascii_lowercase();
            if lk == "content-length" || lk == "connection" {
                continue;
            }
            out.push_str(k);
            out.push_str(": ");
            out.push_str(v);
            out.push_str("\r\n");
        }
        out.push_str(&format!(
            "Content-Length: {}\r\nConnection: close\r\n\r\n",
            self.body.len()
        ));
        let mut bytes = out.into_bytes();
        bytes.extend_from_slice(&self.body);
        bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(raw: &[u8]) -> std::result::Result<Option<Request>, ParseError> {
        RequestParser::new(Limits::default()).feed(raw)
    }

    fn ok(raw: &[u8]) -> Request {
        parse(raw).unwrap().unwrap()
    }

    #[test]
    fn simple_get() {
        let r = ok(b"GET /health HTTP/1.1\r\nHost: x\r\n\r\n");
        assert_eq!(r.method, Method::Get);
        assert_eq!(r.path, "/health");
        assert_eq!(r.minor_version, 1);
        assert_eq!(r.header("HOST"), Some("x"));
        assert!(r.body.is_empty());
    }

    #[test]
    fn http10_and_query() {
        let r = ok(b"GET /jobs?state=running&a=b%20c&x&p=1+2 HTTP/1.0\r\n\r\n");
        assert_eq!(r.minor_version, 0);
        assert_eq!(r.query_param("state"), Some("running"));
        assert_eq!(r.query_param("a"), Some("b c"));
        assert_eq!(r.query_param("x"), Some(""));
        assert_eq!(r.query_param("p"), Some("1 2"));
        assert_eq!(r.query_param("zz"), None);
    }

    #[test]
    fn post_with_body() {
        let r = ok(b"POST /jobs HTTP/1.1\r\nContent-Length: 5\r\n\r\nhello");
        assert_eq!(r.body, b"hello");
    }

    #[test]
    fn extra_bytes_after_body_are_dropped() {
        let r = ok(b"POST /a HTTP/1.1\r\nContent-Length: 2\r\n\r\nabXYZ");
        assert_eq!(r.body, b"ab");
    }

    #[test]
    fn byte_by_byte_feed() {
        let raw = b"POST /jobs HTTP/1.1\r\nContent-Length: 3\r\nX-A: b\r\n\r\nabc";
        let mut p = RequestParser::new(Limits::default());
        let mut got = None;
        for (i, b) in raw.iter().enumerate() {
            let r = p.feed(&[*b]).unwrap();
            if i + 1 < raw.len() {
                assert!(r.is_none(), "completou cedo em {i}");
            } else {
                got = r;
            }
        }
        let r = got.unwrap();
        assert_eq!(r.body, b"abc");
        assert_eq!(r.header("x-a"), Some("b"));
    }

    #[test]
    fn split_terminator_across_chunks() {
        let mut p = RequestParser::new(Limits::default());
        assert!(p.feed(b"GET / HTTP/1.1\r\nA: b\r").unwrap().is_none());
        assert!(p.feed(b"\n\r").unwrap().is_none());
        assert!(p.feed(b"\n").unwrap().is_some());
    }

    #[test]
    fn truncated_is_incomplete() {
        let mut p = RequestParser::new(Limits::default());
        assert!(p.is_empty());
        assert!(p.feed(b"GET /x HTTP/1.1\r\nHost").unwrap().is_none());
        assert!(!p.is_empty());
        assert_eq!(p.finish(), Err(ParseError::Incomplete));
        let mut p = RequestParser::new(Limits::default());
        assert!(p
            .feed(b"POST / HTTP/1.1\r\nContent-Length: 10\r\n\r\nabc")
            .unwrap()
            .is_none());
        assert_eq!(p.finish(), Err(ParseError::Incomplete));
        assert_eq!(RequestParser::new(Limits::default()).finish(), Ok(()));
    }

    #[test]
    fn finish_ok_after_complete() {
        let mut p = RequestParser::new(Limits::default());
        assert!(p.feed(b"GET / HTTP/1.1\r\n\r\n").unwrap().is_some());
        assert_eq!(p.finish(), Ok(()));
        assert!(p.feed(b"x").is_err());
    }

    #[test]
    fn garbage_is_rejected() {
        let cases: Vec<&[u8]> = vec![
            b"\x00\x01\x02\xff\xfe\r\n\r\n",
            b"GARBAGE\r\n\r\n",
            b"GET\r\n\r\n",
            b"GET / \r\n\r\n",
            b"GET /  HTTP/1.1\r\n\r\n",
            b"GET / HTTP/1.1 extra\r\n\r\n",
            b"\r\n\r\n",
            b"GET / HTTP/1.1\r\nNoColon\r\n\r\n",
            b"GET / HTTP/1.1\r\n: v\r\n\r\n",
            b"GET / HTTP/1.1\r\nBad Name: v\r\n\r\n",
            b"GET / HTTP/1.1\r\nName : v\r\n\r\n",
            b"GET / HTTP/1.1\r\nA: b\r\n folded\r\n\r\n",
            b"GET / HTTP/1.1\r\nA: b\nC: d\r\n\r\n",
            b"GET / HTTP/1.1\r\nA: \x01\r\n\r\n",
            b"GET http://x/ HTTP/1.1\r\n\r\n",
            b"GET * HTTP/1.1\r\n\r\n",
            b"GET /a#frag HTTP/1.1\r\n\r\n",
            b"GET /a%zz HTTP/1.1\r\n\r\n",
            b"GET /a%00 HTTP/1.1\r\n\r\n",
            b"GET /a%ff HTTP/1.1\r\n\r\n",
            b"GET /?q=%4 HTTP/1.1\r\n\r\n",
            b"GET / FOO/1.1\r\n\r\n",
            b"get / HTTP/1.1\r\n\r\n",
            b"G@T / HTTP/1.1\r\n\r\n",
        ];
        for c in cases {
            let e = parse(c).expect_err(&format!("{:?}", String::from_utf8_lossy(c)));
            assert!(
                matches!(e.status(), 400 | 501),
                "{:?} -> {e:?}",
                String::from_utf8_lossy(c)
            );
        }
    }

    #[test]
    fn unsupported_method_and_version() {
        assert_eq!(
            parse(b"BREW / HTTP/1.1\r\n\r\n").unwrap_err(),
            ParseError::UnsupportedMethod("BREW".into())
        );
        assert_eq!(
            parse(b"GET / HTTP/2.0\r\n\r\n").unwrap_err(),
            ParseError::UnsupportedVersion
        );
        assert_eq!(ParseError::UnsupportedVersion.status(), 505);
    }

    #[test]
    fn chunked_is_rejected() {
        let e = parse(b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n").unwrap_err();
        assert_eq!(e, ParseError::ChunkedUnsupported);
        assert_eq!(e.status(), 501);
        let e = parse(b"POST / HTTP/1.1\r\ntransfer-encoding: gzip\r\nContent-Length: 1\r\n\r\nx")
            .unwrap_err();
        assert_eq!(e, ParseError::ChunkedUnsupported);
    }

    #[test]
    fn content_length_validation() {
        for v in [
            "",
            "abc",
            "-1",
            "+1",
            "1.0",
            "1 2",
            "99999999999999999999999",
        ] {
            let raw = format!("POST / HTTP/1.1\r\nContent-Length: {v}\r\n\r\n");
            assert_eq!(
                parse(raw.as_bytes()).unwrap_err(),
                ParseError::InvalidContentLength,
                "{v:?}"
            );
        }
        let e = parse(b"POST / HTTP/1.1\r\nContent-Length: 1\r\nContent-Length: 2\r\n\r\nab");
        assert_eq!(e.unwrap_err(), ParseError::InvalidContentLength);
        let r = ok(b"POST / HTTP/1.1\r\nContent-Length: 2\r\nContent-Length: 2\r\n\r\nab");
        assert_eq!(r.body, b"ab");
    }

    #[test]
    fn huge_content_length_is_body_too_large() {
        let e = parse(b"POST / HTTP/1.1\r\nContent-Length: 18446744073709551615\r\n\r\n");
        assert_eq!(e.unwrap_err(), ParseError::BodyTooLarge);
    }

    #[test]
    fn oversized_headers() {
        let limits = Limits {
            max_header_bytes: 64,
            ..Limits::default()
        };
        let mut p = RequestParser::new(limits.clone());
        let big = format!("GET / HTTP/1.1\r\nX: {}\r\n\r\n", "a".repeat(200));
        assert_eq!(
            p.feed(big.as_bytes()).unwrap_err(),
            ParseError::HeadersTooLarge
        );
        // Sem terminador: falha assim que passa do limite.
        let mut p = RequestParser::new(limits);
        assert!(p.feed(&[b'a'; 60]).unwrap().is_none());
        assert_eq!(
            p.feed(&[b'a'; 10]).unwrap_err(),
            ParseError::HeadersTooLarge
        );
        assert_eq!(ParseError::HeadersTooLarge.status(), 431);
    }

    #[test]
    fn header_end_exactly_at_limit() {
        let raw = b"GET / HTTP/1.1\r\n\r\n";
        let limits = Limits {
            max_header_bytes: raw.len(),
            ..Limits::default()
        };
        assert!(RequestParser::new(limits.clone())
            .feed(raw)
            .unwrap()
            .is_some());
        let limits = Limits {
            max_header_bytes: raw.len() - 1,
            ..limits
        };
        assert!(RequestParser::new(limits).feed(raw).is_err());
    }

    #[test]
    fn too_many_headers() {
        let limits = Limits {
            max_headers: 3,
            ..Limits::default()
        };
        let mut raw = String::from("GET / HTTP/1.1\r\n");
        for i in 0..3 {
            raw.push_str(&format!("H{i}: v\r\n"));
        }
        raw.push_str("\r\n");
        assert!(RequestParser::new(limits.clone())
            .feed(raw.as_bytes())
            .unwrap()
            .is_some());
        let raw = raw.replace("\r\n\r\n", "\r\nH3: v\r\n\r\n");
        let e = RequestParser::new(limits).feed(raw.as_bytes()).unwrap_err();
        assert_eq!(e, ParseError::TooManyHeaders);
    }

    #[test]
    fn oversized_body_rejected_before_reading_it() {
        let limits = Limits {
            max_body_bytes: 4,
            ..Limits::default()
        };
        let mut p = RequestParser::new(limits.clone());
        let e = p
            .feed(b"POST / HTTP/1.1\r\nContent-Length: 5\r\n\r\n")
            .unwrap_err();
        assert_eq!(e, ParseError::BodyTooLarge);
        assert_eq!(e.status(), 413);
        let mut p = RequestParser::new(limits);
        let r = p.feed(b"POST / HTTP/1.1\r\nContent-Length: 4\r\n\r\nabcd");
        assert_eq!(r.unwrap().unwrap().body, b"abcd");
    }

    #[test]
    fn uri_too_long() {
        let limits = Limits {
            max_target_bytes: 8,
            ..Limits::default()
        };
        let raw = b"GET /aaaaaaaaaaaa HTTP/1.1\r\n\r\n";
        let e = RequestParser::new(limits).feed(raw).unwrap_err();
        assert_eq!(e, ParseError::UriTooLong);
        assert_eq!(e.status(), 414);
    }

    #[test]
    fn too_many_query_pairs() {
        let q: Vec<String> = (0..200).map(|i| format!("k{i}=v")).collect();
        let raw = format!("GET /?{} HTTP/1.1\r\n\r\n", q.join("&"));
        let limits = Limits {
            max_target_bytes: 10_000,
            ..Limits::default()
        };
        let e = RequestParser::new(limits).feed(raw.as_bytes()).unwrap_err();
        assert!(matches!(e, ParseError::Malformed(_)));
    }

    #[test]
    fn non_utf8_header_rejected() {
        let e = parse(b"GET / HTTP/1.1\r\nA: \xff\xfe\r\n\r\n").unwrap_err();
        assert_eq!(e.status(), 400);
    }

    #[test]
    fn deterministic_fuzz_never_panics() {
        // LCG determinístico: nenhuma entrada pode causar panic.
        let mut s: u64 = 0x1234_5678_9abc_def0;
        for _ in 0..500 {
            let mut data = Vec::new();
            for _ in 0..(s % 90) {
                s = s
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                data.push((s >> 33) as u8);
            }
            s = s.wrapping_mul(6364136223846793005).wrapping_add(1);
            let mut p = RequestParser::new(Limits::default());
            let _ = p.feed(&data);
            let _ = p.feed(b"\r\n\r\n");
            let _ = p.finish();
        }
    }

    #[test]
    fn percent_decode_cases() {
        assert_eq!(percent_decode("a%2Fb", false).as_deref(), Some("a/b"));
        assert_eq!(percent_decode("a+b", false).as_deref(), Some("a+b"));
        assert_eq!(percent_decode("a+b", true).as_deref(), Some("a b"));
        assert_eq!(percent_decode("%C3%A9", false).as_deref(), Some("é"));
        assert_eq!(percent_decode("%", false), None);
        assert_eq!(percent_decode("%1", false), None);
        assert_eq!(percent_decode("%00", false), None);
        assert_eq!(percent_decode("%C3", false), None);
    }

    #[test]
    fn method_roundtrip() {
        for m in [
            Method::Get,
            Method::Post,
            Method::Put,
            Method::Delete,
            Method::Head,
            Method::Options,
            Method::Patch,
        ] {
            assert_eq!(Method::from_token(m.as_str()), Some(m));
        }
        assert_eq!(Method::from_token("get"), None);
    }

    #[test]
    fn limits_validate() {
        assert!(Limits::default().validate().is_ok());
        let l = Limits {
            read_timeout: Duration::ZERO,
            ..Limits::default()
        };
        assert!(l.validate().is_err());
        let l = Limits {
            max_headers: 0,
            ..Limits::default()
        };
        assert!(l.validate().is_err());
    }

    #[test]
    fn response_serialization() {
        let r = Response::json(201, &serde_json::json!({"a": 1}));
        let s = String::from_utf8(r.to_bytes()).unwrap();
        assert!(s.starts_with("HTTP/1.1 201 Created\r\n"));
        assert!(s.contains("Content-Type: application/json\r\n"));
        assert!(s.contains("Connection: close\r\n\r\n"));
        let r = Response::new(204);
        let s = String::from_utf8(r.to_bytes()).unwrap();
        assert!(s.contains("Content-Length: 0\r\n"));
        assert_eq!(reason_phrase(999), "Unknown");
    }

    #[test]
    fn response_header_injection_rejected() {
        assert!(Response::new(200).with_header("X-A", "ok").is_ok());
        assert!(Response::new(200).with_header("X-A", "a\r\nB: c").is_err());
        assert!(Response::new(200).with_header("X A", "v").is_err());
        assert!(Response::new(200).with_header("", "v").is_err());
    }

    #[test]
    fn response_ignores_user_framing_headers() {
        let r = Response::text(200, "text/plain", "abc".into())
            .with_header("Content-Length", "999")
            .unwrap()
            .with_header("Connection", "keep-alive")
            .unwrap();
        let s = String::from_utf8(r.to_bytes()).unwrap();
        assert!(!s.contains("999"));
        assert!(!s.contains("keep-alive"));
        assert!(s.ends_with("abc"));
    }

    #[test]
    fn parse_error_response() {
        let r = ParseError::BodyTooLarge.to_response();
        assert_eq!(r.status, 413);
        assert!(!r.body.is_empty());
    }
}
