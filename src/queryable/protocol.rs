//! Protocolo de linhas JSON: requisições, respostas versionadas, códigos de erro
//! e enquadramento de linhas com tamanho máximo.
//!
//! Cada mensagem é um objeto JSON em uma única linha terminada por `\n`.
//!
//! ```text
//! -> {"v":1,"op":"SCAN","view":"v","prefix":"a","limit":10}
//! <- {"v":1,"ok":true,"type":"entries","entries":[{"key":"a1","value":"x"}],"truncated":false}
//! <- {"v":1,"ok":false,"code":"UNKNOWN_VIEW","message":"..."}
//! ```

use super::error::{QueryError, Result};
use super::json::{self, Json};
use super::state::StateStats;
use std::io::{BufRead, ErrorKind, Write};

/// Versão atual do protocolo.
pub const PROTOCOL_VERSION: u64 = 1;

/// Código de erro enviado em respostas de falha.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ErrorCode {
    /// Requisição malformada.
    BadRequest,
    /// Versão de protocolo não suportada.
    UnsupportedVersion,
    /// Operação desconhecida.
    UnknownOp,
    /// Visão inexistente.
    UnknownView,
    /// Linha maior que o máximo.
    LineTooLong,
    /// Servidor sem capacidade de conexões.
    Busy,
    /// Falha interna.
    Internal,
}

impl ErrorCode {
    /// Representação textual usada no fio.
    pub fn as_str(&self) -> &'static str {
        match self {
            ErrorCode::BadRequest => "BAD_REQUEST",
            ErrorCode::UnsupportedVersion => "UNSUPPORTED_VERSION",
            ErrorCode::UnknownOp => "UNKNOWN_OP",
            ErrorCode::UnknownView => "UNKNOWN_VIEW",
            ErrorCode::LineTooLong => "LINE_TOO_LONG",
            ErrorCode::Busy => "BUSY",
            ErrorCode::Internal => "INTERNAL",
        }
    }

    /// Converte do texto do fio; `None` se desconhecido.
    pub fn from_code(s: &str) -> Option<ErrorCode> {
        Some(match s {
            "BAD_REQUEST" => ErrorCode::BadRequest,
            "UNSUPPORTED_VERSION" => ErrorCode::UnsupportedVersion,
            "UNKNOWN_OP" => ErrorCode::UnknownOp,
            "UNKNOWN_VIEW" => ErrorCode::UnknownView,
            "LINE_TOO_LONG" => ErrorCode::LineTooLong,
            "BUSY" => ErrorCode::Busy,
            "INTERNAL" => ErrorCode::Internal,
            _ => return None,
        })
    }
}

fn proto(code: ErrorCode, message: impl Into<String>) -> QueryError {
    QueryError::Protocol {
        code,
        message: message.into(),
    }
}

/// Requisição do cliente.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Request {
    /// Lê uma chave de uma visão.
    Get {
        /// Nome da visão.
        view: String,
        /// Chave.
        key: String,
    },
    /// Varre chaves por prefixo.
    Scan {
        /// Nome da visão.
        view: String,
        /// Prefixo (vazio = tudo).
        prefix: String,
        /// Limite opcional de entradas.
        limit: Option<usize>,
    },
    /// Lista os nomes das visões.
    List,
    /// Estatísticas de uma visão.
    Stats {
        /// Nome da visão.
        view: String,
    },
}

fn parse_object(line: &str) -> Result<Json> {
    let j = json::parse(line).map_err(|e| proto(ErrorCode::BadRequest, format!("{e}")))?;
    if !matches!(j, Json::Obj(_)) {
        return Err(proto(ErrorCode::BadRequest, "esperado objeto JSON"));
    }
    match j.get("v") {
        None => {}
        Some(v) => match v.as_u64() {
            Some(PROTOCOL_VERSION) => {}
            Some(n) => {
                return Err(proto(
                    ErrorCode::UnsupportedVersion,
                    format!("versão {n} não suportada"),
                ))
            }
            None => return Err(proto(ErrorCode::BadRequest, "campo 'v' inválido")),
        },
    }
    Ok(j)
}

fn req_str(j: &Json, key: &str) -> Result<String> {
    j.get(key)
        .and_then(Json::as_str)
        .map(str::to_owned)
        .ok_or_else(|| {
            proto(
                ErrorCode::BadRequest,
                format!("campo '{key}' ausente ou não é texto"),
            )
        })
}

fn req_u64(j: &Json, key: &str) -> Result<u64> {
    j.get(key).and_then(Json::as_u64).ok_or_else(|| {
        proto(
            ErrorCode::BadRequest,
            format!("campo '{key}' ausente ou não é inteiro"),
        )
    })
}

impl Request {
    /// Interpreta bytes de uma linha (sem o `\n`).
    pub fn parse_bytes(bytes: &[u8]) -> Result<Request> {
        let text = std::str::from_utf8(bytes)
            .map_err(|_| proto(ErrorCode::BadRequest, "UTF-8 inválido"))?;
        Request::parse(text)
    }

    /// Interpreta uma linha de texto.
    pub fn parse(line: &str) -> Result<Request> {
        let j = parse_object(line)?;
        let op = req_str(&j, "op")?;
        match op.as_str() {
            "GET" => Ok(Request::Get {
                view: req_str(&j, "view")?,
                key: req_str(&j, "key")?,
            }),
            "SCAN" => {
                let prefix = match j.get("prefix") {
                    None => String::new(),
                    Some(_) => req_str(&j, "prefix")?,
                };
                let limit =
                    match j.get("limit") {
                        None => None,
                        Some(_) => {
                            let n = req_u64(&j, "limit")?;
                            Some(usize::try_from(n).map_err(|_| {
                                proto(ErrorCode::BadRequest, "limit fora do intervalo")
                            })?)
                        }
                    };
                Ok(Request::Scan {
                    view: req_str(&j, "view")?,
                    prefix,
                    limit,
                })
            }
            "LIST" => Ok(Request::List),
            "STATS" => Ok(Request::Stats {
                view: req_str(&j, "view")?,
            }),
            other => Err(proto(
                ErrorCode::UnknownOp,
                format!("operação desconhecida: {other}"),
            )),
        }
    }

    /// Serializa em uma linha (sem `\n`).
    pub fn to_line(&self) -> String {
        let v = Json::uint(PROTOCOL_VERSION);
        let j = match self {
            Request::Get { view, key } => Json::object(vec![
                ("v", v),
                ("op", Json::Str("GET".into())),
                ("view", Json::Str(view.clone())),
                ("key", Json::Str(key.clone())),
            ]),
            Request::Scan {
                view,
                prefix,
                limit,
            } => {
                let mut f = vec![
                    ("v", v),
                    ("op", Json::Str("SCAN".into())),
                    ("view", Json::Str(view.clone())),
                    ("prefix", Json::Str(prefix.clone())),
                ];
                if let Some(l) = limit {
                    f.push(("limit", Json::uint(*l as u64)));
                }
                Json::object(f)
            }
            Request::List => Json::object(vec![("v", v), ("op", Json::Str("LIST".into()))]),
            Request::Stats { view } => Json::object(vec![
                ("v", v),
                ("op", Json::Str("STATS".into())),
                ("view", Json::Str(view.clone())),
            ]),
        };
        j.render()
    }
}

/// Resposta do servidor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Response {
    /// Resultado de `GET` (`None` = chave ausente).
    Value(Option<String>),
    /// Resultado de `SCAN`.
    Entries {
        /// Pares chave/valor em ordem de chave.
        entries: Vec<(String, String)>,
        /// Há mais entradas além do limite.
        truncated: bool,
    },
    /// Resultado de `LIST`.
    Views(Vec<String>),
    /// Resultado de `STATS`.
    Stats {
        /// Nome da visão.
        view: String,
        /// Estatísticas.
        stats: StateStats,
    },
    /// Falha.
    Error {
        /// Código.
        code: ErrorCode,
        /// Mensagem legível.
        message: String,
    },
}

impl Response {
    /// Atalho para construir uma resposta de erro.
    pub fn error(code: ErrorCode, message: impl Into<String>) -> Response {
        Response::Error {
            code,
            message: message.into(),
        }
    }

    /// Serializa em uma linha (sem `\n`).
    pub fn to_line(&self) -> String {
        let v = Json::uint(PROTOCOL_VERSION);
        let ok = |t: &str| {
            vec![
                ("v", Json::uint(PROTOCOL_VERSION)),
                ("ok", Json::Bool(true)),
                ("type", Json::Str(t.into())),
            ]
        };
        let j = match self {
            Response::Value(val) => {
                let mut f = ok("value");
                f.push((
                    "value",
                    val.as_ref().map_or(Json::Null, |s| Json::Str(s.clone())),
                ));
                Json::object(f)
            }
            Response::Entries { entries, truncated } => {
                let mut f = ok("entries");
                f.push((
                    "entries",
                    Json::Arr(
                        entries
                            .iter()
                            .map(|(k, val)| {
                                Json::object(vec![
                                    ("key", Json::Str(k.clone())),
                                    ("value", Json::Str(val.clone())),
                                ])
                            })
                            .collect(),
                    ),
                ));
                f.push(("truncated", Json::Bool(*truncated)));
                Json::object(f)
            }
            Response::Views(names) => {
                let mut f = ok("views");
                f.push((
                    "views",
                    Json::Arr(names.iter().map(|n| Json::Str(n.clone())).collect()),
                ));
                Json::object(f)
            }
            Response::Stats { view, stats } => {
                let mut f = ok("stats");
                f.push(("view", Json::Str(view.clone())));
                f.push(("entries", Json::uint(stats.entries)));
                f.push(("bytes", Json::uint(stats.bytes)));
                f.push(("version", Json::uint(stats.version)));
                Json::object(f)
            }
            Response::Error { code, message } => Json::object(vec![
                ("v", v),
                ("ok", Json::Bool(false)),
                ("code", Json::Str(code.as_str().into())),
                ("message", Json::Str(message.clone())),
            ]),
        };
        j.render()
    }

    /// Interpreta bytes de uma linha de resposta.
    pub fn parse_bytes(bytes: &[u8]) -> Result<Response> {
        let text = std::str::from_utf8(bytes)
            .map_err(|_| proto(ErrorCode::Internal, "UTF-8 inválido na resposta"))?;
        Response::parse(text)
    }

    /// Interpreta uma linha de resposta.
    pub fn parse(line: &str) -> Result<Response> {
        let j = parse_object(line)?;
        let ok = j
            .get("ok")
            .and_then(Json::as_bool)
            .ok_or_else(|| proto(ErrorCode::Internal, "campo 'ok' ausente"))?;
        if !ok {
            let code = j
                .get("code")
                .and_then(Json::as_str)
                .and_then(ErrorCode::from_code)
                .unwrap_or(ErrorCode::Internal);
            let message = j
                .get("message")
                .and_then(Json::as_str)
                .unwrap_or("")
                .to_owned();
            return Ok(Response::Error { code, message });
        }
        let kind = req_str(&j, "type")?;
        match kind.as_str() {
            "value" => match j.get("value") {
                None | Some(Json::Null) => Ok(Response::Value(None)),
                Some(Json::Str(s)) => Ok(Response::Value(Some(s.clone()))),
                Some(_) => Err(proto(ErrorCode::Internal, "campo 'value' inválido")),
            },
            "entries" => {
                let arr = j
                    .get("entries")
                    .and_then(Json::as_array)
                    .ok_or_else(|| proto(ErrorCode::Internal, "campo 'entries' ausente"))?;
                let entries = arr
                    .iter()
                    .map(|e| Ok((req_str(e, "key")?, req_str(e, "value")?)))
                    .collect::<Result<Vec<_>>>()?;
                let truncated = j.get("truncated").and_then(Json::as_bool).unwrap_or(false);
                Ok(Response::Entries { entries, truncated })
            }
            "views" => {
                let arr = j
                    .get("views")
                    .and_then(Json::as_array)
                    .ok_or_else(|| proto(ErrorCode::Internal, "campo 'views' ausente"))?;
                let names = arr
                    .iter()
                    .map(|n| {
                        n.as_str()
                            .map(str::to_owned)
                            .ok_or_else(|| proto(ErrorCode::Internal, "nome de visão inválido"))
                    })
                    .collect::<Result<Vec<_>>>()?;
                Ok(Response::Views(names))
            }
            "stats" => Ok(Response::Stats {
                view: req_str(&j, "view")?,
                stats: StateStats {
                    entries: req_u64(&j, "entries")?,
                    bytes: req_u64(&j, "bytes")?,
                    version: req_u64(&j, "version")?,
                },
            }),
            other => Err(proto(
                ErrorCode::Internal,
                format!("tipo de resposta desconhecido: {other}"),
            )),
        }
    }
}

fn map_io(e: std::io::Error) -> QueryError {
    match e.kind() {
        ErrorKind::WouldBlock | ErrorKind::TimedOut => QueryError::Timeout,
        _ => QueryError::Io(e.to_string()),
    }
}

/// Lê uma linha (sem `\n` nem `\r` final) com no máximo `max_len` bytes.
///
/// Devolve `Ok(None)` em EOF limpo (nenhum byte pendente). Linhas parciais
/// são acumuladas entre leituras; EOF no meio de uma linha dá
/// [`QueryError::Incomplete`] e excesso de tamanho dá [`QueryError::LineTooLong`]
/// sem acumular mais que `max_len` bytes.
pub fn read_line<R: BufRead>(reader: &mut R, max_len: usize) -> Result<Option<Vec<u8>>> {
    let mut buf: Vec<u8> = Vec::new();
    loop {
        let chunk = match reader.fill_buf() {
            Ok(c) => c,
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) => return Err(map_io(e)),
        };
        if chunk.is_empty() {
            return if buf.is_empty() {
                Ok(None)
            } else {
                Err(QueryError::Incomplete)
            };
        }
        match chunk.iter().position(|&b| b == b'\n') {
            Some(i) => {
                if buf.len().saturating_add(i) > max_len {
                    return Err(QueryError::LineTooLong { max: max_len });
                }
                buf.extend_from_slice(&chunk[..i]);
                reader.consume(i + 1);
                if buf.last() == Some(&b'\r') {
                    buf.pop();
                }
                return Ok(Some(buf));
            }
            None => {
                let n = chunk.len();
                if buf.len().saturating_add(n) > max_len {
                    return Err(QueryError::LineTooLong { max: max_len });
                }
                buf.extend_from_slice(chunk);
                reader.consume(n);
            }
        }
    }
}

/// Escreve `line` seguida de `\n` e faz flush.
pub fn write_line<W: Write>(writer: &mut W, line: &str) -> Result<()> {
    let mut data = Vec::with_capacity(line.len().saturating_add(1));
    data.extend_from_slice(line.as_bytes());
    data.push(b'\n');
    writer.write_all(&data).map_err(map_io)?;
    writer.flush().map_err(map_io)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufReader, Cursor};

    fn code_of(r: Result<Request>) -> ErrorCode {
        match r {
            Err(QueryError::Protocol { code, .. }) => code,
            other => panic!("esperado erro de protocolo, veio {other:?}"),
        }
    }

    #[test]
    fn roundtrip_requisicoes() {
        let reqs = [
            Request::Get {
                view: "v".into(),
                key: "k\"x".into(),
            },
            Request::Scan {
                view: "v".into(),
                prefix: "p".into(),
                limit: Some(5),
            },
            Request::Scan {
                view: "v".into(),
                prefix: String::new(),
                limit: None,
            },
            Request::List,
            Request::Stats { view: "v".into() },
        ];
        for r in reqs {
            assert_eq!(Request::parse(&r.to_line()).unwrap(), r);
        }
    }

    #[test]
    fn roundtrip_respostas() {
        let resps = [
            Response::Value(Some("x\ny".into())),
            Response::Value(None),
            Response::Entries {
                entries: vec![("a".into(), "1".into()), ("b".into(), "2".into())],
                truncated: true,
            },
            Response::Entries {
                entries: vec![],
                truncated: false,
            },
            Response::Views(vec!["a".into(), "b".into()]),
            Response::Stats {
                view: "v".into(),
                stats: StateStats {
                    entries: 3,
                    bytes: 10,
                    version: 9,
                },
            },
            Response::error(ErrorCode::Busy, "ocupado"),
        ];
        for r in resps {
            let line = r.to_line();
            assert!(!line.contains('\n'));
            assert_eq!(Response::parse(&line).unwrap(), r);
        }
    }

    #[test]
    fn versao_e_campos_na_resposta() {
        let l = Response::Value(None).to_line();
        assert!(l.starts_with("{\"v\":1,\"ok\":true"));
    }

    #[test]
    fn requisicoes_malformadas() {
        assert_eq!(code_of(Request::parse("")), ErrorCode::BadRequest);
        assert_eq!(code_of(Request::parse("not json")), ErrorCode::BadRequest);
        assert_eq!(code_of(Request::parse("[1]")), ErrorCode::BadRequest);
        assert_eq!(code_of(Request::parse("{}")), ErrorCode::BadRequest);
        assert_eq!(
            code_of(Request::parse(r#"{"op":5}"#)),
            ErrorCode::BadRequest
        );
        assert_eq!(
            code_of(Request::parse(r#"{"op":"GET","view":"v"}"#)),
            ErrorCode::BadRequest
        );
        assert_eq!(
            code_of(Request::parse(r#"{"op":"SCAN","view":"v","limit":-1}"#)),
            ErrorCode::BadRequest
        );
        assert_eq!(
            code_of(Request::parse(r#"{"op":"SCAN","view":"v","limit":"x"}"#)),
            ErrorCode::BadRequest
        );
        assert_eq!(
            code_of(Request::parse(r#"{"op":"SCAN","view":"v","prefix":3}"#)),
            ErrorCode::BadRequest
        );
        assert_eq!(
            code_of(Request::parse(r#"{"v":"1","op":"LIST"}"#)),
            ErrorCode::BadRequest
        );
        assert_eq!(
            code_of(Request::parse(r#"{"op":"LIST""#)),
            ErrorCode::BadRequest
        );
    }

    #[test]
    fn versao_e_operacao_desconhecidas() {
        assert_eq!(
            code_of(Request::parse(r#"{"v":2,"op":"LIST"}"#)),
            ErrorCode::UnsupportedVersion
        );
        assert_eq!(
            code_of(Request::parse(r#"{"op":"DROP"}"#)),
            ErrorCode::UnknownOp
        );
        assert_eq!(
            code_of(Request::parse(r#"{"op":"get"}"#)),
            ErrorCode::UnknownOp
        );
        assert_eq!(Request::parse(r#"{"op":"LIST"}"#).unwrap(), Request::List);
    }

    #[test]
    fn utf8_invalido() {
        assert_eq!(
            code_of(Request::parse_bytes(&[0xff, 0xfe, b'{'])),
            ErrorCode::BadRequest
        );
    }

    #[test]
    fn resposta_de_erro_com_codigo_desconhecido() {
        let r = Response::parse(r#"{"v":1,"ok":false,"code":"XYZ","message":"m"}"#).unwrap();
        assert_eq!(r, Response::error(ErrorCode::Internal, "m"));
        assert!(Response::parse(r#"{"v":1,"ok":true,"type":"zzz"}"#).is_err());
        assert!(Response::parse(r#"{"v":1}"#).is_err());
        assert!(Response::parse(r#"{"v":1,"ok":true,"type":"stats","view":"v"}"#).is_err());
    }

    #[test]
    fn codigos_de_erro_ida_e_volta() {
        for c in [
            ErrorCode::BadRequest,
            ErrorCode::UnsupportedVersion,
            ErrorCode::UnknownOp,
            ErrorCode::UnknownView,
            ErrorCode::LineTooLong,
            ErrorCode::Busy,
            ErrorCode::Internal,
        ] {
            assert_eq!(ErrorCode::from_code(c.as_str()), Some(c));
        }
        assert_eq!(ErrorCode::from_code("nope"), None);
    }

    #[test]
    fn read_line_varias_linhas_e_crlf() {
        let mut r = Cursor::new(b"abc\r\n\ndef\n".to_vec());
        assert_eq!(read_line(&mut r, 10).unwrap().unwrap(), b"abc");
        assert_eq!(read_line(&mut r, 10).unwrap().unwrap(), b"");
        assert_eq!(read_line(&mut r, 10).unwrap().unwrap(), b"def");
        assert_eq!(read_line(&mut r, 10).unwrap(), None);
    }

    #[test]
    fn read_line_parcial_em_pedacos_de_um_byte() {
        let dados = b"hello world\nsegunda\n".to_vec();
        let mut r = BufReader::with_capacity(1, Cursor::new(dados));
        assert_eq!(read_line(&mut r, 64).unwrap().unwrap(), b"hello world");
        assert_eq!(read_line(&mut r, 64).unwrap().unwrap(), b"segunda");
        assert_eq!(read_line(&mut r, 64).unwrap(), None);
    }

    #[test]
    fn read_line_incompleta_no_eof() {
        let mut r = Cursor::new(b"sem fim".to_vec());
        assert_eq!(read_line(&mut r, 64), Err(QueryError::Incomplete));
    }

    #[test]
    fn read_line_enorme() {
        let mut r = Cursor::new(vec![b'a'; 100]);
        assert_eq!(
            read_line(&mut r, 10),
            Err(QueryError::LineTooLong { max: 10 })
        );
        let mut dados = vec![b'a'; 100];
        dados.push(b'\n');
        let mut r = BufReader::with_capacity(4, Cursor::new(dados));
        assert_eq!(
            read_line(&mut r, 10),
            Err(QueryError::LineTooLong { max: 10 })
        );
        // Com newline dentro do mesmo chunk.
        let mut r = Cursor::new(b"aaaaaaaaaaaaaaaa\n".to_vec());
        assert_eq!(
            read_line(&mut r, 10),
            Err(QueryError::LineTooLong { max: 10 })
        );
    }

    #[test]
    fn read_line_no_limite_exato() {
        let mut r = Cursor::new(b"0123456789\n".to_vec());
        assert_eq!(read_line(&mut r, 10).unwrap().unwrap(), b"0123456789");
        let mut r = Cursor::new(b"01234567890\n".to_vec());
        assert!(read_line(&mut r, 10).is_err());
    }

    #[test]
    fn read_line_max_zero() {
        let mut r = Cursor::new(b"\nx\n".to_vec());
        assert_eq!(read_line(&mut r, 0).unwrap().unwrap(), b"");
        assert!(read_line(&mut r, 0).is_err());
    }

    #[test]
    fn write_line_acrescenta_newline() {
        let mut out = Vec::new();
        write_line(&mut out, "abc").unwrap();
        assert_eq!(out, b"abc\n");
    }

    #[test]
    fn linha_com_lixo_binario_vira_bad_request() {
        let mut r = Cursor::new(vec![0, 159, 146, 150, b'\n']);
        let bytes = read_line(&mut r, 64).unwrap().unwrap();
        assert_eq!(code_of(Request::parse_bytes(&bytes)), ErrorCode::BadRequest);
    }
}
