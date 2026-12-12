//! Fonte socket TCP (NDJSON, cliente ou servidor).
//!
//! Conforme Plano Mestre (Parte VI):
//! - Conexão como cliente (`connect`, `connect_with`) ou servidor (`accept_once`, `accept_from`,
//!   `bind`, `listen`).
//! - Leitura e parse linha a linha numa thread em background, desacoplada do loop do engine
//!   por um canal limitado (backpressure).
//! - Offsets monotônicos por linha de dados; linhas vazias e comentários (`#`) não consomem
//!   offset e são contabilizados em [`SocketSource::skipped`].
//! - EOF, erro de leitura ou timeout sempre terminam com `Watermark(`[`WATERMARK_MAX`]`)`.
//!
//! # Robustez
//! - **Linha limitada**: linhas maiores que [`SocketOptions::max_line_bytes`]
//!   (padrão [`DEFAULT_MAX_LINE_BYTES`] = 1 MiB) não são acumuladas em memória; são descartadas
//!   até o próximo `\n` e tratadas como malformadas.
//! - **Linhas malformadas** (JSON inválido, UTF-8 inválido, linha longa demais) consomem offset
//!   (a posição continua estável para resume) e seguem [`MalformedPolicy`]:
//!   `Skip` (padrão) conta em [`SocketSource::malformed`] e continua; `Strict` entrega um erro
//!   tipado em `next_element` e encerra o stream (ainda com o watermark final).
//! - **Timeouts**: `connect_timeout` (cliente) e `read_timeout` (peer ocioso) configuráveis.
//!   Um timeout de leitura vira `StreamError::Source` seguido do watermark final.
//! - Nenhum caminho de dados externo gera `panic`.

use crate::error::{Result, StreamError};
use crate::offset::OffsetStore;
use crate::source::Source;
use crate::types::{Offset, Record, StreamElement};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{sync_channel, Receiver, SyncSender};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

/// Valor canônico de `Watermark::MAX` emitido no encerramento do stream (EOF, erro ou timeout).
pub const WATERMARK_MAX: i64 = i64::MAX;

/// Tamanho máximo padrão de uma linha NDJSON (1 MiB).
pub const DEFAULT_MAX_LINE_BYTES: usize = 1 << 20;

/// Capacidade do canal entre a thread leitora e o consumidor.
const CHANNEL_CAPACITY: usize = 1024;

/// O que fazer com linhas malformadas (JSON/UTF-8 inválido ou acima do limite de tamanho).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MalformedPolicy {
    /// Ignora a linha (o offset é consumido) e incrementa [`SocketSource::malformed`].
    #[default]
    Skip,
    /// Entrega um erro tipado e encerra o stream (após o erro vem o watermark final).
    Strict,
}

/// Opções de conexão e leitura da [`SocketSource`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SocketOptions {
    /// Timeout para estabelecer a conexão como cliente (`None` = padrão do SO).
    pub connect_timeout: Option<Duration>,
    /// Timeout de leitura: peer ocioso por mais que isso encerra o stream com erro.
    pub read_timeout: Option<Duration>,
    /// Tamanho máximo (bytes, sem o `\n`) de uma linha.
    pub max_line_bytes: usize,
    /// Política para linhas malformadas.
    pub malformed: MalformedPolicy,
}

impl Default for SocketOptions {
    fn default() -> Self {
        Self {
            connect_timeout: Some(Duration::from_secs(10)),
            read_timeout: None,
            max_line_bytes: DEFAULT_MAX_LINE_BYTES,
            malformed: MalformedPolicy::Skip,
        }
    }
}

#[derive(Debug, serde::Deserialize)]
struct SockLine {
    key: String,
    value: serde_json::Value,
    #[serde(default)]
    event_time: Option<i64>,
}

/// Mensagem da thread leitora. O `event_time` padrão é resolvido no consumidor, para que
/// [`SocketSource::with_base_time`] valha mesmo para linhas lidas antes da chamada.
enum Msg {
    Line {
        key: String,
        value: String,
        event_time: Option<i64>,
        offset: u64,
    },
    Error(StreamError),
    End,
}

/// Resultado da leitura de uma linha limitada.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum LineRead {
    Eof,
    Line,
    TooLong,
}

/// Lê uma linha (sem `\n`/`\r\n`) para `buf`, sem nunca acumular mais que `max + 1` bytes.
///
/// Uma linha acima de `max` é descartada até o próximo `\n` e reportada como `TooLong`.
pub(crate) fn read_bounded_line<R: BufRead>(
    r: &mut R,
    buf: &mut Vec<u8>,
    max: usize,
) -> io::Result<LineRead> {
    buf.clear();
    let limit = u64::try_from(max).unwrap_or(u64::MAX).saturating_add(1);
    let n = r.by_ref().take(limit).read_until(b'\n', buf)?;
    if n == 0 {
        return Ok(LineRead::Eof);
    }
    if buf.last() == Some(&b'\n') {
        buf.pop();
        if buf.last() == Some(&b'\r') {
            buf.pop();
        }
        return Ok(if buf.len() > max {
            LineRead::TooLong
        } else {
            LineRead::Line
        });
    }
    if buf.len() > max {
        discard_until_newline(r)?;
        buf.clear();
        return Ok(LineRead::TooLong);
    }
    // Última linha sem `\n` antes do EOF.
    Ok(LineRead::Line)
}

/// Consome bytes até o próximo `\n` (inclusive) ou EOF, sem alocar.
fn discard_until_newline<R: BufRead>(r: &mut R) -> io::Result<()> {
    loop {
        let chunk = r.fill_buf()?;
        if chunk.is_empty() {
            return Ok(());
        }
        if let Some(pos) = chunk.iter().position(|&b| b == b'\n') {
            r.consume(pos + 1);
            return Ok(());
        }
        let n = chunk.len();
        r.consume(n);
    }
}

fn is_timeout(e: &io::Error) -> bool {
    matches!(
        e.kind(),
        io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
    )
}

struct ReaderCtx {
    tx: SyncSender<Msg>,
    skipped: Arc<AtomicU64>,
    malformed: Arc<AtomicU64>,
    eof_reached: Arc<AtomicBool>,
    start_offset: u64,
    opts: SocketOptions,
}

impl ReaderCtx {
    /// Trata uma linha malformada; `false` encerra a leitura.
    fn on_malformed(&self, offset: u64, why: &str) -> bool {
        if offset < self.start_offset {
            return true; // já processada (e commitada) numa execução anterior
        }
        match self.opts.malformed {
            MalformedPolicy::Skip => {
                self.malformed.fetch_add(1, Ordering::Relaxed);
                true
            }
            MalformedPolicy::Strict => {
                let _ = self.tx.send(Msg::Error(StreamError::Source(format!(
                    "socket linha {offset}: {why}"
                ))));
                false
            }
        }
    }

    /// Processa uma linha completa; `false` encerra a leitura.
    fn on_line(&self, bytes: &[u8], next_offset: &mut u64) -> bool {
        let Ok(text) = std::str::from_utf8(bytes) else {
            let off = *next_offset;
            *next_offset = off.saturating_add(1);
            return self.on_malformed(off, "UTF-8 inválido");
        };
        let trimmed = text.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            self.skipped.fetch_add(1, Ordering::Relaxed);
            return true;
        }
        let off = *next_offset;
        *next_offset = off.saturating_add(1);
        if off < self.start_offset {
            return true; // resume: pula offsets já commitados
        }
        match serde_json::from_str::<SockLine>(trimmed) {
            Ok(parsed) => {
                let value = match parsed.value {
                    serde_json::Value::String(s) => s,
                    other => other.to_string(),
                };
                let msg = Msg::Line {
                    key: parsed.key,
                    value,
                    event_time: parsed.event_time,
                    offset: off,
                };
                // Falha no envio = receptor descartado: ninguém mais consome.
                self.tx.send(msg).is_ok()
            }
            Err(e) => self.on_malformed(off, &e.to_string()),
        }
    }

    fn run(self, stream: TcpStream) {
        let mut reader = BufReader::new(stream);
        let mut buf = Vec::new();
        let mut next_offset = 0u64;
        let max = self.opts.max_line_bytes;
        loop {
            let keep_going = match read_bounded_line(&mut reader, &mut buf, max) {
                Ok(LineRead::Eof) => false,
                Ok(LineRead::TooLong) => {
                    let off = next_offset;
                    next_offset = next_offset.saturating_add(1);
                    self.on_malformed(off, &format!("linha excede {max} bytes"))
                }
                Ok(LineRead::Line) => self.on_line(&buf, &mut next_offset),
                Err(e) => {
                    let why = if is_timeout(&e) {
                        format!("socket: timeout de leitura após a linha {next_offset}")
                    } else {
                        format!("socket leitura após a linha {next_offset}: {e}")
                    };
                    let _ = self.tx.send(Msg::Error(StreamError::Source(why)));
                    false
                }
            };
            if !keep_going {
                break;
            }
        }
        self.eof_reached.store(true, Ordering::SeqCst);
        // Sempre fecha com o watermark final (EOF, erro, timeout ou modo estrito).
        let _ = self.tx.send(Msg::End);
    }
}

/// Fonte de streaming TCP de linhas NDJSON com leitura desacoplada em background.
pub struct SocketSource {
    name: String,
    rx: Receiver<Msg>,
    skipped: Arc<AtomicU64>,
    malformed: Arc<AtomicU64>,
    eof_reached: Arc<AtomicBool>,
    shutdown_stream: Option<TcpStream>,
    worker: Option<JoinHandle<()>>,
    base_time: i64,
    finished: bool,
}

impl SocketSource {
    /// Inicializa a fonte a partir de um `TcpStream` já conectado (opções padrão).
    pub fn from_stream(stream: TcpStream, peer: String, offsets: &OffsetStore) -> Result<Self> {
        Self::from_stream_with(stream, peer, offsets, SocketOptions::default())
    }

    /// Inicializa a fonte a partir de um `TcpStream` já conectado, com `opts`.
    pub fn from_stream_with(
        stream: TcpStream,
        peer: String,
        offsets: &OffsetStore,
        opts: SocketOptions,
    ) -> Result<Self> {
        if opts.max_line_bytes == 0 {
            return Err(StreamError::Source(
                "socket: max_line_bytes deve ser > 0".into(),
            ));
        }
        if opts.read_timeout.is_some_and(|d| d.is_zero()) {
            return Err(StreamError::Source(
                "socket: read_timeout deve ser > 0".into(),
            ));
        }
        stream
            .set_read_timeout(opts.read_timeout)
            .map_err(|e| StreamError::Source(format!("socket read_timeout: {e}")))?;
        let shutdown_stream = stream.try_clone().ok();
        let (tx, rx) = sync_channel(CHANNEL_CAPACITY);
        let skipped = Arc::new(AtomicU64::new(0));
        let malformed = Arc::new(AtomicU64::new(0));
        let eof_reached = Arc::new(AtomicBool::new(false));
        let ctx = ReaderCtx {
            tx,
            skipped: Arc::clone(&skipped),
            malformed: Arc::clone(&malformed),
            eof_reached: Arc::clone(&eof_reached),
            start_offset: offsets.next_offset(0),
            opts,
        };
        let worker = std::thread::Builder::new()
            .name("socket-source".into())
            .spawn(move || ctx.run(stream))
            .map_err(|e| StreamError::Source(format!("socket: thread leitora: {e}")))?;
        Ok(Self {
            name: format!("socket:{peer}"),
            rx,
            skipped,
            malformed,
            eof_reached,
            shutdown_stream,
            worker: Some(worker),
            base_time: 2_000_000,
            finished: false,
        })
    }

    /// Conecta como cliente em `addr` (opções padrão: connect timeout de 10 s).
    pub fn connect(addr: impl ToSocketAddrs, offsets: &OffsetStore) -> Result<Self> {
        Self::connect_with(addr, offsets, SocketOptions::default())
    }

    /// Conecta como cliente em `addr` respeitando `opts.connect_timeout` em cada endereço.
    pub fn connect_with(
        addr: impl ToSocketAddrs,
        offsets: &OffsetStore,
        opts: SocketOptions,
    ) -> Result<Self> {
        if opts.connect_timeout.is_some_and(|d| d.is_zero()) {
            return Err(StreamError::Source(
                "socket: connect_timeout deve ser > 0".into(),
            ));
        }
        let addrs: Vec<SocketAddr> = addr
            .to_socket_addrs()
            .map_err(|e| StreamError::Source(format!("socket resolve: {e}")))?
            .collect();
        let mut last_err = None;
        for a in &addrs {
            let attempt = match opts.connect_timeout {
                Some(t) => TcpStream::connect_timeout(a, t),
                None => TcpStream::connect(a),
            };
            match attempt {
                Ok(stream) => {
                    return Self::from_stream_with(stream, a.to_string(), offsets, opts);
                }
                Err(e) => last_err = Some(e),
            }
        }
        Err(StreamError::Source(match last_err {
            Some(e) => format!("socket connect: {e}"),
            None => "socket connect: nenhum endereço resolvido".into(),
        }))
    }

    /// Escuta em `addr`, aceita **um** cliente e processa o stream NDJSON.
    pub fn accept_once(addr: impl ToSocketAddrs, offsets: &OffsetStore) -> Result<Self> {
        let listener = TcpListener::bind(addr)
            .map_err(|e| StreamError::Source(format!("socket bind: {e}")))?;
        Self::accept_from(&listener, offsets)
    }

    /// Aceita um cliente de um listener já ligado (útil com porta efêmera 0).
    pub fn accept_from(listener: &TcpListener, offsets: &OffsetStore) -> Result<Self> {
        Self::accept_from_with(listener, offsets, SocketOptions::default())
    }

    /// Como [`Self::accept_from`], com `opts` (timeout de leitura, limite de linha, política).
    pub fn accept_from_with(
        listener: &TcpListener,
        offsets: &OffsetStore,
        opts: SocketOptions,
    ) -> Result<Self> {
        let (stream, peer) = listener
            .accept()
            .map_err(|e| StreamError::Source(format!("socket accept: {e}")))?;
        Self::from_stream_with(stream, peer.to_string(), offsets, opts)
    }

    /// Conecta como servidor escutando em `addr` (alias para `accept_once`).
    pub fn bind(addr: impl ToSocketAddrs, offsets: &OffsetStore) -> Result<Self> {
        Self::accept_once(addr, offsets)
    }

    /// Conecta como servidor escutando em `addr` (alias para `accept_once`).
    pub fn listen(addr: impl ToSocketAddrs, offsets: &OffsetStore) -> Result<Self> {
        Self::accept_once(addr, offsets)
    }

    /// Ajusta o timestamp base para records sem `event_time` (`base + offset * 1000`).
    ///
    /// Aplicado no consumo, portanto vale também para linhas já lidas pela thread.
    pub fn with_base_time(mut self, base_time: i64) -> Self {
        self.base_time = base_time;
        self
    }

    /// Helper para envio de linhas NDJSON para um socket TCP (testes e ferramentas).
    pub fn send_lines(addr: impl ToSocketAddrs, lines: &[&str]) -> Result<()> {
        let mut stream = TcpStream::connect(addr)?;
        for line in lines {
            stream.write_all(line.as_bytes())?;
            stream.write_all(b"\n")?;
        }
        stream.flush()?;
        Ok(())
    }

    /// Quantidade de linhas vazias ou comentários ignorados até agora.
    pub fn skipped(&self) -> u64 {
        self.skipped.load(Ordering::Relaxed)
    }

    /// Quantidade de linhas malformadas ignoradas (política [`MalformedPolicy::Skip`]).
    pub fn malformed(&self) -> u64 {
        self.malformed.load(Ordering::Relaxed)
    }

    /// Indica se a thread leitora já terminou (EOF, erro ou timeout).
    pub fn is_eof(&self) -> bool {
        self.eof_reached.load(Ordering::SeqCst)
    }
}

impl Drop for SocketSource {
    fn drop(&mut self) {
        if let Some(stream) = self.shutdown_stream.take() {
            let _ = stream.shutdown(Shutdown::Both);
        }
        // Descarta o receptor ANTES do join: se a leitora estiver bloqueada num `send`
        // com o canal cheio, o envio falha e ela termina (antes, o drop travava para sempre).
        let (_tx, dummy) = sync_channel(0);
        drop(std::mem::replace(&mut self.rx, dummy));
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

impl Source<String, String> for SocketSource {
    fn name(&self) -> &str {
        &self.name
    }

    fn next_element(&mut self) -> Result<Option<StreamElement<String, String>>> {
        if self.finished {
            return Ok(None);
        }
        match self.rx.recv() {
            Ok(Msg::Line {
                key,
                value,
                event_time,
                offset,
            }) => {
                let default_ts = i64::try_from(offset)
                    .unwrap_or(i64::MAX)
                    .saturating_mul(1000)
                    .saturating_add(self.base_time);
                let et = event_time.unwrap_or(default_ts);
                Ok(Some(StreamElement::Record(Record::new(
                    key,
                    value,
                    et,
                    Offset::new(0, offset),
                ))))
            }
            Ok(Msg::Error(e)) => Err(e),
            Ok(Msg::End) => {
                self.finished = true;
                Ok(Some(StreamElement::Watermark(WATERMARK_MAX)))
            }
            // Canal fechado sem `End` (thread encerrada): fim do stream.
            Err(_) => {
                self.finished = true;
                Ok(None)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::drain_records;
    use std::time::Instant;

    fn serve(lines: Vec<&'static str>) -> (TcpListener, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let h = std::thread::spawn(move || {
            let _ = SocketSource::send_lines(addr, &lines);
        });
        (listener, h)
    }

    #[test]
    fn accept_reads_until_eof_and_counts_skips() {
        let (listener, h) = serve(vec![
            r#"{"key":"a","value":"1","event_time":5}"#,
            "",
            "# c",
            r#"{"key":"b","value":2}"#,
        ]);
        let store = OffsetStore::in_memory();
        let mut src = SocketSource::accept_from(&listener, &store).unwrap();
        h.join().unwrap();
        let recs = drain_records(&mut src).unwrap();
        assert_eq!(src.skipped(), 2);
        assert_eq!(recs.len(), 2);
        assert_eq!(recs[0].event_time, 5);
        assert_eq!(recs[1].value, "2");
        // Vazias/comentários não consomem offset.
        assert_eq!(recs[1].offset, Offset::new(0, 1));
    }

    #[test]
    fn bad_json_is_error_in_strict_mode_and_still_ends_with_watermark() {
        let (listener, h) = serve(vec!["not json", r#"{"key":"x","value":1}"#]);
        let store = OffsetStore::in_memory();
        let opts = SocketOptions {
            malformed: MalformedPolicy::Strict,
            ..SocketOptions::default()
        };
        let mut src = SocketSource::accept_from_with(&listener, &store, opts).unwrap();
        h.join().unwrap();
        assert!(src.next_element().is_err());
        assert_eq!(
            src.next_element().unwrap(),
            Some(StreamElement::Watermark(WATERMARK_MAX))
        );
        assert!(src.next_element().unwrap().is_none());
    }

    #[test]
    fn malformed_lines_are_skipped_counted_and_consume_offsets() {
        let (listener, h) = serve(vec![
            r#"{"key":"a","value":1,"event_time":1}"#,
            "not json",
            r#"{"key":"missing_value"}"#,
            r#"{"key":"b","value":2,"event_time":2}"#,
        ]);
        let store = OffsetStore::in_memory();
        let mut src = SocketSource::accept_from(&listener, &store).unwrap();
        h.join().unwrap();
        let mut els = Vec::new();
        while let Some(el) = src.next_element().expect("Skip nunca devolve erro") {
            els.push(el);
        }
        assert_eq!(els.len(), 3);
        assert_eq!(els[0].as_record().unwrap().offset, Offset::new(0, 0));
        assert_eq!(els[1].as_record().unwrap().offset, Offset::new(0, 3));
        assert_eq!(els[2], StreamElement::Watermark(WATERMARK_MAX));
        assert_eq!(src.malformed(), 2);
    }

    #[test]
    fn overlong_and_invalid_utf8_lines_are_bounded_and_skipped() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let h = std::thread::spawn(move || {
            let mut s = TcpStream::connect(addr).unwrap();
            let long = format!("{{\"key\":\"{}\",\"value\":1}}\n", "x".repeat(10_000));
            s.write_all(long.as_bytes()).unwrap();
            s.write_all(b"\xff\xfe{\"key\":\"bad\"}\n").unwrap();
            s.write_all(b"{\"key\":\"ok\",\"value\":3}\r\n").unwrap();
        });
        let store = OffsetStore::in_memory();
        let opts = SocketOptions {
            max_line_bytes: 64,
            ..SocketOptions::default()
        };
        let mut src = SocketSource::accept_from_with(&listener, &store, opts).unwrap();
        h.join().unwrap();
        let recs = drain_records(&mut src).unwrap();
        assert_eq!(recs.len(), 1);
        assert_eq!(recs[0].key, "ok");
        assert_eq!(recs[0].value, "3");
        assert_eq!(recs[0].offset, Offset::new(0, 2));
        assert_eq!(src.malformed(), 2);
    }

    #[test]
    fn bounded_reader_last_line_without_newline() {
        let mut r = io::Cursor::new(b"abc\nde".to_vec());
        let mut buf = Vec::new();
        assert_eq!(
            read_bounded_line(&mut r, &mut buf, 3).unwrap(),
            LineRead::Line
        );
        assert_eq!(buf, b"abc");
        assert_eq!(
            read_bounded_line(&mut r, &mut buf, 3).unwrap(),
            LineRead::Line
        );
        assert_eq!(buf, b"de");
        assert_eq!(
            read_bounded_line(&mut r, &mut buf, 3).unwrap(),
            LineRead::Eof
        );
        let mut r = io::Cursor::new(b"abcdef\nxy\n".to_vec());
        assert_eq!(
            read_bounded_line(&mut r, &mut buf, 3).unwrap(),
            LineRead::TooLong
        );
        assert_eq!(
            read_bounded_line(&mut r, &mut buf, 3).unwrap(),
            LineRead::Line
        );
        assert_eq!(buf, b"xy");
    }

    #[test]
    fn idle_peer_hits_read_timeout_then_final_watermark() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
        let h = std::thread::spawn(move || {
            let _s = TcpStream::connect(addr).unwrap();
            // Fica ocioso (sem enviar nada) até o teste terminar.
            let _ = done_rx.recv_timeout(Duration::from_secs(5));
        });
        let store = OffsetStore::in_memory();
        let opts = SocketOptions {
            read_timeout: Some(Duration::from_millis(100)),
            ..SocketOptions::default()
        };
        let mut src = SocketSource::accept_from_with(&listener, &store, opts).unwrap();
        let started = Instant::now();
        assert!(matches!(src.next_element(), Err(StreamError::Source(_))));
        assert!(started.elapsed() < Duration::from_secs(4));
        assert_eq!(
            src.next_element().unwrap(),
            Some(StreamElement::Watermark(WATERMARK_MAX))
        );
        assert!(src.next_element().unwrap().is_none());
        done_tx.send(()).unwrap();
        h.join().unwrap();
    }

    #[test]
    fn connect_with_to_closed_port_is_error_not_hang() {
        let addr = {
            let l = TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap()
        };
        let opts = SocketOptions {
            connect_timeout: Some(Duration::from_millis(500)),
            ..SocketOptions::default()
        };
        let store = OffsetStore::in_memory();
        assert!(SocketSource::connect_with(addr, &store, opts).is_err());
    }

    #[test]
    fn invalid_options_are_rejected() {
        let (listener, h) = serve(vec![]);
        let store = OffsetStore::in_memory();
        let opts = SocketOptions {
            max_line_bytes: 0,
            ..SocketOptions::default()
        };
        assert!(SocketSource::accept_from_with(&listener, &store, opts).is_err());
        h.join().unwrap();
    }

    #[test]
    fn drop_with_full_channel_does_not_deadlock() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let sender = std::thread::spawn(move || {
            let lines: Vec<&str> = vec![r#"{"key":"k","value":1}"#; CHANNEL_CAPACITY * 2];
            let _ = SocketSource::send_lines(addr, &lines);
        });
        let store = OffsetStore::in_memory();
        let mut src = SocketSource::accept_from(&listener, &store).unwrap();
        assert!(src.next_element().unwrap().is_some());
        // Dá tempo para a leitora encher o canal e bloquear no `send`.
        std::thread::sleep(Duration::from_millis(200));
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            drop(src);
            let _ = tx.send(());
        });
        assert!(
            rx.recv_timeout(Duration::from_secs(5)).is_ok(),
            "drop travou com o canal cheio"
        );
        sender.join().unwrap();
    }

    #[test]
    fn base_time_applies_to_lines_already_read() {
        let (listener, h) = serve(vec![r#"{"key":"a","value":1}"#, r#"{"key":"b","value":1}"#]);
        let store = OffsetStore::in_memory();
        let src = SocketSource::accept_from(&listener, &store).unwrap();
        h.join().unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while !src.is_eof() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
        }
        // A thread já leu tudo; antes, o base_time chegava tarde demais (corrida).
        let mut src = src.with_base_time(10);
        let recs = drain_records(&mut src).unwrap();
        assert_eq!(
            recs.iter().map(|r| r.event_time).collect::<Vec<_>>(),
            vec![10, 1010]
        );
    }

    #[test]
    fn client_and_server_eof_watermark_max() {
        let (listener, h) = serve(vec![
            r#"{"key":"k1","value":"v1","event_time":100}"#,
            r#"{"key":"k2","value":"v2","event_time":200}"#,
        ]);
        let store = OffsetStore::in_memory();
        let mut src = SocketSource::accept_from(&listener, &store).unwrap();
        h.join().unwrap();

        match src.next_element().unwrap().unwrap() {
            StreamElement::Record(r) => {
                assert_eq!((r.key.as_str(), r.value.as_str()), ("k1", "v1"));
                assert_eq!(r.event_time, 100);
                assert_eq!(r.offset, Offset::new(0, 0));
            }
            other => panic!("esperava Record k1, obteve {other:?}"),
        }
        match src.next_element().unwrap().unwrap() {
            StreamElement::Record(r) => {
                assert_eq!((r.key.as_str(), r.value.as_str()), ("k2", "v2"));
                assert_eq!(r.event_time, 200);
                assert_eq!(r.offset, Offset::new(0, 1));
            }
            other => panic!("esperava Record k2, obteve {other:?}"),
        }
        assert_eq!(
            src.next_element().unwrap().unwrap(),
            StreamElement::Watermark(WATERMARK_MAX)
        );
        assert!(src.next_element().unwrap().is_none());
    }

    #[test]
    fn connect_client_mode() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let h = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .write_all(b"{\"key\":\"client_test\",\"value\":42}\n")
                .unwrap();
            stream.flush().unwrap();
        });
        let store = OffsetStore::in_memory();
        let mut src = SocketSource::connect(addr, &store).unwrap();
        h.join().unwrap();

        let rec = src.next_element().unwrap().unwrap();
        assert!(
            matches!(rec, StreamElement::Record(ref r) if r.key == "client_test" && r.value == "42")
        );
        let wm = src.next_element().unwrap().unwrap();
        assert_eq!(wm, StreamElement::Watermark(WATERMARK_MAX));
        assert!(src.next_element().unwrap().is_none());
    }

    #[test]
    fn offset_resume_skips_committed() {
        let (listener, h) = serve(vec![
            r#"{"key":"r0","value":"0"}"#,
            r#"{"key":"r1","value":"1"}"#,
            r#"{"key":"r2","value":"2"}"#,
        ]);
        let mut store = OffsetStore::in_memory();
        store.commit(Offset::new(0, 1)).unwrap(); // next_offset = 2

        let mut src = SocketSource::accept_from(&listener, &store).unwrap();
        h.join().unwrap();

        match src.next_element().unwrap().unwrap() {
            StreamElement::Record(r) => {
                assert_eq!(r.key, "r2");
                assert_eq!(r.offset, Offset::new(0, 2));
            }
            other => panic!("esperava Record r2, obteve {other:?}"),
        }
        assert_eq!(
            src.next_element().unwrap(),
            Some(StreamElement::Watermark(WATERMARK_MAX))
        );
        assert!(src.next_element().unwrap().is_none());
    }
}
