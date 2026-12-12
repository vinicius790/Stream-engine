//! `PrintSink`: escreve WindowResult legível (ou JSON lines) em qualquer `Write`.

use std::fmt::Debug;
use std::io::{self, Write};

use serde::Serialize;

use super::Sink;
use crate::error::Result;
use crate::types::WindowResult;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PrintFormat {
    #[default]
    Human,
    JsonLines,
}

pub struct PrintSink<W: Write> {
    name: String,
    out: W,
    format: PrintFormat,
    count: u64,
}

impl PrintSink<io::Stdout> {
    pub fn stdout() -> Self {
        Self::new("print", io::stdout(), PrintFormat::Human)
    }
}

impl<W: Write> PrintSink<W> {
    pub fn new(name: impl Into<String>, out: W, format: PrintFormat) -> Self {
        Self {
            name: name.into(),
            out,
            format,
            count: 0,
        }
    }
    pub fn count(&self) -> u64 {
        self.count
    }
    pub fn into_inner(self) -> W {
        self.out
    }
}

impl<K, V, W> Sink<K, V> for PrintSink<W>
where
    K: Debug + Serialize,
    V: Debug + Serialize,
    W: Write,
{
    fn invoke(&mut self, r: &WindowResult<K, V>) -> Result<()> {
        match self.format {
            PrintFormat::Human => writeln!(
                self.out,
                "[{}, {}) key={:?} agg={:?} max_offset={}",
                r.window_start, r.window_end, r.key, r.aggregate, r.max_offset
            )?,
            PrintFormat::JsonLines => {
                serde_json::to_writer(&mut self.out, r)?;
                self.out.write_all(b"\n")?;
            }
        }
        self.count += 1;
        Ok(())
    }
    fn flush(&mut self) -> Result<()> {
        self.out.flush()?;
        Ok(())
    }
    fn name(&self) -> &str {
        &self.name
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Offset;

    fn wr() -> WindowResult<String, i64> {
        WindowResult {
            key: "w".into(),
            window_start: 0,
            window_end: 10,
            aggregate: 3,
            max_offset: Offset::new(0, 5),
        }
    }

    #[test]
    fn human_line() {
        let mut s = PrintSink::new("p", Vec::new(), PrintFormat::Human);
        s.invoke(&wr()).unwrap();
        Sink::<String, i64>::flush(&mut s).unwrap();
        assert_eq!(s.count(), 1);
        let txt = String::from_utf8(s.into_inner()).unwrap();
        assert_eq!(txt, "[0, 10) key=\"w\" agg=3 max_offset=p0:5\n");
    }

    #[test]
    fn json_lines_roundtrip() {
        let mut s = PrintSink::new("p", Vec::new(), PrintFormat::JsonLines);
        s.invoke(&wr()).unwrap();
        s.invoke(&wr()).unwrap();
        let txt = String::from_utf8(s.into_inner()).unwrap();
        let lines: Vec<_> = txt.lines().collect();
        assert_eq!(lines.len(), 2);
        let back: WindowResult<String, i64> = serde_json::from_str(lines[0]).unwrap();
        assert_eq!(back, wr());
    }
}
