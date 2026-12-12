//! Campanha determinística de fuzzing dos parsers (`udf`, `rest`, `jobspec`, `format`, `sql`) com semente explícita.

use std::io::Cursor;
use crate::format::{ReadLimits, SefReader};
use crate::jobspec::{Dag, Limits as JobLimits};
use crate::rest::http::{HttpLimits, Request};
use crate::sql::lexer_parser::parse_rich_sql;
use crate::testkit::rng::Rng;
use crate::udf::{Limits as UdfLimits, Schema as UdfSchema, Udf};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ParserFuzzReport {
    pub seed: u64, pub iterations_per_parser: usize,
    pub udf_compiled_ok: usize, pub udf_rejected_cleanly: usize,
    pub rest_parsed_ok: usize, pub rest_rejected_cleanly: usize,
    pub jobspec_parsed_ok: usize, pub jobspec_rejected_cleanly: usize,
    pub sef_parsed_ok: usize, pub sef_rejected_cleanly: usize,
    pub sql_parsed_ok: usize, pub sql_rejected_cleanly: usize,
}

pub struct ParserFuzzSuite;
impl ParserFuzzSuite {
    fn mutate_bytes(rng: &mut Rng, seed_corpus: &[&[u8]]) -> Vec<u8> {
        let base = seed_corpus[rng.usize_below(seed_corpus.len())];
        let mut buf = base.to_vec();
        let ops = 1 + rng.usize_below(4);
        for _ in 0..ops {
            match rng.usize_below(4) {
                0 if !buf.is_empty() => { let i = rng.usize_below(buf.len()); buf[i] ^= (rng.next_u64() & 0xFF) as u8; }
                1 if !buf.is_empty() => { let i = rng.usize_below(buf.len()); buf.remove(i); }
                2 => { let i = if buf.is_empty() { 0 } else { rng.usize_below(buf.len()) }; buf.insert(i, (rng.next_u64() & 0xFF) as u8); }
                _ if buf.len() > 2 => { let nl = rng.usize_below(buf.len()); buf.truncate(nl); }
                _ => {}
            }
        }
        buf
    }
    pub fn run_campaign(seed: u64, iterations_per_parser: usize) -> ParserFuzzReport {
        let mut rng = Rng::new(seed);
        let mut rep = ParserFuzzReport { seed, iterations_per_parser, ..Default::default() };
        let udf_seeds: &[&[u8]] = &[b"1 + 2 * 3", b"if 10 > 5 { upper(\"abc\") } else { \"z\" }", b"let x = 42; x / (x - 42)", b"coalesce(null, 99)"];
        let rest_seeds: &[&[u8]] = &[b"GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n", b"POST /jobs HTTP/1.1\r\nHost: localhost\r\nContent-Length: 2\r\n\r\n{}", b"GET /state/foo%20bar HTTP/1.1\r\nAuthorization: Bearer tok\r\n\r\n"];
        let jobspec_seeds: &[&[u8]] = &[b"name = \"f\"\n[[nodes]]\nid = \"s\"\nkind = \"source\"\nsource = \"memory\"\nrecords = []\n[[nodes]]\nid = \"k\"\nkind = \"sink\"\ninputs = [\"s\"]\nsink = \"memory\"\n", b"name = \"bad\"\n[[nodes]]\nid = \"a\"\nkind = \"filter\"\ninputs = [\"a\"]\n"];
        let sef_seeds: &[&[u8]] = &[b"SEF1\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00SEF1", b"BAD_MAGIC_HEADER_0000"];
        let sql_seeds: &[&[u8]] = &[b"SELECT region, SUM(amount) AS total FROM orders WHERE amount >= 50 GROUP BY region, TUMBLE(ts, 1000)", b"SELECT a, b FROM t WHERE x = 1 LIMIT 10"];
        for _ in 0..iterations_per_parser {
            let u_raw = Self::mutate_bytes(&mut rng, udf_seeds);
            match Udf::compile(&String::from_utf8_lossy(&u_raw), &UdfSchema::new(), UdfLimits::default()) {
                Ok(prog) => { rep.udf_compiled_ok += 1; let _ = prog.eval(&crate::udf::Record::new()); }
                Err(_) => rep.udf_rejected_cleanly += 1,
            }
            let r_raw = Self::mutate_bytes(&mut rng, rest_seeds);
            match Request::parse(&mut Cursor::new(r_raw), &HttpLimits::default()) {
                Ok(_) => rep.rest_parsed_ok += 1, Err(_) => rep.rest_rejected_cleanly += 1,
            }
            let j_raw = Self::mutate_bytes(&mut rng, jobspec_seeds);
            match Dag::from_toml(&String::from_utf8_lossy(&j_raw), &JobLimits::default()) {
                Ok(_) => rep.jobspec_parsed_ok += 1, Err(_) => rep.jobspec_rejected_cleanly += 1,
            }
            let s_raw = Self::mutate_bytes(&mut rng, sef_seeds);
            match SefReader::open_with(Cursor::new(s_raw), ReadLimits::default()) {
                Ok(_) => rep.sef_parsed_ok += 1, Err(_) => rep.sef_rejected_cleanly += 1,
            }
            let q_raw = Self::mutate_bytes(&mut rng, sql_seeds);
            match parse_rich_sql(&String::from_utf8_lossy(&q_raw)) {
                Ok(_) => rep.sql_parsed_ok += 1, Err(_) => rep.sql_rejected_cleanly += 1,
            }
        }
        rep
    }
}
