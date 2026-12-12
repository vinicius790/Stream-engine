//! Métricas em formato de exposição de texto Prometheus (versão 0.0.4), com escaping.

use super::http::Method;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

/// Máximo de séries distintas (método, status) mantidas por [`HttpMetrics`].
const MAX_SERIES: usize = 256;

/// Tipo de uma família de métricas.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetricKind {
    /// Contador monotônico.
    Counter,
    /// Medidor (pode subir e descer).
    Gauge,
}

impl MetricKind {
    fn as_str(&self) -> &'static str {
        match self {
            MetricKind::Counter => "counter",
            MetricKind::Gauge => "gauge",
        }
    }
}

/// Uma amostra (série) de uma família.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Sample {
    /// Pares rótulo/valor.
    pub labels: Vec<(String, String)>,
    /// Valor numérico.
    pub value: f64,
}

/// Família de métricas: nome, ajuda, tipo e amostras.
#[derive(Debug, Clone, PartialEq)]
pub struct MetricFamily {
    /// Nome (sanitizado na renderização).
    pub name: String,
    /// Texto de ajuda.
    pub help: String,
    /// Tipo.
    pub kind: MetricKind,
    /// Amostras.
    pub samples: Vec<Sample>,
}

/// Escapa valor de rótulo: `\`, `"` e quebra de linha.
pub fn escape_label_value(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            c => out.push(c),
        }
    }
    out
}

/// Escapa texto de `# HELP`: `\` e quebra de linha.
pub fn escape_help(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            c => out.push(c),
        }
    }
    out
}

/// Troca caracteres inválidos por `_`; `allow_colon` vale para nomes de métricas.
pub fn sanitize_name(s: &str, allow_colon: bool) -> String {
    let ok = |c: char, first: bool| {
        c.is_ascii_alphabetic()
            || c == '_'
            || (allow_colon && c == ':')
            || (!first && c.is_ascii_digit())
    };
    let mut out: String = s
        .chars()
        .enumerate()
        .map(|(i, c)| if ok(c, i == 0) { c } else { '_' })
        .collect();
    if out.is_empty() {
        out.push('_');
    }
    out
}

/// Formata um valor conforme a exposição Prometheus.
pub fn format_value(v: f64) -> String {
    if v.is_nan() {
        "NaN".into()
    } else if v == f64::INFINITY {
        "+Inf".into()
    } else if v == f64::NEG_INFINITY {
        "-Inf".into()
    } else if v.fract() == 0.0 && v.abs() < 1e15 {
        format!("{}", v as i64)
    } else {
        format!("{v}")
    }
}

/// Renderiza as famílias no formato de texto Prometheus.
pub fn render(families: &[MetricFamily]) -> String {
    let mut out = String::new();
    for f in families {
        let name = sanitize_name(&f.name, true);
        out.push_str(&format!("# HELP {} {}\n", name, escape_help(&f.help)));
        out.push_str(&format!("# TYPE {} {}\n", name, f.kind.as_str()));
        for s in &f.samples {
            out.push_str(&name);
            if !s.labels.is_empty() {
                out.push('{');
                let parts: Vec<String> = s
                    .labels
                    .iter()
                    .map(|(k, v)| {
                        format!("{}=\"{}\"", sanitize_name(k, false), escape_label_value(v))
                    })
                    .collect();
                out.push_str(&parts.join(","));
                out.push('}');
            }
            out.push(' ');
            out.push_str(&format_value(s.value));
            out.push('\n');
        }
    }
    out
}

/// Métricas HTTP do servidor (thread-safe, com cardinalidade limitada).
#[derive(Debug, Default)]
pub struct HttpMetrics {
    requests: Mutex<BTreeMap<(&'static str, u16), u64>>,
    rejected: AtomicU64,
    dropped_series: AtomicU64,
}

impl HttpMetrics {
    /// Registra uma resposta; `method` é `None` quando a requisição nem foi interpretada.
    pub fn record(&self, method: Option<Method>, status: u16) {
        let key = (method.map_or("INVALID", |m| m.as_str()), status);
        let mut g = self.requests.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(c) = g.get_mut(&key) {
            *c = c.saturating_add(1);
        } else if g.len() < MAX_SERIES {
            g.insert(key, 1);
        } else {
            self.dropped_series.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Conta uma conexão recusada por excesso de conexões.
    pub fn record_rejected(&self) {
        self.rejected.fetch_add(1, Ordering::Relaxed);
    }

    /// Total de requisições registradas.
    pub fn total(&self) -> u64 {
        let g = self.requests.lock().unwrap_or_else(|e| e.into_inner());
        g.values().fold(0u64, |a, b| a.saturating_add(*b))
    }

    /// Conexões recusadas.
    pub fn rejected(&self) -> u64 {
        self.rejected.load(Ordering::Relaxed)
    }

    /// Famílias para exposição.
    pub fn families(&self) -> Vec<MetricFamily> {
        let samples: Vec<Sample> = {
            let g = self.requests.lock().unwrap_or_else(|e| e.into_inner());
            g.iter()
                .map(|((m, s), c)| Sample {
                    labels: vec![
                        ("method".into(), (*m).to_string()),
                        ("status".into(), s.to_string()),
                    ],
                    value: *c as f64,
                })
                .collect()
        };
        let single = |name: &str, help: &str, v: u64| MetricFamily {
            name: name.into(),
            help: help.into(),
            kind: MetricKind::Counter,
            samples: vec![Sample {
                labels: vec![],
                value: v as f64,
            }],
        };
        vec![
            MetricFamily {
                name: "stream_engine_rest_http_requests_total".into(),
                help: "Requisições HTTP atendidas por método e status.".into(),
                kind: MetricKind::Counter,
                samples,
            },
            single(
                "stream_engine_rest_connections_rejected_total",
                "Conexões recusadas por excesso de conexões simultâneas.",
                self.rejected(),
            ),
            single(
                "stream_engine_rest_series_dropped_total",
                "Observações descartadas por limite de cardinalidade.",
                self.dropped_series.load(Ordering::Relaxed),
            ),
        ]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn escaping() {
        assert_eq!(escape_label_value("a\\b\"c\nd"), "a\\\\b\\\"c\\nd");
        assert_eq!(escape_help("a\\b\nc\"d"), "a\\\\b\\nc\"d");
    }

    #[test]
    fn sanitize() {
        assert_eq!(sanitize_name("a-b.c", true), "a_b_c");
        assert_eq!(sanitize_name("1abc", true), "_abc");
        assert_eq!(sanitize_name("a:b", true), "a:b");
        assert_eq!(sanitize_name("a:b", false), "a_b");
        assert_eq!(sanitize_name("", true), "_");
    }

    #[test]
    fn values() {
        assert_eq!(format_value(3.0), "3");
        assert_eq!(format_value(-2.0), "-2");
        assert_eq!(format_value(0.5), "0.5");
        assert_eq!(format_value(f64::NAN), "NaN");
        assert_eq!(format_value(f64::INFINITY), "+Inf");
        assert_eq!(format_value(f64::NEG_INFINITY), "-Inf");
        assert_eq!(format_value(1e20), "100000000000000000000");
    }

    #[test]
    fn render_family() {
        let f = MetricFamily {
            name: "my-metric".into(),
            help: "linha1\nlinha2".into(),
            kind: MetricKind::Gauge,
            samples: vec![
                Sample {
                    labels: vec![("l-1".into(), "va\"l\\\n".into())],
                    value: 2.0,
                },
                Sample::default(),
            ],
        };
        let out = render(&[f]);
        let expected = "# HELP my_metric linha1\\nlinha2\n# TYPE my_metric gauge\n\
my_metric{l_1=\"va\\\"l\\\\\\n\"} 2\nmy_metric 0\n";
        assert_eq!(out, expected);
    }

    #[test]
    fn http_metrics_counts() {
        let m = HttpMetrics::default();
        m.record(Some(Method::Get), 200);
        m.record(Some(Method::Get), 200);
        m.record(None, 400);
        m.record_rejected();
        assert_eq!(m.total(), 3);
        assert_eq!(m.rejected(), 1);
        let text = render(&m.families());
        assert!(text
            .contains("stream_engine_rest_http_requests_total{method=\"GET\",status=\"200\"} 2"));
        assert!(text.contains("method=\"INVALID\",status=\"400\"} 1"));
        assert!(text.contains("# TYPE stream_engine_rest_connections_rejected_total counter"));
    }

    #[test]
    fn cardinality_is_bounded() {
        let m = HttpMetrics::default();
        for s in 0..(MAX_SERIES as u16 + 50) {
            m.record(Some(Method::Get), 100 + s);
        }
        assert_eq!(m.total(), MAX_SERIES as u64);
        let text = render(&m.families());
        assert!(text.contains("stream_engine_rest_series_dropped_total 50"));
    }
}
