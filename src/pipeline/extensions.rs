//! Pontes de integração unificadas entre o `Pipeline` canônico e os módulos
//! auxiliares do repositório (`security`, `udf`, `jobspec`, `sql`, `rest`, `queryable`, `api`).
//!
//! Todas as pontes operam sem introduzir runtime assíncrono obrigatório e preservam
//! o determinismo do núcleo síncrono.

use std::collections::{BTreeMap, HashMap};
use std::hash::Hash;
use std::io::{BufRead, Write};
use std::path::Path;
use std::sync::Arc;

use crate::api::{Environment, ExecConfig, LocalExecutor};
use crate::error::{Result, StreamError};
use crate::jobspec::{run as run_jobspec_dag, Dag, JobSpec, Limits as JobLimits, RunConfig, RunOutput};
use crate::metrics::MetricsSnapshot;
use crate::operator::AggregateFn;
use crate::pipeline::runner::{execute_streaming_sql_query, SqlStreamingReport};
use crate::queryable::{MemoryView, QueryableState};
use crate::rest::http::{Method, Request, Response};
use crate::rest::metrics::{render as render_openmetrics, MetricFamily, MetricKind, Sample};
use crate::rest::router::Router;
use crate::security::audit_ledger::AuditLedger;
use crate::security::data_quality::DataQualityFirewall;
use crate::security::pii_masker::PiiPatternScanner;
use crate::source::Source;
use crate::sql::expr::{Datum, Row};
use crate::types::{Offset, Record, StreamElement, WindowResult};
use crate::udf::{Limits as UdfLimits, Record as UdfRecord, Schema as UdfSchema, Type as UdfType, Udf, Value as UdfValue};

// ---------------------------------------------------------------------------
// 1. Middleware plugável (RecordInterceptor + InterceptedSource)
// ---------------------------------------------------------------------------

/// Interceptador de registros plugável antes dos operadores do `Pipeline`.
///
/// Retornar `Ok(Some(rec))` encaminha o registro (eventualmente transformado/mascarado);
/// retornar `Ok(None)` descarta/quarentena o registro sem abortar o stream.
/// Console HTML embarcada servida em `GET /`.
pub const EMBEDDED_DASHBOARD_HTML: &str = include_str!("../../web/dashboard.html");

pub trait RecordInterceptor<K, V> {
    fn on_record(&mut self, record: Record<K, V>) -> Result<Option<Record<K, V>>>;
}

/// Envolve qualquer [`Source`] aplicando um [`RecordInterceptor`] a cada registro
/// antes de entregá-lo ao [`crate::pipeline::Pipeline`].
pub struct InterceptedSource<'a, K, V, S, I> {
    inner: &'a mut S,
    interceptor: I,
    dropped: u64,
    _marker: std::marker::PhantomData<fn() -> (K, V)>,
}

impl<'a, K, V, S, I> InterceptedSource<'a, K, V, S, I>
where
    S: Source<K, V>,
    I: RecordInterceptor<K, V>,
{
    /// Cria uma fonte interceptada.
    pub fn new(inner: &'a mut S, interceptor: I) -> Self {
        Self {
            inner,
            interceptor,
            dropped: 0,
            _marker: std::marker::PhantomData,
        }
    }

    /// Total de registros descartados/quarentenados pelo interceptador.
    pub fn dropped(&self) -> u64 {
        self.dropped
    }

    /// Referência ao interceptador interno (para inspecionar auditoria/quarentena).
    pub fn interceptor(&self) -> &I {
        &self.interceptor
    }

    /// Acesso mutável ao interceptador interno.
    pub fn interceptor_mut(&mut self) -> &mut I {
        &mut self.interceptor
    }
}

impl<K, V, S, I> Source<K, V> for InterceptedSource<'_, K, V, S, I>
where
    S: Source<K, V>,
    I: RecordInterceptor<K, V>,
{
    fn next_element(&mut self) -> Result<Option<StreamElement<K, V>>> {
        loop {
            match self.inner.next_element()? {
                None => return Ok(None),
                Some(StreamElement::Record(rec)) => {
                    if let Some(accepted) = self.interceptor.on_record(rec)? {
                        return Ok(Some(StreamElement::Record(accepted)));
                    }
                    self.dropped = self.dropped.saturating_add(1);
                }
                Some(other) => return Ok(Some(other)),
            }
        }
    }

    fn name(&self) -> &str {
        self.inner.name()
    }
}

/// Interceptador de mascaramento de PII (CPF, e-mail, cartão, telefone, IPv4)
/// usando [`PiiPatternScanner`] sobre chave e valor textuais.
#[derive(Debug, Default)]
pub struct PiiMaskingInterceptor {
    scanner: PiiPatternScanner,
    pub redacted_records: u64,
}

impl PiiMaskingInterceptor {
    pub fn new() -> Self {
        Self {
            scanner: PiiPatternScanner::new(),
            redacted_records: 0,
        }
    }
}

impl RecordInterceptor<String, String> for PiiMaskingInterceptor {
    fn on_record(&mut self, mut record: Record<String, String>) -> Result<Option<Record<String, String>>> {
        let masked_key = self.scanner.scan_and_redact_free_text(&record.key);
        let masked_val = self.scanner.scan_and_redact_free_text(&record.value);
        if masked_key != record.key || masked_val != record.value {
            self.redacted_records = self.redacted_records.saturating_add(1);
            record.key = masked_key;
            record.value = masked_val;
        }
        Ok(Some(record))
    }
}

/// Interceptador de qualidade de dados conectando [`DataQualityFirewall`] ao `Pipeline`.
///
/// Avalia os campos `"key"` e `"value"` do registro; registros reprovados são enviados
/// à quarentena do firewall e descartados do fluxo principal.
pub struct DataQualityInterceptor {
    pub firewall: DataQualityFirewall,
}

impl DataQualityInterceptor {
    pub fn new(firewall: DataQualityFirewall) -> Self {
        Self { firewall }
    }
}

impl RecordInterceptor<String, String> for DataQualityInterceptor {
    fn on_record(&mut self, record: Record<String, String>) -> Result<Option<Record<String, String>>> {
        let mut fields = HashMap::with_capacity(2);
        fields.insert("key".to_string(), record.key.clone());
        fields.insert("value".to_string(), record.value.clone());
        let id = format!("{}:{}", record.offset.partition, record.offset.offset);
        let passed = self.firewall.evaluate(&id, &fields, record.event_time.max(0) as u64);
        if passed {
            Ok(Some(record))
        } else {
            Ok(None)
        }
    }
}

/// Interceptador de auditoria criptográfica que encadeia cada registro em [`AuditLedger`].
pub struct AuditLedgerInterceptor {
    pub ledger: AuditLedger,
    actor: String,
    resource: String,
}

impl AuditLedgerInterceptor {
    pub fn new(actor: impl Into<String>, resource: impl Into<String>) -> Self {
        Self {
            ledger: AuditLedger::new(),
            actor: actor.into(),
            resource: resource.into(),
        }
    }
}

impl<K: std::fmt::Display, V: std::fmt::Display> RecordInterceptor<K, V> for AuditLedgerInterceptor {
    fn on_record(&mut self, record: Record<K, V>) -> Result<Option<Record<K, V>>> {
        let ts = record.event_time.max(0) as u64;
        let payload = format!(
            "key={} val={} p={} off={}",
            record.key, record.value, record.offset.partition, record.offset.offset
        );
        self.ledger
            .append(&self.actor, "RECORD_INGEST", &self.resource, &payload, ts);
        Ok(Some(record))
    }
}

// ---------------------------------------------------------------------------
// 2. UDF Sandbox no Pipeline (UdfFilterInterceptor)
// ---------------------------------------------------------------------------

/// Interceptador de filtro executando uma expressão compilada na VM sandbox [`Udf`]
/// (com teto de combustível e profundidade) sobre registros `(key, value, event_time)`.
pub struct UdfFilterInterceptor {
    udf: Udf,
    pub evaluated: u64,
    pub filtered_out: u64,
}

impl UdfFilterInterceptor {
    /// Compila uma expressão booleana sobre o esquema canônico `{ key: Str, value: Int, event_time: Int }`.
    pub fn compile(expr: &str, limits: UdfLimits) -> Result<Self> {
        let mut schema = UdfSchema::new();
        schema.insert("key".to_string(), UdfType::Str);
        schema.insert("value".to_string(), UdfType::Int);
        schema.insert("event_time".to_string(), UdfType::Int);
        let udf = Udf::compile(expr, &schema, limits)
            .map_err(|e| StreamError::Config(format!("erro ao compilar UDF: {e}")))?;
        if udf.return_type() != UdfType::Bool {
            return Err(StreamError::Config(format!(
                "UDF de filtro deve retornar Bool, obtido {:?}",
                udf.return_type()
            )));
        }
        Ok(Self {
            udf,
            evaluated: 0,
            filtered_out: 0,
        })
    }
}

impl RecordInterceptor<String, i64> for UdfFilterInterceptor {
    fn on_record(&mut self, record: Record<String, i64>) -> Result<Option<Record<String, i64>>> {
        let mut udf_rec = UdfRecord::new();
        udf_rec.insert("key".to_string(), UdfValue::Str(record.key.clone()));
        udf_rec.insert("value".to_string(), UdfValue::Int(record.value));
        udf_rec.insert("event_time".to_string(), UdfValue::Int(record.event_time));
        self.evaluated = self.evaluated.saturating_add(1);
        match self.udf.eval(&udf_rec) {
            Ok(UdfValue::Bool(true)) => Ok(Some(record)),
            Ok(UdfValue::Bool(false)) => {
                self.filtered_out = self.filtered_out.saturating_add(1);
                Ok(None)
            }
            Ok(other) => Err(StreamError::Execution(format!(
                "UDF de filtro retornou tipo inesperado: {other:?}"
            ))),
            Err(e) => Err(StreamError::Execution(format!("falha na execução UDF: {e}"))),
        }
    }
}

// ---------------------------------------------------------------------------
// 3. Jobs Declarativos (`jobspec`) conectados ao motor
// ---------------------------------------------------------------------------

/// Analisa, valida e executa uma especificação declarativa TOML (`jobspec`)
/// retornando o resultado do DAG e sua representação Mermaid.
pub fn run_jobspec_toml(toml_src: &str) -> Result<(RunOutput, String)> {
    let spec = JobSpec::from_toml(toml_src)
        .map_err(|e| StreamError::Config(format!("jobspec inválido: {e}")))?;
    let dag = Dag::build(&spec, &JobLimits::default())
        .map_err(|e| StreamError::Config(format!("DAG inválido: {e}")))?;
    let mermaid = dag.to_mermaid();
    let output = run_jobspec_dag(&dag, &RunConfig::default())
        .map_err(|e| StreamError::Execution(format!("falha ao executar jobspec: {e}")))?;
    Ok((output, mermaid))
}

/// Carrega um arquivo TOML de `jobspec` do disco e executa o DAG correspondente.
pub fn run_jobspec_file(path: impl AsRef<Path>) -> Result<(RunOutput, String)> {
    let text = std::fs::read_to_string(path)?;
    run_jobspec_toml(&text)
}

// ---------------------------------------------------------------------------
// 4. Streaming SQL sobre NDJSON real (Reader -> SQL Engine -> Writer)
// ---------------------------------------------------------------------------

/// Converte um objeto JSON em `sql::expr::Row`.
pub fn json_object_to_sql_row(value: &serde_json::Value) -> Result<Row> {
    let obj = value.as_object().ok_or_else(|| {
        StreamError::Schema("cada linha NDJSON para SQL deve ser um objeto JSON".into())
    })?;
    let mut row = Row::new();
    for (k, v) in obj {
        let datum = match v {
            serde_json::Value::Null => Datum::Null,
            serde_json::Value::Bool(b) => Datum::Bool(*b),
            serde_json::Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    Datum::Int64(i)
                } else if let Some(f) = n.as_f64() {
                    Datum::Float64(f)
                } else {
                    Datum::Utf8(n.to_string())
                }
            }
            serde_json::Value::String(s) => Datum::Utf8(s.clone()),
            other => Datum::Utf8(other.to_string()),
        };
        row.insert(k.clone(), datum);
    }
    Ok(row)
}

/// Converte um `sql::expr::Row` de volta para `serde_json::Value`.
pub fn sql_row_to_json(row: &Row) -> serde_json::Value {
    let mut map = serde_json::Map::new();
    for (k, d) in row {
        let v = match d {
            Datum::Null => serde_json::Value::Null,
            Datum::Bool(b) => serde_json::Value::Bool(*b),
            Datum::Int64(i) => serde_json::Value::from(*i),
            Datum::Float64(f) => serde_json::Number::from_f64(*f)
                .map(serde_json::Value::Number)
                .unwrap_or(serde_json::Value::Null),
            Datum::Utf8(s) => serde_json::Value::String(s.clone()),
        };
        map.insert(k.clone(), v);
    }
    serde_json::Value::Object(map)
}

/// Executa uma consulta SQL streaming sobre registros NDJSON reais lidos de `reader`,
/// gravando opcionalmente as linhas emitidas em `writer` como NDJSON.
pub fn execute_sql_over_ndjson<R: BufRead, W: Write>(
    sql: &str,
    reader: R,
    mut writer: Option<&mut W>,
) -> Result<SqlStreamingReport> {
    let mut rows = Vec::new();
    let mut schema_cols = Vec::new();
    for line in reader.lines() {
        let line = line?;
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let val: serde_json::Value = serde_json::from_str(trimmed)?;
        let row = json_object_to_sql_row(&val)?;
        if schema_cols.is_empty() {
            schema_cols = row.keys().cloned().collect();
        }
        rows.push(row);
    }
    let report = execute_streaming_sql_query(sql, schema_cols, &rows)
        .map_err(StreamError::Execution)?;
    if let Some(ref mut out) = writer {
        for row in &report.output_rows {
            let line = serde_json::to_string(&sql_row_to_json(row))?;
            out.write_all(line.as_bytes())?;
            out.write_all(b"\n")?;
        }
        out.flush()?;
    }
    Ok(report)
}

// ---------------------------------------------------------------------------
// 5. Plano de Controle Local Autenticado (OpenMetrics + Queryable State)
// ---------------------------------------------------------------------------

/// Renderiza um [`MetricsSnapshot`] do núcleo em formato textual OpenMetrics/Prometheus.
pub fn render_engine_openmetrics(snapshot: &MetricsSnapshot) -> String {
    let counters = [
        ("stream_engine_records_in_total", "Total de registros ingeridos", snapshot.records_in),
        ("stream_engine_records_filtered_total", "Registros descartados por filtro", snapshot.records_filtered),
        ("stream_engine_late_dropped_total", "Registros atrasados descartados", snapshot.late_records_dropped),
        ("stream_engine_late_accepted_total", "Registros atrasados aceitos", snapshot.late_records_accepted),
        ("stream_engine_windows_closed_total", "Janelas emitidas", snapshot.windows_closed),
        ("stream_engine_checkpoints_completed_total", "Checkpoints concluídos", snapshot.checkpoints_completed),
        ("stream_engine_offset_commits_total", "Commits de offset", snapshot.offset_commits),
        ("stream_engine_sink_writes_total", "Escritas em sink", snapshot.sink_writes),
    ];
    let families: Vec<MetricFamily> = counters
        .into_iter()
        .map(|(name, help, val)| MetricFamily {
            name: name.to_string(),
            help: help.to_string(),
            kind: MetricKind::Counter,
            samples: vec![Sample {
                labels: Vec::new(),
                value: val as f64,
            }],
        })
        .collect();
    render_openmetrics(&families)
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn authorize_bearer(req: &Request, expected_token: &str) -> bool {
    let Some(header) = req.header("authorization") else {
        return false;
    };
    let Some(token) = header.strip_prefix("Bearer ") else {
        return false;
    };
    constant_time_eq(token.as_bytes(), expected_token.as_bytes())
}

/// Constrói um [`Router`] HTTP local com autenticação Bearer obrigatória expondo:
/// - `GET /health` (público)
/// - `GET /metrics` (OpenMetrics do motor, protegido por Bearer Token)
/// - `GET /state/{key}` (consulta ao [`MemoryView`] do módulo `queryable`, protegido por Bearer Token)
pub fn build_authenticated_control_router(
    bearer_token: impl Into<String>,
    metrics: Arc<crate::metrics::Metrics>,
    state_view: Arc<MemoryView>,
) -> Result<Router> {
    let token = Arc::new(bearer_token.into());
    if token.trim().is_empty() {
        return Err(StreamError::Config(
            "bearer_token do control plane não pode ser vazio".into(),
        ));
    }

    let mut router = Router::new();
    router
        .add(
            Method::Get,
            "/health",
            |_req, _params| Response::json(200, &serde_json::json!({"status": "ok"})),
        )
        .map_err(|e| StreamError::Config(e.to_string()))?;

    let t_metrics = Arc::clone(&token);
    router
        .add(
            Method::Get,
            "/metrics",
            move |req, _params| {
                if !authorize_bearer(req, &t_metrics) {
                    return Response::json(401, &serde_json::json!({"error": "unauthorized"}));
                }
                let snap = metrics.snapshot();
                Response::text(200, "text/plain; version=0.0.4; charset=utf-8", render_engine_openmetrics(&snap))
            },
        )
        .map_err(|e| StreamError::Config(e.to_string()))?;

    let t_state = Arc::clone(&token);
    router
        .add(
            Method::Get,
            "/state/{key}",
            move |req, params| {
                if !authorize_bearer(req, &t_state) {
                    return Response::json(401, &serde_json::json!({"error": "unauthorized"}));
                }
                let key = params.get("key").unwrap_or_default();
                match state_view.get(key) {
                    Some(val) => Response::json(200, &serde_json::json!({"key": key, "value": val})),
                    None => Response::json(404, &serde_json::json!({"error": "not_found"})),
                }
            },
        )
        .map_err(|e| StreamError::Config(e.to_string()))?;

    Ok(router)
}

// ---------------------------------------------------------------------------
// 6. Ponte de Execução Paralela Opt-In (`api::LocalExecutor`)
// ---------------------------------------------------------------------------

/// Executa agregação tumbling sobre um lote de registros usando o executor multi-thread
/// com canais limitados e backpressure de [`crate::api::LocalExecutor`].
///
/// Suporta `AggregateFn::Count` e `AggregateFn::Sum` com `parallelism >= 1`.
pub fn execute_parallel_tumbling<K>(
    records: Vec<Record<K, i64>>,
    window_ms: i64,
    agg: AggregateFn,
    parallelism: usize,
) -> Result<Vec<WindowResult<K, i64>>>
where
    K: Eq + Hash + Ord + Clone + Send + Sync + 'static,
{
    if window_ms <= 0 {
        return Err(StreamError::Pipeline("window_ms deve ser > 0".into()));
    }
    let workers = parallelism.max(1);
    let mut max_offsets: BTreeMap<(K, i64), Offset> = BTreeMap::new();
    for r in &records {
        let ws = r.event_time.div_euclid(window_ms) * window_ms;
        max_offsets
            .entry((r.key.clone(), ws))
            .and_modify(|off| {
                if r.offset > *off {
                    *off = r.offset;
                }
            })
            .or_insert(r.offset);
    }

    let env = Environment::new().with_parallelism(workers);
    let stream = env.from_vec_with_ts(records, |r: &Record<K, i64>| r.event_time);
    let windowed = stream
        .key_by(|r: &Record<K, i64>| r.key.clone())
        .window_tumbling(window_ms);

    let mut out = Vec::new();
    match agg {
        AggregateFn::Count => {
            let handle = windowed.count().collect();
            let exec = LocalExecutor::new(ExecConfig {
                deterministic: workers == 1,
                ..ExecConfig::default()
            });
            exec.execute(&env)
                .map_err(|e| StreamError::Execution(format!("LocalExecutor falhou: {e}")))?;
            for w in handle.take() {
                let max_offset = max_offsets
                    .get(&(w.key.clone(), w.start))
                    .copied()
                    .unwrap_or(Offset::new(0, 0));
                out.push(WindowResult {
                    key: w.key,
                    window_start: w.start,
                    window_end: w.end,
                    aggregate: i64::try_from(w.value).unwrap_or(i64::MAX),
                    max_offset,
                });
            }
        }
        AggregateFn::Sum => {
            let handle = windowed.sum(|r: &Record<K, i64>| r.value).collect();
            let exec = LocalExecutor::new(ExecConfig {
                deterministic: workers == 1,
                ..ExecConfig::default()
            });
            exec.execute(&env)
                .map_err(|e| StreamError::Execution(format!("LocalExecutor falhou: {e}")))?;
            for w in handle.take() {
                let max_offset = max_offsets
                    .get(&(w.key.clone(), w.start))
                    .copied()
                    .unwrap_or(Offset::new(0, 0));
                out.push(WindowResult {
                    key: w.key,
                    window_start: w.start,
                    window_end: w.end,
                    aggregate: w.value,
                    max_offset,
                });
            }
        }
        other => {
            return Err(StreamError::Pipeline(format!(
                "execute_parallel_tumbling suporta Count/Sum; recebido {other:?}"
            )));
        }
    }

    out.sort_by(|a, b| a.window_start.cmp(&b.window_start).then_with(|| a.key.cmp(&b.key)));
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::offset::OffsetStore;
    use crate::pipeline::{Pipeline, PipelineConfig, VecElementSource};
    use crate::rest::http::RequestParser;
    use crate::rest::router::RouteMatch;
    use crate::security::data_quality::QualityRule;
    use crate::sink::MemorySink;

    #[test]
    fn pii_and_dq_and_audit_interceptors_integrate_with_pipeline() {
        let mut src = VecElementSource::new(
            "raw",
            vec![
                StreamElement::Record(Record::new(
                    "user@example.com".to_string(),
                    "10".to_string(),
                    100,
                    Offset::new(0, 0),
                )),
                StreamElement::Watermark(2000),
            ],
        );
        let mut intercepted = InterceptedSource::new(&mut src, PiiMaskingInterceptor::new());
        let mut p = Pipeline::new(PipelineConfig::default(), OffsetStore::in_memory());
        let mut sink = MemorySink::new();
        let res = p
            .execute(&mut intercepted, |v| v, |_| true, |k, _| k.clone(), &mut sink)
            .unwrap();
        assert_eq!(res.len(), 1);
        assert_ne!(res[0].key, "user@example.com");
        assert_eq!(intercepted.interceptor().redacted_records, 1);

        let mut fw = DataQualityFirewall::new();
        fw.add_rule(QualityRule::NotEmpty {
            field: "value".into(),
        });
        let mut dq = DataQualityInterceptor::new(fw);
        assert!(dq
            .on_record(Record::new("k".into(), "".into(), 10, Offset::new(0, 0)))
            .unwrap()
            .is_none());
        assert!(dq
            .on_record(Record::new("k".into(), "42".into(), 20, Offset::new(0, 1)))
            .unwrap()
            .is_some());

        let mut audit = AuditLedgerInterceptor::new("svc", "orders");
        assert!(audit
            .on_record(Record::new("k", 42, 100, Offset::new(0, 0)))
            .unwrap()
            .is_some());
        assert!(audit.ledger.verify_chain());
        assert_eq!(audit.ledger.len(), 1);
    }

    #[test]
    fn udf_filter_interceptor_runs_in_pipeline() {
        let mut src = VecElementSource::new(
            "nums",
            vec![
                StreamElement::Record(Record::new("a".to_string(), 5, 100, Offset::new(0, 0))),
                StreamElement::Record(Record::new("a".to_string(), 25, 200, Offset::new(0, 1))),
                StreamElement::Watermark(2000),
            ],
        );
        let udf = UdfFilterInterceptor::compile("value >= 10", UdfLimits::default()).unwrap();
        let mut intercepted = InterceptedSource::new(&mut src, udf);
        let mut p = Pipeline::new(
            PipelineConfig {
                window_ms: 1000,
                agg: AggregateFn::Sum,
                ..Default::default()
            },
            OffsetStore::in_memory(),
        );
        let mut sink = MemorySink::new();
        let res = p
            .execute(&mut intercepted, |v| v, |_| true, |k, _| k.clone(), &mut sink)
            .unwrap();
        assert_eq!(res.len(), 1);
        assert_eq!(res[0].aggregate, 25);
        assert_eq!(intercepted.dropped(), 1);
    }

    #[test]
    fn sql_over_ndjson_reads_and_writes_real_lines() {
        let input = br#"{"region":"BR","amount":150}
{"region":"US","amount":50}
{"region":"EU","amount":300}
"#;
        let mut out = Vec::new();
        let rep = execute_sql_over_ndjson(
            "SELECT region, amount FROM orders WHERE amount > 100 LIMIT 10",
            &input[..],
            Some(&mut out),
        )
        .unwrap();
        assert_eq!(rep.rows_scanned, 3);
        assert_eq!(rep.rows_emitted, 2);
        let out_str = String::from_utf8(out).unwrap();
        assert_eq!(out_str.lines().count(), 2);
    }

    #[test]
    fn authenticated_control_router_enforces_bearer_token() {
        let metrics = Arc::new(crate::metrics::Metrics::new());
        metrics.inc_records_in(7);
        let view = Arc::new(
            MemoryView::from_snapshot(1, vec![("sku:A".to_string(), "15".to_string())]).unwrap(),
        );
        let router = build_authenticated_control_router("secret-123", metrics, view).unwrap();

        let mut parser = RequestParser::new(crate::rest::http::Limits::default());
        let req_unauth = parser
            .feed(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .unwrap()
            .unwrap();
        let RouteMatch::Found(h, p) = router.route(req_unauth.method, &req_unauth.path) else {
            panic!("route missing");
        };
        assert_eq!(h(&req_unauth, &p).status, 401);

        let mut parser2 = RequestParser::new(crate::rest::http::Limits::default());
        let req_ok = parser2
            .feed(b"GET /state/sku:A HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer secret-123\r\n\r\n")
            .unwrap()
            .unwrap();
        let RouteMatch::Found(h2, p2) = router.route(req_ok.method, &req_ok.path) else {
            panic!("route missing");
        };
        assert_eq!(h2(&req_ok, &p2).status, 200);
    }

    #[test]
    fn execute_parallel_tumbling_matches_expected_sums() {
        let recs = vec![
            Record::new("a".to_string(), 10, 100, Offset::new(0, 0)),
            Record::new("a".to_string(), 5, 400, Offset::new(0, 1)),
            Record::new("b".to_string(), 7, 1200, Offset::new(0, 2)),
        ];
        let res = execute_parallel_tumbling(recs, 1000, AggregateFn::Sum, 2).unwrap();
        assert_eq!(res.len(), 2);
        assert_eq!(res[0].key, "a");
        assert_eq!(res[0].aggregate, 15);
        assert_eq!(res[1].key, "b");
        assert_eq!(res[1].aggregate, 7);
    }
}
