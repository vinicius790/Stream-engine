//! Interpretador do plano sobre registros JSON em memória, com watermarks de
//! tempo de evento.
//!
//! Modelo: cada nó, em ordem topológica, consome os fluxos completos de suas
//! entradas e produz um fluxo de `Item`s (registros e watermarks). As
//! fontes emitem `watermark = max_ts - max_out_of_orderness - 1` depois de
//! cada registro e um watermark final `i64::MAX` que descarrega as janelas.
//! Uma janela `[s, e)` dispara quando o watermark alcança `e - 1`; registros
//! cujas janelas já dispararam são descartados como atrasados. O `union`
//! mescla por tempo e emite o mínimo dos watermarks das entradas.
//!
//! Semântica do filtro: campo ausente nunca satisfaz o predicado (inclusive
//! `ne`); comparações de ordem só valem entre números ou entre textos.

use std::cmp::Ordering;
use std::collections::BTreeMap;

use serde_json::{Map, Value};

use super::dag::{Dag, Node, Op};
use super::error::{JobError, Result};
use super::spec::{AggKind, CmpOp, SinkKind, SourceKind};

/// Configuração de execução.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunConfig {
    /// Desordem máxima tolerada (ms) para o cálculo dos watermarks.
    pub max_out_of_orderness: i64,
    /// Máximo de registros lidos por fonte.
    pub max_records_per_source: usize,
    /// Máximo de acumuladores de janela vivos por nó.
    pub max_window_state: usize,
    /// Tamanho máximo (bytes) de um arquivo de fonte.
    pub max_file_bytes: u64,
    /// Se falso, sinks `file` não gravam (apenas coletam em memória).
    pub write_files: bool,
}

impl Default for RunConfig {
    fn default() -> Self {
        RunConfig {
            max_out_of_orderness: 0,
            max_records_per_source: 1_000_000,
            max_window_state: 100_000,
            max_file_bytes: 16 << 20,
            write_files: true,
        }
    }
}

/// Contadores da execução.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RunStats {
    /// Registros lidos de todas as fontes.
    pub records_in: u64,
    /// Registros descartados por chegarem atrasados em janelas.
    pub late_dropped: u64,
    /// Janelas disparadas.
    pub windows_fired: u64,
    /// Registros entregues a sinks.
    pub records_out: u64,
}

/// Resultado de uma execução.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RunOutput {
    /// Registros recebidos por cada sink, indexados pelo id do sink.
    pub sinks: BTreeMap<String, Vec<Value>>,
    /// Contadores.
    pub stats: RunStats,
}

#[derive(Debug, Clone, PartialEq)]
struct Event {
    ts: i64,
    key: Option<Value>,
    value: Value,
}

#[derive(Debug, Clone, PartialEq)]
enum Item {
    Rec(Event),
    Wm(i64),
}

impl Item {
    fn time(&self) -> i64 {
        match self {
            Item::Rec(e) => e.ts,
            Item::Wm(w) => *w,
        }
    }
}

/// Avalia `actual <op> expected` conforme a semântica descrita no módulo.
fn eval_cmp(actual: &Value, op: CmpOp, expected: &Value) -> bool {
    fn order(a: &Value, b: &Value) -> Option<Ordering> {
        match (a, b) {
            (Value::Number(_), Value::Number(_)) => a.as_f64()?.partial_cmp(&b.as_f64()?),
            (Value::String(x), Value::String(y)) => Some(x.cmp(y)),
            _ => None,
        }
    }
    let eq = match (actual, expected) {
        (Value::Number(_), Value::Number(_)) => actual.as_f64() == expected.as_f64(),
        _ => actual == expected,
    };
    match op {
        CmpOp::Eq => eq,
        CmpOp::Ne => !eq,
        CmpOp::Lt => order(actual, expected) == Some(Ordering::Less),
        CmpOp::Le => matches!(
            order(actual, expected),
            Some(Ordering::Less | Ordering::Equal)
        ),
        CmpOp::Gt => order(actual, expected) == Some(Ordering::Greater),
        CmpOp::Ge => matches!(
            order(actual, expected),
            Some(Ordering::Greater | Ordering::Equal)
        ),
    }
}

fn load_source(node: &Node, cfg: &RunConfig) -> Result<Vec<Value>> {
    let Op::Source {
        kind,
        path,
        records,
        ..
    } = &node.op
    else {
        return Err(JobError::runtime(&node.id, "nó não é uma fonte"));
    };
    let list = match kind {
        SourceKind::Memory => records.clone(),
        SourceKind::File => {
            let p = path.clone().unwrap_or_default();
            let io = |e: std::io::Error| JobError::Io {
                path: p.clone(),
                message: e.to_string(),
            };
            let meta = std::fs::metadata(&p).map_err(io)?;
            if meta.len() > cfg.max_file_bytes {
                return Err(JobError::limit(
                    &node.id,
                    format!(
                        "arquivo com {} bytes excede {}",
                        meta.len(),
                        cfg.max_file_bytes
                    ),
                ));
            }
            let text = std::fs::read_to_string(&p).map_err(io)?;
            let mut out = Vec::new();
            for (n, line) in text.lines().enumerate() {
                if line.trim().is_empty() {
                    continue;
                }
                if out.len() >= cfg.max_records_per_source {
                    break;
                }
                let v: Value = serde_json::from_str(line).map_err(|e| {
                    JobError::runtime(&node.id, format!("linha {} inválida: {e}", n + 1))
                })?;
                out.push(v);
            }
            out
        }
    };
    if list.len() > cfg.max_records_per_source {
        return Err(JobError::limit(
            &node.id,
            format!(
                "{} registros excedem o máximo de {}",
                list.len(),
                cfg.max_records_per_source
            ),
        ));
    }
    Ok(list)
}

fn run_source(node: &Node, cfg: &RunConfig, stats: &mut RunStats) -> Result<Vec<Item>> {
    let Op::Source { time_field, .. } = &node.op else {
        return Err(JobError::runtime(&node.id, "nó não é uma fonte"));
    };
    let records = load_source(node, cfg)?;
    let mut out = Vec::with_capacity(records.len() * 2 + 1);
    let mut max_ts = i64::MIN;
    let mut wm = i64::MIN;
    for (n, rec) in records.into_iter().enumerate() {
        let ts = rec.get(time_field).and_then(Value::as_i64).ok_or_else(|| {
            JobError::runtime(
                &node.id,
                format!("registro {n}: campo de tempo '{time_field}' ausente ou não inteiro"),
            )
        })?;
        stats.records_in += 1;
        out.push(Item::Rec(Event {
            ts,
            key: None,
            value: rec,
        }));
        max_ts = max_ts.max(ts);
        let cand = max_ts
            .saturating_sub(cfg.max_out_of_orderness.max(0))
            .saturating_sub(1);
        if cand > wm {
            wm = cand;
            out.push(Item::Wm(wm));
        }
    }
    out.push(Item::Wm(i64::MAX));
    Ok(out)
}

fn run_map(node: &Node, fields: &[String], input: &[Item]) -> Result<Vec<Item>> {
    let mut out = Vec::with_capacity(input.len());
    for it in input {
        match it {
            Item::Wm(w) => out.push(Item::Wm(*w)),
            Item::Rec(e) => {
                let obj = e
                    .value
                    .as_object()
                    .ok_or_else(|| JobError::runtime(&node.id, "registro não é um objeto JSON"))?;
                let mut m = Map::new();
                for f in fields {
                    if let Some(v) = obj.get(f) {
                        m.insert(f.clone(), v.clone());
                    }
                }
                out.push(Item::Rec(Event {
                    ts: e.ts,
                    key: e.key.clone(),
                    value: Value::Object(m),
                }));
            }
        }
    }
    Ok(out)
}

fn run_key_by(node: &Node, field: &str, input: &[Item]) -> Result<Vec<Item>> {
    let mut out = Vec::with_capacity(input.len());
    for it in input {
        match it {
            Item::Wm(w) => out.push(Item::Wm(*w)),
            Item::Rec(e) => {
                let key = e.value.get(field).cloned().ok_or_else(|| {
                    JobError::runtime(&node.id, format!("campo de chave '{field}' ausente"))
                })?;
                out.push(Item::Rec(Event {
                    ts: e.ts,
                    key: Some(key),
                    value: e.value.clone(),
                }));
            }
        }
    }
    Ok(out)
}

fn merge(inputs: &[&Vec<Item>]) -> Vec<Item> {
    let n = inputs.len();
    let mut pos = vec![0usize; n];
    let mut wms = vec![i64::MIN; n];
    let mut last = i64::MIN;
    let mut out = Vec::new();
    loop {
        let mut best: Option<(i64, usize)> = None;
        for (i, v) in inputs.iter().enumerate() {
            if let Some(it) = v.get(pos[i]) {
                let t = it.time();
                if best.is_none_or(|(bt, _)| t < bt) {
                    best = Some((t, i));
                }
            }
        }
        let Some((_, i)) = best else { break };
        match &inputs[i][pos[i]] {
            Item::Rec(e) => out.push(Item::Rec(e.clone())),
            Item::Wm(w) => {
                wms[i] = *w;
                let m = wms.iter().copied().min().unwrap_or(i64::MIN);
                if m > last {
                    last = m;
                    out.push(Item::Wm(m));
                }
            }
        }
        pos[i] += 1;
    }
    out
}

#[derive(Debug, Clone)]
struct Acc {
    key: Value,
    start: i64,
    count: u64,
    sum: f64,
    min: f64,
    max: f64,
}

impl Acc {
    fn new(key: Value, start: i64) -> Acc {
        Acc {
            key,
            start,
            count: 0,
            sum: 0.0,
            min: f64::INFINITY,
            max: f64::NEG_INFINITY,
        }
    }

    fn add(&mut self, x: f64) {
        self.count += 1;
        self.sum += x;
        self.min = self.min.min(x);
        self.max = self.max.max(x);
    }

    fn result(&self, agg: AggKind, node: &str) -> Result<Value> {
        let num = |f: f64| {
            if !f.is_finite() {
                return Err(JobError::runtime(node, "resultado de agregação não finito"));
            }
            serde_json::to_value(f)
                .map_err(|e| JobError::runtime(node, format!("falha ao serializar: {e}")))
        };
        match agg {
            AggKind::Count => Ok(Value::from(self.count)),
            AggKind::Sum => num(self.sum),
            AggKind::Avg => num(self.sum / self.count as f64),
            AggKind::Min => num(self.min),
            AggKind::Max => num(self.max),
        }
    }
}

type WindowState = BTreeMap<(i64, String), Acc>;

fn fire(
    node: &Node,
    state: &mut WindowState,
    wm: i64,
    agg: AggKind,
    out: &mut Vec<Item>,
    stats: &mut RunStats,
) -> Result<()> {
    while let Some(((end, _), _)) = state.first_key_value() {
        if end.saturating_sub(1) > wm {
            break;
        }
        let Some(((end, _), acc)) = state.pop_first() else {
            break;
        };
        let mut m = Map::new();
        m.insert("key".to_string(), acc.key.clone());
        m.insert("window_start".to_string(), Value::from(acc.start));
        m.insert("window_end".to_string(), Value::from(end));
        m.insert(agg.as_str().to_string(), acc.result(agg, &node.id)?);
        stats.windows_fired += 1;
        out.push(Item::Rec(Event {
            ts: end - 1,
            key: Some(acc.key),
            value: Value::Object(m),
        }));
    }
    Ok(())
}

fn run_window(
    node: &Node,
    cfg: &RunConfig,
    input: &[Item],
    stats: &mut RunStats,
) -> Result<Vec<Item>> {
    let Op::Window {
        size,
        slide,
        agg,
        field,
        ..
    } = &node.op
    else {
        return Err(JobError::runtime(&node.id, "nó não é uma janela"));
    };
    let (size, slide, agg) = (*size, *slide, *agg);
    let mut state: WindowState = BTreeMap::new();
    let mut out = Vec::new();
    let mut cur_wm = i64::MIN;
    for it in input {
        match it {
            Item::Wm(w) => {
                if *w > cur_wm {
                    cur_wm = *w;
                    fire(node, &mut state, cur_wm, agg, &mut out, stats)?;
                    out.push(Item::Wm(cur_wm));
                }
            }
            Item::Rec(e) => {
                let key = e
                    .key
                    .clone()
                    .ok_or_else(|| JobError::runtime(&node.id, "registro sem chave"))?;
                let x = match (agg, field) {
                    (AggKind::Count, _) | (_, None) => 0.0,
                    (_, Some(f)) => e.value.get(f).and_then(Value::as_f64).ok_or_else(|| {
                        JobError::runtime(&node.id, format!("campo numérico '{f}' ausente"))
                    })?,
                };
                let overflow = || JobError::runtime(&node.id, "overflow no tempo de evento");
                let key_repr = key.to_string();
                let mut start =
                    e.ts.checked_sub(e.ts.rem_euclid(slide))
                        .ok_or_else(overflow)?;
                let lower = e.ts.checked_sub(size).ok_or_else(overflow)?;
                let mut accepted = false;
                while start > lower {
                    let end = start.checked_add(size).ok_or_else(overflow)?;
                    if end - 1 > cur_wm {
                        accepted = true;
                        let k = (end, key_repr.clone());
                        if !state.contains_key(&k) && state.len() >= cfg.max_window_state {
                            return Err(JobError::limit(
                                &node.id,
                                format!(
                                    "estado de janelas excede o máximo de {}",
                                    cfg.max_window_state
                                ),
                            ));
                        }
                        state
                            .entry(k)
                            .or_insert_with(|| Acc::new(key.clone(), start))
                            .add(x);
                    }
                    start = match start.checked_sub(slide) {
                        Some(s) => s,
                        None => break,
                    };
                }
                if !accepted {
                    stats.late_dropped += 1;
                }
            }
        }
    }
    Ok(out)
}

fn run_sink(
    node: &Node,
    cfg: &RunConfig,
    input: &[Item],
    stats: &mut RunStats,
) -> Result<Vec<Value>> {
    let Op::Sink { kind, path } = &node.op else {
        return Err(JobError::runtime(&node.id, "nó não é um sink"));
    };
    let values: Vec<Value> = input
        .iter()
        .filter_map(|i| match i {
            Item::Rec(e) => Some(e.value.clone()),
            Item::Wm(_) => None,
        })
        .collect();
    stats.records_out += values.len() as u64;
    if *kind == SinkKind::File && cfg.write_files {
        let p = path.clone().unwrap_or_default();
        let mut text = String::new();
        for v in &values {
            text.push_str(&v.to_string());
            text.push('\n');
        }
        std::fs::write(&p, text).map_err(|e| JobError::Io {
            path: p.clone(),
            message: e.to_string(),
        })?;
    }
    Ok(values)
}

/// Executa o job inteiro e devolve os registros de cada sink.
pub fn run(dag: &Dag, cfg: &RunConfig) -> Result<RunOutput> {
    let mut outs: Vec<Vec<Item>> = vec![Vec::new(); dag.nodes.len()];
    let mut result = RunOutput::default();
    for &i in &dag.order {
        let node = &dag.nodes[i];
        let produced = match &node.op {
            Op::Source { .. } => run_source(node, cfg, &mut result.stats)?,
            Op::Map { fields } => run_map(node, fields, &outs[node.inputs[0]])?,
            Op::Filter { field, cmp, value } => outs[node.inputs[0]]
                .iter()
                .filter(|it| match it {
                    Item::Wm(_) => true,
                    Item::Rec(e) => e.value.get(field).is_some_and(|a| eval_cmp(a, *cmp, value)),
                })
                .cloned()
                .collect(),
            Op::KeyBy { field } => run_key_by(node, field, &outs[node.inputs[0]])?,
            Op::Window { .. } => run_window(node, cfg, &outs[node.inputs[0]], &mut result.stats)?,
            Op::Union => {
                let ins: Vec<&Vec<Item>> = node.inputs.iter().map(|&k| &outs[k]).collect();
                merge(&ins)
            }
            Op::Sink { .. } => {
                let vals = run_sink(node, cfg, &outs[node.inputs[0]], &mut result.stats)?;
                result.sinks.insert(node.id.clone(), vals);
                Vec::new()
            }
        };
        outs[i] = produced;
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::super::dag::tests::job;
    use super::super::dag::Limits;
    use super::*;
    use serde_json::json;

    fn exec(t: &str, cfg: &RunConfig) -> Result<RunOutput> {
        run(&Dag::from_toml(t, &Limits::default())?, cfg)
    }

    fn src(id: &str, recs: &str) -> String {
        format!(
            "[[nodes]]\nid = \"{id}\"\nkind = \"source\"\nsource = \"memory\"\nrecords = {recs}\n"
        )
    }

    fn node(id: &str, kind: &str, inputs: &str, extra: &str) -> String {
        format!("[[nodes]]\nid = \"{id}\"\nkind = \"{kind}\"\ninputs = {inputs}\n{extra}\n")
    }

    fn sink(input: &str) -> String {
        node(
            "out",
            "sink",
            &format!("[\"{input}\"]"),
            "sink = \"memory\"",
        )
    }

    #[test]
    fn eval_cmp_semantica() {
        assert!(eval_cmp(&json!(1), CmpOp::Eq, &json!(1.0)));
        assert!(eval_cmp(&json!("a"), CmpOp::Ne, &json!("b")));
        assert!(eval_cmp(&json!(2), CmpOp::Gt, &json!(1)));
        assert!(eval_cmp(&json!(2), CmpOp::Ge, &json!(2)));
        assert!(eval_cmp(&json!(1), CmpOp::Le, &json!(1)));
        assert!(eval_cmp(&json!("a"), CmpOp::Lt, &json!("b")));
        assert!(!eval_cmp(&json!("a"), CmpOp::Lt, &json!(1)));
        assert!(!eval_cmp(&json!(null), CmpOp::Gt, &json!(1)));
        assert!(eval_cmp(&json!(null), CmpOp::Ne, &json!(1)));
    }

    #[test]
    fn map_e_filter() {
        let t = job(&format!(
            "{}{}{}{}",
            src(
                "s",
                "[{ts=1,a=1,b=\"x\"},{ts=2,a=5,b=\"y\"},{ts=3,b=\"z\"}]"
            ),
            node(
                "f",
                "filter",
                "[\"s\"]",
                "field = \"a\"\nop = \"ge\"\nvalue = 2"
            ),
            node("m", "map", "[\"f\"]", "fields = [\"b\", \"nao_existe\"]"),
            sink("m")
        ));
        let r = exec(&t, &RunConfig::default()).unwrap();
        assert_eq!(r.sinks["out"], vec![json!({"b": "y"})]);
        assert_eq!(r.stats.records_in, 3);
        assert_eq!(r.stats.records_out, 1);
    }

    #[test]
    fn janela_tumbling_soma() {
        let t = job(&format!(
            "{}{}{}{}",
            src(
                "s",
                "[{ts=1,u=\"a\",v=1},{ts=5,u=\"a\",v=2},{ts=7,u=\"b\",v=10},{ts=12,u=\"a\",v=4}]"
            ),
            node("k", "key_by", "[\"s\"]", "field = \"u\""),
            node(
                "w",
                "window",
                "[\"k\"]",
                "window = \"tumbling\"\nsize = 10\nagg = \"sum\"\nfield = \"v\""
            ),
            sink("w")
        ));
        let r = exec(&t, &RunConfig::default()).unwrap();
        assert_eq!(
            r.sinks["out"],
            vec![
                json!({"key":"a","window_start":0,"window_end":10,"sum":3.0}),
                json!({"key":"b","window_start":0,"window_end":10,"sum":10.0}),
                json!({"key":"a","window_start":10,"window_end":20,"sum":4.0}),
            ]
        );
        assert_eq!(r.stats.windows_fired, 3);
        assert_eq!(r.stats.late_dropped, 0);
    }

    #[test]
    fn janela_deslizante_count() {
        let t = job(&format!(
            "{}{}{}{}",
            src("s", "[{ts=7,u=\"a\"}]"),
            node("k", "key_by", "[\"s\"]", "field = \"u\""),
            node(
                "w",
                "window",
                "[\"k\"]",
                "window = \"sliding\"\nsize = 10\nslide = 5\nagg = \"count\""
            ),
            sink("w")
        ));
        let r = exec(&t, &RunConfig::default()).unwrap();
        assert_eq!(
            r.sinks["out"],
            vec![
                json!({"key":"a","window_start":0,"window_end":10,"count":1}),
                json!({"key":"a","window_start":5,"window_end":15,"count":1}),
            ]
        );
    }

    #[test]
    fn avg_min_max() {
        for (agg, want) in [("avg", 2.0), ("min", 1.0), ("max", 3.0)] {
            let t = job(&format!(
                "{}{}{}{}",
                src("s", "[{ts=1,u=1,v=1},{ts=2,u=1,v=2},{ts=3,u=1,v=3}]"),
                node("k", "key_by", "[\"s\"]", "field = \"u\""),
                node(
                    "w",
                    "window",
                    "[\"k\"]",
                    &format!("window = \"tumbling\"\nsize = 100\nagg = \"{agg}\"\nfield = \"v\"")
                ),
                sink("w")
            ));
            let r = exec(&t, &RunConfig::default()).unwrap();
            assert_eq!(r.sinks["out"][0][agg].as_f64(), Some(want), "{agg}");
        }
    }

    #[test]
    fn registro_atrasado_e_descartado() {
        let t = job(&format!(
            "{}{}{}{}",
            src("s", "[{ts=1,u=\"a\"},{ts=25,u=\"a\"},{ts=3,u=\"a\"}]"),
            node("k", "key_by", "[\"s\"]", "field = \"u\""),
            node(
                "w",
                "window",
                "[\"k\"]",
                "window = \"tumbling\"\nsize = 10\nagg = \"count\""
            ),
            sink("w")
        ));
        let r = exec(&t, &RunConfig::default()).unwrap();
        assert_eq!(r.sinks["out"].len(), 2);
        assert_eq!(r.sinks["out"][0]["window_start"], 0);
        assert_eq!(r.sinks["out"][0]["count"], 1);
        assert_eq!(r.stats.late_dropped, 1);
        // com tolerância suficiente o registro entra na janela
        let cfg = RunConfig {
            max_out_of_orderness: 30,
            ..RunConfig::default()
        };
        let r = exec(&t, &cfg).unwrap();
        assert_eq!(r.sinks["out"][0]["count"], 2);
        assert_eq!(r.stats.late_dropped, 0);
    }

    #[test]
    fn union_mescla_e_agrega() {
        let t = job(&format!(
            "{}{}{}{}{}{}",
            src("a", "[{ts=1,u=\"x\",v=1},{ts=11,u=\"x\",v=1}]"),
            src("b", "[{ts=2,u=\"x\",v=1}]"),
            node("u", "union", "[\"a\", \"b\"]", ""),
            node("k", "key_by", "[\"u\"]", "field = \"u\""),
            node(
                "w",
                "window",
                "[\"k\"]",
                "window = \"tumbling\"\nsize = 10\nagg = \"count\""
            ),
            sink("w")
        ));
        let r = exec(&t, &RunConfig::default()).unwrap();
        assert_eq!(
            r.sinks["out"],
            vec![
                json!({"key":"x","window_start":0,"window_end":10,"count":2}),
                json!({"key":"x","window_start":10,"window_end":20,"count":1}),
            ]
        );
        assert_eq!(r.stats.records_in, 3);
    }

    #[test]
    fn merge_emite_minimo_dos_watermarks() {
        let ev = |ts| {
            Item::Rec(Event {
                ts,
                key: None,
                value: json!(ts),
            })
        };
        let a = vec![ev(1), Item::Wm(5), Item::Wm(i64::MAX)];
        let b = vec![ev(2), Item::Wm(3), Item::Wm(i64::MAX)];
        let m = merge(&[&a, &b]);
        let wms: Vec<i64> = m
            .iter()
            .filter_map(|i| match i {
                Item::Wm(w) => Some(*w),
                Item::Rec(_) => None,
            })
            .collect();
        assert_eq!(wms, vec![3, i64::MAX]);
        assert_eq!(m.iter().filter(|i| matches!(i, Item::Rec(_))).count(), 2);
    }

    #[test]
    fn erros_de_execucao() {
        let w = |s: &str| job(&format!("{}{}", s, sink("s")));
        // sem campo de tempo
        let e = exec(&w(&src("s", "[{x=1}]")), &RunConfig::default()).unwrap_err();
        assert!(matches!(e, JobError::Runtime { .. }));
        // registro não-objeto no map
        let t = job(&format!(
            "{}{}{}",
            src("s", "[{ts=1}]"),
            node("m", "map", "[\"s\"]", "fields = [\"ts\"]"),
            sink("m")
        ));
        assert!(exec(&t, &RunConfig::default()).is_ok());
        // chave ausente
        let t = job(&format!(
            "{}{}{}",
            src("s", "[{ts=1}]"),
            node("k", "key_by", "[\"s\"]", "field = \"u\""),
            sink("k")
        ));
        assert!(matches!(
            exec(&t, &RunConfig::default()),
            Err(JobError::Runtime { .. })
        ));
        // campo numérico ausente
        let t = job(&format!(
            "{}{}{}{}",
            src("s", "[{ts=1,u=1}]"),
            node("k", "key_by", "[\"s\"]", "field = \"u\""),
            node(
                "w",
                "window",
                "[\"k\"]",
                "window = \"tumbling\"\nsize = 10\nagg = \"sum\"\nfield = \"v\""
            ),
            sink("w")
        ));
        assert!(matches!(
            exec(&t, &RunConfig::default()),
            Err(JobError::Runtime { .. })
        ));
    }

    #[test]
    fn limites_de_execucao() {
        let t = job(&format!(
            "{}{}",
            src("s", "[{ts=1},{ts=2},{ts=3}]"),
            sink("s")
        ));
        let cfg = RunConfig {
            max_records_per_source: 2,
            ..RunConfig::default()
        };
        assert!(matches!(exec(&t, &cfg), Err(JobError::Limit { .. })));
        // estado de janelas
        let t = job(&format!(
            "{}{}{}{}",
            src("s", "[{ts=1,u=1},{ts=2,u=2},{ts=3,u=3}]"),
            node("k", "key_by", "[\"s\"]", "field = \"u\""),
            node(
                "w",
                "window",
                "[\"k\"]",
                "window = \"tumbling\"\nsize = 100\nagg = \"count\""
            ),
            sink("w")
        ));
        let cfg = RunConfig {
            max_window_state: 2,
            ..RunConfig::default()
        };
        assert!(matches!(exec(&t, &cfg), Err(JobError::Limit { .. })));
    }

    #[test]
    fn fonte_e_sink_em_arquivo() {
        let dir = std::env::temp_dir().join(format!("jobspec_unit_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let inp = dir.join("in.jsonl");
        let outp = dir.join("out.jsonl");
        std::fs::write(&inp, "{\"ts\":1,\"a\":1}\n\n{\"ts\":2,\"a\":2}\n").unwrap();
        let p = |x: &std::path::Path| x.to_string_lossy().replace('\\', "/");
        let t = job(&format!(
            "[[nodes]]\nid = \"s\"\nkind = \"source\"\nsource = \"file\"\npath = \"{}\"\n{}",
            p(&inp),
            node(
                "out",
                "sink",
                "[\"s\"]",
                &format!("sink = \"file\"\npath = \"{}\"", p(&outp))
            )
        ));
        let r = exec(&t, &RunConfig::default()).unwrap();
        assert_eq!(r.sinks["out"].len(), 2);
        let text = std::fs::read_to_string(&outp).unwrap();
        assert_eq!(text.lines().count(), 2);
        // sem gravar
        std::fs::remove_file(&outp).unwrap();
        let cfg = RunConfig {
            write_files: false,
            ..RunConfig::default()
        };
        exec(&t, &cfg).unwrap();
        assert!(!outp.exists());
        // arquivo ausente e arquivo grande demais
        let t2 = t.replace("in.jsonl", "nao_existe.jsonl");
        assert!(matches!(
            exec(&t2, &RunConfig::default()),
            Err(JobError::Io { .. })
        ));
        let cfg = RunConfig {
            max_file_bytes: 3,
            ..RunConfig::default()
        };
        assert!(matches!(exec(&t, &cfg), Err(JobError::Limit { .. })));
        std::fs::write(&inp, "nao json\n").unwrap();
        assert!(matches!(
            exec(&t, &RunConfig::default()),
            Err(JobError::Runtime { .. })
        ));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn execucao_e_deterministica() {
        let t = job(&format!(
            "{}{}{}{}",
            src("s", "[{ts=1,u=\"a\"},{ts=2,u=\"b\"},{ts=15,u=\"a\"}]"),
            node("k", "key_by", "[\"s\"]", "field = \"u\""),
            node(
                "w",
                "window",
                "[\"k\"]",
                "window = \"sliding\"\nsize = 10\nslide = 5\nagg = \"count\""
            ),
            sink("w")
        ));
        let a = exec(&t, &RunConfig::default()).unwrap();
        let b = exec(&t, &RunConfig::default()).unwrap();
        assert_eq!(a, b);
    }
}
