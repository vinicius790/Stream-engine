//! Testes de grafo multi-stream: `union` (N streams do mesmo tipo), `connect`
//! (dois streams tipados + `CoProcessFunction`) e a integração no `Pipeline`.
//! Cobre `AC-UNION-CONNECT` do `qa/CANONICAL-AC-PACK.md`.

use std::collections::HashMap;

use stream_engine::operator::{
    connect, union_by_event_time, union_concat, AggregateFn, CoElement, CoProcessFunction,
};
use stream_engine::pipeline::{run_pipeline_union_collect, UnionMode, VecElementSource};
use stream_engine::{
    MemorySink, Offset, OffsetStore, Pipeline, PipelineConfig, Record, StreamElement,
};

type El = StreamElement<String, i64>;

fn rec(key: &str, t: i64) -> El {
    StreamElement::Record(Record::new(key.to_string(), 1, t, Offset::new(0, t as u64)))
}

fn three_streams() -> Vec<Vec<El>> {
    vec![
        vec![
            rec("x", 100),
            rec("y", 400),
            rec("x", 700),
            StreamElement::Watermark(700),
        ],
        vec![
            rec("y", 200),
            rec("x", 500),
            rec("y", 800),
            StreamElement::Watermark(800),
        ],
        vec![
            rec("x", 300),
            rec("z", 600),
            rec("z", 900),
            StreamElement::Watermark(650),
        ],
    ]
}

#[test]
fn union_three_streams_sorted_and_counts() {
    let out = union_by_event_time(three_streams());

    // Watermark efetiva = mínimo das últimas watermarks das três entradas.
    assert_eq!(out.effective_watermark, Some(650));
    // Só a watermark combinada aparece, logo após os registros que ela cobre.
    assert_eq!(out.watermarks(), vec![650]);
    assert_eq!(out.elements[6], StreamElement::Watermark(650));

    assert_eq!(out.record_count(), 9);
    let records = out.into_records();
    let times: Vec<i64> = records.iter().map(|r| r.event_time).collect();
    assert_eq!(times, vec![100, 200, 300, 400, 500, 600, 700, 800, 900]);

    let mut counts: HashMap<String, usize> = HashMap::new();
    for r in &records {
        *counts.entry(r.key.clone()).or_insert(0) += 1;
    }
    assert_eq!(counts["x"], 4);
    assert_eq!(counts["y"], 3);
    assert_eq!(counts["z"], 2);

    // Concatenação: ordem das entradas, mesma watermark (no final).
    let concat = union_concat(three_streams());
    assert_eq!(concat.effective_watermark, Some(650));
    assert_eq!(concat.elements.last(), Some(&StreamElement::Watermark(650)));
    let concat_times: Vec<i64> = concat.into_records().iter().map(|r| r.event_time).collect();
    assert_eq!(
        concat_times,
        vec![100, 400, 700, 200, 500, 800, 300, 600, 900]
    );
}

/// Saldo por chave: pedidos (lado 1) somam, pagamentos (lado 2) subtraem.
#[derive(Default)]
struct Balance {
    open: HashMap<&'static str, i64>,
    events: usize,
}

impl Balance {
    fn apply(&mut self, t: i64, key: &'static str, delta: i64, out: &mut Vec<String>) {
        self.events += 1;
        let bal = self.open.entry(key).or_insert(0);
        *bal += delta;
        out.push(format!("{key}:{bal}@{t}"));
    }
}

impl CoProcessFunction<(&'static str, i64), (&'static str, i64)> for Balance {
    type Output = String;

    fn process_element1(
        &mut self,
        t: i64,
        (k, amount): (&'static str, i64),
        out: &mut Vec<String>,
    ) {
        self.apply(t, k, amount, out);
    }

    fn process_element2(
        &mut self,
        t: i64,
        (k, amount): (&'static str, i64),
        out: &mut Vec<String>,
    ) {
        self.apply(t, k, -amount, out);
    }

    fn on_finish(&mut self, out: &mut Vec<String>) {
        out.push(format!("events={}", self.events));
    }
}

#[test]
fn connect_coprocess_stateful_and_empty_sides() {
    let orders = vec![(10, ("a", 100)), (30, ("b", 50))];
    let payments = vec![(20, ("a", 40)), (30, ("a", 60))];

    // Dois lados: mescla por event_time (empate: lado 1 primeiro), estado compartilhado.
    let both = connect(orders.clone(), payments.clone());
    assert_eq!(both.effective_watermark(), Some(30));
    let out = both.run(&mut Balance::default());
    assert_eq!(
        out,
        vec!["a:100@10", "a:60@20", "b:50@30", "a:0@30", "events=4"]
    );

    // Lado direito vazio: não segura a watermark nem quebra o processamento.
    let only_orders = connect(orders, Vec::new());
    assert_eq!(only_orders.effective_watermark(), Some(30));
    assert_eq!(
        only_orders.run(&mut Balance::default()),
        vec!["a:100@10", "b:50@30", "events=2"]
    );

    // Lado esquerdo vazio.
    let only_payments = connect(Vec::new(), payments);
    assert_eq!(only_payments.effective_watermark(), Some(30));
    let elements = only_payments.clone().into_elements();
    assert!(elements.iter().all(CoElement::is_right));
    assert_eq!(
        only_payments.run(&mut Balance::default()),
        vec!["a:-40@20", "a:-100@30", "events=2"]
    );

    // Ambos vazios: sem watermark, só o `on_finish`.
    let none = connect::<(&'static str, i64), (&'static str, i64)>(Vec::new(), Vec::new());
    assert!(none.is_empty());
    assert_eq!(none.effective_watermark(), None);
    assert_eq!(none.run(&mut Balance::default()), vec!["events=0"]);
}

#[test]
fn pipeline_union_by_event_time_closes_windows_on_min_watermark() {
    let mut a = VecElementSource::new(
        "a",
        vec![
            rec("x", 100),
            rec("y", 1500),
            StreamElement::Watermark(2000),
        ],
    );
    let mut b = VecElementSource::new("b", vec![rec("x", 900), StreamElement::Watermark(1200)]);
    let mut pipeline = Pipeline::new(PipelineConfig::default(), OffsetStore::in_memory());
    let mut sink = MemorySink::new();

    let out = run_pipeline_union_collect(&mut pipeline, &mut [&mut a, &mut b], &mut sink).unwrap();

    assert_eq!(out.input_streams, 2);
    assert_eq!(out.effective_watermark, Some(1200));
    assert_eq!(out.stats.records_in, 3);
    let mut got: Vec<(String, i64, i64)> = sink
        .results
        .iter()
        .map(|w| (w.key.clone(), w.window_start, w.aggregate))
        .collect();
    got.sort();
    assert_eq!(
        got,
        vec![("x".to_string(), 0, 2), ("y".to_string(), 1000, 1)]
    );
    assert_eq!(out.results.len(), 2);
}

#[test]
fn pipeline_union_concat_with_map_filter_key() {
    let mut a = VecElementSource::new("a", vec![rec("x", 100), rec("y", 1500)]);
    let mut b = VecElementSource::new("b", vec![rec("x", 900), StreamElement::Watermark(1200)]);
    let mut pipeline = Pipeline::new(
        PipelineConfig {
            agg: AggregateFn::Sum,
            ..Default::default()
        },
        OffsetStore::in_memory(),
    );
    let mut sink = MemorySink::new();

    let out = pipeline
        .execute_union(
            &mut [&mut a, &mut b],
            UnionMode::Concat,
            |v: i64| v * 2,
            |r: &Record<String, i64>| r.key != "y",
            |k: &String, _: &i64| k.to_uppercase(),
            &mut sink,
        )
        .unwrap();

    // `a` não emitiu watermark: a watermark efetiva fica retida.
    assert_eq!(out.effective_watermark, None);
    assert_eq!(out.stats.records_filtered, 1);
    assert_eq!(out.results.len(), 1);
    assert_eq!(
        (
            out.results[0].key.as_str(),
            out.results[0].window_start,
            out.results[0].aggregate
        ),
        ("X", 0, 4)
    );
}
