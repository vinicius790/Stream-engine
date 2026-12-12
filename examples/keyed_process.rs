//! Exemplo de `KeyedProcessFunction` + `TimerService` (estilo Apache Flink).
//!
//! Um monitor de heartbeat por sensor: cada pulso (re)arma um timer de
//! event-time de 5 s (apagando o anterior); se o watermark passar do prazo sem
//! novo pulso, o timer dispara e emite um alerta. Um timer de processing-time
//! (relógio manual, determinístico) emite um relatório periódico.
//!
//! Parte 1 usa o operador diretamente; parte 2 roda o mesmo operador num
//! `ProcessPipeline` (source → operador → sink → commit de offsets).
//!
//! Execução:
//! ```bash
//! cargo run --example keyed_process
//! ```

use std::collections::VecDeque;

use stream_engine::operator::{
    KeyedProcessFunction, KeyedProcessOperator, ProcessContext, TimeDomain,
};
use stream_engine::pipeline::ProcessPipeline;
use stream_engine::source::Source;
use stream_engine::types::{Offset, Record, StreamElement};
use stream_engine::{OffsetStore, Result, StreamError};

const TIMEOUT_MS: i64 = 5_000;

/// Estado por sensor: prazo do timer de timeout atualmente armado.
#[derive(Debug, Default)]
struct HeartbeatMonitor;

impl KeyedProcessFunction<String, i64> for HeartbeatMonitor {
    type State = i64;
    type Out = String;

    fn on_element(
        &mut self,
        record: &Record<String, i64>,
        ctx: &mut ProcessContext<'_, String, Self::State, Self::Out>,
    ) {
        // Re-arma: apaga o timeout anterior e registra um novo.
        if let Some(prev) = *ctx.state() {
            ctx.delete_event_time_timer(prev);
        }
        let deadline = record.event_time.saturating_add(TIMEOUT_MS);
        ctx.register_event_time_timer(deadline);
        *ctx.state() = Some(deadline);
        // Relatório de processing-time (deduplicado por chave + instante).
        ctx.register_processing_time_timer(10_000);
    }

    fn on_timer(
        &mut self,
        timestamp: i64,
        domain: TimeDomain,
        ctx: &mut ProcessContext<'_, String, Self::State, Self::Out>,
    ) {
        let sensor = ctx.key().clone();
        match domain {
            TimeDomain::EventTime => {
                *ctx.state() = None;
                ctx.collect(format!("ALERTA timeout sensor={sensor} em t={timestamp}"));
            }
            TimeDomain::ProcessingTime => {
                ctx.collect(format!(
                    "relatório sensor={sensor} (processing-time {timestamp})"
                ));
            }
        }
    }
}

/// Fonte simples sobre uma fila de elementos.
struct QueueSource(VecDeque<StreamElement<String, i64>>);

impl Source<String, i64> for QueueSource {
    fn next_element(&mut self) -> Result<Option<StreamElement<String, i64>>> {
        Ok(self.0.pop_front())
    }
    fn name(&self) -> &str {
        "queue"
    }
}

fn pulse(sensor: &str, t: i64, off: u64) -> Record<String, i64> {
    Record::new(sensor.to_string(), 1, t, Offset::new(0, off))
}

fn check(cond: bool, msg: &str) -> Result<()> {
    if cond {
        Ok(())
    } else {
        Err(StreamError::Pipeline(msg.to_string()))
    }
}

fn main() -> Result<()> {
    println!("== Parte 1: operador com timers ==");
    let mut op = KeyedProcessOperator::new(HeartbeatMonitor);
    op.process_element(&pulse("sensor-A", 1_000, 0)); // timeout em 6000
    op.process_element(&pulse("sensor-B", 2_000, 1)); // timeout em 7000
    op.process_element(&pulse("sensor-A", 3_000, 2)); // re-arma A: 8000
    println!(
        "timers pendentes: event={} processing={}",
        op.timers().pending(TimeDomain::EventTime),
        op.timers().pending(TimeDomain::ProcessingTime)
    );

    let alerts = op.process_watermark(6_500);
    println!("WM 6500 → {} alerta(s) (A foi re-armado)", alerts.len());
    check(alerts.is_empty(), "nenhum alerta esperado em 6500")?;

    let alerts = op.process_watermark(9_000);
    for a in &alerts {
        println!("  disparo: {a}");
    }
    check(alerts.len() == 2, "B (7000) e A (8000) devem disparar")?;
    check(alerts[0].contains("sensor-B"), "ordem por timestamp")?;

    let reports = op.advance_processing_time(10_000);
    for r in &reports {
        println!("  disparo: {r}");
    }
    check(reports.len() == 2, "um relatório por sensor (dedup)")?;

    println!("== Parte 2: ProcessPipeline (source → timers → sink → commit) ==");
    let mut pipeline = ProcessPipeline::new(HeartbeatMonitor, OffsetStore::in_memory());
    let mut source = QueueSource(
        vec![
            StreamElement::Record(pulse("sensor-C", 0, 10)),
            StreamElement::Record(pulse("sensor-D", 1_000, 11)),
            StreamElement::Watermark(5_500), // C expira em 5000
            StreamElement::Record(pulse("sensor-D", 5_800, 12)),
            StreamElement::Watermark(20_000), // D expira em 10800
        ]
        .into(),
    );
    let outputs = pipeline.run_collect(&mut source)?;
    for o in &outputs {
        println!("  saída: {o}");
    }
    let stats = pipeline.stats();
    println!(
        "stats: records={} timers_disparados={} commits={} offset commitado={:?}",
        stats.records_in,
        stats.timers_fired,
        stats.offset_commits,
        pipeline.offsets.committed(0)
    );
    check(outputs.len() == 2, "C e D devem expirar")?;
    // Processing-time (10000) segue pendente no relógio manual → sem commit.
    check(
        pipeline.offsets.committed(0).is_none(),
        "commit só com operador quiescente",
    )?;

    pipeline.operator_mut().advance_processing_time(10_000);
    pipeline.run_collect(&mut QueueSource(VecDeque::new()))?;
    println!(
        "após relatórios: offset commitado={:?}",
        pipeline.offsets.committed(0)
    );
    check(
        pipeline.offsets.committed(0) == Some(12),
        "commit após quiescência",
    )?;

    println!("OK: KeyedProcessFunction com timers executada com sucesso.");
    Ok(())
}
