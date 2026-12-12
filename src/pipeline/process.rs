//! Pipeline de `KeyedProcessFunction`: source → operador com timers → sink → commit.
//!
//! [`ProcessPipeline`] lê `StreamElement`s de uma [`Source`], entrega cada
//! record ao [`KeyedProcessOperator`], alimenta o operador com watermarks
//! (vindos da fonte e/ou gerados por atraso limitado) para que os timers de
//! event-time disparem, grava as saídas num sink e só então commita offsets.
//!
//! # Garantia at-least-once
//!
//! Offsets só são commitados **depois** de `flush` do sink. Como o estado e os
//! timers do operador vivem em memória, o modo padrão
//! ([`CommitMode::WhenQuiescent`]) só commita quando o operador está
//! *quiescente* (sem timers pendentes e sem estado keyed): assim nenhum record
//! cujo efeito ainda não foi materializado no sink é dado como processado. Num
//! restart, records após o último commit são reprocessados (duplicatas
//! possíveis, perda nunca). [`CommitMode::AfterSinkFlush`] commita após cada
//! flush, aceitando perder estado volátil num crash.

use crate::error::Result;
use crate::offset::OffsetStore;
use crate::operator::{KeyedProcessFunction, KeyedProcessOperator, ManualClock, ProcessingClock};
use crate::sink::Sink;
use crate::source::Source;
use crate::types::{Offset, Record, StreamElement, WindowResult};
use crate::watermark::BoundedOutOfOrdernessGenerator;
use std::hash::Hash;
use tracing::{debug, info};

/// Quando commitar offsets (sempre após o `flush` do sink).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CommitMode {
    /// Só commita com o operador quiescente (sem timers nem estado). Padrão.
    #[default]
    WhenQuiescent,
    /// Commita após cada flush do sink, mesmo com estado/timers pendentes.
    AfterSinkFlush,
}

/// Configuração do [`ProcessPipeline`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProcessPipelineConfig {
    /// Se `Some(lag)`, gera watermarks `max_event_time - lag - 1` a partir dos
    /// records (além dos watermarks emitidos pela fonte).
    pub out_of_orderness_ms: Option<i64>,
    /// No fim do stream, avança o watermark para `i64::MAX`, disparando todos os
    /// timers de event-time pendentes (semântica de fonte limitada do Flink).
    pub fire_timers_at_end: bool,
    /// Política de commit de offsets.
    pub commit_mode: CommitMode,
}

impl Default for ProcessPipelineConfig {
    fn default() -> Self {
        Self {
            out_of_orderness_ms: None,
            fire_timers_at_end: true,
            commit_mode: CommitMode::WhenQuiescent,
        }
    }
}

/// Estatísticas de uma execução de [`ProcessPipeline`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProcessRunStats {
    /// Records lidos da fonte.
    pub records_in: u64,
    /// Records com `event_time <= watermark` (processados mesmo assim).
    pub late_records: u64,
    /// Watermarks recebidos da fonte.
    pub watermarks_in: u64,
    /// Watermarks gerados por atraso limitado que avançaram o tempo.
    pub watermarks_generated: u64,
    /// Barreiras de checkpoint recebidas.
    pub barriers: u64,
    /// Id da última barreira de checkpoint recebida.
    pub last_checkpoint_id: Option<u64>,
    /// Saídas entregues ao sink.
    pub outputs: u64,
    /// Callbacks `on_timer` executados nesta execução.
    pub timers_fired: u64,
    /// Commits de offset efetuados.
    pub offset_commits: u64,
    /// Watermark ao fim da execução.
    pub final_watermark: Option<i64>,
}

/// Destino das saídas do operador (sink da crate ou closure).
trait Emitter<O> {
    fn emit(&mut self, out: O) -> Result<()>;
    fn flush(&mut self) -> Result<()>;
}

struct SinkEmitter<'a, S>(&'a mut S);

impl<OK, OV, S: Sink<OK, OV>> Emitter<WindowResult<OK, OV>> for SinkEmitter<'_, S> {
    fn emit(&mut self, out: WindowResult<OK, OV>) -> Result<()> {
        self.0.invoke(&out)
    }
    fn flush(&mut self) -> Result<()> {
        self.0.flush()
    }
}

struct FnEmitter<E>(E);

impl<O, E: FnMut(O) -> Result<()>> Emitter<O> for FnEmitter<E> {
    fn emit(&mut self, out: O) -> Result<()> {
        (self.0)(out)
    }
    fn flush(&mut self) -> Result<()> {
        Ok(())
    }
}

/// Pipeline single-node que hospeda uma [`KeyedProcessFunction`].
pub struct ProcessPipeline<K, V, F, C = ManualClock>
where
    K: Ord,
    F: KeyedProcessFunction<K, V>,
{
    operator: KeyedProcessOperator<K, V, F, C>,
    /// Offsets commitados (at-least-once).
    pub offsets: OffsetStore,
    /// Configuração.
    pub config: ProcessPipelineConfig,
    stats: ProcessRunStats,
    /// Offsets processados ainda não commitados (persistem entre execuções).
    pending_offsets: Vec<Offset>,
}

impl<K, V, F> ProcessPipeline<K, V, F, ManualClock>
where
    K: Ord + Hash + Clone,
    F: KeyedProcessFunction<K, V>,
{
    /// Pipeline com relógio de processamento manual (determinístico).
    pub fn new(func: F, offsets: OffsetStore) -> Self {
        Self::with_operator(KeyedProcessOperator::new(func), offsets)
    }
}

impl<K, V, F, C> ProcessPipeline<K, V, F, C>
where
    K: Ord + Hash + Clone,
    F: KeyedProcessFunction<K, V>,
    C: ProcessingClock,
{
    /// Pipeline a partir de um operador já construído (ex.: com `SystemClock`).
    pub fn with_operator(operator: KeyedProcessOperator<K, V, F, C>, offsets: OffsetStore) -> Self {
        Self {
            operator,
            offsets,
            config: ProcessPipelineConfig::default(),
            stats: ProcessRunStats::default(),
            pending_offsets: Vec::new(),
        }
    }

    /// Offsets processados cujo commit ainda aguarda (sink + quiescência).
    pub fn pending_offsets(&self) -> &[Offset] {
        &self.pending_offsets
    }

    /// Substitui a configuração.
    pub fn with_config(mut self, config: ProcessPipelineConfig) -> Self {
        self.config = config;
        self
    }

    /// Operador hospedado (estado, timers, função).
    pub fn operator(&self) -> &KeyedProcessOperator<K, V, F, C> {
        &self.operator
    }

    /// Acesso mutável ao operador (ex.: avançar o relógio manual entre execuções).
    pub fn operator_mut(&mut self) -> &mut KeyedProcessOperator<K, V, F, C> {
        &mut self.operator
    }

    /// Estatísticas da última execução.
    pub fn stats(&self) -> &ProcessRunStats {
        &self.stats
    }

    /// Executa até o fim da fonte gravando as saídas (`WindowResult`) em `sink`.
    pub fn run<S, SNK, OK, OV>(&mut self, source: &mut S, sink: &mut SNK) -> Result<ProcessRunStats>
    where
        S: Source<K, V>,
        F: KeyedProcessFunction<K, V, Out = WindowResult<OK, OV>>,
        SNK: Sink<OK, OV>,
    {
        self.drive(source, &mut SinkEmitter(sink))
    }

    /// Executa entregando cada saída à closure `emit` (qualquer tipo de saída).
    /// A closure deve tornar a saída visível/durável antes de retornar `Ok`.
    pub fn run_with<S, E>(&mut self, source: &mut S, emit: E) -> Result<ProcessRunStats>
    where
        S: Source<K, V>,
        E: FnMut(F::Out) -> Result<()>,
    {
        self.drive(source, &mut FnEmitter(emit))
    }

    /// Executa e coleta as saídas em memória (testes / exemplos).
    pub fn run_collect<S>(&mut self, source: &mut S) -> Result<Vec<F::Out>>
    where
        S: Source<K, V>,
    {
        let mut out = Vec::new();
        self.run_with(source, |o| {
            out.push(o);
            Ok(())
        })?;
        Ok(out)
    }

    fn quiescent(&self) -> bool {
        use crate::operator::TimeDomain;
        let t = self.operator.timers();
        t.pending(TimeDomain::EventTime) == 0
            && t.pending(TimeDomain::ProcessingTime) == 0
            && self.operator.keys_with_state() == 0
    }

    fn emit_all<E: Emitter<F::Out>>(&mut self, outs: Vec<F::Out>, em: &mut E) -> Result<usize> {
        let n = outs.len();
        for o in outs {
            em.emit(o)?;
        }
        self.stats.outputs += n as u64;
        Ok(n)
    }

    /// `flush` do sink e, se permitido pelo [`CommitMode`], commit dos offsets pendentes.
    fn flush_and_commit<E: Emitter<F::Out>>(
        &mut self,
        em: &mut E,
        pending: &mut Vec<Offset>,
    ) -> Result<()> {
        em.flush()?;
        let may_commit = match self.config.commit_mode {
            CommitMode::AfterSinkFlush => true,
            CommitMode::WhenQuiescent => self.quiescent(),
        };
        if may_commit && !pending.is_empty() {
            self.offsets.commit_max(pending)?;
            pending.clear();
            self.stats.offset_commits += 1;
        }
        Ok(())
    }

    fn drive<S, E>(&mut self, source: &mut S, em: &mut E) -> Result<ProcessRunStats>
    where
        S: Source<K, V>,
        E: Emitter<F::Out>,
    {
        let mut pending = std::mem::take(&mut self.pending_offsets);
        let result = self.drive_inner(source, em, &mut pending);
        self.pending_offsets = pending;
        result
    }

    fn drive_inner<S, E>(
        &mut self,
        source: &mut S,
        em: &mut E,
        pending: &mut Vec<Offset>,
    ) -> Result<ProcessRunStats>
    where
        S: Source<K, V>,
        E: Emitter<F::Out>,
    {
        self.stats = ProcessRunStats::default();
        let fired_before = self.operator.timers_fired();
        let mut generator = self
            .config
            .out_of_orderness_ms
            .map(BoundedOutOfOrdernessGenerator::new);

        while let Some(el) = source.next_element()? {
            match el {
                StreamElement::Record(rec) => {
                    self.stats.records_in += 1;
                    if self
                        .operator
                        .timers()
                        .current_watermark()
                        .is_some_and(|wm| rec.event_time <= wm)
                    {
                        self.stats.late_records += 1;
                    }
                    let outs = self.operator.process_element(&rec);
                    self.emit_all(outs, em)?;
                    pending.push(rec.offset);
                    self.after_record(&rec, generator.as_mut(), em, pending)?;
                }
                StreamElement::Watermark(wm) => {
                    self.stats.watermarks_in += 1;
                    debug!(watermark = wm, "watermark da fonte");
                    let outs = self.operator.process_watermark(wm);
                    self.emit_all(outs, em)?;
                    self.flush_and_commit(em, pending)?;
                }
                StreamElement::CheckpointBarrier(id) => {
                    self.stats.barriers += 1;
                    self.stats.last_checkpoint_id = Some(id);
                    debug!(checkpoint_id = id, "barreira de checkpoint");
                    self.flush_and_commit(em, pending)?;
                }
            }
        }

        // Fim do stream: timers de processing-time já devidos e, opcionalmente,
        // todos os de event-time.
        let outs = self.operator.on_processing_time();
        self.emit_all(outs, em)?;
        if self.config.fire_timers_at_end {
            let outs = self.operator.process_watermark(i64::MAX);
            self.emit_all(outs, em)?;
        }
        self.flush_and_commit(em, pending)?;

        self.stats.timers_fired = self.operator.timers_fired() - fired_before;
        self.stats.final_watermark = self.operator.timers().current_watermark();
        info!(
            records_in = self.stats.records_in,
            outputs = self.stats.outputs,
            timers_fired = self.stats.timers_fired,
            offset_commits = self.stats.offset_commits,
            "process pipeline concluído"
        );
        Ok(self.stats.clone())
    }

    /// Watermark gerado por atraso limitado após cada record.
    fn after_record<E: Emitter<F::Out>>(
        &mut self,
        rec: &Record<K, V>,
        generator: Option<&mut BoundedOutOfOrdernessGenerator>,
        em: &mut E,
        pending: &mut Vec<Offset>,
    ) -> Result<()> {
        let Some(wm) = generator.and_then(|g| g.on_event(rec.event_time)) else {
            return Ok(());
        };
        let advanced = self
            .operator
            .timers()
            .current_watermark()
            .is_none_or(|cur| wm > cur);
        if !advanced {
            return Ok(());
        }
        self.stats.watermarks_generated += 1;
        let outs = self.operator.process_watermark(wm);
        if self.emit_all(outs, em)? > 0 {
            self.flush_and_commit(em, pending)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::StreamError;
    use crate::operator::{ProcessContext, TimeDomain};
    use crate::sink::{FnSink, MemorySink};
    use std::collections::VecDeque;

    /// Fonte de teste sobre uma fila de elementos.
    struct VecSource(VecDeque<StreamElement<u32, i64>>);

    impl Source<u32, i64> for VecSource {
        fn next_element(&mut self) -> Result<Option<StreamElement<u32, i64>>> {
            Ok(self.0.pop_front())
        }
        fn name(&self) -> &str {
            "vec-source"
        }
    }

    fn rec(k: u32, v: i64, t: i64, off: u64) -> StreamElement<u32, i64> {
        StreamElement::Record(Record::new(k, v, t, Offset::new(0, off)))
    }

    fn source(els: Vec<StreamElement<u32, i64>>) -> VecSource {
        VecSource(els.into())
    }

    /// Soma valores por chave e emite a soma quando o timer `event_time + 100`
    /// (do primeiro evento da chave) dispara; limpa o estado em seguida.
    struct SumTimeout;

    impl KeyedProcessFunction<u32, i64> for SumTimeout {
        type State = (i64, Offset);
        type Out = WindowResult<u32, i64>;
        fn on_element(
            &mut self,
            r: &Record<u32, i64>,
            ctx: &mut ProcessContext<'_, u32, Self::State, Self::Out>,
        ) {
            let fresh = ctx.state().is_none();
            let (sum, max_off) = ctx.state().unwrap_or((0, r.offset));
            *ctx.state() = Some((sum + r.value, max_off.max(r.offset)));
            if fresh {
                ctx.register_event_time_timer(r.event_time + 100);
            }
        }
        fn on_timer(
            &mut self,
            ts: i64,
            _d: TimeDomain,
            ctx: &mut ProcessContext<'_, u32, Self::State, Self::Out>,
        ) {
            let k = *ctx.key();
            if let Some((sum, off)) = ctx.state().take() {
                ctx.collect(WindowResult::new(k, ts - 100, ts, sum, off));
            }
        }
    }

    #[test]
    fn process_pipeline_event_timers_fire_on_source_watermarks_and_commit() {
        let mut p = ProcessPipeline::new(SumTimeout, OffsetStore::in_memory());
        let mut src = source(vec![
            rec(1, 5, 0, 0),
            rec(2, 7, 10, 1),
            rec(1, 3, 50, 2),
            StreamElement::Watermark(99), // ainda não dispara (timer 1 em 100)
            StreamElement::Watermark(100), // dispara chave 1; chave 2 (110) pendente
            rec(2, 1, 105, 3),
            StreamElement::Watermark(200), // dispara chave 2
        ]);
        let mut sink = MemorySink::new();
        let stats = p.run(&mut src, &mut sink).unwrap();

        let got: Vec<(u32, i64, i64)> = sink
            .results
            .iter()
            .map(|w| (w.key, w.window_end, w.aggregate))
            .collect();
        assert_eq!(got, vec![(1, 100, 8), (2, 110, 8)]);
        assert_eq!(stats.records_in, 4);
        assert_eq!(stats.watermarks_in, 3);
        assert_eq!(stats.outputs, 2);
        assert_eq!(stats.timers_fired, 2);
        assert_eq!(stats.late_records, 0);
        // Após WM 100 a chave 2 ainda tinha timer: commit só no WM 200 e no fim.
        assert_eq!(p.offsets.committed(0), Some(3));
        assert_eq!(stats.offset_commits, 1);
        assert_eq!(stats.final_watermark, Some(i64::MAX));
    }

    #[test]
    fn process_pipeline_no_commit_while_timers_pending() {
        let mut p = ProcessPipeline::new(SumTimeout, OffsetStore::in_memory()).with_config(
            ProcessPipelineConfig {
                fire_timers_at_end: false,
                ..ProcessPipelineConfig::default()
            },
        );
        let mut src = source(vec![rec(1, 1, 0, 0), StreamElement::Watermark(50)]);
        let out = p.run_collect(&mut src).unwrap();
        assert!(out.is_empty());
        // Estado/timer pendente: nada commitado (reprocessa no restart).
        assert_eq!(p.offsets.committed(0), None);
        assert_eq!(p.operator().timers().pending(TimeDomain::EventTime), 1);
        assert_eq!(p.stats().offset_commits, 0);
    }

    #[test]
    fn process_pipeline_fires_remaining_timers_at_end_and_commits() {
        let mut p = ProcessPipeline::new(SumTimeout, OffsetStore::in_memory());
        let mut src = source(vec![rec(1, 2, 0, 0), rec(1, 3, 10, 1)]);
        let out = p.run_collect(&mut src).unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].aggregate, 5);
        assert_eq!(out[0].max_offset, Offset::new(0, 1));
        assert_eq!(p.offsets.committed(0), Some(1));
    }

    #[test]
    fn process_pipeline_generated_watermarks_fire_timers() {
        let mut p = ProcessPipeline::new(SumTimeout, OffsetStore::in_memory()).with_config(
            ProcessPipelineConfig {
                out_of_orderness_ms: Some(0),
                fire_timers_at_end: false,
                commit_mode: CommitMode::WhenQuiescent,
            },
        );
        // WM gerado = max_event_time - 0 - 1. Timer da chave 1 em 100.
        let mut src = source(vec![rec(1, 4, 0, 0), rec(2, 1, 100, 1), rec(2, 1, 101, 2)]);
        let out = p.run_collect(&mut src).unwrap();
        // Record em 101 gera WM 100 → dispara a chave 1; chave 2 (timer 200) fica pendente.
        assert_eq!(out.len(), 1);
        assert_eq!((out[0].key, out[0].aggregate), (1, 4));
        assert_eq!(p.stats().watermarks_generated, 3);
        assert_eq!(p.offsets.committed(0), None);
    }

    #[test]
    fn process_pipeline_counts_late_records_and_after_flush_mode_commits() {
        let mut p = ProcessPipeline::new(SumTimeout, OffsetStore::in_memory()).with_config(
            ProcessPipelineConfig {
                commit_mode: CommitMode::AfterSinkFlush,
                fire_timers_at_end: false,
                out_of_orderness_ms: None,
            },
        );
        let mut src = source(vec![
            StreamElement::Watermark(500),
            rec(1, 1, 400, 0), // atrasado: processado e contado
            StreamElement::CheckpointBarrier(1),
        ]);
        p.run_collect(&mut src).unwrap();
        let stats = p.stats().clone();
        assert_eq!(stats.late_records, 1);
        assert_eq!(stats.barriers, 1);
        assert_eq!(stats.last_checkpoint_id, Some(1));
        // Commit após o flush da barreira, mesmo com timer pendente.
        assert_eq!(p.offsets.committed(0), Some(0));
    }

    #[test]
    fn process_pipeline_sink_failure_does_not_commit() {
        let mut p = ProcessPipeline::new(SumTimeout, OffsetStore::in_memory());
        let mut src = source(vec![rec(1, 1, 0, 0), StreamElement::Watermark(1_000)]);
        let mut failing = FnSink::new("falha", |_: &WindowResult<u32, i64>| -> Result<()> {
            Err(StreamError::Pipeline("sink indisponível".into()))
        });
        assert!(p.run(&mut src, &mut failing).is_err());
        assert_eq!(p.offsets.committed(0), None);
        assert_eq!(p.pending_offsets(), &[Offset::new(0, 0)]);
    }

    /// Timer de processing-time com relógio manual avançado entre execuções.
    struct Idle;

    impl KeyedProcessFunction<u32, i64> for Idle {
        type State = ();
        type Out = (u32, i64);
        fn on_element(
            &mut self,
            r: &Record<u32, i64>,
            ctx: &mut ProcessContext<'_, u32, (), (u32, i64)>,
        ) {
            ctx.register_processing_time_timer(r.value);
        }
        fn on_timer(
            &mut self,
            ts: i64,
            d: TimeDomain,
            ctx: &mut ProcessContext<'_, u32, (), (u32, i64)>,
        ) {
            assert_eq!(d, TimeDomain::ProcessingTime);
            let k = *ctx.key();
            ctx.collect((k, ts));
        }
    }

    #[test]
    fn process_pipeline_processing_time_timer_fires_after_clock_advance() {
        let mut p = ProcessPipeline::new(Idle, OffsetStore::in_memory());
        let out = p
            .run_collect(&mut source(vec![rec(9, 1_000, 0, 0)]))
            .unwrap();
        assert!(out.is_empty());
        assert_eq!(
            p.offsets.committed(0),
            None,
            "timer pendente bloqueia o commit"
        );

        assert_eq!(
            p.operator_mut().advance_processing_time(1_000),
            vec![(9, 1_000)]
        );
        // Operador quiescente: a execução seguinte commita o offset pendente.
        let out = p.run_collect(&mut source(vec![])).unwrap();
        assert!(out.is_empty());
        assert_eq!(p.offsets.committed(0), Some(0));
        assert!(p.pending_offsets().is_empty());
    }
}
