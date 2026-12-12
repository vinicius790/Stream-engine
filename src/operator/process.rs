//! `KeyedProcessFunction` + `TimerService` (estilo Flink / Partes VII, X e XI do Plano Mestre).
//!
//! - Timers são **por chave** e deduplicados deterministicamente por `(key, timestamp)` via `BTreeMap`.
//! - **Event-time** timers disparam quando o watermark atinge `ts` (`watermark >= ts`).
//! - **Processing-time** timers disparam quando o relógio de processamento atinge `ts` (`processing_time >= ts`).
//!   O relógio é injetável ([`ProcessingClock`]): `ManualClock` em testes (`advance_processing_time`)
//!   ou `SystemClock` em produção.
//! - Disparo determinístico em ordem crescente de `(timestamp, key)`.
//! - Timers registrados dentro de `on_timer` com `ts <= limite atual` disparam em cascata na mesma rodada.
//!   Um orçamento de [`MAX_CASCADE_CALLBACKS`] callbacks *extras* (além dos timers já devidos no
//!   início da rodada) protege contra laços infinitos; os excedentes ficam pendentes para a próxima rodada.
//! - Todas as operações aritméticas utilizam aritmética segura (`saturating_*` / `checked_*`).

use crate::types::Record;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::hash::Hash;

/// Máximo de callbacks `on_timer` disparados em cascata (timers registrados
/// durante a própria rodada) além dos timers já devidos quando ela começou.
pub const MAX_CASCADE_CALLBACKS: usize = 100_000;

/// Domínio de tempo de um timer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TimeDomain {
    /// Dispara quando o watermark atinge o timestamp.
    EventTime,
    /// Dispara quando o relógio de processamento atinge o timestamp.
    ProcessingTime,
}

/// Relógio de processamento injetável.
pub trait ProcessingClock {
    /// Instante atual em milissegundos.
    fn now_ms(&self) -> i64;
}

/// Relógio manual (testes / replay determinístico).
#[derive(Debug, Clone, Copy, Default)]
pub struct ManualClock {
    /// Instante atual (ms).
    pub now: i64,
}

impl ProcessingClock for ManualClock {
    fn now_ms(&self) -> i64 {
        self.now
    }
}

/// Relógio de parede (ms desde UNIX epoch).
#[derive(Debug, Clone, Copy, Default)]
pub struct SystemClock;

impl ProcessingClock for SystemClock {
    fn now_ms(&self) -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0)
    }
}

/// Fila determinística de timers por domínio baseada em `BTreeMap<timestamp, BTreeSet<Key>>`.
/// Conforme Seção 7.5 do Plano Mestre: ordenação estrita por timestamp com desempate determinístico por chave.
#[derive(Debug, Clone)]
pub struct TimerService<K: Ord> {
    event: BTreeMap<i64, BTreeSet<K>>,
    processing: BTreeMap<i64, BTreeSet<K>>,
    watermark: Option<i64>,
    processing_time: i64,
}

impl<K: Ord> Default for TimerService<K> {
    fn default() -> Self {
        Self {
            event: BTreeMap::new(),
            processing: BTreeMap::new(),
            watermark: None,
            processing_time: i64::MIN,
        }
    }
}

impl<K: Ord + Clone> TimerService<K> {
    /// Serviço vazio, sem watermark.
    pub fn new() -> Self {
        Self::default()
    }

    /// Watermark corrente (`None` antes do primeiro).
    pub fn current_watermark(&self) -> Option<i64> {
        self.watermark
    }

    /// Tempo de processamento corrente (ms).
    pub fn current_processing_time(&self) -> i64 {
        self.processing_time
    }

    fn get_map(&self, d: TimeDomain) -> &BTreeMap<i64, BTreeSet<K>> {
        match d {
            TimeDomain::EventTime => &self.event,
            TimeDomain::ProcessingTime => &self.processing,
        }
    }

    fn get_map_mut(&mut self, d: TimeDomain) -> &mut BTreeMap<i64, BTreeSet<K>> {
        match d {
            TimeDomain::EventTime => &mut self.event,
            TimeDomain::ProcessingTime => &mut self.processing,
        }
    }

    /// Registra um timer; retorna `false` se já existia (deduplicação por `(key, timestamp)`).
    pub fn register(&mut self, d: TimeDomain, key: K, ts: i64) -> bool {
        self.get_map_mut(d).entry(ts).or_default().insert(key)
    }

    /// Remove um timer; retorna `true` se existia.
    pub fn delete(&mut self, d: TimeDomain, key: &K, ts: i64) -> bool {
        let map = self.get_map_mut(d);
        if let Some(set) = map.get_mut(&ts) {
            let removed = set.remove(key);
            if set.is_empty() {
                map.remove(&ts);
            }
            removed
        } else {
            false
        }
    }

    /// Verifica se um timer existe.
    pub fn has(&self, d: TimeDomain, key: &K, ts: i64) -> bool {
        self.get_map(d)
            .get(&ts)
            .is_some_and(|set| set.contains(key))
    }

    /// Total de timers pendentes para o domínio dado.
    pub fn pending(&self, d: TimeDomain) -> usize {
        self.get_map(d).values().map(|set| set.len()).sum()
    }

    /// Quantidade de timers do domínio com `ts <= limit`.
    pub fn due_count(&self, d: TimeDomain, limit: i64) -> usize {
        self.get_map(d)
            .range(..=limit)
            .map(|(_, set)| set.len())
            .sum()
    }

    /// Retira o próximo timer em ordem crescente de `(ts, key)` com `ts <= limit`.
    fn pop_due(&mut self, d: TimeDomain, limit: i64) -> Option<(i64, K)> {
        let mut entry = self.get_map_mut(d).first_entry()?;
        let ts = *entry.key();
        if ts > limit {
            return None;
        }
        let key = entry.get_mut().pop_first();
        if entry.get().is_empty() {
            entry.remove();
        }
        key.map(|k| (ts, k))
    }

    /// Exporta todos os timers registrados como pares `(ts, key)` ordenados.
    pub fn export_timers(&self, d: TimeDomain) -> Vec<(i64, K)> {
        self.get_map(d)
            .iter()
            .flat_map(|(&ts, keys)| keys.iter().map(move |k| (ts, k.clone())))
            .collect()
    }
}

/// Contexto passado à função: chave corrente, estado da chave e timers.
pub struct Context<'a, K: Ord, S, O> {
    key: &'a K,
    timestamp: i64,
    state: &'a mut Option<S>,
    timers: &'a mut TimerService<K>,
    out: &'a mut Vec<O>,
}

impl<K: Ord + Clone, S, O> Context<'_, K, S, O> {
    /// Chave corrente.
    pub fn key(&self) -> &K {
        self.key
    }

    /// Timestamp do elemento (`event_time`) em `on_element`, ou do timer em `on_timer`.
    pub fn timestamp(&self) -> i64 {
        self.timestamp
    }

    /// Estado keyed (`None` até o primeiro `set`).
    pub fn state(&mut self) -> &mut Option<S> {
        self.state
    }

    /// Emite uma saída.
    pub fn collect(&mut self, o: O) {
        self.out.push(o);
    }

    /// Watermark corrente.
    pub fn current_watermark(&self) -> Option<i64> {
        self.timers.current_watermark()
    }

    /// Tempo de processamento corrente.
    pub fn current_processing_time(&self) -> i64 {
        self.timers.current_processing_time()
    }

    /// Registra um timer de event-time para a chave corrente; `false` se duplicado.
    ///
    /// Um `ts` já alcançado pelo watermark dispara no próximo avanço de watermark
    /// (ou ainda nesta rodada, se registrado dentro de `on_timer`).
    pub fn register_event_time_timer(&mut self, ts: i64) -> bool {
        self.timers
            .register(TimeDomain::EventTime, self.key.clone(), ts)
    }

    /// Registra um timer de processing-time para a chave corrente; `false` se duplicado.
    pub fn register_processing_time_timer(&mut self, ts: i64) -> bool {
        self.timers
            .register(TimeDomain::ProcessingTime, self.key.clone(), ts)
    }

    /// Remove um timer de event-time da chave corrente; `true` se existia.
    pub fn delete_event_time_timer(&mut self, ts: i64) -> bool {
        self.timers.delete(TimeDomain::EventTime, self.key, ts)
    }

    /// Remove um timer de processing-time da chave corrente; `true` se existia.
    pub fn delete_processing_time_timer(&mut self, ts: i64) -> bool {
        self.timers.delete(TimeDomain::ProcessingTime, self.key, ts)
    }
}

/// API do usuário (análoga a `KeyedProcessFunction<K, I, O>` do Flink).
pub trait KeyedProcessFunction<K: Ord, V> {
    /// Estado mantido por chave.
    type State;
    /// Tipo das saídas emitidas.
    type Out;
    /// Chamado para cada elemento da chave.
    fn on_element(
        &mut self,
        record: &Record<K, V>,
        ctx: &mut Context<'_, K, Self::State, Self::Out>,
    );
    /// Chamado quando um timer da chave dispara.
    fn on_timer(
        &mut self,
        timestamp: i64,
        domain: TimeDomain,
        ctx: &mut Context<'_, K, Self::State, Self::Out>,
    );
}

/// Operador que hospeda uma `KeyedProcessFunction`.
pub struct KeyedProcessOperator<K: Ord, V, F, C = ManualClock>
where
    F: KeyedProcessFunction<K, V>,
{
    func: F,
    clock: C,
    states: HashMap<K, F::State>,
    timers: TimerService<K>,
    timers_fired: u64,
    _v: std::marker::PhantomData<fn(V)>,
}

impl<K, V, F> KeyedProcessOperator<K, V, F, ManualClock>
where
    K: Ord + Hash + Clone,
    F: KeyedProcessFunction<K, V>,
{
    /// Operador com relógio manual iniciado em 0.
    pub fn new(func: F) -> Self {
        Self::with_clock(func, ManualClock::default())
    }

    /// Avança o relógio manual para `now` (monotônico com saturação) e dispara timers devidos.
    pub fn advance_processing_time(&mut self, now: i64) -> Vec<F::Out> {
        self.clock.now = self.clock.now.max(now);
        self.on_processing_time()
    }
}

impl<K, V, F, C> KeyedProcessOperator<K, V, F, C>
where
    K: Ord + Hash + Clone,
    F: KeyedProcessFunction<K, V>,
    C: ProcessingClock,
{
    /// Operador com relógio de processamento injetado.
    pub fn with_clock(func: F, clock: C) -> Self {
        let mut timers = TimerService::new();
        timers.processing_time = clock.now_ms();
        Self {
            func,
            clock,
            states: HashMap::new(),
            timers,
            timers_fired: 0,
            _v: std::marker::PhantomData,
        }
    }

    /// Função hospedada.
    pub fn function(&self) -> &F {
        &self.func
    }

    /// Serviço de timers (somente leitura).
    pub fn timers(&self) -> &TimerService<K> {
        &self.timers
    }

    /// Estado da chave, se houver.
    pub fn state_of(&self, key: &K) -> Option<&F::State> {
        self.states.get(key)
    }

    /// Quantidade de chaves com estado.
    pub fn keys_with_state(&self) -> usize {
        self.states.len()
    }

    /// Total de callbacks `on_timer` executados desde a criação.
    pub fn timers_fired(&self) -> u64 {
        self.timers_fired
    }

    fn with_ctx<R>(
        &mut self,
        key: &K,
        timestamp: i64,
        out: &mut Vec<F::Out>,
        f: impl FnOnce(&mut F, &mut Context<'_, K, F::State, F::Out>) -> R,
    ) -> R {
        let mut slot = self.states.remove(key);
        let r = {
            let mut ctx = Context {
                key,
                timestamp,
                state: &mut slot,
                timers: &mut self.timers,
                out,
            };
            f(&mut self.func, &mut ctx)
        };
        if let Some(s) = slot {
            self.states.insert(key.clone(), s);
        }
        r
    }

    /// Processa um elemento (atualiza processing time a partir do relógio).
    pub fn process_element(&mut self, record: &Record<K, V>) -> Vec<F::Out> {
        let mut out = self.on_processing_time();
        let key = record.key.clone();
        self.with_ctx(&key, record.event_time, &mut out, |f, ctx| {
            f.on_element(record, ctx)
        });
        out
    }

    /// Avança o watermark (monotônico) e dispara event-time timers `watermark >= ts`.
    pub fn process_watermark(&mut self, wm: i64) -> Vec<F::Out> {
        let wm = self.timers.watermark.map_or(wm, |o| o.max(wm));
        self.timers.watermark = Some(wm);
        self.fire(TimeDomain::EventTime, wm)
    }

    /// Lê o relógio e dispara processing-time timers devidos (`now >= ts`).
    pub fn on_processing_time(&mut self) -> Vec<F::Out> {
        let now = self.clock.now_ms().max(self.timers.processing_time);
        self.timers.processing_time = now;
        self.fire(TimeDomain::ProcessingTime, now)
    }

    /// Dispara, em ordem crescente de `(ts, key)`, todos os timers do domínio
    /// com `ts <= limit`, incluindo os registrados em cascata durante a rodada.
    fn fire(&mut self, d: TimeDomain, limit: i64) -> Vec<F::Out> {
        let mut out = Vec::new();
        // Todos os timers já devidos sempre disparam; só a cascata é limitada
        // (proteção contra `on_timer` que se re-registra indefinidamente).
        let budget = self
            .timers
            .due_count(d, limit)
            .saturating_add(MAX_CASCADE_CALLBACKS);
        let mut callbacks: usize = 0;
        while callbacks < budget {
            let Some((ts, key)) = self.timers.pop_due(d, limit) else {
                break;
            };
            self.with_ctx(&key, ts, &mut out, |f, ctx| f.on_timer(ts, d, ctx));
            callbacks += 1;
            self.timers_fired = self.timers_fired.saturating_add(1);
        }
        if callbacks >= budget && self.timers.due_count(d, limit) > 0 {
            tracing::warn!(
                limit,
                pending = self.timers.due_count(d, limit),
                "orçamento de cascata de timers esgotado; restantes ficam para a próxima rodada"
            );
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Offset;

    /// Conta eventos por chave; emite contagem quando o event-time timer
    /// `event_time + 100` dispara; processing-time timer emite "idle".
    #[derive(Default)]
    struct CountWithTimeout {
        fired: Vec<(i64, TimeDomain)>,
    }

    impl KeyedProcessFunction<String, i64> for CountWithTimeout {
        type State = (i64, i64); // (count, last_timer)
        type Out = (String, i64, &'static str);
        fn on_element(
            &mut self,
            r: &Record<String, i64>,
            ctx: &mut Context<'_, String, (i64, i64), Self::Out>,
        ) {
            let ts = r.event_time.saturating_add(100);
            let prev = ctx.state().map(|s| s.1);
            if let Some(p) = prev {
                // Re-arma: apaga o timer anterior (padrão "timeout" do Flink).
                assert!(ctx.delete_event_time_timer(p));
            }
            let c = ctx.state().map_or(0, |s| s.0).saturating_add(r.value);
            *ctx.state() = Some((c, ts));
            ctx.register_event_time_timer(ts);
            ctx.register_processing_time_timer(1_000);
        }
        fn on_timer(
            &mut self,
            ts: i64,
            d: TimeDomain,
            ctx: &mut Context<'_, String, (i64, i64), Self::Out>,
        ) {
            self.fired.push((ts, d));
            let k = ctx.key().clone();
            match d {
                TimeDomain::EventTime => {
                    let c = ctx.state().map_or(0, |s| s.0);
                    ctx.collect((k, c, "timeout"));
                    *ctx.state() = None; // limpa estado da chave
                }
                TimeDomain::ProcessingTime => ctx.collect((k, ts, "idle")),
            }
        }
    }

    fn rec(k: &str, v: i64, t: i64) -> Record<String, i64> {
        Record::new(k.to_string(), v, t, Offset::new(0, 0))
    }

    #[test]
    fn event_timers_fire_in_order_on_watermark() {
        let mut op = KeyedProcessOperator::new(CountWithTimeout::default());
        assert!(op.process_element(&rec("b", 1, 50)).is_empty());
        assert!(op.process_element(&rec("a", 1, 10)).is_empty());
        assert_eq!(op.timers().pending(TimeDomain::EventTime), 2);
        assert!(op.process_watermark(109).is_empty());
        let out = op.process_watermark(500);
        assert_eq!(
            out,
            vec![("a".into(), 1, "timeout"), ("b".into(), 1, "timeout")]
        );
        assert_eq!(op.function().fired[0], (110, TimeDomain::EventTime));
        assert_eq!(op.keys_with_state(), 0);
        // WM é monotônico: regressão não refaz nada.
        assert!(op.process_watermark(100).is_empty());
        assert_eq!(op.timers().current_watermark(), Some(500));
    }

    #[test]
    fn delete_timer_and_keyed_isolation() {
        let mut op = KeyedProcessOperator::new(CountWithTimeout::default());
        op.process_element(&rec("a", 2, 10)); // timer 110
        op.process_element(&rec("a", 3, 60)); // apaga 110, arma 160
        op.process_element(&rec("b", 7, 10)); // timer 110 (b)
        assert_eq!(op.state_of(&"a".to_string()), Some(&(5, 160)));
        assert_eq!(op.state_of(&"b".to_string()), Some(&(7, 110)));
        let out = op.process_watermark(150);
        assert_eq!(out, vec![("b".into(), 7, "timeout")]);
        let out = op.process_watermark(160);
        assert_eq!(out, vec![("a".into(), 5, "timeout")]);
    }

    #[test]
    fn processing_time_timers_use_injected_clock_and_dedup() {
        let mut op = KeyedProcessOperator::new(CountWithTimeout::default());
        op.process_element(&rec("a", 1, 10));
        op.process_element(&rec("a", 1, 20)); // registra 1000 de novo → dedup
        op.process_element(&rec("b", 1, 30));
        assert_eq!(op.timers().pending(TimeDomain::ProcessingTime), 2);
        assert!(op.advance_processing_time(999).is_empty());
        let out = op.advance_processing_time(1_000);
        assert_eq!(
            out,
            vec![("a".into(), 1000, "idle"), ("b".into(), 1000, "idle")]
        );
        // Relógio monotônico.
        assert!(op.advance_processing_time(5).is_empty());
        assert_eq!(op.timers().current_processing_time(), 1_000);
        // Event-time timers não são afetados por processing time.
        assert_eq!(op.timers().pending(TimeDomain::EventTime), 2);
    }

    /// Timer registrado dentro de on_timer com ts já devido dispara na mesma rodada (cascata).
    struct Chain;
    impl KeyedProcessFunction<u32, i64> for Chain {
        type State = ();
        type Out = i64;
        fn on_element(&mut self, r: &Record<u32, i64>, ctx: &mut Context<'_, u32, (), i64>) {
            ctx.register_event_time_timer(r.event_time);
        }
        fn on_timer(&mut self, ts: i64, _d: TimeDomain, ctx: &mut Context<'_, u32, (), i64>) {
            ctx.collect(ts);
            if ts < 30 {
                ctx.register_event_time_timer(ts.saturating_add(10));
            }
        }
    }

    #[test]
    fn timers_registered_in_on_timer_cascade() {
        let mut op = KeyedProcessOperator::new(Chain);
        op.process_element(&Record::new(1u32, 0i64, 10, Offset::new(0, 0)));
        assert_eq!(op.process_watermark(25), vec![10, 20]);
        assert_eq!(op.timers().pending(TimeDomain::EventTime), 1);
        assert_eq!(op.process_watermark(100), vec![30]);
    }

    #[test]
    fn timer_service_register_delete() {
        let mut t: TimerService<&str> = TimerService::new();
        assert!(t.register(TimeDomain::EventTime, "k", 5));
        assert!(!t.register(TimeDomain::EventTime, "k", 5)); // dedup
        assert!(t.register(TimeDomain::ProcessingTime, "k", 5));
        assert!(t.delete(TimeDomain::EventTime, &"k", 5));
        assert!(!t.delete(TimeDomain::EventTime, &"k", 5));
        assert_eq!(t.pending(TimeDomain::ProcessingTime), 1);
    }

    #[test]
    fn deterministic_btreemap_ordering() {
        let mut t: TimerService<&str> = TimerService::new();
        t.register(TimeDomain::EventTime, "z", 20);
        t.register(TimeDomain::EventTime, "a", 20);
        t.register(TimeDomain::EventTime, "m", 10);
        t.register(TimeDomain::EventTime, "b", 10);

        let exported = t.export_timers(TimeDomain::EventTime);
        assert_eq!(exported, vec![(10, "b"), (10, "m"), (20, "a"), (20, "z")]);
    }

    /// Registra timers arbitrários a partir do valor do record e emite `(ts, key)` ao disparar.
    struct Recorder;
    impl KeyedProcessFunction<u32, i64> for Recorder {
        type State = ();
        type Out = (i64, u32, TimeDomain);
        fn on_element(&mut self, r: &Record<u32, i64>, ctx: &mut Context<'_, u32, (), Self::Out>) {
            assert_eq!(ctx.timestamp(), r.event_time);
            if r.value >= 0 {
                ctx.register_event_time_timer(r.value);
            } else {
                ctx.register_processing_time_timer(-r.value);
            }
        }
        fn on_timer(&mut self, ts: i64, d: TimeDomain, ctx: &mut Context<'_, u32, (), Self::Out>) {
            assert_eq!(ctx.timestamp(), ts);
            let k = *ctx.key();
            ctx.collect((ts, k, d));
        }
    }

    fn r32(k: u32, v: i64, t: i64) -> Record<u32, i64> {
        Record::new(k, v, t, Offset::new(0, 0))
    }

    #[test]
    fn event_timers_fire_in_timestamp_order_across_keys_and_dedup() {
        let mut op = KeyedProcessOperator::new(Recorder);
        for (k, ts) in [(3, 30), (1, 20), (2, 10), (1, 20), (2, 30)] {
            op.process_element(&r32(k, ts, 0));
        }
        // (1,20) registrado duas vezes → deduplicado.
        assert_eq!(op.timers().pending(TimeDomain::EventTime), 4);
        let out = op.process_watermark(30);
        let order: Vec<(i64, u32)> = out.iter().map(|&(ts, k, _)| (ts, k)).collect();
        assert_eq!(order, vec![(10, 2), (20, 1), (30, 2), (30, 3)]);
        assert_eq!(op.timers_fired(), 4);
        assert_eq!(op.timers().pending(TimeDomain::EventTime), 0);
    }

    #[test]
    fn late_event_timer_fires_on_next_watermark() {
        let mut op = KeyedProcessOperator::new(Recorder);
        assert!(op.process_watermark(100).is_empty());
        // Timer já vencido pelo watermark: dispara na próxima chamada de watermark.
        op.process_element(&r32(7, 50, 120));
        assert_eq!(
            op.process_watermark(100),
            vec![(50, 7, TimeDomain::EventTime)]
        );
    }

    #[test]
    fn processing_timer_registration_and_delete() {
        struct DeleteOnSecond;
        impl KeyedProcessFunction<u32, i64> for DeleteOnSecond {
            type State = u8;
            type Out = i64;
            fn on_element(&mut self, _r: &Record<u32, i64>, ctx: &mut Context<'_, u32, u8, i64>) {
                match ctx.state().take() {
                    None => {
                        assert!(ctx.register_processing_time_timer(500));
                        *ctx.state() = Some(1);
                    }
                    Some(_) => {
                        assert!(ctx.delete_processing_time_timer(500));
                        assert!(!ctx.delete_processing_time_timer(500));
                    }
                }
            }
            fn on_timer(&mut self, ts: i64, _d: TimeDomain, ctx: &mut Context<'_, u32, u8, i64>) {
                ctx.collect(ts);
            }
        }
        let mut op = KeyedProcessOperator::new(DeleteOnSecond);
        op.process_element(&r32(1, 0, 0));
        op.process_element(&r32(2, 0, 0));
        op.process_element(&r32(1, 0, 0)); // apaga o timer da chave 1
        assert_eq!(op.timers().pending(TimeDomain::ProcessingTime), 1);
        assert_eq!(op.advance_processing_time(500), vec![500]);
        assert_eq!(op.timers_fired(), 1);
    }

    #[test]
    fn self_rearming_timer_is_bounded_by_cascade_budget() {
        struct Loop;
        impl KeyedProcessFunction<u32, i64> for Loop {
            type State = ();
            type Out = ();
            fn on_element(&mut self, r: &Record<u32, i64>, ctx: &mut Context<'_, u32, (), ()>) {
                ctx.register_event_time_timer(r.event_time);
            }
            fn on_timer(&mut self, ts: i64, _d: TimeDomain, ctx: &mut Context<'_, u32, (), ()>) {
                // Re-registra o mesmo instante: laço infinito sem o orçamento.
                ctx.register_event_time_timer(ts);
            }
        }
        let mut op = KeyedProcessOperator::new(Loop);
        op.process_element(&r32(1, 0, 5));
        op.process_watermark(5);
        assert_eq!(op.timers_fired(), (1 + MAX_CASCADE_CALLBACKS) as u64);
        assert_eq!(op.timers().pending(TimeDomain::EventTime), 1);
    }
}
