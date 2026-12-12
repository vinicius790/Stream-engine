//! Janela sliding (event-time): size + slide. Se slide < size, um evento entra
//! em várias janelas sobrepostas (padrão Flink SlidingEventTimeWindows).
//!
//! Convenção canônica (Partes VII e XI do Plano Mestre):
//! - Intervalo semiaberto `[start, end)` onde `max_timestamp = end - 1`.
//! - Starts alinhados a múltiplos de `slide_ms` (`div_euclid`: timestamps
//!   negativos caem na janela correta).
//! - Disparo primário on-time quando `watermark >= max_timestamp` (`watermark >= end - 1`).
//! - Limpeza/purga da janela quando `watermark >= max_timestamp + allowed_lateness`.
//! - Suporte a late firings (re-emissões atualizadas) para eventos tardios aceitos antes da purga.

use crate::operator::window::{AggregateFn, ValueAsI64, WindowAcc};
use crate::state::KeyedState;
use crate::types::{Offset, Record, WindowResult};
use crate::watermark::{EventTimeliness, WatermarkTracker};
use std::collections::{HashMap, HashSet};
use std::hash::Hash;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct WindowKey<K> {
    key: K,
    window_start: i64,
}

/// Entrada exportada de uma janela sliding: `(key, window_start, acc, fired)`.
pub type SlidingStateEntry<K> = (K, i64, WindowAcc, bool);

/// Operador de janela sliding keyed (event-time).
pub struct SlidingWindow<K> {
    pub size_ms: i64,
    pub slide_ms: i64,
    pub agg: AggregateFn,
    state: KeyedState<WindowKey<K>, WindowAcc>,
    /// Janelas já disparadas (ao menos uma vez) mas retidas por allowed lateness.
    fired: HashSet<WindowKey<K>>,
    /// Total de re-emissões por late update.
    pub late_firings: u64,
    /// Maior offset visto por partição (memória O(partições)).
    seen_offsets: Vec<Offset>,
    pub watermark: WatermarkTracker,
    pub out_of_orderness: i64,
    allowed_lateness: i64,
}

impl<K> SlidingWindow<K> {
    /// Máximo de janelas sobrepostas por evento (`ceil(size / slide)`).
    /// Limita memória/CPU por record contra configurações patológicas.
    pub const MAX_PANES: i64 = 10_000;

    /// Número de janelas que cobrem cada evento: `ceil(size / slide)`.
    pub fn panes(size_ms: i64, slide_ms: i64) -> i64 {
        (size_ms - 1) / slide_ms + 1
    }
}

impl<K> SlidingWindow<K>
where
    K: Eq + Hash + Clone,
{
    pub fn new(size_ms: i64, slide_ms: i64, agg: AggregateFn) -> Self {
        assert!(size_ms > 0, "size_ms > 0");
        assert!(slide_ms > 0, "slide_ms > 0");
        assert!(slide_ms <= size_ms, "slide_ms <= size_ms");
        assert!(
            Self::panes(size_ms, slide_ms) <= Self::MAX_PANES,
            "size_ms / slide_ms <= MAX_PANES"
        );
        Self {
            size_ms,
            slide_ms,
            agg,
            state: KeyedState::new(),
            fired: HashSet::new(),
            late_firings: 0,
            seen_offsets: Vec::new(),
            watermark: WatermarkTracker::new(0),
            out_of_orderness: 0,
            allowed_lateness: 0,
        }
    }

    pub fn with_lateness(mut self, allowed_lateness: i64, out_of_orderness: i64) -> Self {
        let allowed_lateness = allowed_lateness.max(0);
        self.watermark = WatermarkTracker::new(allowed_lateness);
        self.out_of_orderness = out_of_orderness.max(0);
        self.allowed_lateness = allowed_lateness;
        self
    }

    /// Allowed lateness configurada (ms).
    pub fn allowed_lateness(&self) -> i64 {
        self.allowed_lateness
    }

    /// Fim da janela `end` (exclusivo).
    pub fn window_end(&self, window_start: i64) -> i64 {
        window_start.saturating_add(self.size_ms)
    }

    /// Timestamp máximo pertencente à janela: `end - 1`.
    pub fn max_timestamp(&self, window_start: i64) -> i64 {
        self.window_end(window_start).saturating_sub(1)
    }

    /// Starts (crescentes) de todas as janelas sliding que cobrem `event_time`,
    /// alinhados a múltiplos de `slide_ms` (como Flink).
    ///
    /// No máximo `ceil(size / slide)` iterações, com aritmética checada:
    /// starts não representáveis em `i64` (perto de `i64::MIN`) são omitidos,
    /// nunca há laço infinito.
    pub fn covering_starts(&self, event_time: i64) -> Vec<i64> {
        let panes = Self::panes(self.size_ms, self.slide_ms);
        let mut starts = Vec::new();
        let Some(mut s) = event_time.checked_sub(event_time.rem_euclid(self.slide_ms)) else {
            return starts;
        };
        for _ in 0..panes {
            match s.checked_add(self.size_ms) {
                Some(end) if event_time >= end => break,
                // `end` > i64::MAX também cobre o evento.
                _ => starts.push(s),
            }
            match s.checked_sub(self.slide_ms) {
                Some(prev) => s = prev,
                None => break,
            }
        }
        starts.reverse();
        starts
    }

    fn result_for(&self, wk: &WindowKey<K>, acc: &WindowAcc) -> WindowResult<K, i64> {
        WindowResult {
            key: wk.key.clone(),
            window_start: wk.window_start,
            window_end: self.window_end(wk.window_start),
            aggregate: acc.result_value(self.agg),
            max_offset: acc.max_offset.unwrap_or(Offset::new(0, 0)),
        }
    }

    /// Acumula o record nas janelas que o cobrem. Retorna as re-emissões
    /// (late firings) e se ao menos uma janela aceitou o record.
    fn ingest<V: ValueAsI64>(
        &mut self,
        record: &Record<K, V>,
    ) -> (Vec<WindowResult<K, i64>>, bool) {
        let mut late_results = Vec::new();
        let mut accepted = false;
        for ws in self.covering_starts(record.event_time) {
            let purge_limit = self.max_timestamp(ws).saturating_add(self.allowed_lateness);
            let wk = WindowKey {
                key: record.key.clone(),
                window_start: ws,
            };

            // Janela já expirada (e purgada ou nunca criada): não reabrir.
            if let Some(wm) = self.watermark.current() {
                if wm >= purge_limit && self.state.get(&wk).is_none() {
                    continue;
                }
            }

            accepted = true;
            let mut acc = self.state.get(&wk).cloned().unwrap_or_default();
            acc.add(record.value.as_i64_value(), record.offset);
            let refire = self.fired.contains(&wk).then(|| self.result_for(&wk, &acc));
            self.state.update(wk, acc);
            if let Some(r) = refire {
                self.late_firings = self.late_firings.saturating_add(1);
                late_results.push(r);
            }
        }
        (late_results, accepted)
    }

    fn note_offset(&mut self, offset: Offset) {
        match self
            .seen_offsets
            .iter_mut()
            .find(|o| o.partition == offset.partition)
        {
            Some(o) => o.offset = o.offset.max(offset.offset),
            None => self.seen_offsets.push(offset),
        }
    }

    /// Classifica + acumula. Um record que não entra em nenhuma janela (todas
    /// já purgadas) é contado como `late_dropped`, como no tumbling.
    fn classify_and_ingest<V: ValueAsI64>(
        &mut self,
        record: &Record<K, V>,
    ) -> Vec<WindowResult<K, i64>> {
        let timeliness = self.watermark.classify(record);
        if timeliness == EventTimeliness::Drop {
            return Vec::new();
        }
        let (out, accepted) = self.ingest(record);
        if !accepted {
            if timeliness == EventTimeliness::LateButAccepted {
                self.watermark.late_accepted = self.watermark.late_accepted.saturating_sub(1);
            }
            self.watermark.late_dropped = self.watermark.late_dropped.saturating_add(1);
        }
        out
    }

    pub fn on_record<V: ValueAsI64>(&mut self, record: &Record<K, V>) -> Vec<WindowResult<K, i64>> {
        self.note_offset(record.offset);
        self.watermark
            .observe_event_time(record.event_time, self.out_of_orderness);
        let mut out = self.classify_and_ingest(record);
        out.extend(self.emit_ready());
        out
    }

    /// Ingere sem avançar watermark por heurística (WM vem da fonte).
    pub fn on_record_no_auto_wm<V: ValueAsI64>(
        &mut self,
        record: &Record<K, V>,
    ) -> Vec<WindowResult<K, i64>> {
        self.note_offset(record.offset);
        self.classify_and_ingest(record)
    }

    pub fn on_watermark(&mut self, wm: i64) -> Vec<WindowResult<K, i64>> {
        self.watermark.advance(wm);
        self.emit_ready()
    }

    fn emit_ready(&mut self) -> Vec<WindowResult<K, i64>> {
        let Some(wm) = self.watermark.current() else {
            return Vec::new();
        };
        let mut fire = Vec::new();
        let mut purge = Vec::new();
        for (wk, _) in self.state.iter() {
            let max_ts = self.max_timestamp(wk.window_start);
            // Disparo primário on-time quando watermark >= max_timestamp (end - 1)
            if wm >= max_ts && !self.fired.contains(wk) {
                fire.push(wk.clone());
            }
            // Limpeza/purga quando watermark >= max_timestamp + allowed_lateness
            if wm >= max_ts.saturating_add(self.allowed_lateness) {
                purge.push(wk.clone());
            }
        }
        fire.sort_by_key(|wk| wk.window_start);
        let mut out = Vec::with_capacity(fire.len());
        for wk in fire {
            if let Some(acc) = self.state.get(&wk) {
                out.push(self.result_for(&wk, acc));
            }
            self.fired.insert(wk);
        }
        for wk in purge {
            self.state.remove(&wk);
            self.fired.remove(&wk);
        }
        out
    }

    /// Fecha tudo no EOF: emite janelas ainda **não** disparadas.
    pub fn close_all(&mut self) -> Vec<WindowResult<K, i64>> {
        let mut out: Vec<_> = self
            .state
            .iter()
            .filter(|(wk, _)| !self.fired.contains(*wk))
            .map(|(wk, acc)| self.result_for(wk, acc))
            .collect();
        out.sort_by_key(|r| r.window_start);
        self.state = KeyedState::new();
        self.fired.clear();
        out
    }

    pub fn close_all_sorted(&mut self) -> Vec<WindowResult<K, i64>>
    where
        K: Ord,
    {
        let mut out = self.close_all();
        out.sort_by(|a, b| (a.window_start, &a.key).cmp(&(b.window_start, &b.key)));
        out
    }

    /// Exporta as janelas **abertas** `(key, window_start, acc)`.
    pub fn export_state(&self) -> Vec<(K, i64, WindowAcc)> {
        self.state
            .iter()
            .filter(|(wk, _)| !self.fired.contains(*wk))
            .map(|(wk, acc)| (wk.key.clone(), wk.window_start, acc.clone()))
            .collect()
    }

    /// Exporta **todo** o estado (abertas + retidas por lateness, com a flag
    /// `fired`) para checkpoint: restaurar reproduz também os late firings.
    pub fn export_full_state(&self) -> Vec<SlidingStateEntry<K>> {
        self.state
            .iter()
            .map(|(wk, acc)| {
                (
                    wk.key.clone(),
                    wk.window_start,
                    acc.clone(),
                    self.fired.contains(wk),
                )
            })
            .collect()
    }

    /// Substitui o estado pelas janelas abertas dadas (restore de checkpoint).
    pub fn import_state(&mut self, entries: Vec<(K, i64, WindowAcc)>) {
        self.import_full_state(
            entries
                .into_iter()
                .map(|(k, ws, acc)| (k, ws, acc, false))
                .collect(),
        );
    }

    /// Substitui todo o estado (abertas + retidas) — inverso de
    /// [`Self::export_full_state`].
    pub fn import_full_state(&mut self, entries: Vec<SlidingStateEntry<K>>) {
        self.state = KeyedState::new();
        self.fired.clear();
        for (key, window_start, acc, fired) in entries {
            let wk = WindowKey { key, window_start };
            if fired {
                self.fired.insert(wk.clone());
            }
            self.state.update(wk, acc);
        }
    }

    pub fn open_windows(&self) -> usize {
        self.state.len().saturating_sub(self.fired.len())
    }

    pub fn retained_windows(&self) -> usize {
        self.fired.len()
    }

    pub fn state_size(&self) -> usize {
        self.state.len()
    }

    /// Maior offset visto por partição (inclui records descartados por atraso).
    pub fn seen_offsets(&self) -> &[Offset] {
        &self.seen_offsets
    }

    pub fn max_offsets_by_partition(&self) -> HashMap<u32, u64> {
        self.seen_offsets
            .iter()
            .map(|o| (o.partition, o.offset))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn covering_overlap_when_slide_lt_size() {
        let op: SlidingWindow<&str> = SlidingWindow::new(1000, 500, AggregateFn::Count);
        // t=750 → [0,1000) e [500,1500)
        assert_eq!(op.covering_starts(750), vec![0, 500]);
    }

    #[test]
    fn covering_non_overlap_when_slide_eq_size() {
        let op: SlidingWindow<&str> = SlidingWindow::new(1000, 1000, AggregateFn::Count);
        assert_eq!(op.covering_starts(750), vec![0]);
    }

    #[test]
    fn covering_negative_and_non_divisible_slide() {
        let op: SlidingWindow<&str> = SlidingWindow::new(1000, 500, AggregateFn::Count);
        assert_eq!(op.covering_starts(-100), vec![-1000, -500]);
        assert_eq!(op.covering_starts(-500), vec![-1000, -500]);
        let op: SlidingWindow<&str> = SlidingWindow::new(1000, 300, AggregateFn::Count);
        assert_eq!(op.covering_starts(750), vec![0, 300, 600]);
    }

    #[test]
    fn covering_terminates_at_i64_extremes() {
        let op: SlidingWindow<&str> = SlidingWindow::new(1000, 1, AggregateFn::Count);
        let near_min = op.covering_starts(i64::MIN + 3);
        assert_eq!(
            near_min,
            vec![i64::MIN, i64::MIN + 1, i64::MIN + 2, i64::MIN + 3]
        );
        let near_max = op.covering_starts(i64::MAX);
        assert_eq!(near_max.len(), 1000);
        assert_eq!(near_max.last(), Some(&i64::MAX));
    }

    #[test]
    #[should_panic(expected = "MAX_PANES")]
    fn rejects_pathological_pane_count() {
        let _ = SlidingWindow::<&str>::new(1_000_000, 1, AggregateFn::Count);
    }

    #[test]
    fn sliding_count_overlap() {
        let mut op = SlidingWindow::new(1000, 500, AggregateFn::Count);
        for (i, (k, t)) in [("a", 100i64), ("a", 600), ("a", 1100)].iter().enumerate() {
            let _ = op.on_record_no_auto_wm(&Record::new(*k, 1i64, *t, Offset::new(0, i as u64)));
        }
        let out = op.close_all_sorted();
        let agg = |s: i64| out.iter().find(|w| w.window_start == s).unwrap().aggregate;
        // [0,1000): 100,600 → 2; [500,1500): 600,1100 → 2; [1000,2000): 1100 → 1
        assert_eq!(agg(0), 2);
        assert_eq!(agg(500), 2);
        assert_eq!(agg(1000), 1);
        assert_eq!(op.seen_offsets(), &[Offset::new(0, 2)]);
    }

    #[test]
    fn sliding_wm_closes_canonical() {
        let mut op = SlidingWindow::new(1000, 500, AggregateFn::Sum).with_lateness(0, 0);
        let _ = op.on_record_no_auto_wm(&Record::new("k", 7i64, 100, Offset::new(0, 0)));
        // t=100 entra em [-500, 500) [max_ts=499] e [0, 1000) [max_ts=999]
        assert_eq!(op.max_timestamp(-500), 499);
        assert_eq!(op.max_timestamp(0), 999);
        assert!(op.on_watermark(498).is_empty());
        let closed499 = op.on_watermark(499);
        assert_eq!(closed499.len(), 1);
        assert_eq!(closed499[0].window_start, -500);
        assert_eq!(closed499[0].aggregate, 7);
        let closed999 = op.on_watermark(999);
        assert_eq!(closed999.len(), 1);
        assert_eq!(closed999[0].window_start, 0);
        assert_eq!(closed999[0].aggregate, 7);
    }

    #[test]
    fn sliding_allowed_lateness_and_refire() {
        let mut op = SlidingWindow::new(1000, 500, AggregateFn::Sum).with_lateness(300, 0);
        let _ = op.on_record_no_auto_wm(&Record::new("k", 10i64, 100, Offset::new(0, 0)));
        let fired = op.on_watermark(999);
        assert!(fired
            .iter()
            .any(|w| w.window_start == 0 && w.aggregate == 10));
        assert_eq!(op.retained_windows(), 1);

        // Late record em t=750: atrasado, mas >= wm 999 - lateness 300 = 699.
        // (t=600 seria descartado pela classificação por record.)
        let refire = op.on_record_no_auto_wm(&Record::new("k", 5i64, 750, Offset::new(0, 1)));
        assert_eq!(op.late_firings, 1);
        assert!(refire
            .iter()
            .any(|w| w.window_start == 0 && w.aggregate == 15));

        // WM 1800: [0,1000) já purgável (999+300); [500,1500) (só t=750)
        // dispara e é purgada (1499+300).
        let last = op.on_watermark(1800);
        assert_eq!(last.len(), 1);
        assert_eq!((last[0].window_start, last[0].aggregate), (500, 5));
        assert_eq!(op.state_size(), 0);
    }

    #[test]
    fn record_into_only_purged_windows_counts_as_dropped() {
        let mut op = SlidingWindow::new(1000, 1000, AggregateFn::Count).with_lateness(0, 0);
        let _ = op.on_record_no_auto_wm(&Record::new("k", 1i64, 10, Offset::new(0, 0)));
        assert_eq!(op.on_watermark(999).len(), 1); // dispara e purga [0,1000)
                                                   // t=999 é on-time (== wm), mas a única janela já foi purgada.
        let out = op.on_record_no_auto_wm(&Record::new("k", 1i64, 999, Offset::new(0, 1)));
        assert!(out.is_empty());
        assert_eq!(op.watermark.late_dropped, 1);
        assert_eq!(op.state_size(), 0);
    }
}
