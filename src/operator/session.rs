//! Janela session (event-time): gap de inatividade. Sessões da mesma chave
//! com gap < `gap_ms` são mergeadas. Fecha quando watermark passa do fim
//! da sessão (`max_event + gap`).
//!
//! Convenção canônica (Partes VII e XI do Plano Mestre):
//! - Intervalo semiaberto `[start, end)` onde `end = max_event + gap_ms` e `max_timestamp = end - 1`.
//! - Disparo primário on-time quando `watermark >= max_timestamp` (`watermark >= end - 1`).
//! - Limpeza/purga da janela quando `watermark >= max_timestamp + allowed_lateness`.
//! - Suporte a late firings (re-emissões atualizadas) para eventos tardios aceitos antes da purga.

use crate::operator::window::{AggregateFn, ValueAsI64, WindowAcc};
use crate::types::{Offset, Record, WindowResult};
use crate::watermark::{EventTimeliness, WatermarkTracker};
use std::collections::HashMap;
use std::hash::Hash;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SessionState {
    /// Início da sessão (menor event_time ingerido / mergeado).
    pub start: i64,
    /// Maior event_time na sessão.
    pub max_event: i64,
    pub acc: WindowAcc,
    /// Flag indicando se a sessão já disparou on-time.
    pub fired: bool,
}

impl SessionState {
    fn from_record(event_time: i64, value: i64, offset: Offset) -> Self {
        let mut acc = WindowAcc::default();
        acc.add(value, offset);
        Self {
            start: event_time,
            max_event: event_time,
            acc,
            fired: false,
        }
    }

    /// Fim da sessão (exclusivo).
    pub fn end(&self, gap_ms: i64) -> i64 {
        self.max_event.saturating_add(gap_ms)
    }

    /// Timestamp máximo pertencente à sessão: `end - 1`.
    pub fn max_timestamp(&self, gap_ms: i64) -> i64 {
        self.end(gap_ms).saturating_sub(1)
    }

    fn overlaps_or_touches(&self, other_start: i64, other_max: i64, gap_ms: i64) -> bool {
        // Conforme Seção 11.4: intervalos que se tocam são mescláveis (next.start <= current.end)
        let a0 = self.start;
        let a1 = self.end(gap_ms);
        let b0 = other_start;
        let b1 = other_max.saturating_add(gap_ms);
        a0 <= b1 && b0 <= a1
    }

    fn merge_in(&mut self, other: &SessionState) {
        self.start = self.start.min(other.start);
        self.max_event = self.max_event.max(other.max_event);
        self.acc.merge(&other.acc);
        self.fired = self.fired || other.fired;
    }
}

/// Operador de janela session keyed (event-time + merge).
pub struct SessionWindow<K> {
    pub gap_ms: i64,
    pub agg: AggregateFn,
    /// Sessões abertas por chave (lista ordenável; merge ao inserir).
    sessions: HashMap<K, Vec<SessionState>>,
    /// Total de re-emissões por late update.
    pub late_firings: u64,
    /// Maior offset visto por partição (memória O(partições)).
    seen_offsets: Vec<Offset>,
    pub watermark: WatermarkTracker,
    pub out_of_orderness: i64,
    allowed_lateness: i64,
}

impl<K> SessionWindow<K>
where
    K: Eq + Hash + Clone,
{
    pub fn new(gap_ms: i64, agg: AggregateFn) -> Self {
        assert!(gap_ms > 0, "gap_ms > 0");
        Self {
            gap_ms,
            agg,
            sessions: HashMap::new(),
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

    fn ingest<V: ValueAsI64>(&mut self, record: &Record<K, V>) -> Vec<WindowResult<K, i64>> {
        let et = record.event_time;
        let val = record.value.as_i64_value();
        let list = self.sessions.entry(record.key.clone()).or_default();
        let mut incoming = SessionState::from_record(et, val, record.offset);

        // Merge com todas as sessões que tocam o gap.
        let mut kept = Vec::new();
        for s in list.drain(..) {
            if s.overlaps_or_touches(incoming.start, incoming.max_event, self.gap_ms) {
                incoming.merge_in(&s);
            } else {
                kept.push(s);
            }
        }
        kept.push(incoming);
        kept.sort_by_key(|s| s.start);

        // Segunda passagem: merge adjacentes após sort (cadeia A-B-C).
        let mut merged: Vec<SessionState> = Vec::new();
        for s in kept {
            if let Some(last) = merged.last_mut() {
                if last.overlaps_or_touches(s.start, s.max_event, self.gap_ms) {
                    last.merge_in(&s);
                    continue;
                }
            }
            merged.push(s);
        }

        // Se alguma sessão fundida já havia disparado, emite late firing atualizado
        let mut late_results = Vec::new();
        for s in &merged {
            if s.fired && s.start <= et && et <= s.max_event {
                self.late_firings = self.late_firings.saturating_add(1);
                late_results.push(WindowResult {
                    key: record.key.clone(),
                    window_start: s.start,
                    window_end: s.end(self.gap_ms),
                    aggregate: s.acc.result_value(self.agg),
                    max_offset: s.acc.max_offset.unwrap_or(Offset::new(0, 0)),
                });
            }
        }

        *list = merged;
        late_results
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

    pub fn on_record<V: ValueAsI64>(&mut self, record: &Record<K, V>) -> Vec<WindowResult<K, i64>> {
        self.note_offset(record.offset);
        self.watermark
            .observe_event_time(record.event_time, self.out_of_orderness);
        match self.watermark.classify(record) {
            EventTimeliness::Drop => return Vec::new(),
            EventTimeliness::OnTime | EventTimeliness::LateButAccepted => {}
        }
        let mut out = self.ingest(record);
        out.extend(self.emit_ready());
        out
    }

    pub fn on_record_no_auto_wm<V: ValueAsI64>(
        &mut self,
        record: &Record<K, V>,
    ) -> Vec<WindowResult<K, i64>> {
        self.note_offset(record.offset);
        match self.watermark.classify(record) {
            EventTimeliness::Drop => return Vec::new(),
            EventTimeliness::OnTime | EventTimeliness::LateButAccepted => {}
        }
        self.ingest(record)
    }

    pub fn on_watermark(&mut self, wm: i64) -> Vec<WindowResult<K, i64>> {
        self.watermark.advance(wm);
        self.emit_ready()
    }

    fn emit_ready(&mut self) -> Vec<WindowResult<K, i64>> {
        let Some(wm) = self.watermark.current() else {
            return Vec::new();
        };
        let mut out = Vec::new();
        let keys: Vec<K> = self.sessions.keys().cloned().collect();
        for key in keys {
            let Some(list) = self.sessions.get_mut(&key) else {
                continue;
            };
            let mut remain = Vec::new();
            for mut s in list.drain(..) {
                let max_ts = s.max_timestamp(self.gap_ms);
                let purge_limit = max_ts.saturating_add(self.allowed_lateness);

                // Disparo primário on-time quando watermark >= max_timestamp (end - 1)
                if wm >= max_ts && !s.fired {
                    out.push(WindowResult {
                        key: key.clone(),
                        window_start: s.start,
                        window_end: s.end(self.gap_ms),
                        aggregate: s.acc.result_value(self.agg),
                        max_offset: s.acc.max_offset.unwrap_or(Offset::new(0, 0)),
                    });
                    s.fired = true;
                }

                // Limpeza/purga quando watermark >= max_timestamp + allowed_lateness
                if wm < purge_limit {
                    remain.push(s);
                }
            }
            if remain.is_empty() {
                self.sessions.remove(&key);
            } else {
                *self.sessions.get_mut(&key).unwrap() = remain;
            }
        }
        out
    }

    pub fn close_all(&mut self) -> Vec<WindowResult<K, i64>> {
        let mut out = Vec::new();
        for (key, list) in self.sessions.drain() {
            for s in list {
                if !s.fired {
                    out.push(WindowResult {
                        key: key.clone(),
                        window_start: s.start,
                        window_end: s.end(self.gap_ms),
                        aggregate: s.acc.result_value(self.agg),
                        max_offset: s.acc.max_offset.unwrap_or(Offset::new(0, 0)),
                    });
                }
            }
        }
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

    /// Exporta sessões abertas `(key, start, max_event, acc)` (checkpoint).
    pub fn export_state(&self) -> Vec<SessionStateEntry<K>> {
        self.sessions
            .iter()
            .flat_map(|(k, list)| {
                list.iter()
                    .filter(|s| !s.fired)
                    .map(move |s| (k.clone(), s.start, s.max_event, s.acc.clone()))
            })
            .collect()
    }

    /// Exporta **todas** as sessões (abertas + retidas por lateness, com a
    /// flag `fired`) para checkpoint: restaurar reproduz os late firings.
    pub fn export_full_state(&self) -> Vec<SessionFullEntry<K>> {
        self.sessions
            .iter()
            .flat_map(|(k, list)| {
                list.iter()
                    .map(move |s| (k.clone(), s.start, s.max_event, s.acc.clone(), s.fired))
            })
            .collect()
    }

    /// Substitui as sessões abertas (restore). Sessões da mesma chave são
    /// ordenadas por `start` e re-mergeadas se tocarem o gap (invariante).
    pub fn import_state(&mut self, entries: Vec<SessionStateEntry<K>>) {
        self.import_full_state(
            entries
                .into_iter()
                .map(|(k, start, max_event, acc)| (k, start, max_event, acc, false))
                .collect(),
        );
    }

    /// Substitui todas as sessões (inverso de [`Self::export_full_state`]);
    /// sessões que se tocam são re-mergeadas.
    pub fn import_full_state(&mut self, entries: Vec<SessionFullEntry<K>>) {
        let mut by_key: HashMap<K, Vec<SessionState>> = HashMap::new();
        for (k, start, max_event, acc, fired) in entries {
            by_key.entry(k).or_default().push(SessionState {
                start,
                max_event,
                acc,
                fired,
            });
        }
        for list in by_key.values_mut() {
            list.sort_by_key(|s| s.start);
            let mut merged: Vec<SessionState> = Vec::new();
            for s in list.drain(..) {
                if let Some(last) = merged.last_mut() {
                    if last.overlaps_or_touches(s.start, s.max_event, self.gap_ms) {
                        last.merge_in(&s);
                        continue;
                    }
                }
                merged.push(s);
            }
            *list = merged;
        }
        self.sessions = by_key;
    }

    pub fn open_sessions(&self) -> usize {
        self.sessions
            .values()
            .map(|v| v.iter().filter(|s| !s.fired).count())
            .sum()
    }

    pub fn retained_sessions(&self) -> usize {
        self.sessions
            .values()
            .map(|v| v.iter().filter(|s| s.fired).count())
            .sum()
    }

    /// Maior offset visto por partição (inclui records descartados por atraso).
    pub fn seen_offsets(&self) -> &[Offset] {
        &self.seen_offsets
    }
}

/// Entrada exportada de uma sessão: `(key, start, max_event, acc)`.
pub type SessionStateEntry<K> = (K, i64, i64, WindowAcc);

/// Entrada completa de uma sessão: `(key, start, max_event, acc, fired)`.
pub type SessionFullEntry<K> = (K, i64, i64, WindowAcc, bool);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_merges_within_gap() {
        let mut op = SessionWindow::new(1000, AggregateFn::Count);
        for (i, t) in [100i64, 500, 900].iter().enumerate() {
            let _ = op.on_record_no_auto_wm(&Record::new("k", 1i64, *t, Offset::new(0, i as u64)));
        }
        let out = op.close_all_sorted();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].aggregate, 3);
        assert_eq!(out[0].window_start, 100);
        assert_eq!(out[0].window_end, 1900); // max 900 + gap 1000
    }

    #[test]
    fn session_splits_across_gap() {
        let mut op = SessionWindow::new(1000, AggregateFn::Sum);
        for (i, (v, t)) in [(10i64, 100i64), (20, 500), (30, 2500)].iter().enumerate() {
            let _ = op.on_record_no_auto_wm(&Record::new("k", *v, *t, Offset::new(0, i as u64)));
        }
        let out = op.close_all_sorted();
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].aggregate, 30); // 10+20
        assert_eq!(out[1].aggregate, 30);
    }

    #[test]
    fn session_wm_closes_canonical() {
        let mut op = SessionWindow::new(500, AggregateFn::Min).with_lateness(0, 0);
        let _ = op.on_record_no_auto_wm(&Record::new("a", 5i64, 100, Offset::new(0, 0)));
        let _ = op.on_record_no_auto_wm(&Record::new("a", 2i64, 200, Offset::new(0, 1)));
        // session max_event = 200, gap = 500 -> end = 700. max_timestamp = 699.
        assert!(op.on_watermark(698).is_empty());
        let closed = op.on_watermark(699);
        assert_eq!(closed.len(), 1);
        assert_eq!(closed[0].aggregate, 2);
        assert_eq!(closed[0].window_end, 700);
    }

    #[test]
    fn session_allowed_lateness_and_refire() {
        let mut op = SessionWindow::new(500, AggregateFn::Sum).with_lateness(200, 0);
        let _ = op.on_record_no_auto_wm(&Record::new("k", 10i64, 100, Offset::new(0, 0)));
        // max_event = 100, end = 600, max_timestamp = 599.
        let fired = op.on_watermark(599);
        assert_eq!(fired.len(), 1);
        assert_eq!(fired[0].aggregate, 10);
        assert_eq!(op.retained_sessions(), 1);

        // Late record (450 >= wm 599 - lateness 200) que funde com a sessão retida.
        // (t=200 seria descartado: 200 < 399.)
        assert!(op
            .on_record_no_auto_wm(&Record::new("k", 1i64, 200, Offset::new(0, 1)))
            .is_empty());
        assert_eq!(op.watermark.late_dropped, 1);
        let refire = op.on_record_no_auto_wm(&Record::new("k", 5i64, 450, Offset::new(0, 2)));
        assert_eq!(op.late_firings, 1);
        assert_eq!(refire.len(), 1);
        assert_eq!(refire[0].aggregate, 15);
        assert_eq!(refire[0].window_end, 950); // 450 + 500

        // Watermark que purga a sessão (max_ts = 949 + lateness 200 = 1149)
        assert!(op.on_watermark(1148).is_empty());
        assert_eq!(op.retained_sessions(), 1);
        assert!(op.on_watermark(1149).is_empty());
        assert_eq!(op.open_sessions(), 0);
        assert_eq!(op.retained_sessions(), 0);
    }

    #[test]
    fn session_negative_times_and_bridge_merge() {
        let mut op = SessionWindow::new(100, AggregateFn::Count);
        for (i, t) in [-500i64, -300, -400].iter().enumerate() {
            let _ = op.on_record_no_auto_wm(&Record::new("k", 1i64, *t, Offset::new(0, i as u64)));
        }
        // -500 e -300 estão a 200 (> gap) até -400 chegar e unir as duas.
        let out = op.close_all_sorted();
        assert_eq!(out.len(), 1);
        assert_eq!(
            (out[0].window_start, out[0].window_end, out[0].aggregate),
            (-500, -200, 3)
        );
        assert_eq!(op.seen_offsets(), &[Offset::new(0, 2)]);
    }

    #[test]
    fn full_state_roundtrip_keeps_fired_sessions() {
        let mut op = SessionWindow::new(500, AggregateFn::Sum).with_lateness(200, 0);
        let _ = op.on_record_no_auto_wm(&Record::new("k", 10i64, 100, Offset::new(0, 0)));
        assert_eq!(op.on_watermark(599).len(), 1);
        let mut restored = SessionWindow::new(500, AggregateFn::Sum).with_lateness(200, 0);
        restored.import_full_state(op.export_full_state());
        restored.watermark.advance(599);
        assert_eq!(restored.retained_sessions(), 1);
        let refire = restored.on_record_no_auto_wm(&Record::new("k", 5i64, 450, Offset::new(0, 1)));
        assert_eq!(refire.len(), 1);
        assert_eq!(refire[0].aggregate, 15);
    }

    #[test]
    fn session_out_of_order_merge() {
        let mut op = SessionWindow::new(1000, AggregateFn::Max);
        // Late-ish within open gap: arrive out of order but merge.
        for (i, (v, t)) in [(1i64, 1000i64), (9, 100), (3, 500)].iter().enumerate() {
            let _ = op.on_record_no_auto_wm(&Record::new("k", *v, *t, Offset::new(0, i as u64)));
        }
        let out = op.close_all_sorted();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].aggregate, 9);
        assert_eq!(out[0].window_start, 100);
    }
}
