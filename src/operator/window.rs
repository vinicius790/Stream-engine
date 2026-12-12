//! Janelas tumbling (event-time) com count/sum/min/max/avg e keyed state.
//!
//! Convenção canônica (Partes VII e XI do Plano Mestre):
//! - Intervalo semiaberto `[start, end)` onde `max_timestamp = end - 1`.
//! - Disparo primário on-time quando `watermark >= max_timestamp` (`watermark >= end - 1`).
//! - Limpeza/purga da janela quando `watermark >= max_timestamp + allowed_lateness`.
//! - Suporte a late firings (re-emissões atualizadas) para eventos tardios aceitos antes da purga.
//! - Atribuição de janela por `floor` (`div_euclid`): `-1` pertence a `[-W, 0)`, nunca a `[0, W)`.

use crate::state::KeyedState;
use crate::types::{Offset, Record, WindowResult};
use crate::watermark::{EventTimeliness, WatermarkTracker};
use std::collections::{HashMap, HashSet};
use std::hash::Hash;

/// Função de agregação aplicada aos valores (`i64`) de cada janela.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggregateFn {
    /// Quantidade de elementos.
    Count,
    /// Soma (saturante).
    Sum,
    /// Menor valor (0 se vazia).
    Min,
    /// Maior valor (0 se vazia).
    Max,
    /// Média inteira (truncada em direção a zero): `sum / count`.
    Avg,
}

/// Acumulador incremental de uma janela (count/sum/min/max + maior offset visto).
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WindowAcc {
    pub count: i64,
    pub sum: i64,
    pub min: Option<i64>,
    pub max: Option<i64>,
    pub max_offset: Option<Offset>,
}

impl WindowAcc {
    /// Ingere um valor: atualiza count/sum/min/max e o maior offset com aritmética segura.
    pub fn add(&mut self, value: i64, offset: Offset) {
        self.count = self.count.saturating_add(1);
        self.sum = self.sum.saturating_add(value);
        self.min = Some(self.min.map_or(value, |m| m.min(value)));
        self.max = Some(self.max.map_or(value, |m| m.max(value)));
        self.touch_offset(offset);
    }

    /// Combina dois acumuladores (usado por session merge).
    pub fn merge(&mut self, other: &WindowAcc) {
        self.count = self.count.saturating_add(other.count);
        self.sum = self.sum.saturating_add(other.sum);
        self.min = match (self.min, other.min) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        self.max = match (self.max, other.max) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (a, b) => a.or(b),
        };
        if let Some(o) = other.max_offset {
            self.touch_offset(o);
        }
    }

    /// Mantém o maior offset em ordem lexicográfica `(partition, offset)`.
    ///
    /// Em multi-partição o commit por partição usa `seen_offsets`; aqui basta um representante.
    fn touch_offset(&mut self, offset: Offset) {
        self.max_offset = Some(self.max_offset.map_or(offset, |cur| cur.max(offset)));
    }

    /// Valor final do agregado `agg` (média inteira truncada em direção a zero).
    pub fn result_value(&self, agg: AggregateFn) -> i64 {
        match agg {
            AggregateFn::Count => self.count,
            AggregateFn::Sum => self.sum,
            AggregateFn::Min => self.min.unwrap_or(0),
            AggregateFn::Max => self.max.unwrap_or(0),
            AggregateFn::Avg => {
                if self.count == 0 {
                    0
                } else {
                    self.sum.checked_div(self.count).unwrap_or(0)
                }
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct WindowKey<K> {
    key: K,
    window_start: i64,
}

/// Operador de janela tumbling keyed.
///
/// # Allowed lateness (estilo Flink / Plano Mestre Parte XI)
/// Com `allowed_lateness = L >= 0`, a janela `[start, end)` tem `max_timestamp = end - 1`.
/// - **Disparo primário on-time**: ocorre quando `watermark >= max_timestamp` (`watermark >= end - 1`).
/// - **Retenção de estado**: o estado é retido enquanto `watermark < max_timestamp + L`.
/// - **Late firings**: registros tardios aceitos antes da purga produzem re-emissão imediata com acumulador atualizado.
/// - **Limpeza / purga**: quando `watermark >= max_timestamp + L`, o estado é limpo e registros tardios posteriores são descartados.
///
/// # Limites de memória
/// - O estado só é liberado por watermark (ou `close_all`). **Sem watermarks** (fonte sem WM e
///   `auto_watermark` desligado) ele cresce com o número de pares `(chave, janela)`. Use
///   [`Self::with_max_open_windows`] para limitar: ao atingir o teto, records que abririam uma
///   janela **nova** são rejeitados e contados em `rejected_state_full` (janelas existentes
///   continuam recebendo dados).
/// - Offsets ingeridos são guardados compactados (maior offset por partição), não um a um.
/// - Com watermark heurístico, [`Self::with_max_future_skew`] impede que um único timestamp
///   absurdo (≈ `i64::MAX`) avance o watermark e descarte todo o restante do stream.
pub struct TumblingWindow<K> {
    pub window_ms: i64,
    pub agg: AggregateFn,
    state: KeyedState<WindowKey<K>, WindowAcc>,
    /// Janelas já disparadas (ao menos uma vez) mas retidas por lateness.
    fired: HashSet<WindowKey<K>>,
    /// Total de re-emissões por late update.
    pub late_firings: u64,
    /// Maior offset visto por partição (uma entrada por partição).
    seen_offsets: Vec<Offset>,
    pub watermark: WatermarkTracker,
    pub out_of_orderness: i64,
    allowed_lateness: i64,
    max_future_skew: Option<i64>,
    max_open_windows: Option<usize>,
    /// Records rejeitados porque abririam uma janela nova com o estado no teto.
    pub rejected_state_full: u64,
}

impl<K> TumblingWindow<K>
where
    K: Eq + Hash + Clone,
{
    /// Cria o operador com janelas de `window_ms` (> 0) e sem tolerância de atraso.
    ///
    /// # Panics
    /// Se `window_ms <= 0`.
    pub fn new(window_ms: i64, agg: AggregateFn) -> Self {
        assert!(window_ms > 0, "window_ms > 0");
        Self {
            window_ms,
            agg,
            state: KeyedState::new(),
            fired: HashSet::new(),
            late_firings: 0,
            seen_offsets: Vec::new(),
            watermark: WatermarkTracker::new(0),
            out_of_orderness: 0,
            allowed_lateness: 0,
            max_future_skew: None,
            max_open_windows: None,
            rejected_state_full: 0,
        }
    }

    /// Rejeita (no caminho com watermark heurístico, [`Self::on_record`]) eventos mais de
    /// `skew` ms à frente do maior event time visto; contados em `watermark.future_rejected`.
    pub fn with_max_future_skew(mut self, skew: i64) -> Self {
        let skew = skew.max(0);
        self.max_future_skew = Some(skew);
        self.watermark = self.watermark.with_max_future_skew(skew);
        self
    }

    /// Limita o número de entradas de estado `(chave, janela)` (mínimo 1).
    pub fn with_max_open_windows(mut self, max: usize) -> Self {
        self.max_open_windows = Some(max.max(1));
        self
    }

    /// Configura `allowed_lateness` e `out_of_orderness` (ms). Valores negativos viram 0.
    ///
    /// Sem o clamp, uma lateness negativa fazia `max_timestamp + L < max_timestamp` e a
    /// janela era purgada **antes** do disparo on-time (perda silenciosa de resultado).
    pub fn with_lateness(mut self, allowed_lateness: i64, out_of_orderness: i64) -> Self {
        let lateness = allowed_lateness.max(0);
        self.watermark = WatermarkTracker::new(lateness);
        if let Some(skew) = self.max_future_skew {
            self.watermark = self.watermark.with_max_future_skew(skew);
        }
        self.out_of_orderness = out_of_orderness.max(0);
        self.allowed_lateness = lateness;
        self
    }

    /// Allowed lateness configurada (ms).
    pub fn allowed_lateness(&self) -> i64 {
        self.allowed_lateness
    }

    /// Início da janela para um dado event_time (suporta timestamps negativos).
    pub fn window_start(&self, event_time: i64) -> i64 {
        event_time
            .div_euclid(self.window_ms)
            .saturating_mul(self.window_ms)
    }

    /// Fim da janela `end` (exclusivo).
    pub fn window_end(&self, window_start: i64) -> i64 {
        window_start.saturating_add(self.window_ms)
    }

    /// Timestamp máximo pertencente à janela: `end - 1`, saturado em `i64::MAX`
    /// (a última janela representável inclui o próprio `i64::MAX`).
    pub fn max_timestamp(&self, window_start: i64) -> i64 {
        window_start.saturating_add(self.window_ms - 1)
    }

    /// Ingere um record avançando o watermark por heurística
    /// (`event_time - out_of_orderness`) e devolve as janelas que dispararam.
    pub fn on_record<V: ValueAsI64>(&mut self, record: &Record<K, V>) -> Vec<WindowResult<K, i64>> {
        self.note_offset(record.offset);
        if !self
            .watermark
            .observe_event_time_checked(record.event_time, self.out_of_orderness)
        {
            return Vec::new(); // timestamp futuro além do skew permitido
        }
        let mut out = self.ingest(record);
        out.extend(self.emit_ready());
        out
    }

    /// Ingere sem avançar watermark por heurística (WM vem da fonte).
    ///
    /// Retorna vazio, exceto quando o record é atrasado (aceito por lateness):
    /// - janela já disparada e retida: re-emissão atualizada (late firing);
    /// - janela ainda não disparada mas com `watermark >= max_timestamp`: disparo imediato
    ///   (como o `EventTimeTrigger::onElement` do Flink), em vez de esperar o próximo watermark.
    pub fn on_record_no_auto_wm<V: ValueAsI64>(
        &mut self,
        record: &Record<K, V>,
    ) -> Vec<WindowResult<K, i64>> {
        self.note_offset(record.offset);
        self.ingest(record)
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

    /// Classifica e acumula; devolve a re-emissão se a janela já disparou.
    fn ingest<V: ValueAsI64>(&mut self, record: &Record<K, V>) -> Vec<WindowResult<K, i64>> {
        let timeliness = self.watermark.classify(record);
        if timeliness == EventTimeliness::Drop {
            return Vec::new();
        }
        let ws = self.window_start(record.event_time);
        let max_ts = self.max_timestamp(ws);
        let purge_limit = max_ts.saturating_add(self.allowed_lateness);
        let wk = WindowKey {
            key: record.key.clone(),
            window_start: ws,
        };
        let wm = self.watermark.current();

        // Janela já expirada e purgada (WM >= max_timestamp + lateness): descarta para não
        // reabrir a janela (o que geraria uma segunda emissão parcial). Reclassifica o
        // record como descarte, desfazendo apenas a contagem que *ele* gerou.
        if wm.is_some_and(|w| w >= purge_limit) && self.state.get(&wk).is_none() {
            if timeliness == EventTimeliness::LateButAccepted {
                self.watermark.late_accepted = self.watermark.late_accepted.saturating_sub(1);
            }
            self.watermark.late_dropped = self.watermark.late_dropped.saturating_add(1);
            return Vec::new();
        }

        let existing = self.state.get(&wk).cloned();
        if existing.is_none()
            && self
                .max_open_windows
                .is_some_and(|max| self.state.len() >= max)
        {
            self.rejected_state_full = self.rejected_state_full.saturating_add(1);
            return Vec::new();
        }
        let mut acc = existing.unwrap_or_default();
        acc.add(record.value.as_i64_value(), record.offset);
        let already_fired = self.fired.contains(&wk);
        let due = wm.is_some_and(|w| w >= max_ts);
        let emitted = (already_fired || due).then(|| self.result_for(&wk, &acc));
        self.state.update(wk.clone(), acc);
        match emitted {
            Some(r) if already_fired => {
                self.late_firings = self.late_firings.saturating_add(1);
                vec![r]
            }
            Some(r) => {
                // Primeiro disparo de uma janela que já estava vencida pelo watermark.
                self.fired.insert(wk);
                vec![r]
            }
            None => Vec::new(),
        }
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

    /// Avança o watermark (monotônico) e devolve as janelas que dispararam, por `window_start`.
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
        for (wk, _) in self.state.value_state().iter() {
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
            self.state.clear(&wk);
            self.fired.remove(&wk);
        }
        out
    }

    /// Fecha tudo no EOF: emite janelas ainda **não** disparadas (as já
    /// disparadas e retidas por lateness já tiveram seu último valor emitido).
    pub fn close_all(&mut self) -> Vec<WindowResult<K, i64>> {
        let keys: Vec<_> = self
            .state
            .value_state()
            .iter()
            .map(|(k, _)| k.clone())
            .collect();
        let mut out = Vec::new();
        for wk in keys {
            if !self.fired.contains(&wk) {
                if let Some(acc) = self.state.get(&wk) {
                    out.push(self.result_for(&wk, acc));
                }
            }
            self.state.clear(&wk);
        }
        self.fired.clear();
        out
    }

    /// Como [`Self::close_all`], ordenado por `(window_start, key)` (saída determinística).
    pub fn close_all_sorted(&mut self) -> Vec<WindowResult<K, i64>>
    where
        K: Ord,
    {
        let mut out = self.close_all();
        out.sort_by(|a, b| (a.window_start, &a.key).cmp(&(b.window_start, &b.key)));
        out
    }

    /// Exporta o keyed window state: `(key, window_start, acc)` (para checkpoint).
    pub fn export_state(&self) -> Vec<(K, i64, WindowAcc)> {
        self.state
            .value_state()
            .iter()
            .filter(|(wk, _)| !self.fired.contains(*wk))
            .map(|(wk, acc)| (wk.key.clone(), wk.window_start, acc.clone()))
            .collect()
    }

    /// Substitui o keyed window state pelas entradas dadas (restore de checkpoint).
    pub fn import_state(&mut self, entries: Vec<(K, i64, WindowAcc)>) {
        self.state = KeyedState::new();
        self.fired.clear();
        for (key, window_start, acc) in entries {
            self.state.update(WindowKey { key, window_start }, acc);
        }
    }

    /// Janelas ainda não disparadas (resultado pendente de materialização).
    pub fn open_windows(&self) -> usize {
        self.state.len().saturating_sub(self.fired.len())
    }

    /// Janelas disparadas mas retidas por allowed lateness.
    pub fn retained_windows(&self) -> usize {
        self.fired.len()
    }

    /// Total de entradas de estado (abertas + retidas).
    pub fn state_size(&self) -> usize {
        self.state.len()
    }

    /// Maior offset ingerido por partição (uma entrada por partição, ordem de primeira aparição).
    ///
    /// Suficiente para o commit at-least-once (`OffsetStore::commit_max`).
    pub fn seen_offsets(&self) -> &[Offset] {
        &self.seen_offsets
    }

    /// Maior offset ingerido por partição.
    pub fn max_offsets_by_partition(&self) -> HashMap<u32, u64> {
        let mut m = HashMap::new();
        for o in &self.seen_offsets {
            m.entry(o.partition)
                .and_modify(|v: &mut u64| *v = (*v).max(o.offset))
                .or_insert(o.offset);
        }
        m
    }
}

/// Wrapper de [`TumblingWindow`] sincronizado com qualquer [`crate::state::OwnedStateBackend`]
/// (memória, WAL v1 [`crate::state::DurableKeyedState`] ou LSM real em disco [`crate::state::DiskLsmStateBackend`]).
///
/// Mantém a semântica idêntica do operador canônico de janela, persistindo cada janela
/// aberta no backend plugado e removendo chaves quando janelas fecham.
pub struct BackedTumblingWindow<K, B> {
    window: TumblingWindow<K>,
    backend: B,
    tracked_keys: HashSet<(K, i64)>,
}

impl<K, B> BackedTumblingWindow<K, B>
where
    K: Eq + Hash + Clone,
    B: crate::state::OwnedStateBackend<(K, i64), WindowAcc>,
{
    /// Cria uma janela tumbling respaldada por `backend`.
    pub fn new(window_ms: i64, agg: AggregateFn, backend: B) -> Self {
        Self {
            window: TumblingWindow::new(window_ms, agg),
            backend,
            tracked_keys: HashSet::new(),
        }
    }

    /// Configura `allowed_lateness` e `out_of_orderness`.
    pub fn with_lateness(mut self, allowed_lateness: i64, out_of_orderness: i64) -> Self {
        self.window = self.window.with_lateness(allowed_lateness, out_of_orderness);
        self
    }

    /// Registros atrasados descartados (após a purga da janela).
    pub fn late_dropped(&self) -> u64 {
        self.window.watermark.late_dropped
    }

    /// Registros atrasados aceitos (dentro de `allowed_lateness`).
    pub fn late_accepted(&self) -> u64 {
        self.window.watermark.late_accepted
    }

    /// Rehidrata o estado da janela a partir de chaves conhecidas presentes em `backend`.
    pub fn restore_keys(&mut self, keys: impl IntoIterator<Item = (K, i64)>) -> crate::error::Result<usize> {
        let mut entries = Vec::new();
        for (k, ws) in keys {
            if let Some(acc) = self.backend.get_owned(&(k.clone(), ws))? {
                self.tracked_keys.insert((k.clone(), ws));
                entries.push((k, ws, acc));
            }
        }
        let n = entries.len();
        if n > 0 {
            self.window.import_state(entries);
        }
        Ok(n)
    }

    /// Processa um registro e sincroniza o estado da janela no backend.
    pub fn on_record<V: ValueAsI64>(
        &mut self,
        record: &Record<K, V>,
    ) -> crate::error::Result<Vec<WindowResult<K, i64>>> {
        let emitted = self.window.on_record(record);
        self.sync_state()?;
        Ok(emitted)
    }

    /// Avança o watermark, emite janelas fechadas e remove chaves encerradas do backend.
    pub fn on_watermark(&mut self, wm: i64) -> crate::error::Result<Vec<WindowResult<K, i64>>> {
        let emitted = self.window.on_watermark(wm);
        self.sync_state()?;
        Ok(emitted)
    }

    /// Fecha todas as janelas pendentes, sincroniza e limpa o backend.
    pub fn close_all(&mut self) -> crate::error::Result<Vec<WindowResult<K, i64>>> {
        let emitted = self.window.close_all();
        self.sync_state()?;
        self.backend.flush_owned()?;
        Ok(emitted)
    }

    /// Referência ao operador de janela interno.
    pub fn window(&self) -> &TumblingWindow<K> {
        &self.window
    }

    /// Referência ao backend de estado subjacente.
    pub fn backend(&self) -> &B {
        &self.backend
    }

    /// Acesso mutável ao backend de estado subjacente.
    pub fn backend_mut(&mut self) -> &mut B {
        &mut self.backend
    }

    /// Sincroniza integralmente o estado vivo da janela com `backend`.
    pub fn sync_state(&mut self) -> crate::error::Result<()> {
        let current = self.window.export_state();
        let mut live = HashSet::with_capacity(current.len());
        for (k, ws, acc) in current {
            let pair = (k, ws);
            self.backend.put_owned(pair.clone(), acc)?;
            live.insert(pair);
        }
        let stale: Vec<(K, i64)> = self
            .tracked_keys
            .difference(&live)
            .cloned()
            .collect();
        for pair in stale {
            let _ = self.backend.remove_owned(&pair)?;
        }
        self.tracked_keys = live;
        Ok(())
    }
}

/// Conversão do valor de um record para o `i64` agregado pelas janelas.
///
/// Valores não numéricos viram `0`; inteiros fora da faixa saturam.
pub trait ValueAsI64 {
    /// Valor numérico usado na agregação.
    fn as_i64_value(&self) -> i64;
}

impl ValueAsI64 for i64 {
    fn as_i64_value(&self) -> i64 {
        *self
    }
}
impl ValueAsI64 for i32 {
    fn as_i64_value(&self) -> i64 {
        i64::from(*self)
    }
}
impl ValueAsI64 for u64 {
    fn as_i64_value(&self) -> i64 {
        i64::try_from(*self).unwrap_or(i64::MAX)
    }
}
impl ValueAsI64 for String {
    fn as_i64_value(&self) -> i64 {
        self.parse().unwrap_or(0)
    }
}
impl ValueAsI64 for serde_json::Value {
    fn as_i64_value(&self) -> i64 {
        self.as_i64()
            .or_else(|| self.as_u64().map(|u| i64::try_from(u).unwrap_or(i64::MAX)))
            .or_else(|| self.as_f64().map(|f| f as i64))
            .or_else(|| self.as_str().and_then(|s| s.parse().ok()))
            .unwrap_or(0)
    }
}

impl ValueAsI64 for &str {
    fn as_i64_value(&self) -> i64 {
        self.parse().unwrap_or(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_max_timestamp_and_ontime_firing() {
        // Janela [0, 1000): max_timestamp = 999
        let mut op = TumblingWindow::new(1000, AggregateFn::Count).with_lateness(500, 0);
        let _ = op.on_record_no_auto_wm(&Record::new("k", 1i64, 500, Offset::new(0, 0)));

        assert_eq!(op.max_timestamp(0), 999);
        assert_eq!(op.window_end(0), 1000);

        // Watermark 998: ainda não atinge max_timestamp (999) -> não dispara
        assert!(op.on_watermark(998).is_empty());
        assert_eq!(op.open_windows(), 1);
        assert_eq!(op.retained_windows(), 0);

        // Watermark 999: atinge max_timestamp -> dispara on-time
        let fired = op.on_watermark(999);
        assert_eq!(fired.len(), 1);
        assert_eq!(fired[0].window_start, 0);
        assert_eq!(fired[0].window_end, 1000);
        assert_eq!(fired[0].aggregate, 1);
        assert_eq!(op.open_windows(), 0);
        assert_eq!(op.retained_windows(), 1);

        // Watermark 1498: dentro da lateness (999 + 500 = 1499), late record re-emite
        let re = op.on_record_no_auto_wm(&Record::new("k", 1i64, 800, Offset::new(0, 1)));
        assert_eq!(re.len(), 1);
        assert_eq!(re[0].aggregate, 2);
        assert_eq!(op.late_firings, 1);

        // Watermark 1499: atinge max_timestamp + allowed_lateness -> purga estado
        assert!(op.on_watermark(1499).is_empty());
        assert_eq!(op.state_size(), 0);
    }

    #[test]
    fn tumbling_count_two_windows() {
        // Sem auto-WM: todos entram; close_all no EOF.
        let mut op = TumblingWindow::new(1000, AggregateFn::Count);
        for r in [
            Record::new("a", 1i64, 500, Offset::new(0, 0)),
            Record::new("a", 1i64, 800, Offset::new(0, 1)),
            Record::new("b", 1i64, 100, Offset::new(0, 2)),
            Record::new("a", 1i64, 1500, Offset::new(0, 3)),
        ] {
            let _ = op.on_record_no_auto_wm(&r);
        }
        let out = op.close_all_sorted();
        assert_eq!(out.len(), 3);
        assert_eq!(
            out.iter()
                .find(|w| w.key == "a" && w.window_start == 0)
                .unwrap()
                .aggregate,
            2
        );
        assert_eq!(
            out.iter()
                .find(|w| w.key == "b" && w.window_start == 0)
                .unwrap()
                .aggregate,
            1
        );
    }

    #[test]
    fn watermark_closes() {
        let mut op = TumblingWindow::new(1000, AggregateFn::Count).with_lateness(0, 0);
        let r = Record::new("k", 1i64, 100, Offset::new(0, 0));
        assert!(op.on_record_no_auto_wm(&r).is_empty());
        let closed = op.on_watermark(1000);
        assert_eq!(closed.len(), 1);
        assert_eq!(closed[0].aggregate, 1);
    }

    #[test]
    fn tumbling_sum() {
        let mut op = TumblingWindow::new(1000, AggregateFn::Sum);
        for (i, (k, v, t)) in [("x", 10i64, 10), ("x", 5, 20), ("y", 3, 10)]
            .iter()
            .enumerate()
        {
            let r = Record::new((*k).to_string(), *v, *t, Offset::new(0, i as u64));
            let _ = op.on_record(&r);
        }
        let out = op.close_all_sorted();
        assert_eq!(out.iter().find(|w| w.key == "x").unwrap().aggregate, 15);
    }

    fn run(agg: AggregateFn, vals: &[i64]) -> i64 {
        let mut op = TumblingWindow::new(1000, agg);
        for (i, v) in vals.iter().enumerate() {
            let _ = op.on_record_no_auto_wm(&Record::new("k", *v, 10, Offset::new(0, i as u64)));
        }
        op.close_all()[0].aggregate
    }

    #[test]
    fn tumbling_min_max_avg() {
        assert_eq!(run(AggregateFn::Min, &[5, -3, 9]), -3);
        assert_eq!(run(AggregateFn::Max, &[5, -3, 9]), 9);
        assert_eq!(run(AggregateFn::Avg, &[1, 2, 4]), 2);
        assert_eq!(run(AggregateFn::Count, &[1, 2, 4]), 3);
    }

    #[test]
    fn late_update_refires_within_lateness() {
        let mut op = TumblingWindow::new(1000, AggregateFn::Sum).with_lateness(500, 0);
        assert!(op
            .on_record_no_auto_wm(&Record::new("k", 2i64, 100, Offset::new(0, 0)))
            .is_empty());
        let fired = op.on_watermark(1000);
        assert_eq!(fired.len(), 1);
        assert_eq!(fired[0].aggregate, 2);
        assert_eq!(op.open_windows(), 0);
        assert_eq!(op.retained_windows(), 1);
        // Late (900 < WM 1000) mas dentro de lateness: re-fire com 2+5.
        let re = op.on_record_no_auto_wm(&Record::new("k", 5i64, 900, Offset::new(0, 1)));
        assert_eq!(re.len(), 1);
        assert_eq!((re[0].window_start, re[0].aggregate), (0, 7));
        assert_eq!(re[0].max_offset, Offset::new(0, 1));
        assert_eq!(op.late_firings, 1);
        // Segundo late update acumula.
        let re = op.on_record_no_auto_wm(&Record::new("k", 1i64, 600, Offset::new(0, 2)));
        assert_eq!(re[0].aggregate, 8);
        // WM >= max_timestamp + lateness (999 + 500 = 1499) purga sem nova emissão.
        assert!(op.on_watermark(1500).is_empty());
        assert_eq!(op.state_size(), 0);
        // Depois do purge, late para a janela é descartado (não reabre).
        assert!(op
            .on_record_no_auto_wm(&Record::new("k", 9i64, 999, Offset::new(0, 3)))
            .is_empty());
        assert_eq!(op.state_size(), 0);
        assert_eq!(op.watermark.late_dropped, 1);
        assert!(op.close_all().is_empty());
    }

    #[test]
    fn refire_with_auto_watermark_and_keyed_isolation() {
        let mut op = TumblingWindow::new(1000, AggregateFn::Count).with_lateness(1000, 0);
        let mut out = Vec::new();
        for (i, (k, t)) in [("a", 100i64), ("b", 200), ("a", 1500), ("b", 800)]
            .iter()
            .enumerate()
        {
            out.extend(op.on_record(&Record::new(*k, 1i64, *t, Offset::new(0, i as u64))));
        }
        // t=1500 → WM 1500 dispara [0,1000) para a(1) e b(1); b@800 re-fire b=2.
        let a0: Vec<_> = out
            .iter()
            .filter(|w| w.key == "a" && w.window_start == 0)
            .collect();
        let b0: Vec<_> = out
            .iter()
            .filter(|w| w.key == "b" && w.window_start == 0)
            .collect();
        assert_eq!(a0.len(), 1);
        assert_eq!(
            b0.iter().map(|w| w.aggregate).collect::<Vec<_>>(),
            vec![1, 2]
        );
        // close_all emite só a janela [1000,2000) de a (não re-emite as retidas).
        let rest = op.close_all();
        assert_eq!(rest.len(), 1);
        assert_eq!((rest[0].key, rest[0].window_start), ("a", 1000));
    }

    #[test]
    fn zero_lateness_keeps_classic_fire_and_clear() {
        let mut op = TumblingWindow::new(1000, AggregateFn::Count).with_lateness(0, 0);
        let _ = op.on_record_no_auto_wm(&Record::new("k", 1i64, 10, Offset::new(0, 0)));
        assert_eq!(op.on_watermark(1000).len(), 1);
        assert_eq!(op.state_size(), 0);
        assert!(op
            .on_record_no_auto_wm(&Record::new("k", 1i64, 20, Offset::new(0, 1)))
            .is_empty());
        assert_eq!(op.state_size(), 0);
    }

    #[test]
    fn negative_timestamps_floor_to_previous_window() {
        let op = TumblingWindow::<&str>::new(1000, AggregateFn::Count);
        assert_eq!(op.window_start(-1), -1000);
        assert_eq!(op.window_start(-1000), -1000);
        assert_eq!(op.window_start(-1001), -2000);
        assert_eq!(op.window_start(0), 0);
        assert_eq!(op.window_start(999), 0);
        // Extremos não geram panic: o início da janela satura em i64::MIN
        // (o produto exato -9223372036854776000 não cabe em i64).
        assert_eq!(
            op.window_start(i64::MIN),
            i64::MIN.div_euclid(1000).saturating_mul(1000)
        );
        assert_eq!(op.max_timestamp(op.window_start(i64::MAX)), i64::MAX);
    }

    #[test]
    fn negative_event_times_are_isolated_from_window_zero() {
        let mut op = TumblingWindow::new(1000, AggregateFn::Sum);
        for (i, t) in [-1i64, -999, 0, 5].iter().enumerate() {
            let _ = op.on_record_no_auto_wm(&Record::new("k", 1i64, *t, Offset::new(0, i as u64)));
        }
        let out = op.close_all_sorted();
        assert_eq!(
            out.iter()
                .map(|w| (w.window_start, w.window_end, w.aggregate))
                .collect::<Vec<_>>(),
            vec![(-1000, 0, 2), (0, 1000, 2)]
        );
    }

    #[test]
    fn negative_lateness_is_clamped_and_never_purges_before_firing() {
        // Regressão: com L = -500 a janela era purgada em WM >= 499, antes do disparo em 999.
        let mut op = TumblingWindow::new(1000, AggregateFn::Count).with_lateness(-500, -10);
        assert_eq!(op.allowed_lateness(), 0);
        assert_eq!(op.out_of_orderness, 0);
        let _ = op.on_record_no_auto_wm(&Record::new("k", 1i64, 100, Offset::new(0, 0)));
        assert!(op.on_watermark(600).is_empty());
        assert_eq!(
            op.state_size(),
            1,
            "janela não pode ser purgada antes de disparar"
        );
        let fired = op.on_watermark(999);
        assert_eq!(fired.len(), 1);
        assert_eq!(fired[0].aggregate, 1);
    }

    #[test]
    fn late_record_for_overdue_unfired_window_fires_immediately() {
        let mut op = TumblingWindow::new(1000, AggregateFn::Sum).with_lateness(500, 0);
        // WM passa de max_timestamp(999) sem nenhum estado para [0, 1000).
        assert!(op.on_watermark(1200).is_empty());
        // 900 >= 1200 - 500: atrasado mas aceito → dispara já (sem esperar outro WM).
        let first = op.on_record_no_auto_wm(&Record::new("k", 4i64, 900, Offset::new(0, 0)));
        assert_eq!(first.len(), 1);
        assert_eq!((first[0].window_start, first[0].aggregate), (0, 4));
        assert_eq!(op.late_firings, 0, "primeiro disparo não é re-emissão");
        assert_eq!(op.watermark.late_accepted, 1);
        // Novo atrasado: agora é late firing (re-emissão atualizada).
        let re = op.on_record_no_auto_wm(&Record::new("k", 1i64, 950, Offset::new(0, 1)));
        assert_eq!(re[0].aggregate, 5);
        assert_eq!(op.late_firings, 1);
        // Purga sem emissão duplicada; close_all não re-emite.
        assert!(op.on_watermark(1499).is_empty());
        assert!(op.close_all().is_empty());
    }

    #[test]
    fn dropped_after_purge_moves_counter_from_accepted_to_dropped() {
        let mut op = TumblingWindow::new(1000, AggregateFn::Count).with_lateness(500, 0);
        let _ = op.on_record_no_auto_wm(&Record::new("k", 1i64, 100, Offset::new(0, 0)));
        assert_eq!(op.on_watermark(1499).len(), 1); // dispara e purga
                                                    // 999 >= 1499 - 500 (aceito pelo tracker), mas a janela já foi purgada.
        assert!(op
            .on_record_no_auto_wm(&Record::new("k", 1i64, 999, Offset::new(0, 1)))
            .is_empty());
        assert_eq!(op.watermark.late_accepted, 0);
        assert_eq!(op.watermark.late_dropped, 1);
        assert_eq!(op.state_size(), 0);
    }

    #[test]
    fn future_outlier_does_not_poison_auto_watermark() {
        let mut op = TumblingWindow::new(1000, AggregateFn::Count)
            .with_max_future_skew(60_000)
            .with_lateness(0, 0);
        assert!(op
            .on_record(&Record::new("k", 1i64, 100, Offset::new(0, 0)))
            .is_empty());
        // Outlier ≈ i64::MAX: rejeitado; WM continua em 100.
        assert!(op
            .on_record(&Record::new("k", 1i64, i64::MAX - 5, Offset::new(0, 1)))
            .is_empty());
        assert_eq!(op.watermark.current(), Some(100));
        assert_eq!(op.watermark.future_rejected, 1);
        // O stream normal continua sendo processado (antes: tudo virava Drop).
        let fired = op.on_record(&Record::new("k", 1i64, 1500, Offset::new(0, 2)));
        assert_eq!(fired.len(), 1);
        assert_eq!((fired[0].window_start, fired[0].aggregate), (0, 1));
        assert_eq!(op.watermark.late_dropped, 0);
        // O offset do outlier ainda é coberto pelo commit.
        assert_eq!(op.seen_offsets(), &[Offset::new(0, 2)]);
    }

    #[test]
    fn max_open_windows_bounds_state_without_watermarks() {
        let mut op = TumblingWindow::new(10, AggregateFn::Count).with_max_open_windows(2);
        for (i, t) in [0i64, 15, 25, 5].iter().enumerate() {
            let _ = op.on_record_no_auto_wm(&Record::new("k", 1i64, *t, Offset::new(0, i as u64)));
        }
        // [0,10) e [10,20) abertas; 25 abriria [20,30) → rejeitado; 5 cai em [0,10).
        assert_eq!(op.state_size(), 2);
        assert_eq!(op.rejected_state_full, 1);
        let out = op.close_all_sorted();
        assert_eq!(
            out.iter()
                .map(|w| (w.window_start, w.aggregate))
                .collect::<Vec<_>>(),
            vec![(0, 2), (10, 1)]
        );
    }

    #[test]
    fn seen_offsets_are_compacted_per_partition() {
        let mut op = TumblingWindow::new(1000, AggregateFn::Count);
        for (p, o) in [(0u32, 5u64), (1, 2), (0, 3), (0, 9), (1, 1)] {
            let _ = op.on_record_no_auto_wm(&Record::new("k", 1i64, 10, Offset::new(p, o)));
        }
        assert_eq!(op.seen_offsets(), &[Offset::new(0, 9), Offset::new(1, 2)]);
        let m = op.max_offsets_by_partition();
        assert_eq!((m[&0], m[&1]), (9, 2));
    }

    #[test]
    fn u64_values_saturate_instead_of_wrapping() {
        assert_eq!(u64::MAX.as_i64_value(), i64::MAX);
        assert_eq!(7u64.as_i64_value(), 7);
        assert_eq!("x".as_i64_value(), 0);
    }

    #[test]
    fn acc_merge() {
        let mut a = WindowAcc::default();
        a.add(3, Offset::new(0, 1));
        let mut b = WindowAcc::default();
        b.add(-1, Offset::new(0, 5));
        b.add(10, Offset::new(0, 2));
        a.merge(&b);
        assert_eq!((a.count, a.sum, a.min, a.max), (3, 12, Some(-1), Some(10)));
        assert_eq!(a.max_offset, Some(Offset::new(0, 5)));
        assert_eq!(a.result_value(AggregateFn::Avg), 4);
    }
}
