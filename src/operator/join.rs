//! Interval join keyed (event-time), didático no estilo Flink `IntervalJoin`.
//!
//! Para cada par (l, r) com a MESMA key, emite um `JoinedPair` quando
//! `r.event_time ∈ [l.event_time + lower_bound, l.event_time + upper_bound]`.
//! Emissão é eager (no momento em que o segundo lado chega), como no Flink.
//! O watermark (compartilhado pelos dois inputs) é o **mínimo** dos watermarks
//! de cada lado, como num operador de duas entradas do Flink: cada lado gera o
//! seu (`max(event_time) - out_of_orderness`) e o watermark combinado só avança
//! quando os dois lados já viram dados (um lado vazio segura o progresso; use
//! `on_watermark` para avançar explicitamente). Ele serve para:
//! - classificar registros atrasados (Drop/LateButAccepted via `WatermarkTracker`);
//! - limpar buffers que não podem mais casar com nada.
//!
//! # Limites de estado (memória)
//! Cada buffer por chave é mantido **ordenado por `event_time`** (`VecDeque`):
//! a busca de pares usa busca binária no intervalo `[t+lower, t+upper]` e a
//! limpeza remove apenas um prefixo, sem varrer elementos vivos.
//! - A cada registro, só os buffers da própria chave são podados; a varredura
//!   de todas as chaves ocorre em `on_watermark` e, no máximo, a cada
//!   [`SWEEP_EVERY`] registros quando o watermark avançou (custo amortizado).
//! - Se o watermark não avançar, os buffers cresceriam sem limite: use
//!   [`IntervalJoin::with_max_buffer_per_key`] para limitar cada lado de cada
//!   chave; ao exceder, o elemento **mais antigo** (menor `event_time`) é
//!   descartado e contado em [`IntervalJoin::evicted`]. Os pares dele que já
//!   foram emitidos permanecem válidos (emissão eager); pares futuros com ele
//!   são perdidos — por isso o limite é opcional e explícito.
//!
//! Não é portável para savepoints do Flink; o estado é só in-memory.

use crate::types::{Offset, Record};
use crate::watermark::{EventTimeliness, WatermarkTracker};
use std::collections::{HashMap, VecDeque};
use std::hash::Hash;

/// Intervalo (em registros) entre varreduras completas de buffers expirados.
pub const SWEEP_EVERY: u64 = 256;

/// Resultado do join: um par left×right com a mesma key.
#[derive(Debug, Clone, PartialEq)]
pub struct JoinedPair<K, L, R> {
    pub key: K,
    pub left: L,
    pub right: R,
    pub left_time: i64,
    pub right_time: i64,
    /// Timestamp do resultado = max(left_time, right_time) (semântica Flink).
    pub event_time: i64,
}

#[derive(Debug, Clone)]
struct Buffered<V> {
    value: V,
    event_time: i64,
}

/// Buffer por chave, ordenado por `event_time` (estável: empates por chegada).
type SortedBuf<V> = VecDeque<Buffered<V>>;

/// Insere mantendo a ordem; aplica o limite descartando o mais antigo.
/// Retorna `true` se houve descarte.
fn insert_sorted<V>(buf: &mut SortedBuf<V>, item: Buffered<V>, cap: Option<usize>) -> bool {
    let idx = buf.partition_point(|b| b.event_time <= item.event_time);
    buf.insert(idx, item);
    match cap {
        Some(c) if buf.len() > c => buf.pop_front().is_some(),
        _ => false,
    }
}

/// Índices `[start, end)` dos elementos com `event_time ∈ [lo, hi]`.
fn range_of<V>(buf: &SortedBuf<V>, lo: i64, hi: i64) -> std::ops::Range<usize> {
    let start = buf.partition_point(|b| b.event_time < lo);
    let end = buf.partition_point(|b| b.event_time <= hi);
    start..end.max(start)
}

/// Remove o prefixo com `expired(event_time)`; os buffers estão ordenados.
fn prune_prefix<V>(buf: &mut SortedBuf<V>, expired: impl Fn(i64) -> bool) {
    let n = buf.partition_point(|b| expired(b.event_time));
    buf.drain(..n);
}

fn pair<K: Clone, L: Clone, R: Clone>(
    k: &K,
    l: &L,
    lt: i64,
    r: &R,
    rt: i64,
) -> JoinedPair<K, L, R> {
    JoinedPair {
        key: k.clone(),
        left: l.clone(),
        right: r.clone(),
        left_time: lt,
        right_time: rt,
        event_time: lt.max(rt),
    }
}

/// Interval join keyed entre dois streams com a mesma key `K`.
pub struct IntervalJoin<K, L, R> {
    pub lower_bound: i64,
    pub upper_bound: i64,
    left: HashMap<K, SortedBuf<L>>,
    right: HashMap<K, SortedBuf<R>>,
    pub watermark: WatermarkTracker,
    pub out_of_orderness: i64,
    allowed_lateness: i64,
    /// Watermark gerado por cada lado (`max(event_time) - out_of_orderness`).
    left_wm: Option<i64>,
    right_wm: Option<i64>,
    /// Limite opcional de elementos por lado e por chave.
    max_buffer_per_key: Option<usize>,
    evicted: u64,
    /// `min_accepted` da última varredura completa.
    last_sweep_min: Option<i64>,
    records_since_sweep: u64,
    seen_offsets: Vec<Offset>,
}

impl<K, L, R> IntervalJoin<K, L, R>
where
    K: Eq + Hash + Clone,
    L: Clone,
    R: Clone,
{
    /// Cria o join com o intervalo relativo `[lower_bound, upper_bound]`.
    ///
    /// # Panics
    /// Se `lower_bound > upper_bound`.
    pub fn new(lower_bound: i64, upper_bound: i64) -> Self {
        assert!(lower_bound <= upper_bound, "lower_bound <= upper_bound");
        Self {
            lower_bound,
            upper_bound,
            left: HashMap::new(),
            right: HashMap::new(),
            watermark: WatermarkTracker::new(0),
            out_of_orderness: 0,
            allowed_lateness: 0,
            left_wm: None,
            right_wm: None,
            max_buffer_per_key: None,
            evicted: 0,
            last_sweep_min: None,
            records_since_sweep: 0,
            seen_offsets: Vec::new(),
        }
    }

    /// Configura `allowed_lateness` e o atraso do watermark gerado por lado.
    pub fn with_lateness(mut self, allowed_lateness: i64, out_of_orderness: i64) -> Self {
        let allowed_lateness = allowed_lateness.max(0);
        self.watermark = WatermarkTracker::new(allowed_lateness);
        self.allowed_lateness = allowed_lateness;
        self.out_of_orderness = out_of_orderness.max(0);
        self
    }

    /// Limita cada lado de cada chave a `max` elementos (descarta o mais antigo).
    ///
    /// # Panics
    /// Se `max == 0`.
    pub fn with_max_buffer_per_key(mut self, max: usize) -> Self {
        assert!(max > 0, "max_buffer_per_key must be > 0");
        self.max_buffer_per_key = Some(max);
        self
    }

    /// Elementos descartados pelo limite de buffer.
    pub fn evicted(&self) -> u64 {
        self.evicted
    }

    /// Observa um event_time de um lado e avança o watermark combinado para
    /// `min(wm_esquerda, wm_direita)` quando ambos existem.
    fn observe(&mut self, is_left: bool, event_time: i64) {
        let candidate = event_time.saturating_sub(self.out_of_orderness.max(0));
        let side = if is_left {
            &mut self.left_wm
        } else {
            &mut self.right_wm
        };
        *side = Some(side.map_or(candidate, |w| w.max(candidate)));
        if let (Some(l), Some(r)) = (self.left_wm, self.right_wm) {
            self.watermark.advance(l.min(r));
        }
    }

    /// Ingest de um registro do lado esquerdo; retorna pares novos.
    pub fn on_left(&mut self, record: &Record<K, L>) -> Vec<JoinedPair<K, L, R>> {
        self.seen_offsets.push(record.offset);
        self.observe(true, record.event_time);
        if self.watermark.classify(record) == EventTimeliness::Drop {
            return Vec::new();
        }
        let lt = record.event_time;
        let mut out = Vec::new();
        if let Some(rs) = self.right.get(&record.key) {
            let lo = lt.saturating_add(self.lower_bound);
            let hi = lt.saturating_add(self.upper_bound);
            for r in rs.range(range_of(rs, lo, hi)) {
                out.push(pair(&record.key, &record.value, lt, &r.value, r.event_time));
            }
        }
        let item = Buffered {
            value: record.value.clone(),
            event_time: lt,
        };
        let buf = self.left.entry(record.key.clone()).or_default();
        if insert_sorted(buf, item, self.max_buffer_per_key) {
            self.evicted += 1;
        }
        self.after_record(&record.key);
        out
    }

    /// Ingest de um registro do lado direito; retorna pares novos.
    pub fn on_right(&mut self, record: &Record<K, R>) -> Vec<JoinedPair<K, L, R>> {
        self.seen_offsets.push(record.offset);
        self.observe(false, record.event_time);
        if self.watermark.classify(record) == EventTimeliness::Drop {
            return Vec::new();
        }
        let rt = record.event_time;
        let mut out = Vec::new();
        if let Some(ls) = self.left.get(&record.key) {
            // left em lt casa se rt ∈ [lt+lower, lt+upper] ⇔ lt ∈ [rt-upper, rt-lower].
            let lo = rt.saturating_sub(self.upper_bound);
            let hi = rt.saturating_sub(self.lower_bound);
            for l in ls.range(range_of(ls, lo, hi)) {
                out.push(pair(&record.key, &l.value, l.event_time, &record.value, rt));
            }
        }
        let item = Buffered {
            value: record.value.clone(),
            event_time: rt,
        };
        let buf = self.right.entry(record.key.clone()).or_default();
        if insert_sorted(buf, item, self.max_buffer_per_key) {
            self.evicted += 1;
        }
        self.after_record(&record.key);
        out
    }

    /// Avança o watermark e limpa todos os buffers expirados (não emite: join é eager).
    pub fn on_watermark(&mut self, wm: i64) {
        self.watermark.advance(wm);
        self.sweep();
    }

    /// Menor event_time ainda aceito (registros abaixo disso são Drop).
    fn min_accepted(&self) -> Option<i64> {
        self.watermark
            .current()
            .map(|w| w.saturating_sub(self.allowed_lateness))
    }

    /// Poda barata da chave tocada + varredura completa amortizada.
    fn after_record(&mut self, key: &K) {
        let Some(min) = self.min_accepted() else {
            return;
        };
        let (lo, up) = (self.lower_bound, self.upper_bound);
        if let Some(buf) = self.left.get_mut(key) {
            prune_prefix(buf, |t| t.saturating_add(up) < min);
            if buf.is_empty() {
                self.left.remove(key);
            }
        }
        if let Some(buf) = self.right.get_mut(key) {
            prune_prefix(buf, |t| t.saturating_sub(lo) < min);
            if buf.is_empty() {
                self.right.remove(key);
            }
        }
        self.records_since_sweep += 1;
        if self.records_since_sweep >= SWEEP_EVERY {
            self.sweep();
        }
    }

    /// Left em `lt` só casa com right em `[lt+lower, lt+upper]`; se
    /// `lt + upper < min_accepted`, nenhum right futuro pode casar.
    /// Simetricamente, right em `rt` só casa com left em `[rt-upper, rt-lower]`.
    /// Só varre quando `min_accepted` mudou desde a última varredura.
    fn sweep(&mut self) {
        self.records_since_sweep = 0;
        let Some(min) = self.min_accepted() else {
            return;
        };
        if self.last_sweep_min == Some(min) {
            return;
        }
        self.last_sweep_min = Some(min);
        let (lo, up) = (self.lower_bound, self.upper_bound);
        self.left.retain(|_, v| {
            prune_prefix(v, |t| t.saturating_add(up) < min);
            !v.is_empty()
        });
        self.right.retain(|_, v| {
            prune_prefix(v, |t| t.saturating_sub(lo) < min);
            !v.is_empty()
        });
    }

    /// Quantidade de elementos bufferizados (left, right).
    pub fn buffered(&self) -> (usize, usize) {
        (
            self.left.values().map(VecDeque::len).sum(),
            self.right.values().map(VecDeque::len).sum(),
        )
    }

    /// Offsets de entrada processados (inclusive descartados).
    pub fn seen_offsets(&self) -> &[Offset] {
        &self.seen_offsets
    }

    /// Captura um snapshot serializável dos buffers e watermarks do `IntervalJoin`.
    pub fn capture_snapshot(&self) -> IntervalJoinSnapshot<K, L, R>
    where
        K: Ord,
    {
        let mut left_keys: Vec<&K> = self.left.keys().collect();
        left_keys.sort();
        let left = left_keys
            .into_iter()
            .map(|k| {
                let items = self.left[k]
                    .iter()
                    .map(|b| IntervalJoinBufferedSnapshot {
                        value: b.value.clone(),
                        event_time: b.event_time,
                    })
                    .collect();
                (k.clone(), items)
            })
            .collect();

        let mut right_keys: Vec<&K> = self.right.keys().collect();
        right_keys.sort();
        let right = right_keys
            .into_iter()
            .map(|k| {
                let items = self.right[k]
                    .iter()
                    .map(|b| IntervalJoinBufferedSnapshot {
                        value: b.value.clone(),
                        event_time: b.event_time,
                    })
                    .collect();
                (k.clone(), items)
            })
            .collect();

        IntervalJoinSnapshot {
            lower_bound: self.lower_bound,
            upper_bound: self.upper_bound,
            watermark: self.watermark.current(),
            left_wm: self.left_wm,
            right_wm: self.right_wm,
            left,
            right,
        }
    }

    /// Restaura os buffers e watermarks do `IntervalJoin` a partir de um snapshot.
    pub fn restore_snapshot(
        &mut self,
        snapshot: &IntervalJoinSnapshot<K, L, R>,
    ) -> crate::error::Result<()> {
        if snapshot.lower_bound != self.lower_bound || snapshot.upper_bound != self.upper_bound {
            return Err(crate::error::StreamError::Checkpoint(format!(
                "interval join snapshot incompatível: esperado [{}, {}], obtido [{}, {}]",
                self.lower_bound, self.upper_bound, snapshot.lower_bound, snapshot.upper_bound
            )));
        }
        self.left.clear();
        for (k, items) in &snapshot.left {
            let mut buf = VecDeque::with_capacity(items.len());
            for item in items {
                insert_sorted(
                    &mut buf,
                    Buffered {
                        value: item.value.clone(),
                        event_time: item.event_time,
                    },
                    self.max_buffer_per_key,
                );
            }
            if !buf.is_empty() {
                self.left.insert(k.clone(), buf);
            }
        }
        self.right.clear();
        for (k, items) in &snapshot.right {
            let mut buf = VecDeque::with_capacity(items.len());
            for item in items {
                insert_sorted(
                    &mut buf,
                    Buffered {
                        value: item.value.clone(),
                        event_time: item.event_time,
                    },
                    self.max_buffer_per_key,
                );
            }
            if !buf.is_empty() {
                self.right.insert(k.clone(), buf);
            }
        }
        self.watermark = WatermarkTracker::new(self.allowed_lateness);
        if let Some(wm) = snapshot.watermark {
            self.watermark.advance(wm);
        }
        self.left_wm = snapshot.left_wm;
        self.right_wm = snapshot.right_wm;
        self.last_sweep_min = None;
        self.records_since_sweep = 0;
        Ok(())
    }
}

/// Elemento bufferizado serializável de [`IntervalJoin`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct IntervalJoinBufferedSnapshot<V> {
    pub value: V,
    pub event_time: i64,
}

/// Snapshot serializável completo do estado de [`IntervalJoin`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct IntervalJoinSnapshot<K, L, R> {
    pub lower_bound: i64,
    pub upper_bound: i64,
    pub watermark: Option<i64>,
    pub left_wm: Option<i64>,
    pub right_wm: Option<i64>,
    pub left: Vec<(K, Vec<IntervalJoinBufferedSnapshot<L>>)>,
    pub right: Vec<(K, Vec<IntervalJoinBufferedSnapshot<R>>)>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rec<V>(k: &'static str, v: V, t: i64) -> Record<&'static str, V> {
        Record::new(k, v, t, Offset::new(0, t.unsigned_abs()))
    }

    #[test]
    fn inner_pairs_within_bounds() {
        let mut j: IntervalJoin<&str, i32, &str> = IntervalJoin::new(-10, 10);
        assert!(j.on_left(&rec("a", 1, 100)).is_empty());
        let out = j.on_right(&rec("a", "x", 105));
        assert_eq!(out.len(), 1);
        assert_eq!(
            (out[0].left, out[0].right, out[0].event_time),
            (1, "x", 105)
        );
        assert!(j.on_right(&rec("a", "far", 200)).is_empty());
    }

    #[test]
    fn keyed_isolation() {
        let mut j: IntervalJoin<&str, i32, i32> = IntervalJoin::new(0, 100);
        j.on_left(&rec("a", 1, 10));
        assert!(j.on_right(&rec("b", 2, 20)).is_empty());
        assert_eq!(j.on_right(&rec("a", 3, 20)).len(), 1);
    }

    #[test]
    fn empty_side_no_panic() {
        let mut j: IntervalJoin<&str, i32, i32> = IntervalJoin::new(0, 5);
        j.on_watermark(1_000);
        assert!(j.on_left(&rec("a", 1, 2_000)).is_empty());
        assert_eq!(j.buffered(), (1, 0));
    }

    #[test]
    fn watermark_cleans_and_drops_late() {
        let mut j: IntervalJoin<&str, i32, i32> = IntervalJoin::new(0, 10);
        j.on_left(&rec("a", 1, 100));
        j.on_watermark(111);
        assert_eq!(j.buffered(), (0, 0));
        // Late right (t < wm) é Drop.
        assert!(j.on_right(&rec("a", 2, 105)).is_empty());
        assert_eq!(j.watermark.late_dropped, 1);
    }

    #[test]
    fn watermark_is_min_of_both_sides() {
        let mut j: IntervalJoin<&str, i32, i32> = IntervalJoin::new(-50, 50);
        // Lado esquerdo adiantado não torna o direito atrasado.
        j.on_left(&rec("a", 1, 1_000));
        assert_eq!(j.watermark.current(), None);
        assert_eq!(j.on_right(&rec("a", 2, 990)).len(), 1);
        assert_eq!(j.watermark.current(), Some(990));
        assert_eq!(j.on_right(&rec("a", 3, 995)).len(), 1);
        assert_eq!(j.watermark.late_dropped, 0);
    }

    #[test]
    fn negative_timestamps_join() {
        let mut j: IntervalJoin<&str, i32, i32> = IntervalJoin::new(-10, 0);
        j.on_left(&rec("a", 1, -100));
        let out = j.on_right(&rec("a", 2, -105));
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].event_time, -100);
        assert!(j.on_right(&rec("a", 3, -95)).is_empty());
    }

    #[test]
    fn max_buffer_evicts_oldest_without_watermark() {
        let mut j: IntervalJoin<&str, i32, i32> =
            IntervalJoin::new(-1_000, 1_000).with_max_buffer_per_key(2);
        for (i, t) in [30, 10, 20].into_iter().enumerate() {
            j.on_left(&rec("a", i as i32, t));
        }
        // Sem lado direito o watermark não avança; o limite segura o buffer.
        assert_eq!(j.watermark.current(), None);
        assert_eq!(j.buffered(), (2, 0));
        assert_eq!(j.evicted(), 1);
        // O mais antigo (t=10, valor 1) saiu: o right casa só com t=20 e t=30.
        let mut lefts: Vec<i32> = j
            .on_right(&rec("a", 9, 25))
            .iter()
            .map(|p| p.left)
            .collect();
        lefts.sort_unstable();
        assert_eq!(lefts, vec![0, 2]);
    }

    #[test]
    fn many_to_many_sorted_buffers() {
        let mut j: IntervalJoin<&str, i32, i32> = IntervalJoin::new(0, 10);
        j.on_right(&rec("a", 100, 15));
        j.on_right(&rec("a", 101, 8));
        // left 5 casa com right em [5, 15]: ambos.
        assert_eq!(j.on_left(&rec("a", 1, 5)).len(), 2);
        // left 6 → [6, 16]: ambos também.
        assert_eq!(j.on_left(&rec("a", 2, 6)).len(), 2);
    }

    #[test]
    fn lateness_keeps_buffers() {
        let mut j: IntervalJoin<&str, i32, i32> = IntervalJoin::new(0, 10).with_lateness(20, 0);
        j.on_left(&rec("a", 1, 100));
        j.on_watermark(115);
        assert_eq!(j.on_right(&rec("a", 2, 105)).len(), 1);
        assert_eq!(j.watermark.late_accepted, 1);
    }

    #[test]
    fn negative_lateness_is_clamped() {
        let j: IntervalJoin<&str, i32, i32> = IntervalJoin::new(0, 10).with_lateness(-5, -2);
        assert_eq!(j.allowed_lateness, 0);
        assert_eq!(j.out_of_orderness, 0);
    }
}
