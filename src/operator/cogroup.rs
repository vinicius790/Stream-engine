//! Windowed CoGroup operator (event-time tumbling) no estilo Flink CoGroup.
//!
//! Agrupa elementos de dois streams (Left e Right) pela mesma chave `K` em
//! janelas tumbling de tempo de evento `[window_start, window_end)`.
//!
//! Emite quando o watermark atinge `window_end`:
//! - Grupos bilaterais (contendo elementos em Left e Right)
//! - Grupos unilaterais (contendo elementos apenas em Left ou apenas em Right)
//!
//! Uma janela disparada é **final**: registros que chegam depois para ela são
//! descartados (contados uma única vez em `late_dropped`). `allowed_lateness`
//! só admite registros atrasados (`event_time < watermark`) em janelas ainda
//! abertas. O registro de janelas disparadas é podado quando o watermark passa
//! de `window_end + allowed_lateness` (dali em diante a própria classificação
//! de atraso descarta), mantendo o estado limitado.
//!
//! Watermark automático (`out_of_orderness > 0`): cada lado gera o seu
//! (`max(event_time) - out_of_orderness`) e o combinado é o **mínimo** dos dois,
//! avançando só quando ambos já viram dados. `on_watermark` avança diretamente.
//!
//! Suporta timestamps negativos calculados com piso euclidiano correto (`div_euclid`).

use crate::types::{Offset, Record};
use crate::watermark::{EventTimeliness, WatermarkTracker};
use std::collections::{HashMap, HashSet};
use std::hash::Hash;

/// Resultado do co-agrupamento para uma chave e janela.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoGroupResult<K, L, R> {
    pub key: K,
    pub window_start: i64,
    pub window_end: i64,
    pub left: Vec<L>,
    pub right: Vec<R>,
}

impl<K, L, R> CoGroupResult<K, L, R> {
    pub fn new(key: K, window_start: i64, window_end: i64, left: Vec<L>, right: Vec<R>) -> Self {
        Self {
            key,
            window_start,
            window_end,
            left,
            right,
        }
    }

    /// Retorna `true` se ambos os lados possuem ao menos um elemento.
    pub fn is_bilateral(&self) -> bool {
        !self.left.is_empty() && !self.right.is_empty()
    }

    /// Retorna `true` se exatamente um dos lados possui elementos.
    pub fn is_unilateral(&self) -> bool {
        self.left.is_empty() ^ self.right.is_empty()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct WindowKey<K> {
    key: K,
    window_start: i64,
}

#[derive(Debug, Clone)]
struct CoGroupBucket<L, R> {
    left: Vec<L>,
    right: Vec<R>,
}

// Manual: `#[derive(Default)]` exigiria `L: Default + R: Default` sem necessidade.
impl<L, R> Default for CoGroupBucket<L, R> {
    fn default() -> Self {
        Self {
            left: Vec::new(),
            right: Vec::new(),
        }
    }
}

/// Operador de co-agrupamento por janela tumbling de tempo de evento.
pub struct WindowedCoGroup<K, L, R> {
    pub window_ms: i64,
    buckets: HashMap<WindowKey<K>, CoGroupBucket<L, R>>,
    fired_windows: HashSet<WindowKey<K>>,
    pub watermark: WatermarkTracker,
    pub out_of_orderness: i64,
    allowed_lateness: i64,
    /// Watermark gerado por lado quando `out_of_orderness > 0`.
    left_wm: Option<i64>,
    right_wm: Option<i64>,
    seen_offsets: Vec<Offset>,
}

impl<K, L, R> WindowedCoGroup<K, L, R>
where
    K: Eq + Hash + Clone,
    L: Clone,
    R: Clone,
{
    /// Cria um novo `WindowedCoGroup` com janelas de tamanho `window_ms`.
    pub fn new(window_ms: i64) -> Self {
        assert!(window_ms > 0, "window_ms must be positive");
        Self {
            window_ms,
            buckets: HashMap::new(),
            fired_windows: HashSet::new(),
            watermark: WatermarkTracker::new(0),
            out_of_orderness: 0,
            allowed_lateness: 0,
            left_wm: None,
            right_wm: None,
            seen_offsets: Vec::new(),
        }
    }

    /// Configura a tolerância a atrasos (`allowed_lateness`) e a defasagem (`out_of_orderness`).
    pub fn with_lateness(mut self, allowed_lateness: i64, out_of_orderness: i64) -> Self {
        let allowed_lateness = allowed_lateness.max(0);
        self.watermark = WatermarkTracker::new(allowed_lateness);
        self.out_of_orderness = out_of_orderness.max(0);
        self.allowed_lateness = allowed_lateness;
        self
    }

    /// Retorna a margem de atraso permitida configurada.
    pub fn allowed_lateness(&self) -> i64 {
        self.allowed_lateness
    }

    /// Início da janela para um dado timestamp de evento (piso euclidiano).
    #[inline]
    pub fn window_start(&self, event_time: i64) -> i64 {
        event_time.div_euclid(self.window_ms) * self.window_ms
    }

    /// Fim exclusivo da janela `[start, end)`.
    #[inline]
    pub fn window_end(&self, window_start: i64) -> i64 {
        window_start.saturating_add(self.window_ms)
    }

    /// Ingere um registro do lado esquerdo.
    pub fn on_left(&mut self, record: &Record<K, L>) -> Vec<CoGroupResult<K, L, R>> {
        let Some(wk) = self.admit(true, &record.key, record.event_time, record.offset) else {
            return Vec::new();
        };
        self.buckets
            .entry(wk)
            .or_default()
            .left
            .push(record.value.clone());
        self.emit_ready()
    }

    /// Ingere um registro do lado direito.
    pub fn on_right(&mut self, record: &Record<K, R>) -> Vec<CoGroupResult<K, L, R>> {
        let Some(wk) = self.admit(false, &record.key, record.event_time, record.offset) else {
            return Vec::new();
        };
        self.buckets
            .entry(wk)
            .or_default()
            .right
            .push(record.value.clone());
        self.emit_ready()
    }

    /// Admissão comum aos dois lados: observa o watermark do lado, descarta
    /// registros de janelas já disparadas (uma contagem) e classifica atraso.
    fn admit(
        &mut self,
        is_left: bool,
        key: &K,
        event_time: i64,
        offset: Offset,
    ) -> Option<WindowKey<K>> {
        self.seen_offsets.push(offset);
        if self.out_of_orderness > 0 {
            let candidate = event_time.saturating_sub(self.out_of_orderness);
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
        let wk = WindowKey {
            key: key.clone(),
            window_start: self.window_start(event_time),
        };
        // Janela final: conta só como drop (sem passar por `classify`, que
        // poderia contar o mesmo registro também como `late_accepted`).
        if self.fired_windows.contains(&wk) {
            self.watermark.late_dropped = self.watermark.late_dropped.saturating_add(1);
            return None;
        }
        if self.watermark.classify_timestamp(event_time) == EventTimeliness::Drop {
            return None;
        }
        Some(wk)
    }

    /// Avança o watermark e emite janelas cujo fim foi atingido (`window_end <= wm`).
    pub fn on_watermark(&mut self, wm: i64) -> Vec<CoGroupResult<K, L, R>> {
        self.watermark.advance(wm);
        self.emit_ready()
    }

    /// Emite janelas prontas de acordo com o watermark atual.
    fn emit_ready(&mut self) -> Vec<CoGroupResult<K, L, R>> {
        let Some(wm) = self.watermark.current() else {
            return Vec::new();
        };
        // Janelas com `window_end + allowed_lateness <= wm` já são cobertas pela
        // classificação (todo registro delas seria Drop): esquece-as.
        let (size, lateness) = (self.window_ms, self.allowed_lateness);
        self.fired_windows.retain(|wk| {
            wk.window_start
                .saturating_add(size)
                .saturating_add(lateness)
                > wm
        });

        let mut ready_keys: Vec<WindowKey<K>> = self
            .buckets
            .keys()
            .filter(|wk| self.window_end(wk.window_start) <= wm)
            .cloned()
            .collect();

        ready_keys.sort_by_key(|wk| wk.window_start);

        let mut out = Vec::new();
        for wk in ready_keys {
            if let Some(bucket) = self.buckets.remove(&wk) {
                let window_end = self.window_end(wk.window_start);
                self.fired_windows.insert(wk.clone());
                out.push(CoGroupResult {
                    key: wk.key,
                    window_start: wk.window_start,
                    window_end,
                    left: bucket.left,
                    right: bucket.right,
                });
            }
        }
        out
    }

    /// Fecha todas as janelas pendentes sem depender de watermark.
    pub fn close_all(&mut self) -> Vec<CoGroupResult<K, L, R>> {
        let mut entries: Vec<(WindowKey<K>, CoGroupBucket<L, R>)> = self.buckets.drain().collect();
        entries.sort_by_key(|(wk, _)| wk.window_start);

        let mut out = Vec::new();
        for (wk, bucket) in entries {
            let window_end = self.window_end(wk.window_start);
            self.fired_windows.insert(wk.clone());
            out.push(CoGroupResult {
                key: wk.key,
                window_start: wk.window_start,
                window_end,
                left: bucket.left,
                right: bucket.right,
            });
        }
        out
    }

    /// Quantidade de elementos bufferizados (left, right).
    pub fn buffered(&self) -> (usize, usize) {
        (
            self.buckets.values().map(|b| b.left.len()).sum(),
            self.buckets.values().map(|b| b.right.len()).sum(),
        )
    }

    /// Janelas disparadas ainda lembradas para descarte de atrasados.
    pub fn fired_windows(&self) -> usize {
        self.fired_windows.len()
    }

    /// Total de registros tardios descartados.
    pub fn late_dropped(&self) -> u64 {
        self.watermark.late_dropped
    }

    /// Offsets de entrada processados.
    pub fn seen_offsets(&self) -> &[Offset] {
        &self.seen_offsets
    }

    /// Captura um snapshot determinístico dos buckets abertos e watermarks.
    pub fn capture_snapshot(&self) -> CoGroupWindowSnapshot<K, L, R>
    where
        K: Ord,
    {
        let mut entries: Vec<CoGroupBucketSnapshot<K, L, R>> = self
            .buckets
            .iter()
            .map(|(wk, bucket)| CoGroupBucketSnapshot {
                key: wk.key.clone(),
                window_start: wk.window_start,
                left: bucket.left.clone(),
                right: bucket.right.clone(),
            })
            .collect();
        entries.sort_by(|a, b| a.window_start.cmp(&b.window_start).then_with(|| a.key.cmp(&b.key)));

        let mut fired: Vec<(K, i64)> = self
            .fired_windows
            .iter()
            .map(|wk| (wk.key.clone(), wk.window_start))
            .collect();
        fired.sort();

        CoGroupWindowSnapshot {
            window_ms: self.window_ms,
            watermark: self.watermark.current(),
            left_wm: self.left_wm,
            right_wm: self.right_wm,
            entries,
            fired,
        }
    }

    /// Restaura o estado do `WindowedCoGroup` a partir de um snapshot.
    pub fn restore_snapshot(
        &mut self,
        snapshot: &CoGroupWindowSnapshot<K, L, R>,
    ) -> crate::error::Result<()> {
        if snapshot.window_ms != self.window_ms {
            return Err(crate::error::StreamError::Checkpoint(format!(
                "cogroup snapshot incompatível: esperado window_ms={}, obtido {}",
                self.window_ms, snapshot.window_ms
            )));
        }
        self.buckets.clear();
        for e in &snapshot.entries {
            self.buckets.insert(
                WindowKey {
                    key: e.key.clone(),
                    window_start: e.window_start,
                },
                CoGroupBucket {
                    left: e.left.clone(),
                    right: e.right.clone(),
                },
            );
        }
        self.fired_windows.clear();
        for (k, ws) in &snapshot.fired {
            self.fired_windows.insert(WindowKey {
                key: k.clone(),
                window_start: *ws,
            });
        }
        self.watermark = WatermarkTracker::new(self.allowed_lateness);
        if let Some(wm) = snapshot.watermark {
            self.watermark.advance(wm);
        }
        self.left_wm = snapshot.left_wm;
        self.right_wm = snapshot.right_wm;
        Ok(())
    }
}

/// Bucket serializável de [`WindowedCoGroup`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CoGroupBucketSnapshot<K, L, R> {
    pub key: K,
    pub window_start: i64,
    pub left: Vec<L>,
    pub right: Vec<R>,
}

/// Snapshot serializável completo de [`WindowedCoGroup`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CoGroupWindowSnapshot<K, L, R> {
    pub window_ms: i64,
    pub watermark: Option<i64>,
    pub left_wm: Option<i64>,
    pub right_wm: Option<i64>,
    pub entries: Vec<CoGroupBucketSnapshot<K, L, R>>,
    pub fired: Vec<(K, i64)>,
}

/// Função utilitária para co-agrupar coleções completas em janelas tumbling.
pub fn cogroup_tumbling<K, L, R>(
    window_ms: i64,
    left: impl IntoIterator<Item = Record<K, L>>,
    right: impl IntoIterator<Item = Record<K, R>>,
) -> Vec<CoGroupResult<K, L, R>>
where
    K: Eq + Hash + Clone,
    L: Clone,
    R: Clone,
{
    let mut op = WindowedCoGroup::new(window_ms);
    for l in left {
        let _ = op.on_left(&l);
    }
    for r in right {
        let _ = op.on_right(&r);
    }
    let mut res = op.close_all();
    res.sort_by_key(|r| r.window_start);
    res
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rec<V>(k: &'static str, v: V, t: i64) -> Record<&'static str, V> {
        Record::new(k, v, t, Offset::new(0, t.max(0) as u64))
    }

    #[test]
    fn groups_both_sides_and_one_sided() {
        let mut cg: WindowedCoGroup<&str, i32, &str> = WindowedCoGroup::new(100);

        // Janela [100, 200): bilateral para "k1" (L e R presentes)
        cg.on_left(&rec("k1", 10, 120));
        cg.on_right(&rec("k1", "r1", 150));

        // Janela [100, 200): unilateral para "k2" (apenas L presente)
        cg.on_left(&rec("k2", 20, 130));

        // Janela [100, 200): unilateral para "k3" (apenas R presente)
        cg.on_right(&rec("k3", "r3", 140));

        let out = cg.on_watermark(200);
        assert_eq!(out.len(), 3);

        let k1 = out.iter().find(|r| r.key == "k1").unwrap();
        assert!(k1.is_bilateral());
        assert_eq!(k1.left, vec![10]);
        assert_eq!(k1.right, vec!["r1"]);

        let k2 = out.iter().find(|r| r.key == "k2").unwrap();
        assert!(k2.is_unilateral());
        assert_eq!(k2.left, vec![20]);
        assert!(k2.right.is_empty());

        let k3 = out.iter().find(|r| r.key == "k3").unwrap();
        assert!(k3.is_unilateral());
        assert!(k3.left.is_empty());
        assert_eq!(k3.right, vec!["r3"]);
    }

    #[test]
    fn late_dropped_after_fire() {
        let mut cg: WindowedCoGroup<&str, i32, i32> = WindowedCoGroup::new(50);

        cg.on_left(&rec("k", 1, 10));
        let out = cg.on_watermark(50);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].left, vec![1]);

        // Evento tardio para a janela [0, 50) já disparada
        let late_out = cg.on_right(&rec("k", 2, 20));
        assert!(late_out.is_empty());
        assert_eq!(cg.late_dropped(), 1);
        assert_eq!(cg.buffered(), (0, 0));
    }

    #[test]
    fn negative_times_floor() {
        let cg: WindowedCoGroup<&str, i32, i32> = WindowedCoGroup::new(10);

        // -5ms com window_ms=10 deve pertencer a [-10, 0)
        assert_eq!(cg.window_start(-5), -10);
        assert_eq!(cg.window_end(-10), 0);

        // -10ms é o início exato da janela [-10, 0)
        assert_eq!(cg.window_start(-10), -10);

        // -1ms pertence a [-10, 0)
        assert_eq!(cg.window_start(-1), -10);

        // 0ms pertence a [0, 10)
        assert_eq!(cg.window_start(0), 0);

        // 5ms pertence a [0, 10)
        assert_eq!(cg.window_start(5), 0);
    }

    #[test]
    fn lateness_counts_drop_once_and_prunes_fired() {
        let mut cg: WindowedCoGroup<&str, i32, i32> =
            WindowedCoGroup::new(100).with_lateness(50, 0);
        cg.on_left(&rec("k", 1, 10));
        assert_eq!(cg.on_watermark(120).len(), 1);
        // t=90 está dentro de allowed_lateness, mas a janela [0,100) já disparou.
        assert!(cg.on_right(&rec("k", 2, 90)).is_empty());
        assert_eq!((cg.late_dropped(), cg.watermark.late_accepted), (1, 0));
        // t=110 é atrasado (wm=120) mas tolerado, em janela aberta.
        cg.on_left(&rec("k", 3, 110));
        assert_eq!(cg.watermark.late_accepted, 1);
        assert_eq!(cg.fired_windows(), 1);
        // wm >= 100 + 50: o registro da janela disparada é esquecido...
        let out = cg.on_watermark(200);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].left, vec![3]);
        assert_eq!(cg.fired_windows(), 1); // só [100,200) resta
                                           // ...e um registro antigo ainda é descartado pela classificação.
        assert!(cg.on_left(&rec("k", 4, 20)).is_empty());
        assert_eq!(cg.late_dropped(), 2);
    }

    #[test]
    fn auto_watermark_is_min_of_sides_with_negative_times() {
        let mut cg: WindowedCoGroup<&str, i32, i32> = WindowedCoGroup::new(10).with_lateness(0, 1);
        // Esquerdo avança, direito ainda não viu dados: nada dispara.
        assert!(cg.on_left(&rec("k", 1, -5)).is_empty());
        assert!(cg.on_left(&rec("k", 2, 30)).is_empty());
        assert_eq!(cg.watermark.current(), None);
        // Direito em -3 (janela [-10,0)): wm = min(29, -4) = -4, não atrasado.
        assert!(cg.on_right(&rec("k", 9, -3)).is_empty());
        assert_eq!(cg.watermark.current(), Some(-4));
        let out = cg.on_watermark(0);
        assert_eq!(out.len(), 1);
        assert_eq!((out[0].window_start, out[0].window_end), (-10, 0));
        assert_eq!(out[0].left, vec![1]);
        assert_eq!(out[0].right, vec![9]);
    }

    #[test]
    fn negative_lateness_is_clamped() {
        let cg: WindowedCoGroup<&str, i32, i32> = WindowedCoGroup::new(10).with_lateness(-5, -2);
        assert_eq!(cg.allowed_lateness, 0);
        assert_eq!(cg.out_of_orderness, 0);
    }

    #[test]
    fn cogroup_tumbling_convenience() {
        let l = vec![rec("a", 1, 10), rec("a", 2, 20)];
        let r = vec![rec("a", 100, 15)];
        let res = cogroup_tumbling(50, l, r);
        assert_eq!(res.len(), 1);
        assert_eq!(res[0].left, vec![1, 2]);
        assert_eq!(res[0].right, vec![100]);
    }
}
