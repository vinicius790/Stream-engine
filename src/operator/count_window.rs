//! Janela por contagem keyed (estilo Flink `countWindow(size, slide)`).
//!
//! - **Tumbling** (`slide == size`): a cada `size` elementos da chave, emite e zera.
//! - **Sliding** (`slide < size`): a cada `slide` elementos, emite o agregado dos
//!   últimos `size` elementos (os primeiros disparos só ocorrem quando o buffer
//!   está cheio, como `CountTrigger` + `CountEvictor` no Flink).
//!
//! Janelas de contagem são independentes de event time: `window_start`/`window_end`
//! do resultado carregam o menor/maior `event_time` (fim exclusivo = max + 1) dos
//! elementos agregados. No EOF, `flush_partial` opcionalmente emite buffers
//! incompletos.
//!
//! Parâmetros inválidos (`size == 0`, `slide == 0`, `slide > size` ou `size` acima de
//! [`MAX_COUNT_WINDOW_SIZE`]) são rejeitados com erro tipado, nunca com `panic`.

use crate::error::{Result, StreamError};
use crate::operator::window::{AggregateFn, ValueAsI64, WindowAcc};
use crate::types::{Offset, Record, WindowResult};
use std::collections::{HashMap, VecDeque};
use std::hash::Hash;

/// Maior `size` aceito (limita a memória por chave: `size` elementos bufferizados).
pub const MAX_COUNT_WINDOW_SIZE: u64 = 1_000_000;

#[derive(Debug, Clone, Default)]
struct KeyBuf {
    /// `(event_time, value, offset)` dos últimos `size` elementos.
    items: VecDeque<(i64, i64, Offset)>,
    /// Elementos desde o último disparo.
    since_fire: usize,
}

/// Operador de janela por contagem keyed.
pub struct CountWindow<K> {
    size: usize,
    slide: usize,
    agg: AggregateFn,
    buffers: HashMap<K, KeyBuf>,
}

impl<K: Eq + Hash + Clone> CountWindow<K> {
    /// Tumbling count window de `size` elementos por chave.
    pub fn new(size: u64, agg: AggregateFn) -> Result<Self> {
        Self::sliding(size, size, agg)
    }

    /// Sliding count window (`0 < slide <= size <= MAX_COUNT_WINDOW_SIZE`).
    pub fn sliding(size: u64, slide: u64, agg: AggregateFn) -> Result<Self> {
        let bad = |m: String| Err(StreamError::Pipeline(format!("count_window: {m}")));
        if size == 0 {
            return bad("size deve ser > 0".into());
        }
        if size > MAX_COUNT_WINDOW_SIZE {
            return bad(format!(
                "size {size} excede o máximo {MAX_COUNT_WINDOW_SIZE}"
            ));
        }
        if slide == 0 || slide > size {
            return bad(format!("0 < slide <= size (slide={slide}, size={size})"));
        }
        let to_usize = |v: u64| {
            usize::try_from(v)
                .map_err(|_| StreamError::Pipeline(format!("count_window: {v} excede usize")))
        };
        Ok(Self {
            size: to_usize(size)?,
            slide: to_usize(slide)?,
            agg,
            buffers: HashMap::new(),
        })
    }

    /// Tamanho da janela (elementos).
    pub fn size(&self) -> u64 {
        self.size as u64
    }

    /// Passo entre disparos (elementos).
    pub fn slide(&self) -> u64 {
        self.slide as u64
    }

    /// Agregação configurada.
    pub fn agg(&self) -> AggregateFn {
        self.agg
    }

    fn result(&self, key: &K, items: &VecDeque<(i64, i64, Offset)>) -> WindowResult<K, i64> {
        let mut acc = WindowAcc::default();
        let (mut lo, mut hi) = (i64::MAX, i64::MIN);
        for (t, v, o) in items {
            acc.add(*v, *o);
            lo = lo.min(*t);
            hi = hi.max(*t);
        }
        WindowResult {
            key: key.clone(),
            window_start: lo,
            window_end: hi.saturating_add(1),
            aggregate: acc.result_value(self.agg),
            max_offset: acc.max_offset.unwrap_or(Offset::new(0, 0)),
        }
    }

    /// Ingere um record; devolve o resultado se a janela da chave disparou.
    pub fn on_record<V: ValueAsI64>(&mut self, r: &Record<K, V>) -> Option<WindowResult<K, i64>> {
        let (size, slide) = (self.size, self.slide);
        let buf = self.buffers.entry(r.key.clone()).or_default();
        buf.items
            .push_back((r.event_time, r.value.as_i64_value(), r.offset));
        if buf.items.len() > size {
            buf.items.pop_front();
        }
        buf.since_fire = buf.since_fire.saturating_add(1);
        if buf.items.len() < size || buf.since_fire < slide {
            return None;
        }
        if slide == size {
            // Tumbling: a chave volta a não ter estado (sem vazamento por cardinalidade).
            let items = self.buffers.remove(&r.key).map(|b| b.items)?;
            return Some(self.result(&r.key, &items));
        }
        buf.since_fire = 0;
        let items = buf.items.clone();
        Some(self.result(&r.key, &items))
    }

    /// Emite buffers incompletos (com elementos não emitidos) e limpa o estado.
    pub fn flush_partial(&mut self) -> Vec<WindowResult<K, i64>> {
        let bufs: Vec<_> = self.buffers.drain().collect();
        bufs.into_iter()
            .filter(|(_, b)| b.since_fire > 0 && !b.items.is_empty())
            .map(|(k, b)| self.result(&k, &b.items))
            .collect()
    }

    /// Elementos bufferizados (todas as chaves).
    pub fn buffered(&self) -> usize {
        self.buffers.values().map(|b| b.items.len()).sum()
    }

    /// Chaves com estado.
    pub fn keys(&self) -> usize {
        self.buffers.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn r(k: &'static str, v: i64, t: i64, o: u64) -> Record<&'static str, i64> {
        Record::new(k, v, t, Offset::new(0, o))
    }

    #[test]
    fn tumbling_count_per_key() {
        let mut w = CountWindow::new(3, AggregateFn::Sum).unwrap();
        let mut out = Vec::new();
        for (i, (k, v)) in [("a", 1), ("b", 10), ("a", 2), ("a", 3), ("a", 4), ("b", 20)]
            .iter()
            .enumerate()
        {
            out.extend(w.on_record(&r(k, *v, i as i64 * 10, i as u64)));
        }
        assert_eq!(out.len(), 1);
        assert_eq!((out[0].key, out[0].aggregate), ("a", 6));
        assert_eq!((out[0].window_start, out[0].window_end), (0, 31));
        assert_eq!(out[0].max_offset, Offset::new(0, 3));
        assert_eq!(w.buffered(), 3); // a:[4], b:[10,20]
        let mut rest = w.flush_partial();
        rest.sort_by_key(|x| x.key);
        assert_eq!(
            rest.iter()
                .map(|x| (x.key, x.aggregate))
                .collect::<Vec<_>>(),
            vec![("a", 4), ("b", 30)]
        );
        assert_eq!(w.buffered(), 0);
    }

    #[test]
    fn count_window_fires_exactly_at_n_every_n() {
        let mut w = CountWindow::new(3, AggregateFn::Count).unwrap();
        let fired_at: Vec<i64> = (1..=9)
            .filter(|i| w.on_record(&r("k", 1, *i, *i as u64)).is_some())
            .collect();
        assert_eq!(fired_at, vec![3, 6, 9]);
        assert_eq!(w.keys(), 0, "tumbling não retém estado após disparo");
        assert!(w.flush_partial().is_empty());
    }

    #[test]
    fn sliding_count_emits_every_slide_over_last_size() {
        let mut w = CountWindow::sliding(4, 2, AggregateFn::Sum).unwrap();
        let out: Vec<_> = (1..=8)
            .filter_map(|i| w.on_record(&r("k", i, i, i as u64)))
            .map(|x| x.aggregate)
            .collect();
        // disparos em 4 (1..4), 6 (3..6), 8 (5..8)
        assert_eq!(out, vec![10, 18, 26]);
        assert!(w.flush_partial().is_empty(), "nada pendente após disparo");
    }

    #[test]
    fn sliding_count_window_with_non_dividing_slide_and_partial_flush() {
        let mut w = CountWindow::sliding(3, 2, AggregateFn::Max).unwrap();
        let out: Vec<_> = (1..=6)
            .filter_map(|i| w.on_record(&r("k", i * 10, i, i as u64)))
            .map(|x| (x.window_start, x.window_end, x.aggregate))
            .collect();
        // buffer cheio em 3 → [1..3]; depois a cada 2: 5 → [3..5]
        assert_eq!(out, vec![(1, 4, 30), (3, 6, 50)]);
        // 6 chegou após o último disparo: flush emite os últimos 3 (4..6).
        let rest = w.flush_partial();
        assert_eq!(rest.len(), 1);
        assert_eq!((rest[0].window_start, rest[0].aggregate), (4, 60));
    }

    #[test]
    fn avg_and_max_aggregates() {
        let mut w = CountWindow::new(2, AggregateFn::Max).unwrap();
        assert!(w.on_record(&r("k", 5, 0, 0)).is_none());
        assert_eq!(w.on_record(&r("k", -1, 1, 1)).unwrap().aggregate, 5);
        let mut w = CountWindow::new(3, AggregateFn::Avg).unwrap();
        for i in 0..2 {
            assert!(w.on_record(&r("k", 3, i, i as u64)).is_none());
        }
        assert_eq!(w.on_record(&r("k", 4, 2, 2)).unwrap().aggregate, 3);
        // Média truncada em direção a zero também para negativos: (-7)/2 = -3.
        let mut w = CountWindow::new(2, AggregateFn::Avg).unwrap();
        assert!(w.on_record(&r("k", -3, 0, 0)).is_none());
        assert_eq!(w.on_record(&r("k", -4, 1, 1)).unwrap().aggregate, -3);
    }

    #[test]
    fn count_window_keys_are_isolated() {
        let mut w = CountWindow::new(2, AggregateFn::Sum).unwrap();
        assert!(w.on_record(&r("a", 1, 0, 0)).is_none());
        assert!(w.on_record(&r("b", 100, 1, 1)).is_none());
        let a = w.on_record(&r("a", 2, 2, 2)).unwrap();
        assert_eq!((a.key, a.aggregate), ("a", 3));
        assert_eq!(w.buffered(), 1, "b continua com 1 elemento");
        let b = w.on_record(&r("b", 200, 3, 3)).unwrap();
        assert_eq!((b.key, b.aggregate), ("b", 300));
    }

    #[test]
    fn count_window_rejects_invalid_params_without_panic() {
        assert!(CountWindow::<&str>::sliding(2, 3, AggregateFn::Count).is_err());
        assert!(CountWindow::<&str>::new(0, AggregateFn::Count).is_err());
        assert!(CountWindow::<&str>::sliding(3, 0, AggregateFn::Count).is_err());
        assert!(CountWindow::<&str>::new(MAX_COUNT_WINDOW_SIZE + 1, AggregateFn::Count).is_err());
        let ok = CountWindow::<&str>::sliding(4, 2, AggregateFn::Count).unwrap();
        assert_eq!(
            (ok.size(), ok.slide(), ok.agg()),
            (4, 2, AggregateFn::Count)
        );
    }
}
