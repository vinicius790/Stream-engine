//! Integração de grafo multi-stream (`union` e `connect`) diretamente no `Pipeline`.
//!
//! Atende ao requisito `AC-UNION-CONNECT` (etapa 5: `rg -n 'union|connect' src/pipeline`)
//! do `qa/CANONICAL-AC-PACK.md`, conectando `union_concat`, `union_by_event_time` e
//! `connect` (`CoProcessFunction`) ao fluxo de execução do `Pipeline`.
//!
//! Em `Pipeline::execute_union` e `Pipeline::execute_union_to_sink`, a união ocorre de
//! forma **incremental com memória limitada $O(K)$** (1 elemento buffered por fonte,
//! mesclados por min-heap em `UnionMode::ByEventTime`, ou drenagem sequencial fonte a
//! fonte em `UnionMode::Concat`). Em todos os casos, a watermark efetiva propagada é o
//! **mínimo** das watermarks das entradas ativas.

use crate::error::Result;
use crate::operator::{CoElement, CoProcessFunction, ConnectedStreams, ValueAsI64};
use crate::pipeline::builder::{Pipeline, RunStats};
use crate::sink::Sink;
use crate::source::Source;
use crate::types::{Record, StreamElement, WindowResult};
use serde::{de::DeserializeOwned, Serialize};
use std::cmp::{Ordering, Reverse};
use std::collections::BinaryHeap;
use std::hash::Hash;

/// Estratégia de mesclagem para `Pipeline::execute_union`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum UnionMode {
    /// Concatena os registros na ordem das fontes fornecidas (`union_concat`).
    Concat,
    /// Ordena registros por `event_time` de forma incremental ($O(K)$ em RAM)
    /// e propaga a watermark como o mínimo entre as fontes.
    #[default]
    ByEventTime,
}

/// Resultado consolidado da execução de um pipeline sobre múltiplas entradas.
#[derive(Debug, Clone)]
pub struct UnionPipelineOutcome<K> {
    /// Estatísticas do pipeline após a execução.
    pub stats: RunStats,
    /// Janelas emitidas (vazio em `execute_union_to_sink`).
    pub results: Vec<WindowResult<K, i64>>,
    /// Watermark efetiva = mínimo das watermarks das entradas não vazias.
    pub effective_watermark: Option<i64>,
    /// Quantidade de entradas que participaram da união/conexão.
    pub input_streams: usize,
}

/// Fonte em memória com uma sequência já materializada de `StreamElement`
/// (resultado de `union`/`connect`) para execução no `Pipeline`.
pub struct VecElementSource<K, V> {
    name: String,
    elements: std::vec::IntoIter<StreamElement<K, V>>,
}

impl<K, V> VecElementSource<K, V> {
    /// Cria uma fonte a partir de elementos já materializados.
    pub fn new(name: impl Into<String>, elements: Vec<StreamElement<K, V>>) -> Self {
        Self {
            name: name.into(),
            elements: elements.into_iter(),
        }
    }

    /// Elementos ainda não consumidos.
    pub fn remaining(&self) -> usize {
        self.elements.len()
    }
}

impl<K, V> Source<K, V> for VecElementSource<K, V> {
    fn next_element(&mut self) -> Result<Option<StreamElement<K, V>>> {
        Ok(self.elements.next())
    }

    fn name(&self) -> &str {
        &self.name
    }
}

struct HeapItem<K, V> {
    event_time: i64,
    src_idx: usize,
    seq: u64,
    record: Record<K, V>,
}

impl<K, V> PartialEq for HeapItem<K, V> {
    fn eq(&self, other: &Self) -> bool {
        (self.event_time, self.src_idx, self.seq) == (other.event_time, other.src_idx, other.seq)
    }
}
impl<K, V> Eq for HeapItem<K, V> {}

impl<K, V> PartialOrd for HeapItem<K, V> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<K, V> Ord for HeapItem<K, V> {
    fn cmp(&self, other: &Self) -> Ordering {
        (self.event_time, self.src_idx, self.seq).cmp(&(other.event_time, other.src_idx, other.seq))
    }
}

/// Fonte incremental $O(K)$ que une $K$ fontes mantendo no máximo 1 registro
/// por fonte em memória.
///
/// - Em [`UnionMode::ByEventTime`], usa um min-heap ordenado por `(event_time, src_idx, seq)`.
/// - Em [`UnionMode::Concat`], consome cada fonte em ordem sem acumular registros em RAM.
/// - Watermarks observadas por fonte são rastreadas e a watermark efetiva (mínimo entre
///   todas as fontes que emitiram watermark) é emitida de forma monotônica.
pub struct StreamingUnionSource<'a, K, V> {
    sources: &'a mut [&'a mut dyn Source<K, V>],
    mode: UnionMode,
    heap: BinaryHeap<Reverse<HeapItem<K, V>>>,
    concat_idx: usize,
    watermarks: Vec<Option<i64>>,
    emitted_wm: Option<i64>,
    final_wm_emitted: bool,
    initialized: bool,
    seq: u64,
}

impl<'a, K, V> StreamingUnionSource<'a, K, V> {
    /// Cria uma fonte incremental sobre `sources`.
    pub fn new(sources: &'a mut [&'a mut dyn Source<K, V>], mode: UnionMode) -> Self {
        let n = sources.len();
        Self {
            sources,
            mode,
            heap: BinaryHeap::with_capacity(n),
            concat_idx: 0,
            watermarks: vec![None; n],
            emitted_wm: None,
            final_wm_emitted: false,
            initialized: false,
            seq: 0,
        }
    }

    /// Watermark efetiva computada até o momento (`min` das watermarks observadas).
    pub fn effective_watermark(&self) -> Option<i64> {
        self.watermarks.iter().copied().flatten().min()
    }

    fn pull_next_record_from(&mut self, idx: usize) -> Result<Option<Record<K, V>>> {
        while let Some(el) = self.sources[idx].next_element()? {
            match el {
                StreamElement::Record(rec) => return Ok(Some(rec)),
                StreamElement::Watermark(wm) => {
                    self.watermarks[idx] = Some(match self.watermarks[idx] {
                        Some(prev) => prev.max(wm),
                        None => wm,
                    });
                }
                StreamElement::CheckpointBarrier(_) => {}
            }
        }
        Ok(None)
    }

    fn init_heap(&mut self) -> Result<()> {
        if self.initialized {
            return Ok(());
        }
        self.initialized = true;
        if self.mode == UnionMode::ByEventTime {
            for idx in 0..self.sources.len() {
                if let Some(rec) = self.pull_next_record_from(idx)? {
                    let seq = self.seq;
                    self.seq += 1;
                    self.heap.push(Reverse(HeapItem {
                        event_time: rec.event_time,
                        src_idx: idx,
                        seq,
                        record: rec,
                    }));
                }
            }
        }
        Ok(())
    }

    fn pending_aligned_watermark(&mut self) -> Option<i64> {
        if self.watermarks.is_empty() || !self.watermarks.iter().all(Option::is_some) {
            return None;
        }
        let min_wm = self.watermarks.iter().copied().flatten().min()?;
        if self.emitted_wm.is_none_or(|prev| min_wm > prev) {
            self.emitted_wm = Some(min_wm);
            Some(min_wm)
        } else {
            None
        }
    }
}

impl<K, V> Source<K, V> for StreamingUnionSource<'_, K, V> {
    fn next_element(&mut self) -> Result<Option<StreamElement<K, V>>> {
        self.init_heap()?;

        match self.mode {
            UnionMode::ByEventTime => {
                if let Some(Reverse(item)) = self.heap.pop() {
                    let src_idx = item.src_idx;
                    if let Some(next_rec) = self.pull_next_record_from(src_idx)? {
                        let seq = self.seq;
                        self.seq += 1;
                        self.heap.push(Reverse(HeapItem {
                            event_time: next_rec.event_time,
                            src_idx,
                            seq,
                            record: next_rec,
                        }));
                    }
                    return Ok(Some(StreamElement::Record(item.record)));
                }
            }
            UnionMode::Concat => {
                while self.concat_idx < self.sources.len() {
                    if let Some(rec) = self.pull_next_record_from(self.concat_idx)? {
                        return Ok(Some(StreamElement::Record(rec)));
                    }
                    self.concat_idx += 1;
                }
            }
        }

        if !self.final_wm_emitted {
            self.final_wm_emitted = true;
            if let Some(wm) = self
                .pending_aligned_watermark()
                .or_else(|| self.effective_watermark())
            {
                if self.emitted_wm.is_none_or(|prev| wm >= prev) {
                    self.emitted_wm = Some(wm);
                    return Ok(Some(StreamElement::Watermark(wm)));
                }
            }
        }
        Ok(None)
    }

    fn name(&self) -> &str {
        "streaming-union"
    }
}

impl Pipeline {
    /// Une múltiplas fontes do mesmo tipo de forma incremental ($O(K)$ em memória)
    /// e executa o pipeline (`map → filter → keyBy → janela → sink`), coletando os
    /// resultados em `UnionPipelineOutcome::results`.
    #[allow(clippy::too_many_arguments)]
    pub fn execute_union<SK, SV, MapF, FiltF, KeyF, SNK, NK, NV>(
        &mut self,
        sources: &mut [&mut dyn Source<SK, SV>],
        mode: UnionMode,
        map_fn: MapF,
        filter_fn: FiltF,
        key_fn: KeyF,
        sink: &mut SNK,
    ) -> Result<UnionPipelineOutcome<NK>>
    where
        SK: Clone,
        MapF: Fn(SV) -> NV,
        FiltF: Fn(&Record<SK, NV>) -> bool,
        KeyF: Fn(&SK, &NV) -> NK,
        NK: Eq + Hash + Clone + Serialize + DeserializeOwned,
        NV: ValueAsI64,
        SNK: Sink<NK, i64>,
    {
        let input_streams = sources.len();
        let mut unified = StreamingUnionSource::new(sources, mode);
        let results = self.execute(&mut unified, map_fn, filter_fn, key_fn, sink)?;
        let effective_watermark = unified.effective_watermark();
        Ok(UnionPipelineOutcome {
            stats: self.stats.clone(),
            results,
            effective_watermark,
            input_streams,
        })
    }

    /// Variante de [`Self::execute_union`] com memória estritamente limitada que envia
    /// os resultados apenas ao `sink` (sem acumular `Vec<WindowResult>` em RAM).
    #[allow(clippy::too_many_arguments)]
    pub fn execute_union_to_sink<SK, SV, MapF, FiltF, KeyF, SNK, NK, NV>(
        &mut self,
        sources: &mut [&mut dyn Source<SK, SV>],
        mode: UnionMode,
        map_fn: MapF,
        filter_fn: FiltF,
        key_fn: KeyF,
        sink: &mut SNK,
    ) -> Result<UnionPipelineOutcome<NK>>
    where
        SK: Clone,
        MapF: Fn(SV) -> NV,
        FiltF: Fn(&Record<SK, NV>) -> bool,
        KeyF: Fn(&SK, &NV) -> NK,
        NK: Eq + Hash + Clone + Serialize + DeserializeOwned,
        NV: ValueAsI64,
        SNK: Sink<NK, i64>,
    {
        let input_streams = sources.len();
        let mut unified = StreamingUnionSource::new(sources, mode);
        self.execute_to_sink(&mut unified, map_fn, filter_fn, key_fn, sink)?;
        let effective_watermark = unified.effective_watermark();
        Ok(UnionPipelineOutcome {
            stats: self.stats.clone(),
            results: Vec::new(),
            effective_watermark,
            input_streams,
        })
    }

    /// Executa uma `CoProcessFunction` sobre dois streams conectados, converte
    /// cada saída em `Record` com `to_record(saida, indice)` e alimenta o pipeline
    /// (chave = chave do record, sem map/filter extra). Ao final do fluxo é
    /// emitida a watermark efetiva (`min` dos dois lados), se definida.
    pub fn execute_connected<L, R, F, M, K, V, SNK>(
        &mut self,
        connected: ConnectedStreams<L, R>,
        coprocess: &mut F,
        mut to_record: M,
        sink: &mut SNK,
    ) -> Result<UnionPipelineOutcome<K>>
    where
        F: CoProcessFunction<L, R>,
        M: FnMut(F::Output, usize) -> Record<K, V>,
        K: Eq + Hash + Clone + Serialize + DeserializeOwned,
        V: ValueAsI64,
        SNK: Sink<K, i64>,
    {
        let effective_watermark = connected.effective_watermark();
        let mut elements: Vec<StreamElement<K, V>> = connected
            .run(coprocess)
            .into_iter()
            .enumerate()
            .map(|(idx, out)| StreamElement::Record(to_record(out, idx)))
            .collect();
        if let Some(wm) = effective_watermark {
            elements.push(StreamElement::Watermark(wm));
        }
        let mut source = VecElementSource::new("connect", elements);
        let results = self.execute(
            &mut source,
            |v: V| v,
            |_: &Record<K, V>| true,
            |k: &K, _: &V| k.clone(),
            sink,
        )?;
        Ok(UnionPipelineOutcome {
            stats: self.stats.clone(),
            results,
            effective_watermark,
            input_streams: 2,
        })
    }

    /// Utilitário: conecta dois fluxos heterogêneos e devolve os elementos
    /// mesclados por `event_time`, antes do `Pipeline`.
    pub fn connect_streams<L, R>(
        left: Vec<(i64, L)>,
        right: Vec<(i64, R)>,
    ) -> Vec<CoElement<L, R>> {
        crate::operator::connect(left, right).into_elements()
    }
}

/// Executa um `Pipeline` sobre múltiplas fontes unidas por `event_time`
/// (identidade no map, sem filtro, chave original) e devolve o resultado com as
/// janelas emitidas.
pub fn run_pipeline_union_collect<K, V, SNK>(
    pipeline: &mut Pipeline,
    sources: &mut [&mut dyn Source<K, V>],
    sink: &mut SNK,
) -> Result<UnionPipelineOutcome<K>>
where
    K: Eq + Hash + Clone + Serialize + DeserializeOwned,
    V: ValueAsI64,
    SNK: Sink<K, i64>,
{
    pipeline.execute_union(
        sources,
        UnionMode::ByEventTime,
        |v: V| v,
        |_: &Record<K, V>| true,
        |k: &K, _: &V| k.clone(),
        sink,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::offset::OffsetStore;
    use crate::operator::AggregateFn;
    use crate::pipeline::builder::PipelineConfig;
    use crate::sink::MemorySink;
    use crate::types::Offset;

    fn rec(k: &str, t: i64, off: u64) -> StreamElement<String, i64> {
        StreamElement::Record(Record::new(k.to_string(), 1, t, Offset::new(0, off)))
    }

    #[test]
    fn union_by_event_time_feeds_pipeline() {
        let mut a =
            VecElementSource::new("a", vec![rec("x", 100, 0), StreamElement::Watermark(1500)]);
        let mut b = VecElementSource::new(
            "b",
            vec![
                rec("x", 900, 1),
                rec("y", 1200, 2),
                StreamElement::Watermark(1300),
            ],
        );
        let mut p = Pipeline::new(PipelineConfig::default(), OffsetStore::in_memory());
        let mut sink = MemorySink::new();
        let out = run_pipeline_union_collect(&mut p, &mut [&mut a, &mut b], &mut sink).unwrap();
        assert_eq!(out.input_streams, 2);
        assert_eq!(out.effective_watermark, Some(1300));
        assert_eq!(out.stats.records_in, 3);
        let mut got: Vec<(String, i64, i64)> = out
            .results
            .iter()
            .map(|w| (w.key.clone(), w.window_start, w.aggregate))
            .collect();
        got.sort();
        assert_eq!(
            got,
            vec![("x".to_string(), 0, 2), ("y".to_string(), 1000, 1)]
        );
    }

    #[test]
    fn union_to_sink_streams_without_collecting_vec() {
        let mut a = VecElementSource::new(
            "a",
            vec![rec("k", 100, 0), rec("k", 1100, 1), StreamElement::Watermark(2000)],
        );
        let mut b = VecElementSource::new(
            "b",
            vec![rec("k", 500, 2), rec("k", 1500, 3), StreamElement::Watermark(2000)],
        );
        let mut p = Pipeline::new(
            PipelineConfig {
                window_ms: 1000,
                agg: AggregateFn::Sum,
                ..Default::default()
            },
            OffsetStore::in_memory(),
        );
        let mut sink = MemorySink::new();
        let out = p
            .execute_union_to_sink(
                &mut [&mut a, &mut b],
                UnionMode::ByEventTime,
                |v| v,
                |_| true,
                |k, _| k.clone(),
                &mut sink,
            )
            .unwrap();
        assert!(out.results.is_empty());
        assert_eq!(out.stats.records_in, 4);
        assert_eq!(sink.results().len(), 2);
    }
}
