//! Operador `union`: mescla N streams do **mesmo tipo** em um único fluxo.
//!
//! Duas estratégias, ambas sobre [`StreamElement`]:
//!
//! - [`union_concat`]: concatena os registros na ordem das entradas fornecidas.
//! - [`union_by_event_time`]: mescla os registros ordenados por `event_time`,
//!   liberando-os à medida que a watermark combinada avança (válvula de
//!   watermark multi-input, estilo Flink).
//!
//! # Watermark efetiva
//! A watermark de saída é sempre o **mínimo** das últimas watermarks de cada
//! entrada (`min(wm_i)`), nunca a de uma entrada isolada: uma entrada
//! atrasada segura o progresso de todas as outras. Regras:
//! - entradas **vazias** (sem nenhum elemento) não participam do mínimo;
//! - se alguma entrada não vazia nunca emitiu watermark, a watermark efetiva é
//!   `None` (nada pode ser considerado completo);
//! - as watermarks individuais das entradas **não** são repassadas: só a
//!   watermark combinada aparece na saída, de forma monotônica.
//!
//! # Barreiras de checkpoint
//! Uma barreira `id` é emitida uma única vez, quando a **última** entrada que a
//! contém a entrega (alinhamento simplificado).

use crate::types::{Record, StreamElement};
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};

/// Resultado de uma operação de `union`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnionOutcome<K, V> {
    /// Elementos do fluxo unificado (registros, watermarks combinadas e barreiras).
    pub elements: Vec<StreamElement<K, V>>,
    /// Watermark efetiva = mínimo das últimas watermarks das entradas não vazias.
    pub effective_watermark: Option<i64>,
}

impl<K, V> UnionOutcome<K, V> {
    /// Quantidade de registros (sem contar watermarks e barreiras).
    pub fn record_count(&self) -> usize {
        self.elements.iter().filter(|e| e.is_record()).count()
    }

    /// Consome o resultado e devolve apenas os registros, na ordem de saída.
    pub fn into_records(self) -> Vec<Record<K, V>> {
        self.elements
            .into_iter()
            .filter_map(StreamElement::into_record)
            .collect()
    }

    /// Watermarks emitidas no fluxo unificado (em ordem; sempre crescentes).
    pub fn watermarks(&self) -> Vec<i64> {
        self.elements
            .iter()
            .filter_map(StreamElement::watermark)
            .collect()
    }
}

/// Mínimo das últimas watermarks das entradas não vazias.
///
/// `None` se não houver entrada não vazia ou se alguma delas nunca emitiu watermark.
fn min_watermark<K, V>(streams: &[Vec<StreamElement<K, V>>]) -> Option<i64> {
    let mut min: Option<i64> = None;
    let mut any = false;
    for s in streams.iter().filter(|s| !s.is_empty()) {
        any = true;
        let latest = s.iter().filter_map(StreamElement::watermark).max()?;
        min = Some(min.map_or(latest, |m| m.min(latest)));
    }
    if any {
        min
    } else {
        None
    }
}

/// Para cada barreira, quantas entradas a contêm (base do alinhamento).
fn barrier_owners<K, V>(streams: &[Vec<StreamElement<K, V>>]) -> HashMap<u64, usize> {
    let mut owners: HashMap<u64, usize> = HashMap::new();
    for s in streams {
        let mut ids: Vec<u64> = s
            .iter()
            .filter_map(StreamElement::checkpoint_barrier)
            .collect();
        ids.sort_unstable();
        ids.dedup();
        for id in ids {
            *owners.entry(id).or_insert(0) += 1;
        }
    }
    owners
}

/// Alinhamento simplificado: devolve `true` quando a última entrada que contém
/// a barreira `id` a entregou (momento de emiti-la a jusante).
fn barrier_aligned(owners: &mut HashMap<u64, usize>, id: u64) -> bool {
    match owners.get_mut(&id) {
        Some(n) if *n > 1 => {
            *n -= 1;
            false
        }
        Some(_) => {
            owners.remove(&id);
            true
        }
        // Barreira repetida dentro da mesma entrada já emitida: ignora.
        None => false,
    }
}

/// `union` por concatenação: registros na ordem das entradas (todas as
/// de `streams[0]`, depois `streams[1]`, ...).
///
/// As watermarks individuais são descartadas e, se definida, uma única
/// `Watermark(effective_watermark)` é anexada ao final — repassar a watermark
/// de uma entrada antes dos registros das seguintes as tornaria atrasadas.
pub fn union_concat<K, V>(streams: Vec<Vec<StreamElement<K, V>>>) -> UnionOutcome<K, V> {
    let effective_watermark = min_watermark(&streams);
    let mut owners = barrier_owners(&streams);
    let capacity = streams.iter().map(Vec::len).sum();
    let mut elements = Vec::with_capacity(capacity);
    for stream in streams {
        for el in stream {
            match el {
                StreamElement::Record(r) => elements.push(StreamElement::Record(r)),
                StreamElement::CheckpointBarrier(id) => {
                    if barrier_aligned(&mut owners, id) {
                        elements.push(StreamElement::CheckpointBarrier(id));
                    }
                }
                StreamElement::Watermark(_) => {}
            }
        }
    }
    if let Some(wm) = effective_watermark {
        elements.push(StreamElement::Watermark(wm));
    }
    UnionOutcome {
        elements,
        effective_watermark,
    }
}

/// Registro aguardando liberação, ordenado por `(event_time, ordem de chegada)`.
struct Pending<K, V> {
    event_time: i64,
    seq: u64,
    record: Record<K, V>,
}

impl<K, V> PartialEq for Pending<K, V> {
    fn eq(&self, other: &Self) -> bool {
        (self.event_time, self.seq) == (other.event_time, other.seq)
    }
}
impl<K, V> Eq for Pending<K, V> {}
impl<K, V> PartialOrd for Pending<K, V> {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl<K, V> Ord for Pending<K, V> {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (self.event_time, self.seq).cmp(&(other.event_time, other.seq))
    }
}

/// `union` por tempo de evento: registros ordenados por `event_time`.
///
/// Simula a execução das entradas intercaladas em *round-robin* (um elemento de
/// cada entrada por rodada, determinístico). Os registros ficam num buffer
/// ordenado e são liberados quando a watermark combinada `min(wm_i)` avança
/// até eles; logo após, a própria `Watermark` combinada é emitida. Ao final, o
/// restante do buffer é liberado em ordem.
///
/// - Empates de `event_time` preservam a ordem de chegada (estável).
/// - Um registro que chega com `event_time <= watermark combinada` já emitida
///   é repassado imediatamente: o operador a jusante decide se ele é atrasado.
/// - Antes de uma barreira alinhada, o buffer é esvaziado (registros anteriores
///   à barreira são processados antes do snapshot).
pub fn union_by_event_time<K, V>(streams: Vec<Vec<StreamElement<K, V>>>) -> UnionOutcome<K, V> {
    let effective_watermark = min_watermark(&streams);
    let mut owners = barrier_owners(&streams);
    let capacity = streams.iter().map(Vec::len).sum();

    // Só entradas não vazias seguram a watermark combinada.
    let participates: Vec<bool> = streams.iter().map(|s| !s.is_empty()).collect();
    let mut latest: Vec<Option<i64>> = vec![None; streams.len()];
    let mut iters: Vec<std::vec::IntoIter<StreamElement<K, V>>> =
        streams.into_iter().map(Vec::into_iter).collect();

    let mut buffer: BinaryHeap<Reverse<Pending<K, V>>> = BinaryHeap::new();
    let mut elements = Vec::with_capacity(capacity);
    let mut emitted_wm: Option<i64> = None;
    let mut seq: u64 = 0;

    let flush_upto = |buffer: &mut BinaryHeap<Reverse<Pending<K, V>>>,
                      out: &mut Vec<StreamElement<K, V>>,
                      limit: Option<i64>| {
        while let Some(Reverse(top)) = buffer.peek() {
            if limit.is_some_and(|w| top.event_time > w) {
                break;
            }
            if let Some(Reverse(p)) = buffer.pop() {
                out.push(StreamElement::Record(p.record));
            }
        }
    };

    loop {
        let mut progressed = false;
        for (idx, it) in iters.iter_mut().enumerate() {
            let Some(el) = it.next() else { continue };
            progressed = true;
            match el {
                StreamElement::Record(r) => {
                    if emitted_wm.is_some_and(|w| r.event_time <= w) {
                        elements.push(StreamElement::Record(r));
                    } else {
                        buffer.push(Reverse(Pending {
                            event_time: r.event_time,
                            seq,
                            record: r,
                        }));
                        seq += 1;
                    }
                }
                StreamElement::Watermark(w) => {
                    latest[idx] = Some(latest[idx].map_or(w, |old| old.max(w)));
                    let combined = latest
                        .iter()
                        .zip(&participates)
                        .filter(|(_, p)| **p)
                        .map(|(l, _)| *l)
                        .collect::<Option<Vec<i64>>>()
                        .and_then(|v| v.into_iter().min());
                    if let Some(c) = combined {
                        if emitted_wm.is_none_or(|e| c > e) {
                            flush_upto(&mut buffer, &mut elements, Some(c));
                            elements.push(StreamElement::Watermark(c));
                            emitted_wm = Some(c);
                        }
                    }
                }
                StreamElement::CheckpointBarrier(id) => {
                    if barrier_aligned(&mut owners, id) {
                        flush_upto(&mut buffer, &mut elements, None);
                        elements.push(StreamElement::CheckpointBarrier(id));
                    }
                }
            }
        }
        if !progressed {
            break;
        }
    }
    flush_upto(&mut buffer, &mut elements, None);

    UnionOutcome {
        elements,
        effective_watermark,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Offset;

    fn r(t: i64, v: i64) -> StreamElement<&'static str, i64> {
        StreamElement::Record(Record::new("k", v, t, Offset::new(0, v as u64)))
    }

    #[test]
    fn concat_preserves_input_order_and_min_watermark() {
        let a = vec![r(30, 1), StreamElement::Watermark(30), r(10, 2)];
        let b = vec![r(5, 3), StreamElement::Watermark(20)];
        let out = union_concat(vec![a, b]);
        let values: Vec<i64> = out.clone().into_records().iter().map(|x| x.value).collect();
        assert_eq!(values, vec![1, 2, 3]);
        assert_eq!(out.effective_watermark, Some(20));
        // Só a watermark combinada, no final.
        assert_eq!(out.watermarks(), vec![20]);
        assert_eq!(out.elements.last(), Some(&StreamElement::Watermark(20)));
    }

    #[test]
    fn by_event_time_sorts_and_releases_on_combined_watermark() {
        let a = vec![r(1, 1), r(5, 5), StreamElement::Watermark(5)];
        let b = vec![r(2, 2), r(6, 6), StreamElement::Watermark(6)];
        let c = vec![r(3, 3), r(4, 4), StreamElement::Watermark(4)];
        let out = union_by_event_time(vec![a, b, c]);
        assert_eq!(out.effective_watermark, Some(4));
        let times: Vec<i64> = out
            .clone()
            .into_records()
            .iter()
            .map(|x| x.event_time)
            .collect();
        assert_eq!(times, vec![1, 2, 3, 4, 5, 6]);
        // Watermark 4 sai logo após o registro t=4, antes de t=5.
        assert_eq!(out.elements[4], StreamElement::Watermark(4));
        assert_eq!(out.watermarks(), vec![4]);
    }

    #[test]
    fn missing_watermark_holds_back_and_empty_input_is_ignored() {
        let a = vec![r(1, 1), StreamElement::Watermark(10)];
        let b = vec![r(2, 2)];
        let empty: Vec<StreamElement<&str, i64>> = Vec::new();
        let held = union_by_event_time(vec![a.clone(), b, empty.clone()]);
        assert_eq!(held.effective_watermark, None);
        assert!(held.watermarks().is_empty());
        assert_eq!(held.record_count(), 2);

        let ignored = union_by_event_time(vec![a, empty]);
        assert_eq!(ignored.effective_watermark, Some(10));
        assert_eq!(
            union_concat::<&str, i64>(Vec::new()).effective_watermark,
            None
        );
    }

    #[test]
    fn barrier_emitted_once_after_alignment() {
        let a = vec![r(1, 1), StreamElement::CheckpointBarrier(7), r(3, 3)];
        let b = vec![r(2, 2), r(4, 4), StreamElement::CheckpointBarrier(7)];
        let out = union_by_event_time(vec![a.clone(), b.clone()]);
        let barriers: Vec<u64> = out
            .elements
            .iter()
            .filter_map(StreamElement::checkpoint_barrier)
            .collect();
        assert_eq!(barriers, vec![7]);
        assert_eq!(out.record_count(), 4);
        let concat = union_concat(vec![a, b]);
        // Na concatenação a barreira sai na última ocorrência (fim de `b`).
        assert_eq!(
            concat.elements.last(),
            Some(&StreamElement::CheckpointBarrier(7))
        );
    }
}
