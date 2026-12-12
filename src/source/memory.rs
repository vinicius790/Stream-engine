//! Tópico in-memory estilo Kafka: partições, offsets e resume.
//!
//! [`MemorySource`] consome as partições em **round-robin** (como um consumidor Kafka) e,
//! com [`MemorySource::with_watermarks`], gera watermarks pelo **mínimo entre partições**:
//! `wm = min(max_event_time de cada partição ativa) - out_of_orderness`. Partições já
//! esgotadas são tratadas como ociosas (não seguram o watermark); uma partição ativa que
//! ainda não emitiu nada bloqueia o avanço. Os watermarks emitidos são estritamente
//! crescentes. No EOF é emitido `Watermark(max_event_time + 1)` (saturante).

use crate::error::{Result, StreamError};
use crate::offset::OffsetStore;
use crate::source::Source;
use crate::types::{Offset, Record, StreamElement};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// Mensagem publicada num [`InMemoryTopic`].
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct TopicMessage {
    pub key: String,
    pub value: String,
    pub event_time: i64,
}

impl TopicMessage {
    /// Cria uma mensagem.
    pub fn new(key: impl Into<String>, value: impl Into<String>, event_time: i64) -> Self {
        Self {
            key: key.into(),
            value: value.into(),
            event_time,
        }
    }
}

#[derive(Debug)]
struct TopicInner {
    name: String,
    partitions: Vec<Vec<TopicMessage>>,
}

/// Tópico particionado em memória (compartilhável via `clone`).
#[derive(Debug, Clone)]
pub struct InMemoryTopic {
    inner: Arc<Mutex<TopicInner>>,
}

impl InMemoryTopic {
    /// Cria um tópico com `num_partitions` partições (mínimo 1).
    pub fn new(name: impl Into<String>, num_partitions: u32) -> Self {
        let n = num_partitions.max(1) as usize;
        Self {
            inner: Arc::new(Mutex::new(TopicInner {
                name: name.into(),
                partitions: (0..n).map(|_| Vec::new()).collect(),
            })),
        }
    }

    /// Lock tolerante a envenenamento: os dados são só vetores append-only, sempre válidos.
    fn lock(&self) -> MutexGuard<'_, TopicInner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Nome do tópico.
    pub fn name(&self) -> String {
        self.lock().name.clone()
    }

    /// Quantidade de partições.
    pub fn num_partitions(&self) -> u32 {
        u32::try_from(self.lock().partitions.len()).unwrap_or(u32::MAX)
    }

    /// Publica uma mensagem (partição por hash da chave; chave vazia → partição 0).
    pub fn publish(&self, msg: TopicMessage) -> Result<Offset> {
        let mut g = self.lock();
        let n = u32::try_from(g.partitions.len()).unwrap_or(u32::MAX).max(1);
        let partition = if msg.key.is_empty() {
            0
        } else {
            let mut h: u32 = 0;
            for b in msg.key.as_bytes() {
                h = h.wrapping_mul(31).wrapping_add(u32::from(*b));
            }
            h % n
        };
        let part = g
            .partitions
            .get_mut(partition as usize)
            .ok_or_else(|| StreamError::Source(format!("partição {partition} inexistente")))?;
        let offset = part.len() as u64;
        part.push(msg);
        Ok(Offset::new(partition, offset))
    }

    /// Publica várias mensagens; devolve os offsets atribuídos.
    pub fn publish_batch(
        &self,
        msgs: impl IntoIterator<Item = TopicMessage>,
    ) -> Result<Vec<Offset>> {
        msgs.into_iter().map(|m| self.publish(m)).collect()
    }

    /// Quantidade de mensagens na partição (0 se inexistente).
    pub fn len(&self, partition: u32) -> u64 {
        self.lock()
            .partitions
            .get(partition as usize)
            .map_or(0, |p| p.len() as u64)
    }

    /// `true` se nenhuma partição tem mensagens.
    pub fn is_empty(&self) -> bool {
        self.lock().partitions.iter().all(Vec::is_empty)
    }

    fn read(&self, partition: u32, offset: u64) -> Option<TopicMessage> {
        let idx = usize::try_from(offset).ok()?;
        self.lock()
            .partitions
            .get(partition as usize)
            .and_then(|p| p.get(idx).cloned())
    }
}

/// Estado de watermark de uma partição.
#[derive(Debug, Clone, Copy, Default)]
struct PartitionWm {
    /// Ainda há mensagens pendentes desta partição.
    active: bool,
    /// Maior event_time já emitido pela partição.
    max_seen: Option<i64>,
    /// Mensagens pendentes.
    remaining: u64,
}

/// Fonte que lê um [`InMemoryTopic`] a partir dos offsets commitados.
pub struct MemorySource {
    topic: InMemoryTopic,
    cursor: VecDeque<(u32, u64)>,
    name: String,
    watermark_every: usize,
    emitted: usize,
    out_of_orderness: i64,
    max_event_time: Option<i64>,
    partitions: Vec<PartitionWm>,
    last_watermark: Option<i64>,
    pending_watermark: Option<i64>,
    eof_wm_emitted: bool,
}

impl MemorySource {
    /// Cria a fonte, retomando cada partição em `offsets.next_offset(p)`.
    pub fn new(topic: InMemoryTopic, offsets: &OffsetStore) -> Self {
        let name = format!("memory:{}", topic.name());
        let n = topic.num_partitions();
        let ranges: Vec<(u64, u64)> = (0..n)
            .map(|p| (offsets.next_offset(p), topic.len(p)))
            .collect();
        let partitions = ranges
            .iter()
            .map(|&(start, end)| PartitionWm {
                active: start < end,
                max_seen: None,
                remaining: end.saturating_sub(start),
            })
            .collect();
        // Intercala as partições em round-robin.
        let mut cursor = VecDeque::new();
        let longest = ranges
            .iter()
            .map(|&(s, e)| e.saturating_sub(s))
            .max()
            .unwrap_or(0);
        for i in 0..longest {
            for (p, &(start, end)) in (0..n).zip(&ranges) {
                let off = start.saturating_add(i);
                if off < end {
                    cursor.push_back((p, off));
                }
            }
        }
        Self {
            topic,
            cursor,
            name,
            watermark_every: 0,
            emitted: 0,
            out_of_orderness: 0,
            max_event_time: None,
            partitions,
            last_watermark: None,
            pending_watermark: None,
            eof_wm_emitted: false,
        }
    }

    /// Cria uma fonte a partir de registros, serializando chaves e valores como texto.
    /// Os offsets são atribuídos novamente pelo tópico em memória.
    pub fn from_records<K, V>(records: impl IntoIterator<Item = Record<K, V>>) -> Result<Self>
    where
        K: ToString,
        V: ToString,
    {
        let topic = InMemoryTopic::new("records", 1);
        topic.publish_batch(records.into_iter().map(|record| {
            TopicMessage::new(
                record.key.to_string(),
                record.value.to_string(),
                record.event_time,
            )
        }))?;
        Ok(Self::new(topic, &OffsetStore::in_memory()))
    }

    /// Emite um watermark a cada `every` records (0 = nunca), com atraso `out_of_orderness`.
    pub fn with_watermarks(mut self, every: usize, out_of_orderness: i64) -> Self {
        self.watermark_every = every;
        self.out_of_orderness = out_of_orderness.max(0);
        self
    }

    /// Watermark candidato: mínimo entre partições ativas (ociosas/esgotadas não seguram).
    fn candidate_watermark(&self) -> Option<i64> {
        let mut active = self.partitions.iter().filter(|p| p.active).peekable();
        let base = if active.peek().is_none() {
            self.max_event_time?
        } else {
            let mut min: Option<i64> = None;
            for p in active {
                let m = p.max_seen?; // partição ativa sem dados ainda: bloqueia
                min = Some(min.map_or(m, |cur| cur.min(m)));
            }
            min?
        };
        Some(base.saturating_sub(self.out_of_orderness))
    }
}

impl Source<String, String> for MemorySource {
    fn name(&self) -> &str {
        &self.name
    }

    fn next_element(&mut self) -> Result<Option<StreamElement<String, String>>> {
        if let Some(wm) = self.pending_watermark.take() {
            return Ok(Some(StreamElement::Watermark(wm)));
        }

        if let Some((partition, offset)) = self.cursor.pop_front() {
            let msg = self.topic.read(partition, offset).ok_or_else(|| {
                StreamError::Source(format!("offset perdido {partition}:{offset}"))
            })?;
            let et = msg.event_time;
            self.max_event_time = Some(self.max_event_time.map_or(et, |m| m.max(et)));
            if let Some(p) = self.partitions.get_mut(partition as usize) {
                p.max_seen = Some(p.max_seen.map_or(et, |m| m.max(et)));
                p.remaining = p.remaining.saturating_sub(1);
                if p.remaining == 0 {
                    p.active = false; // esgotada → ociosa
                }
            }
            let record = Record::new(msg.key, msg.value, et, Offset::new(partition, offset));
            self.emitted = self.emitted.saturating_add(1);
            if self.watermark_every > 0 && self.emitted % self.watermark_every == 0 {
                if let Some(wm) = self.candidate_watermark() {
                    if self.last_watermark.is_none_or(|last| wm > last) {
                        self.last_watermark = Some(wm);
                        self.pending_watermark = Some(wm);
                    }
                }
            }
            return Ok(Some(StreamElement::Record(record)));
        }

        if !self.eof_wm_emitted {
            if let Some(max_et) = self.max_event_time {
                self.eof_wm_emitted = true;
                // WM = max+1 garante o disparo de toda janela com end - 1 <= max.
                return Ok(Some(StreamElement::Watermark(max_et.saturating_add(1))));
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::drain_records;

    #[test]
    fn publish_consume_resume() {
        let topic = InMemoryTopic::new("t", 2);
        topic
            .publish_batch([
                TopicMessage::new("a", "1", 1000),
                TopicMessage::new("b", "2", 1001),
                TopicMessage::new("a", "3", 1002),
            ])
            .unwrap();
        let store = OffsetStore::in_memory();
        let mut src = MemorySource::new(topic.clone(), &store);
        let all = drain_records(&mut src).unwrap();
        assert_eq!(all.len(), 3);

        let mut store = OffsetStore::in_memory();
        store.commit(all[0].offset).unwrap();
        let mut src2 = MemorySource::new(topic, &store);
        let rest = drain_records(&mut src2).unwrap();
        assert!(rest.len() < 3);
    }

    /// Chaves cujo hash cai em partições diferentes de um tópico com 2 partições.
    fn keys_per_partition(topic: &InMemoryTopic) -> (String, String) {
        let probe = InMemoryTopic::new("probe", topic.num_partitions());
        let mut by_part: [Option<String>; 2] = [None, None];
        for i in 0..64 {
            let k = format!("k{i}");
            let p = probe
                .publish(TopicMessage::new(k.clone(), "", 0))
                .unwrap()
                .partition;
            let slot = &mut by_part[p as usize];
            if slot.is_none() {
                *slot = Some(k);
            }
        }
        (by_part[0].clone().unwrap(), by_part[1].clone().unwrap())
    }

    #[test]
    fn partitions_are_interleaved_and_watermark_is_min_across_partitions() {
        let topic = InMemoryTopic::new("t", 2);
        let (k0, k1) = keys_per_partition(&topic);
        // p0 está adiantada no event time; p1 atrasada.
        for (k, t) in [(&k0, 5000), (&k0, 6000), (&k1, 100), (&k1, 200)] {
            topic
                .publish(TopicMessage::new(k.as_str(), "1", t))
                .unwrap();
        }
        let store = OffsetStore::in_memory();
        let mut src = MemorySource::new(topic, &store).with_watermarks(1, 0);
        let mut seen = Vec::new();
        while let Some(el) = src.next_element().unwrap() {
            seen.push(el);
        }
        let times: Vec<i64> = seen
            .iter()
            .filter_map(|e| e.as_record().map(|r| r.event_time))
            .collect();
        assert_eq!(
            times,
            vec![5000, 100, 6000, 200],
            "round-robin entre partições"
        );
        let wms: Vec<i64> = seen.iter().filter_map(StreamElement::watermark).collect();
        // Antes de p1 emitir nada não há WM; depois o mínimo (p1 = 100) segura o avanço
        // mesmo com p0 em 6000; com todas esgotadas vale o máximo global; no EOF, max + 1.
        assert_eq!(wms, vec![100, 6000, 6001]);
        // Nenhum record de p1 fica atrás de um watermark já emitido.
        let mut current = i64::MIN;
        for el in &seen {
            match el {
                StreamElement::Watermark(w) => current = *w,
                StreamElement::Record(r) => assert!(r.event_time >= current, "{r:?} late"),
                StreamElement::CheckpointBarrier(_) => {}
            }
        }
    }

    #[test]
    fn eof_watermark_saturates_at_max() {
        let topic = InMemoryTopic::new("t", 1);
        topic
            .publish(TopicMessage::new("k", "v", i64::MAX))
            .unwrap();
        let store = OffsetStore::in_memory();
        let mut src = MemorySource::new(topic, &store);
        assert!(src.next_element().unwrap().unwrap().is_record());
        assert_eq!(
            src.next_element().unwrap(),
            Some(StreamElement::Watermark(i64::MAX))
        );
        assert!(src.next_element().unwrap().is_none());
    }

    #[test]
    fn poisoned_lock_does_not_panic_readers() {
        let topic = InMemoryTopic::new("t", 1);
        topic.publish(TopicMessage::new("k", "v", 1)).unwrap();
        let t2 = topic.clone();
        let _ = std::thread::spawn(move || {
            let _g = t2.inner.lock().unwrap();
            panic!("envenena o mutex");
        })
        .join();
        assert_eq!(topic.len(0), 1);
        assert!(topic.publish(TopicMessage::new("k", "w", 2)).is_ok());
    }
}
