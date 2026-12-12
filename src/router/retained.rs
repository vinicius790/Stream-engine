//! Repositório de mensagens retidas: uma por tópico, com teto de tópicos.
//!
//! Ao estourar o teto, a retida mais antiga (menos recentemente atualizada) é
//! despejada. Com teto `0` a retenção fica desligada. A ordem de recência usa
//! um contador próprio e determinístico, sem relógio.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use super::message::Message;
use super::topic::Filter;

/// Resultado de [`RetainedStore::set`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RetainedSet {
    /// A mensagem foi guardada (falso com retenção desligada).
    pub stored: bool,
    /// Havia uma retida anterior no mesmo tópico, agora substituída.
    pub replaced: bool,
    /// Quantas retidas de outros tópicos foram despejadas por falta de espaço.
    pub evicted: usize,
}

/// Mensagens retidas por tópico.
#[derive(Debug, Clone)]
pub struct RetainedStore {
    cap: usize,
    by_topic: HashMap<String, (u64, Arc<Message>)>,
    order: BTreeMap<u64, String>,
    next: u64,
}

impl RetainedStore {
    /// Cria um repositório com teto de `cap` tópicos (`0` desliga a retenção).
    pub fn new(cap: usize) -> Self {
        Self {
            cap,
            by_topic: HashMap::new(),
            order: BTreeMap::new(),
            next: 0,
        }
    }

    /// Teto de tópicos retidos.
    pub fn capacity(&self) -> usize {
        self.cap
    }

    /// Quantidade de tópicos com mensagem retida.
    pub fn len(&self) -> usize {
        self.by_topic.len()
    }

    /// `true` se nada está retido.
    pub fn is_empty(&self) -> bool {
        self.by_topic.is_empty()
    }

    /// Mensagem retida de um tópico exato.
    pub fn get(&self, topic: &str) -> Option<&Arc<Message>> {
        self.by_topic.get(topic).map(|(_, m)| m)
    }

    /// Guarda (ou substitui) a retida do tópico da mensagem.
    pub fn set(&mut self, message: Arc<Message>) -> RetainedSet {
        let mut out = RetainedSet::default();
        if self.cap == 0 {
            return out;
        }
        if let Some((old, _)) = self.by_topic.remove(&message.topic) {
            self.order.remove(&old);
            out.replaced = true;
        }
        while self.by_topic.len() >= self.cap {
            let Some((_, oldest)) = self.order.pop_first() else {
                break;
            };
            self.by_topic.remove(&oldest);
            out.evicted = out.evicted.saturating_add(1);
        }
        if self.next == u64::MAX {
            self.renumber();
        }
        let seq = self.next;
        self.next = self.next.saturating_add(1);
        self.order.insert(seq, message.topic.clone());
        self.by_topic.insert(message.topic.clone(), (seq, message));
        out.stored = true;
        out
    }

    /// Remove a retida de um tópico; `true` se existia.
    pub fn clear_topic(&mut self, topic: &str) -> bool {
        match self.by_topic.remove(topic) {
            Some((seq, _)) => {
                self.order.remove(&seq);
                true
            }
            None => false,
        }
    }

    /// Retidas cujo tópico casa com `filter`, da mais antiga à mais recente.
    ///
    /// Custo linear no número de tópicos retidos (limitado por `capacity`).
    pub fn matching(&self, filter: &Filter) -> Vec<Arc<Message>> {
        self.order
            .values()
            .filter(|topic| filter.matches_topic_str(topic))
            .filter_map(|topic| self.by_topic.get(topic).map(|(_, m)| Arc::clone(m)))
            .collect()
    }

    /// Reatribui contadores compactos preservando a ordem de recência.
    fn renumber(&mut self) {
        let old = std::mem::take(&mut self.order);
        let mut n = 0u64;
        for (_, topic) in old {
            if let Some(entry) = self.by_topic.get_mut(&topic) {
                entry.0 = n;
            }
            self.order.insert(n, topic);
            n = n.saturating_add(1);
        }
        self.next = n;
    }
}

#[cfg(test)]
mod tests {
    use super::super::topic::TopicLimits;
    use super::*;
    use serde_json::json;

    fn msg(topic: &str, n: i64) -> Arc<Message> {
        Arc::new(Message {
            seq: 0,
            topic: topic.into(),
            payload: serde_json::Value::from(n),
            retain: true,
            ts: 0,
        })
    }

    fn filt(s: &str) -> Filter {
        Filter::new(s, &TopicLimits::default()).expect("filtro")
    }

    fn topics(v: &[Arc<Message>]) -> Vec<&str> {
        v.iter().map(|m| m.topic.as_str()).collect()
    }

    #[test]
    fn set_get_replace_and_clear() {
        let mut s = RetainedStore::new(4);
        assert!(s.is_empty());
        let r = s.set(msg("a/b", 1));
        assert_eq!((r.stored, r.replaced, r.evicted), (true, false, 0));
        let r = s.set(msg("a/b", 2));
        assert_eq!((r.stored, r.replaced, r.evicted), (true, true, 0));
        assert_eq!(s.len(), 1);
        assert_eq!(s.get("a/b").map(|m| m.payload.clone()), Some(json!(2)));
        assert!(s.get("a").is_none());
        assert!(s.clear_topic("a/b"));
        assert!(!s.clear_topic("a/b"));
        assert!(s.is_empty());
        assert_eq!(s.capacity(), 4);
    }

    #[test]
    fn evicts_the_least_recently_updated_topic() {
        let mut s = RetainedStore::new(2);
        s.set(msg("t/1", 1));
        s.set(msg("t/2", 2));
        // Atualizar t/1 o torna o mais recente; t/2 passa a ser o mais antigo.
        s.set(msg("t/1", 3));
        let r = s.set(msg("t/3", 4));
        assert_eq!((r.stored, r.replaced, r.evicted), (true, false, 1));
        assert!(s.get("t/2").is_none());
        assert!(s.get("t/1").is_some() && s.get("t/3").is_some());
        assert_eq!(s.len(), 2);
    }

    #[test]
    fn zero_capacity_disables_retention() {
        let mut s = RetainedStore::new(0);
        let r = s.set(msg("a", 1));
        assert_eq!(r, RetainedSet::default());
        assert!(s.is_empty());
    }

    #[test]
    fn matching_applies_wildcards_and_system_rule_in_age_order() {
        let mut s = RetainedStore::new(10);
        for (t, n) in [("a/b", 1), ("a/c", 2), ("x/y", 3), ("$SYS/up", 4), ("a", 5)] {
            s.set(msg(t, n));
        }
        assert_eq!(topics(&s.matching(&filt("a/+"))), ["a/b", "a/c"]);
        assert_eq!(topics(&s.matching(&filt("a/#"))), ["a/b", "a/c", "a"]);
        assert_eq!(topics(&s.matching(&filt("#"))), ["a/b", "a/c", "x/y", "a"]);
        assert_eq!(topics(&s.matching(&filt("$SYS/#"))), ["$SYS/up"]);
        assert!(s.matching(&filt("nada/+")).is_empty());
        // Reatualizar move para o fim da ordem.
        s.set(msg("a/b", 9));
        assert_eq!(topics(&s.matching(&filt("a/+"))), ["a/c", "a/b"]);
    }

    #[test]
    fn counter_wraparound_renumbers_without_losing_order() {
        let mut s = RetainedStore::new(5);
        s.set(msg("a", 1));
        s.set(msg("b", 2));
        s.next = u64::MAX;
        s.set(msg("c", 3));
        s.set(msg("d", 4));
        assert_eq!(topics(&s.matching(&filt("#"))), ["a", "b", "c", "d"]);
        assert_eq!(s.len(), 4);
        s.set(msg("a", 5));
        assert_eq!(topics(&s.matching(&filt("#"))), ["b", "c", "d", "a"]);
    }
}
