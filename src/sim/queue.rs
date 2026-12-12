//! Fila de eventos ordenada por tempo virtual, com desempate determinístico.

use std::cmp::{Ordering, Reverse};
use std::collections::BinaryHeap;

use super::{Result, SimError, Time};

#[derive(Debug, Clone)]
struct Entry<T> {
    time: Time,
    seq: u64,
    item: T,
}

impl<T> PartialEq for Entry<T> {
    fn eq(&self, other: &Self) -> bool {
        self.time == other.time && self.seq == other.seq
    }
}
impl<T> Eq for Entry<T> {}
impl<T> PartialOrd for Entry<T> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl<T> Ord for Entry<T> {
    fn cmp(&self, other: &Self) -> Ordering {
        (self.time, self.seq).cmp(&(other.time, other.seq))
    }
}

/// Fila de prioridade por `(tempo, ordem de inserção)` com capacidade limitada.
#[derive(Debug, Clone)]
pub struct EventQueue<T> {
    heap: BinaryHeap<Reverse<Entry<T>>>,
    seq: u64,
    capacity: usize,
}

impl<T> EventQueue<T> {
    /// Cria a fila com no máximo `capacity` eventos pendentes.
    pub fn new(capacity: usize) -> Self {
        Self {
            heap: BinaryHeap::new(),
            seq: 0,
            capacity,
        }
    }

    /// Agenda `item` para o instante `time`. Falha se a fila estiver cheia.
    pub fn push(&mut self, time: Time, item: T) -> Result<()> {
        if self.heap.len() >= self.capacity {
            return Err(SimError::LimitExceeded("fila de eventos cheia"));
        }
        let seq = self.seq;
        self.seq = self.seq.wrapping_add(1);
        self.heap.push(Reverse(Entry { time, seq, item }));
        Ok(())
    }

    /// Remove e devolve o próximo evento (menor tempo; empate pela inserção).
    pub fn pop(&mut self) -> Option<(Time, T)> {
        self.heap.pop().map(|Reverse(e)| (e.time, e.item))
    }

    /// Tempo do próximo evento, se houver.
    pub fn peek_time(&self) -> Option<Time> {
        self.heap.peek().map(|Reverse(e)| e.time)
    }

    /// Número de eventos pendentes.
    pub fn len(&self) -> usize {
        self.heap.len()
    }

    /// Verdadeiro se não há eventos pendentes.
    pub fn is_empty(&self) -> bool {
        self.heap.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ordena_por_tempo_e_insercao() {
        let mut q = EventQueue::new(10);
        q.push(5, "c").unwrap();
        q.push(1, "a").unwrap();
        q.push(5, "d").unwrap();
        q.push(3, "b").unwrap();
        assert_eq!(q.len(), 4);
        assert_eq!(q.peek_time(), Some(1));
        let ordem: Vec<_> = std::iter::from_fn(|| q.pop()).collect();
        assert_eq!(ordem, vec![(1, "a"), (3, "b"), (5, "c"), (5, "d")]);
        assert!(q.is_empty());
        assert_eq!(q.pop(), None);
        assert_eq!(q.peek_time(), None);
    }

    #[test]
    fn respeita_capacidade() {
        let mut q = EventQueue::new(2);
        q.push(1, 1).unwrap();
        q.push(2, 2).unwrap();
        assert!(matches!(q.push(3, 3), Err(SimError::LimitExceeded(_))));
        q.pop();
        assert!(q.push(3, 3).is_ok());
    }
}
