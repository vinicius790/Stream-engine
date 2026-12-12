//! Fila limitada por assinante, com políticas de estouro.
//!
//! Cada assinante tem sua própria fila de capacidade fixa. Quando ela enche,
//! a [`OverflowPolicy`] decide o que acontece:
//! - `DropOldest`: descarta o item mais antigo e aceita o novo;
//! - `DropNewest`: descarta o item novo (a fila fica como estava);
//! - `Reject`: recusa o item novo com [`RouterError::QueueFull`], para que o
//!   produtor saiba que não houve entrega (contrapressão explícita).

use std::collections::VecDeque;

use super::error::{Result, RouterError};

/// O que fazer quando a fila está cheia.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum OverflowPolicy {
    /// Descarta o item mais antigo para abrir espaço.
    #[default]
    DropOldest,
    /// Descarta o item recém-chegado.
    DropNewest,
    /// Recusa o item recém-chegado com erro.
    Reject,
}

/// Configuração de uma fila de assinante.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueueConfig {
    /// Capacidade máxima (pelo menos 1).
    pub capacity: usize,
    /// Política aplicada quando a fila enche.
    pub overflow: OverflowPolicy,
}

impl Default for QueueConfig {
    fn default() -> Self {
        Self {
            capacity: 256,
            overflow: OverflowPolicy::DropOldest,
        }
    }
}

impl QueueConfig {
    /// Cria uma configuração de fila.
    pub fn new(capacity: usize, overflow: OverflowPolicy) -> Self {
        Self { capacity, overflow }
    }
}

/// Resultado de um `push` que não foi recusado.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PushOutcome {
    /// O item entrou sem descartar nada.
    Enqueued,
    /// O item entrou e o mais antigo foi descartado.
    EvictedOldest,
    /// O item foi descartado e a fila não mudou.
    DroppedNewest,
}

/// Contadores de uma fila.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct QueueStats {
    /// Itens que entraram na fila.
    pub enqueued: u64,
    /// Itens antigos descartados por estouro.
    pub dropped_oldest: u64,
    /// Itens novos descartados por estouro.
    pub dropped_newest: u64,
    /// Itens recusados por estouro (política `Reject`).
    pub rejected: u64,
    /// Maior ocupação já observada.
    pub high_watermark: usize,
}

/// Fila FIFO limitada.
#[derive(Debug, Clone)]
pub struct BoundedQueue<T> {
    config: QueueConfig,
    items: VecDeque<T>,
    stats: QueueStats,
}

impl<T> BoundedQueue<T> {
    /// Cria uma fila; a capacidade deve ser maior que zero.
    pub fn new(config: QueueConfig) -> Result<Self> {
        if config.capacity == 0 {
            return Err(RouterError::InvalidConfig(
                "capacidade da fila deve ser >= 1".into(),
            ));
        }
        Ok(Self {
            config,
            items: VecDeque::new(),
            stats: QueueStats::default(),
        })
    }

    /// Insere um item aplicando a política de estouro.
    ///
    /// Com `Reject` e fila cheia devolve [`RouterError::QueueFull`].
    pub fn push(&mut self, item: T) -> Result<PushOutcome> {
        let mut outcome = PushOutcome::Enqueued;
        if self.items.len() >= self.config.capacity {
            match self.config.overflow {
                OverflowPolicy::DropOldest => {
                    self.items.pop_front();
                    self.stats.dropped_oldest = self.stats.dropped_oldest.saturating_add(1);
                    outcome = PushOutcome::EvictedOldest;
                }
                OverflowPolicy::DropNewest => {
                    self.stats.dropped_newest = self.stats.dropped_newest.saturating_add(1);
                    return Ok(PushOutcome::DroppedNewest);
                }
                OverflowPolicy::Reject => {
                    self.stats.rejected = self.stats.rejected.saturating_add(1);
                    return Err(RouterError::QueueFull {
                        capacity: self.config.capacity,
                    });
                }
            }
        }
        self.items.push_back(item);
        self.stats.enqueued = self.stats.enqueued.saturating_add(1);
        self.stats.high_watermark = self.stats.high_watermark.max(self.items.len());
        Ok(outcome)
    }

    /// Remove e devolve o item mais antigo.
    pub fn pop(&mut self) -> Option<T> {
        self.items.pop_front()
    }

    /// Remove até `max` itens, do mais antigo ao mais novo.
    pub fn drain(&mut self, max: usize) -> Vec<T> {
        let take = max.min(self.items.len());
        self.items.drain(..take).collect()
    }

    /// Olha o item mais antigo sem removê-lo.
    pub fn peek(&self) -> Option<&T> {
        self.items.front()
    }

    /// Descarta todos os itens e devolve quantos eram.
    pub fn clear(&mut self) -> usize {
        let n = self.items.len();
        self.items.clear();
        n
    }

    /// Itens atualmente na fila.
    pub fn len(&self) -> usize {
        self.items.len()
    }

    /// `true` se a fila está vazia.
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// Capacidade configurada.
    pub fn capacity(&self) -> usize {
        self.config.capacity
    }

    /// Configuração da fila.
    pub fn config(&self) -> QueueConfig {
        self.config
    }

    /// Contadores acumulados.
    pub fn stats(&self) -> QueueStats {
        self.stats
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn q(cap: usize, policy: OverflowPolicy) -> BoundedQueue<u32> {
        BoundedQueue::new(QueueConfig::new(cap, policy)).expect("fila")
    }

    #[test]
    fn zero_capacity_is_rejected() {
        let r = BoundedQueue::<u8>::new(QueueConfig::new(0, OverflowPolicy::Reject));
        assert!(matches!(r, Err(RouterError::InvalidConfig(_))));
    }

    #[test]
    fn fifo_order_below_capacity() {
        let mut b = q(3, OverflowPolicy::DropOldest);
        for i in 1..=3 {
            assert_eq!(b.push(i), Ok(PushOutcome::Enqueued));
        }
        assert_eq!(b.peek(), Some(&1));
        assert_eq!(
            (b.pop(), b.pop(), b.pop(), b.pop()),
            (Some(1), Some(2), Some(3), None)
        );
        assert!(b.is_empty());
    }

    #[test]
    fn drop_oldest_keeps_the_latest() {
        let mut b = q(2, OverflowPolicy::DropOldest);
        assert_eq!(b.push(1), Ok(PushOutcome::Enqueued));
        assert_eq!(b.push(2), Ok(PushOutcome::Enqueued));
        assert_eq!(b.push(3), Ok(PushOutcome::EvictedOldest));
        assert_eq!(b.push(4), Ok(PushOutcome::EvictedOldest));
        assert_eq!(b.drain(10), vec![3, 4]);
        let s = b.stats();
        assert_eq!((s.enqueued, s.dropped_oldest, s.dropped_newest), (4, 2, 0));
        assert_eq!(s.high_watermark, 2);
    }

    #[test]
    fn drop_newest_keeps_the_earliest() {
        let mut b = q(2, OverflowPolicy::DropNewest);
        b.push(1).expect("ok");
        b.push(2).expect("ok");
        assert_eq!(b.push(3), Ok(PushOutcome::DroppedNewest));
        assert_eq!(b.push(4), Ok(PushOutcome::DroppedNewest));
        assert_eq!(b.drain(10), vec![1, 2]);
        let s = b.stats();
        assert_eq!((s.enqueued, s.dropped_oldest, s.dropped_newest), (2, 0, 2));
    }

    #[test]
    fn reject_returns_queue_full_and_keeps_contents() {
        let mut b = q(1, OverflowPolicy::Reject);
        assert_eq!(b.push(1), Ok(PushOutcome::Enqueued));
        assert_eq!(b.push(2), Err(RouterError::QueueFull { capacity: 1 }));
        assert_eq!(b.len(), 1);
        assert_eq!(b.pop(), Some(1));
        // Depois de consumir, volta a aceitar.
        assert_eq!(b.push(3), Ok(PushOutcome::Enqueued));
        assert_eq!(b.stats().rejected, 1);
    }

    #[test]
    fn drain_is_bounded_and_ordered() {
        let mut b = q(5, OverflowPolicy::Reject);
        for i in 0..5 {
            b.push(i).expect("ok");
        }
        assert_eq!(b.drain(2), vec![0, 1]);
        assert_eq!(b.drain(0), Vec::<u32>::new());
        assert_eq!(b.drain(usize::MAX), vec![2, 3, 4]);
        assert_eq!(b.len(), 0);
    }

    #[test]
    fn clear_reports_discarded_items() {
        let mut b = q(4, OverflowPolicy::DropOldest);
        b.push(1).expect("ok");
        b.push(2).expect("ok");
        assert_eq!(b.clear(), 2);
        assert_eq!(b.clear(), 0);
        assert_eq!(b.capacity(), 4);
        assert_eq!(b.config().overflow, OverflowPolicy::DropOldest);
    }

    #[test]
    fn defaults_are_sane() {
        let c = QueueConfig::default();
        assert_eq!((c.capacity, c.overflow), (256, OverflowPolicy::DropOldest));
        assert_eq!(OverflowPolicy::default(), OverflowPolicy::DropOldest);
    }
}
