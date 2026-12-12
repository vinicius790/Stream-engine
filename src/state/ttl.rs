//! Estado com expiração temporal (Time-To-Live), estilo `StateTtlConfig` do Flink.
//!
//! O tempo é sempre fornecido pelo chamador (`now_ms`), o que mantém o
//! comportamento determinístico em testes e replays.

use std::collections::HashMap;
use std::hash::Hash;
use std::time::Duration;

/// Política de atualização do prazo de expiração.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TtlUpdateType {
    /// TTL desativado: entradas nunca expiram.
    Disabled,
    /// O prazo é renovado na criação e em cada escrita.
    #[default]
    OnCreateAndWrite,
    /// O prazo é renovado na criação, em cada escrita e em cada leitura.
    OnReadAndWrite,
}

/// Estado chave→valor cujas entradas expiram `ttl` ms após a última renovação.
///
/// Entradas expiradas nunca são retornadas por [`TtlValueState::get`]; a
/// memória é liberada de forma preguiçosa (na leitura) ou em lote com
/// [`TtlValueState::cleanup`].
#[derive(Debug, Clone)]
pub struct TtlValueState<K, V> {
    data: HashMap<K, (V, i64)>,
    ttl_ms: i64,
    update_type: TtlUpdateType,
}

impl<K: Eq + Hash, V> TtlValueState<K, V> {
    /// Cria o estado com o TTL e a política de renovação dados.
    pub fn new(ttl: Duration, update_type: TtlUpdateType) -> Self {
        Self {
            data: HashMap::new(),
            ttl_ms: i64::try_from(ttl.as_millis()).unwrap_or(i64::MAX),
            update_type,
        }
    }

    /// Política de renovação configurada.
    pub fn update_type(&self) -> TtlUpdateType {
        self.update_type
    }

    fn deadline(&self, now_ms: i64) -> i64 {
        match self.update_type {
            TtlUpdateType::Disabled => i64::MAX,
            _ => now_ms.saturating_add(self.ttl_ms),
        }
    }

    fn is_expired(&self, expires_at: i64, now_ms: i64) -> bool {
        self.update_type != TtlUpdateType::Disabled && now_ms >= expires_at
    }

    /// Lê o valor de `key` se ainda não tiver expirado em `now_ms`.
    ///
    /// Com [`TtlUpdateType::OnReadAndWrite`] a leitura renova o prazo; uma
    /// entrada expirada é removida.
    pub fn get(&mut self, key: &K, now_ms: i64) -> Option<&V> {
        let expired = match self.data.get(key) {
            None => return None,
            Some(&(_, expires_at)) => self.is_expired(expires_at, now_ms),
        };
        if expired {
            self.data.remove(key);
            return None;
        }
        let renew = self.update_type == TtlUpdateType::OnReadAndWrite;
        let deadline = self.deadline(now_ms);
        let entry = self.data.get_mut(key)?;
        if renew {
            entry.1 = deadline;
        }
        Some(&entry.0)
    }

    /// Insere/atualiza `key`, (re)definindo o prazo a partir de `now_ms`.
    pub fn insert(&mut self, key: K, value: V, now_ms: i64) -> Option<V> {
        let deadline = self.deadline(now_ms);
        self.data.insert(key, (value, deadline)).map(|(v, _)| v)
    }

    /// Remove `key` (expirada ou não).
    pub fn remove(&mut self, key: &K) -> Option<V> {
        self.data.remove(key).map(|(v, _)| v)
    }

    /// Remove todas as entradas expiradas em `now_ms`; retorna quantas saíram.
    pub fn cleanup(&mut self, now_ms: i64) -> usize {
        let before = self.data.len();
        let disabled = self.update_type == TtlUpdateType::Disabled;
        self.data
            .retain(|_, (_, expires_at)| disabled || now_ms < *expires_at);
        before - self.data.len()
    }

    /// Número de entradas armazenadas (pode incluir expiradas ainda não limpas).
    pub fn len(&self) -> usize {
        self.data.len()
    }

    /// Se não há entradas armazenadas.
    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ttl_entries_expire_and_are_cleaned() {
        let mut s = TtlValueState::new(Duration::from_millis(100), TtlUpdateType::OnCreateAndWrite);
        s.insert("a", 1, 0);
        s.insert("b", 2, 50);
        assert_eq!(s.get(&"a", 99), Some(&1));
        assert_eq!(s.get(&"a", 100), None, "expira em now >= criação + ttl");
        assert_eq!(s.len(), 1, "leitura de expirada remove a entrada");
        assert_eq!(s.cleanup(150), 1);
        assert!(s.is_empty());
    }

    #[test]
    fn ttl_read_renews_only_with_on_read_and_write() {
        let mut rw = TtlValueState::new(Duration::from_millis(100), TtlUpdateType::OnReadAndWrite);
        rw.insert("k", 1, 0);
        assert_eq!(rw.get(&"k", 90), Some(&1)); // renova até 190
        assert_eq!(rw.get(&"k", 180), Some(&1));

        let mut cw =
            TtlValueState::new(Duration::from_millis(100), TtlUpdateType::OnCreateAndWrite);
        cw.insert("k", 1, 0);
        assert_eq!(cw.get(&"k", 90), Some(&1));
        assert_eq!(cw.get(&"k", 180), None);
    }

    #[test]
    fn ttl_disabled_never_expires() {
        let mut s = TtlValueState::new(Duration::from_millis(1), TtlUpdateType::Disabled);
        s.insert(1u32, "v", 0);
        assert_eq!(s.get(&1, i64::MAX), Some(&"v"));
        assert_eq!(s.cleanup(i64::MAX), 0);
        assert_eq!(s.remove(&1), Some("v"));
    }
}
