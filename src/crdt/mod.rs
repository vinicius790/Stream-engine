//! CRDTs baseados em estado (com mutadores delta) para estado chaveado
//! active-active.
//!
//! Todos os tipos implementam [`Crdt`]: `merge` é comutativo, associativo e
//! idempotente (junção em um semirreticulado), logo réplicas convergem sob
//! qualquer ordem de entrega, com duplicatas e reordenação. Mutadores locais
//! devolvem um *delta* do mesmo tipo do estado; entregá-lo a outra réplica é
//! simplesmente `merge` (veja [`DeltaCrdt::merge_delta`]) e deltas podem ser
//! agrupados com [`DeltaBuffer`].
//!
//! Tipos: [`GCounter`], [`PNCounter`], [`LWWRegister`], [`MVRegister`],
//! [`ORSet`] (add-wins, sem tombstones, via [`CausalContext`]) e [`ORMap`].
//!
//! Determinismo: timestamps e ids de réplica são injetados pelo chamador.
//!
//! ```text
//! let mut a = ORSet::new();
//! let mut b = ORSet::new();
//! let d = a.add("a", 1u32)?;   // delta
//! b.merge_delta(&d);           // entrega
//! assert_eq!(a, b);
//! ```

mod clock;
mod counter;
mod error;
mod map;
mod register;
mod set;

pub use clock::{CausalContext, Dot, ReplicaId, VersionVector};
pub use counter::{GCounter, PNCounter};
pub use error::{CrdtError, Result};
pub use map::{MapEntry, ORMap};
pub use register::{LWWRegister, LwwEntry, MVRegister, MvEntry};
pub use set::{ORSet, SetEntry, DEFAULT_LIMIT};

use serde::de::DeserializeOwned;
use serde::Serialize;

/// Tamanho máximo aceito ao decodificar um CRDT (64 MiB).
pub const MAX_ENCODED_BYTES: usize = 64 * 1024 * 1024;

/// CRDT baseado em estado.
pub trait Crdt: Clone {
    /// Visão observável do estado.
    type Value;

    /// Junção: comutativa, associativa e idempotente.
    fn merge(&mut self, other: &Self);

    /// Valor observável atual.
    fn value(&self) -> Self::Value;

    /// Canonicaliza um estado não confiável (ex.: recém-desserializado).
    fn normalize(&mut self) {}

    /// Devolve a junção sem alterar `self`.
    fn merged(&self, other: &Self) -> Self {
        let mut out = self.clone();
        out.merge(other);
        out
    }
}

/// Aplicação de deltas: um delta é um estado do mesmo tipo.
pub trait DeltaCrdt: Crdt {
    /// Aplica um delta (equivale a `merge`; idempotente e tolera reordenação).
    fn merge_delta(&mut self, delta: &Self) {
        self.merge(delta);
    }
}

impl<C: Crdt> DeltaCrdt for C {}

/// Acumula deltas pendentes em um único delta (a junção de deltas é um delta).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeltaBuffer<C> {
    acc: Option<C>,
    pending: usize,
}

impl<C> Default for DeltaBuffer<C> {
    fn default() -> Self {
        Self {
            acc: None,
            pending: 0,
        }
    }
}

impl<C: Crdt> DeltaBuffer<C> {
    /// Buffer vazio.
    pub fn new() -> Self {
        Self::default()
    }

    /// Acrescenta um delta (memória limitada ao tamanho da junção).
    pub fn push(&mut self, delta: &C) {
        match self.acc.as_mut() {
            Some(acc) => acc.merge(delta),
            None => self.acc = Some(delta.clone()),
        }
        self.pending = self.pending.saturating_add(1);
    }

    /// Quantidade de deltas acumulados desde o último `take`.
    pub fn pending(&self) -> usize {
        self.pending
    }

    /// `true` se não há nada acumulado.
    pub fn is_empty(&self) -> bool {
        self.acc.is_none()
    }

    /// Retira o delta agrupado e zera o buffer.
    pub fn take(&mut self) -> Option<C> {
        self.pending = 0;
        self.acc.take()
    }
}

/// Serializa em bincode.
pub fn to_bytes<C: Serialize>(c: &C) -> Result<Vec<u8>> {
    bincode::serialize(c).map_err(|e| CrdtError::Codec(e.to_string()))
}

/// Desserializa de bincode (com limite de tamanho) e canonicaliza.
pub fn from_bytes<C: Crdt + DeserializeOwned>(bytes: &[u8]) -> Result<C> {
    if bytes.len() > MAX_ENCODED_BYTES {
        return Err(CrdtError::InputTooLarge {
            len: bytes.len(),
            max: MAX_ENCODED_BYTES,
        });
    }
    let mut c: C = bincode::deserialize(bytes).map_err(|e| CrdtError::Codec(e.to_string()))?;
    c.normalize();
    Ok(c)
}

/// Serializa em JSON.
pub fn to_json<C: Serialize>(c: &C) -> Result<String> {
    serde_json::to_string(c).map_err(|e| CrdtError::Codec(e.to_string()))
}

/// Desserializa de JSON (com limite de tamanho) e canonicaliza.
pub fn from_json<C: Crdt + DeserializeOwned>(s: &str) -> Result<C> {
    if s.len() > MAX_ENCODED_BYTES {
        return Err(CrdtError::InputTooLarge {
            len: s.len(),
            max: MAX_ENCODED_BYTES,
        });
    }
    let mut c: C = serde_json::from_str(s).map_err(|e| CrdtError::Codec(e.to_string()))?;
    c.normalize();
    Ok(c)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buffer_groups_deltas() {
        let mut a = GCounter::new();
        let mut buf = DeltaBuffer::new();
        assert!(buf.is_empty());
        buf.push(&a.inc("a", 1).unwrap());
        buf.push(&a.inc("a", 2).unwrap());
        assert_eq!(buf.pending(), 2);
        let d = buf.take().unwrap();
        assert_eq!(buf.pending(), 0);
        assert!(buf.take().is_none());
        let mut r = GCounter::new();
        r.merge_delta(&d);
        assert_eq!(r, a);
    }

    #[test]
    fn codec_roundtrip_and_limits() {
        let mut s = ORSet::new();
        s.add("a", 5u32).unwrap();
        s.add("b", 6u32).unwrap();
        s.remove(&5);
        let bytes = to_bytes(&s).unwrap();
        let back: ORSet<u32> = from_bytes(&bytes).unwrap();
        assert_eq!(back, s);
        let json = to_json(&s).unwrap();
        let back: ORSet<u32> = from_json(&json).unwrap();
        assert_eq!(back, s);
        assert!(from_bytes::<GCounter>(&[1, 2, 3]).is_err());
        assert!(from_json::<GCounter>("not json").is_err());
    }

    #[test]
    fn merged_does_not_mutate() {
        let mut a = GCounter::new();
        let mut b = GCounter::new();
        a.inc("a", 1).unwrap();
        b.inc("b", 1).unwrap();
        let m = a.merged(&b);
        assert_eq!(m.value(), 2);
        assert_eq!(a.value(), 1);
    }
}
