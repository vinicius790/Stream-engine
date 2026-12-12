//! Tipos fundamentais: registros, offsets e elementos de controle.
//!
//! Este módulo define os blocos básicos da engine de streaming:
//! - [`Offset`]: Coordenada de particionamento e deslocamento em tópicos.
//! - [`Record`]: Tupla canônica contendo chave, valor, timestamp de evento e offset.
//! - [`WindowResult`]: Resultado emitido pelo fechamento de uma janela temporal.
//! - [`StreamElement`]: Protocolo unificado de fluxo transportando dados e sinais de controle
//!   (barreiras de checkpoint e watermarks).

use std::fmt;

/// Coordenada de leitura em tópicos particionados (`(partition, offset)`).
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Default,
    serde::Serialize,
    serde::Deserialize,
)]
pub struct Offset {
    pub partition: u32,
    pub offset: u64,
}

impl Offset {
    /// Cria uma nova coordenada de partição e offset.
    pub const fn new(partition: u32, offset: u64) -> Self {
        Self { partition, offset }
    }

    /// Retorna o offset zero para uma determinada partição.
    pub const fn zero(partition: u32) -> Self {
        Self {
            partition,
            offset: 0,
        }
    }

    /// Retorna o próximo offset na mesma partição (`offset + 1`, saturando em `u64::MAX`).
    pub const fn next(self) -> Self {
        Self {
            partition: self.partition,
            offset: self.offset.saturating_add(1),
        }
    }
}

impl fmt::Display for Offset {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "p{}:{}", self.partition, self.offset)
    }
}

impl From<(u32, u64)> for Offset {
    fn from((partition, offset): (u32, u64)) -> Self {
        Self::new(partition, offset)
    }
}

impl From<Offset> for (u32, u64) {
    fn from(offset: Offset) -> Self {
        (offset.partition, offset.offset)
    }
}

/// Registro canônico de fluxo com chave, valor, timestamp de evento e offset de origem.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Record<K, V> {
    pub key: K,
    pub value: V,
    pub event_time: i64,
    pub offset: Offset,
}

impl<K, V> Record<K, V> {
    /// Constrói um novo registro.
    pub fn new(key: K, value: V, event_time: i64, offset: Offset) -> Self {
        Self {
            key,
            value,
            event_time,
            offset,
        }
    }

    /// Aplica uma função de transformação ao valor, mantendo chave, timestamp e offset.
    pub fn map_value<U>(self, f: impl FnOnce(V) -> U) -> Record<K, U> {
        Record {
            key: self.key,
            value: f(self.value),
            event_time: self.event_time,
            offset: self.offset,
        }
    }

    /// Aplica uma projeção à chave a partir de uma referência a ela.
    pub fn map_key<U>(self, f: impl FnOnce(&K) -> U) -> Record<U, V> {
        Record {
            key: f(&self.key),
            value: self.value,
            event_time: self.event_time,
            offset: self.offset,
        }
    }

    /// Aplica uma transformação consumindo a chave (`by-value`).
    pub fn map_key_owned<U>(self, f: impl FnOnce(K) -> U) -> Record<U, V> {
        Record {
            key: f(self.key),
            value: self.value,
            event_time: self.event_time,
            offset: self.offset,
        }
    }

    /// Decompõe o registro em seus componentes fundamentais `(chave, valor, event_time, offset)`.
    pub fn into_parts(self) -> (K, V, i64, Offset) {
        (self.key, self.value, self.event_time, self.offset)
    }
}

/// Resultado emitido no fechamento ou trigger de uma janela temporal.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WindowResult<K, A> {
    pub key: K,
    pub window_start: i64,
    pub window_end: i64,
    pub aggregate: A,
    pub max_offset: Offset,
}

impl<K, A> WindowResult<K, A> {
    /// Constrói um novo resultado de janela.
    pub fn new(
        key: K,
        window_start: i64,
        window_end: i64,
        aggregate: A,
        max_offset: Offset,
    ) -> Self {
        Self {
            key,
            window_start,
            window_end,
            aggregate,
            max_offset,
        }
    }

    /// Retorna a duração da janela em milissegundos (`window_end - window_start`).
    pub fn duration(&self) -> i64 {
        self.window_end - self.window_start
    }

    /// Transforma o valor agregado da janela.
    pub fn map_aggregate<B>(self, f: impl FnOnce(A) -> B) -> WindowResult<K, B> {
        WindowResult {
            key: self.key,
            window_start: self.window_start,
            window_end: self.window_end,
            aggregate: f(self.aggregate),
            max_offset: self.max_offset,
        }
    }
}

/// Unificação canônica do protocolo de elementos transitando no pipeline.
///
/// Pode conter dados de aplicação ([`Record`]) ou sinais de controle
/// de fluxo (`CheckpointBarrier` e `Watermark`).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum StreamElement<K, V> {
    /// Registro de dados regular.
    Record(Record<K, V>),
    /// Barreira de checkpoint Chandy-Lamport com identificador do snapshot.
    CheckpointBarrier(u64),
    /// Sinal de watermark de tempo de evento indicando avanço temporal monotônico.
    Watermark(i64),
}

impl<K, V> StreamElement<K, V> {
    /// Cria um novo elemento de dados a partir de um `Record`.
    pub fn from_record(record: Record<K, V>) -> Self {
        StreamElement::Record(record)
    }

    /// Retorna `true` se este elemento for um registro regular de dados.
    pub fn is_record(&self) -> bool {
        matches!(self, StreamElement::Record(_))
    }

    /// Retorna `true` se este elemento for uma barreira de checkpoint.
    pub fn is_checkpoint_barrier(&self) -> bool {
        matches!(self, StreamElement::CheckpointBarrier(_))
    }

    /// Retorna `true` se este elemento for um sinal de watermark.
    pub fn is_watermark(&self) -> bool {
        matches!(self, StreamElement::Watermark(_))
    }

    /// Retorna referência ao registro interno, se for `StreamElement::Record`.
    pub fn as_record(&self) -> Option<&Record<K, V>> {
        match self {
            StreamElement::Record(r) => Some(r),
            _ => None,
        }
    }

    /// Retorna referência mutável ao registro interno, se for `StreamElement::Record`.
    pub fn as_record_mut(&mut self) -> Option<&mut Record<K, V>> {
        match self {
            StreamElement::Record(r) => Some(r),
            _ => None,
        }
    }

    /// Consome o elemento e extrai o `Record`, caso seja uma variante de dados.
    pub fn into_record(self) -> Option<Record<K, V>> {
        match self {
            StreamElement::Record(r) => Some(r),
            _ => None,
        }
    }

    /// Retorna o ID da barreira de checkpoint se for `StreamElement::CheckpointBarrier`.
    pub fn checkpoint_barrier(&self) -> Option<u64> {
        match self {
            StreamElement::CheckpointBarrier(id) => Some(*id),
            _ => None,
        }
    }

    /// Retorna o timestamp de tempo de evento do watermark se for `StreamElement::Watermark`.
    pub fn watermark(&self) -> Option<i64> {
        match self {
            StreamElement::Watermark(ts) => Some(*ts),
            _ => None,
        }
    }

    /// Transforma o registro contido, preservando barreiras e watermarks.
    pub fn map_record<K2, V2>(
        self,
        f: impl FnOnce(Record<K, V>) -> Record<K2, V2>,
    ) -> StreamElement<K2, V2> {
        match self {
            StreamElement::Record(r) => StreamElement::Record(f(r)),
            StreamElement::CheckpointBarrier(id) => StreamElement::CheckpointBarrier(id),
            StreamElement::Watermark(ts) => StreamElement::Watermark(ts),
        }
    }
}

impl<K, V> From<Record<K, V>> for StreamElement<K, V> {
    fn from(record: Record<K, V>) -> Self {
        StreamElement::Record(record)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_offset_display_and_operations() {
        let o = Offset::new(2, 42);
        assert_eq!(format!("{o}"), "p2:42");
        assert_eq!(o.partition, 2);
        assert_eq!(o.offset, 42);

        let next = o.next();
        assert_eq!(next, Offset::new(2, 43));
        assert_eq!(Offset::zero(3), Offset::new(3, 0));

        let tuple: (u32, u64) = o.into();
        assert_eq!(tuple, (2, 42));
        assert_eq!(Offset::from((1, 99)), Offset::new(1, 99));

        assert!(Offset::new(0, 1) < Offset::new(0, 2));
    }

    #[test]
    fn offset_next_saturates_without_panic() {
        assert_eq!(Offset::new(1, u64::MAX).next(), Offset::new(1, u64::MAX));
    }

    #[test]
    fn test_record_manipulations() {
        let r = Record::new("key1".to_string(), 100i32, 1000i64, Offset::new(0, 5));
        assert_eq!(r.key, "key1");
        assert_eq!(r.value, 100);
        assert_eq!(r.event_time, 1000);
        assert_eq!(r.offset, Offset::new(0, 5));

        // map_value
        let mapped_val = r.clone().map_value(|v| v * 2);
        assert_eq!(mapped_val.value, 200);
        assert_eq!(mapped_val.key, "key1");

        // map_key (&K)
        let mapped_key = r.clone().map_key(|k| k.len());
        assert_eq!(mapped_key.key, 4);
        assert_eq!(mapped_key.value, 100);

        // map_key_owned (K)
        let mapped_key_owned = r.clone().map_key_owned(|k| format!("{k}_mod"));
        assert_eq!(mapped_key_owned.key, "key1_mod");

        // into_parts
        let (k, v, t, o) = r.into_parts();
        assert_eq!(k, "key1");
        assert_eq!(v, 100);
        assert_eq!(t, 1000);
        assert_eq!(o, Offset::new(0, 5));
    }

    #[test]
    fn test_window_result() {
        let wr = WindowResult::new("k".to_string(), 1000, 2000, 42i64, Offset::new(0, 10));
        assert_eq!(wr.duration(), 1000);
        assert_eq!(wr.key, "k");
        assert_eq!(wr.aggregate, 42);
        assert_eq!(wr.max_offset, Offset::new(0, 10));

        let wr_mapped = wr.map_aggregate(|a| format!("count={a}"));
        assert_eq!(wr_mapped.aggregate, "count=42");
    }

    #[test]
    fn test_stream_element_protocol() {
        let rec = Record::new("k", "v", 500, Offset::new(0, 1));
        let elem_rec: StreamElement<&str, &str> = StreamElement::from(rec.clone());
        assert!(elem_rec.is_record());
        assert!(!elem_rec.is_checkpoint_barrier());
        assert!(!elem_rec.is_watermark());
        assert_eq!(elem_rec.as_record(), Some(&rec));
        assert_eq!(elem_rec.into_record(), Some(rec.clone()));

        let barrier: StreamElement<&str, &str> = StreamElement::CheckpointBarrier(42);
        assert!(barrier.is_checkpoint_barrier());
        assert_eq!(barrier.checkpoint_barrier(), Some(42));
        assert!(!barrier.is_record());
        assert_eq!(barrier.watermark(), None);

        let wm: StreamElement<&str, &str> = StreamElement::Watermark(12345);
        assert!(wm.is_watermark());
        assert_eq!(wm.watermark(), Some(12345));
        assert_eq!(wm.checkpoint_barrier(), None);

        // map_record preserva barreiras e watermarks
        let mapped_wm: StreamElement<&str, usize> = wm.map_record(|r| r.map_value(|v| v.len()));
        assert_eq!(mapped_wm, StreamElement::Watermark(12345));

        let elem_rec2: StreamElement<&str, &str> = StreamElement::from_record(rec);
        let mapped_rec = elem_rec2.map_record(|r| r.map_value(|v| v.len()));
        assert_eq!(
            mapped_rec,
            StreamElement::Record(Record::new("k", 1, 500, Offset::new(0, 1)))
        );
    }

    #[test]
    fn test_serde_roundtrips() {
        let offset = Offset::new(1, 10);
        let serialized = serde_json::to_string(&offset).unwrap();
        let deserialized: Offset = serde_json::from_str(&serialized).unwrap();
        assert_eq!(offset, deserialized);

        let record = Record::new("item".to_string(), 99, 1234, offset);
        let ser_rec = serde_json::to_string(&record).unwrap();
        let de_rec: Record<String, i32> = serde_json::from_str(&ser_rec).unwrap();
        assert_eq!(record, de_rec);

        let wr = WindowResult::new("item".to_string(), 0, 1000, 99, offset);
        let ser_wr = serde_json::to_string(&wr).unwrap();
        let de_wr: WindowResult<String, i32> = serde_json::from_str(&ser_wr).unwrap();
        assert_eq!(wr, de_wr);

        let elem: StreamElement<String, i32> = StreamElement::Record(record);
        let ser_elem = serde_json::to_string(&elem).unwrap();
        let de_elem: StreamElement<String, i32> = serde_json::from_str(&ser_elem).unwrap();
        assert_eq!(elem, de_elem);
    }
}
