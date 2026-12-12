//! `reduce`: fold incremental por chave (estilo Flink `KeyedStream::reduce`).

use std::collections::BTreeMap;

use crate::types::Record;

/// Reduz todos os records de cada chave a um único record (saída final).
///
/// O resultado herda o maior `event_time` e o maior `offset` vistos para a
/// chave (seguro para commit at-least-once). Saída ordenada por chave.
pub fn reduce_by_key<K, V, F>(records: Vec<Record<K, V>>, f: F) -> Vec<Record<K, V>>
where
    K: Ord + Clone,
    F: Fn(V, V) -> V,
{
    let mut acc: BTreeMap<K, Record<K, V>> = BTreeMap::new();
    for r in records {
        let merged = match acc.remove(&r.key) {
            None => r,
            Some(prev) => merge(prev, r, &f),
        };
        acc.insert(merged.key.clone(), merged);
    }
    acc.into_values().collect()
}

/// Variante "rolling": emite o valor reduzido corrente a cada record de entrada
/// (semântica de stream do Flink). Preserva a ordem de chegada.
pub fn rolling_reduce<K, V, F>(records: Vec<Record<K, V>>, f: F) -> Vec<Record<K, V>>
where
    K: Ord + Clone,
    V: Clone,
    F: Fn(V, V) -> V,
{
    let mut acc: BTreeMap<K, Record<K, V>> = BTreeMap::new();
    let mut out = Vec::new();
    for r in records {
        let merged = match acc.remove(&r.key) {
            None => r,
            Some(prev) => merge(prev, r, &f),
        };
        out.push(merged.clone());
        acc.insert(merged.key.clone(), merged);
    }
    out
}

/// Fold com acumulador de tipo diferente (`init` por chave).
pub fn fold_by_key<K, V, A, I, F>(records: Vec<Record<K, V>>, init: I, f: F) -> Vec<Record<K, A>>
where
    K: Ord + Clone,
    I: Fn() -> A,
    F: Fn(A, V) -> A,
{
    let mut acc: BTreeMap<K, Record<K, A>> = BTreeMap::new();
    for r in records {
        let prev = acc
            .remove(&r.key)
            .unwrap_or_else(|| Record::new(r.key.clone(), init(), r.event_time, r.offset));
        let next = Record {
            key: r.key,
            value: f(prev.value, r.value),
            event_time: prev.event_time.max(r.event_time),
            offset: prev.offset.max(r.offset),
        };
        acc.insert(next.key.clone(), next);
    }
    acc.into_values().collect()
}

fn merge<K, V, F: Fn(V, V) -> V>(prev: Record<K, V>, r: Record<K, V>, f: &F) -> Record<K, V> {
    Record {
        event_time: prev.event_time.max(r.event_time),
        offset: prev.offset.max(r.offset),
        value: f(prev.value, r.value),
        key: r.key,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Offset;

    fn recs() -> Vec<Record<&'static str, i64>> {
        vec![
            Record::new("b", 1, 10, Offset::new(0, 0)),
            Record::new("a", 2, 30, Offset::new(0, 1)),
            Record::new("b", 3, 20, Offset::new(0, 2)),
            Record::new("a", 4, 5, Offset::new(0, 3)),
        ]
    }

    #[test]
    fn reduce_sums_per_key_and_keeps_max_meta() {
        let out = reduce_by_key(recs(), |x, y| x + y);
        assert_eq!(out.len(), 2);
        assert_eq!((out[0].key, out[0].value, out[0].event_time), ("a", 6, 30));
        assert_eq!(out[0].offset, Offset::new(0, 3));
        assert_eq!((out[1].key, out[1].value, out[1].event_time), ("b", 4, 20));
    }

    #[test]
    fn reduce_empty() {
        let out: Vec<Record<&str, i64>> = reduce_by_key(vec![], |x, y| x + y);
        assert!(out.is_empty());
    }

    #[test]
    fn rolling_emits_running_values() {
        let out = rolling_reduce(recs(), |x, y| x.max(y));
        let vals: Vec<_> = out.iter().map(|r| (r.key, r.value)).collect();
        assert_eq!(vals, vec![("b", 1), ("a", 2), ("b", 3), ("a", 4)]);
    }

    #[test]
    fn fold_counts() {
        let out = fold_by_key(recs(), || 0usize, |n, _| n + 1);
        assert_eq!(out.iter().map(|r| r.value).collect::<Vec<_>>(), vec![2, 2]);
    }
}
