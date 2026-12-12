//! Operadores do task graph: map, filter, key_by, windows, union, connect, coGroup, CEP, sketches, changelog, temporal join, top-N, dedup, timer wheel e triggers.

mod async_io;
pub mod cep;
pub mod changelog;
mod cogroup;
mod connect;
pub mod count_window;
pub mod dedup;
pub mod dynamic_filter;
mod join;
pub mod match_recognize;
mod process;
mod reduce;
pub mod saba;
pub mod session;
mod side_output;
pub mod sketches;
pub mod sliding;
pub mod temporal_join;
pub mod timer_wheel;
pub mod top_n;
pub mod trigger_evictor;
mod union;
mod window;

pub use async_io::{
    never, ready_after, AsyncEntrySnapshot, AsyncIo, AsyncIoSnapshot, AsyncLookup, AsyncResult,
    Backpressure, OutputMode,
};
pub use cep::*;
pub use changelog::*;
pub use cogroup::{
    cogroup_tumbling, CoGroupBucketSnapshot, CoGroupResult, CoGroupWindowSnapshot, WindowedCoGroup,
};
pub use connect::{connect, CoElement, CoProcessFunction, ConnectedStreams};
pub use count_window::CountWindow;
pub use dedup::*;
pub use join::{
    IntervalJoin, IntervalJoinBufferedSnapshot, IntervalJoinSnapshot, JoinedPair,
};
pub use process::{
    Context as ProcessContext, KeyedProcessFunction, KeyedProcessOperator, ManualClock,
    ProcessingClock, SystemClock, TimeDomain, TimerService,
};
pub use reduce::{fold_by_key, reduce_by_key, rolling_reduce};
pub use saba::{
    MinMax, NaiveSlidingWindow, RunningStats, SabaKeySnapshot, SabaSlidingWindow,
    SabaWindowSnapshot, TwoStacksQueue, TwoStacksWindowAccumulator,
};
pub use session::{SessionStateEntry, SessionWindow};
pub use side_output::{
    classify as classify_lateness, route_late, route_late_bounded, route_record, LatePolicy,
    Lateness, SideOutputItem, SideOutputResult,
};
pub use sketches::*;
pub use sliding::SlidingWindow;
pub use temporal_join::*;
pub use timer_wheel::*;
pub use top_n::*;
pub use trigger_evictor::*;
pub use union::{union_by_event_time, union_concat};
pub use window::{AggregateFn, BackedTumblingWindow, TumblingWindow, ValueAsI64, WindowAcc};

use crate::types::Record;

/// map: transforma o valor de cada record (key, event_time e offset preservados).
pub fn map_records<K, V, U, F>(records: Vec<Record<K, V>>, f: F) -> Vec<Record<K, U>>
where
    F: Fn(V) -> U,
{
    records.into_iter().map(|r| r.map_value(&f)).collect()
}

/// filter: mantém só os records que satisfazem `pred`.
pub fn filter_records<K, V, F>(records: Vec<Record<K, V>>, pred: F) -> Vec<Record<K, V>>
where
    F: Fn(&Record<K, V>) -> bool,
{
    records.into_iter().filter(|r| pred(r)).collect()
}

/// keyBy: re-chaveia cada record a partir da chave atual.
pub fn key_by_records<K, V, NK, F>(records: Vec<Record<K, V>>, f: F) -> Vec<Record<NK, V>>
where
    F: Fn(&K) -> NK,
{
    records.into_iter().map(|r| r.map_key(&f)).collect()
}

/// flatMap: cada record vira 0..N records (mesma key/event_time/offset).
pub fn flat_map<K, V, U, I, F>(records: Vec<Record<K, V>>, f: F) -> Vec<Record<K, U>>
where
    K: Clone,
    F: Fn(V) -> I,
    I: IntoIterator<Item = U>,
{
    records
        .into_iter()
        .flat_map(|r| {
            let (k, et, off) = (r.key, r.event_time, r.offset);
            f(r.value)
                .into_iter()
                .map(move |u| Record::new(k.clone(), u, et, off))
                .collect::<Vec<_>>()
        })
        .collect()
}

/// Alias didático (Flink-like) de [`map_records`].
pub fn map<K, V, U, F>(records: Vec<Record<K, V>>, f: F) -> Vec<Record<K, U>>
where
    F: Fn(V) -> U,
{
    map_records(records, f)
}

/// Alias didático (Flink-like) de [`filter_records`].
pub fn filter<K, V, F>(records: Vec<Record<K, V>>, pred: F) -> Vec<Record<K, V>>
where
    F: Fn(&Record<K, V>) -> bool,
{
    filter_records(records, pred)
}

/// Alias didático (Flink-like) de [`key_by_records`].
pub fn key_by<K, V, NK, F>(records: Vec<Record<K, V>>, f: F) -> Vec<Record<NK, V>>
where
    F: Fn(&K) -> NK,
{
    key_by_records(records, f)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Offset;

    #[test]
    fn map_filter_key_by() {
        let recs = vec![
            Record::new("u1", 1, 100, Offset::new(0, 0)),
            Record::new("u2", 2, 100, Offset::new(0, 1)),
            Record::new("u1", 3, 100, Offset::new(0, 2)),
        ];
        let mapped = map(recs, |v| v * 10);
        let filtered = filter(mapped, |r| r.value >= 20);
        assert_eq!(filtered.len(), 2);
        let keyed = key_by(filtered, |k| format!("k:{k}"));
        assert!(keyed.iter().any(|r| r.key == "k:u2"));
    }

    #[test]
    fn flat_map_splits() {
        let recs = vec![Record::new("d", "a b c".to_string(), 1, Offset::new(0, 7))];
        let out = flat_map(recs, |s| s.split(' ').map(String::from).collect::<Vec<_>>());
        assert_eq!(out.len(), 3);
        assert!(out.iter().all(|r| r.offset == Offset::new(0, 7)));
    }
}
