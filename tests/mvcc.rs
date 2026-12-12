//! Testes de integração do módulo `mvcc`: anomalias evitadas e segurança do GC.

use std::ops::Bound;
use std::thread;

use stream_engine::mvcc::{MvccConfig, MvccError, MvccStore, Oracle, SharedStore, Ts};

fn commit_kv(s: &mut MvccStore, k: &[u8], v: &[u8]) -> Ts {
    let t = s.begin().unwrap();
    s.put(t, k, v).unwrap();
    s.commit(t).unwrap()
}

fn num(v: Vec<u8>) -> u64 {
    let mut b = [0u8; 8];
    b.copy_from_slice(&v);
    u64::from_le_bytes(b)
}

#[test]
fn dirty_read_is_prevented() {
    let mut s = MvccStore::default();
    commit_kv(&mut s, b"x", b"clean");
    let writer = s.begin().unwrap();
    s.put(writer, b"x", b"dirty").unwrap();
    let reader = s.begin().unwrap();
    assert_eq!(s.get(reader, b"x").unwrap(), Some(b"clean".to_vec()));
    let snap = s.snapshot().unwrap();
    assert_eq!(s.get(snap, b"x").unwrap(), Some(b"clean".to_vec()));
    s.abort(writer).unwrap();
    assert_eq!(s.get_committed(b"x"), Some(b"clean".to_vec()));
}

#[test]
fn lost_update_is_prevented() {
    let mut s = MvccStore::default();
    commit_kv(&mut s, b"bal", &100u64.to_le_bytes());
    let t1 = s.begin().unwrap();
    let t2 = s.begin().unwrap();
    let r1 = num(s.get(t1, b"bal").unwrap().unwrap());
    let r2 = num(s.get(t2, b"bal").unwrap().unwrap());
    s.put(t1, b"bal", &(r1 + 10).to_le_bytes()).unwrap();
    s.put(t2, b"bal", &(r2 + 20).to_le_bytes()).unwrap();
    s.commit(t1).unwrap();
    assert!(matches!(s.commit(t2), Err(MvccError::Conflict { .. })));
    assert_eq!(num(s.get_committed(b"bal").unwrap()), 110);
}

#[test]
fn repeatable_read_and_stable_scan() {
    let mut s = MvccStore::default();
    commit_kv(&mut s, b"a", b"1");
    commit_kv(&mut s, b"b", b"2");
    let snap = s.snapshot().unwrap();
    let before = s
        .scan(snap, Bound::Unbounded, Bound::Unbounded, None)
        .unwrap();
    commit_kv(&mut s, b"a", b"changed");
    commit_kv(&mut s, b"c", b"3");
    let t = s.begin().unwrap();
    s.delete(t, b"b").unwrap();
    s.commit(t).unwrap();
    s.gc();
    let after = s
        .scan(snap, Bound::Unbounded, Bound::Unbounded, None)
        .unwrap();
    assert_eq!(before, after);
    assert_eq!(s.get(snap, b"b").unwrap(), Some(b"2".to_vec()));
}

#[test]
fn gc_never_breaks_active_snapshots_property() {
    let mut s = MvccStore::default();
    let mut seed: u64 = 12345;
    let mut next = || {
        seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (seed >> 33) as u32
    };
    #[allow(clippy::type_complexity)]
    let mut snaps: Vec<(u64, Vec<(Vec<u8>, Vec<u8>)>)> = Vec::new();
    for step in 0..200u32 {
        let t = s.begin().unwrap();
        for _ in 0..(next() % 3 + 1) {
            let k = vec![(next() % 8) as u8];
            if next() % 4 == 0 {
                s.delete(t, &k).unwrap();
            } else {
                s.put(t, &k, &step.to_le_bytes()).unwrap();
            }
        }
        let _ = s.commit(t);
        if step % 17 == 0 {
            let id = s.snapshot().unwrap();
            let view = s
                .scan(id, Bound::Unbounded, Bound::Unbounded, None)
                .unwrap();
            snaps.push((id, view));
        }
        if step % 5 == 0 {
            s.gc();
            for (id, view) in &snaps {
                let now = s
                    .scan(*id, Bound::Unbounded, Bound::Unbounded, None)
                    .unwrap();
                assert_eq!(&now, view, "snapshot {id} alterado pelo GC");
            }
        }
    }
    for (id, _) in snaps {
        s.abort(id).unwrap();
    }
    s.gc();
    assert!(s.stats().total_versions <= 8);
}

#[test]
fn memory_caps_bound_growth_with_pinned_snapshot() {
    let cfg = MvccConfig {
        max_versions_per_key: 4,
        max_total_versions: 10,
        ..Default::default()
    };
    let mut s = MvccStore::new(cfg).unwrap();
    commit_kv(&mut s, b"k", b"0");
    let pin = s.snapshot().unwrap();
    let mut rejected = 0;
    for i in 1..20u8 {
        let t = s.begin().unwrap();
        s.put(t, b"k", &[i]).unwrap();
        if s.commit(t).is_err() {
            rejected += 1;
        }
    }
    assert!(rejected > 0);
    assert!(s.version_count(b"k") <= 4);
    assert_eq!(s.get(pin, b"k").unwrap(), Some(b"0".to_vec()));
}

#[test]
fn custom_oracle_is_injected() {
    struct Step10(Ts);
    impl Oracle for Step10 {
        fn next_ts(&mut self) -> stream_engine::mvcc::Result<Ts> {
            self.0 += 10;
            Ok(self.0)
        }
        fn last_ts(&self) -> Ts {
            self.0
        }
    }
    let mut s = MvccStore::with_oracle(MvccConfig::default(), Step10(0)).unwrap();
    let t = s.begin().unwrap();
    s.put(t, b"k", b"v").unwrap();
    assert_eq!(s.commit(t).unwrap(), 10);
}

#[test]
fn shared_snapshots_across_threads() {
    let s = SharedStore::with_defaults();
    let mut t = s.begin().unwrap();
    t.put(b"k", b"v0").unwrap();
    t.commit().unwrap();
    let snap = s.snapshot().unwrap();
    let writer = {
        let s = s.clone();
        thread::spawn(move || {
            for i in 0..20u8 {
                let mut t = s.begin().unwrap();
                t.put(b"k", &[i]).unwrap();
                t.commit().unwrap();
                s.gc().unwrap();
            }
        })
    };
    writer.join().unwrap();
    assert_eq!(snap.get(b"k").unwrap(), Some(b"v0".to_vec()));
    assert_eq!(s.get_committed(b"k").unwrap(), Some(vec![19]));
    drop(snap);
    s.gc().unwrap();
    assert_eq!(s.version_count(b"k").unwrap(), 1);
}

#[test]
fn shared_conflicting_writers_exactly_one_wins() {
    let s = SharedStore::with_defaults();
    let mut a = s.begin().unwrap();
    let mut b = s.begin().unwrap();
    a.put(b"k", b"A").unwrap();
    b.put(b"k", b"B").unwrap();
    let ra = a.commit();
    let rb = b.commit();
    assert!(ra.is_ok());
    assert!(matches!(rb, Err(MvccError::Conflict { .. })));
    assert_eq!(s.get_committed(b"k").unwrap(), Some(b"A".to_vec()));
}
