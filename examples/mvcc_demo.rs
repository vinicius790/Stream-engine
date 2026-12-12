//! Demonstração do módulo `mvcc`: snapshots, conflitos, tombstones e GC.

use std::ops::Bound;

use stream_engine::mvcc::{MvccConfig, MvccError, SharedStore};

fn main() -> Result<(), MvccError> {
    let store = SharedStore::new(MvccConfig::default())?;

    let mut t = store.begin()?;
    t.put(b"sensor:1", b"20.5")?;
    t.put(b"sensor:2", b"18.0")?;
    println!("commit inicial em ts={}", t.commit()?);

    let snap = store.snapshot()?;
    println!("snapshot em ts={}", snap.read_ts()?);

    let mut a = store.begin()?;
    let mut b = store.begin()?;
    a.put(b"sensor:1", b"21.0")?;
    b.put(b"sensor:1", b"99.9")?;
    println!("A commit: {:?}", a.commit());
    println!("B commit: {:?}", b.commit());

    let mut d = store.begin()?;
    d.delete(b"sensor:2")?;
    d.commit()?;

    let rows = snap.scan(Bound::Unbounded, Bound::Unbounded, None)?;
    println!("snapshot enxerga {} chaves (estado antigo)", rows.len());
    println!(
        "estado atual sensor:2 = {:?}",
        store.get_committed(b"sensor:2")?
    );

    println!("antes do GC: {:?}", store.stats()?);
    println!("GC com snapshot ativo: {:?}", store.gc()?);
    drop(snap);
    println!("GC após liberar snapshot: {:?}", store.gc()?);
    println!("depois do GC: {:?}", store.stats()?);
    Ok(())
}
