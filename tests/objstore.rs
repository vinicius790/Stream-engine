//! Testes de integração do módulo `objstore`.

use std::collections::BTreeMap;
use std::sync::Arc;

use stream_engine::objstore::{
    ChunkConfig, ChunkStore, CompletedPart, FaultKind, FaultOp, FaultRule, GcOptions, LocalFsStore,
    MemoryStore, ObjStoreError, ObjectStore, StoreLimits, WriteMode,
};

/// Contrato comum exercitado em todas as implementações.
fn contract(s: &dyn ObjectStore) {
    let m = s.put("dir/a", b"alpha").unwrap();
    s.put("dir/b", b"beta").unwrap();
    s.put("other", b"o").unwrap();
    assert_eq!(s.get("dir/a").unwrap(), b"alpha");
    assert_eq!(s.head("dir/a").unwrap(), m);
    assert_eq!(s.get_range("dir/a", 1, 3).unwrap(), b"lph");
    assert!(s.get("missing").unwrap_err().is_not_found());

    let p1 = s.list("dir/", None, 1).unwrap();
    assert_eq!(p1.entries.len(), 1);
    let p2 = s.list("dir/", p1.next_token.as_deref(), 1).unwrap();
    assert_eq!(p2.entries[0].key, "dir/b");
    assert!(p2.next_token.is_none());

    assert!(s
        .put_if_absent("dir/a", b"x")
        .unwrap_err()
        .is_precondition_failed());
    s.put_if_match("dir/a", b"alpha2", &m.etag).unwrap();
    assert!(s
        .put_if_match("dir/a", b"alpha3", &m.etag)
        .unwrap_err()
        .is_precondition_failed());

    let id = s.create_multipart("mp").unwrap();
    let e1 = s.upload_part("mp", &id, 1, b"ab").unwrap();
    let e2 = s.upload_part("mp", &id, 2, b"cd").unwrap();
    let parts = [
        CompletedPart {
            part_number: 1,
            etag: e1,
        },
        CompletedPart {
            part_number: 2,
            etag: e2,
        },
    ];
    s.complete_multipart("mp", &id, &parts).unwrap();
    assert_eq!(s.get("mp").unwrap(), b"abcd");
    let id2 = s.create_multipart("mp2").unwrap();
    s.abort_multipart("mp2", &id2).unwrap();

    assert!(s.delete("other").unwrap());
    assert!(!s.delete("other").unwrap());
    assert!(matches!(
        s.put("../escape", b"x"),
        Err(ObjStoreError::InvalidKey(_))
    ));
}

#[test]
fn memory_store_contract() {
    contract(&MemoryStore::new());
}

#[test]
fn local_store_contract() {
    let d = tempfile::tempdir().unwrap();
    contract(&LocalFsStore::open(d.path().join("s")).unwrap());
    assert!(!d.path().join("escape").exists());
}

#[test]
fn incremental_checkpoints_on_disk_with_gc() {
    let d = tempfile::tempdir().unwrap();
    let store = Arc::new(LocalFsStore::open(d.path().join("s")).unwrap());
    let cs = ChunkStore::new(
        store,
        ChunkConfig {
            chunk_size: 8,
            ..ChunkConfig::default()
        },
    )
    .unwrap();
    let mut v1 = vec![1u8; 32];
    let r1 = cs
        .put_blob("step-1", &v1, BTreeMap::new(), &WriteMode::Overwrite)
        .unwrap();
    assert_eq!(r1.new_chunks, 1);
    assert_eq!(r1.reused_chunks, 3);
    v1[0] = 9;
    let r2 = cs
        .put_blob("step-2", &v1, BTreeMap::new(), &WriteMode::Overwrite)
        .unwrap();
    assert_eq!(r2.new_chunks, 1);
    assert_eq!(cs.get_blob("step-2").unwrap(), v1);
    cs.delete_manifest("step-1").unwrap();
    let rep = cs.gc(&GcOptions::default()).unwrap();
    assert_eq!(rep.deleted_chunks, 0);
    assert_eq!(cs.get_blob("step-2").unwrap(), v1);
    cs.delete_manifest("step-2").unwrap();
    assert_eq!(cs.gc(&GcOptions::default()).unwrap().deleted_chunks, 2);
}

#[test]
fn faults_surface_and_never_lose_referenced_chunks() {
    let mem = Arc::new(MemoryStore::with_limits(StoreLimits::default()).unwrap());
    let cs = ChunkStore::new(
        mem.clone(),
        ChunkConfig {
            chunk_size: 4,
            ..ChunkConfig::default()
        },
    )
    .unwrap();
    cs.put_blob("a", b"aaaabbbb", BTreeMap::new(), &WriteMode::Overwrite)
        .unwrap();
    mem.inject(FaultRule::new(FaultOp::Delete, FaultKind::FailBefore));
    cs.delete_manifest("a").unwrap_err();
    assert_eq!(cs.get_blob("a").unwrap(), b"aaaabbbb");
    mem.inject(FaultRule::new(FaultOp::Any, FaultKind::FailBefore));
    assert!(cs.gc(&GcOptions::default()).is_err());
    assert_eq!(cs.get_blob("a").unwrap(), b"aaaabbbb");
}
