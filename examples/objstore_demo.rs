//! Demonstração do módulo `objstore`: armazenamento local, multipart e checkpoints incrementais.

use std::collections::BTreeMap;
use std::sync::Arc;

use stream_engine::objstore::{
    ChunkConfig, ChunkStore, CompletedPart, GcOptions, LocalFsStore, ObjectStore, WriteMode,
};

fn main() {
    if let Err(e) = run() {
        eprintln!("falha na demonstração: {e}");
    }
}

fn run() -> stream_engine::objstore::Result<()> {
    let root = std::env::temp_dir().join("objstore_demo");
    let _ = std::fs::remove_dir_all(&root);
    let store = Arc::new(LocalFsStore::open(&root)?);

    let meta = store.put("demo/hello.txt", b"ola, mundo")?;
    println!(
        "put demo/hello.txt: {} bytes, etag {}",
        meta.size, meta.etag
    );
    println!(
        "range [4,9): {:?}",
        store.get_range("demo/hello.txt", 4, 5)?
    );
    println!(
        "traversal bloqueado: {}",
        store.put("../fora", b"x").is_err()
    );

    let id = store.create_multipart("demo/big.bin")?;
    let e1 = store.upload_part("demo/big.bin", &id, 1, &[1u8; 1024])?;
    let e2 = store.upload_part("demo/big.bin", &id, 2, &[2u8; 512])?;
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
    let big = store.complete_multipart("demo/big.bin", &id, &parts)?;
    println!("multipart montado: {} bytes", big.size);
    let page = store.list("demo/", None, 10)?;
    println!("listagem: {} objetos", page.entries.len());

    let cs = ChunkStore::new(
        store.clone(),
        ChunkConfig {
            chunk_size: 256,
            ..ChunkConfig::default()
        },
    )?;
    let mut state = vec![7u8; 2048];
    let a = cs.put_blob("step-100", &state, BTreeMap::new(), &WriteMode::Overwrite)?;
    state[10] = 1;
    let b = cs.put_blob("step-200", &state, BTreeMap::new(), &WriteMode::Overwrite)?;
    println!(
        "checkpoint 1: {} novos / {} reaproveitados; checkpoint 2: {} novos / {} reaproveitados",
        a.new_chunks, a.reused_chunks, b.new_chunks, b.reused_chunks
    );
    cs.delete_manifest("step-100")?;
    let rep = cs.gc(&GcOptions::default())?;
    println!(
        "gc: {} chunks apagados, {} bytes; step-200 intacto: {}",
        rep.deleted_chunks,
        rep.deleted_bytes,
        cs.get_blob("step-200")? == state
    );

    let _ = std::fs::remove_dir_all(&root);
    Ok(())
}
