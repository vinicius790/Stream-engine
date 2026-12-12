//! Exemplo de `StateBackend` com `FileStateBackend` (`DurableKeyedState`, WAL v1).
//!
//! Demonstra: escrita via trait `StateBackend`, reabertura com round trip
//! idêntico, checkpoint marker, compactação atômica, truncagem de cauda
//! incompleta (crash simulado) e rejeição de corrupção no meio do arquivo.
//!
//! Execução:
//! ```bash
//! cargo run --example durable_state
//! ```

use std::io::Write;

use stream_engine::error::StreamEngineError;
use stream_engine::state::{
    open_file_state_backend, FileStateBackend, MemoryStateBackend, StateBackend, FILE_HEADER_SIZE,
    FRAME_HEADER_SIZE,
};
use stream_engine::{Result, StreamError};

fn check(cond: bool, msg: &str) -> Result<()> {
    if cond {
        Ok(())
    } else {
        Err(StreamError::Pipeline(msg.to_string()))
    }
}

/// Código genérico: funciona com qualquer backend (memória ou arquivo).
fn load_inventory<B: StateBackend<String, i64>>(backend: &mut B) -> Result<()> {
    backend.put("item_alpha".to_string(), 100)?;
    backend.put("item_beta".to_string(), 250)?;
    backend.put("item_gamma".to_string(), 390)?;
    backend.put("item_alpha".to_string(), 120)?; // atualização
    backend.flush()
}

fn main() -> Result<()> {
    println!("=== FileStateBackend (DurableKeyedState, WAL v1) ===");
    let temp_dir = tempfile::tempdir()?;
    let wal_path = temp_dir.path().join("inventory.wal");

    // 1. Mesmo código genérico sobre memória e arquivo.
    let mut mem: MemoryStateBackend<String, i64> = MemoryStateBackend::new();
    load_inventory(&mut mem)?;
    let expected = mem.as_map().clone();

    let mut backend: FileStateBackend<String, i64> = open_file_state_backend(&wal_path)?;
    load_inventory(&mut backend)?;
    let lsn = backend.checkpoint(1)?;
    println!(
        "1. {} chaves gravadas; checkpoint 1 no LSN {lsn}",
        StateBackend::len(&backend)
    );
    drop(backend);

    // 2. Reabertura: round trip idêntico ao backend em memória.
    let mut backend: FileStateBackend<String, i64> = open_file_state_backend(&wal_path)?;
    let stats = backend.recovery_stats().clone();
    println!(
        "2. reaberto: {} frames reaplicados, high_lsn={}, último checkpoint={:?}",
        stats.records_recovered, stats.high_lsn, stats.last_checkpoint_id
    );
    check(backend.snapshot() == expected, "round trip idêntico")?;

    // 3. Compactação atômica preserva o conteúdo.
    StateBackend::remove(&mut backend, &"item_beta".to_string())?;
    let before = backend.snapshot();
    let c = backend.compact()?;
    println!(
        "3. compactação: {} chaves, {} → {} bytes (base_lsn={})",
        c.keys_written, c.old_size_bytes, c.new_size_bytes, c.base_lsn
    );
    check(
        backend.snapshot() == before,
        "compactação preserva o conteúdo",
    )?;
    drop(backend);

    // 4. Crash simulado no meio de uma escrita: cauda incompleta é truncada.
    {
        let mut f = std::fs::OpenOptions::new().append(true).open(&wal_path)?;
        f.write_all(&[0xAB; 7])?;
    }
    let backend: FileStateBackend<String, i64> = open_file_state_backend(&wal_path)?;
    let rs = backend.recovery_stats();
    println!(
        "4. cauda incompleta truncada={} ({} bytes); chaves={}",
        rs.torn_tail_truncated,
        rs.torn_tail_bytes,
        StateBackend::len(&backend)
    );
    check(
        rs.torn_tail_truncated && backend.snapshot() == before,
        "cauda truncada sem perda",
    )?;
    drop(backend);

    // 5. Corrupção no meio do arquivo: erro explícito, nunca estado vazio.
    let mut bytes = std::fs::read(&wal_path)?;
    bytes[FILE_HEADER_SIZE + FRAME_HEADER_SIZE] ^= 0xFF;
    std::fs::write(&wal_path, &bytes)?;
    match open_file_state_backend::<String, i64, _>(&wal_path) {
        Err(StreamError::Engine(StreamEngineError::WalChecksumMismatch { seq, .. })) => {
            println!("5. corrupção detectada no frame LSN {seq} (CRC divergente)");
        }
        Err(other) => println!("5. corrupção detectada: {other}"),
        Ok(_) => return Err(StreamError::Pipeline("corrupção não detectada".into())),
    }

    println!("OK: FileStateBackend executado com sucesso.");
    Ok(())
}
