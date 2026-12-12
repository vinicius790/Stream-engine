//! Exemplo de Checkpoint e Restore de estado e offsets.
//!
//! Demonstra a captura de snapshot atômico com offsets e estado de janelas,
//! gravação em disco (`chk-<id>.json`) e restauração após falha simulada.
//!
//! Execução:
//! ```bash
//! cargo run --example checkpoint_restore
//! ```

use stream_engine::checkpoint::{
    read_snapshot, restore_offsets, restore_window_state, write_snapshot, CheckpointCoordinator,
};
use stream_engine::operator::AggregateFn;
use stream_engine::types::{Offset, Record};
use stream_engine::{OffsetStore, TumblingWindow};

fn main() -> anyhow::Result<()> {
    println!("=== Exemplo: Checkpoint & Restore (TumblingWindow State) ===");
    let temp_dir = tempfile::tempdir()?;
    let chk_dir = temp_dir.path();

    // 1. Processamento antes do checkpoint
    println!("1. Ingerindo eventos e disparando checkpoint 1...");
    let mut window = TumblingWindow::<String>::new(1000, AggregateFn::Sum);
    let mut offsets = OffsetStore::in_memory();

    let r1 = Record::new("k1".to_string(), 10, 100, Offset::new(0, 0));
    let r2 = Record::new("k1".to_string(), 20, 200, Offset::new(0, 1));
    window.on_record_no_auto_wm(&r1);
    window.on_record_no_auto_wm(&r2);
    offsets.commit(Offset::new(0, 1))?;

    let mut coord = CheckpointCoordinator::new();
    let barrier = coord.trigger(1000);
    let snap = coord.complete_with_state(barrier, &offsets, &window)?;
    let chk_path = write_snapshot(chk_dir, &snap)?;
    println!("   Snapshot persistido com sucesso em: {:?}", chk_path);

    // 2. Simulação de Crash e Recuperação em uma nova instância
    println!("2. Simulando reinicialização a partir do checkpoint gravado...");
    let restored_snap = read_snapshot(&chk_path)?;
    let mut restored_window = TumblingWindow::<String>::new(1000, AggregateFn::Sum);
    let mut restored_offsets = OffsetStore::in_memory();

    restore_window_state(
        &mut restored_window,
        restored_snap.window_state.as_ref().unwrap(),
    )?;
    restore_offsets(&mut restored_offsets, &restored_snap)?;
    println!("   Estado de janela e offsets restaurados com sucesso.");

    // 3. Continua o processamento a partir do ponto de recuperação
    println!("3. Ingerindo terceiro evento na janela recuperada...");
    let r3 = Record::new("k1".to_string(), 15, 300, Offset::new(0, 2));
    restored_window.on_record_no_auto_wm(&r3);

    // Fecha janelas e confere agregação acumulada (10 + 20 + 15 = 45)
    let results = restored_window.close_all_sorted();
    println!("   Resultado da agregação após restore:");
    for res in &results {
        println!(
            "   Chave: {} | Janela: [{}, {}) | Soma Acumulada: {}",
            res.key, res.window_start, res.window_end, res.aggregate
        );
        assert_eq!(res.aggregate, 45);
    }

    println!("OK: Checkpoint & Restore validado com sucesso.");
    Ok(())
}
