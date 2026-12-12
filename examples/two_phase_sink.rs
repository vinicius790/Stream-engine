//! 2PC sink didático em volta de uma barreira de checkpoint + DurableKeyedState.
//!
//! Pipeline padrão = at-least-once. Aqui o sink é opt-in transacional
//! (single-node): nada fica visível em `output` antes do commit.
//!
//! ```bash
//! cargo run --example two_phase_sink
//! ```

use stream_engine::checkpoint::CheckpointCoordinator;
use stream_engine::sink::{Sink, TwoPhaseSinkAdapter};
use stream_engine::state::DurableKeyedState;
use stream_engine::{Offset, WindowResult};

fn wr(key: &str, agg: i64, off: u64) -> WindowResult<String, i64> {
    WindowResult {
        key: key.to_string(),
        window_start: 0,
        window_end: 1000,
        aggregate: agg,
        max_offset: Offset::new(0, off),
    }
}

fn main() -> anyhow::Result<()> {
    let base = std::env::temp_dir().join(format!("stream-engine-2pc-{}", std::process::id()));
    let mut sink = TwoPhaseSinkAdapter::open(base.join("sink"))?;
    let mut coord = CheckpointCoordinator::new();

    sink.invoke(&wr("a", 3, 0))?;
    sink.invoke(&wr("b", 1, 1))?;
    let barrier = coord.trigger(1_000);
    sink.on_checkpoint(barrier.checkpoint_id)?; // pre-commit
    let visible = std::fs::read_to_string(sink.output_path()).unwrap_or_default();
    println!(
        "antes do commit: {} linhas visíveis",
        visible.lines().count()
    );
    assert_eq!(visible.lines().count(), 0);

    let n = sink.on_checkpoint_complete(barrier.checkpoint_id)?; // commit
    let visible = std::fs::read_to_string(sink.output_path())?;
    println!(
        "commit chk={} txns={n}; visíveis={}",
        barrier.checkpoint_id,
        visible.lines().count()
    );
    assert_eq!(visible.lines().count(), 2);

    let mut st: DurableKeyedState<String, i64> = DurableKeyedState::open(base.join("state"))?;
    st.put("a".to_string(), 3)?;
    drop(st);
    let st: DurableKeyedState<String, i64> = DurableKeyedState::open(base.join("state"))?;
    println!(
        "durable state após reabrir: a={:?}",
        st.get(&"a".to_string())?
    );
    assert_eq!(st.get(&"a".to_string())?, Some(3));

    std::fs::remove_dir_all(&base).ok();
    Ok(())
}
