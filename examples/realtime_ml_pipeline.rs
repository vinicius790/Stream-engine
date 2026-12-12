use stream_engine::RealtimeIntelligenceHub;
fn main() -> stream_engine::Result<()> {
    let mut hub = RealtimeIntelligenceHub::new(4, 3, 2)?;
    hub.index_embedding(1, &[1.0, 0.0, 0.0])?;
    let rep = hub.observe_telemetry_point("u1", 1000, &[1.0, 20.0, 0.5, 2.0], 20.0, &[0.95, 0.05, 0.0], 1)?;
    println!("ML Hub OK: pred={:.2} nn={}", rep.prediction, rep.nearest_neighbors[0].id);
    Ok(())
}
