use stream_engine::{LiveCluster, Offset, Record};
fn main() -> stream_engine::Result<()> {
    let mut cl = LiveCluster::start(3)?;
    cl.kill_worker(1);
    let recs: Vec<_> = (0..18).map(|i| Record::new(format!("sku-{}", i % 3), 10, (i % 2) * 100, Offset::new(0, i as u64))).collect();
    let rep = cl.execute_job(recs, 1000, 5000, 4)?;
    println!("LiveCluster OK: healthy={}/{} failed_over={}", rep.workers_healthy, rep.workers_started, rep.splits_failed_over);
    cl.shutdown(); Ok(())
}
