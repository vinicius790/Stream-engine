use stream_engine::security::quota_governor::TenantPriorityClass;
use stream_engine::{Offset, Record, StreamPlatform};
fn main() -> stream_engine::Result<()> {
    let tmp = tempfile::tempdir()?;
    let mut plat = StreamPlatform::open(tmp.path().join("lsm"), tmp.path().join("ckpt"), "s3://lakehouse/prod", [42u8; 32])?;
    plat.onboard_tenant("acme", "alice", 10_000, TenantPriorityClass::MissionCritical);
    let rec = Record::new("sku-1".into(), "user@corp.com".into(), 100, Offset::new(0, 0));
    let (gov, _, total) = plat.process_governed_event("acme", "alice", 1, rec, 50, &[1.0, 2.0, 0.5, 1.0], &[0.1, 0.9, 0.2, 0.4])?;
    println!("Platform OK: pii_redacted={} total={total}", gov.pii_redacted);
    Ok(())
}
