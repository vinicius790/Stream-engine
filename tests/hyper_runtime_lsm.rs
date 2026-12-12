//! Suíte de integração V3.0: Runtime Distribuído (Agentes 01–05) & LSM/Bloom/Incremental State (Agentes 06–08).

use stream_engine::runtime::{
    build_operator_chains, AlignerOutput, AlignmentMode, BarrierAligner, CreditChannel,
    KeyGroupAssigner, MultiChannelWatermarkAligner, OperatorSpec, ShipStrategy,
    WorkStealingScheduler,
};
use stream_engine::state::{
    BloomFilter, IncrementalCheckpointRegistry, LruBlockCache, LsmStateTree,
};

#[test]
fn barrier_aligner_aligned_and_unaligned_e2e() {
    let mut aligned = BarrierAligner::new(2, AlignmentMode::Aligned, 16);
    assert_eq!(aligned.on_barrier(0, 1, 1000).unwrap(), vec![]);
    assert_eq!(
        aligned.on_record(0, 42).unwrap(),
        vec![AlignerOutput::Buffered(0)]
    );
    assert_eq!(aligned.buffered_count(), 1);
    let out = aligned.on_barrier(1, 1, 1000).unwrap();
    assert_eq!(out.len(), 2);
    assert_eq!(aligned.buffered_count(), 0);

    let mut unaligned = BarrierAligner::new(2, AlignmentMode::Unaligned, 16);
    // Unaligned mode triggers the checkpoint on the FIRST barrier; the later barrier of the same
    // checkpoint only completes tracking and emits no duplicate trigger.
    let first = unaligned.on_barrier(0, 2, 2000).unwrap();
    assert_eq!(first.len(), 1);
    unaligned.on_record(1, 99).unwrap();
    let u_out = unaligned.on_barrier(1, 2, 2000).unwrap();
    assert!(u_out.is_empty());
}

#[test]
fn key_group_routing_and_rescaling_e2e() {
    let assigner = KeyGroupAssigner::new(128, 4).unwrap();
    let (kg, sub) = assigner.route_key(b"tenant_alpha");
    assert!(kg < 128);
    assert!(sub < 4);
    let range = assigner.range_for_subtask(sub);
    assert!(range.contains(kg));

    let rescaled = assigner.rescale_plan(8).unwrap();
    assert_eq!(rescaled.len(), 8);
}

#[test]
fn credit_flow_and_work_stealing_e2e() {
    let mut channel = CreditChannel::new(2, 2);
    channel.enqueue_producer("batch-1");
    channel.enqueue_producer("batch-2");
    assert_eq!(channel.poll_send(), Some("batch-1"));
    channel.recycle_buffer();
    assert!(channel.stats().sent_buffers >= 1);

    let specs = vec![
        OperatorSpec {
            id: "source".into(),
            parallelism: 4,
            ship_to_next: Some(ShipStrategy::Forward),
        },
        OperatorSpec {
            id: "map".into(),
            parallelism: 4,
            ship_to_next: Some(ShipStrategy::Hash),
        },
        OperatorSpec {
            id: "window".into(),
            parallelism: 4,
            ship_to_next: None,
        },
    ];
    let chains = build_operator_chains(&specs);
    assert_eq!(chains.len(), 2);
    assert_eq!(chains[0].operator_ids, vec!["source", "map"]);

    let mut sched = WorkStealingScheduler::new(2);
    sched.submit(0, "task-a");
    sched.submit(0, "task-b");
    assert_eq!(sched.poll(1), Some("task-b"));
    assert_eq!(sched.poll(0), Some("task-a"));
}

#[test]
fn watermark_aligner_idleness_and_drift_e2e() {
    let mut aligner = MultiChannelWatermarkAligner::new(2, 5000, 1000);
    aligner.update_watermark(0, 1000, 100);
    let rep = aligner.update_watermark(1, 3000, 100);
    assert_eq!(rep.aligned_watermark, 1000);
    assert!(aligner.should_pause_channel(1));

    let idle_rep = aligner.mark_idle_channels(6000);
    assert!(idle_rep.active_channels <= 2);
}

#[test]
fn lsm_bloom_cache_and_incremental_ckpt_e2e() {
    let mut lsm = LsmStateTree::new(2, 2);
    lsm.put(b"k1".to_vec(), b"v1".to_vec());
    lsm.put(b"k2".to_vec(), b"v2".to_vec());
    lsm.put(b"k3".to_vec(), b"v3".to_vec());
    assert_eq!(lsm.get(b"k1"), Some(&b"v1"[..]));
    lsm.delete(b"k2".to_vec());
    lsm.flush();
    lsm.compact_l0_to_l1();
    assert_eq!(lsm.get(b"k2"), None);

    let mut bloom = BloomFilter::new(100, 10);
    bloom.insert(b"k1");
    assert!(bloom.may_contain(b"k1"));

    let mut cache = LruBlockCache::new(2);
    cache.put("seg-1", vec![1u8, 2, 3]);
    assert!(cache.get(&"seg-1").is_some());
    assert_eq!(cache.metrics().hits, 1);

    let mut ckpt_reg = IncrementalCheckpointRegistry::new(2);
    let (m1, gc1) = ckpt_reg.register_checkpoint(1, 100, vec![10, 11]);
    assert_eq!(m1.new_sstable_ids, vec![10, 11]);
    assert!(gc1.is_empty());
    let (_m2, _) = ckpt_reg.register_checkpoint(2, 200, vec![11, 12]);
    let (_m3, gc3) = ckpt_reg.register_checkpoint(3, 300, vec![12, 13]);
    assert!(gc3.contains(&10));
}
