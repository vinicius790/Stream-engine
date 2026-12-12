//! Integração: sliding + session + agregados Min/Max/Avg.

use stream_engine::operator::{AggregateFn, SessionWindow, SlidingWindow, TumblingWindow};
use stream_engine::types::{Offset, Record};

#[test]
fn sliding_overlap_count_and_sum() {
    let mut count = SlidingWindow::new(1000, 500, AggregateFn::Count);
    let mut sum = SlidingWindow::new(1000, 500, AggregateFn::Sum);
    for (i, (v, t)) in [(5i64, 100i64), (7, 600), (3, 1100)].iter().enumerate() {
        let r = Record::new("x", *v, *t, Offset::new(0, i as u64));
        let _ = count.on_record_no_auto_wm(&r);
        let _ = sum.on_record_no_auto_wm(&r);
    }
    let c = count.close_all_sorted();
    let s = sum.close_all_sorted();
    assert_eq!(c.iter().find(|w| w.window_start == 0).unwrap().aggregate, 2);
    assert_eq!(
        c.iter().find(|w| w.window_start == 500).unwrap().aggregate,
        2
    );
    assert_eq!(
        s.iter().find(|w| w.window_start == 0).unwrap().aggregate,
        12
    );
    assert_eq!(
        s.iter().find(|w| w.window_start == 500).unwrap().aggregate,
        10
    );
}

#[test]
fn sliding_min_max_avg() {
    let mut mn = SlidingWindow::new(1000, 1000, AggregateFn::Min);
    let mut mx = SlidingWindow::new(1000, 1000, AggregateFn::Max);
    let mut av = SlidingWindow::new(1000, 1000, AggregateFn::Avg);
    for (i, v) in [5i64, -3, 9].iter().enumerate() {
        let r = Record::new("k", *v, 10, Offset::new(0, i as u64));
        let _ = mn.on_record_no_auto_wm(&r);
        let _ = mx.on_record_no_auto_wm(&r);
        let _ = av.on_record_no_auto_wm(&r);
    }
    assert_eq!(mn.close_all()[0].aggregate, -3);
    assert_eq!(mx.close_all()[0].aggregate, 9);
    assert_eq!(av.close_all()[0].aggregate, 3); // (5-3+9)/3 = 3
}

#[test]
fn sliding_watermark_gate() {
    let mut op = SlidingWindow::new(1000, 500, AggregateFn::Count).with_lateness(0, 0);
    let _ = op.on_record_no_auto_wm(&Record::new("a", 1i64, 100, Offset::new(0, 0)));
    // t=100 cobre [0,1000) e [-500,500). Janela [-500, 500) tem max_timestamp = 499.
    // Com a regra unificada watermark >= max_timestamp (499), emite em 499.
    let early = op.on_watermark(499);
    assert!(early
        .iter()
        .any(|w| w.window_start == -500 && w.aggregate == 1));
    let closed = op.on_watermark(1000);
    assert!(closed
        .iter()
        .any(|w| w.window_start == 0 && w.aggregate == 1));
}

#[test]
fn sliding_negative_lateness_is_clamped_before_purge() {
    let mut op = SlidingWindow::new(10, 10, AggregateFn::Count).with_lateness(-5, -2);
    assert_eq!(op.allowed_lateness(), 0);
    assert_eq!(op.out_of_orderness, 0);
    let _ = op.on_record_no_auto_wm(&Record::new("x", 1i64, 0, Offset::new(0, 0)));
    assert!(op.on_watermark(7).is_empty());
    assert_eq!(op.on_watermark(9).len(), 1);
}

#[test]
fn session_gap_merge_and_split() {
    let mut op = SessionWindow::new(1000, AggregateFn::Count);
    for (i, t) in [100i64, 800, 3000].iter().enumerate() {
        let _ = op.on_record_no_auto_wm(&Record::new("u", 1i64, *t, Offset::new(0, i as u64)));
    }
    let out = op.close_all_sorted();
    assert_eq!(out.len(), 2);
    assert_eq!(out[0].aggregate, 2);
    assert_eq!(out[1].aggregate, 1);
    assert_eq!(out[0].window_end, 1800);
}

#[test]
fn session_avg_and_wm() {
    let mut op = SessionWindow::new(500, AggregateFn::Avg).with_lateness(0, 0);
    for (i, v) in [2i64, 4, 6].iter().enumerate() {
        let _ = op.on_record_no_auto_wm(&Record::new(
            "s",
            *v,
            100 + i as i64 * 50,
            Offset::new(0, i as u64),
        ));
    }
    // max_event=200, end=700
    let closed = op.on_watermark(700);
    assert_eq!(closed.len(), 1);
    assert_eq!(closed[0].aggregate, 4);
}

#[test]
fn session_negative_lateness_is_clamped_before_purge() {
    let mut op = SessionWindow::new(10, AggregateFn::Count).with_lateness(-5, -2);
    assert_eq!(op.allowed_lateness(), 0);
    assert_eq!(op.out_of_orderness, 0);
    let _ = op.on_record_no_auto_wm(&Record::new("x", 1i64, 0, Offset::new(0, 0)));
    assert!(op.on_watermark(7).is_empty());
    assert_eq!(op.on_watermark(9).len(), 1);
}

#[test]
fn session_keyed_isolation() {
    let mut op = SessionWindow::new(1000, AggregateFn::Sum);
    let _ = op.on_record_no_auto_wm(&Record::new("a", 10i64, 100, Offset::new(0, 0)));
    let _ = op.on_record_no_auto_wm(&Record::new("b", 20i64, 150, Offset::new(0, 1)));
    let _ = op.on_record_no_auto_wm(&Record::new("a", 5i64, 200, Offset::new(0, 2)));
    let out = op.close_all_sorted();
    assert_eq!(out.len(), 2);
    assert_eq!(out.iter().find(|w| w.key == "a").unwrap().aggregate, 15);
    assert_eq!(out.iter().find(|w| w.key == "b").unwrap().aggregate, 20);
}

#[test]
fn tumbling_still_has_min_max_avg() {
    let mut op = TumblingWindow::new(1000, AggregateFn::Max);
    let _ = op.on_record_no_auto_wm(&Record::new("t", 1i64, 10, Offset::new(0, 0)));
    let _ = op.on_record_no_auto_wm(&Record::new("t", 8i64, 20, Offset::new(0, 1)));
    assert_eq!(op.close_all()[0].aggregate, 8);
}
