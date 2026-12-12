use stream_engine::operator::IntervalJoin;
use stream_engine::types::{Offset, Record};

#[test]
fn many_to_many_pairs_and_cleanup() {
    let mut j: IntervalJoin<u32, &str, &str> = IntervalJoin::new(-5, 5);
    let o = Offset::new(0, 0);
    j.on_left(&Record::new(1, "l1", 10, o));
    j.on_left(&Record::new(1, "l2", 12, o));
    let out = j.on_right(&Record::new(1, "r1", 14, o));
    assert_eq!(out.len(), 2);
    j.on_watermark(100);
    assert_eq!(j.buffered(), (0, 0));
}
