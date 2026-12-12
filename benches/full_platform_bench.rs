use std::time::Instant;
use stream_engine::operator::SabaSlidingWindow;
use stream_engine::{Offset, Record};
fn main() {
    let t = Instant::now();
    let mut s = SabaSlidingWindow::new(500, 1, |a: &i64, b: &i64| (*a).min(*b)).unwrap();
    for i in 0..10_000 { let _ = s.on_record(&Record::new("k".into(), i as i64, i as i64, Offset::new(0, i as u64))); }
    println!("saba_10k elapsed={:?}", t.elapsed());
}
