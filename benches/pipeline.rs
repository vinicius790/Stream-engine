//! Bench stub sem dependências (harness = false): mede operadores reais com
//! `std::time::Instant`. Números dependem da máquina; não são claims do projeto.
//! `cargo bench --bench pipeline` (ou `cargo bench --no-run` na CI).

use std::hint::black_box;
use std::time::Instant;
use stream_engine::operator::{AggregateFn, IntervalJoin, SlidingWindow};
use stream_engine::{Offset, Record};

fn time<F: FnMut()>(name: &str, n: u64, mut f: F) {
    let t = Instant::now();
    f();
    let s = t.elapsed().as_secs_f64();
    println!(
        "{name:<28} n={n:<8} {:.3} ms  ({:.0} rec/s)",
        s * 1e3,
        n as f64 / s
    );
}

fn main() {
    let n = 200_000u64;
    time("sliding count 1000/500", n, || {
        let mut op = SlidingWindow::new(1000, 500, AggregateFn::Count).with_lateness(0, 0);
        for i in 0..n {
            let r = Record::new(i % 16, 1i64, i as i64, Offset::new(0, i));
            black_box(op.on_record(&r));
        }
        black_box(op.close_all_sorted());
    });
    time("interval join [0,50]", n, || {
        let mut j: IntervalJoin<u64, u64, u64> = IntervalJoin::new(0, 50).with_lateness(0, 10);
        for i in 0..n {
            let r = Record::new(i % 64, i, i as i64, Offset::new(0, i));
            if i % 2 == 0 {
                black_box(j.on_left(&r));
            } else {
                black_box(j.on_right(&r));
            }
        }
    });
}
