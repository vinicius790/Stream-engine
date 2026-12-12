use stream_engine::sql::expr::{Datum, Row};
use stream_engine::ContinuousSqlEngine;
fn main() -> stream_engine::Result<()> {
    let mut eng = ContinuousSqlEngine::compile("SELECT region, SUM(amount) AS total FROM orders WHERE amount >= 50 GROUP BY region, TUMBLE(ts, 1000)")?;
    let mut r = Row::new(); r.insert("region".into(), Datum::Utf8("BR".into())); r.insert("amount".into(), Datum::Int64(120)); r.insert("ts".into(), Datum::Int64(100));
    println!("{}", eng.explain_analyze(&[r])?.plan_text);
    Ok(())
}
