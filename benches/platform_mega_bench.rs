use stream_engine::ParserFuzzSuite;
fn main() {
    let rep = ParserFuzzSuite::run_campaign(42, 100);
    println!("fuzz_bench sql_ok={} sql_err={}", rep.sql_parsed_ok, rep.sql_rejected_cleanly);
}
