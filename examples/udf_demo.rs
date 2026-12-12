//! Demonstração do módulo `udf`: compila e avalia expressões sobre registros.

use stream_engine::udf::{schema_of, Limits, Record, Schema, Udf, Value};

fn main() {
    let mut rec = Record::new();
    rec.insert("user".into(), Value::from("ana"));
    rec.insert("amount".into(), Value::Float(99.5));
    rec.insert("qty".into(), Value::Int(3));
    rec.insert("coupon".into(), Value::Null);
    let schema = schema_of(&rec);

    let programs = [
        "rec.amount * rec.qty",
        "upper(rec.user) + \"-\" + str(rec.qty)",
        "let total = rec.amount * rec.qty; if total > 250 { \"alto\" } else { \"baixo\" }",
        "coalesce(rec.coupon, \"nenhum\")",
        "rec.qty / (rec.qty - 3)",
        "1 + \"a\"",
    ];
    println!("== avaliação ==");
    for src in programs {
        match Udf::compile(src, &schema, Limits::default()).and_then(|u| u.eval_stats(&rec)) {
            Ok((v, st)) => println!(
                "{src}\n  => {v} (combustível {}, pilha {})",
                st.fuel_used, st.max_stack
            ),
            Err(e) => println!("{src}\n  => erro: {e}"),
        }
    }

    println!("== limites ==");
    let big = vec!["1"; 200].join(" + ");
    let lim = Limits {
        max_fuel: 50,
        ..Limits::default()
    };
    match Udf::compile(&big, &Schema::new(), lim).and_then(|u| u.eval(&Record::new())) {
        Ok(v) => println!("soma grande => {v}"),
        Err(e) => println!("soma grande => {e}"),
    }
    let mut dobra = String::from("let s = \"abcdefgh\";\n");
    for _ in 0..30 {
        dobra.push_str("let s = s + s;\n");
    }
    dobra.push_str("len(s)");
    match Udf::compile(&dobra, &Schema::new(), Limits::default())
        .and_then(|u| u.eval(&Record::new()))
    {
        Ok(v) => println!("string que dobra => {v}"),
        Err(e) => println!("string que dobra => {e}"),
    }
}
