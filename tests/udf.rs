//! Testes de integração do módulo `udf`.

use stream_engine::udf::{schema_of, Limits, Pos, Record, Schema, Type, Udf, UdfError, Value};

fn order() -> Record {
    let mut r = Record::new();
    r.insert("id".into(), Value::Int(7));
    r.insert("user".into(), Value::from("Maria"));
    r.insert("amount".into(), Value::Float(120.456));
    r.insert("vip".into(), Value::Bool(false));
    r.insert("note".into(), Value::Null);
    r
}

fn run(src: &str, lim: Limits) -> Result<Value, UdfError> {
    let r = order();
    Udf::compile(src, &schema_of(&r), lim)?.eval(&r)
}

#[test]
fn pipeline_ponta_a_ponta() {
    let src = r#"
        # classifica o pedido
        let total = round(rec.amount, 1);
        let tag = if total > 100 or rec.vip { "ALTO" } else { "baixo" };
        lower(tag) + ":" + upper(substr(rec.user, 0, 3)) + ":" + str(total)
    "#;
    assert_eq!(
        run(src, Limits::default()),
        Ok(Value::from("alto:MAR:120.5"))
    );
}

#[test]
fn campo_nulo_com_coalesce() {
    assert_eq!(
        run("coalesce(rec.note, \"sem nota\")", Limits::default()),
        Ok(Value::from("sem nota"))
    );
    assert_eq!(
        run("rec.note == null", Limits::default()),
        Ok(Value::Bool(true))
    );
}

#[test]
fn tipo_de_retorno_e_esquema() {
    let mut sc = Schema::new();
    sc.insert("a".into(), Type::Int);
    let u = Udf::compile("rec.a * 2", &sc, Limits::default()).unwrap();
    assert_eq!(u.return_type(), Type::Int);
    let mut r = Record::new();
    r.insert("a".into(), Value::Int(21));
    assert_eq!(u.eval(&r), Ok(Value::Int(42)));
}

#[test]
fn erros_carregam_linha_e_coluna() {
    let e = run("let a = 1;\nlet b = a + \"x\";\nb", Limits::default()).unwrap_err();
    assert!(matches!(e, UdfError::Type { .. }));
    assert_eq!(e.pos(), Pos::new(2, 11));
    assert!(e.to_string().starts_with("2:11:"));
    let e = run("1\n  / 0", Limits::default()).unwrap_err();
    assert!(matches!(e, UdfError::Runtime { .. }));
    assert_eq!(e.pos(), Pos::new(2, 3));
}

#[test]
fn fuel_exhausted_nunca_trava() {
    // 100 termos: a árvore (profundidade 100) cabe em max_depth, e o combustível acaba antes do fim.
    let src = vec!["rec.id"; 100].join(" + ");
    let lim = Limits {
        max_fuel: 50,
        ..Limits::default()
    };
    assert!(matches!(
        run(&src, lim),
        Err(UdfError::FuelExhausted { .. })
    ));
}

#[test]
fn limit_exceeded_em_varias_formas() {
    // código-fonte enorme
    let lim = Limits {
        max_source_len: 100,
        ..Limits::default()
    };
    assert!(matches!(
        run(&" ".repeat(1000), lim),
        Err(UdfError::LimitExceeded { .. })
    ));
    // aninhamento enorme
    let src = format!("{}1{}", "(".repeat(50_000), ")".repeat(50_000));
    let lim = Limits {
        max_source_len: 1 << 20,
        ..Limits::default()
    };
    assert!(matches!(
        run(&src, lim),
        Err(UdfError::LimitExceeded { .. })
    ));
    // string que dobra a cada passo
    let mut src = String::from("let s = \"abcdefgh\";\n");
    for _ in 0..60 {
        src.push_str("let s = s + s;\n");
    }
    src.push_str("len(s)");
    assert!(matches!(
        run(&src, Limits::default()),
        Err(UdfError::LimitExceeded { .. })
    ));
    // pilha
    let src = format!("{}1{}", "1 + (".repeat(30), ")".repeat(30));
    let lim = Limits {
        max_stack: 8,
        ..Limits::default()
    };
    assert!(matches!(
        run(&src, lim),
        Err(UdfError::LimitExceeded { .. })
    ));
}

#[test]
fn entradas_hostis_nao_causam_panico() {
    let lixo = [
        "",
        "(",
        ")",
        "\"",
        "let",
        "let x",
        "if",
        "if true {",
        "rec",
        "rec.",
        "1 +",
        "- - - -",
        "9999999999999999999999",
        "\"\\",
        "f(((",
        "{ { {",
        "1 / 0",
        "-9223372036854775807 - 2",
        "not 1",
        "1 and 2",
        "abs(\"a\")",
        "@@@",
        "é",
        "let é = 1; é",
    ];
    for src in lixo {
        let _ = run(src, Limits::default());
    }
}

#[test]
fn reuso_da_udf_em_varios_registros() {
    let sc = schema_of(&order());
    let u = Udf::compile("rec.id % 2 == 0", &sc, Limits::default()).unwrap();
    let mut seen = Vec::new();
    for id in 0..4 {
        let mut r = order();
        r.insert("id".into(), Value::Int(id));
        seen.push(u.eval(&r).unwrap());
    }
    assert_eq!(
        seen,
        vec![
            Value::Bool(true),
            Value::Bool(false),
            Value::Bool(true),
            Value::Bool(false)
        ]
    );
}

#[test]
fn max_depth_enorme_e_limitado_pelo_teto() {
    // max_depth absurdo não pode estourar a pilha: o teto rígido rejeita a árvore profunda.
    let src = vec!["rec.id"; 5000].join(" + ");
    let lim = Limits {
        max_depth: u32::MAX,
        ..Limits::default()
    };
    assert!(matches!(
        run(&src, lim),
        Err(UdfError::LimitExceeded { .. })
    ));
}
