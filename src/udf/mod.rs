//! Linguagem de expressões/UDF para registros de stream.
//!
//! Pipeline: lexer, parser Pratt, verificador estático de tipos, compilador
//! para bytecode e VM de pilha com combustível (`fuel`) e limites de pilha,
//! strings, código e profundidade. Erros carregam `linha:coluna`.
//!
//! Sintaxe:
//! ```text
//! let base = rec.price * 1.1;
//! let nome = upper(coalesce(rec.name, "anon"));
//! if base > 100 and len(nome) > 2 { nome + "!" } else { substr(nome, 0, 1) }
//! ```
//!
//! Campos do registro são lidos com `rec.campo` (nulo se ausente em execução;
//! o esquema informado na compilação define o tipo estático). Operadores:
//! `+ - * / %`, `== != < <= > >=`, `and or not` (ou `&& || !`), `+` concatena
//! strings. Funções: `abs min max len lower upper substr contains round
//! coalesce str`. Programas sem laços: os saltos só vão para frente, e o
//! combustível limita o custo total; estouros resultam em
//! [`UdfError::FuelExhausted`] ou [`UdfError::LimitExceeded`], nunca em pânico.

pub mod builtins;
pub mod check;
pub mod compile;
pub mod error;
pub mod lexer;
pub mod parser;
pub mod types;
pub mod vm;

pub use builtins::Builtin;
pub use compile::{Op, Program};
pub use error::{Pos, Result, UdfError};
pub use types::{schema_of, Limits, Record, Schema, Type, Value};
pub use vm::ExecStats;

/// UDF compilada, pronta para avaliar muitos registros.
#[derive(Debug, Clone, PartialEq)]
pub struct Udf {
    program: Program,
    ret: Type,
    limits: Limits,
}

/// Teto rígido de profundidade da árvore. Vale mesmo que `Limits::max_depth` seja maior:
/// a análise e a compilação são recursivas e um valor alto estouraria a pilha da thread.
pub const MAX_DEPTH_CEILING: u32 = 200;

impl Udf {
    /// Compila `src` contra o `schema`, aplicando `limits`.
    pub fn compile(src: &str, schema: &Schema, limits: Limits) -> Result<Udf> {
        if src.len() > limits.max_source_len {
            return Err(UdfError::limit(Pos::new(1, 1), "tamanho do código-fonte"));
        }
        let tokens = lexer::lex(src)?;
        let ast = parser::parse(tokens, limits.max_depth.min(MAX_DEPTH_CEILING))?;
        let ret = check::check(&ast, schema)?;
        let program = compile::compile(&ast, &limits)?;
        Ok(Udf {
            program,
            ret,
            limits,
        })
    }

    /// Avalia a UDF sobre um registro.
    pub fn eval(&self, rec: &Record) -> Result<Value> {
        self.eval_stats(rec).map(|r| r.0)
    }

    /// Avalia e devolve também as estatísticas de execução.
    pub fn eval_stats(&self, rec: &Record) -> Result<(Value, ExecStats)> {
        vm::run(&self.program, rec, &self.limits)
    }

    /// Tipo estático do resultado.
    pub fn return_type(&self) -> Type {
        self.ret
    }

    /// Programa de bytecode.
    pub fn program(&self) -> &Program {
        &self.program
    }

    /// Limites em uso.
    pub fn limits(&self) -> &Limits {
        &self.limits
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rec() -> Record {
        let mut r = Record::new();
        r.insert("n".into(), Value::Int(10));
        r.insert("x".into(), Value::Float(2.5));
        r.insert("s".into(), Value::from("Olá"));
        r.insert("b".into(), Value::Bool(true));
        r.insert("z".into(), Value::Null);
        r
    }

    fn ev(src: &str) -> Result<Value> {
        let r = rec();
        Udf::compile(src, &schema_of(&r), Limits::default())?.eval(&r)
    }

    #[test]
    fn programas_completos() {
        assert_eq!(ev("1 + 2 * 3"), Ok(Value::Int(7)));
        assert_eq!(ev("rec.n * rec.x"), Ok(Value::Float(25.0)));
        assert_eq!(ev("upper(rec.s) + \"!\""), Ok(Value::from("OLÁ!")));
        assert_eq!(
            ev("let a = rec.n; let b = a * 2; b - a"),
            Ok(Value::Int(10))
        );
        assert_eq!(
            ev("if rec.n > 5 and rec.b { \"grande\" } else { \"pequeno\" }"),
            Ok(Value::from("grande"))
        );
        assert_eq!(ev("coalesce(rec.z, 42)"), Ok(Value::Int(42)));
        assert_eq!(ev("round(rec.x * 3)"), Ok(Value::Int(8)));
        assert_eq!(ev("substr(rec.s, 1, 5) == \"lá\""), Ok(Value::Bool(true)));
        assert_eq!(ev("len(rec.s) + len(\"ab\")"), Ok(Value::Int(5)));
        assert_eq!(ev("contains(lower(rec.s), \"o\")"), Ok(Value::Bool(true)));
        assert_eq!(ev("str(rec.n) + \"x\""), Ok(Value::from("10x")));
        assert_eq!(ev("max(abs(-3), min(9, 4))"), Ok(Value::Int(4)));
    }

    #[test]
    fn curto_circuito() {
        // O lado direito dividiria por zero se fosse avaliado.
        assert_eq!(ev("false and 1 / 0 == 1"), Ok(Value::Bool(false)));
        assert_eq!(ev("true or 1 / 0 == 1"), Ok(Value::Bool(true)));
        assert!(ev("true and 1 / 0 == 1").is_err());
        assert_eq!(ev("if true { 1 } else { 1 / 0 }"), Ok(Value::Int(1)));
    }

    #[test]
    fn escopo_e_sombreamento() {
        assert_eq!(ev("let a = 1; let a = a + 1; a"), Ok(Value::Int(2)));
        assert_eq!(
            ev("10 + { let a = 5; let b = 6; a * b } + 1"),
            Ok(Value::Int(41))
        );
        assert_eq!(
            ev("let a = 2; (a + { let a = 10; a }) * a"),
            Ok(Value::Int(24))
        );
        assert_eq!(
            ev("if rec.b { let q = 3; q } else { 0 }"),
            Ok(Value::Int(3))
        );
    }

    #[test]
    fn tipo_de_retorno() {
        let r = rec();
        let u = Udf::compile("rec.n / 2.0", &schema_of(&r), Limits::default()).unwrap();
        assert_eq!(u.return_type(), Type::Float);
        assert!(!u.program().code().is_empty());
        assert_eq!(u.limits(), &Limits::default());
    }

    #[test]
    fn erros_estaticos_com_posicao() {
        let e = ev("1 +\n  \"a\"").unwrap_err();
        assert!(matches!(e, UdfError::Type { .. }));
        assert_eq!(e.pos(), Pos::new(1, 3));
        assert!(matches!(
            ev("rec.nao_existe").unwrap_err(),
            UdfError::Type { .. }
        ));
        assert!(matches!(ev("1 $ 2").unwrap_err(), UdfError::Lex { .. }));
        assert!(matches!(ev("1 +").unwrap_err(), UdfError::Parse { .. }));
    }

    #[test]
    fn erros_de_execucao_com_posicao() {
        let e = ev("1 +\n 10 / (rec.n - 10)").unwrap_err();
        assert!(matches!(e, UdfError::Runtime { .. }));
        assert_eq!(e.pos(), Pos::new(2, 5));
        // campo declarado Int mas nulo em execução
        let mut sc = Schema::new();
        sc.insert("v".into(), Type::Int);
        let u = Udf::compile("rec.v + 1", &sc, Limits::default()).unwrap();
        assert!(matches!(
            u.eval(&Record::new()),
            Err(UdfError::Runtime { .. })
        ));
        let u = Udf::compile("coalesce(rec.v, 0) + 1", &sc, Limits::default()).unwrap();
        assert_eq!(u.eval(&Record::new()), Ok(Value::Int(1)));
    }

    #[test]
    fn fuel_exhausted_em_programa_grande() {
        let src = vec!["1"; 100].join(" + ");
        let lim = Limits {
            max_fuel: 50,
            max_depth: 1000,
            ..Limits::default()
        };
        let u = Udf::compile(&src, &Schema::new(), lim).unwrap();
        assert!(matches!(
            u.eval(&Record::new()),
            Err(UdfError::FuelExhausted { .. })
        ));
        let lim = Limits {
            max_depth: 1000,
            ..Limits::default()
        };
        let u = Udf::compile(&src, &Schema::new(), lim).unwrap();
        assert_eq!(u.eval(&Record::new()), Ok(Value::Int(100)));
    }

    #[test]
    fn explosao_de_string_vira_limit_exceeded() {
        let mut src = String::from("let a = \"xxxxxxxx\";");
        for i in 0..40 {
            src.push_str(&format!("let a = a + a; # {i}\n"));
        }
        src.push_str("len(a)");
        let u = Udf::compile(&src, &Schema::new(), Limits::default()).unwrap();
        assert!(matches!(
            u.eval(&Record::new()),
            Err(UdfError::LimitExceeded { .. })
        ));
    }

    #[test]
    fn limites_de_compilacao() {
        let lim = Limits {
            max_source_len: 10,
            ..Limits::default()
        };
        let e = Udf::compile("1 + 1 + 1 + 1 + 1", &Schema::new(), lim).unwrap_err();
        assert!(matches!(e, UdfError::LimitExceeded { .. }));
        let lim = Limits {
            max_code_len: 3,
            ..Limits::default()
        };
        assert!(Udf::compile("1+2+3", &Schema::new(), lim).is_err());
        let src = format!("{}1{}", "(".repeat(100_000), ")".repeat(100_000));
        let lim = Limits {
            max_source_len: 1 << 20,
            ..Limits::default()
        };
        let e = Udf::compile(&src, &Schema::new(), lim).unwrap_err();
        assert!(matches!(e, UdfError::LimitExceeded { .. }));
    }

    #[test]
    fn pilha_limitada_em_execucao() {
        let src = format!("{}1{}", "1 + (".repeat(20), ")".repeat(20));
        let lim = Limits {
            max_stack: 10,
            ..Limits::default()
        };
        let u = Udf::compile(&src, &Schema::new(), lim).unwrap();
        assert!(matches!(
            u.eval(&Record::new()),
            Err(UdfError::LimitExceeded { .. })
        ));
    }

    #[test]
    fn determinismo() {
        let r = rec();
        let u = Udf::compile(
            "upper(rec.s) + str(rec.n)",
            &schema_of(&r),
            Limits::default(),
        )
        .unwrap();
        assert_eq!(u.eval(&r), u.eval(&r));
        let (_, a) = u.eval_stats(&r).unwrap();
        let (_, b) = u.eval_stats(&r).unwrap();
        assert_eq!(a, b);
    }
}
