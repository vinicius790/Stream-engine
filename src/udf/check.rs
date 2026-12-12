//! Verificador estático de tipos.
//!
//! Regras: aritmética exige números (`Int op Int = Int`, caso contrário `Float`);
//! `+` também concatena `Str`; comparações exigem números ou `Str`; `==`/`!=`
//! exigem tipos unificáveis (`Null` compara com qualquer coisa); `and`/`or`/`not`
//! e a condição do `if` exigem `Bool`; os ramos do `if` precisam unificar.

use super::builtins::Builtin;
use super::error::{Result, UdfError};
use super::parser::{BinOp, Expr, ExprKind, UnOp};
use super::types::{Schema, Type};

/// Verifica a expressão contra o esquema e devolve o tipo do resultado.
pub fn check(e: &Expr, schema: &Schema) -> Result<Type> {
    let mut env = Vec::new();
    infer(e, schema, &mut env)
}

fn infer(e: &Expr, schema: &Schema, env: &mut Vec<(String, Type)>) -> Result<Type> {
    match &e.kind {
        ExprKind::Lit(v) => Ok(v.type_of()),
        ExprKind::Var(n) => env
            .iter()
            .rev()
            .find(|(k, _)| k == n)
            .map(|(_, t)| *t)
            .ok_or_else(|| UdfError::type_err(e.pos, format!("variável desconhecida '{n}'"))),
        ExprKind::Field(n) => schema
            .get(n)
            .copied()
            .ok_or_else(|| UdfError::type_err(e.pos, format!("campo desconhecido '{n}'"))),
        ExprKind::Unary(op, a) => {
            let t = infer(a, schema, env)?;
            match (op, t) {
                (UnOp::Neg, t) if t.is_numeric() => Ok(t),
                (UnOp::Not, Type::Bool) => Ok(Type::Bool),
                _ => Err(UdfError::type_err(
                    e.pos,
                    format!("operador unário {op:?} não se aplica a {t}"),
                )),
            }
        }
        ExprKind::Binary(op, a, b) => {
            let (l, r) = (infer(a, schema, env)?, infer(b, schema, env)?);
            let bad =
                || UdfError::type_err(e.pos, format!("operador {op:?} não se aplica a {l} e {r}"));
            match op {
                BinOp::Add if l == Type::Str && r == Type::Str => Ok(Type::Str),
                BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Rem => {
                    if l.is_numeric() && r.is_numeric() {
                        Ok(if l == Type::Int && r == Type::Int {
                            Type::Int
                        } else {
                            Type::Float
                        })
                    } else {
                        Err(bad())
                    }
                }
                BinOp::Eq | BinOp::Ne => Type::unify(l, r).map(|_| Type::Bool).ok_or_else(bad),
                BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge => {
                    if (l.is_numeric() && r.is_numeric()) || (l == Type::Str && r == Type::Str) {
                        Ok(Type::Bool)
                    } else {
                        Err(bad())
                    }
                }
                BinOp::And | BinOp::Or => {
                    if l == Type::Bool && r == Type::Bool {
                        Ok(Type::Bool)
                    } else {
                        Err(bad())
                    }
                }
            }
        }
        ExprKind::If(c, a, b) => {
            let ct = infer(c, schema, env)?;
            if ct != Type::Bool {
                return Err(UdfError::type_err(
                    c.pos,
                    format!("condição deve ser Bool, encontrado {ct}"),
                ));
            }
            let (ta, tb) = (infer(a, schema, env)?, infer(b, schema, env)?);
            Type::unify(ta, tb).ok_or_else(|| {
                UdfError::type_err(
                    e.pos,
                    format!("ramos do if com tipos incompatíveis: {ta} e {tb}"),
                )
            })
        }
        ExprKind::Block(lets, body) => {
            let mark = env.len();
            for l in lets {
                let t = infer(&l.init, schema, env)?;
                env.push((l.name.clone(), t));
            }
            let r = infer(body, schema, env);
            env.truncate(mark);
            r
        }
        ExprKind::Call(name, args) => {
            let f = Builtin::from_name(name).ok_or_else(|| {
                UdfError::type_err(e.pos, format!("função desconhecida '{name}'"))
            })?;
            let mut tys = Vec::with_capacity(args.len());
            for a in args {
                tys.push(infer(a, schema, env)?);
            }
            f.signature(&tys).map_err(|m| UdfError::type_err(e.pos, m))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::udf::lexer::lex;
    use crate::udf::parser::parse;

    fn ty(src: &str) -> Result<Type> {
        let mut sc = Schema::new();
        sc.insert("n".into(), Type::Int);
        sc.insert("x".into(), Type::Float);
        sc.insert("s".into(), Type::Str);
        sc.insert("b".into(), Type::Bool);
        check(&parse(lex(src)?, 64)?, &sc)
    }

    #[test]
    fn aritmetica_e_concat() {
        assert_eq!(ty("1 + 2"), Ok(Type::Int));
        assert_eq!(ty("rec.n * rec.x"), Ok(Type::Float));
        assert_eq!(ty("rec.s + \"!\""), Ok(Type::Str));
        assert_eq!(ty("-rec.x"), Ok(Type::Float));
        assert!(ty("rec.s + 1").is_err());
        assert!(ty("rec.s - rec.s").is_err());
        assert!(ty("-rec.s").is_err());
        assert!(ty("!1").is_err());
    }

    #[test]
    fn comparacoes_e_booleanos() {
        assert_eq!(ty("rec.n < rec.x"), Ok(Type::Bool));
        assert_eq!(ty("rec.s >= \"a\""), Ok(Type::Bool));
        assert_eq!(ty("rec.s == null"), Ok(Type::Bool));
        assert_eq!(ty("rec.b and not rec.b"), Ok(Type::Bool));
        assert!(ty("rec.s < 1").is_err());
        assert!(ty("rec.s == 1").is_err());
        assert!(ty("rec.n and rec.b").is_err());
        assert!(ty("rec.b < rec.b").is_err());
    }

    #[test]
    fn if_e_let() {
        assert_eq!(ty("if rec.b { 1 } else { 2.5 }"), Ok(Type::Float));
        assert_eq!(ty("if rec.b { null } else { \"a\" }"), Ok(Type::Str));
        assert!(ty("if rec.b { 1 } else { \"a\" }").is_err());
        assert!(ty("if rec.n { 1 } else { 2 }").is_err());
        assert_eq!(ty("let a = 1; let a = \"x\"; a"), Ok(Type::Str));
        assert!(ty("let a = 1; b").is_err());
        // escopo do bloco termina
        assert!(ty("(1 + { let q = 1; q }) + q").is_err());
    }

    #[test]
    fn campos_e_funcoes() {
        assert!(ty("rec.nada").is_err());
        assert_eq!(ty("len(rec.s) + 1"), Ok(Type::Int));
        assert_eq!(ty("coalesce(null, 5)"), Ok(Type::Int));
        assert!(ty("len(1)").is_err());
        assert!(ty("sistema(1)").is_err());
        assert!(ty("abs()").is_err());
    }

    #[test]
    fn erro_de_tipo_tem_posicao() {
        let e = ty("1 +\n  \"a\"").unwrap_err();
        assert!(matches!(e, UdfError::Type { .. }));
        assert_eq!(e.pos().line, 1);
        assert_eq!(e.pos().col, 3);
    }
}
