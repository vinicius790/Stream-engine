//! Funções embutidas seguras: sem E/S, sem relógio, com tamanhos limitados.

use super::error::{Pos, Result, UdfError};
use super::types::{Limits, Type, Value};

/// Função embutida disponível para UDFs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Builtin {
    /// `abs(x)`
    Abs,
    /// `min(a, b)`
    Min,
    /// `max(a, b)`
    Max,
    /// `len(s)` em caracteres.
    Len,
    /// `lower(s)`
    Lower,
    /// `upper(s)`
    Upper,
    /// `substr(s, inicio, tamanho)` em caracteres.
    Substr,
    /// `contains(s, trecho)`
    Contains,
    /// `round(x)` (Int) ou `round(x, casas)` (Float).
    Round,
    /// `coalesce(a, b)`: `b` se `a` for nulo.
    Coalesce,
    /// `str(x)`: representação textual.
    ToStr,
}

fn num(v: &Value) -> Option<f64> {
    match v {
        Value::Int(i) => Some(*i as f64),
        Value::Float(x) => Some(*x),
        _ => None,
    }
}

impl Builtin {
    /// Todas as funções embutidas.
    pub const ALL: [Builtin; 11] = [
        Builtin::Abs,
        Builtin::Min,
        Builtin::Max,
        Builtin::Len,
        Builtin::Lower,
        Builtin::Upper,
        Builtin::Substr,
        Builtin::Contains,
        Builtin::Round,
        Builtin::Coalesce,
        Builtin::ToStr,
    ];

    /// Nome usado no código-fonte.
    pub fn name(self) -> &'static str {
        match self {
            Builtin::Abs => "abs",
            Builtin::Min => "min",
            Builtin::Max => "max",
            Builtin::Len => "len",
            Builtin::Lower => "lower",
            Builtin::Upper => "upper",
            Builtin::Substr => "substr",
            Builtin::Contains => "contains",
            Builtin::Round => "round",
            Builtin::Coalesce => "coalesce",
            Builtin::ToStr => "str",
        }
    }

    /// Procura uma função pelo nome.
    pub fn from_name(n: &str) -> Option<Builtin> {
        Self::ALL.into_iter().find(|b| b.name() == n)
    }

    /// Verifica os tipos dos argumentos e devolve o tipo do resultado.
    pub fn signature(self, args: &[Type]) -> std::result::Result<Type, String> {
        let want = |n: usize| -> std::result::Result<(), String> {
            if args.len() == n {
                Ok(())
            } else {
                Err(format!(
                    "{} espera {n} argumento(s), recebeu {}",
                    self.name(),
                    args.len()
                ))
            }
        };
        let bad = |what: &str| format!("{}: {what}, recebeu {args:?}", self.name());
        match self {
            Builtin::Abs => {
                want(1)?;
                match args[0] {
                    Type::Int => Ok(Type::Int),
                    Type::Float => Ok(Type::Float),
                    _ => Err(bad("esperado número")),
                }
            }
            Builtin::Min | Builtin::Max => {
                want(2)?;
                if !(args[0].is_numeric() && args[1].is_numeric()) {
                    return Err(bad("esperados dois números"));
                }
                Ok(if args[0] == Type::Int && args[1] == Type::Int {
                    Type::Int
                } else {
                    Type::Float
                })
            }
            Builtin::Len => {
                want(1)?;
                if args[0] == Type::Str {
                    Ok(Type::Int)
                } else {
                    Err(bad("esperada Str"))
                }
            }
            Builtin::Lower | Builtin::Upper => {
                want(1)?;
                if args[0] == Type::Str {
                    Ok(Type::Str)
                } else {
                    Err(bad("esperada Str"))
                }
            }
            Builtin::Substr => {
                want(3)?;
                if args == [Type::Str, Type::Int, Type::Int] {
                    Ok(Type::Str)
                } else {
                    Err(bad("esperado (Str, Int, Int)"))
                }
            }
            Builtin::Contains => {
                want(2)?;
                if args == [Type::Str, Type::Str] {
                    Ok(Type::Bool)
                } else {
                    Err(bad("esperado (Str, Str)"))
                }
            }
            Builtin::Round => match args {
                [a] if a.is_numeric() => Ok(Type::Int),
                [a, Type::Int] if a.is_numeric() => Ok(Type::Float),
                [_] | [_, _] => Err(bad("esperado (número) ou (número, Int)")),
                _ => Err(format!(
                    "round espera 1 ou 2 argumentos, recebeu {}",
                    args.len()
                )),
            },
            Builtin::Coalesce => {
                want(2)?;
                Type::unify(args[0], args[1]).ok_or_else(|| bad("tipos incompatíveis"))
            }
            Builtin::ToStr => {
                want(1)?;
                if args[0] == Type::Null {
                    Err(bad("esperado valor não nulo"))
                } else {
                    Ok(Type::Str)
                }
            }
        }
    }

    /// Executa a função sobre valores já empilhados.
    pub fn call(self, args: &[Value], pos: Pos, limits: &Limits) -> Result<Value> {
        let rt = |m: &str| UdfError::runtime(pos, format!("{}: {m}", self.name()));
        let check = |len: usize| -> Result<()> {
            if len > limits.max_str_len {
                Err(UdfError::limit(pos, "tamanho de string"))
            } else {
                Ok(())
            }
        };
        match (self, args) {
            (Builtin::Abs, [Value::Int(i)]) => i
                .checked_abs()
                .map(Value::Int)
                .ok_or_else(|| rt("estouro aritmético")),
            (Builtin::Abs, [Value::Float(x)]) => Ok(Value::Float(x.abs())),
            (Builtin::Min | Builtin::Max, [a, b]) => {
                let is_min = self == Builtin::Min;
                if let (Value::Int(x), Value::Int(y)) = (a, b) {
                    return Ok(Value::Int(if is_min { *x.min(y) } else { *x.max(y) }));
                }
                match (num(a), num(b)) {
                    (Some(x), Some(y)) => {
                        Ok(Value::Float(if is_min { x.min(y) } else { x.max(y) }))
                    }
                    _ => Err(rt("argumentos não numéricos")),
                }
            }
            (Builtin::Len, [Value::Str(s)]) => i64::try_from(s.chars().count())
                .map(Value::Int)
                .map_err(|_| rt("tamanho fora do intervalo")),
            (Builtin::Lower, [Value::Str(s)]) => {
                let r = s.to_lowercase();
                check(r.len())?;
                Ok(Value::Str(r))
            }
            (Builtin::Upper, [Value::Str(s)]) => {
                let r = s.to_uppercase();
                check(r.len())?;
                Ok(Value::Str(r))
            }
            (Builtin::Substr, [Value::Str(s), Value::Int(a), Value::Int(n)]) => {
                let a = usize::try_from((*a).max(0)).unwrap_or(usize::MAX);
                let n = usize::try_from((*n).max(0)).unwrap_or(usize::MAX);
                Ok(Value::Str(s.chars().skip(a).take(n).collect()))
            }
            (Builtin::Contains, [Value::Str(s), Value::Str(t)]) => {
                Ok(Value::Bool(s.contains(t.as_str())))
            }
            (Builtin::Round, [v]) => match v {
                Value::Int(i) => Ok(Value::Int(*i)),
                Value::Float(x) => {
                    let r = x.round();
                    if r.is_finite() && r.abs() < 9.0e18 {
                        Ok(Value::Int(r as i64))
                    } else {
                        Err(rt("valor fora do intervalo de Int"))
                    }
                }
                _ => Err(rt("esperado número")),
            },
            (Builtin::Round, [v, Value::Int(n)]) => {
                let x = num(v).ok_or_else(|| rt("esperado número"))?;
                if !(0..=15).contains(n) {
                    return Err(rt("casas decimais devem estar em 0..=15"));
                }
                let f = 10f64.powi(*n as i32);
                let r = (x * f).round() / f;
                if r.is_finite() {
                    Ok(Value::Float(r))
                } else {
                    Err(rt("resultado não finito"))
                }
            }
            (Builtin::Coalesce, [Value::Null, b]) => Ok(b.clone()),
            (Builtin::Coalesce, [a, _]) => Ok(a.clone()),
            (Builtin::ToStr, [v]) if *v != Value::Null => {
                let s = v.to_string();
                check(s.len())?;
                Ok(Value::Str(s))
            }
            _ => Err(rt("argumentos inválidos")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn call(b: Builtin, a: &[Value]) -> Result<Value> {
        b.call(a, Pos::new(1, 1), &Limits::default())
    }
    fn s(x: &str) -> Value {
        Value::from(x)
    }

    #[test]
    fn nomes_ida_e_volta() {
        for b in Builtin::ALL {
            assert_eq!(Builtin::from_name(b.name()), Some(b));
        }
        assert_eq!(Builtin::from_name("system"), None);
    }

    #[test]
    fn assinaturas() {
        use Type::*;
        assert_eq!(Builtin::Abs.signature(&[Int]), Ok(Int));
        assert!(Builtin::Abs.signature(&[Str]).is_err());
        assert!(Builtin::Abs.signature(&[]).is_err());
        assert_eq!(Builtin::Min.signature(&[Int, Float]), Ok(Float));
        assert_eq!(Builtin::Max.signature(&[Int, Int]), Ok(Int));
        assert_eq!(Builtin::Substr.signature(&[Str, Int, Int]), Ok(Str));
        assert!(Builtin::Substr.signature(&[Str, Int]).is_err());
        assert_eq!(Builtin::Round.signature(&[Float]), Ok(Int));
        assert_eq!(Builtin::Round.signature(&[Float, Int]), Ok(Float));
        assert!(Builtin::Round.signature(&[Float, Float]).is_err());
        assert!(Builtin::Round.signature(&[]).is_err());
        assert_eq!(Builtin::Coalesce.signature(&[Null, Int]), Ok(Int));
        assert!(Builtin::Coalesce.signature(&[Str, Int]).is_err());
        assert!(Builtin::ToStr.signature(&[Null]).is_err());
        assert_eq!(Builtin::Contains.signature(&[Str, Str]), Ok(Bool));
        assert_eq!(Builtin::Len.signature(&[Str]), Ok(Int));
    }

    #[test]
    fn numericas() {
        assert_eq!(call(Builtin::Abs, &[Value::Int(-3)]), Ok(Value::Int(3)));
        assert!(call(Builtin::Abs, &[Value::Int(i64::MIN)]).is_err());
        assert_eq!(
            call(Builtin::Abs, &[Value::Float(-1.5)]),
            Ok(Value::Float(1.5))
        );
        assert_eq!(
            call(Builtin::Min, &[Value::Int(2), Value::Int(5)]),
            Ok(Value::Int(2))
        );
        assert_eq!(
            call(Builtin::Max, &[Value::Int(2), Value::Float(5.5)]),
            Ok(Value::Float(5.5))
        );
        assert_eq!(
            call(Builtin::Round, &[Value::Float(2.5)]),
            Ok(Value::Int(3))
        );
        assert_eq!(
            call(Builtin::Round, &[Value::Float(-2.5)]),
            Ok(Value::Int(-3))
        );
        assert!(call(Builtin::Round, &[Value::Float(1e30)]).is_err());
        assert_eq!(
            call(Builtin::Round, &[Value::Float(1.23456), Value::Int(2)]),
            Ok(Value::Float(1.23))
        );
        assert!(call(Builtin::Round, &[Value::Float(1.0), Value::Int(99)]).is_err());
        assert!(call(Builtin::Round, &[Value::Float(1.0), Value::Int(-1)]).is_err());
    }

    #[test]
    fn textuais() {
        assert_eq!(call(Builtin::Len, &[s("açaí")]), Ok(Value::Int(4)));
        assert_eq!(call(Builtin::Lower, &[s("AbC")]), Ok(s("abc")));
        assert_eq!(call(Builtin::Upper, &[s("abç")]), Ok(s("ABÇ")));
        assert_eq!(
            call(
                Builtin::Substr,
                &[s("abcdef"), Value::Int(1), Value::Int(3)]
            ),
            Ok(s("bcd"))
        );
        assert_eq!(
            call(Builtin::Substr, &[s("abc"), Value::Int(-5), Value::Int(2)]),
            Ok(s("ab"))
        );
        assert_eq!(
            call(Builtin::Substr, &[s("abc"), Value::Int(9), Value::Int(2)]),
            Ok(s(""))
        );
        assert_eq!(
            call(
                Builtin::Substr,
                &[s("abc"), Value::Int(0), Value::Int(i64::MAX)]
            ),
            Ok(s("abc"))
        );
        assert_eq!(
            call(Builtin::Contains, &[s("banana"), s("nan")]),
            Ok(Value::Bool(true))
        );
        assert_eq!(
            call(Builtin::Contains, &[s("banana"), s("x")]),
            Ok(Value::Bool(false))
        );
        assert_eq!(call(Builtin::ToStr, &[Value::Float(1.0)]), Ok(s("1.0")));
        assert!(call(Builtin::ToStr, &[Value::Null]).is_err());
    }

    #[test]
    fn coalesce_e_tipos_invalidos() {
        assert_eq!(
            call(Builtin::Coalesce, &[Value::Null, Value::Int(7)]),
            Ok(Value::Int(7))
        );
        assert_eq!(
            call(Builtin::Coalesce, &[Value::Int(1), Value::Int(7)]),
            Ok(Value::Int(1))
        );
        assert!(call(Builtin::Len, &[Value::Int(1)]).is_err());
        assert!(call(Builtin::Upper, &[]).is_err());
    }

    #[test]
    fn limite_de_string() {
        let lim = Limits {
            max_str_len: 4,
            ..Limits::default()
        };
        let r = Builtin::Upper.call(&[s("ssss")], Pos::new(1, 1), &lim);
        assert_eq!(r, Ok(s("SSSS")));
        let r = Builtin::Upper.call(&[s("ßß")], Pos::new(1, 1), &lim);
        assert_eq!(r, Ok(s("SSSS")));
        let r = Builtin::Upper.call(&[s("ßßß")], Pos::new(1, 1), &lim);
        assert!(matches!(r, Err(UdfError::LimitExceeded { .. })));
        let r = Builtin::ToStr.call(&[Value::Int(123_456)], Pos::new(1, 1), &lim);
        assert!(matches!(r, Err(UdfError::LimitExceeded { .. })));
    }
}
