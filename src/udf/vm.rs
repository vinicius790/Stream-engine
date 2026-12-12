//! Máquina virtual de pilha com combustível e limites de pilha/strings.
//!
//! Cada instrução custa 1 de combustível, mais `bytes/16` para cada string
//! movimentada. Nunca entra em pânico: toda falha é um [`UdfError`].

use super::compile::{Op, Program};
use super::error::{Pos, Result, UdfError};
use super::types::{Limits, Record, Value};
use std::cmp::Ordering;

/// Estatísticas de uma execução.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ExecStats {
    /// Combustível consumido.
    pub fuel_used: u64,
    /// Maior altura de pilha observada.
    pub max_stack: usize,
}

struct Vm<'a> {
    stack: Vec<Value>,
    fuel: u64,
    high: usize,
    limits: &'a Limits,
}

fn str_cost(v: &Value) -> u64 {
    match v {
        Value::Str(s) => u64::try_from(s.len() / 16).unwrap_or(u64::MAX),
        _ => 0,
    }
}

impl Vm<'_> {
    fn charge(&mut self, n: u64, pos: Pos) -> Result<()> {
        match self.fuel.checked_sub(n) {
            Some(f) => {
                self.fuel = f;
                Ok(())
            }
            None => {
                self.fuel = 0;
                Err(UdfError::FuelExhausted { pos })
            }
        }
    }

    fn push(&mut self, v: Value, pos: Pos) -> Result<()> {
        if self.stack.len() >= self.limits.max_stack {
            return Err(UdfError::limit(pos, "tamanho da pilha"));
        }
        if let Value::Str(s) = &v {
            if s.len() > self.limits.max_str_len {
                return Err(UdfError::limit(pos, "tamanho de string"));
            }
        }
        self.stack.push(v);
        self.high = self.high.max(self.stack.len());
        Ok(())
    }

    fn pop(&mut self, pos: Pos) -> Result<Value> {
        self.stack
            .pop()
            .ok_or_else(|| UdfError::runtime(pos, "pilha vazia"))
    }
}

fn num(v: &Value) -> Option<f64> {
    match v {
        Value::Int(i) => Some(*i as f64),
        Value::Float(x) => Some(*x),
        _ => None,
    }
}

fn arith(op: Op, a: &Value, b: &Value, pos: Pos, limits: &Limits) -> Result<Value> {
    let rt = |m: String| UdfError::runtime(pos, m);
    let bad = || {
        rt(format!(
            "operandos inválidos: {} e {}",
            a.type_of(),
            b.type_of()
        ))
    };
    match (a, b) {
        (Value::Int(x), Value::Int(y)) => {
            let r = match op {
                Op::Add => x.checked_add(*y),
                Op::Sub => x.checked_sub(*y),
                Op::Mul => x.checked_mul(*y),
                Op::Div | Op::Rem if *y == 0 => return Err(rt("divisão por zero".into())),
                Op::Div => x.checked_div(*y),
                Op::Rem => x.checked_rem(*y),
                _ => None,
            };
            r.map(Value::Int)
                .ok_or_else(|| rt("estouro aritmético".into()))
        }
        (Value::Str(x), Value::Str(y)) if op == Op::Add => {
            let total = x.len().saturating_add(y.len());
            if total > limits.max_str_len {
                return Err(UdfError::limit(pos, "tamanho de string"));
            }
            let mut s = String::with_capacity(total);
            s.push_str(x);
            s.push_str(y);
            Ok(Value::Str(s))
        }
        _ => {
            let (Some(x), Some(y)) = (num(a), num(b)) else {
                return Err(bad());
            };
            let r = match op {
                Op::Add => x + y,
                Op::Sub => x - y,
                Op::Mul => x * y,
                Op::Div | Op::Rem if y == 0.0 => return Err(rt("divisão por zero".into())),
                Op::Div => x / y,
                Op::Rem => x % y,
                _ => return Err(bad()),
            };
            if r.is_finite() {
                Ok(Value::Float(r))
            } else {
                Err(rt("resultado de ponto flutuante não finito".into()))
            }
        }
    }
}

fn equal(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Int(_) | Value::Float(_), Value::Int(_) | Value::Float(_)) => match (a, b) {
            (Value::Int(x), Value::Int(y)) => x == y,
            _ => num(a) == num(b),
        },
        _ => a == b,
    }
}

fn compare(op: Op, a: &Value, b: &Value, pos: Pos) -> Result<Value> {
    let ord: Option<Ordering> = match (a, b) {
        (Value::Int(x), Value::Int(y)) => Some(x.cmp(y)),
        (Value::Str(x), Value::Str(y)) => Some(x.cmp(y)),
        _ => match (num(a), num(b)) {
            (Some(x), Some(y)) => x.partial_cmp(&y),
            _ => {
                return Err(UdfError::runtime(
                    pos,
                    format!(
                        "não é possível comparar {} com {}",
                        a.type_of(),
                        b.type_of()
                    ),
                ))
            }
        },
    };
    Ok(Value::Bool(ord.is_some_and(|o| match op {
        Op::Lt => o.is_lt(),
        Op::Le => o.is_le(),
        Op::Gt => o.is_gt(),
        Op::Ge => o.is_ge(),
        _ => false,
    })))
}

/// Executa o programa sobre o registro e devolve o valor final e estatísticas.
pub fn run(prog: &Program, rec: &Record, limits: &Limits) -> Result<(Value, ExecStats)> {
    let mut vm = Vm {
        stack: Vec::with_capacity(limits.max_stack.min(64)),
        fuel: limits.max_fuel,
        high: 0,
        limits,
    };
    let mut pc = 0usize;
    while let Some(&op) = prog.code.get(pc) {
        let pos = prog.pos.get(pc).copied().unwrap_or_default();
        pc += 1;
        vm.charge(1, pos)?;
        let bad_ref = || UdfError::runtime(pos, "referência inválida no bytecode");
        match op {
            Op::Const(i) => {
                let v = prog.consts.get(i as usize).cloned().ok_or_else(bad_ref)?;
                vm.charge(str_cost(&v), pos)?;
                vm.push(v, pos)?;
            }
            Op::LoadLocal(i) => {
                let v = vm.stack.get(i as usize).cloned().ok_or_else(bad_ref)?;
                vm.charge(str_cost(&v), pos)?;
                vm.push(v, pos)?;
            }
            Op::LoadField(i) => {
                let Some(Value::Str(name)) = prog.consts.get(i as usize) else {
                    return Err(bad_ref());
                };
                let v = rec.get(name).cloned().unwrap_or(Value::Null);
                vm.charge(str_cost(&v), pos)?;
                vm.push(v, pos)?;
            }
            Op::Neg => {
                let v = vm.pop(pos)?;
                let r = match v {
                    Value::Int(i) => i
                        .checked_neg()
                        .map(Value::Int)
                        .ok_or_else(|| UdfError::runtime(pos, "estouro aritmético"))?,
                    Value::Float(x) => Value::Float(-x),
                    o => {
                        return Err(UdfError::runtime(
                            pos,
                            format!("negação inválida para {}", o.type_of()),
                        ))
                    }
                };
                vm.push(r, pos)?;
            }
            Op::Not => match vm.pop(pos)? {
                Value::Bool(b) => vm.push(Value::Bool(!b), pos)?,
                o => {
                    return Err(UdfError::runtime(
                        pos,
                        format!("esperado Bool, obtido {}", o.type_of()),
                    ))
                }
            },
            Op::Add | Op::Sub | Op::Mul | Op::Div | Op::Rem => {
                let b = vm.pop(pos)?;
                let a = vm.pop(pos)?;
                vm.charge(str_cost(&a).saturating_add(str_cost(&b)), pos)?;
                let r = arith(op, &a, &b, pos, limits)?;
                vm.push(r, pos)?;
            }
            Op::Eq | Op::Ne => {
                let b = vm.pop(pos)?;
                let a = vm.pop(pos)?;
                let eq = equal(&a, &b);
                vm.push(Value::Bool(if op == Op::Eq { eq } else { !eq }), pos)?;
            }
            Op::Lt | Op::Le | Op::Gt | Op::Ge => {
                let b = vm.pop(pos)?;
                let a = vm.pop(pos)?;
                vm.charge(str_cost(&a).saturating_add(str_cost(&b)), pos)?;
                let r = compare(op, &a, &b, pos)?;
                vm.push(r, pos)?;
            }
            Op::Jump(t) => pc = t as usize,
            Op::JumpIfFalse(t) => match vm.pop(pos)? {
                Value::Bool(true) => {}
                Value::Bool(false) => pc = t as usize,
                o => {
                    return Err(UdfError::runtime(
                        pos,
                        format!("esperado Bool, obtido {}", o.type_of()),
                    ))
                }
            },
            Op::Squash(n) => {
                let top = vm.pop(pos)?;
                for _ in 0..n {
                    vm.pop(pos)?;
                }
                vm.push(top, pos)?;
            }
            Op::Call(f, argc) => {
                let argc = usize::from(argc);
                let at = vm.stack.len().checked_sub(argc).ok_or_else(bad_ref)?;
                let args = vm.stack.split_off(at);
                let cost = args.iter().fold(0u64, |c, v| c.saturating_add(str_cost(v)));
                vm.charge(cost, pos)?;
                let r = f.call(&args, pos, limits)?;
                vm.charge(str_cost(&r), pos)?;
                vm.push(r, pos)?;
            }
        }
    }
    let result = if vm.stack.len() == 1 {
        vm.pop(Pos::default())?
    } else {
        return Err(UdfError::runtime(
            Pos::default(),
            "pilha final inconsistente",
        ));
    };
    let stats = ExecStats {
        fuel_used: limits.max_fuel.saturating_sub(vm.fuel),
        max_stack: vm.high,
    };
    Ok((result, stats))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::udf::builtins::Builtin;

    fn prog(code: Vec<Op>, consts: Vec<Value>) -> Program {
        let pos = vec![Pos::new(1, 1); code.len()];
        Program {
            code,
            pos,
            consts,
            max_stack: 8,
        }
    }
    fn exec(code: Vec<Op>, consts: Vec<Value>, lim: &Limits) -> Result<Value> {
        run(&prog(code, consts), &Record::new(), lim).map(|r| r.0)
    }

    #[test]
    fn soma_e_estatisticas() {
        let p = prog(
            vec![Op::Const(0), Op::Const(1), Op::Add],
            vec![Value::Int(2), Value::Int(3)],
        );
        let (v, st) = run(&p, &Record::new(), &Limits::default()).unwrap();
        assert_eq!(v, Value::Int(5));
        assert_eq!(st.fuel_used, 3);
        assert_eq!(st.max_stack, 2);
    }

    #[test]
    fn aritmetica_com_erros() {
        let l = Limits::default();
        let bin =
            |op, a: Value, b: Value| exec(vec![Op::Const(0), Op::Const(1), op], vec![a, b], &l);
        assert_eq!(
            bin(Op::Div, Value::Int(7), Value::Int(2)),
            Ok(Value::Int(3))
        );
        assert_eq!(
            bin(Op::Rem, Value::Int(-7), Value::Int(3)),
            Ok(Value::Int(-1))
        );
        assert!(matches!(
            bin(Op::Div, Value::Int(1), Value::Int(0)),
            Err(UdfError::Runtime { .. })
        ));
        assert!(bin(Op::Rem, Value::Int(1), Value::Int(0)).is_err());
        assert!(bin(Op::Div, Value::Int(i64::MIN), Value::Int(-1)).is_err());
        assert!(bin(Op::Add, Value::Int(i64::MAX), Value::Int(1)).is_err());
        assert!(bin(Op::Mul, Value::Int(i64::MAX), Value::Int(2)).is_err());
        assert!(bin(Op::Sub, Value::Int(i64::MIN), Value::Int(1)).is_err());
        assert_eq!(
            bin(Op::Add, Value::Int(1), Value::Float(0.5)),
            Ok(Value::Float(1.5))
        );
        assert!(bin(Op::Div, Value::Float(1.0), Value::Float(0.0)).is_err());
        assert!(bin(Op::Mul, Value::Float(1e300), Value::Float(1e300)).is_err());
        assert!(bin(Op::Add, Value::Int(1), Value::Null).is_err());
        assert!(bin(Op::Add, Value::Bool(true), Value::Bool(true)).is_err());
    }

    #[test]
    fn comparacoes() {
        let l = Limits::default();
        let bin =
            |op, a: Value, b: Value| exec(vec![Op::Const(0), Op::Const(1), op], vec![a, b], &l);
        assert_eq!(
            bin(Op::Lt, Value::Int(1), Value::Float(1.5)),
            Ok(Value::Bool(true))
        );
        assert_eq!(
            bin(Op::Ge, Value::from("b"), Value::from("a")),
            Ok(Value::Bool(true))
        );
        assert_eq!(
            bin(Op::Eq, Value::Int(1), Value::Float(1.0)),
            Ok(Value::Bool(true))
        );
        assert_eq!(bin(Op::Eq, Value::Null, Value::Null), Ok(Value::Bool(true)));
        assert_eq!(
            bin(Op::Ne, Value::Null, Value::Int(0)),
            Ok(Value::Bool(true))
        );
        assert_eq!(
            bin(Op::Lt, Value::Float(f64::NAN), Value::Int(1)),
            Ok(Value::Bool(false))
        );
        assert!(bin(Op::Lt, Value::Null, Value::Int(1)).is_err());
    }

    #[test]
    fn combustivel_esgotado() {
        let lim = Limits {
            max_fuel: 2,
            ..Limits::default()
        };
        let r = exec(
            vec![Op::Const(0), Op::Const(0), Op::Add],
            vec![Value::Int(1)],
            &lim,
        );
        assert!(matches!(r, Err(UdfError::FuelExhausted { .. })));
        let lim = Limits {
            max_fuel: 0,
            ..Limits::default()
        };
        assert!(matches!(
            exec(vec![Op::Const(0)], vec![Value::Int(1)], &lim),
            Err(UdfError::FuelExhausted { .. })
        ));
    }

    #[test]
    fn limite_de_pilha() {
        let lim = Limits {
            max_stack: 2,
            ..Limits::default()
        };
        let r = exec(
            vec![Op::Const(0), Op::Const(0), Op::Const(0)],
            vec![Value::Int(1)],
            &lim,
        );
        assert!(matches!(r, Err(UdfError::LimitExceeded { .. })));
    }

    #[test]
    fn limite_de_string_na_concatenacao() {
        let lim = Limits {
            max_str_len: 5,
            ..Limits::default()
        };
        let r = exec(
            vec![Op::Const(0), Op::Const(0), Op::Add],
            vec![Value::from("abc")],
            &lim,
        );
        assert!(matches!(r, Err(UdfError::LimitExceeded { .. })));
    }

    #[test]
    fn bytecode_malformado_nao_causa_panico() {
        let l = Limits::default();
        assert!(exec(vec![Op::Add], vec![], &l).is_err());
        assert!(exec(vec![Op::Const(9)], vec![], &l).is_err());
        assert!(exec(vec![Op::LoadLocal(3)], vec![], &l).is_err());
        assert!(exec(vec![Op::LoadField(0)], vec![Value::Int(1)], &l).is_err());
        assert!(exec(vec![Op::Call(Builtin::Abs, 2)], vec![], &l).is_err());
        assert!(exec(vec![], vec![], &l).is_err());
        assert!(exec(vec![Op::Const(0), Op::Const(0)], vec![Value::Int(1)], &l).is_err());
        assert!(exec(vec![Op::Squash(5)], vec![], &l).is_err());
        assert!(exec(
            vec![Op::Const(0), Op::JumpIfFalse(1)],
            vec![Value::Int(1)],
            &l
        )
        .is_err());
        assert!(exec(vec![Op::Const(0), Op::Not], vec![Value::Int(1)], &l).is_err());
        assert!(exec(vec![Op::Const(0), Op::Neg], vec![Value::Null], &l).is_err());
        assert!(exec(vec![Op::Const(0), Op::Neg], vec![Value::Int(i64::MIN)], &l).is_err());
    }

    #[test]
    fn campo_ausente_vira_nulo() {
        let p = prog(vec![Op::LoadField(0)], vec![Value::from("zz")]);
        let (v, _) = run(&p, &Record::new(), &Limits::default()).unwrap();
        assert_eq!(v, Value::Null);
    }
}
