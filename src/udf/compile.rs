//! Compilador da AST (já verificada) para bytecode de pilha.
//!
//! Todos os saltos são para frente, portanto a execução sempre termina.

use super::builtins::Builtin;
use super::error::{Pos, Result, UdfError};
use super::parser::{BinOp, Expr, ExprKind, UnOp};
use super::types::{Limits, Value};

/// Instrução da VM.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    /// Empilha a constante de índice dado.
    Const(u32),
    /// Empilha a cópia do local no índice absoluto da pilha.
    LoadLocal(u32),
    /// Empilha o campo do registro cujo nome é a constante (nulo se ausente).
    LoadField(u32),
    /// Negação aritmética.
    Neg,
    /// Negação lógica.
    Not,
    /// Soma ou concatenação.
    Add,
    /// Subtração.
    Sub,
    /// Multiplicação.
    Mul,
    /// Divisão.
    Div,
    /// Resto.
    Rem,
    /// Igualdade.
    Eq,
    /// Diferença.
    Ne,
    /// Menor.
    Lt,
    /// Menor ou igual.
    Le,
    /// Maior.
    Gt,
    /// Maior ou igual.
    Ge,
    /// Salto incondicional (para frente).
    Jump(u32),
    /// Desempilha um Bool e salta se falso.
    JumpIfFalse(u32),
    /// Desempilha o topo, descarta `n` locais e reempilha o topo.
    Squash(u32),
    /// Chama uma função embutida com `argc` argumentos.
    Call(Builtin, u8),
}

/// Programa compilado.
#[derive(Debug, Clone, PartialEq)]
pub struct Program {
    pub(super) code: Vec<Op>,
    pub(super) pos: Vec<Pos>,
    pub(super) consts: Vec<Value>,
    pub(super) max_stack: usize,
}

impl Program {
    /// Instruções do programa.
    pub fn code(&self) -> &[Op] {
        &self.code
    }
    /// Altura máxima de pilha que o programa pode atingir (estimativa estática).
    pub fn max_stack(&self) -> usize {
        self.max_stack
    }
    /// Listagem legível, uma instrução por linha, com posição de origem.
    pub fn disassemble(&self) -> String {
        let mut s = String::new();
        for (i, op) in self.code.iter().enumerate() {
            let p = self.pos.get(i).copied().unwrap_or_default();
            s.push_str(&format!("{i:04} [{p}] {op:?}\n"));
        }
        s
    }
}

struct Compiler<'a> {
    code: Vec<Op>,
    pos: Vec<Pos>,
    consts: Vec<Value>,
    depth: usize,
    max: usize,
    scopes: Vec<(String, usize)>,
    limits: &'a Limits,
}

fn to_u32(n: usize, pos: Pos) -> Result<u32> {
    u32::try_from(n).map_err(|_| UdfError::limit(pos, "tamanho do bytecode"))
}

impl Compiler<'_> {
    fn emit(&mut self, op: Op, pos: Pos, pop: usize, push: usize) -> Result<usize> {
        if self.code.len() >= self.limits.max_code_len {
            return Err(UdfError::limit(pos, "tamanho do bytecode"));
        }
        self.depth = self.depth.saturating_sub(pop).saturating_add(push);
        self.max = self.max.max(self.depth);
        self.code.push(op);
        self.pos.push(pos);
        Ok(self.code.len() - 1)
    }

    fn konst(&mut self, v: Value, pos: Pos) -> Result<u32> {
        if let Value::Str(s) = &v {
            if s.len() > self.limits.max_str_len {
                return Err(UdfError::limit(pos, "tamanho de string"));
            }
        }
        if self.consts.len() >= self.limits.max_code_len {
            return Err(UdfError::limit(pos, "constantes demais"));
        }
        self.consts.push(v);
        to_u32(self.consts.len() - 1, pos)
    }

    fn patch(&mut self, at: usize, pos: Pos) -> Result<()> {
        let target = to_u32(self.code.len(), pos)?;
        match self.code.get_mut(at) {
            Some(Op::Jump(t) | Op::JumpIfFalse(t)) => {
                *t = target;
                Ok(())
            }
            _ => Err(UdfError::compile(pos, "salto inválido")),
        }
    }

    fn expr(&mut self, e: &Expr) -> Result<()> {
        let pos = e.pos;
        match &e.kind {
            ExprKind::Lit(v) => {
                let k = self.konst(v.clone(), pos)?;
                self.emit(Op::Const(k), pos, 0, 1)?;
            }
            ExprKind::Var(n) => {
                let slot = self
                    .scopes
                    .iter()
                    .rev()
                    .find(|(k, _)| k == n)
                    .map(|(_, s)| *s)
                    .ok_or_else(|| UdfError::compile(pos, format!("variável '{n}' sem escopo")))?;
                self.emit(Op::LoadLocal(to_u32(slot, pos)?), pos, 0, 1)?;
            }
            ExprKind::Field(n) => {
                let k = self.konst(Value::Str(n.clone()), pos)?;
                self.emit(Op::LoadField(k), pos, 0, 1)?;
            }
            ExprKind::Unary(op, a) => {
                self.expr(a)?;
                let o = if *op == UnOp::Neg { Op::Neg } else { Op::Not };
                self.emit(o, pos, 1, 1)?;
            }
            ExprKind::Binary(BinOp::And, a, b) => {
                // a and b == if a { b } else { false }
                self.expr(a)?;
                let jf = self.emit(Op::JumpIfFalse(0), pos, 1, 0)?;
                let d = self.depth;
                self.expr(b)?;
                let j = self.emit(Op::Jump(0), pos, 0, 0)?;
                self.patch(jf, pos)?;
                self.depth = d;
                let k = self.konst(Value::Bool(false), pos)?;
                self.emit(Op::Const(k), pos, 0, 1)?;
                self.patch(j, pos)?;
            }
            ExprKind::Binary(BinOp::Or, a, b) => {
                // a or b == if a { true } else { b }
                self.expr(a)?;
                let jf = self.emit(Op::JumpIfFalse(0), pos, 1, 0)?;
                let d = self.depth;
                let k = self.konst(Value::Bool(true), pos)?;
                self.emit(Op::Const(k), pos, 0, 1)?;
                let j = self.emit(Op::Jump(0), pos, 0, 0)?;
                self.patch(jf, pos)?;
                self.depth = d;
                self.expr(b)?;
                self.patch(j, pos)?;
            }
            ExprKind::Binary(op, a, b) => {
                self.expr(a)?;
                self.expr(b)?;
                let o = match op {
                    BinOp::Add => Op::Add,
                    BinOp::Sub => Op::Sub,
                    BinOp::Mul => Op::Mul,
                    BinOp::Div => Op::Div,
                    BinOp::Rem => Op::Rem,
                    BinOp::Eq => Op::Eq,
                    BinOp::Ne => Op::Ne,
                    BinOp::Lt => Op::Lt,
                    BinOp::Le => Op::Le,
                    BinOp::Gt => Op::Gt,
                    BinOp::Ge => Op::Ge,
                    BinOp::And | BinOp::Or => {
                        return Err(UdfError::compile(pos, "operador lógico"))
                    }
                };
                self.emit(o, pos, 2, 1)?;
            }
            ExprKind::If(c, a, b) => {
                self.expr(c)?;
                let jf = self.emit(Op::JumpIfFalse(0), pos, 1, 0)?;
                let d = self.depth;
                self.expr(a)?;
                let j = self.emit(Op::Jump(0), pos, 0, 0)?;
                self.patch(jf, pos)?;
                self.depth = d;
                self.expr(b)?;
                self.patch(j, pos)?;
            }
            ExprKind::Block(lets, body) => {
                let mark = self.scopes.len();
                for l in lets {
                    self.expr(&l.init)?;
                    self.scopes
                        .push((l.name.clone(), self.depth.saturating_sub(1)));
                }
                self.expr(body)?;
                if !lets.is_empty() {
                    let n = to_u32(lets.len(), pos)?;
                    self.emit(Op::Squash(n), pos, lets.len() + 1, 1)?;
                }
                self.scopes.truncate(mark);
            }
            ExprKind::Call(name, args) => {
                let f = Builtin::from_name(name).ok_or_else(|| {
                    UdfError::compile(pos, format!("função desconhecida '{name}'"))
                })?;
                let argc = u8::try_from(args.len())
                    .map_err(|_| UdfError::compile(pos, "argumentos demais"))?;
                for a in args {
                    self.expr(a)?;
                }
                self.emit(Op::Call(f, argc), pos, args.len(), 1)?;
            }
        }
        Ok(())
    }
}

/// Compila uma expressão verificada para bytecode, respeitando `limits`.
pub fn compile(e: &Expr, limits: &Limits) -> Result<Program> {
    let mut c = Compiler {
        code: Vec::new(),
        pos: Vec::new(),
        consts: Vec::new(),
        depth: 0,
        max: 0,
        scopes: Vec::new(),
        limits,
    };
    c.expr(e)?;
    Ok(Program {
        code: c.code,
        pos: c.pos,
        consts: c.consts,
        max_stack: c.max,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::udf::lexer::lex;
    use crate::udf::parser::parse;

    fn comp(src: &str, lim: &Limits) -> Result<Program> {
        compile(&parse(lex(src)?, 64)?, lim)
    }

    #[test]
    fn aritmetica_simples() {
        let p = comp("1 + 2", &Limits::default()).unwrap();
        assert_eq!(p.code(), &[Op::Const(0), Op::Const(1), Op::Add]);
        assert_eq!(p.max_stack(), 2);
        assert!(p.disassemble().contains("Add"));
    }

    #[test]
    fn saltos_para_frente() {
        let p = comp("if true { 1 } else { 2 }", &Limits::default()).unwrap();
        for (i, op) in p.code().iter().enumerate() {
            if let Op::Jump(t) | Op::JumpIfFalse(t) = op {
                assert!(*t as usize > i && *t as usize <= p.code().len());
            }
        }
        assert_eq!(p.max_stack(), 1);
    }

    #[test]
    fn locais_usam_slots_absolutos() {
        let p = comp("1 + { let a = 5; a }", &Limits::default()).unwrap();
        // Const 1 ocupa o slot 0; `a` ocupa o slot 1.
        assert!(p.code().contains(&Op::LoadLocal(1)));
        assert!(p.code().contains(&Op::Squash(1)));
    }

    #[test]
    fn limite_de_codigo() {
        let lim = Limits {
            max_code_len: 5,
            ..Limits::default()
        };
        let e = comp("1+2+3+4+5", &lim).unwrap_err();
        assert!(matches!(e, UdfError::LimitExceeded { .. }));
    }

    #[test]
    fn limite_de_string_literal() {
        let lim = Limits {
            max_str_len: 3,
            ..Limits::default()
        };
        assert!(comp("\"abc\"", &lim).is_ok());
        assert!(matches!(
            comp("\"abcd\"", &lim).unwrap_err(),
            UdfError::LimitExceeded { .. }
        ));
    }

    #[test]
    fn variavel_sem_escopo_e_erro_de_compilacao() {
        let e = comp("zzz", &Limits::default()).unwrap_err();
        assert!(matches!(e, UdfError::Compile { .. }));
    }
}
