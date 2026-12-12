//! Parser Pratt (precedência de operadores) que produz a AST da UDF.
//!
//! Gramática (resumo):
//! ```text
//! programa := let* expr
//! let      := "let" ident "=" expr ";"
//! expr     := literal | ident | ident "(" args ")" | "rec" "." ident
//!           | "(" expr ")" | "{" let* expr "}" | "if" expr "{" ... "}" "else" ("{" ... "}" | if)
//!           | unário expr | expr binário expr
//! ```

use super::error::{Pos, Result, UdfError};
use super::lexer::{Tok, Token};
use super::types::Value;

/// Operador unário.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnOp {
    /// Negação aritmética.
    Neg,
    /// Negação lógica.
    Not,
}

/// Operador binário.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinOp {
    /// `+` (soma ou concatenação de strings).
    Add,
    /// `-`
    Sub,
    /// `*`
    Mul,
    /// `/`
    Div,
    /// `%`
    Rem,
    /// `==`
    Eq,
    /// `!=`
    Ne,
    /// `<`
    Lt,
    /// `<=`
    Le,
    /// `>`
    Gt,
    /// `>=`
    Ge,
    /// `and` / `&&` (curto-circuito)
    And,
    /// `or` / `||` (curto-circuito)
    Or,
}

/// Declaração `let nome = init;`.
#[derive(Debug, Clone, PartialEq)]
pub struct Let {
    /// Nome da variável.
    pub name: String,
    /// Expressão inicial.
    pub init: Expr,
    /// Posição do nome.
    pub pos: Pos,
}

/// Forma de uma expressão.
#[derive(Debug, Clone, PartialEq)]
pub enum ExprKind {
    /// Literal.
    Lit(Value),
    /// Variável local.
    Var(String),
    /// Acesso `rec.campo`.
    Field(String),
    /// Operação unária.
    Unary(UnOp, Box<Expr>),
    /// Operação binária.
    Binary(BinOp, Box<Expr>, Box<Expr>),
    /// `if cond { a } else { b }`.
    If(Box<Expr>, Box<Expr>, Box<Expr>),
    /// Bloco com `let`s e expressão final.
    Block(Vec<Let>, Box<Expr>),
    /// Chamada de função embutida.
    Call(String, Vec<Expr>),
}

/// Expressão com posição e profundidade da subárvore.
#[derive(Debug, Clone, PartialEq)]
pub struct Expr {
    /// Forma.
    pub kind: ExprKind,
    /// Posição (do operador, para operações).
    pub pos: Pos,
    /// Profundidade da subárvore (folha = 1).
    pub depth: u32,
}

static EOF_TOKEN: Token = Token {
    tok: Tok::Eof,
    pos: Pos { line: 0, col: 0 },
};

struct Parser {
    toks: Vec<Token>,
    i: usize,
    rec: u32,
    max_depth: u32,
}

fn infix(t: &Tok) -> Option<(BinOp, u8)> {
    Some(match t {
        Tok::OrOr | Tok::Or => (BinOp::Or, 1),
        Tok::AndAnd | Tok::And => (BinOp::And, 2),
        Tok::EqEq => (BinOp::Eq, 3),
        Tok::NotEq => (BinOp::Ne, 3),
        Tok::Lt => (BinOp::Lt, 4),
        Tok::Le => (BinOp::Le, 4),
        Tok::Gt => (BinOp::Gt, 4),
        Tok::Ge => (BinOp::Ge, 4),
        Tok::Plus => (BinOp::Add, 5),
        Tok::Minus => (BinOp::Sub, 5),
        Tok::Star => (BinOp::Mul, 6),
        Tok::Slash => (BinOp::Div, 6),
        Tok::Percent => (BinOp::Rem, 6),
        _ => return None,
    })
}

const UNARY_BP: u8 = 7;

impl Parser {
    fn peek(&self) -> &Token {
        self.toks.get(self.i).unwrap_or(&EOF_TOKEN)
    }

    fn next(&mut self) -> Token {
        let t = self.peek().clone();
        if self.i < self.toks.len() {
            self.i += 1;
        }
        t
    }

    fn expect(&mut self, tok: Tok, what: &str) -> Result<Pos> {
        let t = self.peek().clone();
        if t.tok == tok {
            self.next();
            Ok(t.pos)
        } else {
            Err(UdfError::parse(
                t.pos,
                format!("esperado {what}, encontrado {:?}", t.tok),
            ))
        }
    }

    fn mk(&self, kind: ExprKind, pos: Pos) -> Result<Expr> {
        let child = match &kind {
            ExprKind::Unary(_, a) => a.depth,
            ExprKind::Binary(_, a, b) => a.depth.max(b.depth),
            ExprKind::If(a, b, c) => a.depth.max(b.depth).max(c.depth),
            ExprKind::Block(lets, body) => lets
                .iter()
                .map(|l| l.init.depth)
                .max()
                .unwrap_or(0)
                .max(body.depth),
            ExprKind::Call(_, args) => args.iter().map(|a| a.depth).max().unwrap_or(0),
            _ => 0,
        };
        let depth = child.saturating_add(1);
        if depth > self.max_depth {
            return Err(UdfError::limit(pos, "profundidade da expressão"));
        }
        Ok(Expr { kind, pos, depth })
    }

    fn expr(&mut self, min_bp: u8) -> Result<Expr> {
        let mut lhs = self.prefix()?;
        loop {
            let t = self.peek().clone();
            let Some((op, lbp)) = infix(&t.tok) else {
                break;
            };
            if lbp < min_bp {
                break;
            }
            self.next();
            let rhs = self.expr(lbp + 1)?;
            lhs = self.mk(ExprKind::Binary(op, Box::new(lhs), Box::new(rhs)), t.pos)?;
        }
        Ok(lhs)
    }

    fn prefix(&mut self) -> Result<Expr> {
        self.rec += 1;
        let r = if self.rec > self.max_depth {
            Err(UdfError::limit(self.peek().pos, "aninhamento da expressão"))
        } else {
            self.prefix_inner()
        };
        self.rec -= 1;
        r
    }

    fn lit(&self, v: Value, pos: Pos) -> Result<Expr> {
        self.mk(ExprKind::Lit(v), pos)
    }

    fn prefix_inner(&mut self) -> Result<Expr> {
        let t = self.next();
        let pos = t.pos;
        match t.tok {
            Tok::Int(i) => self.lit(Value::Int(i), pos),
            Tok::Float(x) => self.lit(Value::Float(x), pos),
            Tok::Str(s) => self.lit(Value::Str(s), pos),
            Tok::True => self.lit(Value::Bool(true), pos),
            Tok::False => self.lit(Value::Bool(false), pos),
            Tok::Null => self.lit(Value::Null, pos),
            Tok::Ident(name) => {
                if self.peek().tok == Tok::LParen {
                    self.next();
                    let mut args = Vec::new();
                    if self.peek().tok == Tok::RParen {
                        self.next();
                    } else {
                        loop {
                            args.push(self.expr(0)?);
                            if self.peek().tok == Tok::Comma {
                                self.next();
                            } else {
                                self.expect(Tok::RParen, "')' ou ','")?;
                                break;
                            }
                        }
                    }
                    self.mk(ExprKind::Call(name, args), pos)
                } else {
                    self.mk(ExprKind::Var(name), pos)
                }
            }
            Tok::Rec => {
                self.expect(Tok::Dot, "'.' após 'rec'")?;
                let f = self.next();
                match f.tok {
                    Tok::Ident(name) => self.mk(ExprKind::Field(name), pos),
                    other => Err(UdfError::parse(
                        f.pos,
                        format!("esperado nome de campo, encontrado {other:?}"),
                    )),
                }
            }
            Tok::Minus => {
                let e = self.expr(UNARY_BP)?;
                self.mk(ExprKind::Unary(UnOp::Neg, Box::new(e)), pos)
            }
            Tok::Bang | Tok::Not => {
                let e = self.expr(UNARY_BP)?;
                self.mk(ExprKind::Unary(UnOp::Not, Box::new(e)), pos)
            }
            Tok::LParen => {
                let e = self.expr(0)?;
                self.expect(Tok::RParen, "')'")?;
                Ok(e)
            }
            Tok::LBrace => self.body(Tok::RBrace, pos),
            Tok::If => {
                let cond = self.expr(0)?;
                let bpos = self.expect(Tok::LBrace, "'{' após condição")?;
                let then = self.body(Tok::RBrace, bpos)?;
                self.expect(Tok::Else, "'else'")?;
                let els = if self.peek().tok == Tok::If {
                    self.prefix()?
                } else {
                    let p = self.expect(Tok::LBrace, "'{' ou 'if' após else")?;
                    self.body(Tok::RBrace, p)?
                };
                self.mk(
                    ExprKind::If(Box::new(cond), Box::new(then), Box::new(els)),
                    pos,
                )
            }
            other => Err(UdfError::parse(
                pos,
                format!("expressão esperada, encontrado {other:?}"),
            )),
        }
    }

    fn let_stmt(&mut self) -> Result<Let> {
        self.next(); // let
        let t = self.next();
        let Tok::Ident(name) = t.tok else {
            return Err(UdfError::parse(
                t.pos,
                format!("esperado nome após 'let', encontrado {:?}", t.tok),
            ));
        };
        self.expect(Tok::Assign, "'='")?;
        let init = self.expr(0)?;
        self.expect(Tok::Semi, "';'")?;
        Ok(Let {
            name,
            init,
            pos: t.pos,
        })
    }

    /// Lê `let*` seguido de expressão e do token de fechamento.
    fn body(&mut self, closer: Tok, pos: Pos) -> Result<Expr> {
        let mut lets = Vec::new();
        while self.peek().tok == Tok::Let {
            lets.push(self.let_stmt()?);
        }
        let body = self.expr(0)?;
        let what = if closer == Tok::Eof {
            "fim do programa"
        } else {
            "'}'"
        };
        self.expect(closer, what)?;
        if lets.is_empty() {
            Ok(body)
        } else {
            self.mk(ExprKind::Block(lets, Box::new(body)), pos)
        }
    }
}

/// Analisa uma lista de tokens (terminada em `Eof`) e devolve a expressão do programa.
///
/// `max_depth` limita aninhamento e profundidade da árvore (`LimitExceeded`).
pub fn parse(tokens: Vec<Token>, max_depth: u32) -> Result<Expr> {
    let mut p = Parser {
        toks: tokens,
        i: 0,
        rec: 0,
        max_depth,
    };
    let pos = p.peek().pos;
    p.body(Tok::Eof, pos)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::udf::lexer::lex;

    fn p(s: &str) -> Result<Expr> {
        parse(lex(s)?, 64)
    }

    fn show(e: &Expr) -> String {
        match &e.kind {
            ExprKind::Lit(v) => v.to_string(),
            ExprKind::Var(n) => n.clone(),
            ExprKind::Field(n) => format!("rec.{n}"),
            ExprKind::Unary(op, a) => format!("({op:?} {})", show(a)),
            ExprKind::Binary(op, a, b) => format!("({op:?} {} {})", show(a), show(b)),
            ExprKind::If(c, a, b) => format!("(if {} {} {})", show(c), show(a), show(b)),
            ExprKind::Block(l, b) => format!("(block {} {})", l.len(), show(b)),
            ExprKind::Call(n, a) => {
                format!("{n}({})", a.iter().map(show).collect::<Vec<_>>().join(","))
            }
        }
    }

    #[test]
    fn precedencia() {
        assert_eq!(show(&p("1 + 2 * 3").unwrap()), "(Add 1 (Mul 2 3))");
        assert_eq!(show(&p("(1 + 2) * 3").unwrap()), "(Mul (Add 1 2) 3)");
        assert_eq!(show(&p("1 - 2 - 3").unwrap()), "(Sub (Sub 1 2) 3)");
        assert_eq!(show(&p("-1 * 2").unwrap()), "(Mul (Neg 1) 2)");
        assert_eq!(
            show(&p("a < b and c or d").unwrap()),
            "(Or (And (Lt a b) c) d)"
        );
        assert_eq!(show(&p("1 + 2 == 3").unwrap()), "(Eq (Add 1 2) 3)");
        assert_eq!(show(&p("not a && b").unwrap()), "(And (Not a) b)");
    }

    #[test]
    fn campos_e_chamadas() {
        assert_eq!(
            show(&p("max(rec.a, 2 + 1)").unwrap()),
            "max(rec.a,(Add 2 1))"
        );
        assert_eq!(show(&p("f()").unwrap()), "f()");
    }

    #[test]
    fn let_if_e_blocos() {
        assert_eq!(
            show(&p("let x = 1; let y = 2; x + y").unwrap()),
            "(block 2 (Add x y))"
        );
        assert_eq!(show(&p("if a { 1 } else { 2 }").unwrap()), "(if a 1 2)");
        assert_eq!(
            show(&p("if a { 1 } else if b { 2 } else { 3 }").unwrap()),
            "(if a 1 (if b 2 3))"
        );
        assert_eq!(
            show(&p("1 + { let z = 2; z }").unwrap()),
            "(Add 1 (block 1 z))"
        );
    }

    #[test]
    fn posicao_do_operador() {
        let e = p("1 +\n  2").unwrap();
        assert_eq!(e.pos, Pos::new(1, 3));
    }

    #[test]
    fn erros_de_sintaxe_com_posicao() {
        assert_eq!(p("1 +").unwrap_err().pos(), Pos::new(1, 4));
        assert!(matches!(p("(1").unwrap_err(), UdfError::Parse { .. }));
        assert!(p("let = 3; 1").is_err());
        assert!(p("let x = 1 x").is_err());
        assert!(p("if a { 1 }").is_err());
        assert!(p("rec").is_err());
        assert!(p("rec.1").is_err());
        assert!(p("1 2").is_err());
        assert!(p("").is_err());
        assert!(p("f(1,").is_err());
        assert!(p("f(1 2)").is_err());
    }

    #[test]
    fn limite_de_aninhamento_nao_estoura_a_pilha() {
        let src = format!("{}1{}", "(".repeat(5000), ")".repeat(5000));
        assert!(matches!(
            p(&src).unwrap_err(),
            UdfError::LimitExceeded { .. }
        ));
        let src = "-".repeat(5000) + "1";
        assert!(matches!(
            p(&src).unwrap_err(),
            UdfError::LimitExceeded { .. }
        ));
        let src = vec!["1"; 5000].join("+");
        assert!(matches!(
            p(&src).unwrap_err(),
            UdfError::LimitExceeded { .. }
        ));
        let mut src = String::new();
        for _ in 0..3000 {
            src.push_str("if a { 1 } else ");
        }
        src.push_str("{ 2 }");
        assert!(matches!(
            p(&src).unwrap_err(),
            UdfError::LimitExceeded { .. }
        ));
    }

    #[test]
    fn cadeia_curta_passa() {
        let src = vec!["1"; 30].join("+");
        assert!(p(&src).is_ok());
    }
}
