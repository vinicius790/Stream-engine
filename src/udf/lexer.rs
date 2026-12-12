//! Analisador léxico da linguagem de UDF.
//!
//! Comentários começam com `#` e vão até o fim da linha. Strings usam aspas
//! duplas com escapes `\n`, `\t`, `\r`, `\\`, `\"` e `\0`.

use super::error::{Pos, Result, UdfError};
use std::iter::Peekable;
use std::str::Chars;

/// Token da linguagem.
#[derive(Debug, Clone, PartialEq)]
pub enum Tok {
    /// Literal inteiro.
    Int(i64),
    /// Literal de ponto flutuante.
    Float(f64),
    /// Literal de string.
    Str(String),
    /// Identificador.
    Ident(String),
    /// `let`
    Let,
    /// `if`
    If,
    /// `else`
    Else,
    /// `true`
    True,
    /// `false`
    False,
    /// `null`
    Null,
    /// `and`
    And,
    /// `or`
    Or,
    /// `not`
    Not,
    /// `rec` (o registro de entrada)
    Rec,
    /// `+`
    Plus,
    /// `-`
    Minus,
    /// `*`
    Star,
    /// `/`
    Slash,
    /// `%`
    Percent,
    /// `==`
    EqEq,
    /// `!=`
    NotEq,
    /// `<`
    Lt,
    /// `<=`
    Le,
    /// `>`
    Gt,
    /// `>=`
    Ge,
    /// `&&`
    AndAnd,
    /// `||`
    OrOr,
    /// `!`
    Bang,
    /// `=`
    Assign,
    /// `;`
    Semi,
    /// `,`
    Comma,
    /// `.`
    Dot,
    /// `(`
    LParen,
    /// `)`
    RParen,
    /// `{`
    LBrace,
    /// `}`
    RBrace,
    /// Fim da entrada.
    Eof,
}

/// Token com posição.
#[derive(Debug, Clone, PartialEq)]
pub struct Token {
    /// O token.
    pub tok: Tok,
    /// Onde começa.
    pub pos: Pos,
}

struct Cursor<'a> {
    it: Peekable<Chars<'a>>,
    line: u32,
    col: u32,
}

impl<'a> Cursor<'a> {
    fn pos(&self) -> Pos {
        Pos::new(self.line, self.col)
    }
    fn peek(&mut self) -> Option<char> {
        self.it.peek().copied()
    }
    fn bump(&mut self) -> Option<char> {
        let c = self.it.next()?;
        if c == '\n' {
            self.line = self.line.saturating_add(1);
            self.col = 1;
        } else {
            self.col = self.col.saturating_add(1);
        }
        Some(c)
    }
    /// Olha `n` caracteres adiante sem consumir (0 = o próximo).
    fn ahead(&self, n: usize) -> Option<char> {
        self.it.clone().nth(n)
    }
}

fn keyword(s: &str) -> Option<Tok> {
    Some(match s {
        "let" => Tok::Let,
        "if" => Tok::If,
        "else" => Tok::Else,
        "true" => Tok::True,
        "false" => Tok::False,
        "null" => Tok::Null,
        "and" => Tok::And,
        "or" => Tok::Or,
        "not" => Tok::Not,
        "rec" => Tok::Rec,
        _ => return None,
    })
}

fn digits(cur: &mut Cursor<'_>, out: &mut String) {
    while let Some(c) = cur.peek() {
        if c.is_ascii_digit() {
            out.push(c);
            cur.bump();
        } else {
            break;
        }
    }
}

fn number(cur: &mut Cursor<'_>, pos: Pos) -> Result<Tok> {
    let mut text = String::new();
    digits(cur, &mut text);
    let mut is_float = false;
    if cur.peek() == Some('.') && cur.ahead(1).is_some_and(|d| d.is_ascii_digit()) {
        is_float = true;
        text.push('.');
        cur.bump();
        digits(cur, &mut text);
    }
    if matches!(cur.peek(), Some('e' | 'E')) {
        let exp_ok = match cur.ahead(1) {
            Some(d) if d.is_ascii_digit() => true,
            Some('+' | '-') => cur.ahead(2).is_some_and(|d| d.is_ascii_digit()),
            _ => false,
        };
        if exp_ok {
            is_float = true;
            text.push('e');
            cur.bump();
            if let Some(s @ ('+' | '-')) = cur.peek() {
                text.push(s);
                cur.bump();
            }
            digits(cur, &mut text);
        }
    }
    if is_float {
        match text.parse::<f64>() {
            Ok(x) if x.is_finite() => Ok(Tok::Float(x)),
            _ => Err(UdfError::lex(
                pos,
                "literal de ponto flutuante fora do intervalo",
            )),
        }
    } else {
        text.parse::<i64>()
            .map(Tok::Int)
            .map_err(|_| UdfError::lex(pos, "inteiro fora do intervalo"))
    }
}

fn string(cur: &mut Cursor<'_>, pos: Pos) -> Result<Tok> {
    cur.bump(); // aspas de abertura
    let mut s = String::new();
    loop {
        let here = cur.pos();
        match cur.bump() {
            None => return Err(UdfError::lex(pos, "string não terminada")),
            Some('"') => return Ok(Tok::Str(s)),
            Some('\\') => match cur.bump() {
                Some('n') => s.push('\n'),
                Some('t') => s.push('\t'),
                Some('r') => s.push('\r'),
                Some('0') => s.push('\0'),
                Some('\\') => s.push('\\'),
                Some('"') => s.push('"'),
                Some(c) => return Err(UdfError::lex(here, format!("escape inválido '\\{c}'"))),
                None => return Err(UdfError::lex(pos, "string não terminada")),
            },
            Some(c) => s.push(c),
        }
    }
}

/// Converte o código-fonte em tokens; o último é sempre [`Tok::Eof`].
pub fn lex(src: &str) -> Result<Vec<Token>> {
    let mut cur = Cursor {
        it: src.chars().peekable(),
        line: 1,
        col: 1,
    };
    let mut out = Vec::new();
    while let Some(c) = cur.peek() {
        let pos = cur.pos();
        let tok = match c {
            c if c.is_whitespace() => {
                cur.bump();
                continue;
            }
            '#' => {
                while cur.peek().is_some_and(|c| c != '\n') {
                    cur.bump();
                }
                continue;
            }
            c if c.is_ascii_digit() => number(&mut cur, pos)?,
            c if c.is_alphabetic() || c == '_' => {
                let mut id = String::new();
                while let Some(c) = cur.peek() {
                    if c.is_alphanumeric() || c == '_' {
                        id.push(c);
                        cur.bump();
                    } else {
                        break;
                    }
                }
                keyword(&id).unwrap_or(Tok::Ident(id))
            }
            '"' => string(&mut cur, pos)?,
            _ => {
                cur.bump();
                let next = cur.peek();
                let two = |cur: &mut Cursor<'_>, t: Tok| {
                    cur.bump();
                    t
                };
                match (c, next) {
                    ('=', Some('=')) => two(&mut cur, Tok::EqEq),
                    ('!', Some('=')) => two(&mut cur, Tok::NotEq),
                    ('<', Some('=')) => two(&mut cur, Tok::Le),
                    ('>', Some('=')) => two(&mut cur, Tok::Ge),
                    ('&', Some('&')) => two(&mut cur, Tok::AndAnd),
                    ('|', Some('|')) => two(&mut cur, Tok::OrOr),
                    ('=', _) => Tok::Assign,
                    ('!', _) => Tok::Bang,
                    ('<', _) => Tok::Lt,
                    ('>', _) => Tok::Gt,
                    ('+', _) => Tok::Plus,
                    ('-', _) => Tok::Minus,
                    ('*', _) => Tok::Star,
                    ('/', _) => Tok::Slash,
                    ('%', _) => Tok::Percent,
                    (';', _) => Tok::Semi,
                    (',', _) => Tok::Comma,
                    ('.', _) => Tok::Dot,
                    ('(', _) => Tok::LParen,
                    (')', _) => Tok::RParen,
                    ('{', _) => Tok::LBrace,
                    ('}', _) => Tok::RBrace,
                    _ => {
                        return Err(UdfError::lex(pos, format!("caractere inesperado '{c}'")));
                    }
                }
            }
        };
        out.push(Token { tok, pos });
    }
    out.push(Token {
        tok: Tok::Eof,
        pos: cur.pos(),
    });
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn toks(s: &str) -> Vec<Tok> {
        lex(s).unwrap().into_iter().map(|t| t.tok).collect()
    }

    #[test]
    fn numeros_e_operadores() {
        assert_eq!(
            toks("1 + 2.5 * 3e2"),
            vec![
                Tok::Int(1),
                Tok::Plus,
                Tok::Float(2.5),
                Tok::Star,
                Tok::Float(300.0),
                Tok::Eof
            ]
        );
        assert_eq!(toks("1e-2")[0], Tok::Float(0.01));
        // `e` sem dígitos depois é identificador separado.
        assert_eq!(
            toks("2e"),
            vec![Tok::Int(2), Tok::Ident("e".into()), Tok::Eof]
        );
    }

    #[test]
    fn operadores_de_dois_caracteres() {
        assert_eq!(
            toks("== != <= >= && || = ! < >"),
            vec![
                Tok::EqEq,
                Tok::NotEq,
                Tok::Le,
                Tok::Ge,
                Tok::AndAnd,
                Tok::OrOr,
                Tok::Assign,
                Tok::Bang,
                Tok::Lt,
                Tok::Gt,
                Tok::Eof
            ]
        );
    }

    #[test]
    fn palavras_chave_e_campos() {
        assert_eq!(
            toks("let x = rec.nome; null true false"),
            vec![
                Tok::Let,
                Tok::Ident("x".into()),
                Tok::Assign,
                Tok::Rec,
                Tok::Dot,
                Tok::Ident("nome".into()),
                Tok::Semi,
                Tok::Null,
                Tok::True,
                Tok::False,
                Tok::Eof
            ]
        );
    }

    #[test]
    fn ponto_apos_inteiro_nao_e_float() {
        assert_eq!(
            toks("1.x"),
            vec![Tok::Int(1), Tok::Dot, Tok::Ident("x".into()), Tok::Eof]
        );
    }

    #[test]
    fn strings_com_escapes() {
        assert_eq!(toks(r#""a\nb\"c\\""#)[0], Tok::Str("a\nb\"c\\".into()));
        assert_eq!(toks(r#""açaí""#)[0], Tok::Str("açaí".into()));
    }

    #[test]
    fn string_nao_terminada_e_escape_invalido() {
        let e = lex("1 + \"abc").unwrap_err();
        assert_eq!(e.pos(), Pos::new(1, 5));
        let e = lex(r#""a\qb""#).unwrap_err();
        assert!(matches!(e, UdfError::Lex { .. }));
        assert_eq!(e.pos(), Pos::new(1, 3));
        assert!(lex("\"abc\\").is_err());
    }

    #[test]
    fn posicoes_linha_coluna_e_comentarios() {
        let t = lex("# comentário\n  let y\n= 3").unwrap();
        assert_eq!(t[0].pos, Pos::new(2, 3));
        assert_eq!(t[1].pos, Pos::new(2, 7));
        assert_eq!(t[2].pos, Pos::new(3, 1));
        assert_eq!(t[3].pos, Pos::new(3, 3));
        assert_eq!(t.last().map(|t| &t.tok), Some(&Tok::Eof));
    }

    #[test]
    fn erros_lexicos() {
        assert_eq!(lex("1 @ 2").unwrap_err().pos(), Pos::new(1, 3));
        assert!(lex("a & b").is_err());
        assert!(lex("a | b").is_err());
        assert!(lex("99999999999999999999").is_err());
        assert!(lex("1e999").is_err());
    }

    #[test]
    fn entrada_vazia_so_tem_eof() {
        assert_eq!(toks(""), vec![Tok::Eof]);
        assert_eq!(toks("   # só comentário"), vec![Tok::Eof]);
    }
}
