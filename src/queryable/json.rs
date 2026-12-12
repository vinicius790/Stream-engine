//! Codec JSON mínimo (sem dependências), usado pelo protocolo de linhas.
//!
//! O parser é recursivo com profundidade limitada por [`MAX_DEPTH`]; a memória
//! usada é proporcional ao tamanho da entrada, que o chamador já limita.

use super::error::{QueryError, Result};

/// Profundidade máxima de aninhamento aceita pelo parser.
pub const MAX_DEPTH: usize = 32;

/// Maior inteiro representável sem perda em `f64` (2^53).
const MAX_SAFE_INT: f64 = 9_007_199_254_740_992.0;

/// Valor JSON.
#[derive(Debug, Clone, PartialEq)]
pub enum Json {
    /// `null`.
    Null,
    /// Booleano.
    Bool(bool),
    /// Número (sempre `f64`).
    Num(f64),
    /// Texto.
    Str(String),
    /// Lista.
    Arr(Vec<Json>),
    /// Objeto, preservando a ordem de inserção.
    Obj(Vec<(String, Json)>),
}

impl Json {
    /// Cria um objeto a partir de pares nome/valor.
    pub fn object(fields: Vec<(&str, Json)>) -> Json {
        Json::Obj(fields.into_iter().map(|(k, v)| (k.to_owned(), v)).collect())
    }

    /// Cria um número a partir de um inteiro sem sinal.
    pub fn uint(n: u64) -> Json {
        Json::Num(n as f64)
    }

    /// Campo de um objeto (o primeiro com esse nome); `None` se não for objeto.
    pub fn get(&self, key: &str) -> Option<&Json> {
        match self {
            Json::Obj(fields) => fields.iter().find(|(k, _)| k == key).map(|(_, v)| v),
            _ => None,
        }
    }

    /// Texto, se for `Str`.
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Json::Str(s) => Some(s),
            _ => None,
        }
    }

    /// Booleano, se for `Bool`.
    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Json::Bool(b) => Some(*b),
            _ => None,
        }
    }

    /// Lista, se for `Arr`.
    pub fn as_array(&self) -> Option<&[Json]> {
        match self {
            Json::Arr(a) => Some(a),
            _ => None,
        }
    }

    /// Inteiro sem sinal, se for número inteiro não negativo até 2^53.
    pub fn as_u64(&self) -> Option<u64> {
        match self {
            Json::Num(n)
                if n.is_finite() && *n >= 0.0 && n.fract() == 0.0 && *n <= MAX_SAFE_INT =>
            {
                Some(*n as u64)
            }
            _ => None,
        }
    }

    /// Serializa em JSON compacto.
    pub fn render(&self) -> String {
        let mut out = String::new();
        self.write(&mut out);
        out
    }

    fn write(&self, out: &mut String) {
        match self {
            Json::Null => out.push_str("null"),
            Json::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
            Json::Num(n) => {
                if n.is_finite() {
                    out.push_str(&n.to_string());
                } else {
                    out.push_str("null");
                }
            }
            Json::Str(s) => write_str(s, out),
            Json::Arr(items) => {
                out.push('[');
                for (i, v) in items.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    v.write(out);
                }
                out.push(']');
            }
            Json::Obj(fields) => {
                out.push('{');
                for (i, (k, v)) in fields.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    write_str(k, out);
                    out.push(':');
                    v.write(out);
                }
                out.push('}');
            }
        }
    }
}

fn write_str(s: &str, out: &mut String) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
}

/// Faz o parse de um documento JSON completo (sem lixo após o valor).
pub fn parse(input: &str) -> Result<Json> {
    let mut p = Parser {
        chars: input.chars().collect(),
        pos: 0,
    };
    let v = p.value(0)?;
    p.skip_ws();
    if p.pos != p.chars.len() {
        return p.err("conteúdo após o valor");
    }
    Ok(v)
}

struct Parser {
    chars: Vec<char>,
    pos: usize,
}

impl Parser {
    fn err<T>(&self, msg: &str) -> Result<T> {
        Err(QueryError::Json(format!("{msg} (posição {})", self.pos)))
    }

    fn peek(&self) -> Option<char> {
        self.chars.get(self.pos).copied()
    }

    fn skip_ws(&mut self) {
        while matches!(self.peek(), Some(' ' | '\t' | '\n' | '\r')) {
            self.pos += 1;
        }
    }

    fn expect(&mut self, c: char) -> Result<()> {
        if self.peek() == Some(c) {
            self.pos += 1;
            Ok(())
        } else {
            self.err(&format!("esperado '{c}'"))
        }
    }

    fn literal(&mut self, word: &str, v: Json) -> Result<Json> {
        for c in word.chars() {
            if self.peek() == Some(c) {
                self.pos += 1;
            } else {
                return self.err("literal inválido");
            }
        }
        Ok(v)
    }

    fn value(&mut self, depth: usize) -> Result<Json> {
        if depth > MAX_DEPTH {
            return self.err("aninhamento excessivo");
        }
        self.skip_ws();
        match self.peek() {
            Some('{') => self.object(depth),
            Some('[') => self.array(depth),
            Some('"') => Ok(Json::Str(self.string()?)),
            Some('t') => self.literal("true", Json::Bool(true)),
            Some('f') => self.literal("false", Json::Bool(false)),
            Some('n') => self.literal("null", Json::Null),
            Some(c) if c == '-' || c.is_ascii_digit() => self.number(),
            Some(_) => self.err("caractere inesperado"),
            None => self.err("fim inesperado"),
        }
    }

    fn object(&mut self, depth: usize) -> Result<Json> {
        self.pos += 1;
        let mut fields = Vec::new();
        self.skip_ws();
        if self.peek() == Some('}') {
            self.pos += 1;
            return Ok(Json::Obj(fields));
        }
        loop {
            self.skip_ws();
            if self.peek() != Some('"') {
                return self.err("esperado nome de campo");
            }
            let key = self.string()?;
            self.skip_ws();
            self.expect(':')?;
            let v = self.value(depth + 1)?;
            fields.push((key, v));
            self.skip_ws();
            match self.peek() {
                Some(',') => self.pos += 1,
                Some('}') => {
                    self.pos += 1;
                    return Ok(Json::Obj(fields));
                }
                _ => return self.err("esperado ',' ou '}'"),
            }
        }
    }

    fn array(&mut self, depth: usize) -> Result<Json> {
        self.pos += 1;
        let mut items = Vec::new();
        self.skip_ws();
        if self.peek() == Some(']') {
            self.pos += 1;
            return Ok(Json::Arr(items));
        }
        loop {
            items.push(self.value(depth + 1)?);
            self.skip_ws();
            match self.peek() {
                Some(',') => self.pos += 1,
                Some(']') => {
                    self.pos += 1;
                    return Ok(Json::Arr(items));
                }
                _ => return self.err("esperado ',' ou ']'"),
            }
        }
    }

    fn number(&mut self) -> Result<Json> {
        let start = self.pos;
        while let Some(c) = self.peek() {
            if c.is_ascii_digit() || matches!(c, '-' | '+' | '.' | 'e' | 'E') {
                self.pos += 1;
            } else {
                break;
            }
        }
        let text: String = self.chars[start..self.pos].iter().collect();
        match text.parse::<f64>() {
            Ok(n) if n.is_finite() => Ok(Json::Num(n)),
            _ => self.err("número inválido"),
        }
    }

    fn hex4(&mut self) -> Result<u32> {
        let mut v = 0u32;
        for _ in 0..4 {
            let Some(d) = self.peek().and_then(|c| c.to_digit(16)) else {
                return self.err("escape \\u inválido");
            };
            v = v * 16 + d;
            self.pos += 1;
        }
        Ok(v)
    }

    fn unicode_escape(&mut self) -> Result<char> {
        let cp = self.hex4()?;
        let full = if (0xD800..0xDC00).contains(&cp) {
            if self.peek() == Some('\\') && self.chars.get(self.pos + 1) == Some(&'u') {
                self.pos += 2;
                let lo = self.hex4()?;
                if !(0xDC00..0xE000).contains(&lo) {
                    return self.err("surrogate baixo inválido");
                }
                0x10000 + ((cp - 0xD800) << 10) + (lo - 0xDC00)
            } else {
                return self.err("surrogate alto sem par");
            }
        } else if (0xDC00..0xE000).contains(&cp) {
            return self.err("surrogate baixo isolado");
        } else {
            cp
        };
        match char::from_u32(full) {
            Some(ch) => Ok(ch),
            None => self.err("ponto de código inválido"),
        }
    }

    fn string(&mut self) -> Result<String> {
        self.expect('"')?;
        let mut out = String::new();
        loop {
            let Some(c) = self.peek() else {
                return self.err("string não terminada");
            };
            self.pos += 1;
            match c {
                '"' => return Ok(out),
                '\\' => {
                    let Some(e) = self.peek() else {
                        return self.err("escape incompleto");
                    };
                    self.pos += 1;
                    match e {
                        '"' => out.push('"'),
                        '\\' => out.push('\\'),
                        '/' => out.push('/'),
                        'b' => out.push('\u{8}'),
                        'f' => out.push('\u{c}'),
                        'n' => out.push('\n'),
                        'r' => out.push('\r'),
                        't' => out.push('\t'),
                        'u' => out.push(self.unicode_escape()?),
                        _ => return self.err("escape desconhecido"),
                    }
                }
                c if (c as u32) < 0x20 => return self.err("caractere de controle em string"),
                c => out.push(c),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_basico() {
        let j = parse(r#" {"a":1,"b":[true,null,"x"],"c":{"d":-2.5}} "#).unwrap();
        assert_eq!(j.get("a").and_then(Json::as_u64), Some(1));
        let b = j.get("b").and_then(Json::as_array).unwrap();
        assert_eq!(b.len(), 3);
        assert_eq!(b[0].as_bool(), Some(true));
        assert_eq!(b[1], Json::Null);
        assert_eq!(b[2].as_str(), Some("x"));
        assert_eq!(j.get("c").and_then(|c| c.get("d")), Some(&Json::Num(-2.5)));
        assert!(j.get("zzz").is_none());
    }

    #[test]
    fn roundtrip_com_escapes() {
        let original = Json::object(vec![
            ("k", Json::Str("a\"b\\c\nd\te\u{1}ç😀".into())),
            ("n", Json::uint(42)),
            ("l", Json::Arr(vec![Json::Null, Json::Bool(false)])),
        ]);
        let texto = original.render();
        assert!(!texto.contains('\n'));
        assert_eq!(parse(&texto).unwrap(), original);
    }

    #[test]
    fn escapes_unicode_e_surrogates() {
        assert_eq!(parse(r#""ç""#).unwrap(), Json::Str("ç".into()));
        assert_eq!(parse(r#""😀""#).unwrap(), Json::Str("😀".into()));
        assert!(parse(r#""\ud83d""#).is_err());
        assert!(parse(r#""\ude00""#).is_err());
        assert!(parse(r#""\ud83dA""#).is_err());
        assert!(parse(r#""\u12""#).is_err());
        assert!(parse(r#""\q""#).is_err());
    }

    #[test]
    fn entradas_invalidas() {
        for s in [
            "",
            "   ",
            "{",
            "[1,",
            "{\"a\"}",
            "{\"a\":}",
            "{a:1}",
            "tru",
            "nul",
            "1 2",
            "{} x",
            "\"abc",
            "-",
            "1e999",
            "[1 2]",
            "{\"a\":1 \"b\":2}",
            "\"a\u{1}b\"",
        ] {
            assert!(parse(s).is_err(), "deveria falhar: {s:?}");
        }
    }

    #[test]
    fn profundidade_limitada() {
        let ok = format!("{}{}", "[".repeat(MAX_DEPTH), "]".repeat(MAX_DEPTH));
        assert!(parse(&ok).is_ok());
        let ruim = format!("{}{}", "[".repeat(MAX_DEPTH + 5), "]".repeat(MAX_DEPTH + 5));
        assert!(parse(&ruim).is_err());
    }

    #[test]
    fn as_u64_rejeita_invalidos() {
        assert_eq!(Json::Num(-1.0).as_u64(), None);
        assert_eq!(Json::Num(1.5).as_u64(), None);
        assert_eq!(Json::Num(1e300).as_u64(), None);
        assert_eq!(Json::Num(f64::NAN).as_u64(), None);
        assert_eq!(Json::Str("1".into()).as_u64(), None);
        assert_eq!(Json::uint(7).as_u64(), Some(7));
    }

    #[test]
    fn numeros_nao_finitos_viram_null() {
        assert_eq!(Json::Num(f64::INFINITY).render(), "null");
        assert_eq!(Json::uint(3).render(), "3");
    }

    #[test]
    fn objeto_vazio_e_lista_vazia() {
        assert_eq!(parse("{}").unwrap(), Json::Obj(vec![]));
        assert_eq!(parse("[ ]").unwrap(), Json::Arr(vec![]));
        assert_eq!(Json::Obj(vec![]).render(), "{}");
    }

    #[test]
    fn primeiro_campo_duplicado_vence() {
        let j = parse(r#"{"a":1,"a":2}"#).unwrap();
        assert_eq!(j.get("a").and_then(Json::as_u64), Some(1));
    }
}
