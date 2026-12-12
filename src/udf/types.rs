//! Tipos básicos: valores, tipos estáticos, registros, esquemas e limites.

use std::collections::BTreeMap;
use std::fmt;

/// Registro de um stream: mapa ordenado de nome do campo para valor.
pub type Record = BTreeMap<String, Value>;
/// Esquema estático: nome do campo para tipo declarado.
pub type Schema = BTreeMap<String, Type>;

/// Tipo estático da linguagem.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum Type {
    /// Inteiro de 64 bits com sinal.
    Int,
    /// Ponto flutuante de 64 bits.
    Float,
    /// Booleano.
    Bool,
    /// String UTF-8.
    Str,
    /// Ausência de valor.
    #[default]
    Null,
}

impl Type {
    /// `true` para `Int` e `Float`.
    pub fn is_numeric(self) -> bool {
        matches!(self, Type::Int | Type::Float)
    }

    /// Unifica dois tipos: iguais, `Int`/`Float` viram `Float`, `Null` cede ao outro.
    pub fn unify(a: Type, b: Type) -> Option<Type> {
        match (a, b) {
            _ if a == b => Some(a),
            (Type::Int, Type::Float) | (Type::Float, Type::Int) => Some(Type::Float),
            (Type::Null, t) | (t, Type::Null) => Some(t),
            _ => None,
        }
    }
}

impl fmt::Display for Type {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Type::Int => "Int",
            Type::Float => "Float",
            Type::Bool => "Bool",
            Type::Str => "Str",
            Type::Null => "Null",
        })
    }
}

/// Valor dinâmico manipulado pela VM.
#[derive(Debug, Clone, PartialEq, Default)]
pub enum Value {
    /// Ausência de valor.
    #[default]
    Null,
    /// Inteiro.
    Int(i64),
    /// Ponto flutuante.
    Float(f64),
    /// Booleano.
    Bool(bool),
    /// String.
    Str(String),
}

impl Value {
    /// Tipo dinâmico do valor.
    pub fn type_of(&self) -> Type {
        match self {
            Value::Null => Type::Null,
            Value::Int(_) => Type::Int,
            Value::Float(_) => Type::Float,
            Value::Bool(_) => Type::Bool,
            Value::Str(_) => Type::Str,
        }
    }
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Value::Null => f.write_str("null"),
            Value::Int(i) => write!(f, "{i}"),
            Value::Float(x) => write!(f, "{x:?}"),
            Value::Bool(b) => write!(f, "{b}"),
            Value::Str(s) => f.write_str(s),
        }
    }
}

impl From<i64> for Value {
    fn from(v: i64) -> Self {
        Value::Int(v)
    }
}
impl From<f64> for Value {
    fn from(v: f64) -> Self {
        Value::Float(v)
    }
}
impl From<bool> for Value {
    fn from(v: bool) -> Self {
        Value::Bool(v)
    }
}
impl From<&str> for Value {
    fn from(v: &str) -> Self {
        Value::Str(v.to_string())
    }
}
impl From<String> for Value {
    fn from(v: String) -> Self {
        Value::Str(v)
    }
}

/// Deriva um esquema a partir dos tipos dinâmicos de um registro.
pub fn schema_of(rec: &Record) -> Schema {
    rec.iter().map(|(k, v)| (k.clone(), v.type_of())).collect()
}

/// Limites de recursos de compilação e execução.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Limits {
    /// Tamanho máximo do código-fonte, em bytes.
    pub max_source_len: usize,
    /// Profundidade máxima de aninhamento/árvore da expressão (limitada por `MAX_DEPTH_CEILING`).
    pub max_depth: u32,
    /// Número máximo de instruções de bytecode.
    pub max_code_len: usize,
    /// Combustível por avaliação (cada instrução custa 1, mais custo por tamanho de strings).
    pub max_fuel: u64,
    /// Altura máxima da pilha da VM.
    pub max_stack: usize,
    /// Tamanho máximo de qualquer string, em bytes.
    pub max_str_len: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_source_len: 16 * 1024,
            max_depth: 128,
            max_code_len: 4096,
            max_fuel: 10_000,
            max_stack: 256,
            max_str_len: 4096,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unify_regras() {
        assert_eq!(Type::unify(Type::Int, Type::Int), Some(Type::Int));
        assert_eq!(Type::unify(Type::Int, Type::Float), Some(Type::Float));
        assert_eq!(Type::unify(Type::Null, Type::Str), Some(Type::Str));
        assert_eq!(Type::unify(Type::Str, Type::Null), Some(Type::Str));
        assert_eq!(Type::unify(Type::Null, Type::Null), Some(Type::Null));
        assert_eq!(Type::unify(Type::Bool, Type::Int), None);
        assert_eq!(Type::unify(Type::Str, Type::Float), None);
    }

    #[test]
    fn value_display_e_tipos() {
        assert_eq!(Value::Float(2.0).to_string(), "2.0");
        assert_eq!(Value::Null.to_string(), "null");
        assert_eq!(Value::from("oi").to_string(), "oi");
        assert_eq!(Value::from(3_i64).type_of(), Type::Int);
        assert_eq!(Value::from(true).type_of(), Type::Bool);
        assert_eq!(Value::default(), Value::Null);
        assert_eq!(Type::Str.to_string(), "Str");
        assert!(Type::Float.is_numeric() && !Type::Bool.is_numeric());
    }

    #[test]
    fn schema_of_registro() {
        let mut r = Record::new();
        r.insert("a".into(), Value::Int(1));
        r.insert("b".into(), Value::from("x"));
        let s = schema_of(&r);
        assert_eq!(s.get("a"), Some(&Type::Int));
        assert_eq!(s.get("b"), Some(&Type::Str));
    }

    #[test]
    fn limites_padrao_sao_finitos() {
        let l = Limits::default();
        assert!(l.max_fuel > 0 && l.max_stack > 0 && l.max_str_len > 0);
    }
}
