//! Predicados de conteúdo sobre campos do payload JSON.
//!
//! Um [`Predicate`] refina uma assinatura: além de o tópico casar com o
//! filtro, o payload precisa satisfazer o predicado para a mensagem ser
//! entregue. Os campos são endereçados por caminho com pontos
//! (`"sensor.temp"`); em arrays, um segmento numérico é um índice
//! (`"itens.0.preco"`). Chaves que contenham `.` não são endereçáveis.
//!
//! Semântica:
//! - campo ausente torna falso qualquer teste do campo, inclusive `Ne`
//!   (use `negate` de um `Eq` para "ausente ou diferente");
//! - números são comparados pelo valor (`1` e `1.0` são iguais); ordenação
//!   só existe entre números ou entre strings, nos demais casos é falsa;
//! - `And` vazio é verdadeiro e `Or` vazio é falso.
//!
//! ```text
//! let p = Predicate::gt("sensor.temp", json!(30)).and(Predicate::eq("zona", json!("A")));
//! assert!(p.eval(&json!({"sensor": {"temp": 35}, "zona": "A"})));
//! ```

use std::cmp::Ordering;

use serde_json::{Number, Value};

use super::error::{Result, RouterError};

/// Profundidade máxima de aninhamento de um predicado.
pub const MAX_DEPTH: usize = 16;
/// Número máximo de nós de um predicado.
pub const MAX_NODES: usize = 256;
/// Número máximo de valores em um teste `In`.
pub const MAX_IN_VALUES: usize = 256;
/// Tamanho máximo, em bytes, do caminho de um campo.
pub const MAX_PATH_LEN: usize = 256;

/// Operadores de comparação.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CmpOp {
    /// Igual.
    Eq,
    /// Diferente (exige que o campo exista).
    Ne,
    /// Menor que.
    Lt,
    /// Menor ou igual.
    Le,
    /// Maior que.
    Gt,
    /// Maior ou igual.
    Ge,
}

impl CmpOp {
    fn accepts(self, ord: Ordering) -> bool {
        match self {
            CmpOp::Eq => ord.is_eq(),
            CmpOp::Ne => ord.is_ne(),
            CmpOp::Lt => ord.is_lt(),
            CmpOp::Le => ord.is_le(),
            CmpOp::Gt => ord.is_gt(),
            CmpOp::Ge => ord.is_ge(),
        }
    }
}

/// Predicado sobre o payload JSON de uma mensagem.
#[derive(Debug, Clone, PartialEq)]
pub enum Predicate {
    /// Sempre verdadeiro.
    Always,
    /// O campo existe (mesmo que seja `null`).
    Exists(String),
    /// Compara o campo com um valor.
    Cmp {
        /// Caminho do campo.
        path: String,
        /// Operador.
        op: CmpOp,
        /// Valor de referência.
        value: Value,
    },
    /// O campo é igual a algum dos valores.
    In {
        /// Caminho do campo.
        path: String,
        /// Valores aceitos.
        values: Vec<Value>,
    },
    /// Substring (campo string e agulha string) ou elemento (campo array).
    Contains {
        /// Caminho do campo.
        path: String,
        /// Agulha procurada.
        needle: Value,
    },
    /// O campo é uma string que começa com `prefix`.
    StartsWith {
        /// Caminho do campo.
        path: String,
        /// Prefixo exigido.
        prefix: String,
    },
    /// Todos os predicados são verdadeiros.
    And(Vec<Predicate>),
    /// Pelo menos um predicado é verdadeiro.
    Or(Vec<Predicate>),
    /// Negação.
    Not(Box<Predicate>),
}

impl Predicate {
    /// Campo igual ao valor.
    pub fn eq(path: &str, value: Value) -> Self {
        Self::cmp(path, CmpOp::Eq, value)
    }

    /// Campo existente e diferente do valor.
    pub fn ne(path: &str, value: Value) -> Self {
        Self::cmp(path, CmpOp::Ne, value)
    }

    /// Campo menor que o valor.
    pub fn lt(path: &str, value: Value) -> Self {
        Self::cmp(path, CmpOp::Lt, value)
    }

    /// Campo menor ou igual ao valor.
    pub fn le(path: &str, value: Value) -> Self {
        Self::cmp(path, CmpOp::Le, value)
    }

    /// Campo maior que o valor.
    pub fn gt(path: &str, value: Value) -> Self {
        Self::cmp(path, CmpOp::Gt, value)
    }

    /// Campo maior ou igual ao valor.
    pub fn ge(path: &str, value: Value) -> Self {
        Self::cmp(path, CmpOp::Ge, value)
    }

    /// Comparação genérica.
    pub fn cmp(path: &str, op: CmpOp, value: Value) -> Self {
        Self::Cmp {
            path: path.to_string(),
            op,
            value,
        }
    }

    /// Campo existe.
    pub fn exists(path: &str) -> Self {
        Self::Exists(path.to_string())
    }

    /// Campo igual a algum dos valores.
    pub fn one_of(path: &str, values: Vec<Value>) -> Self {
        Self::In {
            path: path.to_string(),
            values,
        }
    }

    /// Campo contém a agulha (substring ou elemento de array).
    pub fn contains(path: &str, needle: Value) -> Self {
        Self::Contains {
            path: path.to_string(),
            needle,
        }
    }

    /// Campo string começa com o prefixo.
    pub fn starts_with(path: &str, prefix: &str) -> Self {
        Self::StartsWith {
            path: path.to_string(),
            prefix: prefix.to_string(),
        }
    }

    /// Conjunção; encadeia sem aninhar quando `self` já é um `And`.
    pub fn and(self, other: Predicate) -> Self {
        match self {
            Self::And(mut items) => {
                items.push(other);
                Self::And(items)
            }
            first => Self::And(vec![first, other]),
        }
    }

    /// Disjunção; encadeia sem aninhar quando `self` já é um `Or`.
    pub fn or(self, other: Predicate) -> Self {
        match self {
            Self::Or(mut items) => {
                items.push(other);
                Self::Or(items)
            }
            first => Self::Or(vec![first, other]),
        }
    }

    /// Negação.
    pub fn negate(self) -> Self {
        Self::Not(Box::new(self))
    }

    /// Valida caminhos e limites de tamanho/profundidade.
    ///
    /// A travessia é iterativa. O roteador chama esta função ao assinar.
    pub fn validate(&self) -> Result<()> {
        let invalid = |m: &str| RouterError::InvalidPredicate(m.to_string());
        let mut stack: Vec<(&Predicate, usize)> = vec![(self, 1)];
        let mut nodes = 0usize;
        while let Some((node, depth)) = stack.pop() {
            nodes = nodes.saturating_add(1);
            if nodes > MAX_NODES {
                return Err(invalid("predicado com nós demais"));
            }
            if depth > MAX_DEPTH {
                return Err(invalid("predicado aninhado demais"));
            }
            let next = depth.saturating_add(1);
            match node {
                Predicate::Always => {}
                Predicate::And(items) | Predicate::Or(items) => {
                    if items.len() > MAX_NODES {
                        return Err(invalid("predicado com nós demais"));
                    }
                    stack.extend(items.iter().map(|p| (p, next)));
                }
                Predicate::Not(inner) => stack.push((inner.as_ref(), next)),
                Predicate::In { path, values } => {
                    check_path(path)?;
                    if values.len() > MAX_IN_VALUES {
                        return Err(invalid("lista `In` grande demais"));
                    }
                }
                Predicate::Exists(path)
                | Predicate::Cmp { path, .. }
                | Predicate::Contains { path, .. }
                | Predicate::StartsWith { path, .. } => check_path(path)?,
            }
        }
        Ok(())
    }

    /// Avalia o predicado contra um payload.
    ///
    /// Predicados mais profundos que [`MAX_DEPTH`] (não validados) avaliam
    /// como falsos como um todo, em vez de recursar sem limite.
    pub fn eval(&self, payload: &Value) -> bool {
        self.eval_at(payload, 1).unwrap_or(false)
    }

    /// Avalia no nível `depth`; `None` indica que o limite de profundidade foi
    /// excedido (a falha se propaga, inclusive através de `Not`).
    fn eval_at(&self, payload: &Value, depth: usize) -> Option<bool> {
        if depth > MAX_DEPTH {
            return None;
        }
        let next = depth.saturating_add(1);
        Some(match self {
            Predicate::Always => true,
            Predicate::Exists(path) => lookup(payload, path).is_some(),
            Predicate::Cmp { path, op, value } => {
                lookup(payload, path).is_some_and(|actual| compare(actual, *op, value))
            }
            Predicate::In { path, values } => lookup(payload, path)
                .is_some_and(|actual| values.iter().any(|v| values_equal(actual, v))),
            Predicate::Contains { path, needle } => {
                lookup(payload, path).is_some_and(|actual| contains(actual, needle))
            }
            Predicate::StartsWith { path, prefix } => lookup(payload, path)
                .and_then(Value::as_str)
                .is_some_and(|s| s.starts_with(prefix.as_str())),
            Predicate::And(items) => {
                for p in items {
                    if !p.eval_at(payload, next)? {
                        return Some(false);
                    }
                }
                true
            }
            Predicate::Or(items) => {
                for p in items {
                    if p.eval_at(payload, next)? {
                        return Some(true);
                    }
                }
                false
            }
            Predicate::Not(inner) => !inner.eval_at(payload, next)?,
        })
    }
}

fn check_path(path: &str) -> Result<()> {
    if path.is_empty() || path.len() > MAX_PATH_LEN {
        return Err(RouterError::InvalidPredicate(format!(
            "caminho deve ter de 1 a {MAX_PATH_LEN} bytes"
        )));
    }
    if path.split('.').any(str::is_empty) {
        return Err(RouterError::InvalidPredicate(format!(
            "caminho com segmento vazio: {path:?}"
        )));
    }
    Ok(())
}

/// Resolve um caminho com pontos dentro de um valor JSON.
fn lookup<'a>(root: &'a Value, path: &str) -> Option<&'a Value> {
    let mut cur = root;
    for seg in path.split('.') {
        cur = match cur {
            Value::Object(map) => map.get(seg)?,
            Value::Array(items) => {
                if !seg.bytes().all(|b| b.is_ascii_digit()) {
                    return None;
                }
                items.get(seg.parse::<usize>().ok()?)?
            }
            _ => return None,
        };
    }
    Some(cur)
}

/// Ordena dois números sem perder precisão entre inteiros.
fn num_cmp(a: &Number, b: &Number) -> Option<Ordering> {
    if let (Some(x), Some(y)) = (a.as_i64(), b.as_i64()) {
        return Some(x.cmp(&y));
    }
    if let (Some(x), Some(y)) = (a.as_u64(), b.as_u64()) {
        return Some(x.cmp(&y));
    }
    a.as_f64()?.partial_cmp(&b.as_f64()?)
}

fn values_equal(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => num_cmp(x, y) == Some(Ordering::Equal),
        _ => a == b,
    }
}

fn order(a: &Value, b: &Value) -> Option<Ordering> {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => num_cmp(x, y),
        (Value::String(x), Value::String(y)) => Some(x.cmp(y)),
        _ => None,
    }
}

fn compare(actual: &Value, op: CmpOp, expected: &Value) -> bool {
    match op {
        CmpOp::Eq => values_equal(actual, expected),
        CmpOp::Ne => !values_equal(actual, expected),
        _ => order(actual, expected).is_some_and(|o| op.accepts(o)),
    }
}

fn contains(actual: &Value, needle: &Value) -> bool {
    match (actual, needle) {
        (Value::String(hay), Value::String(n)) => hay.contains(n.as_str()),
        (Value::Array(items), n) => items.iter().any(|v| values_equal(v, n)),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn doc() -> Value {
        json!({
            "temp": 25,
            "ratio": 0.5,
            "name": "sensor-7",
            "ok": true,
            "none": null,
            "tags": ["hot", "outdoor", 3],
            "dev": {"zone": "A", "pos": {"x": 10, "y": -2}},
            "items": [{"price": 5}, {"price": 12.5}]
        })
    }

    #[test]
    fn equality_and_numeric_normalization() {
        let d = doc();
        assert!(Predicate::eq("temp", json!(25)).eval(&d));
        assert!(Predicate::eq("temp", json!(25.0)).eval(&d));
        assert!(!Predicate::eq("temp", json!(26)).eval(&d));
        assert!(Predicate::eq("ratio", json!(0.5)).eval(&d));
        assert!(Predicate::eq("name", json!("sensor-7")).eval(&d));
        assert!(Predicate::eq("ok", json!(true)).eval(&d));
        assert!(Predicate::eq("none", Value::Null).eval(&d));
        assert!(!Predicate::eq("temp", json!("25")).eval(&d));
    }

    #[test]
    fn ordering_numbers_and_strings() {
        let d = doc();
        assert!(Predicate::gt("temp", json!(24)).eval(&d));
        assert!(!Predicate::gt("temp", json!(25)).eval(&d));
        assert!(Predicate::ge("temp", json!(25)).eval(&d));
        assert!(Predicate::lt("temp", json!(25.5)).eval(&d));
        assert!(Predicate::le("temp", json!(25)).eval(&d));
        assert!(Predicate::lt("dev.pos.y", json!(0)).eval(&d));
        assert!(Predicate::gt("name", json!("sensor-1")).eval(&d));
        // Tipos incomparáveis: ordenação é falsa.
        assert!(!Predicate::gt("name", json!(1)).eval(&d));
        assert!(!Predicate::lt("ok", json!(true)).eval(&d));
        assert!(!Predicate::ge("tags", json!(1)).eval(&d));
    }

    #[test]
    fn missing_field_fails_every_test_including_ne() {
        let d = doc();
        assert!(!Predicate::eq("absent", json!(1)).eval(&d));
        assert!(!Predicate::ne("absent", json!(1)).eval(&d));
        assert!(!Predicate::exists("absent").eval(&d));
        assert!(Predicate::eq("absent", json!(1)).negate().eval(&d));
        assert!(Predicate::ne("temp", json!(1)).eval(&d));
        assert!(!Predicate::ne("temp", json!(25)).eval(&d));
    }

    #[test]
    fn exists_counts_null_and_nested_paths() {
        let d = doc();
        assert!(Predicate::exists("none").eval(&d));
        assert!(Predicate::exists("dev.pos.x").eval(&d));
        assert!(!Predicate::exists("dev.pos.z").eval(&d));
        assert!(!Predicate::exists("temp.x").eval(&d));
    }

    #[test]
    fn array_indexing_paths() {
        let d = doc();
        assert!(Predicate::eq("tags.0", json!("hot")).eval(&d));
        assert!(Predicate::eq("items.1.price", json!(12.5)).eval(&d));
        assert!(Predicate::gt("items.1.price", json!(12)).eval(&d));
        assert!(!Predicate::exists("tags.9").eval(&d));
        assert!(!Predicate::exists("tags.x").eval(&d));
        assert!(!Predicate::exists("tags.+1").eval(&d));
        assert!(!Predicate::exists("tags.99999999999999999999999").eval(&d));
    }

    #[test]
    fn membership_contains_and_prefix() {
        let d = doc();
        assert!(Predicate::one_of("dev.zone", vec![json!("B"), json!("A")]).eval(&d));
        assert!(!Predicate::one_of("dev.zone", vec![json!("B")]).eval(&d));
        assert!(!Predicate::one_of("dev.zone", vec![]).eval(&d));
        assert!(Predicate::one_of("temp", vec![json!(25.0)]).eval(&d));
        assert!(Predicate::contains("name", json!("nsor")).eval(&d));
        assert!(!Predicate::contains("name", json!("xyz")).eval(&d));
        assert!(Predicate::contains("tags", json!("outdoor")).eval(&d));
        assert!(Predicate::contains("tags", json!(3.0)).eval(&d));
        assert!(!Predicate::contains("tags", json!("cold")).eval(&d));
        assert!(!Predicate::contains("temp", json!(2)).eval(&d));
        assert!(Predicate::starts_with("name", "sensor").eval(&d));
        assert!(!Predicate::starts_with("name", "Sensor").eval(&d));
        assert!(!Predicate::starts_with("temp", "2").eval(&d));
    }

    #[test]
    fn boolean_combinators() {
        let d = doc();
        let hot = Predicate::gt("temp", json!(20));
        let zone_b = Predicate::eq("dev.zone", json!("B"));
        assert!(hot.clone().or(zone_b.clone()).eval(&d));
        assert!(!hot.clone().and(zone_b.clone()).eval(&d));
        assert!(hot.clone().and(zone_b.negate()).eval(&d));
        assert!(Predicate::And(vec![]).eval(&d));
        assert!(!Predicate::Or(vec![]).eval(&d));
        assert!(Predicate::Always.eval(&d));
        // `and`/`or` encadeiam sem aninhar.
        let chained = hot.clone().and(hot.clone()).and(hot);
        assert!(matches!(&chained, Predicate::And(v) if v.len() == 3));
    }

    #[test]
    fn non_object_payloads_never_match_field_tests() {
        for p in [
            json!(1),
            json!("x"),
            json!([1, 2]),
            Value::Null,
            json!(true),
        ] {
            assert!(!Predicate::exists("a").eval(&p));
            assert!(Predicate::eq("a", json!(1)).negate().eval(&p));
            assert!(Predicate::Always.eval(&p));
        }
        assert!(Predicate::eq("0", json!(1)).eval(&json!([1, 2])));
    }

    #[test]
    fn large_integers_compare_exactly() {
        let d = json!({"big": 9_007_199_254_740_993_i64, "neg": -5, "huge": 18_446_744_073_709_551_615_u64});
        assert!(Predicate::gt("big", json!(9_007_199_254_740_992_i64)).eval(&d));
        assert!(Predicate::lt("neg", json!(0)).eval(&d));
        assert!(Predicate::lt("neg", json!(18_446_744_073_709_551_615_u64)).eval(&d));
        assert!(Predicate::gt("huge", json!(-1)).eval(&d));
        assert!(Predicate::eq("huge", json!(18_446_744_073_709_551_615_u64)).eval(&d));
    }

    #[test]
    fn validation_accepts_well_formed_predicates() {
        let p = Predicate::gt("a.b", json!(1))
            .and(Predicate::exists("c"))
            .or(Predicate::one_of("d", vec![json!(1)]).negate());
        assert!(p.validate().is_ok());
        assert!(Predicate::Always.validate().is_ok());
    }

    #[test]
    fn validation_rejects_bad_paths() {
        let long = "x".repeat(MAX_PATH_LEN + 1);
        for path in ["", ".a", "a.", "a..b", long.as_str()] {
            for p in [
                Predicate::exists(path),
                Predicate::eq(path, json!(1)),
                Predicate::contains(path, json!(1)),
                Predicate::starts_with(path, "a"),
                Predicate::one_of(path, vec![]),
            ] {
                assert!(
                    matches!(p.validate(), Err(RouterError::InvalidPredicate(_))),
                    "{path:?}"
                );
            }
        }
    }

    #[test]
    fn validation_enforces_depth_and_size() {
        let mut deep = Predicate::Always;
        for _ in 0..MAX_DEPTH {
            deep = deep.negate();
        }
        assert!(deep.validate().is_err()); // MAX_DEPTH + 1 níveis
        let mut ok = Predicate::Always;
        for _ in 1..MAX_DEPTH {
            ok = ok.negate();
        }
        assert!(ok.validate().is_ok());

        let wide = Predicate::And(vec![Predicate::Always; MAX_NODES]);
        assert!(wide.validate().is_err()); // MAX_NODES filhos + o próprio And
        let fits = Predicate::And(vec![Predicate::Always; MAX_NODES - 1]);
        assert!(fits.validate().is_ok());
        let huge = Predicate::Or(vec![Predicate::Always; MAX_NODES + 1]);
        assert!(huge.validate().is_err());

        let many = Predicate::one_of("a", vec![json!(1); MAX_IN_VALUES + 1]);
        assert!(many.validate().is_err());
        assert!(Predicate::one_of("a", vec![json!(1); MAX_IN_VALUES])
            .validate()
            .is_ok());
    }

    #[test]
    fn eval_of_unvalidated_deep_predicate_fails_closed() {
        // Paridade par e ímpar de `Not`: nenhuma pode virar verdadeira.
        for n in [MAX_DEPTH * 4, MAX_DEPTH * 4 + 1] {
            let mut deep = Predicate::Always;
            for _ in 0..n {
                deep = deep.negate();
            }
            assert!(!deep.eval(&Value::Null), "n={n}");
            // Desmonta de forma iterativa para não depender de `Drop` recursivo.
            while let Predicate::Not(inner) = deep {
                deep = *inner;
            }
        }
    }
}
