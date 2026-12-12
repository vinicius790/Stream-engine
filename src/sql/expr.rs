//! SQL expression evaluation engine for stream processing.
//!
//! Provides the core AST representations (`Expr`), runtime value representations (`Datum`),
//! and evaluation logic supporting standard SQL ternary logic, numeric type promotion,
//! string manipulation, conditional evaluation, and column dependency extraction.

use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap};
use std::fmt;

/// Represents a scalar SQL value at runtime.
#[derive(Debug, Clone, PartialEq, PartialOrd, Serialize, Deserialize)]
pub enum Datum {
    Null,
    Bool(bool),
    Int64(i64),
    Float64(f64),
    Utf8(String),
}

impl Eq for Datum {}

impl std::hash::Hash for Datum {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        std::mem::discriminant(self).hash(state);
        match self {
            Datum::Null => {}
            Datum::Bool(b) => b.hash(state),
            Datum::Int64(i) => i.hash(state),
            Datum::Float64(f) => f.to_bits().hash(state),
            Datum::Utf8(s) => s.hash(state),
        }
    }
}

impl Datum {
    /// Returns true if this value is SQL NULL.
    #[inline]
    pub fn is_null(&self) -> bool {
        matches!(self, Datum::Null)
    }

    /// Returns boolean value if of variant `Bool`.
    #[inline]
    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Datum::Bool(b) => Some(*b),
            _ => None,
        }
    }

    /// Returns 64-bit integer value if of variant `Int64`.
    #[inline]
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Datum::Int64(i) => Some(*i),
            _ => None,
        }
    }

    /// Returns 64-bit floating point value, promoting `Int64` if necessary.
    #[inline]
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Datum::Float64(f) => Some(*f),
            Datum::Int64(i) => Some(*i as f64),
            _ => None,
        }
    }

    /// Returns string slice reference if of variant `Utf8`.
    #[inline]
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Datum::Utf8(s) => Some(s.as_str()),
            _ => None,
        }
    }
}

impl fmt::Display for Datum {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Datum::Null => write!(f, "NULL"),
            Datum::Bool(b) => write!(f, "{}", if *b { "TRUE" } else { "FALSE" }),
            Datum::Int64(i) => write!(f, "{}", i),
            Datum::Float64(fl) => write!(f, "{}", fl),
            Datum::Utf8(s) => write!(f, "'{}'", s),
        }
    }
}

impl From<bool> for Datum {
    fn from(v: bool) -> Self {
        Datum::Bool(v)
    }
}

impl From<i64> for Datum {
    fn from(v: i64) -> Self {
        Datum::Int64(v)
    }
}

impl From<i32> for Datum {
    fn from(v: i32) -> Self {
        Datum::Int64(v as i64)
    }
}

impl From<f64> for Datum {
    fn from(v: f64) -> Self {
        Datum::Float64(v)
    }
}

impl From<String> for Datum {
    fn from(v: String) -> Self {
        Datum::Utf8(v)
    }
}

impl From<&str> for Datum {
    fn from(v: &str) -> Self {
        Datum::Utf8(v.to_string())
    }
}

/// A row of relational data represented as a mapping from column names to `Datum` values.
pub type SqlRow = HashMap<String, Datum>;
/// Type alias for compatibility with physical execution operators.
pub type Row = SqlRow;

/// SQL Expression AST node supporting arithmetic, comparison, logic, conditionals, and functions.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Expr {
    Column(String),
    Literal(Datum),
    Add(Box<Expr>, Box<Expr>),
    Sub(Box<Expr>, Box<Expr>),
    Mul(Box<Expr>, Box<Expr>),
    Div(Box<Expr>, Box<Expr>),
    Eq(Box<Expr>, Box<Expr>),
    Neq(Box<Expr>, Box<Expr>),
    Gt(Box<Expr>, Box<Expr>),
    Gte(Box<Expr>, Box<Expr>),
    Lt(Box<Expr>, Box<Expr>),
    Lte(Box<Expr>, Box<Expr>),
    And(Box<Expr>, Box<Expr>),
    Or(Box<Expr>, Box<Expr>),
    Not(Box<Expr>),
    IsNull(Box<Expr>),
    IsNotNull(Box<Expr>),
    Coalesce(Vec<Expr>),
    CaseWhen {
        branches: Vec<(Expr, Expr)>,
        else_expr: Option<Box<Expr>>,
    },
    Upper(Box<Expr>),
    Lower(Box<Expr>),
    Abs(Box<Expr>),
}

impl Expr {
    /// Helper constructor for a column reference.
    pub fn col(name: impl Into<String>) -> Self {
        Expr::Column(name.into())
    }

    /// Helper constructor for a literal value.
    pub fn lit(datum: impl Into<Datum>) -> Self {
        Expr::Literal(datum.into())
    }

    /// Evaluates the expression against a single row, returning the computed `Datum`.
    pub fn eval(&self, row: &SqlRow) -> Datum {
        match self {
            Expr::Column(name) => row.get(name).cloned().unwrap_or(Datum::Null),
            Expr::Literal(datum) => datum.clone(),
            Expr::Add(l, r) => {
                let left = l.eval(row);
                let right = r.eval(row);
                eval_arithmetic(left, right, |a, b| a.checked_add(b), |a, b| a + b, false)
            }
            Expr::Sub(l, r) => {
                let left = l.eval(row);
                let right = r.eval(row);
                eval_arithmetic(left, right, |a, b| a.checked_sub(b), |a, b| a - b, false)
            }
            Expr::Mul(l, r) => {
                let left = l.eval(row);
                let right = r.eval(row);
                eval_arithmetic(left, right, |a, b| a.checked_mul(b), |a, b| a * b, false)
            }
            Expr::Div(l, r) => {
                let left = l.eval(row);
                let right = r.eval(row);
                eval_arithmetic(left, right, |a, b| a.checked_div(b), |a, b| a / b, true)
            }
            Expr::Eq(l, r) => eval_equality(l.eval(row), r.eval(row), false),
            Expr::Neq(l, r) => eval_equality(l.eval(row), r.eval(row), true),
            Expr::Gt(l, r) => eval_comparison(l.eval(row), r.eval(row), |ord| {
                ord == std::cmp::Ordering::Greater
            }),
            Expr::Gte(l, r) => eval_comparison(l.eval(row), r.eval(row), |ord| {
                ord != std::cmp::Ordering::Less
            }),
            Expr::Lt(l, r) => eval_comparison(l.eval(row), r.eval(row), |ord| {
                ord == std::cmp::Ordering::Less
            }),
            Expr::Lte(l, r) => eval_comparison(l.eval(row), r.eval(row), |ord| {
                ord != std::cmp::Ordering::Greater
            }),
            Expr::And(l, r) => eval_and(l.eval(row), r.eval(row)),
            Expr::Or(l, r) => eval_or(l.eval(row), r.eval(row)),
            Expr::Not(inner) => eval_not(inner.eval(row)),
            Expr::IsNull(inner) => Datum::Bool(inner.eval(row).is_null()),
            Expr::IsNotNull(inner) => Datum::Bool(!inner.eval(row).is_null()),
            Expr::Coalesce(exprs) => {
                for expr in exprs {
                    let val = expr.eval(row);
                    if !val.is_null() {
                        return val;
                    }
                }
                Datum::Null
            }
            Expr::CaseWhen {
                branches,
                else_expr,
            } => {
                for (cond, result) in branches {
                    if cond.eval_predicate(row) {
                        return result.eval(row);
                    }
                }
                if let Some(else_branch) = else_expr {
                    else_branch.eval(row)
                } else {
                    Datum::Null
                }
            }
            Expr::Upper(inner) => match inner.eval(row) {
                Datum::Utf8(s) => Datum::Utf8(s.to_uppercase()),
                _ => Datum::Null,
            },
            Expr::Lower(inner) => match inner.eval(row) {
                Datum::Utf8(s) => Datum::Utf8(s.to_lowercase()),
                _ => Datum::Null,
            },
            Expr::Abs(inner) => match inner.eval(row) {
                Datum::Int64(i) => Datum::Int64(i.abs()),
                Datum::Float64(f) => Datum::Float64(f.abs()),
                _ => Datum::Null,
            },
        }
    }

    /// Evaluates the expression as a SQL filter predicate (WHERE clause).
    ///
    /// Only `Datum::Bool(true)` satisfies the predicate; NULL and FALSE evaluate to false.
    #[inline]
    pub fn eval_predicate(&self, row: &SqlRow) -> bool {
        matches!(self.eval(row), Datum::Bool(true))
    }

    /// Evaluates the expression across a batch of rows, returning a vector of computed values.
    pub fn eval_batch(&self, rows: &[SqlRow]) -> Vec<Datum> {
        rows.iter().map(|row| self.eval(row)).collect()
    }

    /// Recursively collects all column identifiers referenced by this expression.
    pub fn referenced_columns(&self) -> BTreeSet<String> {
        let mut set = BTreeSet::new();
        self.collect_referenced_columns(&mut set);
        set
    }

    fn collect_referenced_columns(&self, acc: &mut BTreeSet<String>) {
        match self {
            Expr::Column(name) => {
                acc.insert(name.clone());
            }
            Expr::Literal(_) => {}
            Expr::Add(l, r)
            | Expr::Sub(l, r)
            | Expr::Mul(l, r)
            | Expr::Div(l, r)
            | Expr::Eq(l, r)
            | Expr::Neq(l, r)
            | Expr::Gt(l, r)
            | Expr::Gte(l, r)
            | Expr::Lt(l, r)
            | Expr::Lte(l, r)
            | Expr::And(l, r)
            | Expr::Or(l, r) => {
                l.collect_referenced_columns(acc);
                r.collect_referenced_columns(acc);
            }
            Expr::Not(inner)
            | Expr::IsNull(inner)
            | Expr::IsNotNull(inner)
            | Expr::Upper(inner)
            | Expr::Lower(inner)
            | Expr::Abs(inner) => {
                inner.collect_referenced_columns(acc);
            }
            Expr::Coalesce(exprs) => {
                for expr in exprs {
                    expr.collect_referenced_columns(acc);
                }
            }
            Expr::CaseWhen {
                branches,
                else_expr,
            } => {
                for (cond, res) in branches {
                    cond.collect_referenced_columns(acc);
                    res.collect_referenced_columns(acc);
                }
                if let Some(else_b) = else_expr {
                    else_b.collect_referenced_columns(acc);
                }
            }
        }
    }

    /// Checks if the expression is deterministic and constant (references no columns).
    #[inline]
    pub fn is_constant(&self) -> bool {
        self.referenced_columns().is_empty()
    }
}

fn eval_arithmetic<FInt, FFloat>(
    left: Datum,
    right: Datum,
    op_int: FInt,
    op_float: FFloat,
    is_div: bool,
) -> Datum
where
    FInt: FnOnce(i64, i64) -> Option<i64>,
    FFloat: FnOnce(f64, f64) -> f64,
{
    match (left, right) {
        (Datum::Int64(l), Datum::Int64(r)) => {
            if is_div && r == 0 {
                Datum::Null
            } else if let Some(res) = op_int(l, r) {
                Datum::Int64(res)
            } else {
                Datum::Null
            }
        }
        (Datum::Int64(l), Datum::Float64(r)) => {
            if is_div && r == 0.0 {
                Datum::Null
            } else {
                Datum::Float64(op_float(l as f64, r))
            }
        }
        (Datum::Float64(l), Datum::Int64(r)) => {
            if is_div && r == 0 {
                Datum::Null
            } else {
                Datum::Float64(op_float(l, r as f64))
            }
        }
        (Datum::Float64(l), Datum::Float64(r)) => {
            if is_div && r == 0.0 {
                Datum::Null
            } else {
                Datum::Float64(op_float(l, r))
            }
        }
        _ => Datum::Null,
    }
}

fn eval_equality(left: Datum, right: Datum, negate: bool) -> Datum {
    match (left, right) {
        (Datum::Null, _) | (_, Datum::Null) => Datum::Null,
        (Datum::Int64(l), Datum::Float64(r)) => {
            let eq = (l as f64) == r;
            Datum::Bool(if negate { !eq } else { eq })
        }
        (Datum::Float64(l), Datum::Int64(r)) => {
            let eq = l == (r as f64);
            Datum::Bool(if negate { !eq } else { eq })
        }
        (l, r) => {
            let eq = l == r;
            Datum::Bool(if negate { !eq } else { eq })
        }
    }
}

fn eval_comparison<FCmp>(left: Datum, right: Datum, cmp: FCmp) -> Datum
where
    FCmp: FnOnce(std::cmp::Ordering) -> bool,
{
    match (left, right) {
        (Datum::Null, _) | (_, Datum::Null) => Datum::Null,
        (Datum::Bool(l), Datum::Bool(r)) => Datum::Bool(cmp(l.cmp(&r))),
        (Datum::Int64(l), Datum::Int64(r)) => Datum::Bool(cmp(l.cmp(&r))),
        (Datum::Float64(l), Datum::Float64(r)) => {
            if let Some(ord) = l.partial_cmp(&r) {
                Datum::Bool(cmp(ord))
            } else {
                Datum::Null
            }
        }
        (Datum::Int64(l), Datum::Float64(r)) => {
            if let Some(ord) = (l as f64).partial_cmp(&r) {
                Datum::Bool(cmp(ord))
            } else {
                Datum::Null
            }
        }
        (Datum::Float64(l), Datum::Int64(r)) => {
            if let Some(ord) = l.partial_cmp(&(r as f64)) {
                Datum::Bool(cmp(ord))
            } else {
                Datum::Null
            }
        }
        (Datum::Utf8(l), Datum::Utf8(r)) => Datum::Bool(cmp(l.cmp(&r))),
        _ => Datum::Bool(false),
    }
}

fn eval_and(left: Datum, right: Datum) -> Datum {
    match (left, right) {
        (Datum::Bool(false), _) | (_, Datum::Bool(false)) => Datum::Bool(false),
        (Datum::Bool(true), Datum::Bool(true)) => Datum::Bool(true),
        (Datum::Null, _) | (_, Datum::Null) => Datum::Null,
        _ => Datum::Null,
    }
}

fn eval_or(left: Datum, right: Datum) -> Datum {
    match (left, right) {
        (Datum::Bool(true), _) | (_, Datum::Bool(true)) => Datum::Bool(true),
        (Datum::Bool(false), Datum::Bool(false)) => Datum::Bool(false),
        (Datum::Null, _) | (_, Datum::Null) => Datum::Null,
        _ => Datum::Null,
    }
}

fn eval_not(val: Datum) -> Datum {
    match val {
        Datum::Bool(b) => Datum::Bool(!b),
        Datum::Null => Datum::Null,
        _ => Datum::Null,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_arithmetic_operations() {
        let mut row = SqlRow::new();
        row.insert("a".to_string(), Datum::Int64(20));
        row.insert("b".to_string(), Datum::Int64(4));
        row.insert("c".to_string(), Datum::Float64(2.5));
        row.insert("zero".to_string(), Datum::Int64(0));

        let add_expr = Expr::Add(Box::new(Expr::col("a")), Box::new(Expr::col("b")));
        assert_eq!(add_expr.eval(&row), Datum::Int64(24));

        let sub_expr = Expr::Sub(Box::new(Expr::col("a")), Box::new(Expr::col("b")));
        assert_eq!(sub_expr.eval(&row), Datum::Int64(16));

        let mul_expr = Expr::Mul(Box::new(Expr::col("b")), Box::new(Expr::col("c")));
        assert_eq!(mul_expr.eval(&row), Datum::Float64(10.0));

        let div_expr = Expr::Div(Box::new(Expr::col("a")), Box::new(Expr::col("b")));
        assert_eq!(div_expr.eval(&row), Datum::Int64(5));

        let div_zero = Expr::Div(Box::new(Expr::col("a")), Box::new(Expr::col("zero")));
        assert_eq!(div_zero.eval(&row), Datum::Null);
    }

    #[test]
    fn test_comparison_operations() {
        let mut row = SqlRow::new();
        row.insert("x".to_string(), Datum::Int64(10));
        row.insert("y".to_string(), Datum::Float64(10.0));
        row.insert("z".to_string(), Datum::Int64(15));
        row.insert("s1".to_string(), Datum::Utf8("apple".into()));
        row.insert("s2".to_string(), Datum::Utf8("banana".into()));

        assert_eq!(
            Expr::Eq(Box::new(Expr::col("x")), Box::new(Expr::col("y"))).eval(&row),
            Datum::Bool(true)
        );
        assert_eq!(
            Expr::Neq(Box::new(Expr::col("x")), Box::new(Expr::col("z"))).eval(&row),
            Datum::Bool(true)
        );
        assert_eq!(
            Expr::Lt(Box::new(Expr::col("x")), Box::new(Expr::col("z"))).eval(&row),
            Datum::Bool(true)
        );
        assert_eq!(
            Expr::Gte(Box::new(Expr::col("z")), Box::new(Expr::col("y"))).eval(&row),
            Datum::Bool(true)
        );
        assert_eq!(
            Expr::Lt(Box::new(Expr::col("s1")), Box::new(Expr::col("s2"))).eval(&row),
            Datum::Bool(true)
        );
    }

    #[test]
    fn test_three_valued_logic() {
        let row = SqlRow::new();
        let t = Expr::lit(true);
        let f = Expr::lit(false);
        let n = Expr::lit(Datum::Null);

        assert_eq!(
            Expr::And(Box::new(t.clone()), Box::new(f.clone())).eval(&row),
            Datum::Bool(false)
        );
        assert_eq!(
            Expr::And(Box::new(f.clone()), Box::new(n.clone())).eval(&row),
            Datum::Bool(false)
        );
        assert_eq!(
            Expr::And(Box::new(t.clone()), Box::new(n.clone())).eval(&row),
            Datum::Null
        );
        assert_eq!(
            Expr::Or(Box::new(t.clone()), Box::new(n.clone())).eval(&row),
            Datum::Bool(true)
        );
        assert_eq!(
            Expr::Or(Box::new(f.clone()), Box::new(n.clone())).eval(&row),
            Datum::Null
        );
        assert_eq!(Expr::Not(Box::new(t)).eval(&row), Datum::Bool(false));
        assert_eq!(Expr::Not(Box::new(n)).eval(&row), Datum::Null);
    }

    #[test]
    fn test_column_lookup_and_missing() {
        let mut row = SqlRow::new();
        row.insert("status".to_string(), Datum::Utf8("ACTIVE".into()));

        assert_eq!(Expr::col("status").eval(&row), Datum::Utf8("ACTIVE".into()));
        assert_eq!(Expr::col("non_existent").eval(&row), Datum::Null);
    }

    #[test]
    fn test_is_null_and_is_not_null() {
        let mut row = SqlRow::new();
        row.insert("present".to_string(), Datum::Int64(42));

        assert_eq!(
            Expr::IsNull(Box::new(Expr::col("present"))).eval(&row),
            Datum::Bool(false)
        );
        assert_eq!(
            Expr::IsNotNull(Box::new(Expr::col("present"))).eval(&row),
            Datum::Bool(true)
        );
        assert_eq!(
            Expr::IsNull(Box::new(Expr::col("missing"))).eval(&row),
            Datum::Bool(true)
        );
        assert_eq!(
            Expr::IsNotNull(Box::new(Expr::col("missing"))).eval(&row),
            Datum::Bool(false)
        );
    }

    #[test]
    fn test_coalesce_evaluation() {
        let mut row = SqlRow::new();
        row.insert("c2".to_string(), Datum::Utf8("found".into()));

        let coalesce_expr = Expr::Coalesce(vec![
            Expr::col("c1"),
            Expr::col("c2"),
            Expr::lit("fallback"),
        ]);
        assert_eq!(coalesce_expr.eval(&row), Datum::Utf8("found".into()));

        let coalesce_all_null = Expr::Coalesce(vec![Expr::col("c1"), Expr::lit(Datum::Null)]);
        assert_eq!(coalesce_all_null.eval(&row), Datum::Null);
    }

    #[test]
    fn test_case_when_branching() {
        let mut row = SqlRow::new();
        row.insert("score".to_string(), Datum::Int64(85));

        let case_expr = Expr::CaseWhen {
            branches: vec![
                (
                    Expr::Gte(Box::new(Expr::col("score")), Box::new(Expr::lit(90))),
                    Expr::lit("A"),
                ),
                (
                    Expr::Gte(Box::new(Expr::col("score")), Box::new(Expr::lit(80))),
                    Expr::lit("B"),
                ),
            ],
            else_expr: Some(Box::new(Expr::lit("C"))),
        };
        assert_eq!(case_expr.eval(&row), Datum::Utf8("B".into()));

        let mut low_row = SqlRow::new();
        low_row.insert("score".to_string(), Datum::Int64(50));
        assert_eq!(case_expr.eval(&low_row), Datum::Utf8("C".into()));
    }

    #[test]
    fn test_string_and_math_functions() {
        let mut row = SqlRow::new();
        row.insert("text".to_string(), Datum::Utf8("HeLLo WoRLd".into()));
        row.insert("neg_int".to_string(), Datum::Int64(-42));
        row.insert("neg_float".to_string(), Datum::Float64(-3.5));

        assert_eq!(
            Expr::Upper(Box::new(Expr::col("text"))).eval(&row),
            Datum::Utf8("HELLO WORLD".into())
        );
        assert_eq!(
            Expr::Lower(Box::new(Expr::col("text"))).eval(&row),
            Datum::Utf8("hello world".into())
        );
        assert_eq!(
            Expr::Abs(Box::new(Expr::col("neg_int"))).eval(&row),
            Datum::Int64(42)
        );
        assert_eq!(
            Expr::Abs(Box::new(Expr::col("neg_float"))).eval(&row),
            Datum::Float64(3.5)
        );
    }

    #[test]
    fn test_eval_predicate_and_batch() {
        let pred = Expr::Gt(Box::new(Expr::col("val")), Box::new(Expr::lit(10)));

        let mut r1 = SqlRow::new();
        r1.insert("val".to_string(), Datum::Int64(15));
        let mut r2 = SqlRow::new();
        r2.insert("val".to_string(), Datum::Int64(5));
        let mut r3 = SqlRow::new();
        r3.insert("val".to_string(), Datum::Null);

        assert!(pred.eval_predicate(&r1));
        assert!(!pred.eval_predicate(&r2));
        assert!(!pred.eval_predicate(&r3));

        let rows = vec![r1, r2, r3];
        let batch_results = pred.eval_batch(&rows);
        assert_eq!(
            batch_results,
            vec![Datum::Bool(true), Datum::Bool(false), Datum::Null]
        );
    }

    #[test]
    fn test_referenced_columns_and_is_constant() {
        let constant_expr = Expr::Add(Box::new(Expr::lit(10)), Box::new(Expr::lit(20)));
        assert!(constant_expr.is_constant());
        assert!(constant_expr.referenced_columns().is_empty());

        let dynamic_expr = Expr::CaseWhen {
            branches: vec![(
                Expr::Eq(Box::new(Expr::col("a")), Box::new(Expr::lit(1))),
                Expr::col("b"),
            )],
            else_expr: Some(Box::new(Expr::Upper(Box::new(Expr::col("c"))))),
        };

        assert!(!dynamic_expr.is_constant());
        let cols = dynamic_expr.referenced_columns();
        assert_eq!(cols.len(), 3);
        assert!(cols.contains("a"));
        assert!(cols.contains("b"));
        assert!(cols.contains("c"));
    }
}
