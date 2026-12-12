//! Predicados de filtro e poda de row groups por estatísticas.

use super::codec::ColumnStats;
use super::error::{FormatError, Result};
use super::schema::{DataType, Value};
use std::cmp::Ordering;

/// Operação de comparação de um predicado.
#[derive(Debug, Clone, PartialEq)]
pub enum Op {
    /// Igualdade.
    Eq(Value),
    /// Estritamente menor que.
    Lt(Value),
    /// Estritamente maior que.
    Gt(Value),
    /// Intervalo fechado `[lo, hi]`.
    Between(Value, Value),
}

/// Predicado sobre uma coluna. Valores nulos nunca satisfazem um predicado.
#[derive(Debug, Clone, PartialEq)]
pub struct Predicate {
    /// Nome da coluna.
    pub column: String,
    /// Operação.
    pub op: Op,
}

impl Predicate {
    /// `coluna = v`.
    pub fn eq(column: impl Into<String>, v: Value) -> Self {
        Self {
            column: column.into(),
            op: Op::Eq(v),
        }
    }

    /// `coluna < v`.
    pub fn lt(column: impl Into<String>, v: Value) -> Self {
        Self {
            column: column.into(),
            op: Op::Lt(v),
        }
    }

    /// `coluna > v`.
    pub fn gt(column: impl Into<String>, v: Value) -> Self {
        Self {
            column: column.into(),
            op: Op::Gt(v),
        }
    }

    /// `lo <= coluna <= hi`.
    pub fn between(column: impl Into<String>, lo: Value, hi: Value) -> Self {
        Self {
            column: column.into(),
            op: Op::Between(lo, hi),
        }
    }

    /// Confere se os literais têm o tipo da coluna.
    pub fn validate(&self, dtype: DataType) -> Result<()> {
        let vals: Vec<&Value> = match &self.op {
            Op::Eq(v) | Op::Lt(v) | Op::Gt(v) => vec![v],
            Op::Between(a, b) => vec![a, b],
        };
        for v in vals {
            if v.data_type() != Some(dtype) {
                return Err(FormatError::TypeMismatch(format!(
                    "predicado em {} usa {v:?}, coluna é {dtype:?}",
                    self.column
                )));
            }
        }
        Ok(())
    }

    /// Avalia o predicado sobre um valor (nulos e NaN não casam).
    pub fn matches(&self, x: &Value) -> bool {
        let c = |v: &Value| x.compare(v);
        match &self.op {
            Op::Eq(v) => c(v) == Some(Ordering::Equal),
            Op::Lt(v) => c(v) == Some(Ordering::Less),
            Op::Gt(v) => c(v) == Some(Ordering::Greater),
            Op::Between(lo, hi) => {
                matches!(c(lo), Some(Ordering::Greater | Ordering::Equal))
                    && matches!(c(hi), Some(Ordering::Less | Ordering::Equal))
            }
        }
    }

    /// Verdadeiro se as estatísticas provam que nenhuma das `rows` linhas casa.
    pub fn can_skip(&self, stats: &ColumnStats, rows: usize) -> bool {
        if stats.null_count as usize >= rows {
            return true;
        }
        let (Some(min), Some(max)) = (&stats.min, &stats.max) else {
            return false;
        };
        match &self.op {
            Op::Eq(v) => {
                v.compare(min) == Some(Ordering::Less) || v.compare(max) == Some(Ordering::Greater)
            }
            Op::Lt(v) => matches!(min.compare(v), Some(Ordering::Equal | Ordering::Greater)),
            Op::Gt(v) => matches!(max.compare(v), Some(Ordering::Equal | Ordering::Less)),
            Op::Between(lo, hi) => {
                hi.compare(min) == Some(Ordering::Less)
                    || lo.compare(max) == Some(Ordering::Greater)
                    || lo.compare(hi) == Some(Ordering::Greater)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn st(lo: i64, hi: i64, nulls: u32) -> ColumnStats {
        ColumnStats {
            null_count: nulls,
            min: Some(Value::Int64(lo)),
            max: Some(Value::Int64(hi)),
        }
    }

    fn i(v: i64) -> Value {
        Value::Int64(v)
    }

    #[test]
    fn skip_eq() {
        let s = st(10, 20, 0);
        assert!(Predicate::eq("a", i(9)).can_skip(&s, 5));
        assert!(Predicate::eq("a", i(21)).can_skip(&s, 5));
        assert!(!Predicate::eq("a", i(10)).can_skip(&s, 5));
        assert!(!Predicate::eq("a", i(20)).can_skip(&s, 5));
    }

    #[test]
    fn skip_lt_gt() {
        let s = st(10, 20, 0);
        assert!(Predicate::lt("a", i(10)).can_skip(&s, 5));
        assert!(!Predicate::lt("a", i(11)).can_skip(&s, 5));
        assert!(Predicate::gt("a", i(20)).can_skip(&s, 5));
        assert!(!Predicate::gt("a", i(19)).can_skip(&s, 5));
    }

    #[test]
    fn skip_between() {
        let s = st(10, 20, 0);
        assert!(Predicate::between("a", i(21), i(30)).can_skip(&s, 5));
        assert!(Predicate::between("a", i(0), i(9)).can_skip(&s, 5));
        assert!(!Predicate::between("a", i(20), i(30)).can_skip(&s, 5));
        assert!(!Predicate::between("a", i(0), i(10)).can_skip(&s, 5));
        assert!(Predicate::between("a", i(15), i(12)).can_skip(&s, 5));
    }

    #[test]
    fn skip_all_null_and_missing_stats() {
        let nulls = ColumnStats {
            null_count: 5,
            ..ColumnStats::default()
        };
        assert!(Predicate::eq("a", i(1)).can_skip(&nulls, 5));
        let none = ColumnStats::default();
        assert!(!Predicate::eq("a", i(1)).can_skip(&none, 5));
    }

    #[test]
    fn nan_literal_never_skips_by_stats() {
        let s = ColumnStats {
            null_count: 0,
            min: Some(Value::Float64(0.0)),
            max: Some(Value::Float64(1.0)),
        };
        let p = Predicate::eq("a", Value::Float64(f64::NAN));
        assert!(!p.can_skip(&s, 3));
        assert!(!p.matches(&Value::Float64(f64::NAN)));
    }

    #[test]
    fn row_matching() {
        assert!(Predicate::eq("a", i(3)).matches(&i(3)));
        assert!(!Predicate::eq("a", i(3)).matches(&Value::Null));
        assert!(Predicate::lt("a", i(3)).matches(&i(2)));
        assert!(!Predicate::lt("a", i(3)).matches(&i(3)));
        assert!(Predicate::gt("a", i(3)).matches(&i(4)));
        assert!(Predicate::between("a", i(1), i(3)).matches(&i(1)));
        assert!(Predicate::between("a", i(1), i(3)).matches(&i(3)));
        assert!(!Predicate::between("a", i(1), i(3)).matches(&i(4)));
    }

    #[test]
    fn validate_types() {
        assert!(Predicate::eq("a", i(1)).validate(DataType::Int64).is_ok());
        assert!(Predicate::eq("a", i(1))
            .validate(DataType::Float64)
            .is_err());
        assert!(Predicate::eq("a", Value::Null)
            .validate(DataType::Int64)
            .is_err());
        assert!(Predicate::between("a", i(1), Value::Bool(true))
            .validate(DataType::Int64)
            .is_err());
    }
}
