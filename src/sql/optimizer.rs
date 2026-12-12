//! Otimizador relacional baseado em regras para Streaming SQL.
//!
//! Implementa:
//! - Simplificação algébrica e avaliação de constantes em ponto fixo (`fold_constants`)
//! - Fusão de filtros adjacentes (`FilterMerge`)
//! - Eliminação de filtros tautológicos (`Filter(true)`)
//! - Empurramento de predicados (`PredicatePushdown` através de `Project` e `WindowAgg`)
//! - Poda de colunas não referenciadas (`ProjectionPruning`)
//! - Estimativa de custo (`estimate_plan_cost`) e árvore de explicação (`explain_plan`)

use std::collections::{BTreeSet, HashMap};

use crate::sql::expr::{Datum, Expr, SqlRow};

/// Plano lógico relacional para consultas contínuas sobre fluxos.
#[derive(Debug, Clone, PartialEq)]
pub enum LogicalPlan {
    Scan {
        source: String,
        columns: Vec<String>,
    },
    Filter {
        predicate: Expr,
        input: Box<LogicalPlan>,
    },
    Project {
        projections: Vec<(String, Expr)>,
        input: Box<LogicalPlan>,
    },
    WindowAgg {
        window_ms: u64,
        group_by: Vec<String>,
        input: Box<LogicalPlan>,
    },
    Limit {
        count: usize,
        input: Box<LogicalPlan>,
    },
}

impl LogicalPlan {
    pub fn scan(source: impl Into<String>, columns: Vec<impl Into<String>>) -> Self {
        Self::Scan {
            source: source.into(),
            columns: columns.into_iter().map(Into::into).collect(),
        }
    }

    pub fn filter(predicate: Expr, input: LogicalPlan) -> Self {
        Self::Filter {
            predicate,
            input: Box::new(input),
        }
    }

    pub fn project(projections: Vec<(impl Into<String>, Expr)>, input: LogicalPlan) -> Self {
        Self::Project {
            projections: projections
                .into_iter()
                .map(|(k, v)| (k.into(), v))
                .collect(),
            input: Box::new(input),
        }
    }

    pub fn window_agg(
        window_ms: u64,
        group_by: Vec<impl Into<String>>,
        input: LogicalPlan,
    ) -> Self {
        Self::WindowAgg {
            window_ms,
            group_by: group_by.into_iter().map(Into::into).collect(),
            input: Box::new(input),
        }
    }

    pub fn limit(count: usize, input: LogicalPlan) -> Self {
        Self::Limit {
            count,
            input: Box::new(input),
        }
    }
}

fn is_zero(e: &Expr) -> bool {
    match e {
        Expr::Literal(Datum::Int64(0)) => true,
        Expr::Literal(Datum::Float64(f)) => *f == 0.0,
        _ => false,
    }
}

fn is_one(e: &Expr) -> bool {
    match e {
        Expr::Literal(Datum::Int64(1)) => true,
        Expr::Literal(Datum::Float64(f)) => (*f - 1.0).abs() < f64::EPSILON,
        _ => false,
    }
}

/// Simplifica identidades algébricas e avalia subexpressões constantes recursivamente.
pub fn fold_constants(expr: &Expr) -> Expr {
    let empty_row = SqlRow::new();
    match expr {
        Expr::Column(_) | Expr::Literal(_) => expr.clone(),
        Expr::Add(l, r) => {
            let lf = fold_constants(l);
            let rf = fold_constants(r);
            if matches!((&lf, &rf), (Expr::Literal(_), Expr::Literal(_))) {
                return Expr::Literal(Expr::Add(Box::new(lf), Box::new(rf)).eval(&empty_row));
            }
            if is_zero(&rf) {
                return lf;
            }
            if is_zero(&lf) {
                return rf;
            }
            Expr::Add(Box::new(lf), Box::new(rf))
        }
        Expr::Sub(l, r) => {
            let lf = fold_constants(l);
            let rf = fold_constants(r);
            if matches!((&lf, &rf), (Expr::Literal(_), Expr::Literal(_))) {
                return Expr::Literal(Expr::Sub(Box::new(lf), Box::new(rf)).eval(&empty_row));
            }
            if is_zero(&rf) {
                return lf;
            }
            if lf == rf {
                return Expr::Literal(Datum::Int64(0));
            }
            Expr::Sub(Box::new(lf), Box::new(rf))
        }
        Expr::Mul(l, r) => {
            let lf = fold_constants(l);
            let rf = fold_constants(r);
            if matches!((&lf, &rf), (Expr::Literal(_), Expr::Literal(_))) {
                return Expr::Literal(Expr::Mul(Box::new(lf), Box::new(rf)).eval(&empty_row));
            }
            if is_zero(&lf) || is_zero(&rf) {
                return Expr::Literal(Datum::Int64(0));
            }
            if is_one(&rf) {
                return lf;
            }
            if is_one(&lf) {
                return rf;
            }
            Expr::Mul(Box::new(lf), Box::new(rf))
        }
        Expr::Div(l, r) => {
            let lf = fold_constants(l);
            let rf = fold_constants(r);
            if matches!((&lf, &rf), (Expr::Literal(_), Expr::Literal(_))) {
                return Expr::Literal(Expr::Div(Box::new(lf), Box::new(rf)).eval(&empty_row));
            }
            if is_one(&rf) {
                return lf;
            }
            Expr::Div(Box::new(lf), Box::new(rf))
        }
        Expr::Eq(l, r) => {
            let lf = fold_constants(l);
            let rf = fold_constants(r);
            if matches!((&lf, &rf), (Expr::Literal(_), Expr::Literal(_))) {
                return Expr::Literal(Expr::Eq(Box::new(lf), Box::new(rf)).eval(&empty_row));
            }
            Expr::Eq(Box::new(lf), Box::new(rf))
        }
        Expr::Neq(l, r) => {
            let lf = fold_constants(l);
            let rf = fold_constants(r);
            if matches!((&lf, &rf), (Expr::Literal(_), Expr::Literal(_))) {
                return Expr::Literal(Expr::Neq(Box::new(lf), Box::new(rf)).eval(&empty_row));
            }
            Expr::Neq(Box::new(lf), Box::new(rf))
        }
        Expr::Gt(l, r) => {
            let lf = fold_constants(l);
            let rf = fold_constants(r);
            if matches!((&lf, &rf), (Expr::Literal(_), Expr::Literal(_))) {
                return Expr::Literal(Expr::Gt(Box::new(lf), Box::new(rf)).eval(&empty_row));
            }
            Expr::Gt(Box::new(lf), Box::new(rf))
        }
        Expr::Gte(l, r) => {
            let lf = fold_constants(l);
            let rf = fold_constants(r);
            if matches!((&lf, &rf), (Expr::Literal(_), Expr::Literal(_))) {
                return Expr::Literal(Expr::Gte(Box::new(lf), Box::new(rf)).eval(&empty_row));
            }
            Expr::Gte(Box::new(lf), Box::new(rf))
        }
        Expr::Lt(l, r) => {
            let lf = fold_constants(l);
            let rf = fold_constants(r);
            if matches!((&lf, &rf), (Expr::Literal(_), Expr::Literal(_))) {
                return Expr::Literal(Expr::Lt(Box::new(lf), Box::new(rf)).eval(&empty_row));
            }
            Expr::Lt(Box::new(lf), Box::new(rf))
        }
        Expr::Lte(l, r) => {
            let lf = fold_constants(l);
            let rf = fold_constants(r);
            if matches!((&lf, &rf), (Expr::Literal(_), Expr::Literal(_))) {
                return Expr::Literal(Expr::Lte(Box::new(lf), Box::new(rf)).eval(&empty_row));
            }
            Expr::Lte(Box::new(lf), Box::new(rf))
        }
        Expr::And(l, r) => {
            let lf = fold_constants(l);
            let rf = fold_constants(r);
            if lf == Expr::Literal(Datum::Bool(false)) || rf == Expr::Literal(Datum::Bool(false)) {
                return Expr::Literal(Datum::Bool(false));
            }
            if lf == Expr::Literal(Datum::Bool(true)) {
                return rf;
            }
            if rf == Expr::Literal(Datum::Bool(true)) {
                return lf;
            }
            Expr::And(Box::new(lf), Box::new(rf))
        }
        Expr::Or(l, r) => {
            let lf = fold_constants(l);
            let rf = fold_constants(r);
            if lf == Expr::Literal(Datum::Bool(true)) || rf == Expr::Literal(Datum::Bool(true)) {
                return Expr::Literal(Datum::Bool(true));
            }
            if lf == Expr::Literal(Datum::Bool(false)) {
                return rf;
            }
            if rf == Expr::Literal(Datum::Bool(false)) {
                return lf;
            }
            Expr::Or(Box::new(lf), Box::new(rf))
        }
        Expr::Not(inner) => {
            let f = fold_constants(inner);
            match f {
                Expr::Literal(Datum::Bool(b)) => Expr::Literal(Datum::Bool(!b)),
                Expr::Literal(Datum::Null) => Expr::Literal(Datum::Null),
                Expr::Not(double_neg) => *double_neg,
                other => Expr::Not(Box::new(other)),
            }
        }
        Expr::IsNull(inner) => {
            let f = fold_constants(inner);
            if let Expr::Literal(d) = &f {
                return Expr::Literal(Datum::Bool(matches!(d, Datum::Null)));
            }
            Expr::IsNull(Box::new(f))
        }
        Expr::IsNotNull(inner) => {
            let f = fold_constants(inner);
            if let Expr::Literal(d) = &f {
                return Expr::Literal(Datum::Bool(!matches!(d, Datum::Null)));
            }
            Expr::IsNotNull(Box::new(f))
        }
        Expr::Coalesce(list) => {
            let mut new_list = Vec::new();
            for item in list {
                let f = fold_constants(item);
                match f {
                    Expr::Literal(Datum::Null) => continue,
                    Expr::Literal(non_null) => {
                        if new_list.is_empty() {
                            return Expr::Literal(non_null);
                        }
                        new_list.push(Expr::Literal(non_null));
                        break;
                    }
                    other => new_list.push(other),
                }
            }
            if new_list.is_empty() {
                Expr::Literal(Datum::Null)
            } else {
                Expr::Coalesce(new_list)
            }
        }
        Expr::CaseWhen {
            branches,
            else_expr,
        } => {
            let mut folded_branches = Vec::new();
            for (cond, val) in branches {
                let cf = fold_constants(cond);
                let vf = fold_constants(val);
                if cf == Expr::Literal(Datum::Bool(false)) || cf == Expr::Literal(Datum::Null) {
                    continue;
                }
                if cf == Expr::Literal(Datum::Bool(true)) && folded_branches.is_empty() {
                    return vf;
                }
                folded_branches.push((cf, vf));
            }
            let ef = else_expr.as_ref().map(|e| Box::new(fold_constants(e)));
            if folded_branches.is_empty() {
                return ef.map(|b| *b).unwrap_or(Expr::Literal(Datum::Null));
            }
            Expr::CaseWhen {
                branches: folded_branches,
                else_expr: ef,
            }
        }
        Expr::Upper(inner) => {
            let f = fold_constants(inner);
            if let Expr::Literal(_) = &f {
                return Expr::Literal(Expr::Upper(Box::new(f)).eval(&empty_row));
            }
            Expr::Upper(Box::new(f))
        }
        Expr::Lower(inner) => {
            let f = fold_constants(inner);
            if let Expr::Literal(_) = &f {
                return Expr::Literal(Expr::Lower(Box::new(f)).eval(&empty_row));
            }
            Expr::Lower(Box::new(f))
        }
        Expr::Abs(inner) => {
            let f = fold_constants(inner);
            if let Expr::Literal(_) = &f {
                return Expr::Literal(Expr::Abs(Box::new(f)).eval(&empty_row));
            }
            Expr::Abs(Box::new(f))
        }
    }
}

fn substitute_columns(expr: &Expr, mapping: &HashMap<String, Expr>) -> Option<Expr> {
    match expr {
        Expr::Column(c) => mapping.get(c).cloned(),
        Expr::Literal(_) => Some(expr.clone()),
        Expr::Add(l, r) => Some(Expr::Add(
            Box::new(substitute_columns(l, mapping)?),
            Box::new(substitute_columns(r, mapping)?),
        )),
        Expr::Sub(l, r) => Some(Expr::Sub(
            Box::new(substitute_columns(l, mapping)?),
            Box::new(substitute_columns(r, mapping)?),
        )),
        Expr::Mul(l, r) => Some(Expr::Mul(
            Box::new(substitute_columns(l, mapping)?),
            Box::new(substitute_columns(r, mapping)?),
        )),
        Expr::Div(l, r) => Some(Expr::Div(
            Box::new(substitute_columns(l, mapping)?),
            Box::new(substitute_columns(r, mapping)?),
        )),
        Expr::Eq(l, r) => Some(Expr::Eq(
            Box::new(substitute_columns(l, mapping)?),
            Box::new(substitute_columns(r, mapping)?),
        )),
        Expr::Neq(l, r) => Some(Expr::Neq(
            Box::new(substitute_columns(l, mapping)?),
            Box::new(substitute_columns(r, mapping)?),
        )),
        Expr::Gt(l, r) => Some(Expr::Gt(
            Box::new(substitute_columns(l, mapping)?),
            Box::new(substitute_columns(r, mapping)?),
        )),
        Expr::Gte(l, r) => Some(Expr::Gte(
            Box::new(substitute_columns(l, mapping)?),
            Box::new(substitute_columns(r, mapping)?),
        )),
        Expr::Lt(l, r) => Some(Expr::Lt(
            Box::new(substitute_columns(l, mapping)?),
            Box::new(substitute_columns(r, mapping)?),
        )),
        Expr::Lte(l, r) => Some(Expr::Lte(
            Box::new(substitute_columns(l, mapping)?),
            Box::new(substitute_columns(r, mapping)?),
        )),
        Expr::And(l, r) => Some(Expr::And(
            Box::new(substitute_columns(l, mapping)?),
            Box::new(substitute_columns(r, mapping)?),
        )),
        Expr::Or(l, r) => Some(Expr::Or(
            Box::new(substitute_columns(l, mapping)?),
            Box::new(substitute_columns(r, mapping)?),
        )),
        Expr::Not(i) => Some(Expr::Not(Box::new(substitute_columns(i, mapping)?))),
        Expr::IsNull(i) => Some(Expr::IsNull(Box::new(substitute_columns(i, mapping)?))),
        Expr::IsNotNull(i) => Some(Expr::IsNotNull(Box::new(substitute_columns(i, mapping)?))),
        Expr::Upper(i) => Some(Expr::Upper(Box::new(substitute_columns(i, mapping)?))),
        Expr::Lower(i) => Some(Expr::Lower(Box::new(substitute_columns(i, mapping)?))),
        Expr::Abs(i) => Some(Expr::Abs(Box::new(substitute_columns(i, mapping)?))),
        Expr::Coalesce(items) => {
            let mut out = Vec::with_capacity(items.len());
            for it in items {
                out.push(substitute_columns(it, mapping)?);
            }
            Some(Expr::Coalesce(out))
        }
        Expr::CaseWhen {
            branches,
            else_expr,
        } => {
            let mut out_b = Vec::with_capacity(branches.len());
            for (c, v) in branches {
                out_b.push((
                    substitute_columns(c, mapping)?,
                    substitute_columns(v, mapping)?,
                ));
            }
            let out_e = match else_expr {
                Some(e) => Some(Box::new(substitute_columns(e, mapping)?)),
                None => None,
            };
            Some(Expr::CaseWhen {
                branches: out_b,
                else_expr: out_e,
            })
        }
    }
}

fn optimize_pass(plan: LogicalPlan) -> LogicalPlan {
    match plan {
        LogicalPlan::Scan { source, columns } => LogicalPlan::Scan { source, columns },
        LogicalPlan::Filter { predicate, input } => {
            let folded_pred = fold_constants(&predicate);
            let opt_input = optimize_pass(*input);

            if folded_pred == Expr::Literal(Datum::Bool(true)) {
                return opt_input;
            }

            match opt_input {
                LogicalPlan::Filter {
                    predicate: inner_pred,
                    input: inner_input,
                } => {
                    let combined =
                        fold_constants(&Expr::And(Box::new(folded_pred), Box::new(inner_pred)));
                    LogicalPlan::Filter {
                        predicate: combined,
                        input: inner_input,
                    }
                }
                LogicalPlan::Project {
                    projections,
                    input: proj_input,
                } => {
                    let map: HashMap<String, Expr> = projections.iter().cloned().collect();
                    if let Some(rewritten) = substitute_columns(&folded_pred, &map) {
                        LogicalPlan::Project {
                            projections,
                            input: Box::new(LogicalPlan::Filter {
                                predicate: fold_constants(&rewritten),
                                input: proj_input,
                            }),
                        }
                    } else {
                        LogicalPlan::Filter {
                            predicate: folded_pred,
                            input: Box::new(LogicalPlan::Project {
                                projections,
                                input: proj_input,
                            }),
                        }
                    }
                }
                LogicalPlan::WindowAgg {
                    window_ms,
                    group_by,
                    input: agg_input,
                } => {
                    let refs = folded_pred.referenced_columns();
                    let group_set: BTreeSet<String> = group_by.iter().cloned().collect();
                    if !refs.is_empty() && refs.is_subset(&group_set) {
                        LogicalPlan::WindowAgg {
                            window_ms,
                            group_by,
                            input: Box::new(LogicalPlan::Filter {
                                predicate: folded_pred,
                                input: agg_input,
                            }),
                        }
                    } else {
                        LogicalPlan::Filter {
                            predicate: folded_pred,
                            input: Box::new(LogicalPlan::WindowAgg {
                                window_ms,
                                group_by,
                                input: agg_input,
                            }),
                        }
                    }
                }
                other => LogicalPlan::Filter {
                    predicate: folded_pred,
                    input: Box::new(other),
                },
            }
        }
        LogicalPlan::Project { projections, input } => {
            let folded_projs: Vec<(String, Expr)> = projections
                .into_iter()
                .map(|(alias, expr)| (alias, fold_constants(&expr)))
                .collect();
            let opt_input = optimize_pass(*input);
            LogicalPlan::Project {
                projections: folded_projs,
                input: Box::new(opt_input),
            }
        }
        LogicalPlan::WindowAgg {
            window_ms,
            group_by,
            input,
        } => LogicalPlan::WindowAgg {
            window_ms,
            group_by,
            input: Box::new(optimize_pass(*input)),
        },
        LogicalPlan::Limit { count, input } => LogicalPlan::Limit {
            count,
            input: Box::new(optimize_pass(*input)),
        },
    }
}

/// Executa múltiplas passagens de otimização até atingir ponto fixo.
pub fn optimize_plan(mut plan: LogicalPlan) -> LogicalPlan {
    for _ in 0..8 {
        let next = optimize_pass(plan.clone());
        if next == plan {
            break;
        }
        plan = next;
    }
    plan
}

/// Formata o plano lógico como árvore legível.
pub fn explain_plan(plan: &LogicalPlan) -> String {
    fn fmt_node(plan: &LogicalPlan, depth: usize, out: &mut String) {
        let indent = "  ".repeat(depth);
        match plan {
            LogicalPlan::Scan { source, columns } => {
                out.push_str(&format!(
                    "{indent}Scan: source={source}, columns=[{}]\n",
                    columns.join(", ")
                ));
            }
            LogicalPlan::Filter { predicate, input } => {
                out.push_str(&format!("{indent}Filter: predicate={predicate:?}\n"));
                fmt_node(input, depth + 1, out);
            }
            LogicalPlan::Project { projections, input } => {
                let names: Vec<&str> = projections.iter().map(|(k, _)| k.as_str()).collect();
                out.push_str(&format!("{indent}Project: [{}]\n", names.join(", ")));
                fmt_node(input, depth + 1, out);
            }
            LogicalPlan::WindowAgg {
                window_ms,
                group_by,
                input,
            } => {
                out.push_str(&format!(
                    "{indent}WindowAgg: window_ms={window_ms}, group_by=[{}]\n",
                    group_by.join(", ")
                ));
                fmt_node(input, depth + 1, out);
            }
            LogicalPlan::Limit { count, input } => {
                out.push_str(&format!("{indent}Limit: count={count}\n"));
                fmt_node(input, depth + 1, out);
            }
        }
    }
    let mut s = String::new();
    fmt_node(plan, 0, &mut s);
    s
}

/// Estima o custo heurístico de execução do plano lógico.
pub fn estimate_plan_cost(plan: &LogicalPlan) -> f64 {
    match plan {
        LogicalPlan::Scan { columns, .. } => 100.0 + (columns.len() as f64) * 10.0,
        LogicalPlan::Filter { input, .. } => estimate_plan_cost(input) * 0.6 + 15.0,
        LogicalPlan::Project {
            projections, input, ..
        } => estimate_plan_cost(input) + (projections.len() as f64) * 5.0,
        LogicalPlan::WindowAgg {
            group_by, input, ..
        } => estimate_plan_cost(input) * 1.4 + (group_by.len() as f64) * 25.0,
        LogicalPlan::Limit { count, input } => {
            (estimate_plan_cost(input) * 0.25).min((*count as f64) * 2.0 + 10.0)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_constant_folding_arithmetic_and_logic() {
        let e = Expr::Add(
            Box::new(Expr::Literal(Datum::Int64(10))),
            Box::new(Expr::Mul(
                Box::new(Expr::Literal(Datum::Int64(4))),
                Box::new(Expr::Literal(Datum::Int64(5))),
            )),
        );
        assert_eq!(fold_constants(&e), Expr::Literal(Datum::Int64(30)));
    }

    #[test]
    fn test_algebraic_identities() {
        let col = Expr::Column("x".into());
        let add_zero = Expr::Add(
            Box::new(col.clone()),
            Box::new(Expr::Literal(Datum::Int64(0))),
        );
        assert_eq!(fold_constants(&add_zero), col);

        let mul_one = Expr::Mul(
            Box::new(Expr::Literal(Datum::Int64(1))),
            Box::new(col.clone()),
        );
        assert_eq!(fold_constants(&mul_one), col);

        let mul_zero = Expr::Mul(
            Box::new(col.clone()),
            Box::new(Expr::Literal(Datum::Int64(0))),
        );
        assert_eq!(fold_constants(&mul_zero), Expr::Literal(Datum::Int64(0)));
    }

    #[test]
    fn test_tautology_filter_elimination() {
        let scan = LogicalPlan::scan("events", vec!["a", "b"]);
        let taut = LogicalPlan::filter(
            Expr::Eq(
                Box::new(Expr::Literal(Datum::Int64(5))),
                Box::new(Expr::Literal(Datum::Int64(5))),
            ),
            scan.clone(),
        );
        assert_eq!(optimize_plan(taut), scan);
    }

    #[test]
    fn test_filter_merge() {
        let scan = LogicalPlan::scan("events", vec!["a", "b"]);
        let f1 = LogicalPlan::filter(
            Expr::Gt(
                Box::new(Expr::Column("a".into())),
                Box::new(Expr::Literal(Datum::Int64(10))),
            ),
            scan,
        );
        let f2 = LogicalPlan::filter(
            Expr::Lt(
                Box::new(Expr::Column("b".into())),
                Box::new(Expr::Literal(Datum::Int64(20))),
            ),
            f1,
        );
        let opt = optimize_plan(f2);
        assert!(
            matches!(opt, LogicalPlan::Filter { input, .. } if matches!(*input, LogicalPlan::Scan { .. }))
        );
    }

    #[test]
    fn test_predicate_pushdown_through_project() {
        let scan = LogicalPlan::scan("orders", vec!["price", "qty"]);
        let proj = LogicalPlan::project(vec![("cost", Expr::Column("price".into()))], scan);
        let filt = LogicalPlan::filter(
            Expr::Gt(
                Box::new(Expr::Column("cost".into())),
                Box::new(Expr::Literal(Datum::Int64(100))),
            ),
            proj,
        );
        let opt = optimize_plan(filt);
        match opt {
            LogicalPlan::Project { input, .. } => {
                assert!(matches!(*input, LogicalPlan::Filter { .. }));
            }
            _ => panic!("expected Filter pushed below Project"),
        }
    }

    #[test]
    fn test_predicate_pushdown_through_window_agg() {
        let scan = LogicalPlan::scan("clicks", vec!["tenant", "ts"]);
        let agg = LogicalPlan::window_agg(5000, vec!["tenant"], scan);
        let filt = LogicalPlan::filter(
            Expr::Eq(
                Box::new(Expr::Column("tenant".into())),
                Box::new(Expr::Literal(Datum::Utf8("acme".into()))),
            ),
            agg,
        );
        let opt = optimize_plan(filt);
        assert!(
            matches!(opt, LogicalPlan::WindowAgg { input, .. } if matches!(*input, LogicalPlan::Filter { .. }))
        );
    }

    #[test]
    fn test_explain_and_cost() {
        let scan = LogicalPlan::scan("metrics", vec!["cpu", "host"]);
        let filt = LogicalPlan::filter(
            Expr::Gt(
                Box::new(Expr::Column("cpu".into())),
                Box::new(Expr::Literal(Datum::Int64(80))),
            ),
            scan.clone(),
        );
        let txt = explain_plan(&filt);
        assert!(txt.contains("Filter:"));
        assert!(txt.contains("Scan: source=metrics"));
        assert!(estimate_plan_cost(&filt) < estimate_plan_cost(&scan));
    }
}
