//! Exportação do DAG para Graphviz (DOT) e Mermaid.
//!
//! A saída é estável: nós aparecem na ordem do plano topológico e as arestas
//! seguem a ordem do plano e, dentro de cada nó, a ordem declarada das
//! entradas. Duas chamadas sobre o mesmo job geram texto idêntico.

use std::fmt::Write as _;

use super::dag::{Dag, Op};

/// Remove quebras/controle e escapa barras e aspas para uso entre aspas.
fn escape_quoted(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            c if c.is_control() => out.push(' '),
            c => out.push(c),
        }
    }
    out
}

/// Descrição curta do operador usada nos rótulos.
fn detail(op: &Op) -> String {
    match op {
        Op::Source { kind, .. } => format!("source/{kind:?}").to_lowercase(),
        Op::Map { fields } => format!("map [{}]", fields.join(", ")),
        Op::Filter { field, cmp, .. } => format!("filter {field} {cmp:?}").to_lowercase(),
        Op::KeyBy { field } => format!("key_by {field}"),
        Op::Window {
            kind,
            size,
            slide,
            agg,
            ..
        } => format!("window {kind:?} {size}/{slide} {}", agg.as_str()).to_lowercase(),
        Op::Union => "union".to_string(),
        Op::Sink { kind, .. } => format!("sink/{kind:?}").to_lowercase(),
    }
}

impl Dag {
    /// Exporta em Graphviz DOT.
    pub fn to_dot(&self) -> String {
        let mut s = String::new();
        let _ = writeln!(s, "digraph \"{}\" {{", escape_quoted(&self.name));
        s.push_str("  rankdir=LR;\n");
        for &i in &self.order {
            let n = &self.nodes[i];
            let shape = match n.op {
                Op::Source { .. } => "invhouse",
                Op::Sink { .. } => "house",
                _ => "box",
            };
            let _ = writeln!(
                s,
                "  \"{}\" [shape={shape}, label=\"{}\\n{}\"];",
                escape_quoted(&n.id),
                escape_quoted(&n.id),
                escape_quoted(&detail(&n.op))
            );
        }
        for &i in &self.order {
            let n = &self.nodes[i];
            for &k in &n.inputs {
                let _ = writeln!(
                    s,
                    "  \"{}\" -> \"{}\";",
                    escape_quoted(&self.nodes[k].id),
                    escape_quoted(&n.id)
                );
            }
        }
        s.push_str("}\n");
        s
    }

    /// Exporta como fluxograma Mermaid (`flowchart LR`).
    pub fn to_mermaid(&self) -> String {
        let clean = |t: &str| -> String {
            t.chars()
                .map(|c| if c.is_control() { ' ' } else { c })
                .collect::<String>()
                .replace('"', "#quot;")
        };
        let mut s = String::from("flowchart LR\n");
        let _ = writeln!(s, "  %% {}", clean(&self.name));
        for &i in &self.order {
            let n = &self.nodes[i];
            let (open, close) = match n.op {
                Op::Source { .. } => ("([", "])"),
                Op::Sink { .. } => ("[[", "]]"),
                _ => ("[", "]"),
            };
            let _ = writeln!(
                s,
                "  n{i}{open}\"{}: {}\"{close}",
                clean(&n.id),
                clean(&detail(&n.op))
            );
        }
        for &i in &self.order {
            for &k in &self.nodes[i].inputs {
                let _ = writeln!(s, "  n{k} --> n{i}");
            }
        }
        s
    }
}

#[cfg(test)]
mod tests {
    use super::super::dag::tests::{job, KEY, SNK, SRC, WIN};
    use super::super::dag::Limits;
    use super::*;

    fn dag(t: &str) -> Dag {
        Dag::from_toml(t, &Limits::default()).unwrap()
    }

    #[test]
    fn dot_estavel_e_ordenado() {
        let d = dag(&job(&format!("{SNK}{WIN}{KEY}{SRC}")));
        let dot = d.to_dot();
        assert_eq!(dot, d.to_dot());
        assert!(dot.starts_with("digraph \"t\" {\n  rankdir=LR;\n"));
        let a = dot.find("\"src\" [shape=invhouse").unwrap();
        let b = dot.find("\"k\" [shape=box").unwrap();
        let c = dot.find("\"out\" [shape=house").unwrap();
        assert!(a < b && b < c);
        assert!(dot.contains("\"src\" -> \"k\";"));
        assert!(dot.contains("\"w\" -> \"out\";"));
        assert!(dot.ends_with("}\n"));
    }

    #[test]
    fn mermaid_estavel() {
        let d = dag(&job(&format!("{SRC}{KEY}{WIN}{SNK}")));
        let m = d.to_mermaid();
        assert_eq!(m, d.to_mermaid());
        assert!(m.starts_with("flowchart LR\n  %% t\n"));
        assert!(m.contains("n0([\"src: source/memory\"])"));
        assert!(m.contains("n3[[\"out: sink/memory\"]]"));
        assert!(m.contains("  n0 --> n1\n"));
        assert!(m.contains("n2[\"w: window tumbling 10/10 count\"]"));
    }

    #[test]
    fn escapa_nome_do_job() {
        let mut d = dag(&job(&format!("{SRC}{KEY}{WIN}{SNK}")));
        d.name = "a\"b\\c\nd".to_string();
        assert!(d.to_dot().starts_with("digraph \"a\\\"b\\\\c d\" {"));
        assert!(d.to_mermaid().contains("%% a#quot;b\\c d"));
    }

    #[test]
    fn union_gera_duas_arestas_na_ordem_declarada() {
        let u = "[[nodes]]\nid = \"u\"\nkind = \"union\"\ninputs = [\"b\", \"a\"]\n";
        let a = SRC.replace("\"src\"", "\"a\"");
        let b = SRC.replace("\"src\"", "\"b\"");
        let o = "[[nodes]]\nid = \"o\"\nkind = \"sink\"\ninputs = [\"u\"]\nsink = \"memory\"\n";
        let d = dag(&job(&format!("{a}{b}{u}{o}")));
        let dot = d.to_dot();
        assert!(dot.find("\"b\" -> \"u\"").unwrap() < dot.find("\"a\" -> \"u\"").unwrap());
    }
}
