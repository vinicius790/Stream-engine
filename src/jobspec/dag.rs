//! Validação de um [`JobSpec`] e construção do DAG executável.
//!
//! Todas as falhas apontam o campo exato (`nodes[i].campo`). A ordem
//! topológica usa o algoritmo de Kahn com desempate pelo índice de
//! declaração, o que a torna totalmente determinística.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};

use serde_json::Value;

use super::error::{JobError, Result};
use super::spec::{AggKind, CmpOp, JobSpec, NodeKind, NodeSpec, SinkKind, SourceKind, WindowKind};

/// Tamanho máximo de um id de nó.
pub const MAX_ID_LEN: usize = 64;
/// Maior tamanho/passo de janela aceito (ms).
const MAX_WINDOW_MS: u64 = (i64::MAX / 4) as u64;

/// Limites aplicados na validação.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Limits {
    /// Número máximo de nós.
    pub max_nodes: usize,
    /// Número máximo de entradas de um `union`.
    pub max_inputs: usize,
    /// Máximo de janelas simultâneas por registro (`ceil(size/slide)`).
    pub max_window_fanout: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Limits {
            max_nodes: 256,
            max_inputs: 16,
            max_window_fanout: 1024,
        }
    }
}

/// Operador validado de um nó.
#[derive(Debug, Clone, PartialEq)]
pub enum Op {
    /// Fonte de registros.
    Source {
        /// Origem.
        kind: SourceKind,
        /// Caminho (fonte `file`).
        path: Option<String>,
        /// Registros embutidos (fonte `memory`).
        records: Vec<Value>,
        /// Campo de tempo de evento.
        time_field: String,
    },
    /// Projeção de campos.
    Map {
        /// Campos mantidos.
        fields: Vec<String>,
    },
    /// Filtro.
    Filter {
        /// Campo testado.
        field: String,
        /// Comparação.
        cmp: CmpOp,
        /// Valor de referência.
        value: Value,
    },
    /// Atribuição de chave.
    KeyBy {
        /// Campo que fornece a chave.
        field: String,
    },
    /// Janela com agregação.
    Window {
        /// Tipo de janela.
        kind: WindowKind,
        /// Tamanho em ms (> 0).
        size: i64,
        /// Passo em ms (igual a `size` em janelas tumbling).
        slide: i64,
        /// Agregação.
        agg: AggKind,
        /// Campo agregado (ignorado por `count`).
        field: Option<String>,
    },
    /// União de fluxos.
    Union,
    /// Destino.
    Sink {
        /// Tipo de sink.
        kind: SinkKind,
        /// Caminho (sink `file`).
        path: Option<String>,
    },
}

impl Op {
    /// Nome do tipo do operador.
    pub fn kind_name(&self) -> &'static str {
        match self {
            Op::Source { .. } => NodeKind::Source.as_str(),
            Op::Map { .. } => NodeKind::Map.as_str(),
            Op::Filter { .. } => NodeKind::Filter.as_str(),
            Op::KeyBy { .. } => NodeKind::KeyBy.as_str(),
            Op::Window { .. } => NodeKind::Window.as_str(),
            Op::Union => NodeKind::Union.as_str(),
            Op::Sink { .. } => NodeKind::Sink.as_str(),
        }
    }
}

/// Nó validado; `inputs` são índices em [`Dag::nodes`].
#[derive(Debug, Clone, PartialEq)]
pub struct Node {
    /// Id declarado.
    pub id: String,
    /// Operador.
    pub op: Op,
    /// Índices dos nós de entrada, na ordem declarada.
    pub inputs: Vec<usize>,
}

/// Passo do plano de execução.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanStep {
    /// Posição no plano (0-based).
    pub position: usize,
    /// Id do nó.
    pub id: String,
    /// Tipo do operador.
    pub kind: &'static str,
    /// Ids das entradas.
    pub inputs: Vec<String>,
}

/// Grafo acíclico validado.
#[derive(Debug, Clone, PartialEq)]
pub struct Dag {
    /// Nome do job.
    pub name: String,
    /// Nós na ordem de declaração.
    pub nodes: Vec<Node>,
    /// Índices dos nós em ordem topológica.
    pub order: Vec<usize>,
}

fn req<T: Clone>(o: &Option<T>, i: usize, field: &str) -> Result<T> {
    o.clone().ok_or_else(|| {
        JobError::invalid(format!("nodes[{i}].{field}"), "campo obrigatório ausente")
    })
}

fn req_name(o: &Option<String>, i: usize, field: &str) -> Result<String> {
    let s = req(o, i, field)?;
    if s.trim().is_empty() {
        return Err(JobError::invalid(
            format!("nodes[{i}].{field}"),
            "não pode ser vazio",
        ));
    }
    Ok(s)
}

fn forbid<T>(o: &Option<T>, i: usize, field: &str, kind: &str) -> Result<()> {
    if o.is_some() {
        return Err(JobError::invalid(
            format!("nodes[{i}].{field}"),
            format!("campo não se aplica a nós '{kind}'"),
        ));
    }
    Ok(())
}

fn check_id(i: usize, id: &str) -> Result<()> {
    let path = format!("nodes[{i}].id");
    if id.is_empty() {
        return Err(JobError::invalid(path, "id vazio"));
    }
    if id.len() > MAX_ID_LEN {
        return Err(JobError::limit(
            path,
            format!("id com mais de {MAX_ID_LEN} caracteres"),
        ));
    }
    if !id
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-' || c == '.')
    {
        return Err(JobError::invalid(
            path,
            format!("id '{id}' contém caracteres inválidos (use [A-Za-z0-9_.-])"),
        ));
    }
    Ok(())
}

fn compile_op(i: usize, n: &NodeSpec, limits: &Limits) -> Result<Op> {
    match n.kind {
        NodeKind::Source => {
            let kind = req(&n.source, i, "source")?;
            let (path, records) = match kind {
                SourceKind::File => {
                    forbid(&n.records, i, "records", "source file")?;
                    (Some(req_name(&n.path, i, "path")?), Vec::new())
                }
                SourceKind::Memory => {
                    forbid(&n.path, i, "path", "source memory")?;
                    (None, n.records.clone().unwrap_or_default())
                }
            };
            let time_field = match &n.time_field {
                Some(t) if t.trim().is_empty() => {
                    return Err(JobError::invalid(
                        format!("nodes[{i}].time_field"),
                        "não pode ser vazio",
                    ))
                }
                Some(t) => t.clone(),
                None => "ts".to_string(),
            };
            Ok(Op::Source {
                kind,
                path,
                records,
                time_field,
            })
        }
        NodeKind::Map => {
            let fields = req(&n.fields, i, "fields")?;
            if fields.is_empty() {
                return Err(JobError::invalid(
                    format!("nodes[{i}].fields"),
                    "lista vazia",
                ));
            }
            if let Some(j) = fields.iter().position(|f| f.trim().is_empty()) {
                return Err(JobError::invalid(
                    format!("nodes[{i}].fields[{j}]"),
                    "nome de campo vazio",
                ));
            }
            Ok(Op::Map { fields })
        }
        NodeKind::Filter => {
            let field = req_name(&n.field, i, "field")?;
            let cmp = req(&n.op, i, "op")?;
            let value = req(&n.value, i, "value")?;
            let ordering = matches!(cmp, CmpOp::Lt | CmpOp::Le | CmpOp::Gt | CmpOp::Ge);
            if ordering && !(value.is_number() || value.is_string()) {
                return Err(JobError::invalid(
                    format!("nodes[{i}].value"),
                    "comparações de ordem exigem número ou texto",
                ));
            }
            Ok(Op::Filter { field, cmp, value })
        }
        NodeKind::KeyBy => Ok(Op::KeyBy {
            field: req_name(&n.field, i, "field")?,
        }),
        NodeKind::Window => {
            let kind = req(&n.window, i, "window")?;
            let size = req(&n.size, i, "size")?;
            if size == 0 || size > MAX_WINDOW_MS {
                return Err(JobError::invalid(
                    format!("nodes[{i}].size"),
                    format!("deve estar entre 1 e {MAX_WINDOW_MS}"),
                ));
            }
            let slide = match kind {
                WindowKind::Tumbling => {
                    if n.slide.is_some() {
                        return Err(JobError::invalid(
                            format!("nodes[{i}].slide"),
                            "janela tumbling não aceita slide",
                        ));
                    }
                    size
                }
                WindowKind::Sliding => {
                    let s = req(&n.slide, i, "slide")?;
                    if s == 0 || s > size {
                        return Err(JobError::invalid(
                            format!("nodes[{i}].slide"),
                            "deve estar entre 1 e size",
                        ));
                    }
                    let fanout = size.div_ceil(s);
                    if fanout > limits.max_window_fanout as u64 {
                        return Err(JobError::limit(
                            format!("nodes[{i}].slide"),
                            format!(
                                "{fanout} janelas por registro excedem o máximo de {}",
                                limits.max_window_fanout
                            ),
                        ));
                    }
                    s
                }
            };
            let agg = req(&n.agg, i, "agg")?;
            let field = if agg == AggKind::Count {
                None
            } else {
                Some(req_name(&n.field, i, "field")?)
            };
            Ok(Op::Window {
                kind,
                size: size as i64,
                slide: slide as i64,
                agg,
                field,
            })
        }
        NodeKind::Union => Ok(Op::Union),
        NodeKind::Sink => {
            let kind = req(&n.sink, i, "sink")?;
            let path = match kind {
                SinkKind::File => Some(req_name(&n.path, i, "path")?),
                SinkKind::Memory => {
                    forbid(&n.path, i, "path", "sink memory")?;
                    None
                }
            };
            Ok(Op::Sink { kind, path })
        }
    }
}

impl Dag {
    /// Lê TOML e valida em um passo.
    pub fn from_toml(text: &str, limits: &Limits) -> Result<Dag> {
        Dag::build(&JobSpec::from_toml(text)?, limits)
    }

    /// Valida a especificação e constrói o DAG com sua ordem topológica.
    pub fn build(spec: &JobSpec, limits: &Limits) -> Result<Dag> {
        let n = spec.nodes.len();
        if n == 0 {
            return Err(JobError::invalid("nodes", "o job não tem nós"));
        }
        if n > limits.max_nodes {
            return Err(JobError::limit(
                "nodes",
                format!("{n} nós excedem o máximo de {}", limits.max_nodes),
            ));
        }
        // Ids únicos.
        let mut ids: HashMap<&str, usize> = HashMap::with_capacity(n);
        for (i, ns) in spec.nodes.iter().enumerate() {
            check_id(i, &ns.id)?;
            if let Some(first) = ids.insert(ns.id.as_str(), i) {
                return Err(JobError::invalid(
                    format!("nodes[{i}].id"),
                    format!(
                        "id '{}' duplicado (primeira ocorrência em nodes[{first}])",
                        ns.id
                    ),
                ));
            }
        }
        // Operadores, aridade e resolução das entradas.
        let mut nodes = Vec::with_capacity(n);
        for (i, ns) in spec.nodes.iter().enumerate() {
            let op = compile_op(i, ns, limits)?;
            let (min, max) = match ns.kind {
                NodeKind::Source => (0, 0),
                NodeKind::Union => (2, limits.max_inputs),
                _ => (1, 1),
            };
            let got = ns.inputs.len();
            if got < min || got > max {
                return Err(JobError::invalid(
                    format!("nodes[{i}].inputs"),
                    format!(
                        "aridade inválida para '{}': esperado entre {min} e {max} entrada(s), recebeu {got}",
                        ns.kind.as_str()
                    ),
                ));
            }
            let mut inputs = Vec::with_capacity(got);
            for (j, name) in ns.inputs.iter().enumerate() {
                let Some(&k) = ids.get(name.as_str()) else {
                    return Err(JobError::invalid(
                        format!("nodes[{i}].inputs[{j}]"),
                        format!("nó desconhecido '{name}'"),
                    ));
                };
                if spec.nodes[k].kind == NodeKind::Sink {
                    return Err(JobError::invalid(
                        format!("nodes[{i}].inputs[{j}]"),
                        format!("o sink '{name}' não pode ser usado como entrada"),
                    ));
                }
                inputs.push(k);
            }
            nodes.push(Node {
                id: ns.id.clone(),
                op,
                inputs,
            });
        }
        let order = topo_order(&nodes)?;
        check_keys(&nodes, &order)?;
        // Ao menos uma fonte e um sink; sem nós sem consumidor.
        if !nodes.iter().any(|x| matches!(x.op, Op::Source { .. })) {
            return Err(JobError::invalid(
                "nodes",
                "o job precisa de ao menos uma fonte",
            ));
        }
        if !nodes.iter().any(|x| matches!(x.op, Op::Sink { .. })) {
            return Err(JobError::invalid(
                "nodes",
                "o job precisa de ao menos um sink",
            ));
        }
        let mut consumed = vec![false; n];
        for node in &nodes {
            for &k in &node.inputs {
                consumed[k] = true;
            }
        }
        for (i, node) in nodes.iter().enumerate() {
            if !consumed[i] && !matches!(node.op, Op::Sink { .. }) {
                return Err(JobError::invalid(
                    format!("nodes[{i}]"),
                    format!("o nó '{}' não tem consumidores", node.id),
                ));
            }
        }
        Ok(Dag {
            name: spec.name.clone(),
            nodes,
            order,
        })
    }

    /// Plano de execução em ordem topológica.
    pub fn plan(&self) -> Vec<PlanStep> {
        self.order
            .iter()
            .enumerate()
            .map(|(position, &i)| {
                let node = &self.nodes[i];
                PlanStep {
                    position,
                    id: node.id.clone(),
                    kind: node.op.kind_name(),
                    inputs: node
                        .inputs
                        .iter()
                        .map(|&k| self.nodes[k].id.clone())
                        .collect(),
                }
            })
            .collect()
    }
}

/// Kahn com desempate pelo menor índice de declaração.
fn topo_order(nodes: &[Node]) -> Result<Vec<usize>> {
    let n = nodes.len();
    let mut indeg: Vec<usize> = nodes.iter().map(|x| x.inputs.len()).collect();
    let mut out: Vec<Vec<usize>> = vec![Vec::new(); n];
    for (i, node) in nodes.iter().enumerate() {
        for &k in &node.inputs {
            out[k].push(i);
        }
    }
    let mut ready: BinaryHeap<Reverse<usize>> = indeg
        .iter()
        .enumerate()
        .filter(|(_, &d)| d == 0)
        .map(|(i, _)| Reverse(i))
        .collect();
    let mut order = Vec::with_capacity(n);
    while let Some(Reverse(i)) = ready.pop() {
        order.push(i);
        for &d in &out[i] {
            indeg[d] -= 1;
            if indeg[d] == 0 {
                ready.push(Reverse(d));
            }
        }
    }
    if order.len() < n {
        let mut done = vec![false; n];
        for &i in &order {
            done[i] = true;
        }
        let rest: Vec<usize> = (0..n).filter(|&i| !done[i]).collect();
        let names: Vec<&str> = rest.iter().map(|&i| nodes[i].id.as_str()).collect();
        return Err(JobError::invalid(
            format!("nodes[{}]", rest[0]),
            format!("ciclo detectado entre os nós: {}", names.join(", ")),
        ));
    }
    Ok(order)
}

/// Garante que toda janela tenha um `key_by` a montante.
fn check_keys(nodes: &[Node], order: &[usize]) -> Result<()> {
    let mut keyed: Vec<Option<String>> = vec![None; nodes.len()];
    for &i in order {
        let node = &nodes[i];
        let k = match &node.op {
            Op::Source { .. } => None,
            Op::KeyBy { field } => Some(field.clone()),
            Op::Window { .. } => {
                let up = node.inputs[0];
                if keyed[up].is_none() {
                    return Err(JobError::invalid(
                        format!("nodes[{i}].inputs[0]"),
                        format!(
                            "a janela '{}' exige um key_by a montante; '{}' não é chaveado",
                            node.id, nodes[up].id
                        ),
                    ));
                }
                keyed[up].clone()
            }
            Op::Union => {
                let first = keyed[node.inputs[0]].clone();
                if node.inputs.iter().all(|&k| keyed[k] == first) {
                    first
                } else {
                    None
                }
            }
            Op::Map { .. } | Op::Filter { .. } | Op::Sink { .. } => keyed[node.inputs[0]].clone(),
        };
        keyed[i] = k;
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// Constrói um TOML a partir de blocos `[[nodes]]` já escritos.
    pub(crate) fn job(nodes: &str) -> String {
        format!("name = \"t\"\n{nodes}")
    }

    pub(crate) const SRC: &str =
        "[[nodes]]\nid = \"src\"\nkind = \"source\"\nsource = \"memory\"\nrecords = [{ts = 1, u = \"a\", v = 1}]\n";
    pub(crate) const KEY: &str =
        "[[nodes]]\nid = \"k\"\nkind = \"key_by\"\ninputs = [\"src\"]\nfield = \"u\"\n";
    pub(crate) const WIN: &str = "[[nodes]]\nid = \"w\"\nkind = \"window\"\ninputs = [\"k\"]\nwindow = \"tumbling\"\nsize = 10\nagg = \"count\"\n";
    pub(crate) const SNK: &str =
        "[[nodes]]\nid = \"out\"\nkind = \"sink\"\ninputs = [\"w\"]\nsink = \"memory\"\n";

    fn build(t: &str) -> Result<Dag> {
        Dag::from_toml(t, &Limits::default())
    }

    fn path_of(r: Result<Dag>) -> String {
        match r {
            Err(JobError::Invalid { path, .. }) | Err(JobError::Limit { path, .. }) => path,
            other => panic!("esperava erro de validação, veio {other:?}"),
        }
    }

    #[test]
    fn job_valido_gera_plano() {
        let dag = build(&job(&format!("{SRC}{KEY}{WIN}{SNK}"))).unwrap();
        let plano = dag.plan();
        let ids: Vec<&str> = plano.iter().map(|p| p.id.as_str()).collect();
        assert_eq!(ids, ["src", "k", "w", "out"]);
        assert_eq!(plano[2].kind, "window");
        assert_eq!(plano[2].inputs, ["k"]);
        assert_eq!(plano[3].position, 3);
    }

    #[test]
    fn ordem_topologica_independe_da_declaracao() {
        // sink e janela declarados antes das dependências
        let dag = build(&job(&format!("{SNK}{WIN}{KEY}{SRC}"))).unwrap();
        let ids: Vec<String> = dag.plan().into_iter().map(|p| p.id).collect();
        assert_eq!(ids, ["src", "k", "w", "out"]);
    }

    #[test]
    fn id_duplicado() {
        let t = job(&format!("{SRC}{SRC}"));
        assert_eq!(path_of(build(&t)), "nodes[1].id");
    }

    #[test]
    fn id_invalido_e_longo() {
        let t = job(&SRC.replace("\"src\"", "\"a b\""));
        assert_eq!(path_of(build(&t)), "nodes[0].id");
        let t = job(&SRC.replace("\"src\"", &format!("\"{}\"", "x".repeat(65))));
        assert!(matches!(build(&t), Err(JobError::Limit { .. })));
        let t = job(&SRC.replace("\"src\"", "\"\""));
        assert_eq!(path_of(build(&t)), "nodes[0].id");
    }

    #[test]
    fn no_desconhecido() {
        let t = job(&format!(
            "{SRC}{}{WIN}{SNK}",
            KEY.replace("[\"src\"]", "[\"nada\"]")
        ));
        assert_eq!(path_of(build(&t)), "nodes[1].inputs[0]");
    }

    #[test]
    fn ciclo_detectado() {
        let a = "[[nodes]]\nid = \"a\"\nkind = \"filter\"\ninputs = [\"b\"]\nfield = \"x\"\nop = \"eq\"\nvalue = 1\n";
        let b = "[[nodes]]\nid = \"b\"\nkind = \"filter\"\ninputs = [\"a\"]\nfield = \"x\"\nop = \"eq\"\nvalue = 1\n";
        let err = build(&job(&format!("{SRC}{a}{b}"))).unwrap_err();
        match err {
            JobError::Invalid { path, message } => {
                assert_eq!(path, "nodes[1]");
                assert!(message.contains("ciclo") && message.contains("a, b"));
            }
            e => panic!("{e:?}"),
        }
    }

    #[test]
    fn auto_laco_e_ciclo() {
        let a = "[[nodes]]\nid = \"a\"\nkind = \"filter\"\ninputs = [\"a\"]\nfield = \"x\"\nop = \"eq\"\nvalue = 1\n";
        let err = build(&job(&format!("{SRC}{a}"))).unwrap_err();
        assert!(err.to_string().contains("ciclo"));
    }

    #[test]
    fn aridade() {
        // fonte com entrada
        let t = job(&SRC.replace("records", "inputs = [\"src\"]\nrecords"));
        assert_eq!(path_of(build(&t)), "nodes[0].inputs");
        // union com uma entrada
        let u = "[[nodes]]\nid = \"u\"\nkind = \"union\"\ninputs = [\"src\"]\n";
        assert_eq!(
            path_of(build(&job(&format!("{SRC}{u}")))),
            "nodes[1].inputs"
        );
        // map sem entrada
        let m = "[[nodes]]\nid = \"m\"\nkind = \"map\"\nfields = [\"a\"]\n";
        assert_eq!(
            path_of(build(&job(&format!("{SRC}{m}")))),
            "nodes[1].inputs"
        );
        // union acima do limite
        let u = "[[nodes]]\nid = \"u\"\nkind = \"union\"\ninputs = [\"src\", \"src\", \"src\"]\n";
        let lim = Limits {
            max_inputs: 2,
            ..Limits::default()
        };
        assert!(Dag::from_toml(&job(&format!("{SRC}{u}")), &lim).is_err());
    }

    #[test]
    fn janela_sem_chave() {
        let w = WIN.replace("[\"k\"]", "[\"src\"]");
        let t = job(&format!("{SRC}{w}{SNK}"));
        assert_eq!(path_of(build(&t)), "nodes[1].inputs[0]");
    }

    #[test]
    fn chave_atravessa_filter_e_map_mas_nao_union_misto() {
        let f = "[[nodes]]\nid = \"f\"\nkind = \"filter\"\ninputs = [\"k\"]\nfield = \"v\"\nop = \"gt\"\nvalue = 0\n";
        let w = WIN.replace("[\"k\"]", "[\"f\"]");
        assert!(build(&job(&format!("{SRC}{KEY}{f}{w}{SNK}"))).is_ok());
        // union de chaveado com não chaveado perde a chave
        let u = "[[nodes]]\nid = \"u\"\nkind = \"union\"\ninputs = [\"k\", \"src\"]\n";
        let w = WIN.replace("[\"k\"]", "[\"u\"]");
        let t = job(&format!("{SRC}{KEY}{u}{w}{SNK}"));
        assert_eq!(path_of(build(&t)), "nodes[3].inputs[0]");
    }

    #[test]
    fn campos_obrigatorios_e_invalidos() {
        let cases: Vec<(String, &str)> = vec![
            (SRC.replace("source = \"memory\"\n", ""), "nodes[0].source"),
            (
                SRC.replace("source = \"memory\"", "source = \"file\"")
                    .replace("records", "path = \"a\"\nrecords"),
                "nodes[0].records",
            ),
            (SRC.replace("records", "path = \"x\"\nrecords"), "nodes[0].path"),
            (SRC.replace("records", "time_field = \"\"\nrecords"), "nodes[0].time_field"),
            (WIN.replace("size = 10", "size = 0"), "nodes[0].size"),
            (WIN.replace("size = 10\n", ""), "nodes[0].size"),
            (WIN.replace("size = 10", "size = 10\nslide = 5"), "nodes[0].slide"),
            (WIN.replace("count", "sum"), "nodes[0].field"),
            (WIN.replace("agg = \"count\"\n", ""), "nodes[0].agg"),
            (
                WIN.replace("tumbling", "sliding"),
                "nodes[0].slide",
            ),
            (
                WIN.replace("tumbling", "sliding")
                    .replace("size = 10", "size = 10\nslide = 11"),
                "nodes[0].slide",
            ),
            (KEY.replace("field = \"u\"\n", ""), "nodes[0].field"),
            (SNK.replace("sink = \"memory\"", "sink = \"file\""), "nodes[0].path"),
            (SNK.replace("sink = \"memory\"", "sink = \"memory\"\npath = \"p\""), "nodes[0].path"),
            (
                "[[nodes]]\nid = \"m\"\nkind = \"map\"\ninputs = [\"x\"]\nfields = []\n".into(),
                "nodes[0].fields",
            ),
            (
                "[[nodes]]\nid = \"m\"\nkind = \"map\"\ninputs = [\"x\"]\nfields = [\"a\", \" \"]\n"
                    .into(),
                "nodes[0].fields[1]",
            ),
            (
                "[[nodes]]\nid = \"f\"\nkind = \"filter\"\ninputs = [\"x\"]\nfield = \"a\"\nop = \"lt\"\nvalue = true\n"
                    .into(),
                "nodes[0].value",
            ),
            (
                "[[nodes]]\nid = \"f\"\nkind = \"filter\"\ninputs = [\"x\"]\nfield = \"a\"\nvalue = 1\n"
                    .into(),
                "nodes[0].op",
            ),
        ];
        for (block, want) in cases {
            assert_eq!(path_of(build(&job(&block))), want, "bloco:\n{block}");
        }
    }

    #[test]
    fn limite_de_nos_e_fanout() {
        let lim = Limits {
            max_nodes: 3,
            ..Limits::default()
        };
        let t = job(&format!("{SRC}{KEY}{WIN}{SNK}"));
        assert!(matches!(
            Dag::from_toml(&t, &lim),
            Err(JobError::Limit { .. })
        ));
        let w = WIN
            .replace("tumbling", "sliding")
            .replace("size = 10", "size = 10000\nslide = 1");
        let t = job(&format!("{SRC}{KEY}{w}{SNK}"));
        assert!(matches!(build(&t), Err(JobError::Limit { .. })));
    }

    #[test]
    fn estrutura_global() {
        assert_eq!(path_of(build("name = \"x\"\n")), "nodes");
        // sem sink
        assert_eq!(path_of(build(&job(SRC))), "nodes");
        // sem fonte (mas o nó desconhecido aparece antes) -> só sink consumindo sink é inválido
        let t = job(&format!("{SRC}{KEY}{WIN}{SNK}"));
        assert!(build(&t).is_ok());
        // nó sem consumidor
        let extra =
            "[[nodes]]\nid = \"solto\"\nkind = \"map\"\ninputs = [\"src\"]\nfields = [\"u\"]\n";
        assert_eq!(
            path_of(build(&job(&format!("{SRC}{KEY}{WIN}{SNK}{extra}")))),
            "nodes[4]"
        );
        // sink como entrada
        let m = "[[nodes]]\nid = \"m\"\nkind = \"map\"\ninputs = [\"out\"]\nfields = [\"u\"]\n";
        assert_eq!(
            path_of(build(&job(&format!("{SRC}{KEY}{WIN}{SNK}{m}")))),
            "nodes[4].inputs[0]"
        );
    }

    #[test]
    fn erros_exibem_caminho_e_sao_comparaveis() {
        let e = JobError::invalid("nodes[1].id", "duplicado");
        assert_eq!(e.to_string(), "nodes[1].id: duplicado");
        assert!(JobError::limit("nodes", "x").to_string().contains("limite"));
        assert!(JobError::runtime("n", "x").to_string().contains("'n'"));
        let p = JobError::Parse("x".into());
        assert_eq!(p.clone(), p);
    }

    #[test]
    fn limits_default() {
        let l = Limits::default();
        assert_eq!(l.max_nodes, 256);
        assert_eq!(l.clone(), l);
    }
}
