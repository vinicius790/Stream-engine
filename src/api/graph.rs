//! Grafo lógico, encadeamento de operadores (operator chaining) e plano físico.

use std::any::Any;
use std::sync::Arc;

use super::error::{ApiError, Result};
use super::operators::Stateful;

/// Valor com tipo apagado que trafega entre operadores.
pub type Value = Box<dyn Any + Send>;
/// Função de hash da chave para particionamento.
pub type HashFn = Arc<dyn Fn(&Value) -> Result<u64> + Send + Sync>;
/// Função de mapeamento.
pub type MapFn = Arc<dyn Fn(Value) -> Result<Value> + Send + Sync>;
/// Predicado de filtro.
pub type FilterFn = Arc<dyn Fn(&Value) -> Result<bool> + Send + Sync>;
/// Função flat_map.
pub type FlatMapFn = Arc<dyn Fn(Value) -> Result<Vec<Value>> + Send + Sync>;
/// Consumidor terminal.
pub type SinkFn = Arc<dyn Fn(Value) -> Result<()> + Send + Sync>;
/// Fábrica de operadores com estado (recebe o limite de entradas).
pub type StatefulFactory = Arc<dyn Fn(usize) -> Result<Box<dyn Stateful>> + Send + Sync>;

/// Empacota um valor tipado.
pub fn boxed<T: Send + 'static>(t: T) -> Value {
    Box::new(t)
}

/// Desempacota um valor para o tipo esperado.
pub fn cast<T: 'static>(v: Value) -> Result<T> {
    v.downcast::<T>()
        .map(|b| *b)
        .map_err(|_| ApiError::TypeMismatch(std::any::type_name::<T>()))
}

/// Empresta um valor como o tipo esperado.
pub fn cast_ref<T: 'static>(v: &Value) -> Result<&T> {
    v.downcast_ref::<T>()
        .ok_or(ApiError::TypeMismatch(std::any::type_name::<T>()))
}

/// Operador sem estado, encadeável na mesma tarefa.
#[derive(Clone)]
pub enum ChainOp {
    /// Um-para-um.
    Map(MapFn),
    /// Filtro.
    Filter(FilterFn),
    /// Um-para-muitos.
    FlatMap(FlatMapFn),
    /// Consumidor terminal.
    Sink(SinkFn),
}

/// Tipo lógico de um nó.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeKind {
    /// Fonte.
    Source,
    /// Map.
    Map,
    /// Filter.
    Filter,
    /// Flat map.
    FlatMap,
    /// Particionamento por chave.
    KeyBy,
    /// Reduce por chave.
    Reduce,
    /// Janela tumbling.
    Window,
    /// União de streams.
    Union,
    /// Sink.
    Sink,
}

impl NodeKind {
    /// Nome curto do tipo.
    pub fn label(self) -> &'static str {
        match self {
            NodeKind::Source => "source",
            NodeKind::Map => "map",
            NodeKind::Filter => "filter",
            NodeKind::FlatMap => "flat_map",
            NodeKind::KeyBy => "key_by",
            NodeKind::Reduce => "reduce",
            NodeKind::Window => "window",
            NodeKind::Union => "union",
            NodeKind::Sink => "sink",
        }
    }

    fn chainable(self) -> bool {
        matches!(
            self,
            NodeKind::Map | NodeKind::Filter | NodeKind::FlatMap | NodeKind::KeyBy | NodeKind::Sink
        )
    }
}

/// Carga executável de um nó.
pub enum NodeOp {
    /// Itens da fonte com timestamp.
    Source(Vec<(i64, Value)>),
    /// Operador sem estado.
    Chain(ChainOp),
    /// key_by: conversão para `(K, T)` e hash da chave.
    KeyBy(MapFn, HashFn),
    /// Operador com estado.
    Stateful(StatefulFactory),
    /// União (passagem direta).
    Union,
}

/// Nó do grafo lógico.
pub struct Node {
    /// Identificador (índice).
    pub id: usize,
    /// Nome para exibição.
    pub name: String,
    /// Tipo do nó.
    pub kind: NodeKind,
    /// Paralelismo.
    pub parallelism: usize,
    /// Ids dos nós de entrada.
    pub inputs: Vec<usize>,
    /// Carga executável.
    pub op: NodeOp,
}

/// Cabeça de uma tarefa física.
pub enum Head {
    /// Fonte com itens.
    Source(Vec<(i64, Value)>),
    /// Operador com estado.
    Stateful(StatefulFactory),
    /// Passagem direta (união ou início de cadeia sem estado).
    Pass,
}

/// Tarefa física: cabeça + cadeia de operadores sem estado.
pub struct Task {
    /// Nomes dos nós encadeados.
    pub name: String,
    /// Paralelismo.
    pub parallelism: usize,
    /// Cabeça.
    pub head: Head,
    /// Operadores encadeados.
    pub chain: Vec<ChainOp>,
    /// Índices das tarefas de entrada.
    pub inputs: Vec<usize>,
    /// Hash da chave se a cauda é um `key_by` (aresta de saída particionada).
    pub hash: Option<HashFn>,
}

/// Grafo lógico de operadores (uma árvore: cada nó tem no máximo um consumidor).
#[derive(Default)]
pub struct LogicalGraph {
    nodes: Vec<Node>,
}

impl LogicalGraph {
    /// Adiciona um nó e devolve seu id.
    pub fn add(
        &mut self,
        kind: NodeKind,
        name: &str,
        parallelism: usize,
        inputs: Vec<usize>,
        op: NodeOp,
    ) -> usize {
        let id = self.nodes.len();
        self.nodes.push(Node {
            id,
            name: name.to_string(),
            kind,
            parallelism,
            inputs,
            op,
        });
        id
    }

    /// Número de nós.
    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    /// Verdadeiro se não há nós.
    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    /// Paralelismo de um nó (1 se inexistente).
    pub fn parallelism(&self, id: usize) -> usize {
        self.nodes.get(id).map_or(1, |n| n.parallelism)
    }

    /// Define o paralelismo de um nó.
    pub fn set_parallelism(&mut self, id: usize, p: usize) {
        if let Some(n) = self.nodes.get_mut(id) {
            n.parallelism = p;
        }
    }

    /// Renomeia um nó.
    pub fn set_name(&mut self, id: usize, name: &str) {
        if let Some(n) = self.nodes.get_mut(id) {
            n.name = name.to_string();
        }
    }

    fn validate(&self) -> Result<()> {
        if self.nodes.is_empty() {
            return Err(ApiError::EmptyGraph);
        }
        let mut consumers = vec![0usize; self.nodes.len()];
        for n in &self.nodes {
            if n.parallelism == 0 {
                return Err(ApiError::InvalidParallelism(n.name.clone()));
            }
            for &i in &n.inputs {
                if i >= n.id {
                    return Err(ApiError::InvalidGraph(format!(
                        "entrada {i} inválida em `{}`",
                        n.name
                    )));
                }
                consumers[i] += 1;
            }
            let ok = match n.kind {
                NodeKind::Source => n.inputs.is_empty(),
                NodeKind::Union => n.inputs.len() >= 2,
                _ => n.inputs.len() == 1,
            };
            if !ok {
                return Err(ApiError::InvalidGraph(format!(
                    "aridade inválida em `{}`",
                    n.name
                )));
            }
        }
        for n in &self.nodes {
            let c = consumers[n.id];
            if c > 1 {
                return Err(ApiError::InvalidGraph(format!(
                    "fan-out não suportado em `{}`",
                    n.name
                )));
            }
            if c == 0 && n.kind != NodeKind::Sink {
                return Err(ApiError::DanglingNode(n.name.clone()));
            }
        }
        Ok(())
    }

    /// Agrupa nós em tarefas (operator chaining). Cada grupo lista ids de nós em ordem.
    pub fn groups(&self) -> Result<Vec<Vec<usize>>> {
        self.validate()?;
        let mut groups: Vec<Vec<usize>> = Vec::new();
        let mut group_of = vec![0usize; self.nodes.len()];
        for n in &self.nodes {
            let chained = n.kind.chainable()
                && n.inputs.len() == 1
                && self.nodes.get(n.inputs[0]).is_some_and(|p| {
                    p.parallelism == n.parallelism
                        && p.kind != NodeKind::KeyBy
                        && p.kind != NodeKind::Sink
                });
            if chained {
                let g = group_of[n.inputs[0]];
                group_of[n.id] = g;
                groups[g].push(n.id);
            } else {
                group_of[n.id] = groups.len();
                groups.push(vec![n.id]);
            }
        }
        Ok(groups)
    }

    /// Descrição textual do plano encadeado, uma linha por tarefa.
    pub fn describe(&self) -> Result<Vec<String>> {
        let groups = self.groups()?;
        Ok(groups
            .iter()
            .enumerate()
            .map(|(g, ids)| {
                let names: Vec<&str> = ids.iter().map(|&i| self.nodes[i].name.as_str()).collect();
                format!(
                    "T{g} (p={}): {}",
                    self.nodes[ids[0]].parallelism,
                    names.join(" -> ")
                )
            })
            .collect())
    }

    /// Consome o grafo e produz as tarefas físicas, já encadeadas.
    pub fn into_plan(self) -> Result<Vec<Task>> {
        let groups = self.groups()?;
        let mut group_of = vec![0usize; self.nodes.len()];
        for (g, ids) in groups.iter().enumerate() {
            for &i in ids {
                group_of[i] = g;
            }
        }
        let mut slots: Vec<Option<Node>> = self.nodes.into_iter().map(Some).collect();
        let mut tasks = Vec::with_capacity(groups.len());
        for ids in &groups {
            let mut head = Head::Pass;
            let mut chain = Vec::new();
            let mut inputs = Vec::new();
            let mut hash = None;
            let mut names = Vec::new();
            let mut parallelism = 1;
            for (pos, &id) in ids.iter().enumerate() {
                let node = slots[id]
                    .take()
                    .ok_or_else(|| ApiError::InvalidGraph("nó consumido duas vezes".into()))?;
                names.push(node.name.clone());
                if pos == 0 {
                    parallelism = node.parallelism;
                    inputs = node.inputs.iter().map(|&i| group_of[i]).collect();
                }
                hash = None;
                match node.op {
                    NodeOp::Source(items) => head = Head::Source(items),
                    NodeOp::Chain(op) => chain.push(op),
                    NodeOp::KeyBy(f, h) => {
                        chain.push(ChainOp::Map(f));
                        hash = Some(h);
                    }
                    NodeOp::Stateful(fac) => head = Head::Stateful(fac),
                    NodeOp::Union => {}
                }
            }
            tasks.push(Task {
                name: names.join("->"),
                parallelism,
                head,
                chain,
                inputs,
                hash,
            });
        }
        Ok(tasks)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ident() -> ChainOp {
        ChainOp::Map(Arc::new(|v: Value| -> Result<Value> { Ok(v) }))
    }

    fn src(g: &mut LogicalGraph, p: usize) -> usize {
        g.add(
            NodeKind::Source,
            "source",
            p,
            vec![],
            NodeOp::Source(vec![]),
        )
    }

    #[test]
    fn grafo_vazio_e_paralelismo_zero() {
        assert_eq!(
            LogicalGraph::default().groups().err(),
            Some(ApiError::EmptyGraph)
        );
        let mut g = LogicalGraph::default();
        let s = src(&mut g, 0);
        g.add(NodeKind::Sink, "sink", 0, vec![s], NodeOp::Chain(ident()));
        assert!(matches!(g.groups(), Err(ApiError::InvalidParallelism(_))));
    }

    #[test]
    fn encadeia_stateless_na_mesma_tarefa() {
        let mut g = LogicalGraph::default();
        let s = src(&mut g, 1);
        let m = g.add(NodeKind::Map, "map", 1, vec![s], NodeOp::Chain(ident()));
        let k = g.add(NodeKind::Sink, "sink", 1, vec![m], NodeOp::Chain(ident()));
        assert_eq!(g.groups().unwrap(), vec![vec![s, m, k]]);
        assert_eq!(
            g.describe().unwrap(),
            vec!["T0 (p=1): source -> map -> sink"]
        );
    }

    #[test]
    fn paralelismo_diferente_quebra_cadeia() {
        let mut g = LogicalGraph::default();
        let s = src(&mut g, 1);
        let m = g.add(NodeKind::Map, "map", 2, vec![s], NodeOp::Chain(ident()));
        g.add(NodeKind::Sink, "sink", 2, vec![m], NodeOp::Chain(ident()));
        assert_eq!(g.groups().unwrap().len(), 2);
    }

    #[test]
    fn nao_encadeia_apos_key_by_nem_union() {
        let mut g = LogicalGraph::default();
        let s = src(&mut g, 1);
        let h: HashFn = Arc::new(|_v: &Value| -> Result<u64> { Ok(0) });
        let f: MapFn = Arc::new(|v: Value| -> Result<Value> { Ok(v) });
        let k = g.add(NodeKind::KeyBy, "key_by", 1, vec![s], NodeOp::KeyBy(f, h));
        let m = g.add(NodeKind::Map, "map", 1, vec![k], NodeOp::Chain(ident()));
        g.add(NodeKind::Sink, "sink", 1, vec![m], NodeOp::Chain(ident()));
        assert_eq!(g.groups().unwrap(), vec![vec![0, 1], vec![2, 3]]);
    }

    #[test]
    fn rejeita_fan_out_e_nos_pendentes() {
        let mut g = LogicalGraph::default();
        let s = src(&mut g, 1);
        g.add(NodeKind::Sink, "a", 1, vec![s], NodeOp::Chain(ident()));
        g.add(NodeKind::Sink, "b", 1, vec![s], NodeOp::Chain(ident()));
        assert!(matches!(g.groups(), Err(ApiError::InvalidGraph(_))));
        let mut g = LogicalGraph::default();
        src(&mut g, 1);
        assert!(matches!(g.groups(), Err(ApiError::DanglingNode(_))));
    }

    #[test]
    fn plano_tem_entradas_e_hash() {
        let mut g = LogicalGraph::default();
        let s = src(&mut g, 1);
        let h: HashFn = Arc::new(|_v: &Value| -> Result<u64> { Ok(7) });
        let f: MapFn = Arc::new(|v: Value| -> Result<Value> { Ok(v) });
        let k = g.add(NodeKind::KeyBy, "key_by", 1, vec![s], NodeOp::KeyBy(f, h));
        g.add(NodeKind::Sink, "sink", 1, vec![k], NodeOp::Chain(ident()));
        let tasks = g.into_plan().unwrap();
        assert_eq!(tasks.len(), 2);
        assert!(tasks[0].hash.is_some());
        assert_eq!(tasks[1].inputs, vec![0]);
        assert!(matches!(tasks[0].head, Head::Source(_)));
        assert!(matches!(tasks[1].head, Head::Pass));
    }

    #[test]
    fn cast_funciona_e_falha() {
        assert_eq!(cast::<i32>(boxed(5i32)).unwrap(), 5);
        assert!(matches!(
            cast::<u8>(boxed(5i32)),
            Err(ApiError::TypeMismatch(_))
        ));
        let v = boxed("x");
        assert_eq!(*cast_ref::<&str>(&v).unwrap(), "x");
        assert!(cast_ref::<i32>(&v).is_err());
        assert_eq!(NodeKind::Window.label(), "window");
    }
}
