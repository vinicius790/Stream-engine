//! API fluente tipada: `Environment`, `DataStream<T>`, `KeyedStream<K, T>`.

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::marker::PhantomData;
use std::sync::{Arc, Mutex};

use super::error::{ApiError, Result};
use super::graph::{
    boxed, cast, cast_ref, ChainOp, FilterFn, FlatMapFn, HashFn, LogicalGraph, MapFn, NodeKind,
    NodeOp, SinkFn, StatefulFactory, Value,
};
use super::operators::{AddFn, Additive, InitFn, ReduceOp, Stateful, WindowOp, Windowed};

/// Limite padrão de elementos retidos por um coletor.
pub const DEFAULT_COLLECT_LIMIT: usize = 10_000_000;

/// Ambiente de construção: dono do grafo lógico e do paralelismo padrão.
#[derive(Clone)]
pub struct Environment {
    graph: Arc<Mutex<LogicalGraph>>,
    parallelism: usize,
}

impl Default for Environment {
    fn default() -> Self {
        Self::new()
    }
}

impl Environment {
    /// Cria um ambiente com paralelismo padrão 1.
    pub fn new() -> Self {
        Self {
            graph: Arc::new(Mutex::new(LogicalGraph::default())),
            parallelism: 1,
        }
    }

    /// Define o paralelismo padrão das fontes criadas a seguir.
    pub fn with_parallelism(mut self, n: usize) -> Self {
        self.parallelism = n;
        self
    }

    /// Paralelismo padrão.
    pub fn default_parallelism(&self) -> usize {
        self.parallelism
    }

    pub(crate) fn with_graph<R>(&self, f: impl FnOnce(&mut LogicalGraph) -> R) -> R {
        let mut g = self.graph.lock().unwrap_or_else(|e| e.into_inner());
        f(&mut g)
    }

    /// Retira o grafo do ambiente (o ambiente fica vazio).
    pub fn take_graph(&self) -> LogicalGraph {
        self.with_graph(std::mem::take)
    }

    /// Descreve o plano encadeado sem executá-lo.
    pub fn explain(&self) -> Result<Vec<String>> {
        self.with_graph(|g| g.describe())
    }

    /// Fonte a partir de um vetor; o timestamp de evento é o índice do item.
    pub fn from_vec<T: Send + 'static>(&self, items: Vec<T>) -> DataStream<T> {
        let withts = items
            .into_iter()
            .enumerate()
            .map(|(i, t)| (i64::try_from(i).unwrap_or(i64::MAX), t))
            .collect();
        self.source(withts)
    }

    /// Fonte a partir de um vetor com extrator de timestamp de evento (ms).
    pub fn from_vec_with_ts<T, F>(&self, items: Vec<T>, ts: F) -> DataStream<T>
    where
        T: Send + 'static,
        F: Fn(&T) -> i64,
    {
        let withts = items.into_iter().map(|t| (ts(&t), t)).collect();
        self.source(withts)
    }

    fn source<T: Send + 'static>(&self, items: Vec<(i64, T)>) -> DataStream<T> {
        let values: Vec<(i64, Value)> = items.into_iter().map(|(ts, t)| (ts, boxed(t))).collect();
        let p = self.parallelism;
        let node = self.with_graph(|g| {
            g.add(
                NodeKind::Source,
                "source",
                p,
                Vec::new(),
                NodeOp::Source(values),
            )
        });
        DataStream {
            env: self.clone(),
            node,
            _t: PhantomData,
        }
    }
}

/// Coletor compartilhado preenchido por um sink `collect`.
pub struct CollectHandle<T> {
    inner: Arc<Mutex<Vec<T>>>,
}

impl<T> Clone for CollectHandle<T> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<T> CollectHandle<T> {
    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<T>> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Retira os elementos coletados.
    pub fn take(&self) -> Vec<T> {
        std::mem::take(&mut *self.lock())
    }

    /// Quantidade de elementos coletados.
    pub fn len(&self) -> usize {
        self.lock().len()
    }

    /// Verdadeiro se nada foi coletado.
    pub fn is_empty(&self) -> bool {
        self.lock().is_empty()
    }
}

/// Stream tipado de elementos `T`.
pub struct DataStream<T> {
    env: Environment,
    node: usize,
    _t: PhantomData<fn() -> T>,
}

impl<T: Send + 'static> DataStream<T> {
    fn derive<U>(&self, kind: NodeKind, name: &str, op: NodeOp) -> DataStream<U> {
        let node = self.env.with_graph(|g| {
            let p = g.parallelism(self.node);
            g.add(kind, name, p, vec![self.node], op)
        });
        DataStream {
            env: self.env.clone(),
            node,
            _t: PhantomData,
        }
    }

    /// Define o paralelismo do operador que produziu este stream.
    pub fn parallelism(self, n: usize) -> Self {
        self.env.with_graph(|g| g.set_parallelism(self.node, n));
        self
    }

    /// Renomeia o operador que produziu este stream.
    pub fn name(self, name: &str) -> Self {
        self.env.with_graph(|g| g.set_name(self.node, name));
        self
    }

    /// Transforma cada elemento.
    pub fn map<U, F>(self, f: F) -> DataStream<U>
    where
        U: Send + 'static,
        F: Fn(T) -> U + Send + Sync + 'static,
    {
        let op: MapFn = Arc::new(move |v: Value| -> Result<Value> { Ok(boxed(f(cast::<T>(v)?))) });
        self.derive(NodeKind::Map, "map", NodeOp::Chain(ChainOp::Map(op)))
    }

    /// Mantém os elementos que satisfazem o predicado.
    pub fn filter<F>(self, f: F) -> DataStream<T>
    where
        F: Fn(&T) -> bool + Send + Sync + 'static,
    {
        let op: FilterFn = Arc::new(move |v: &Value| -> Result<bool> { Ok(f(cast_ref::<T>(v)?)) });
        self.derive(
            NodeKind::Filter,
            "filter",
            NodeOp::Chain(ChainOp::Filter(op)),
        )
    }

    /// Expande cada elemento em zero ou mais elementos.
    pub fn flat_map<U, I, F>(self, f: F) -> DataStream<U>
    where
        U: Send + 'static,
        I: IntoIterator<Item = U>,
        F: Fn(T) -> I + Send + Sync + 'static,
    {
        let op: FlatMapFn = Arc::new(move |v: Value| -> Result<Vec<Value>> {
            Ok(f(cast::<T>(v)?).into_iter().map(boxed::<U>).collect())
        });
        self.derive(
            NodeKind::FlatMap,
            "flat_map",
            NodeOp::Chain(ChainOp::FlatMap(op)),
        )
    }

    /// Particiona por chave (hash determinístico); o próximo operador recebe `(K, T)`.
    pub fn key_by<K, F>(self, f: F) -> KeyedStream<K, T>
    where
        K: Hash + Send + 'static,
        F: Fn(&T) -> K + Send + Sync + 'static,
    {
        let map: MapFn = Arc::new(move |v: Value| -> Result<Value> {
            let t = cast::<T>(v)?;
            let k = f(&t);
            Ok(boxed((k, t)))
        });
        let hash: HashFn = Arc::new(|v: &Value| -> Result<u64> {
            let (k, _) = cast_ref::<(K, T)>(v)?;
            let mut h = DefaultHasher::new();
            k.hash(&mut h);
            Ok(h.finish())
        });
        let ds: DataStream<(K, T)> =
            self.derive(NodeKind::KeyBy, "key_by", NodeOp::KeyBy(map, hash));
        KeyedStream {
            env: ds.env,
            node: ds.node,
            _kt: PhantomData,
        }
    }

    /// União com outro stream do mesmo tipo e do mesmo ambiente.
    pub fn union(self, other: DataStream<T>) -> Result<DataStream<T>> {
        if !Arc::ptr_eq(&self.env.graph, &other.env.graph) {
            return Err(ApiError::EnvironmentMismatch);
        }
        let node = self.env.with_graph(|g| {
            let p = g.parallelism(self.node);
            g.add(
                NodeKind::Union,
                "union",
                p,
                vec![self.node, other.node],
                NodeOp::Union,
            )
        });
        Ok(DataStream {
            env: self.env.clone(),
            node,
            _t: PhantomData,
        })
    }

    /// Sink que coleta os elementos (limite padrão de memória).
    pub fn collect(self) -> CollectHandle<T> {
        self.collect_with_limit(DEFAULT_COLLECT_LIMIT)
    }

    /// Sink que coleta até `limit` elementos; acima disso a execução falha.
    pub fn collect_with_limit(self, limit: usize) -> CollectHandle<T> {
        let handle = CollectHandle {
            inner: Arc::new(Mutex::new(Vec::new())),
        };
        let cell = handle.clone();
        let sink: SinkFn = Arc::new(move |v: Value| -> Result<()> {
            let t = cast::<T>(v)?;
            let mut g = cell.lock();
            if g.len() >= limit {
                return Err(ApiError::CollectLimitExceeded(limit));
            }
            g.push(t);
            Ok(())
        });
        let _: DataStream<T> =
            self.derive(NodeKind::Sink, "sink", NodeOp::Chain(ChainOp::Sink(sink)));
        handle
    }

    /// Sink que executa `f` para cada elemento.
    pub fn for_each<F>(self, f: F)
    where
        F: Fn(T) + Send + Sync + 'static,
    {
        let sink: SinkFn = Arc::new(move |v: Value| -> Result<()> {
            f(cast::<T>(v)?);
            Ok(())
        });
        let _: DataStream<T> =
            self.derive(NodeKind::Sink, "sink", NodeOp::Chain(ChainOp::Sink(sink)));
    }
}

/// Stream particionado por chave; elementos são `(K, T)`.
pub struct KeyedStream<K, T> {
    env: Environment,
    node: usize,
    _kt: PhantomData<fn() -> (K, T)>,
}

impl<K, T> KeyedStream<K, T>
where
    K: Hash + Eq + Clone + Send + 'static,
    T: Clone + Send + 'static,
{
    fn add_stateful<U>(&self, kind: NodeKind, name: &str, fac: StatefulFactory) -> DataStream<U> {
        let node = self.env.with_graph(|g| {
            let p = g.parallelism(self.node);
            g.add(kind, name, p, vec![self.node], NodeOp::Stateful(fac))
        });
        DataStream {
            env: self.env.clone(),
            node,
            _t: PhantomData,
        }
    }

    /// Reduce contínuo por chave: emite `(K, acumulado)` a cada elemento.
    pub fn reduce<F>(self, f: F) -> DataStream<(K, T)>
    where
        F: Fn(T, T) -> T + Send + Sync + 'static,
    {
        let f = Arc::new(f);
        let fac: StatefulFactory = Arc::new(move |cap: usize| -> Result<Box<dyn Stateful>> {
            let op: Box<dyn Stateful> = Box::new(ReduceOp::<K, T, F>::new(Arc::clone(&f), cap));
            Ok(op)
        });
        self.add_stateful(NodeKind::Reduce, "reduce", fac)
    }

    /// Janela tumbling de tempo de evento com `size_ms` milissegundos.
    pub fn window_tumbling(self, size_ms: i64) -> WindowedStream<K, T> {
        WindowedStream {
            keyed: self,
            size: size_ms,
        }
    }
}

/// Stream com janela tumbling definida, aguardando a agregação.
pub struct WindowedStream<K, T> {
    keyed: KeyedStream<K, T>,
    size: i64,
}

impl<K, T> WindowedStream<K, T>
where
    K: Hash + Eq + Clone + Send + 'static,
    T: Clone + Send + 'static,
{
    fn finish<A>(self, init: InitFn<A>, add: AddFn<A, T>) -> DataStream<Windowed<K, A>>
    where
        A: Clone + Send + 'static,
    {
        let size = self.size;
        let fac: StatefulFactory = Arc::new(move |cap: usize| -> Result<Box<dyn Stateful>> {
            let op = WindowOp::<K, T, A>::new(size, cap, Arc::clone(&init), Arc::clone(&add))?;
            let b: Box<dyn Stateful> = Box::new(op);
            Ok(b)
        });
        self.keyed.add_stateful(NodeKind::Window, "window", fac)
    }

    /// Conta elementos por chave e janela.
    pub fn count(self) -> DataStream<Windowed<K, u64>> {
        let init: InitFn<u64> = Arc::new(|| 0u64);
        let add: AddFn<u64, T> = Arc::new(|a: &mut u64, _t: &T| *a = a.saturating_add(1));
        self.finish(init, add)
    }

    /// Soma `extract(elemento)` por chave e janela (saturante para inteiros).
    pub fn sum<V, F>(self, extract: F) -> DataStream<Windowed<K, V>>
    where
        V: Additive + Send + 'static,
        F: Fn(&T) -> V + Send + Sync + 'static,
    {
        let init: InitFn<V> = Arc::new(V::default);
        let add: AddFn<V, T> = Arc::new(move |a: &mut V, t: &T| *a = a.add_to(&extract(t)));
        self.finish(init, add)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn construcao_gera_plano_encadeado() {
        let env = Environment::new();
        let _h = env
            .from_vec(vec![1, 2, 3])
            .map(|x| x + 1)
            .filter(|x| x % 2 == 0)
            .key_by(|x| *x)
            .reduce(|a, b| a + b)
            .collect();
        let plan = env.explain().unwrap();
        assert_eq!(plan.len(), 2);
        assert!(plan[0].contains("source -> map -> filter -> key_by"));
        assert!(plan[1].contains("reduce -> sink"));
    }

    #[test]
    fn union_de_ambientes_diferentes_falha() {
        let a = Environment::new().from_vec(vec![1]);
        let b = Environment::new().from_vec(vec![2]);
        assert!(matches!(a.union(b), Err(ApiError::EnvironmentMismatch)));
    }

    #[test]
    fn parallelism_e_name_alteram_o_no() {
        let env = Environment::new().with_parallelism(3);
        assert_eq!(env.default_parallelism(), 3);
        let s = env.from_vec(vec![1]).name("fonte").parallelism(2);
        s.for_each(|_| {});
        let plan = env.explain().unwrap();
        assert!(plan[0].starts_with("T0 (p=2): fonte"));
    }

    #[test]
    fn take_graph_esvazia_o_ambiente() {
        let env = Environment::default();
        env.from_vec(vec![1]).for_each(|_| {});
        assert!(!env.take_graph().is_empty());
        assert!(env.take_graph().is_empty());
        assert_eq!(env.explain().err(), Some(ApiError::EmptyGraph));
    }

    #[test]
    fn coletor_basico() {
        let env = Environment::new();
        let h = env.from_vec(vec![1]).collect_with_limit(5);
        assert!(h.is_empty());
        assert_eq!(h.len(), 0);
        assert!(h.take().is_empty());
    }
}
