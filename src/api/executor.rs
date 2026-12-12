//! Executor local: uma thread por subtarefa, canais limitados (backpressure),
//! particionamento por hash, watermark mínimo entre entradas e barreiras de
//! checkpoint alinhadas por operador.

use std::collections::BTreeMap;
use std::sync::mpsc::{sync_channel, Receiver, SyncSender, TryRecvError};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use super::error::{ApiError, Result};
use super::graph::{ChainOp, HashFn, Head, Task, Value};
use super::operators::Stateful;
use super::stream::Environment;

/// Configuração do executor local.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExecConfig {
    /// Capacidade de cada canal (mínimo 1). Canais cheios bloqueiam o produtor.
    pub channel_capacity: usize,
    /// Ordem determinística: exige paralelismo 1; uniões leem a entrada 0 até o fim, depois a 1...
    pub deterministic: bool,
    /// Uma barreira de checkpoint a cada N registros por fonte (0 desliga).
    pub checkpoint_every: usize,
    /// Atraso máximo tolerado (ms) para o watermark das fontes.
    pub out_of_orderness: i64,
    /// Emite watermark a cada N registros de cada fonte (mínimo 1).
    pub watermark_every: usize,
    /// Limite de entradas de estado por subtarefa com estado.
    pub max_state_entries: usize,
}

impl Default for ExecConfig {
    fn default() -> Self {
        Self {
            channel_capacity: 64,
            deterministic: false,
            checkpoint_every: 0,
            out_of_orderness: 0,
            watermark_every: 1,
            max_state_entries: 1_000_000,
        }
    }
}

impl ExecConfig {
    /// Valida os limites da configuração.
    pub fn validate(&self) -> Result<()> {
        if self.channel_capacity == 0 {
            return Err(ApiError::InvalidConfig(
                "channel_capacity deve ser >= 1".into(),
            ));
        }
        if self.watermark_every == 0 {
            return Err(ApiError::InvalidConfig(
                "watermark_every deve ser >= 1".into(),
            ));
        }
        if self.out_of_orderness < 0 {
            return Err(ApiError::InvalidConfig("out_of_orderness negativo".into()));
        }
        Ok(())
    }
}

/// Resumo de uma execução concluída.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ExecutionReport {
    /// Ids de checkpoints confirmados por todas as subtarefas.
    pub completed_checkpoints: Vec<u64>,
    /// Registros descartados por atraso em janelas.
    pub late_dropped: u64,
    /// Total de subtarefas (threads).
    pub subtasks: usize,
    /// Registros processados pelas cabeças das tarefas.
    pub records_processed: u64,
}

enum Element {
    Data(i64, Value),
    Watermark(i64),
    Barrier(u64),
    End,
}

enum EdgeKind {
    Forward,
    Rebalance,
    Hash(HashFn),
}

struct OutEdge {
    kind: EdgeKind,
    targets: Vec<SyncSender<Element>>,
    rr: usize,
}

impl OutEdge {
    fn send_data(&mut self, ts: i64, v: Value) -> Result<()> {
        let n = self.targets.len().max(1);
        let idx = match &self.kind {
            EdgeKind::Forward => 0,
            EdgeKind::Rebalance => {
                let i = self.rr % n;
                self.rr = self.rr.wrapping_add(1);
                i
            }
            EdgeKind::Hash(f) => {
                let h = f(&v)?;
                usize::try_from(h % (n as u64)).unwrap_or(0)
            }
        };
        let t = self.targets.get(idx).ok_or(ApiError::ChannelClosed)?;
        t.send(Element::Data(ts, v))
            .map_err(|_| ApiError::ChannelClosed)
    }

    fn broadcast(&self, make: impl Fn() -> Element) -> Result<()> {
        for t in &self.targets {
            t.send(make()).map_err(|_| ApiError::ChannelClosed)?;
        }
        Ok(())
    }
}

struct Ack {
    id: u64,
}

struct Ctx {
    cfg: ExecConfig,
    acks: Arc<Mutex<Vec<Ack>>>,
}

impl Ctx {
    fn ack(&self, id: u64) {
        self.acks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(Ack { id });
    }
}

enum SubKind {
    Source(Vec<(i64, Value)>),
    Stateful(Box<dyn Stateful>),
    Pass,
}

struct Subtask {
    name: String,
    ctx: Arc<Ctx>,
    kind: SubKind,
    chain: Vec<ChainOp>,
    rxs: Vec<Receiver<Element>>,
    out: Option<OutEdge>,
}

#[derive(Default)]
struct SubStats {
    processed: u64,
    late: u64,
}

fn run_chain(chain: &[ChainOp], ts: i64, v: Value, out: &mut Option<OutEdge>) -> Result<()> {
    match chain.split_first() {
        None => match out {
            Some(e) => e.send_data(ts, v),
            None => Ok(()),
        },
        Some((op, rest)) => match op {
            ChainOp::Map(f) => run_chain(rest, ts, f(v)?, out),
            ChainOp::Filter(f) => {
                if f(&v)? {
                    run_chain(rest, ts, v, out)
                } else {
                    Ok(())
                }
            }
            ChainOp::FlatMap(f) => {
                for x in f(v)? {
                    run_chain(rest, ts, x, out)?;
                }
                Ok(())
            }
            ChainOp::Sink(f) => f(v),
        },
    }
}

fn recv_next(
    rxs: &[Receiver<Element>],
    ended: &[bool],
    blocked: &[bool],
    deterministic: bool,
) -> Result<(usize, Element)> {
    let cands: Vec<usize> = (0..rxs.len())
        .filter(|&i| !ended[i] && !blocked[i])
        .collect();
    let first = *cands
        .first()
        .ok_or_else(|| ApiError::InvalidGraph("nenhuma entrada elegível".into()))?;
    if deterministic || cands.len() == 1 {
        let e = rxs[first].recv().map_err(|_| ApiError::ChannelClosed)?;
        return Ok((first, e));
    }
    let mut spins = 0u32;
    loop {
        for &i in &cands {
            match rxs[i].try_recv() {
                Ok(e) => return Ok((i, e)),
                Err(TryRecvError::Empty) => {}
                Err(TryRecvError::Disconnected) => return Err(ApiError::ChannelClosed),
            }
        }
        spins = spins.saturating_add(1);
        if spins < 64 {
            std::thread::yield_now();
        } else {
            std::thread::sleep(Duration::from_micros(100));
        }
    }
}

fn advance(
    kind: &mut SubKind,
    chain: &[ChainOp],
    out: &mut Option<OutEdge>,
    wms: &[i64],
    cur: &mut i64,
    buf: &mut Vec<(i64, Value)>,
) -> Result<()> {
    let m = wms.iter().copied().min().unwrap_or(i64::MAX);
    if m > *cur {
        *cur = m;
        if let SubKind::Stateful(op) = kind {
            op.on_watermark(m, buf)?;
            for (t, x) in buf.drain(..) {
                run_chain(chain, t, x, out)?;
            }
        }
        if let Some(e) = out.as_ref() {
            e.broadcast(|| Element::Watermark(m))?;
        }
    }
    Ok(())
}

fn run_source(
    ctx: &Ctx,
    items: Vec<(i64, Value)>,
    chain: &[ChainOp],
    out: &mut Option<OutEdge>,
) -> Result<SubStats> {
    let cfg = ctx.cfg;
    let mut max_ts = i64::MIN;
    let mut wm = i64::MIN;
    let mut since_wm = 0usize;
    let mut since_cp = 0usize;
    let mut cp = 0u64;
    let mut stats = SubStats::default();
    for (ts, v) in items {
        run_chain(chain, ts, v, out)?;
        stats.processed = stats.processed.saturating_add(1);
        max_ts = max_ts.max(ts);
        since_wm = since_wm.saturating_add(1);
        since_cp = since_cp.saturating_add(1);
        if since_wm >= cfg.watermark_every {
            since_wm = 0;
            let w = max_ts.saturating_sub(cfg.out_of_orderness);
            if w > wm {
                wm = w;
                if let Some(e) = out.as_ref() {
                    e.broadcast(|| Element::Watermark(w))?;
                }
            }
        }
        if cfg.checkpoint_every > 0 && since_cp >= cfg.checkpoint_every {
            since_cp = 0;
            cp += 1;
            ctx.ack(cp);
            if let Some(e) = out.as_ref() {
                e.broadcast(|| Element::Barrier(cp))?;
            }
        }
    }
    if let Some(e) = out.as_ref() {
        e.broadcast(|| Element::Watermark(i64::MAX))?;
        e.broadcast(|| Element::End)?;
    }
    Ok(stats)
}

fn run_consumer(
    ctx: &Ctx,
    mut kind: SubKind,
    chain: &[ChainOp],
    rxs: Vec<Receiver<Element>>,
    out: &mut Option<OutEdge>,
) -> Result<SubStats> {
    let n = rxs.len();
    let mut ended = vec![false; n];
    let mut blocked = vec![false; n];
    let mut seen = vec![false; n];
    let mut wms = vec![i64::MIN; n];
    let mut cur = i64::MIN;
    let mut aligning: Option<u64> = None;
    let mut buf: Vec<(i64, Value)> = Vec::new();
    let mut stats = SubStats::default();
    while ended.iter().any(|e| !e) {
        let (i, el) = recv_next(&rxs, &ended, &blocked, ctx.cfg.deterministic)?;
        match el {
            Element::Data(ts, v) => {
                stats.processed = stats.processed.saturating_add(1);
                match &mut kind {
                    SubKind::Stateful(op) => {
                        op.on_data(ts, v, &mut buf)?;
                        for (t, x) in buf.drain(..) {
                            run_chain(chain, t, x, out)?;
                        }
                    }
                    _ => run_chain(chain, ts, v, out)?,
                }
            }
            Element::Watermark(w) => {
                if w > wms[i] {
                    wms[i] = w;
                }
                advance(&mut kind, chain, out, &wms, &mut cur, &mut buf)?;
            }
            Element::Barrier(id) => {
                match aligning {
                    Some(a) if a != id => {
                        return Err(ApiError::BarrierMismatch {
                            expected: a,
                            got: id,
                        })
                    }
                    _ => aligning = Some(id),
                }
                seen[i] = true;
                blocked[i] = true;
            }
            Element::End => {
                ended[i] = true;
                wms[i] = i64::MAX;
                advance(&mut kind, chain, out, &wms, &mut cur, &mut buf)?;
            }
        }
        if let Some(id) = aligning {
            if (0..n).all(|k| seen[k] || ended[k]) {
                ctx.ack(id);
                if let Some(e) = out.as_ref() {
                    e.broadcast(|| Element::Barrier(id))?;
                }
                seen.iter_mut().for_each(|s| *s = false);
                blocked.iter_mut().for_each(|b| *b = false);
                aligning = None;
            }
        }
    }
    if let SubKind::Stateful(op) = &kind {
        stats.late = op.late_dropped();
    }
    if let Some(e) = out.as_ref() {
        e.broadcast(|| Element::End)?;
    }
    Ok(stats)
}

impl Subtask {
    fn run(self) -> Result<SubStats> {
        let Subtask {
            ctx,
            kind,
            chain,
            rxs,
            mut out,
            ..
        } = self;
        match kind {
            SubKind::Source(items) => run_source(&ctx, items, &chain, &mut out),
            other => run_consumer(&ctx, other, &chain, rxs, &mut out),
        }
    }
}

type RxGrid = Vec<Vec<Vec<Receiver<Element>>>>;
type OutGrid = Vec<Vec<Option<OutEdge>>>;

/// Executor que roda o grafo em threads locais.
#[derive(Debug, Clone, Copy, Default)]
pub struct LocalExecutor {
    config: ExecConfig,
}

impl LocalExecutor {
    /// Cria um executor com a configuração dada.
    pub fn new(config: ExecConfig) -> Self {
        Self { config }
    }

    /// Configuração em uso.
    pub fn config(&self) -> ExecConfig {
        self.config
    }

    /// Executa o grafo do ambiente até o fim dos dados (o ambiente fica vazio depois).
    pub fn execute(&self, env: &Environment) -> Result<ExecutionReport> {
        let cfg = self.config;
        cfg.validate()?;
        let tasks = env.take_graph().into_plan()?;
        if cfg.deterministic && tasks.iter().any(|t| t.parallelism != 1) {
            return Err(ApiError::DeterministicRequiresSerial);
        }
        let n = tasks.len();
        let total: usize = tasks
            .iter()
            .fold(0usize, |a, t| a.saturating_add(t.parallelism));
        let (mut rxs, mut outs) = wire(&tasks, cfg.channel_capacity);
        let ctx = Arc::new(Ctx {
            cfg,
            acks: Arc::new(Mutex::new(Vec::new())),
        });
        let mut subs = Vec::with_capacity(total);
        for (t, task) in tasks.into_iter().enumerate().take(n) {
            let Task {
                name,
                parallelism: p,
                head,
                chain,
                ..
            } = task;
            let mut kinds: Vec<SubKind> = Vec::with_capacity(p);
            match head {
                Head::Source(items) => {
                    let mut parts: Vec<Vec<(i64, Value)>> = (0..p).map(|_| Vec::new()).collect();
                    for (idx, it) in items.into_iter().enumerate() {
                        parts[idx % p].push(it);
                    }
                    kinds.extend(parts.into_iter().map(SubKind::Source));
                }
                Head::Stateful(fac) => {
                    for _ in 0..p {
                        kinds.push(SubKind::Stateful(fac(cfg.max_state_entries)?));
                    }
                }
                Head::Pass => kinds.extend((0..p).map(|_| SubKind::Pass)),
            }
            let rx_t = std::mem::take(&mut rxs[t]);
            let out_t = std::mem::take(&mut outs[t]);
            for (i, ((kind, rx), out)) in kinds.into_iter().zip(rx_t).zip(out_t).enumerate() {
                subs.push(Subtask {
                    name: format!("{name}#{i}"),
                    ctx: Arc::clone(&ctx),
                    kind,
                    chain: chain.clone(),
                    rxs: rx,
                    out,
                });
            }
        }
        drop(rxs);
        drop(outs);
        let mut handles = Vec::with_capacity(subs.len());
        let mut errors: Vec<ApiError> = Vec::new();
        for s in subs {
            let tname = s.name.clone();
            match std::thread::Builder::new()
                .name(tname.clone())
                .spawn(move || s.run())
            {
                Ok(h) => handles.push((tname, h)),
                Err(e) => {
                    errors.push(ApiError::Spawn(e.to_string()));
                    break;
                }
            }
        }
        let mut report = ExecutionReport {
            subtasks: total,
            ..ExecutionReport::default()
        };
        for (tname, h) in handles {
            match h.join() {
                Ok(Ok(st)) => {
                    report.late_dropped = report.late_dropped.saturating_add(st.late);
                    report.records_processed =
                        report.records_processed.saturating_add(st.processed);
                }
                Ok(Err(e)) => errors.push(e),
                Err(_) => errors.push(ApiError::TaskPanicked(tname)),
            }
        }
        if let Some(e) = errors
            .iter()
            .find(|e| **e != ApiError::ChannelClosed)
            .or_else(|| errors.first())
        {
            return Err(e.clone());
        }
        let acks = ctx.acks.lock().unwrap_or_else(|e| e.into_inner());
        let mut counts: BTreeMap<u64, usize> = BTreeMap::new();
        for a in acks.iter() {
            *counts.entry(a.id).or_insert(0) += 1;
        }
        report.completed_checkpoints = counts
            .into_iter()
            .filter(|&(_, c)| c == total)
            .map(|(id, _)| id)
            .collect();
        Ok(report)
    }
}

fn wire(tasks: &[Task], cap: usize) -> (RxGrid, OutGrid) {
    let mut rxs: RxGrid = tasks
        .iter()
        .map(|t| (0..t.parallelism).map(|_| Vec::new()).collect())
        .collect();
    let mut outs: OutGrid = tasks
        .iter()
        .map(|t| (0..t.parallelism).map(|_| None).collect())
        .collect();
    for (t, task) in tasks.iter().enumerate() {
        for &u in &task.inputs {
            let (pu, pt) = (tasks[u].parallelism, task.parallelism);
            for i in 0..pu {
                let kind = match &tasks[u].hash {
                    Some(h) => EdgeKind::Hash(Arc::clone(h)),
                    None if pu == pt => EdgeKind::Forward,
                    None => EdgeKind::Rebalance,
                };
                let mut targets = Vec::new();
                if matches!(kind, EdgeKind::Forward) {
                    let (tx, rx) = sync_channel(cap);
                    rxs[t][i].push(rx);
                    targets.push(tx);
                } else {
                    for rx_j in rxs[t].iter_mut() {
                        let (tx, rx) = sync_channel(cap);
                        rx_j.push(rx);
                        targets.push(tx);
                    }
                }
                outs[u][i] = Some(OutEdge {
                    kind,
                    targets,
                    rr: 0,
                });
            }
        }
    }
    (rxs, outs)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(env: &Environment, cfg: ExecConfig) -> Result<ExecutionReport> {
        LocalExecutor::new(cfg).execute(env)
    }

    fn det() -> ExecConfig {
        ExecConfig {
            deterministic: true,
            channel_capacity: 1,
            ..ExecConfig::default()
        }
    }

    #[test]
    fn config_invalida() {
        let env = Environment::new();
        for cfg in [
            ExecConfig {
                channel_capacity: 0,
                ..ExecConfig::default()
            },
            ExecConfig {
                watermark_every: 0,
                ..ExecConfig::default()
            },
            ExecConfig {
                out_of_orderness: -1,
                ..ExecConfig::default()
            },
        ] {
            assert!(matches!(run(&env, cfg), Err(ApiError::InvalidConfig(_))));
        }
    }

    #[test]
    fn ambiente_vazio_e_sem_sink() {
        let env = Environment::new();
        assert_eq!(run(&env, det()).err(), Some(ApiError::EmptyGraph));
        let _ = env.from_vec(vec![1]).map(|x| x);
        assert!(matches!(run(&env, det()), Err(ApiError::DanglingNode(_))));
    }

    #[test]
    fn pipeline_stateless_ordenado() {
        let env = Environment::new();
        let h = env
            .from_vec((1..=5).collect::<Vec<i32>>())
            .map(|x| x * 2)
            .filter(|x| *x > 2)
            .flat_map(|x| vec![x, x + 1])
            .collect();
        let rep = run(&env, det()).unwrap();
        assert_eq!(h.take(), vec![4, 5, 6, 7, 8, 9, 10, 11]);
        assert_eq!(rep.subtasks, 1);
        assert_eq!(rep.records_processed, 5);
    }

    #[test]
    fn reduce_rolante_por_chave() {
        let env = Environment::new();
        let h = env
            .from_vec(vec![("a", 1), ("b", 2), ("a", 3)])
            .key_by(|x| x.0)
            .reduce(|a, b| (a.0, a.1 + b.1))
            .collect();
        run(&env, det()).unwrap();
        assert_eq!(
            h.take(),
            vec![("a", ("a", 1)), ("b", ("b", 2)), ("a", ("a", 4))]
        );
    }

    #[test]
    fn janela_count_e_sum_deterministica() {
        let env = Environment::new();
        let h = env
            .from_vec_with_ts(vec![("a", 1i64), ("a", 5), ("b", 7), ("a", 12)], |e| e.1)
            .key_by(|e| e.0)
            .window_tumbling(10)
            .count()
            .collect();
        run(&env, det()).unwrap();
        let r: Vec<(&str, i64, u64)> = h
            .take()
            .into_iter()
            .map(|w| (w.key, w.start, w.value))
            .collect();
        assert_eq!(r, vec![("a", 0, 2), ("b", 0, 1), ("a", 10, 1)]);

        let env = Environment::new();
        let h = env
            .from_vec_with_ts(vec![("a", 1i64), ("a", 5), ("b", 7)], |e| e.1)
            .key_by(|e| e.0)
            .window_tumbling(10)
            .sum(|e| e.1)
            .collect();
        run(&env, det()).unwrap();
        let r: Vec<(&str, i64)> = h.take().into_iter().map(|w| (w.key, w.value)).collect();
        assert_eq!(r, vec![("a", 6), ("b", 7)]);
    }

    #[test]
    fn evento_atrasado_e_descartado() {
        let env = Environment::new();
        let h = env
            .from_vec_with_ts(vec![("a", 1i64), ("a", 15), ("a", 3)], |e| e.1)
            .key_by(|e| e.0)
            .window_tumbling(10)
            .count()
            .collect();
        let rep = run(&env, det()).unwrap();
        assert_eq!(rep.late_dropped, 1);
        let r: Vec<(i64, u64)> = h.take().into_iter().map(|w| (w.start, w.value)).collect();
        assert_eq!(r, vec![(0, 1), (10, 1)]);
    }

    #[test]
    fn out_of_orderness_aceita_atrasos_toleraveis() {
        let env = Environment::new();
        let h = env
            .from_vec_with_ts(vec![("a", 1i64), ("a", 15), ("a", 3)], |e| e.1)
            .key_by(|e| e.0)
            .window_tumbling(10)
            .count()
            .collect();
        let cfg = ExecConfig {
            out_of_orderness: 10,
            ..det()
        };
        let rep = run(&env, cfg).unwrap();
        assert_eq!(rep.late_dropped, 0);
        let r: Vec<u64> = h.take().into_iter().map(|w| w.value).collect();
        assert_eq!(r, vec![2, 1]);
    }

    #[test]
    fn union_deterministica_le_entrada_0_primeiro() {
        let env = Environment::new();
        let a = env.from_vec(vec![1, 2, 3]);
        let b = env.from_vec(vec![10, 20]);
        let h = a.union(b).unwrap().collect();
        run(&env, det()).unwrap();
        assert_eq!(h.take(), vec![1, 2, 3, 10, 20]);
    }

    #[test]
    fn deterministico_exige_paralelismo_1() {
        let env = Environment::new();
        env.from_vec(vec![1]).parallelism(2).for_each(|_| {});
        assert_eq!(
            run(&env, det()).err(),
            Some(ApiError::DeterministicRequiresSerial)
        );
    }

    #[test]
    fn paralelismo_zero_falha() {
        let env = Environment::new();
        env.from_vec(vec![1]).parallelism(0).for_each(|_| {});
        assert!(matches!(
            run(&env, ExecConfig::default()),
            Err(ApiError::InvalidParallelism(_))
        ));
    }

    #[test]
    fn paralelo_com_capacidade_1_sem_deadlock() {
        let env = Environment::new().with_parallelism(2);
        let items: Vec<i64> = (0..200).collect();
        let h = env
            .from_vec_with_ts(items, |x| *x)
            .map(|x| x + 1)
            .key_by(|x| *x % 4)
            .window_tumbling(100)
            .count()
            .parallelism(3)
            .collect();
        let cfg = ExecConfig {
            channel_capacity: 1,
            ..ExecConfig::default()
        };
        let rep = run(&env, cfg).unwrap();
        assert_eq!(rep.late_dropped, 0);
        let total: u64 = h.take().iter().map(|w| w.value).sum();
        assert_eq!(total, 200);
    }

    #[test]
    fn checkpoints_alinhados_com_duas_entradas() {
        let env = Environment::new().with_parallelism(2);
        let items: Vec<i64> = (0..100).collect();
        let h = env
            .from_vec_with_ts(items, |x| *x)
            .key_by(|x| *x % 3)
            .window_tumbling(1000)
            .count()
            .parallelism(1)
            .collect();
        let cfg = ExecConfig {
            channel_capacity: 1,
            checkpoint_every: 10,
            ..ExecConfig::default()
        };
        let rep = run(&env, cfg).unwrap();
        assert_eq!(rep.subtasks, 3);
        assert_eq!(rep.completed_checkpoints, vec![1, 2, 3, 4, 5]);
        let total: u64 = h.take().iter().map(|w| w.value).sum();
        assert_eq!(total, 100);
    }

    #[test]
    fn limite_de_estado_gera_erro() {
        let env = Environment::new();
        env.from_vec((0..10).collect::<Vec<i32>>())
            .key_by(|x| *x)
            .reduce(|a, b| a + b)
            .for_each(|_| {});
        let cfg = ExecConfig {
            max_state_entries: 2,
            ..det()
        };
        assert_eq!(run(&env, cfg).err(), Some(ApiError::StateLimitExceeded(2)));
    }

    #[test]
    fn limite_do_coletor_gera_erro() {
        let env = Environment::new();
        let _h = env.from_vec(vec![1, 2, 3]).collect_with_limit(2);
        assert_eq!(
            run(&env, det()).err(),
            Some(ApiError::CollectLimitExceeded(2))
        );
    }

    #[test]
    fn executor_nao_reexecuta_ambiente() {
        let env = Environment::new();
        env.from_vec(vec![1]).for_each(|_| {});
        let ex = LocalExecutor::default();
        assert!(ex.execute(&env).is_ok());
        assert_eq!(ex.execute(&env).err(), Some(ApiError::EmptyGraph));
        assert_eq!(ex.config(), ExecConfig::default());
    }
}
