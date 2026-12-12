//! Protocolo de demonstração: contador replicado verificado sob falhas.
//!
//! Um líder (réplica 0) recebe `Inc{req}` de clientes, grava `req` num log em
//! disco (commit em grupo: escreve, e um timer faz o fsync), replica as
//! entradas já duráveis aos seguidores e só confirma (`Ack`) ao cliente quando
//! uma maioria de réplicas tem a entrada durável. O contador é o tamanho do log
//! confirmado. Requisições são idempotentes (deduplicadas por `req`).

use std::collections::BTreeMap;

use super::actor::{Actor, Ctx};
use super::net::NetConfig;
use super::simulation::{ChaosConfig, SimConfig, Simulation};
use super::{NodeId, Result, SimError, Time};

const LOG: &str = "log";
const REC: usize = 12;
const T_FLUSH: u64 = 1;
const T_TICK: u64 = 2;
const TICK: Time = 25;
const FLUSH_DELAY: Time = 2;
const BATCH: usize = 8;
/// Primeiro identificador de nó de cliente.
const CLIENT_BASE: NodeId = 100;

fn checksum(req: u64) -> u32 {
    (super::trace::fingerprint(&req.to_le_bytes()) & 0xFFFF_FFFF) as u32
}

fn encode_rec(req: u64) -> [u8; REC] {
    let mut b = [0u8; REC];
    b[..8].copy_from_slice(&req.to_le_bytes());
    b[8..].copy_from_slice(&checksum(req).to_le_bytes());
    b
}

/// Interpreta o log: devolve as requisições válidas (para no primeiro registro
/// truncado ou com checksum inválido).
pub fn parse_log(bytes: &[u8]) -> Vec<u64> {
    let mut out = Vec::new();
    let mut off = 0;
    while let Some(chunk) = bytes.get(off..off + REC) {
        off += REC;
        let mut r = [0u8; 8];
        r.copy_from_slice(&chunk[..8]);
        let mut c = [0u8; 4];
        c.copy_from_slice(&chunk[8..]);
        let req = u64::from_le_bytes(r);
        if checksum(req) != u32::from_le_bytes(c) {
            break;
        }
        out.push(req);
    }
    out
}

fn rd_u64(b: &[u8], at: usize) -> Option<u64> {
    let s = b.get(at..at.checked_add(8)?)?;
    let mut a = [0u8; 8];
    a.copy_from_slice(s);
    Some(u64::from_le_bytes(a))
}

fn msg_inc(req: u64) -> Vec<u8> {
    let mut v = vec![1];
    v.extend_from_slice(&req.to_le_bytes());
    v
}

fn msg_ack(req: u64) -> Vec<u8> {
    let mut v = vec![2];
    v.extend_from_slice(&req.to_le_bytes());
    v
}

fn msg_rep(start: usize, reqs: &[u64]) -> Vec<u8> {
    let mut v = vec![3];
    v.extend_from_slice(&(start as u64).to_le_bytes());
    v.push(reqs.len().min(255) as u8);
    for r in reqs.iter().take(255) {
        v.extend_from_slice(&r.to_le_bytes());
    }
    v
}

fn msg_repack(len: usize) -> Vec<u8> {
    let mut v = vec![4];
    v.extend_from_slice(&(len as u64).to_le_bytes());
    v
}

/// Réplica do contador (líder se `id == leader`).
#[derive(Debug, Clone)]
pub struct ReplicatedCounter {
    id: NodeId,
    leader: NodeId,
    replicas: Vec<NodeId>,
    log: Vec<u64>,
    synced_len: usize,
    flush_pending: bool,
    index: BTreeMap<u64, usize>,
    match_idx: BTreeMap<NodeId, usize>,
    commit: usize,
    waiting: BTreeMap<usize, (u64, NodeId)>,
}

impl ReplicatedCounter {
    /// Cria a réplica `id`; `replicas` lista todas as réplicas (inclusive o líder).
    pub fn new(id: NodeId, leader: NodeId, replicas: Vec<NodeId>) -> Self {
        Self {
            id,
            leader,
            replicas,
            log: Vec::new(),
            synced_len: 0,
            flush_pending: false,
            index: BTreeMap::new(),
            match_idx: BTreeMap::new(),
            commit: 0,
            waiting: BTreeMap::new(),
        }
    }

    fn is_leader(&self) -> bool {
        self.id == self.leader
    }

    fn append(&mut self, ctx: &mut Ctx<'_>, req: u64) {
        if ctx.disk_append(LOG, &encode_rec(req)).is_ok() {
            self.index.insert(req, self.log.len());
            self.log.push(req);
            if !self.flush_pending {
                self.flush_pending = true;
                let _ = ctx.set_timer(T_FLUSH, FLUSH_DELAY);
            }
        }
    }

    fn replicate_to(&self, ctx: &mut Ctx<'_>, b: NodeId) {
        let from = self.match_idx.get(&b).copied().unwrap_or(0);
        let end = self.synced_len.min(from.saturating_add(BATCH));
        if from < end {
            let _ = ctx.send(b, msg_rep(from, &self.log[from..end]));
        }
    }

    fn replicate(&self, ctx: &mut Ctx<'_>) {
        for &b in &self.replicas {
            if b != self.id {
                self.replicate_to(ctx, b);
            }
        }
    }

    fn advance_commit(&mut self, ctx: &mut Ctx<'_>) {
        let mut m: Vec<usize> = self
            .replicas
            .iter()
            .map(|&r| {
                if r == self.id {
                    self.synced_len
                } else {
                    self.match_idx.get(&r).copied().unwrap_or(0)
                }
            })
            .collect();
        m.sort_unstable_by(|a, b| b.cmp(a));
        let majority = self.replicas.len() / 2 + 1;
        if let Some(&c) = m.get(majority - 1) {
            self.commit = self.commit.max(c);
        }
        let ready: Vec<usize> = self.waiting.range(..self.commit).map(|(&i, _)| i).collect();
        for i in ready {
            if let Some((req, client)) = self.waiting.remove(&i) {
                let _ = ctx.send(client, msg_ack(req));
            }
        }
    }
}

impl Actor for ReplicatedCounter {
    fn on_start(&mut self, ctx: &mut Ctx<'_>, _recovered: bool) {
        let bytes = ctx.disk_read(LOG);
        self.log = parse_log(&bytes);
        let valid = self.log.len() * REC;
        if bytes.len() != valid {
            let _ = ctx.disk_truncate(LOG, valid);
            ctx.disk_sync(LOG);
        }
        self.synced_len = self.log.len();
        self.index = self.log.iter().enumerate().map(|(i, &r)| (r, i)).collect();
        let _ = ctx.set_timer(T_TICK, TICK);
    }

    fn on_message(&mut self, ctx: &mut Ctx<'_>, from: NodeId, payload: &[u8]) {
        let (Some(&tag), Some(a)) = (payload.first(), rd_u64(payload, 1)) else {
            return;
        };
        match tag {
            1 if self.is_leader() => match self.index.get(&a).copied() {
                Some(i) if i < self.commit => {
                    let _ = ctx.send(from, msg_ack(a));
                }
                Some(i) => {
                    self.waiting.insert(i, (a, from));
                }
                None => {
                    let i = self.log.len();
                    self.append(ctx, a);
                    self.waiting.insert(i, (a, from));
                }
            },
            3 if !self.is_leader() => {
                let start = usize::try_from(a).unwrap_or(usize::MAX);
                let n = usize::from(payload.get(9).copied().unwrap_or(0));
                if start > self.log.len() {
                    let _ = ctx.send(from, msg_repack(self.synced_len));
                    return;
                }
                let before = self.log.len();
                for k in 0..n {
                    let Some(req) = rd_u64(payload, 10 + k * 8) else {
                        break;
                    };
                    if start + k >= self.log.len() {
                        self.append(ctx, req);
                    }
                }
                if self.log.len() == before && !self.flush_pending {
                    let _ = ctx.send(from, msg_repack(self.synced_len));
                }
            }
            4 if self.is_leader() => {
                let len = usize::try_from(a).unwrap_or(usize::MAX).min(self.log.len());
                self.match_idx.insert(from, len);
                self.advance_commit(ctx);
                if len < self.synced_len {
                    self.replicate_to(ctx, from);
                }
            }
            _ => {}
        }
    }

    fn on_timer(&mut self, ctx: &mut Ctx<'_>, timer: u64) {
        match timer {
            T_FLUSH => {
                ctx.disk_sync(LOG);
                self.flush_pending = false;
                self.synced_len = self.log.len();
                if self.is_leader() {
                    self.advance_commit(ctx);
                    self.replicate(ctx);
                } else {
                    let _ = ctx.send(self.leader, msg_repack(self.synced_len));
                }
            }
            T_TICK => {
                if self.is_leader() {
                    self.replicate(ctx);
                }
                let _ = ctx.set_timer(T_TICK, TICK);
            }
            _ => {}
        }
    }

    fn inspect(&self) -> Vec<(String, i64)> {
        vec![
            ("log_len".into(), self.log.len() as i64),
            ("synced".into(), self.synced_len as i64),
            ("commit".into(), self.commit as i64),
        ]
    }
}

/// Cliente que envia `total` incrementos em sequência, com retry até o `Ack`.
#[derive(Debug, Clone)]
pub struct CounterClient {
    id: NodeId,
    leader: NodeId,
    total: u64,
    next: u64,
}

impl CounterClient {
    /// Cria um cliente que fará `total` incrementos contra `leader`.
    pub fn new(id: NodeId, leader: NodeId, total: u64) -> Self {
        Self {
            id,
            leader,
            total,
            next: 0,
        }
    }

    /// Identificador da `k`-ésima requisição do cliente `id`.
    pub fn req_id(id: NodeId, k: u64) -> u64 {
        (u64::from(id) << 32) | k
    }

    fn send_current(&self, ctx: &mut Ctx<'_>) {
        if self.next < self.total {
            let _ = ctx.send(self.leader, msg_inc(Self::req_id(self.id, self.next)));
        }
    }
}

impl Actor for CounterClient {
    fn on_start(&mut self, ctx: &mut Ctx<'_>, _recovered: bool) {
        self.send_current(ctx);
        let _ = ctx.set_timer(T_TICK, 40);
    }

    fn on_message(&mut self, ctx: &mut Ctx<'_>, _from: NodeId, payload: &[u8]) {
        if payload.first() == Some(&2)
            && rd_u64(payload, 1) == Some(Self::req_id(self.id, self.next))
        {
            self.next += 1;
            self.send_current(ctx);
        }
    }

    fn on_timer(&mut self, ctx: &mut Ctx<'_>, _timer: u64) {
        if self.next < self.total {
            self.send_current(ctx);
            let _ = ctx.set_timer(T_TICK, 40);
        }
    }

    fn inspect(&self) -> Vec<(String, i64)> {
        vec![("acked".into(), self.next as i64)]
    }
}

/// Parâmetros de um cenário de teste do contador replicado.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CounterScenario {
    /// Número de réplicas (>= 1); a réplica 0 é o líder.
    pub replicas: u32,
    /// Número de clientes.
    pub clients: u32,
    /// Incrementos por cliente.
    pub incs_per_client: u64,
    /// Rede.
    pub net: NetConfig,
    /// Caos (crash de réplicas e partições), se houver.
    pub chaos: Option<ChaosConfig>,
    /// Duração da fase com falhas.
    pub fault_duration: Time,
    /// Duração da fase de estabilização, sem falhas.
    pub settle_duration: Time,
    /// Probabilidade (ppm) de fsync perdido (viola a durabilidade de propósito).
    pub fsync_lie_ppm: u32,
}

impl Default for CounterScenario {
    fn default() -> Self {
        Self {
            replicas: 3,
            clients: 2,
            incs_per_client: 15,
            net: NetConfig::lossy(),
            chaos: Some(ChaosConfig::default()),
            fault_duration: 4000,
            settle_duration: 8000,
            fsync_lie_ppm: 0,
        }
    }
}

/// Resultado de um cenário.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScenarioReport {
    /// Hash do traço (identidade da execução).
    pub trace_hash: u64,
    /// Tempo virtual final.
    pub final_time: Time,
    /// Total de incrementos confirmados aos clientes.
    pub acked: u64,
    /// Tamanho do log durável do líder.
    pub leader_len: usize,
    /// Número de crashes injetados.
    pub crashes: u64,
    /// Violações de invariantes encontradas (vazio = tudo certo).
    pub violations: Vec<String>,
}

/// Executa o cenário com a semente dada e verifica os invariantes:
/// ack implica entrada durável no líder, sem duplicatas, seguidores convergem
/// para o log do líder e todos os incrementos terminam confirmados.
pub fn run_counter_scenario(seed: u64, sc: &CounterScenario) -> Result<ScenarioReport> {
    if sc.replicas == 0 {
        return Err(SimError::InvalidConfig("replicas == 0".into()));
    }
    let mut cfg = SimConfig::with_seed(seed);
    cfg.net = sc.net.clone();
    cfg.disk.fsync_lie_ppm = sc.fsync_lie_ppm;
    let mut sim = Simulation::new(cfg)?;
    let reps: Vec<NodeId> = (0..sc.replicas).collect();
    for &r in &reps {
        let rs = reps.clone();
        sim.add_node(
            r,
            true,
            Box::new(move |id| Box::new(ReplicatedCounter::new(id, 0, rs.clone()))),
        )?;
    }
    let clients: Vec<NodeId> = (0..sc.clients).map(|i| CLIENT_BASE + i).collect();
    for &c in &clients {
        let total = sc.incs_per_client;
        sim.add_node(
            c,
            false,
            Box::new(move |id| Box::new(CounterClient::new(id, 0, total))),
        )?;
    }
    sim.set_chaos(sc.chaos.clone())?;
    sim.run_until(sc.fault_duration)?;
    sim.quiesce()?;
    sim.run_until(sim.now().saturating_add(sc.settle_duration))?;

    let mut v = Vec::new();
    let leader_log = sim
        .disk(0)
        .map(|d| parse_log(&d.read_durable(LOG)))
        .unwrap_or_default();
    let mut seen = std::collections::BTreeSet::new();
    for r in &leader_log {
        if !seen.insert(*r) {
            v.push(format!("requisição {r:#x} duplicada no log do líder"));
        }
    }
    let mut acked = 0u64;
    for &c in &clients {
        let n = sim
            .inspect(c)
            .and_then(|m| m.into_iter().find(|(k, _)| k == "acked"))
            .map_or(0, |(_, x)| x as u64);
        acked += n;
        if n != sc.incs_per_client {
            v.push(format!("cliente {c} confirmou {n}/{}", sc.incs_per_client));
        }
        for k in 0..n {
            if !seen.contains(&CounterClient::req_id(c, k)) {
                v.push(format!("ack sem entrada durável: cliente {c} req {k}"));
            }
        }
    }
    for &r in reps.iter().skip(1) {
        let l = sim
            .disk(r)
            .map(|d| parse_log(&d.read_durable(LOG)))
            .unwrap_or_default();
        if l != leader_log {
            v.push(format!(
                "réplica {r} não convergiu ({} vs {})",
                l.len(),
                leader_log.len()
            ));
        }
    }
    let expected = u64::from(sc.clients) * sc.incs_per_client;
    if leader_log.len() as u64 != expected {
        v.push(format!(
            "contador {} != esperado {expected}",
            leader_log.len()
        ));
    }
    Ok(ScenarioReport {
        trace_hash: sim.trace_hash(),
        final_time: sim.now(),
        acked,
        leader_len: leader_log.len(),
        crashes: sim.stats().crashes,
        violations: v,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn log_roundtrip_e_corrupcao() {
        let mut b = Vec::new();
        for r in [5u64, 6, 7] {
            b.extend_from_slice(&encode_rec(r));
        }
        assert_eq!(parse_log(&b), vec![5, 6, 7]);
        b.extend_from_slice(&encode_rec(8)[..7]);
        assert_eq!(parse_log(&b), vec![5, 6, 7]);
        b[REC + 2] ^= 0xFF;
        assert_eq!(parse_log(&b), vec![5]);
        assert!(parse_log(&[]).is_empty());
    }

    #[test]
    fn mensagens_malformadas_sao_ignoradas() {
        assert_eq!(rd_u64(&[1, 2, 3], 0), None);
        assert_eq!(rd_u64(&[0; 8], usize::MAX), None);
        assert_eq!(rd_u64(&msg_inc(9), 1), Some(9));
        assert_eq!(msg_rep(2, &[1, 2]).len(), 1 + 8 + 1 + 16);
    }

    #[test]
    fn sem_falhas_converge() {
        let sc = CounterScenario {
            net: NetConfig::default(),
            chaos: None,
            ..CounterScenario::default()
        };
        let r = run_counter_scenario(1, &sc).unwrap();
        assert!(r.violations.is_empty(), "{:?}", r.violations);
        assert_eq!(r.acked, 30);
        assert_eq!(r.crashes, 0);
    }

    #[test]
    fn sob_falhas_mantem_invariantes_e_e_deterministico() {
        for seed in 0..6 {
            let sc = CounterScenario::default();
            let a = run_counter_scenario(seed, &sc).unwrap();
            assert!(a.violations.is_empty(), "seed {seed}: {:?}", a.violations);
            let b = run_counter_scenario(seed, &sc).unwrap();
            assert_eq!(a, b);
        }
    }

    #[test]
    fn replicas_zero_e_invalido() {
        let sc = CounterScenario {
            replicas: 0,
            ..CounterScenario::default()
        };
        assert!(run_counter_scenario(0, &sc).is_err());
    }

    #[test]
    fn replica_unica_funciona() {
        let sc = CounterScenario {
            replicas: 1,
            chaos: None,
            net: NetConfig::default(),
            ..CounterScenario::default()
        };
        let r = run_counter_scenario(2, &sc).unwrap();
        assert!(r.violations.is_empty(), "{:?}", r.violations);
    }
}
