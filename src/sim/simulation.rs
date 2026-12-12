//! Laço principal da simulação: relógio virtual, rede, discos, crash/restart e caos.

use std::collections::BTreeMap;

use super::actor::{Actor, Ctx, Effect};
use super::disk::{DiskConfig, SimDisk};
use super::net::{DropReason, NetConfig, Plan, SimNetwork};
use super::queue::EventQueue;
use super::rng::SimRng;
use super::trace::{fingerprint, Trace, TraceEvent};
use super::{NodeId, Result, SimError, Time};

/// Fábrica que cria uma instância nova do ator (no boot e após cada crash).
pub type ActorFactory = Box<dyn FnMut(NodeId) -> Box<dyn Actor> + Send>;

/// Injeção aleatória de falhas (crashes de nós e partições de rede).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChaosConfig {
    /// Intervalo entre rodadas de caos.
    pub interval: Time,
    /// Probabilidade (ppm) de cada nó "crashável" falhar numa rodada.
    pub crash_ppm: u32,
    /// Tempo mínimo parado após um crash.
    pub min_down: Time,
    /// Tempo máximo parado após um crash.
    pub max_down: Time,
    /// Probabilidade (ppm) de criar uma partição numa rodada (se não houver uma).
    pub partition_ppm: u32,
    /// Duração mínima da partição.
    pub min_partition: Time,
    /// Duração máxima da partição.
    pub max_partition: Time,
}

impl Default for ChaosConfig {
    fn default() -> Self {
        Self {
            interval: 200,
            crash_ppm: 100_000,
            min_down: 50,
            max_down: 400,
            partition_ppm: 100_000,
            min_partition: 100,
            max_partition: 500,
        }
    }
}

/// Configuração da simulação.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SimConfig {
    /// Semente de toda a aleatoriedade.
    pub seed: u64,
    /// Rede.
    pub net: NetConfig,
    /// Disco de cada nó.
    pub disk: DiskConfig,
    /// Máximo de eventos pendentes.
    pub max_queued_events: usize,
    /// Máximo de eventos armazenados no traço.
    pub max_trace_events: usize,
}

impl Default for SimConfig {
    fn default() -> Self {
        Self {
            seed: 0,
            net: NetConfig::default(),
            disk: DiskConfig::default(),
            max_queued_events: 100_000,
            max_trace_events: 100_000,
        }
    }
}

impl SimConfig {
    /// Configuração padrão com a semente dada.
    pub fn with_seed(seed: u64) -> Self {
        Self {
            seed,
            ..Self::default()
        }
    }
}

/// Contadores da execução.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SimStats {
    /// Eventos processados.
    pub events: u64,
    /// Mensagens enviadas pelos atores.
    pub sent: u64,
    /// Mensagens entregues.
    pub delivered: u64,
    /// Mensagens descartadas.
    pub dropped: u64,
    /// Cópias duplicadas pela rede.
    pub duplicated: u64,
    /// Timers disparados.
    pub timers: u64,
    /// Crashes.
    pub crashes: u64,
    /// Reinicializações após crash.
    pub restarts: u64,
}

struct NodeSlot {
    factory: ActorFactory,
    actor: Option<Box<dyn Actor>>,
    disk: SimDisk,
    epoch: u64,
    crashable: bool,
    booted_once: bool,
}

enum Event {
    Boot(NodeId),
    Deliver {
        from: NodeId,
        to: NodeId,
        payload: Vec<u8>,
    },
    Timer {
        node: NodeId,
        epoch: u64,
        id: u64,
    },
    Chaos,
    Heal,
}

/// Simulação determinística completa.
pub struct Simulation {
    cfg: SimConfig,
    rng: SimRng,
    now: Time,
    queue: EventQueue<Event>,
    nodes: BTreeMap<NodeId, NodeSlot>,
    net: SimNetwork,
    trace: Trace,
    stats: SimStats,
    chaos: Option<ChaosConfig>,
    chaos_scheduled: bool,
    partition_active: bool,
}

impl std::fmt::Debug for Simulation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Simulation")
            .field("now", &self.now)
            .field("nodes", &self.nodes.len())
            .field("pending", &self.queue.len())
            .field("stats", &self.stats)
            .finish_non_exhaustive()
    }
}

impl Simulation {
    /// Cria a simulação validando a configuração.
    pub fn new(cfg: SimConfig) -> Result<Self> {
        cfg.disk.validate()?;
        let net = SimNetwork::new(cfg.net.clone())?;
        Ok(Self {
            rng: SimRng::new(cfg.seed),
            now: 0,
            queue: EventQueue::new(cfg.max_queued_events),
            nodes: BTreeMap::new(),
            net,
            trace: Trace::new(cfg.max_trace_events),
            stats: SimStats::default(),
            chaos: None,
            chaos_scheduled: false,
            partition_active: false,
            cfg,
        })
    }

    /// Registra um nó e agenda seu boot no instante atual.
    pub fn add_node(&mut self, id: NodeId, crashable: bool, factory: ActorFactory) -> Result<()> {
        if self.nodes.contains_key(&id) {
            return Err(SimError::DuplicateNode(id));
        }
        let disk = SimDisk::new(self.cfg.disk.clone())?;
        self.nodes.insert(
            id,
            NodeSlot {
                factory,
                actor: None,
                disk,
                epoch: 0,
                crashable,
                booted_once: false,
            },
        );
        self.queue.push(self.now, Event::Boot(id))
    }

    /// Tempo virtual atual.
    pub fn now(&self) -> Time {
        self.now
    }

    /// Contadores.
    pub fn stats(&self) -> SimStats {
        self.stats
    }

    /// Traço gravado.
    pub fn trace(&self) -> &Trace {
        &self.trace
    }

    /// Hash do traço (identidade da execução).
    pub fn trace_hash(&self) -> u64 {
        self.trace.hash()
    }

    /// Identificadores dos nós, em ordem.
    pub fn node_ids(&self) -> Vec<NodeId> {
        self.nodes.keys().copied().collect()
    }

    /// Indica se o nó está de pé.
    pub fn is_alive(&self, id: NodeId) -> bool {
        self.nodes.get(&id).is_some_and(|s| s.actor.is_some())
    }

    /// Disco do nó.
    pub fn disk(&self, id: NodeId) -> Option<&SimDisk> {
        self.nodes.get(&id).map(|s| &s.disk)
    }

    /// Métricas internas do ator (`None` se o nó está parado ou não existe).
    pub fn inspect(&self, id: NodeId) -> Option<Vec<(String, i64)>> {
        self.nodes
            .get(&id)
            .and_then(|s| s.actor.as_ref())
            .map(|a| a.inspect())
    }

    /// Liga (ou desliga, com `None`) a injeção aleatória de falhas.
    pub fn set_chaos(&mut self, chaos: Option<ChaosConfig>) -> Result<()> {
        if let Some(c) = &chaos {
            if c.crash_ppm > 1_000_000 || c.partition_ppm > 1_000_000 {
                return Err(SimError::InvalidConfig("ppm de caos > 1_000_000".into()));
            }
            if !self.chaos_scheduled {
                self.chaos_scheduled = true;
                self.queue
                    .push(self.now.saturating_add(c.interval.max(1)), Event::Chaos)?;
            }
        }
        self.chaos = chaos;
        Ok(())
    }

    /// Derruba o nó agora: estado volátil e timers somem; o disco sofre o crash.
    pub fn crash_node(&mut self, id: NodeId) -> Result<()> {
        let slot = self.nodes.get_mut(&id).ok_or(SimError::UnknownNode(id))?;
        if slot.actor.is_none() {
            return Ok(());
        }
        slot.actor = None;
        slot.epoch = slot.epoch.wrapping_add(1);
        let rep = slot.disk.crash(&mut self.rng);
        self.stats.crashes += 1;
        self.trace.record(TraceEvent::Crash {
            t: self.now,
            node: id,
            kept: rep.kept,
            torn: rep.torn,
            dropped: rep.dropped,
        });
        Ok(())
    }

    /// Agenda a reinicialização do nó no instante atual (ignorada se já está de pé).
    pub fn restart_node(&mut self, id: NodeId) -> Result<()> {
        if !self.nodes.contains_key(&id) {
            return Err(SimError::UnknownNode(id));
        }
        self.queue.push(self.now, Event::Boot(id))
    }

    /// Cria uma partição entre os grupos `a` e `b`.
    pub fn partition(&mut self, a: &[NodeId], b: &[NodeId]) {
        self.net.partition(a, b);
        self.trace.record(TraceEvent::Partition {
            t: self.now,
            a: a.to_vec(),
            b: b.to_vec(),
        });
    }

    /// Remove todas as partições.
    pub fn heal(&mut self) {
        self.net.heal();
        self.partition_active = false;
        self.trace.record(TraceEvent::Heal { t: self.now });
    }

    /// Desliga o caos, cura partições e reinicia nós parados.
    pub fn quiesce(&mut self) -> Result<()> {
        self.chaos = None;
        self.heal();
        let down: Vec<NodeId> = self
            .nodes
            .iter()
            .filter(|(_, s)| s.actor.is_none())
            .map(|(&i, _)| i)
            .collect();
        for id in down {
            self.restart_node(id)?;
        }
        Ok(())
    }

    /// Injeta uma mensagem externa pela rede simulada.
    pub fn send_external(&mut self, from: NodeId, to: NodeId, payload: Vec<u8>) -> Result<()> {
        if payload.len() > self.cfg.net.max_message_size {
            return Err(SimError::MessageTooLarge(payload.len()));
        }
        self.route(from, to, payload)
    }

    fn drop_msg(&mut self, from: NodeId, to: NodeId, reason: DropReason) {
        self.stats.dropped += 1;
        self.trace.record(TraceEvent::Drop {
            t: self.now,
            from,
            to,
            reason,
        });
    }

    fn route(&mut self, from: NodeId, to: NodeId, payload: Vec<u8>) -> Result<()> {
        self.stats.sent += 1;
        self.trace.record(TraceEvent::Send {
            t: self.now,
            from,
            to,
            fp: fingerprint(&payload),
        });
        if !self.nodes.contains_key(&to) {
            self.drop_msg(from, to, DropReason::NoSuchNode);
            return Ok(());
        }
        match self.net.plan(&mut self.rng, from, to) {
            Plan::Drop(r) => self.drop_msg(from, to, r),
            Plan::Deliver { delay, dup_delay } => {
                if let Some(d) = dup_delay {
                    self.stats.duplicated += 1;
                    self.trace.record(TraceEvent::Duplicate {
                        t: self.now,
                        from,
                        to,
                    });
                    self.queue.push(
                        self.now.saturating_add(d),
                        Event::Deliver {
                            from,
                            to,
                            payload: payload.clone(),
                        },
                    )?;
                }
                self.queue.push(
                    self.now.saturating_add(delay),
                    Event::Deliver { from, to, payload },
                )?;
            }
        }
        Ok(())
    }

    fn call_actor<F>(&mut self, node: NodeId, f: F) -> Result<()>
    where
        F: FnOnce(&mut dyn Actor, &mut Ctx<'_>),
    {
        let max_msg = self.cfg.net.max_message_size;
        let now = self.now;
        let mut effects: Vec<Effect> = Vec::new();
        let epoch;
        {
            let slot = self
                .nodes
                .get_mut(&node)
                .ok_or(SimError::UnknownNode(node))?;
            epoch = slot.epoch;
            let Some(actor) = slot.actor.as_mut() else {
                return Ok(());
            };
            let mut ctx = Ctx::new(
                node,
                now,
                &mut self.rng,
                &mut slot.disk,
                &mut effects,
                max_msg,
            );
            f(actor.as_mut(), &mut ctx);
        }
        for e in effects {
            match e {
                Effect::Send { to, payload } => self.route(node, to, payload)?,
                Effect::Timer { id, delay } => {
                    self.queue.push(
                        self.now.saturating_add(delay),
                        Event::Timer { node, epoch, id },
                    )?;
                }
                Effect::Note(text) => self.trace.record(TraceEvent::Note {
                    t: self.now,
                    node,
                    text,
                }),
            }
        }
        Ok(())
    }

    fn boot(&mut self, id: NodeId) -> Result<()> {
        let Some(slot) = self.nodes.get_mut(&id) else {
            return Ok(());
        };
        if slot.actor.is_some() {
            return Ok(());
        }
        let recovered = slot.booted_once;
        slot.actor = Some((slot.factory)(id));
        slot.booted_once = true;
        if recovered {
            self.stats.restarts += 1;
        }
        self.trace.record(TraceEvent::Boot {
            t: self.now,
            node: id,
            recovered,
        });
        self.call_actor(id, |a, c| a.on_start(c, recovered))
    }

    fn chaos_tick(&mut self) -> Result<()> {
        let Some(c) = self.chaos.clone() else {
            self.chaos_scheduled = false;
            return Ok(());
        };
        let victims: Vec<NodeId> = self
            .nodes
            .iter()
            .filter(|(_, s)| s.crashable && s.actor.is_some())
            .map(|(&i, _)| i)
            .collect();
        for id in victims {
            if self.rng.chance_ppm(c.crash_ppm) {
                self.crash_node(id)?;
                let d = self.rng.range(c.min_down, c.max_down.saturating_add(1));
                self.queue
                    .push(self.now.saturating_add(d), Event::Boot(id))?;
            }
        }
        if !self.partition_active && self.nodes.len() >= 2 && self.rng.chance_ppm(c.partition_ppm) {
            let mut ids = self.node_ids();
            self.rng.shuffle(&mut ids);
            let k = 1 + self.rng.below((ids.len() - 1) as u64) as usize;
            let (a, b) = ids.split_at(k);
            self.partition(a, b);
            self.partition_active = true;
            let d = self
                .rng
                .range(c.min_partition, c.max_partition.saturating_add(1));
            self.queue.push(self.now.saturating_add(d), Event::Heal)?;
        }
        self.queue
            .push(self.now.saturating_add(c.interval.max(1)), Event::Chaos)
    }

    /// Processa o próximo evento. Devolve `false` se a fila estava vazia.
    pub fn step(&mut self) -> Result<bool> {
        let Some((t, ev)) = self.queue.pop() else {
            return Ok(false);
        };
        self.now = self.now.max(t);
        self.stats.events += 1;
        match ev {
            Event::Boot(id) => self.boot(id)?,
            Event::Heal => self.heal(),
            Event::Chaos => self.chaos_tick()?,
            Event::Timer { node, epoch, id } => {
                let valid = self
                    .nodes
                    .get(&node)
                    .is_some_and(|s| s.epoch == epoch && s.actor.is_some());
                if valid {
                    self.stats.timers += 1;
                    self.trace.record(TraceEvent::Timer {
                        t: self.now,
                        node,
                        id,
                    });
                    self.call_actor(node, |a, c| a.on_timer(c, id))?;
                }
            }
            Event::Deliver { from, to, payload } => {
                if self.net.is_blocked(from, to) {
                    self.drop_msg(from, to, DropReason::Partition);
                } else if !self.is_alive(to) {
                    self.drop_msg(from, to, DropReason::NodeDown);
                } else {
                    self.stats.delivered += 1;
                    self.trace.record(TraceEvent::Deliver {
                        t: self.now,
                        from,
                        to,
                        fp: fingerprint(&payload),
                    });
                    self.call_actor(to, |a, c| a.on_message(c, from, &payload))?;
                }
            }
        }
        Ok(true)
    }

    /// Executa todos os eventos com tempo `<= t` e avança o relógio até `t`.
    /// Devolve o número de eventos processados.
    pub fn run_until(&mut self, t: Time) -> Result<u64> {
        let mut n = 0u64;
        while self.queue.peek_time().is_some_and(|pt| pt <= t) {
            self.step()?;
            n += 1;
        }
        self.now = self.now.max(t);
        Ok(n)
    }

    /// Executa até a fila esvaziar, com limite de `max_steps` eventos.
    /// Com caos ligado a fila nunca esvazia: use [`Simulation::run_until`].
    pub fn run_to_idle(&mut self, max_steps: u64) -> Result<u64> {
        let mut n = 0u64;
        while n < max_steps {
            if !self.step()? {
                return Ok(n);
            }
            n += 1;
        }
        if self.queue.is_empty() {
            Ok(n)
        } else {
            Err(SimError::LimitExceeded("passos até ficar ocioso"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    type Log = Arc<Mutex<Vec<(NodeId, Vec<u8>)>>>;

    /// Responde "pong" a qualquer mensagem e guarda o que recebeu.
    struct Echo {
        log: Log,
        ping: Option<NodeId>,
    }

    impl Actor for Echo {
        fn on_start(&mut self, ctx: &mut Ctx<'_>, _recovered: bool) {
            if let Some(p) = self.ping {
                let _ = ctx.send(p, b"ping".to_vec());
            }
        }
        fn on_message(&mut self, ctx: &mut Ctx<'_>, from: NodeId, payload: &[u8]) {
            if let Ok(mut l) = self.log.lock() {
                l.push((from, payload.to_vec()));
            }
            if payload == b"ping" {
                let _ = ctx.send(from, b"pong".to_vec());
            }
        }
        fn on_timer(&mut self, _ctx: &mut Ctx<'_>, _timer: u64) {}
    }

    fn par(cfg: SimConfig) -> (Simulation, Log, Log) {
        let l0: Log = Arc::default();
        let l1: Log = Arc::default();
        let mut sim = Simulation::new(cfg).unwrap();
        let (a, b) = (l0.clone(), l1.clone());
        sim.add_node(
            0,
            true,
            Box::new(move |_| {
                Box::new(Echo {
                    log: a.clone(),
                    ping: Some(1),
                })
            }),
        )
        .unwrap();
        sim.add_node(
            1,
            true,
            Box::new(move |_| {
                Box::new(Echo {
                    log: b.clone(),
                    ping: None,
                })
            }),
        )
        .unwrap();
        (sim, l0, l1)
    }

    #[test]
    fn ping_pong_funciona() {
        let (mut sim, l0, l1) = par(SimConfig::with_seed(1));
        sim.run_to_idle(1000).unwrap();
        assert_eq!(l1.lock().unwrap().len(), 1);
        assert_eq!(l0.lock().unwrap()[0].1, b"pong");
        assert_eq!(sim.stats().delivered, 2);
        assert!(sim.now() >= 2);
    }

    #[test]
    fn mesma_semente_mesmo_hash_e_semente_diferente_muda() {
        let cfg = |s| SimConfig {
            net: NetConfig::lossy(),
            ..SimConfig::with_seed(s)
        };
        let run = |s| {
            let (mut sim, _, _) = par(cfg(s));
            sim.run_until(500).unwrap();
            (sim.trace_hash(), sim.stats())
        };
        assert_eq!(run(3), run(3));
        let hashes: std::collections::BTreeSet<u64> = (0..8).map(|s| run(s).0).collect();
        assert!(hashes.len() > 1);
    }

    #[test]
    fn particao_derruba_mensagens() {
        let (mut sim, _, l1) = par(SimConfig::with_seed(1));
        sim.partition(&[0], &[1]);
        sim.run_to_idle(1000).unwrap();
        assert!(l1.lock().unwrap().is_empty());
        assert_eq!(sim.stats().dropped, 1);
        sim.heal();
        sim.send_external(0, 1, b"ping".to_vec()).unwrap();
        sim.run_to_idle(1000).unwrap();
        assert_eq!(l1.lock().unwrap().len(), 1);
    }

    #[test]
    fn no_parado_nao_recebe_e_reinicia() {
        let (mut sim, _, l1) = par(SimConfig::with_seed(1));
        sim.run_until(0).unwrap();
        sim.crash_node(1).unwrap();
        assert!(!sim.is_alive(1));
        assert!(sim.inspect(1).is_none());
        sim.run_to_idle(1000).unwrap();
        assert!(l1.lock().unwrap().is_empty());
        sim.restart_node(1).unwrap();
        sim.run_to_idle(1000).unwrap();
        assert!(sim.is_alive(1));
        assert_eq!(sim.stats().restarts, 1);
        assert_eq!(sim.stats().crashes, 1);
    }

    #[test]
    fn erros_de_api() {
        let (mut sim, _, _) = par(SimConfig::default());
        assert_eq!(sim.crash_node(9), Err(SimError::UnknownNode(9)));
        assert_eq!(sim.restart_node(9), Err(SimError::UnknownNode(9)));
        let r = sim.add_node(0, false, Box::new(|_| unreachable_actor()));
        assert_eq!(r, Err(SimError::DuplicateNode(0)));
        assert!(matches!(
            sim.send_external(0, 1, vec![0; 70_000]),
            Err(SimError::MessageTooLarge(_))
        ));
        sim.send_external(0, 77, vec![1]).unwrap();
        assert!(sim.disk(0).is_some() && sim.disk(9).is_none());
        let bad = SimConfig {
            net: NetConfig {
                min_latency: 9,
                max_latency: 1,
                ..NetConfig::default()
            },
            ..SimConfig::default()
        };
        assert!(Simulation::new(bad).is_err());
    }

    fn unreachable_actor() -> Box<dyn Actor> {
        Box::new(Echo {
            log: Arc::default(),
            ping: None,
        })
    }

    #[test]
    fn limites_de_fila_e_passos() {
        let cfg = SimConfig {
            max_queued_events: 1,
            ..SimConfig::default()
        };
        let mut sim = Simulation::new(cfg).unwrap();
        sim.add_node(0, false, Box::new(|_| unreachable_actor()))
            .unwrap();
        assert!(sim
            .add_node(1, false, Box::new(|_| unreachable_actor()))
            .is_err());
        let (mut sim, _, _) = par(SimConfig::with_seed(1));
        assert!(sim.run_to_idle(1).is_err());
    }

    #[test]
    fn caos_gera_crashes_e_quiesce_recupera() {
        let (mut sim, _, _) = par(SimConfig::with_seed(5));
        sim.set_chaos(Some(ChaosConfig {
            crash_ppm: 500_000,
            ..ChaosConfig::default()
        }))
        .unwrap();
        sim.run_until(3000).unwrap();
        assert!(sim.stats().crashes > 0);
        sim.quiesce().unwrap();
        sim.run_until(6000).unwrap();
        assert!(sim.is_alive(0) && sim.is_alive(1));
        assert!(sim
            .set_chaos(Some(ChaosConfig {
                crash_ppm: 2_000_000,
                ..ChaosConfig::default()
            }))
            .is_err());
    }
}
