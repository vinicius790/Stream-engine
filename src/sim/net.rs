//! Rede simulada: latência, perda, duplicação, reordenação e partições.

use std::collections::BTreeSet;

use super::rng::SimRng;
use super::{NodeId, Result, SimError, Time};

/// Motivo pelo qual uma mensagem foi descartada.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DropReason {
    /// Link bloqueado por partição.
    Partition,
    /// Perda aleatória.
    Random,
    /// Nó de destino estava parado.
    NodeDown,
    /// Destino inexistente.
    NoSuchNode,
}

impl DropReason {
    /// Código numérico estável (usado no hash do traço).
    pub fn code(self) -> u8 {
        match self {
            DropReason::Partition => 1,
            DropReason::Random => 2,
            DropReason::NodeDown => 3,
            DropReason::NoSuchNode => 4,
        }
    }
}

/// Parâmetros de falha/latência da rede (probabilidades em partes por milhão).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NetConfig {
    /// Latência mínima.
    pub min_latency: Time,
    /// Latência máxima (inclusive).
    pub max_latency: Time,
    /// Probabilidade de perda.
    pub drop_ppm: u32,
    /// Probabilidade de duplicação.
    pub dup_ppm: u32,
    /// Probabilidade de atraso extra (causa reordenação).
    pub reorder_ppm: u32,
    /// Atraso extra máximo quando há reordenação.
    pub reorder_extra: Time,
    /// Tamanho máximo de mensagem em bytes.
    pub max_message_size: usize,
}

impl Default for NetConfig {
    fn default() -> Self {
        Self {
            min_latency: 1,
            max_latency: 10,
            drop_ppm: 0,
            dup_ppm: 0,
            reorder_ppm: 0,
            reorder_extra: 50,
            max_message_size: 64 * 1024,
        }
    }
}

impl NetConfig {
    /// Verifica a coerência da configuração.
    pub fn validate(&self) -> Result<()> {
        if self.min_latency > self.max_latency {
            return Err(SimError::InvalidConfig("min_latency > max_latency".into()));
        }
        for (nome, v) in [
            ("drop_ppm", self.drop_ppm),
            ("dup_ppm", self.dup_ppm),
            ("reorder_ppm", self.reorder_ppm),
        ] {
            if v > 1_000_000 {
                return Err(SimError::InvalidConfig(format!("{nome} > 1_000_000")));
            }
        }
        Ok(())
    }

    /// Rede com perda, duplicação e reordenação moderadas.
    pub fn lossy() -> Self {
        Self {
            drop_ppm: 50_000,
            dup_ppm: 30_000,
            reorder_ppm: 100_000,
            ..Self::default()
        }
    }
}

/// Decisão da rede para uma mensagem enviada.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Plan {
    /// Mensagem descartada.
    Drop(DropReason),
    /// Entregar após `delay`; opcionalmente uma cópia após `dup_delay`.
    Deliver {
        /// Atraso da entrega principal.
        delay: Time,
        /// Atraso da cópia duplicada, se houver.
        dup_delay: Option<Time>,
    },
}

/// Rede simulada: configuração mais o conjunto de links bloqueados.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SimNetwork {
    cfg: NetConfig,
    blocked: BTreeSet<(NodeId, NodeId)>,
}

impl SimNetwork {
    /// Cria a rede validando a configuração.
    pub fn new(cfg: NetConfig) -> Result<Self> {
        cfg.validate()?;
        Ok(Self {
            cfg,
            blocked: BTreeSet::new(),
        })
    }

    /// Configuração atual.
    pub fn config(&self) -> &NetConfig {
        &self.cfg
    }

    /// Bloqueia todos os links entre os grupos `a` e `b` (nos dois sentidos).
    pub fn partition(&mut self, a: &[NodeId], b: &[NodeId]) {
        for &x in a {
            for &y in b {
                if x != y {
                    self.blocked.insert((x, y));
                    self.blocked.insert((y, x));
                }
            }
        }
    }

    /// Isola `node` de todos os `others`.
    pub fn isolate(&mut self, node: NodeId, others: &[NodeId]) {
        self.partition(&[node], others);
    }

    /// Remove todas as partições.
    pub fn heal(&mut self) {
        self.blocked.clear();
    }

    /// Indica se o link `from -> to` está bloqueado.
    pub fn is_blocked(&self, from: NodeId, to: NodeId) -> bool {
        self.blocked.contains(&(from, to))
    }

    /// Número de links direcionais bloqueados.
    pub fn blocked_links(&self) -> usize {
        self.blocked.len()
    }

    fn latency(&self, rng: &mut SimRng) -> Time {
        let mut d = rng.range(self.cfg.min_latency, self.cfg.max_latency.saturating_add(1));
        if rng.chance_ppm(self.cfg.reorder_ppm) {
            d = d.saturating_add(rng.range(1, self.cfg.reorder_extra.saturating_add(1)));
        }
        d
    }

    /// Decide o destino de uma mensagem `from -> to`.
    pub fn plan(&self, rng: &mut SimRng, from: NodeId, to: NodeId) -> Plan {
        if self.is_blocked(from, to) {
            return Plan::Drop(DropReason::Partition);
        }
        if rng.chance_ppm(self.cfg.drop_ppm) {
            return Plan::Drop(DropReason::Random);
        }
        let delay = self.latency(rng);
        let dup_delay = if rng.chance_ppm(self.cfg.dup_ppm) {
            Some(self.latency(rng))
        } else {
            None
        };
        Plan::Deliver { delay, dup_delay }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entrega_dentro_da_faixa_de_latencia() {
        let net = SimNetwork::new(NetConfig::default()).unwrap();
        let mut rng = SimRng::new(1);
        for _ in 0..200 {
            match net.plan(&mut rng, 1, 2) {
                Plan::Deliver { delay, dup_delay } => {
                    assert!((1..=10).contains(&delay));
                    assert!(dup_delay.is_none());
                }
                Plan::Drop(_) => panic!("não deveria descartar"),
            }
        }
    }

    #[test]
    fn particao_bloqueia_nos_dois_sentidos_e_heal_remove() {
        let mut net = SimNetwork::default();
        net.partition(&[1, 2], &[3]);
        assert!(net.is_blocked(1, 3) && net.is_blocked(3, 1) && net.is_blocked(2, 3));
        assert!(!net.is_blocked(1, 2));
        assert_eq!(net.blocked_links(), 4);
        let mut rng = SimRng::new(1);
        assert_eq!(net.plan(&mut rng, 1, 3), Plan::Drop(DropReason::Partition));
        net.heal();
        assert_eq!(net.blocked_links(), 0);
        assert!(matches!(net.plan(&mut rng, 1, 3), Plan::Deliver { .. }));
    }

    #[test]
    fn isolate_ignora_auto_link() {
        let mut net = SimNetwork::default();
        net.isolate(1, &[1, 2]);
        assert!(net.is_blocked(1, 2));
        assert!(!net.is_blocked(1, 1));
    }

    #[test]
    fn perda_total_e_duplicacao_total() {
        let cfg = NetConfig {
            drop_ppm: 1_000_000,
            ..NetConfig::default()
        };
        let net = SimNetwork::new(cfg).unwrap();
        let mut rng = SimRng::new(2);
        assert_eq!(net.plan(&mut rng, 1, 2), Plan::Drop(DropReason::Random));
        let cfg = NetConfig {
            dup_ppm: 1_000_000,
            ..NetConfig::default()
        };
        let net = SimNetwork::new(cfg).unwrap();
        assert!(matches!(
            net.plan(&mut rng, 1, 2),
            Plan::Deliver {
                dup_delay: Some(_),
                ..
            }
        ));
    }

    #[test]
    fn reordenacao_aumenta_latencia_maxima() {
        let cfg = NetConfig {
            reorder_ppm: 1_000_000,
            reorder_extra: 100,
            ..NetConfig::default()
        };
        let net = SimNetwork::new(cfg).unwrap();
        let mut rng = SimRng::new(3);
        let max = (0..500)
            .filter_map(|_| match net.plan(&mut rng, 1, 2) {
                Plan::Deliver { delay, .. } => Some(delay),
                Plan::Drop(_) => None,
            })
            .max()
            .unwrap();
        assert!(max > 10 && max <= 110);
    }

    #[test]
    fn valida_configuracao() {
        let ruim = NetConfig {
            min_latency: 5,
            max_latency: 1,
            ..NetConfig::default()
        };
        assert!(SimNetwork::new(ruim).is_err());
        let ruim = NetConfig {
            drop_ppm: 2_000_000,
            ..NetConfig::default()
        };
        assert!(ruim.validate().is_err());
        assert!(NetConfig::lossy().validate().is_ok());
    }

    #[test]
    fn codigos_de_motivo_sao_distintos() {
        let codes = [
            DropReason::Partition,
            DropReason::Random,
            DropReason::NodeDown,
            DropReason::NoSuchNode,
        ]
        .map(DropReason::code);
        let set: BTreeSet<u8> = codes.into_iter().collect();
        assert_eq!(set.len(), 4);
    }
}
