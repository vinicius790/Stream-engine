//! Gravação do traço da simulação e hash para replay por semente.
//!
//! O hash cobre *todos* os eventos (mesmo os que excedem o limite de
//! armazenamento), então duas execuções só têm o mesmo hash se foram
//! idênticas do início ao fim.

use super::net::DropReason;
use super::{NodeId, Time};

const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

/// Impressão digital FNV-1a de 64 bits de um bloco de bytes.
pub fn fingerprint(bytes: &[u8]) -> u64 {
    let mut h = FNV_OFFSET;
    for &b in bytes {
        h ^= u64::from(b);
        h = h.wrapping_mul(FNV_PRIME);
    }
    h
}

/// Evento registrado no traço.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TraceEvent {
    /// Nó iniciado (ou reiniciado, se `recovered`).
    Boot {
        /// Instante.
        t: Time,
        /// Nó.
        node: NodeId,
        /// Verdadeiro se é uma reinicialização após crash.
        recovered: bool,
    },
    /// Mensagem enviada.
    Send {
        /// Instante.
        t: Time,
        /// Origem.
        from: NodeId,
        /// Destino.
        to: NodeId,
        /// Impressão digital do conteúdo.
        fp: u64,
    },
    /// Mensagem descartada.
    Drop {
        /// Instante.
        t: Time,
        /// Origem.
        from: NodeId,
        /// Destino.
        to: NodeId,
        /// Motivo.
        reason: DropReason,
    },
    /// Mensagem duplicada pela rede.
    Duplicate {
        /// Instante.
        t: Time,
        /// Origem.
        from: NodeId,
        /// Destino.
        to: NodeId,
    },
    /// Mensagem entregue.
    Deliver {
        /// Instante.
        t: Time,
        /// Origem.
        from: NodeId,
        /// Destino.
        to: NodeId,
        /// Impressão digital do conteúdo.
        fp: u64,
    },
    /// Timer disparado.
    Timer {
        /// Instante.
        t: Time,
        /// Nó.
        node: NodeId,
        /// Identificador do timer.
        id: u64,
    },
    /// Crash de um nó.
    Crash {
        /// Instante.
        t: Time,
        /// Nó.
        node: NodeId,
        /// Resumo do disco: mantidas, rasgadas e perdidas.
        kept: u32,
        /// Escritas rasgadas.
        torn: u32,
        /// Operações perdidas.
        dropped: u32,
    },
    /// Partição de rede criada.
    Partition {
        /// Instante.
        t: Time,
        /// Primeiro grupo.
        a: Vec<NodeId>,
        /// Segundo grupo.
        b: Vec<NodeId>,
    },
    /// Partições removidas.
    Heal {
        /// Instante.
        t: Time,
    },
    /// Nota livre emitida por um ator.
    Note {
        /// Instante.
        t: Time,
        /// Nó.
        node: NodeId,
        /// Texto.
        text: String,
    },
}

fn put(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}

impl TraceEvent {
    /// Codificação canônica usada no hash.
    pub fn encode(&self, out: &mut Vec<u8>) {
        match self {
            TraceEvent::Boot { t, node, recovered } => {
                out.push(1);
                put(out, *t);
                put(out, u64::from(*node));
                out.push(u8::from(*recovered));
            }
            TraceEvent::Send { t, from, to, fp } => {
                out.push(2);
                put(out, *t);
                put(out, u64::from(*from));
                put(out, u64::from(*to));
                put(out, *fp);
            }
            TraceEvent::Drop {
                t,
                from,
                to,
                reason,
            } => {
                out.push(3);
                put(out, *t);
                put(out, u64::from(*from));
                put(out, u64::from(*to));
                out.push(reason.code());
            }
            TraceEvent::Duplicate { t, from, to } => {
                out.push(4);
                put(out, *t);
                put(out, u64::from(*from));
                put(out, u64::from(*to));
            }
            TraceEvent::Deliver { t, from, to, fp } => {
                out.push(5);
                put(out, *t);
                put(out, u64::from(*from));
                put(out, u64::from(*to));
                put(out, *fp);
            }
            TraceEvent::Timer { t, node, id } => {
                out.push(6);
                put(out, *t);
                put(out, u64::from(*node));
                put(out, *id);
            }
            TraceEvent::Crash {
                t,
                node,
                kept,
                torn,
                dropped,
            } => {
                out.push(7);
                put(out, *t);
                put(out, u64::from(*node));
                put(out, u64::from(*kept));
                put(out, u64::from(*torn));
                put(out, u64::from(*dropped));
            }
            TraceEvent::Partition { t, a, b } => {
                out.push(8);
                put(out, *t);
                put(out, a.len() as u64);
                for &x in a {
                    put(out, u64::from(x));
                }
                put(out, b.len() as u64);
                for &x in b {
                    put(out, u64::from(x));
                }
            }
            TraceEvent::Heal { t } => {
                out.push(9);
                put(out, *t);
            }
            TraceEvent::Note { t, node, text } => {
                out.push(10);
                put(out, *t);
                put(out, u64::from(*node));
                put(out, text.len() as u64);
                out.extend_from_slice(text.as_bytes());
            }
        }
    }
}

/// Traço: hash corrente de todos os eventos + armazenamento limitado dos primeiros.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Trace {
    cap: usize,
    events: Vec<TraceEvent>,
    hash: u64,
    total: u64,
}

impl Default for Trace {
    fn default() -> Self {
        Self::new(100_000)
    }
}

impl Trace {
    /// Cria um traço que armazena no máximo `cap` eventos (o hash cobre todos).
    pub fn new(cap: usize) -> Self {
        Self {
            cap,
            events: Vec::new(),
            hash: FNV_OFFSET,
            total: 0,
        }
    }

    /// Registra um evento.
    pub fn record(&mut self, ev: TraceEvent) {
        let mut buf = Vec::with_capacity(48);
        ev.encode(&mut buf);
        for b in buf {
            self.hash ^= u64::from(b);
            self.hash = self.hash.wrapping_mul(FNV_PRIME);
        }
        self.total = self.total.saturating_add(1);
        if self.events.len() < self.cap {
            self.events.push(ev);
        }
    }

    /// Hash de 64 bits de todos os eventos registrados.
    pub fn hash(&self) -> u64 {
        self.hash
    }

    /// Total de eventos registrados (inclusive os não armazenados).
    pub fn total(&self) -> u64 {
        self.total
    }

    /// Eventos armazenados (os primeiros `cap`).
    pub fn events(&self) -> &[TraceEvent] {
        &self.events
    }

    /// Quantos eventos não couberam no armazenamento.
    pub fn truncated(&self) -> u64 {
        self.total.saturating_sub(self.events.len() as u64)
    }

    /// Índice do primeiro evento armazenado que difere de `other`, se houver.
    pub fn first_divergence(&self, other: &Trace) -> Option<usize> {
        let n = self.events.len().min(other.events.len());
        for i in 0..n {
            if self.events[i] != other.events[i] {
                return Some(i);
            }
        }
        if self.events.len() != other.events.len() {
            return Some(n);
        }
        None
    }

    /// Representação textual (um evento por linha) para depuração.
    pub fn render(&self) -> String {
        let mut s = String::new();
        for ev in &self.events {
            s.push_str(&format!("{ev:?}\n"));
        }
        s
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ev(t: Time) -> TraceEvent {
        TraceEvent::Timer { t, node: 1, id: 2 }
    }

    #[test]
    fn fingerprint_conhecido() {
        assert_eq!(fingerprint(b""), FNV_OFFSET);
        assert_eq!(fingerprint(b"a"), 0xaf63_dc4c_8601_ec8c);
        assert_ne!(fingerprint(b"ab"), fingerprint(b"ba"));
    }

    #[test]
    fn hash_depende_de_conteudo_e_ordem() {
        let mut a = Trace::new(10);
        let mut b = Trace::new(10);
        a.record(ev(1));
        a.record(ev(2));
        b.record(ev(1));
        b.record(ev(2));
        assert_eq!(a.hash(), b.hash());
        let mut c = Trace::new(10);
        c.record(ev(2));
        c.record(ev(1));
        assert_ne!(a.hash(), c.hash());
        assert_eq!(a.total(), 2);
    }

    #[test]
    fn hash_cobre_eventos_alem_do_limite() {
        let mut a = Trace::new(1);
        let mut b = Trace::new(1);
        for t in 0..5 {
            a.record(ev(t));
            b.record(ev(t));
        }
        b.record(ev(99));
        assert_eq!(a.events().len(), 1);
        assert_eq!(a.truncated(), 4);
        assert_ne!(a.hash(), b.hash());
    }

    #[test]
    fn divergencia_e_render() {
        let mut a = Trace::new(10);
        let mut b = Trace::new(10);
        a.record(ev(1));
        b.record(ev(1));
        assert_eq!(a.first_divergence(&b), None);
        a.record(ev(2));
        assert_eq!(a.first_divergence(&b), Some(1));
        b.record(ev(3));
        assert_eq!(a.first_divergence(&b), Some(1));
        assert!(a.render().contains("Timer"));
    }

    #[test]
    fn todas_as_variantes_codificam_de_forma_distinta() {
        let evs = vec![
            TraceEvent::Boot {
                t: 1,
                node: 1,
                recovered: true,
            },
            TraceEvent::Send {
                t: 1,
                from: 1,
                to: 2,
                fp: 3,
            },
            TraceEvent::Drop {
                t: 1,
                from: 1,
                to: 2,
                reason: DropReason::Random,
            },
            TraceEvent::Duplicate {
                t: 1,
                from: 1,
                to: 2,
            },
            TraceEvent::Deliver {
                t: 1,
                from: 1,
                to: 2,
                fp: 3,
            },
            TraceEvent::Timer {
                t: 1,
                node: 1,
                id: 2,
            },
            TraceEvent::Crash {
                t: 1,
                node: 1,
                kept: 1,
                torn: 0,
                dropped: 2,
            },
            TraceEvent::Partition {
                t: 1,
                a: vec![1],
                b: vec![2, 3],
            },
            TraceEvent::Heal { t: 1 },
            TraceEvent::Note {
                t: 1,
                node: 1,
                text: "x".into(),
            },
        ];
        let mut seen = std::collections::BTreeSet::new();
        for e in &evs {
            let mut buf = Vec::new();
            e.encode(&mut buf);
            assert!(seen.insert(buf));
        }
    }
}
