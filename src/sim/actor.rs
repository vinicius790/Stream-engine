//! Atores: processos simulados e o contexto que lhes dá acesso ao "mundo".

use super::disk::SimDisk;
use super::rng::SimRng;
use super::{NodeId, Result, SimError, Time};

/// Efeito colateral pedido por um ator durante um callback.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Effect {
    Send { to: NodeId, payload: Vec<u8> },
    Timer { id: u64, delay: Time },
    Note(String),
}

/// Máximo de efeitos (envios, timers, notas) por callback.
pub(crate) const MAX_EFFECTS: usize = 4096;

/// Contexto passado aos callbacks de um ator.
///
/// Todo acesso a tempo, rede, disco e aleatoriedade passa por aqui, o que
/// garante determinismo: o ator nunca toca o relógio ou o SO diretamente.
pub struct Ctx<'a> {
    node: NodeId,
    now: Time,
    rng: &'a mut SimRng,
    disk: &'a mut SimDisk,
    effects: &'a mut Vec<Effect>,
    max_message_size: usize,
}

impl<'a> Ctx<'a> {
    pub(crate) fn new(
        node: NodeId,
        now: Time,
        rng: &'a mut SimRng,
        disk: &'a mut SimDisk,
        effects: &'a mut Vec<Effect>,
        max_message_size: usize,
    ) -> Self {
        Self {
            node,
            now,
            rng,
            disk,
            effects,
            max_message_size,
        }
    }

    /// Identificador do nó corrente.
    pub fn node(&self) -> NodeId {
        self.node
    }

    /// Tempo virtual atual.
    pub fn now(&self) -> Time {
        self.now
    }

    fn push(&mut self, e: Effect) -> Result<()> {
        if self.effects.len() >= MAX_EFFECTS {
            return Err(SimError::LimitExceeded("efeitos por callback"));
        }
        self.effects.push(e);
        Ok(())
    }

    /// Envia `payload` ao nó `to` pela rede simulada (pode ser perdida etc.).
    pub fn send(&mut self, to: NodeId, payload: Vec<u8>) -> Result<()> {
        if payload.len() > self.max_message_size {
            return Err(SimError::MessageTooLarge(payload.len()));
        }
        self.push(Effect::Send { to, payload })
    }

    /// Agenda `on_timer(id)` daqui a `delay` ticks. Timers morrem com um crash.
    pub fn set_timer(&mut self, id: u64, delay: Time) -> Result<()> {
        self.push(Effect::Timer { id, delay })
    }

    /// Registra uma nota livre no traço.
    pub fn note(&mut self, text: impl Into<String>) -> Result<()> {
        self.push(Effect::Note(text.into()))
    }

    /// Valor aleatório determinístico em `[0, n)`.
    pub fn rand_below(&mut self, n: u64) -> u64 {
        self.rng.below(n)
    }

    /// Valor aleatório determinístico de 64 bits.
    pub fn rand_u64(&mut self) -> u64 {
        self.rng.next_u64()
    }

    /// Lê o conteúdo visível de um arquivo do disco do nó.
    pub fn disk_read(&self, file: &str) -> Vec<u8> {
        self.disk.read(file)
    }

    /// Tamanho visível de um arquivo.
    pub fn disk_len(&self, file: &str) -> usize {
        self.disk.len(file)
    }

    /// Escreve em um offset do arquivo (volátil até `disk_sync`).
    pub fn disk_write(&mut self, file: &str, offset: usize, data: &[u8]) -> Result<()> {
        self.disk.write(file, offset, data)
    }

    /// Acrescenta ao fim do arquivo; devolve o offset.
    pub fn disk_append(&mut self, file: &str, data: &[u8]) -> Result<usize> {
        self.disk.append(file, data)
    }

    /// Redimensiona o arquivo.
    pub fn disk_truncate(&mut self, file: &str, len: usize) -> Result<()> {
        self.disk.truncate(file, len)
    }

    /// Pede durabilidade (fsync). O disco simulado pode "mentir".
    pub fn disk_sync(&mut self, file: &str) {
        self.disk.sync(file, self.rng);
    }
}

/// Processo simulado. Todo estado do ator é volátil: um crash o descarta e a
/// fábrica cria uma instância nova, que deve se recuperar a partir do disco.
pub trait Actor: Send {
    /// Chamado na inicialização; `recovered` é verdadeiro após um crash.
    fn on_start(&mut self, ctx: &mut Ctx<'_>, recovered: bool);

    /// Chamado quando uma mensagem é entregue.
    fn on_message(&mut self, ctx: &mut Ctx<'_>, from: NodeId, payload: &[u8]);

    /// Chamado quando um timer agendado dispara.
    fn on_timer(&mut self, ctx: &mut Ctx<'_>, timer: u64);

    /// Métricas internas para checagem de invariantes (nome, valor).
    fn inspect(&self) -> Vec<(String, i64)> {
        Vec::new()
    }
}
