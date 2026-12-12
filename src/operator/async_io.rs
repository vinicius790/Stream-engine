//! Async I/O didático (estilo Flink `AsyncDataStream`), **síncrono e determinístico**.
//!
//! A engine não usa runtime assíncrono: a latência de cada requisição externa é
//! simulada por um **relógio lógico** em *ticks*. Uma [`AsyncLookup`] informa, ao
//! iniciar a requisição, em quantos ticks ela completa ([`ready_after`]) ou que
//! ela nunca completa ([`never()`]); o [`AsyncIo`] avança o relógio e emite os
//! resultados conforme o [`OutputMode`].
//!
//! # Semântica
//! - **Capacidade / backpressure**: no máximo `capacity` requisições ocupam a
//!   fila ao mesmo tempo (inclusive as já completas que aguardam emissão no modo
//!   ordenado). `submit` com a fila cheia devolve [`Backpressure`] com o input,
//!   para o chamador reter e reenviar após avançar o relógio.
//! - **Timeout**: uma requisição que não completa em menos de `timeout` ticks é
//!   resolvida como [`AsyncResult::Timeout`] exatamente em `início + timeout`.
//!   Uma conclusão com latência `< timeout` sempre vence.
//! - [`OutputMode::Ordered`]: emite na ordem de submissão e **nunca** ultrapassa
//!   uma cabeça ainda não resolvida (resultados prontos atrás dela esperam).
//! - [`OutputMode::Unordered`]: emite assim que cada requisição resolve
//!   (empates pelo instante de resolução seguem a ordem de submissão).

use std::collections::VecDeque;
use std::fmt;

/// Latência simulada: requisição completa `ticks` após iniciada.
///
/// `ready_after(0)` completa no mesmo tick (emitida no próximo `poll`).
#[inline]
pub fn ready_after(ticks: u64) -> Option<u64> {
    Some(ticks)
}

/// Latência simulada de uma requisição que nunca completa (sempre expira).
#[inline]
pub fn never() -> Option<u64> {
    None
}

/// Cliente externo simulado consultado pelo [`AsyncIo`].
pub trait AsyncLookup<I> {
    /// Valor produzido quando a requisição completa.
    type Output;

    /// Dispara a requisição para `input` e devolve sua latência em ticks
    /// (`Some(n)`, ver [`ready_after`]) ou `None` se ela nunca completa ([`never()`]).
    fn start(&mut self, input: &I) -> Option<u64>;

    /// Produz o resultado de uma requisição que completou antes do timeout.
    fn complete(&mut self, input: &I) -> Self::Output;
}

/// Adaptador por closures: `(latência, resultado)`.
impl<I, O, S, C> AsyncLookup<I> for (S, C)
where
    S: FnMut(&I) -> Option<u64>,
    C: FnMut(&I) -> O,
{
    type Output = O;

    fn start(&mut self, input: &I) -> Option<u64> {
        (self.0)(input)
    }

    fn complete(&mut self, input: &I) -> O {
        (self.1)(input)
    }
}

/// Ordem de emissão dos resultados.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
pub enum OutputMode {
    /// Ordem de submissão (cabeça incompleta bloqueia a emissão).
    #[default]
    Ordered,
    /// Ordem de conclusão.
    Unordered,
}

/// Resultado de uma requisição assíncrona.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AsyncResult<O> {
    /// A requisição completou dentro do prazo.
    Completed(O),
    /// A requisição não completou em `timeout` ticks.
    Timeout,
}

impl<O> AsyncResult<O> {
    /// `true` se a requisição expirou.
    pub fn is_timeout(&self) -> bool {
        matches!(self, AsyncResult::Timeout)
    }

    /// Referência ao valor, se completou.
    pub fn completed(&self) -> Option<&O> {
        match self {
            AsyncResult::Completed(v) => Some(v),
            AsyncResult::Timeout => None,
        }
    }

    /// Consome e devolve o valor, se completou.
    pub fn into_option(self) -> Option<O> {
        match self {
            AsyncResult::Completed(v) => Some(v),
            AsyncResult::Timeout => None,
        }
    }
}

/// Recusa por fila cheia: devolve o input para o chamador reter e reenviar.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Backpressure<I> {
    /// Input recusado.
    pub input: I,
    /// Capacidade (requisições em voo) atingida.
    pub capacity: usize,
}

impl<I> Backpressure<I> {
    /// Recupera o input recusado.
    pub fn into_inner(self) -> I {
        self.input
    }
}

impl<I> fmt::Display for Backpressure<I> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "async I/O: capacidade de {} requisições em voo atingida",
            self.capacity
        )
    }
}

impl<I: fmt::Debug> std::error::Error for Backpressure<I> {}

/// Requisição na fila; o desfecho (conclusão ou timeout) é decidido no início.
#[derive(Debug)]
struct Entry<I> {
    input: I,
    /// Tick em que a requisição resolve.
    resolve_at: u64,
    timed_out: bool,
}

/// Operador de Async I/O com capacidade limitada, timeout e modo de saída.
#[derive(Debug)]
pub struct AsyncIo<I, L> {
    lookup: L,
    mode: OutputMode,
    capacity: usize,
    timeout: u64,
    now: u64,
    queue: VecDeque<Entry<I>>,
    completed: u64,
    timeouts: u64,
    rejected: u64,
}

impl<I, L: AsyncLookup<I>> AsyncIo<I, L> {
    /// Cria o operador.
    ///
    /// # Panics
    /// Se `capacity == 0` ou `timeout == 0`.
    pub fn new(lookup: L, mode: OutputMode, capacity: usize, timeout: u64) -> Self {
        assert!(capacity > 0, "capacity must be > 0");
        assert!(timeout > 0, "timeout must be > 0");
        Self {
            lookup,
            mode,
            capacity,
            timeout,
            now: 0,
            queue: VecDeque::with_capacity(capacity),
            completed: 0,
            timeouts: 0,
            rejected: 0,
        }
    }

    /// Tick atual do relógio lógico.
    pub fn now(&self) -> u64 {
        self.now
    }

    /// Modo de saída configurado.
    pub fn mode(&self) -> OutputMode {
        self.mode
    }

    /// Capacidade máxima de requisições na fila.
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Requisições ocupando a fila (em voo ou aguardando emissão ordenada).
    pub fn in_flight(&self) -> usize {
        self.queue.len()
    }

    /// `true` se não houver requisições pendentes.
    pub fn is_idle(&self) -> bool {
        self.queue.is_empty()
    }

    /// `true` se um novo `submit` seria recusado.
    pub fn is_full(&self) -> bool {
        self.queue.len() >= self.capacity
    }

    /// Total de resultados `Completed` emitidos.
    pub fn completed_count(&self) -> u64 {
        self.completed
    }

    /// Total de resultados `Timeout` emitidos.
    pub fn timeout_count(&self) -> u64 {
        self.timeouts
    }

    /// Total de submissões recusadas por backpressure.
    pub fn rejected_count(&self) -> u64 {
        self.rejected
    }

    /// Dispara uma requisição no tick atual.
    ///
    /// Com a fila cheia, devolve `Err(Backpressure)` contendo o input.
    pub fn submit(&mut self, input: I) -> Result<(), Backpressure<I>> {
        if self.is_full() {
            self.rejected += 1;
            return Err(Backpressure {
                input,
                capacity: self.capacity,
            });
        }
        let (resolve_at, timed_out) = match self.lookup.start(&input) {
            Some(ticks) if ticks < self.timeout => (self.now.saturating_add(ticks), false),
            _ => (self.now.saturating_add(self.timeout), true),
        };
        self.queue.push_back(Entry {
            input,
            resolve_at,
            timed_out,
        });
        Ok(())
    }

    /// Avança o relógio em `ticks` e emite o que ficou pronto.
    pub fn advance(&mut self, ticks: u64) -> Vec<(I, AsyncResult<L::Output>)> {
        self.now = self.now.saturating_add(ticks);
        self.poll()
    }

    /// Emite, sem avançar o relógio, os resultados já resolvidos permitidos pelo modo.
    pub fn poll(&mut self) -> Vec<(I, AsyncResult<L::Output>)> {
        let now = self.now;
        let ready: Vec<Entry<I>> = match self.mode {
            OutputMode::Ordered => {
                let mut ready = Vec::new();
                while self.queue.front().is_some_and(|e| e.resolve_at <= now) {
                    if let Some(e) = self.queue.pop_front() {
                        ready.push(e);
                    }
                }
                ready
            }
            OutputMode::Unordered => {
                let (mut ready, pending): (Vec<_>, Vec<_>) =
                    self.queue.drain(..).partition(|e| e.resolve_at <= now);
                self.queue = pending.into();
                // Estável: empates mantêm a ordem de submissão.
                ready.sort_by_key(|e| e.resolve_at);
                ready
            }
        };
        ready.into_iter().map(|e| self.finish(e)).collect()
    }

    /// Avança o relógio até resolver todas as requisições pendentes e as emite.
    /// Termina sempre: toda requisição resolve em no máximo `timeout` ticks.
    pub fn flush(&mut self) -> Vec<(I, AsyncResult<L::Output>)> {
        if let Some(last) = self.queue.iter().map(|e| e.resolve_at).max() {
            self.now = self.now.max(last);
        }
        self.poll()
    }

    /// Processa uma sequência inteira: quando a fila enche, retém o input e
    /// avança o relógio 1 tick por vez até liberar espaço; ao final, `flush`.
    pub fn process_all(
        &mut self,
        inputs: impl IntoIterator<Item = I>,
    ) -> Vec<(I, AsyncResult<L::Output>)> {
        let mut out = Vec::new();
        for input in inputs {
            let mut pending = input;
            loop {
                out.extend(self.poll());
                match self.submit(pending) {
                    Ok(()) => break,
                    Err(bp) => {
                        pending = bp.into_inner();
                        out.extend(self.advance(1));
                    }
                }
            }
        }
        out.extend(self.flush());
        out
    }

    /// Captura um snapshot da fila em voo e do relógio lógico do `AsyncIo`.
    pub fn capture_snapshot(&self) -> AsyncIoSnapshot<I>
    where
        I: Clone,
    {
        AsyncIoSnapshot {
            mode: self.mode,
            capacity: self.capacity,
            timeout: self.timeout,
            now: self.now,
            completed: self.completed,
            timeouts: self.timeouts,
            rejected: self.rejected,
            queue: self
                .queue
                .iter()
                .map(|e| AsyncEntrySnapshot {
                    input: e.input.clone(),
                    resolve_at: e.resolve_at,
                    timed_out: e.timed_out,
                })
                .collect(),
        }
    }

    /// Restaura a fila em voo e o relógio lógico do `AsyncIo`.
    pub fn restore_snapshot(&mut self, snapshot: &AsyncIoSnapshot<I>) -> crate::error::Result<()>
    where
        I: Clone,
    {
        if snapshot.queue.len() > self.capacity {
            return Err(crate::error::StreamError::Checkpoint(format!(
                "async_io snapshot excede capacidade: {} > {}",
                snapshot.queue.len(),
                self.capacity
            )));
        }
        self.mode = snapshot.mode;
        self.now = snapshot.now;
        self.completed = snapshot.completed;
        self.timeouts = snapshot.timeouts;
        self.rejected = snapshot.rejected;
        self.queue = snapshot
            .queue
            .iter()
            .map(|e| Entry {
                input: e.input.clone(),
                resolve_at: e.resolve_at,
                timed_out: e.timed_out,
            })
            .collect();
        Ok(())
    }

    fn finish(&mut self, e: Entry<I>) -> (I, AsyncResult<L::Output>) {
        if e.timed_out {
            self.timeouts += 1;
            (e.input, AsyncResult::Timeout)
        } else {
            self.completed += 1;
            let v = self.lookup.complete(&e.input);
            (e.input, AsyncResult::Completed(v))
        }
    }
}


/// Entrada serializável da fila de [`AsyncIo`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct AsyncEntrySnapshot<I> {
    pub input: I,
    pub resolve_at: u64,
    pub timed_out: bool,
}

/// Snapshot serializável completo de [`AsyncIo`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct AsyncIoSnapshot<I> {
    pub mode: OutputMode,
    pub capacity: usize,
    pub timeout: u64,
    pub now: u64,
    pub completed: u64,
    pub timeouts: u64,
    pub rejected: u64,
    pub queue: Vec<AsyncEntrySnapshot<I>>,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Latência = valor do input (`u64::MAX` = nunca); resultado = input * 10.
    fn lookup() -> impl AsyncLookup<u64, Output = u64> {
        (
            |x: &u64| {
                if *x == u64::MAX {
                    never()
                } else {
                    ready_after(*x)
                }
            },
            |x: &u64| x * 10,
        )
    }

    fn inputs(out: &[(u64, AsyncResult<u64>)]) -> Vec<u64> {
        out.iter().map(|(i, _)| *i).collect()
    }

    #[test]
    fn ordered_waits_for_head() {
        let mut io = AsyncIo::new(lookup(), OutputMode::Ordered, 4, 100);
        io.submit(5).unwrap();
        io.submit(1).unwrap();
        io.submit(2).unwrap();
        // t=2: "1" e "2" prontos, mas a cabeça "5" não → nada sai.
        assert!(io.advance(2).is_empty());
        assert_eq!(io.in_flight(), 3);
        // t=5: cabeça resolve e libera os de trás, na ordem de submissão.
        let out = io.advance(3);
        assert_eq!(inputs(&out), vec![5, 1, 2]);
        assert_eq!(out[0].1, AsyncResult::Completed(50));
        assert!(io.is_idle());
    }

    #[test]
    fn unordered_emits_when_ready() {
        let mut io = AsyncIo::new(lookup(), OutputMode::Unordered, 4, 100);
        io.submit(5).unwrap();
        io.submit(1).unwrap();
        io.submit(3).unwrap();
        assert_eq!(inputs(&io.advance(1)), vec![1]);
        assert_eq!(inputs(&io.advance(2)), vec![3]);
        assert_eq!(io.in_flight(), 1);
        let out = io.advance(2);
        assert_eq!(out, vec![(5, AsyncResult::Completed(50))]);
        assert_eq!(io.completed_count(), 3);
    }

    #[test]
    fn timeout_and_capacity() {
        let mut io = AsyncIo::new(lookup(), OutputMode::Ordered, 2, 10);
        io.submit(u64::MAX).unwrap();
        io.submit(10).unwrap(); // latência == timeout → expira também
        let bp = io.submit(1).unwrap_err();
        assert_eq!((bp.capacity, bp.into_inner()), (2, 1));
        assert_eq!(io.rejected_count(), 1);
        assert!(io.advance(9).is_empty());
        let out = io.advance(1);
        assert_eq!(
            out,
            vec![(u64::MAX, AsyncResult::Timeout), (10, AsyncResult::Timeout)]
        );
        assert_eq!(io.timeout_count(), 2);
        // Espaço liberado: submit volta a ser aceito.
        io.submit(1).unwrap();
        assert_eq!(io.flush(), vec![(1, AsyncResult::Completed(10))]);
    }

    #[test]
    fn process_all_buffers_on_backpressure() {
        let mut io = AsyncIo::new(lookup(), OutputMode::Ordered, 1, 50);
        let out = io.process_all(vec![3, 0, 2]);
        assert_eq!(inputs(&out), vec![3, 0, 2]);
        assert!(out.iter().all(|(_, r)| !r.is_timeout()));
        assert_eq!(io.now(), 5);
        assert!(io.rejected_count() > 0);
    }
}
