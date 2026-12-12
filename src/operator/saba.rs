//! Two-Stacks SABA (Sliding-window Aggregation with Two Stacks).
//!
//! # Fundamentação Teórica & Decisão Arquitetural (ADR-029 & TASK-022)
//!
//! Recalcular agregações sobre janelas deslizantes completas a cada avanço (slide)
//! inspecionando todos os elementos contidos possui complexidade temporal $O(W)$, onde
//! $W$ é a largura da janela (em número de elementos ou tempo). Para janelas grandes
//! com slides pequenos (ex.: janela de 1 hora com slide de 1 segundo), essa recomputação
//! ingênua degrada severamente a latência e o throughput do motor de streaming.
//!
//! Abordagens ingênuas baseadas em subtração (prefix sums com inverso: $agg_{new} = agg_{old} + in - out$)
//! requerem a existência de um elemento inverso (estrutura algébrica de Grupo), falhando
//! catastroficamente para operadores **não-invertíveis** semigrupais como:
//! - $\min(a, b)$ e $\max(a, b)$
//! - Maior Divisor Comum ($\gcd$)
//! - União de conjuntos e união de intervalos
//! - Fusão de sketches estatísticos (HyperLogLog, Count-Min Sketch)
//! - Multiplicação matricial (não-comutativa)
//!
//! O algoritmo **Two-Stacks SABA** implementa uma fila FIFO utilizando duas pilhas LIFO
//! (`front_stack` e `back_stack`), onde cada elemento armazena o valor do item e a
//! agregação cumulativa parcial até aquele ponto da pilha.
//!
//! ## Invariantes do Algoritmo
//!
//! Seja a sequência ordenada FIFO de elementos na janela: $x_1, x_2, \dots, x_n$.
//!
//! 1. **Pilha Traseira (`back_stack`):**
//!    Armazena os elementos inseridos mais recentemente: $x_{k+1}, \dots, x_n$.
//!    A base da pilha contém $x_{k+1}$ e o topo contém $x_n$.
//!    Cada entrada armazena $(x_j, b_j)$, onde:
//!    $$b_j = x_{k+1} \oplus x_{k+2} \oplus \dots \oplus x_j$$
//!    O topo de `back_stack` reflete a agregação cumulativa de toda a pilha traseira: $B = b_n$.
//!
//! 2. **Pilha Dianteira (`front_stack`):**
//!    Armazena os elementos mais antigos prontos para descarte: $x_1, \dots, x_k$.
//!    O topo da pilha contém $x_1$ (o mais antigo da fila) e a base contém $x_k$.
//!    Cada entrada armazena $(x_i, a_i)$, onde:
//!    $$a_i = x_i \oplus x_{i+1} \oplus \dots \oplus x_k$$
//!    O topo de `front_stack` reflete a agregação cumulativa de toda a pilha dianteira: $A = a_1$.
//!
//! 3. **Consulta de Agregação em Tempo $O(1)$ Pior Caso:**
//!    - Se ambas as pilhas estiverem vazias: o resultado é `None`.
//!    - Se apenas `front_stack` contiver elementos: o resultado é o topo de `front_stack` ($A$).
//!    - Se apenas `back_stack` contiver elementos: o resultado é o topo de `back_stack` ($B$).
//!    - Se ambas contiverem elementos: o resultado é $A \oplus B$.
//!
//!    Pela associatividade de $\oplus$:
//!    $$A \oplus B = (x_1 \oplus \dots \oplus x_k) \oplus (x_{k+1} \oplus \dots \oplus x_n) = x_1 \oplus \dots \oplus x_n$$
//!    o que preserva exatamente a ordem de avaliação FIFO mesmo para operações não-comutativas.
//!
//! 4. **Transferência Amortizada $O(1)$:**
//!    Quando `front_stack` fica vazia e uma remoção (`pop`) é solicitada, todos os elementos
//!    de `back_stack` são desempilhados e empilhados em `front_stack`, recalculando os
//!    agregados na direção oposta. Cada elemento é empilhado em `back_stack` uma vez,
//!    desempilhado de `back_stack` uma vez, empilhado em `front_stack` uma vez e
//!    desempilhado de `front_stack` uma vez (exatamente 4 operações no ciclo de vida).
//!    Portanto, a complexidade temporal por inserção e remoção é **$O(1)$ amortizada**.

use crate::error::{Result, StreamError};
use crate::types::{Offset, Record, WindowResult};
use std::collections::HashMap;
use std::fmt::Debug;
use std::hash::Hash;

/// Fila Two-Stacks para agregação de janelas deslizantes em tempo amortizado O(1).
///
/// Implementa o contrato de engenharia da TASK-022.
#[derive(Debug, Clone)]
pub struct TwoStacksQueue<T, F> {
    pub front_stack: Vec<(T, T)>,
    pub back_stack: Vec<(T, T)>,
    pub agg_fn: F,
}

/// Acumulador Two-Stacks com assinatura canônica do ADR-029.
#[derive(Debug, Clone)]
pub struct TwoStacksWindowAccumulator<T, F> {
    pub front_stack: Vec<(T, T)>,
    pub back_stack: Vec<(T, T)>,
    pub aggregate_fn: F,
}

impl<T, F> TwoStacksQueue<T, F> {
    /// Cria uma nova fila Two-Stacks com a função de agregação associativa fornecida.
    pub fn new(agg_fn: F) -> Self {
        Self {
            front_stack: Vec::new(),
            back_stack: Vec::new(),
            agg_fn,
        }
    }

    /// Cria uma fila Two-Stacks pré-alocando capacidade para evitar realocações.
    pub fn with_capacity(capacity: usize, agg_fn: F) -> Self {
        Self {
            front_stack: Vec::with_capacity(capacity / 2),
            back_stack: Vec::with_capacity(capacity / 2),
            agg_fn,
        }
    }

    /// Retorna a quantidade total de elementos ativos na fila.
    #[inline]
    pub fn len(&self) -> usize {
        self.front_stack.len() + self.back_stack.len()
    }

    /// Retorna se a fila está vazia.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.front_stack.is_empty() && self.back_stack.is_empty()
    }

    /// Limpa todos os elementos da fila preservando as capacidades alocadas.
    pub fn clear(&mut self) {
        self.front_stack.clear();
        self.back_stack.clear();
    }

    /// Visualização imutável da pilha dianteira (`front_stack`).
    #[inline]
    pub fn front_stack(&self) -> &[(T, T)] {
        &self.front_stack
    }

    /// Visualização imutável da pilha traseira (`back_stack`).
    #[inline]
    pub fn back_stack(&self) -> &[(T, T)] {
        &self.back_stack
    }

    /// Consome a fila e retorna as pilhas internas `(front_stack, back_stack)`.
    #[allow(clippy::type_complexity)]
    pub fn into_inner(self) -> (Vec<(T, T)>, Vec<(T, T)>) {
        (self.front_stack, self.back_stack)
    }
}

impl<T, F> TwoStacksQueue<T, F>
where
    T: Clone,
    F: Fn(&T, &T) -> T,
{
    /// Insere um novo elemento no final da janela deslizante (push em `back_stack`).
    ///
    /// Complexidade: $O(1)$ amortizada e $O(1)$ pior caso (salvo realocação do vetor).
    pub fn push(&mut self, item: T) {
        let cumulative_agg = match self.back_stack.last() {
            Some((_, prev_agg)) => (self.agg_fn)(prev_agg, &item),
            None => item.clone(),
        };
        self.back_stack.push((item, cumulative_agg));
    }

    /// Remove o elemento mais antigo da janela deslizante (pop em `front_stack`).
    ///
    /// Se `front_stack` estiver vazia, transfere todos os elementos de `back_stack`
    /// para `front_stack` recalculando as agregações prefixadas.
    ///
    /// Complexidade: $O(1)$ amortizada.
    pub fn pop(&mut self) -> Option<T> {
        if self.front_stack.is_empty() {
            if self.back_stack.is_empty() {
                return None;
            }
            // Transfere de back_stack para front_stack
            while let Some((item, _)) = self.back_stack.pop() {
                let cumulative_agg = match self.front_stack.last() {
                    Some((_, prev_agg)) => (self.agg_fn)(&item, prev_agg),
                    None => item.clone(),
                };
                self.front_stack.push((item, cumulative_agg));
            }
        }
        self.front_stack.pop().map(|(item, _)| item)
    }

    /// Consulta a agregação da janela atual em tempo $O(1)$ pior caso.
    ///
    /// Retorna `None` se a janela estiver vazia.
    pub fn query(&self) -> Option<T> {
        match (self.front_stack.last(), self.back_stack.last()) {
            (None, None) => None,
            (Some((_, front_agg)), None) => Some(front_agg.clone()),
            (None, Some((_, back_agg))) => Some(back_agg.clone()),
            (Some((_, front_agg)), Some((_, back_agg))) => Some((self.agg_fn)(front_agg, back_agg)),
        }
    }
}

impl<T, F> TwoStacksWindowAccumulator<T, F> {
    /// Constrói um novo acumulador Two-Stacks conforme contrato do ADR-029.
    pub fn new(aggregate_fn: F) -> Self {
        Self {
            front_stack: Vec::new(),
            back_stack: Vec::new(),
            aggregate_fn,
        }
    }

    /// Cria com capacidade inicial pré-alocada.
    pub fn with_capacity(capacity: usize, aggregate_fn: F) -> Self {
        Self {
            front_stack: Vec::with_capacity(capacity / 2),
            back_stack: Vec::with_capacity(capacity / 2),
            aggregate_fn,
        }
    }

    /// Retorna a quantidade total de elementos ativos.
    #[inline]
    pub fn len(&self) -> usize {
        self.front_stack.len() + self.back_stack.len()
    }

    /// Retorna se o acumulador está vazio.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.front_stack.is_empty() && self.back_stack.is_empty()
    }

    /// Limpa as pilhas mantendo as alocações.
    pub fn clear(&mut self) {
        self.front_stack.clear();
        self.back_stack.clear();
    }
}

impl<T, F> TwoStacksWindowAccumulator<T, F>
where
    T: Clone,
    F: Fn(&T, &T) -> T,
{
    /// Empilha um item com atualização incremental de agregado.
    pub fn push(&mut self, item: T) {
        let agg = match self.back_stack.last() {
            Some((_, prev_agg)) => (self.aggregate_fn)(prev_agg, &item),
            None => item.clone(),
        };
        self.back_stack.push((item, agg));
    }

    /// Remove o elemento mais antigo.
    pub fn pop(&mut self) -> Option<T> {
        if self.front_stack.is_empty() {
            if self.back_stack.is_empty() {
                return None;
            }
            while let Some((item, _)) = self.back_stack.pop() {
                let agg = match self.front_stack.last() {
                    Some((_, prev_agg)) => (self.aggregate_fn)(&item, prev_agg),
                    None => item.clone(),
                };
                self.front_stack.push((item, agg));
            }
        }
        self.front_stack.pop().map(|(item, _)| item)
    }

    /// Retorna a agregação da janela em tempo $O(1)$.
    pub fn query(&self) -> Option<T> {
        match (self.front_stack.last(), self.back_stack.last()) {
            (None, None) => None,
            (Some((_, f_agg)), None) => Some(f_agg.clone()),
            (None, Some((_, b_agg))) => Some(b_agg.clone()),
            (Some((_, f_agg)), Some((_, b_agg))) => Some((self.aggregate_fn)(f_agg, b_agg)),
        }
    }
}

impl<T, F> From<TwoStacksQueue<T, F>> for TwoStacksWindowAccumulator<T, F> {
    fn from(queue: TwoStacksQueue<T, F>) -> Self {
        Self {
            front_stack: queue.front_stack,
            back_stack: queue.back_stack,
            aggregate_fn: queue.agg_fn,
        }
    }
}

impl<T, F> From<TwoStacksWindowAccumulator<T, F>> for TwoStacksQueue<T, F> {
    fn from(acc: TwoStacksWindowAccumulator<T, F>) -> Self {
        Self {
            front_stack: acc.front_stack,
            back_stack: acc.back_stack,
            agg_fn: acc.aggregate_fn,
        }
    }
}

/// Estado interno por chave para operador de janela deslizante baseada em contagem SABA.
#[derive(Debug, Clone)]
struct KeyedSabaState<V, F> {
    queue: TwoStacksQueue<V, F>,
    meta: std::collections::VecDeque<(i64, Offset)>,
    count_since_fire: usize,
}

/// Operador Keyed Sliding Window alimentado pelo algoritmo Two-Stacks SABA.
///
/// Avalia janelas deslizantes (por contagem de elementos ou avanço de slides)
/// em tempo amortizado $O(1)$ sem recomputação ingênua $O(W)$.
pub struct SabaSlidingWindow<K, V, F> {
    window_size: usize,
    slide_size: usize,
    agg_fn: F,
    state: HashMap<K, KeyedSabaState<V, F>>,
}

impl<K, V, F> SabaSlidingWindow<K, V, F>
where
    K: Eq + Hash + Clone,
    V: Clone + Debug,
    F: Fn(&V, &V) -> V + Clone,
{
    /// Constrói um operador de janela deslizante SABA.
    ///
    /// Valida que `0 < slide_size <= window_size`.
    pub fn new(window_size: usize, slide_size: usize, agg_fn: F) -> Result<Self> {
        if window_size == 0 {
            return Err(StreamError::Pipeline(
                "saba: window_size deve ser maior que 0".into(),
            ));
        }
        if slide_size == 0 || slide_size > window_size {
            return Err(StreamError::Pipeline(format!(
                "saba: 0 < slide_size <= window_size (slide={slide_size}, window={window_size})"
            )));
        }
        Ok(Self {
            window_size,
            slide_size,
            agg_fn,
            state: HashMap::new(),
        })
    }

    /// Ingesta um registro e retorna quaisquer resultados de janelas completas disparadas.
    pub fn on_record(&mut self, record: &Record<K, V>) -> Vec<WindowResult<K, V>> {
        let agg_fn = self.agg_fn.clone();
        let keyed_state = self
            .state
            .entry(record.key.clone())
            .or_insert_with(|| KeyedSabaState {
                queue: TwoStacksQueue::with_capacity(self.window_size + self.slide_size, agg_fn),
                meta: std::collections::VecDeque::with_capacity(self.window_size + self.slide_size),
                count_since_fire: 0,
            });

        // Insere o novo elemento na fila Two-Stacks e o metadado na fila de controle
        keyed_state.queue.push(record.value.clone());
        keyed_state
            .meta
            .push_back((record.event_time, record.offset));
        keyed_state.count_since_fire += 1;

        let mut results = Vec::new();

        // Se a janela atingiu o tamanho total e o slide foi completado
        if keyed_state.queue.len() >= self.window_size
            && keyed_state.count_since_fire >= self.slide_size
        {
            // Se excedeu o tamanho da janela devido a slides anteriores, evict mais antigos
            while keyed_state.queue.len() > self.window_size {
                keyed_state.queue.pop();
                keyed_state.meta.pop_front();
            }

            if let Some(aggregate) = keyed_state.queue.query() {
                let window_start = keyed_state
                    .meta
                    .front()
                    .map(|m| m.0)
                    .unwrap_or(record.event_time);
                let max_offset = keyed_state
                    .meta
                    .iter()
                    .map(|m| m.1)
                    .max()
                    .unwrap_or(record.offset);
                let window_end = record.event_time.saturating_add(1);

                results.push(WindowResult {
                    key: record.key.clone(),
                    window_start,
                    window_end,
                    aggregate,
                    max_offset,
                });
            }

            keyed_state.count_since_fire = 0;
        }

        results
    }

    /// Emite agregações parciais finais no término do fluxo (flush / EOF).
    pub fn flush_partial(&mut self) -> Vec<WindowResult<K, V>> {
        let mut results = Vec::new();
        for (key, state) in &mut self.state {
            if !state.queue.is_empty() {
                if let Some(agg) = state.queue.query() {
                    let start_ts = state.meta.front().map(|m| m.0).unwrap_or(0);
                    let end_ts = state
                        .meta
                        .back()
                        .map(|m| m.0.saturating_add(1))
                        .unwrap_or(1);
                    let max_off = state
                        .meta
                        .iter()
                        .map(|m| m.1)
                        .max()
                        .unwrap_or(Offset::new(0, 0));

                    results.push(WindowResult {
                        key: key.clone(),
                        window_start: start_ts,
                        window_end: end_ts,
                        aggregate: agg,
                        max_offset: max_off,
                    });
                }
            }
        }
        self.state.clear();
        results
    }

    /// Captura o estado completo da janela SABA em ordem FIFO determinística.
    pub fn capture_snapshot(&self) -> SabaWindowSnapshot<K, V>
    where
        K: Ord,
    {
        let mut keys: Vec<&K> = self.state.keys().collect();
        keys.sort();
        let entries = keys
            .into_iter()
            .map(|key| {
                let st = &self.state[key];
                let mut items = Vec::with_capacity(st.queue.len());
                for (item, _) in st.queue.front_stack().iter().rev() {
                    items.push(item.clone());
                }
                for (item, _) in st.queue.back_stack() {
                    items.push(item.clone());
                }
                SabaKeySnapshot {
                    key: key.clone(),
                    items,
                    meta: st.meta.iter().copied().collect(),
                    count_since_fire: st.count_since_fire,
                }
            })
            .collect();
        SabaWindowSnapshot {
            window_size: self.window_size,
            slide_size: self.slide_size,
            entries,
        }
    }

    /// Restaura o estado da janela SABA validando compatibilidade e invariantes.
    pub fn restore_snapshot(&mut self, snapshot: &SabaWindowSnapshot<K, V>) -> Result<()> {
        if snapshot.window_size != self.window_size || snapshot.slide_size != self.slide_size {
            return Err(StreamError::Checkpoint(format!(
                "saba snapshot incompatível: esperado ({}, {}), obtido ({}, {})",
                self.window_size, self.slide_size, snapshot.window_size, snapshot.slide_size
            )));
        }
        let mut restored = HashMap::with_capacity(snapshot.entries.len());
        for entry in &snapshot.entries {
            if entry.items.len() != entry.meta.len() {
                return Err(StreamError::Checkpoint(
                    "saba snapshot corrompido: items.len() != meta.len()".into(),
                ));
            }
            let mut queue = TwoStacksQueue::with_capacity(
                self.window_size + self.slide_size,
                self.agg_fn.clone(),
            );
            for item in &entry.items {
                queue.push(item.clone());
            }
            restored.insert(
                entry.key.clone(),
                KeyedSabaState {
                    queue,
                    meta: entry.meta.iter().copied().collect(),
                    count_since_fire: entry.count_since_fire,
                },
            );
        }
        self.state = restored;
        Ok(())
    }
}

/// Snapshot serializável do estado SABA de uma chave (ordem FIFO preservada).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SabaKeySnapshot<K, V> {
    pub key: K,
    pub items: Vec<V>,
    pub meta: Vec<(i64, Offset)>,
    pub count_since_fire: usize,
}

/// Snapshot determinístico completo de [`SabaSlidingWindow`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SabaWindowSnapshot<K, V> {
    pub window_size: usize,
    pub slide_size: usize,
    pub entries: Vec<SabaKeySnapshot<K, V>>,
}

impl<K, V> SabaSlidingWindow<K, V, fn(&V, &V) -> V>
where
    K: Eq + Hash + Clone,
    V: Clone + Debug + Ord,
{
    /// Construtor de conveniência para agregação de Mínimo ($\min$).
    pub fn min(window_size: usize, slide_size: usize) -> Result<Self> {
        Self::new(window_size, slide_size, |a: &V, b: &V| a.min(b).clone())
    }

    /// Construtor de conveniência para agregação de Máximo ($\max$).
    pub fn max(window_size: usize, slide_size: usize) -> Result<Self> {
        Self::new(window_size, slide_size, |a: &V, b: &V| a.max(b).clone())
    }
}

/// Estrutura para rastreamento simultâneo de Mínimo e Máximo em janela deslizante SABA.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MinMax<T> {
    pub min: T,
    pub max: T,
}

impl<T: Ord + Clone> MinMax<T> {
    pub fn new(val: T) -> Self {
        Self {
            min: val.clone(),
            max: val,
        }
    }

    pub fn combine(&self, other: &Self) -> Self {
        Self {
            min: self.min.clone().min(other.min.clone()),
            max: self.max.clone().max(other.max.clone()),
        }
    }
}

/// Acumulador estatístico contínuo Welford/Chan-Golub-LeVeque associativo para SABA.
///
/// Permite computar Contagem, Média, Variância amostral e Desvio Padrão em $O(1)$
/// mesmo sob evicção e junção de pilhas no SABA.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct RunningStats {
    pub count: u64,
    pub mean: f64,
    pub m2: f64,
    pub min: f64,
    pub max: f64,
}

impl RunningStats {
    pub fn new(val: f64) -> Self {
        Self {
            count: 1,
            mean: val,
            m2: 0.0,
            min: val,
            max: val,
        }
    }

    pub fn empty() -> Self {
        Self {
            count: 0,
            mean: 0.0,
            m2: 0.0,
            min: f64::INFINITY,
            max: f64::NEG_INFINITY,
        }
    }

    pub fn combine(&self, other: &Self) -> Self {
        if self.count == 0 {
            return other.clone();
        }
        if other.count == 0 {
            return self.clone();
        }
        let total_count = self.count + other.count;
        let delta = other.mean - self.mean;
        let n1 = self.count as f64;
        let n2 = other.count as f64;
        let total_f = total_count as f64;

        let mean = self.mean + delta * (n2 / total_f);
        let m2 = self.m2 + other.m2 + delta * delta * (n1 * n2 / total_f);
        let min = self.min.min(other.min);
        let max = self.max.max(other.max);

        Self {
            count: total_count,
            mean,
            m2,
            min,
            max,
        }
    }

    #[inline]
    pub fn variance(&self) -> f64 {
        if self.count < 2 {
            0.0
        } else {
            self.m2 / (self.count as f64)
        }
    }

    #[inline]
    pub fn sample_variance(&self) -> f64 {
        if self.count < 2 {
            0.0
        } else {
            self.m2 / ((self.count - 1) as f64)
        }
    }

    #[inline]
    pub fn std_dev(&self) -> f64 {
        self.variance().sqrt()
    }

    #[inline]
    pub fn sample_std_dev(&self) -> f64 {
        self.sample_variance().sqrt()
    }
}

/// Implementação ingênua (Naive) de janela deslizante baseada em VecDeque e recomputação O(W).
///
/// Utilizada estritamente como modelo de referência para testes formais de equivalência
/// matemática e diferencial (differential fuzzing).
#[derive(Debug, Clone)]
pub struct NaiveSlidingWindow<T, F> {
    pub buffer: std::collections::VecDeque<T>,
    pub agg_fn: F,
}

impl<T, F> NaiveSlidingWindow<T, F>
where
    T: Clone,
    F: Fn(&T, &T) -> T,
{
    pub fn new(agg_fn: F) -> Self {
        Self {
            buffer: std::collections::VecDeque::new(),
            agg_fn,
        }
    }

    pub fn push(&mut self, item: T) {
        self.buffer.push_back(item);
    }

    pub fn pop(&mut self) -> Option<T> {
        self.buffer.pop_front()
    }

    pub fn len(&self) -> usize {
        self.buffer.len()
    }

    pub fn is_empty(&self) -> bool {
        self.buffer.is_empty()
    }

    /// Recomputa o agregado iterando sobre toda a fila: complexidade O(W).
    pub fn query(&self) -> Option<T> {
        if self.buffer.is_empty() {
            return None;
        }
        let mut iter = self.buffer.iter();
        let first = iter.next()?.clone();
        Some(iter.fold(first, |acc, item| (self.agg_fn)(&acc, item)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_two_stacks_empty_behavior() {
        let mut queue = TwoStacksQueue::new(|a: &i64, b: &i64| a + b);
        assert!(queue.is_empty());
        assert_eq!(queue.len(), 0);
        assert_eq!(queue.query(), None);
        assert_eq!(queue.pop(), None);
    }

    #[test]
    fn test_two_stacks_single_element() {
        let mut queue = TwoStacksQueue::new(|a: &i64, b: &i64| a + b);
        queue.push(42);
        assert_eq!(queue.len(), 1);
        assert!(!queue.is_empty());
        assert_eq!(queue.query(), Some(42));
        assert_eq!(queue.pop(), Some(42));
        assert!(queue.is_empty());
        assert_eq!(queue.query(), None);
    }

    #[test]
    fn test_mathematical_equivalence_sum() {
        let add = |a: &i64, b: &i64| a + b;
        let mut saba = TwoStacksQueue::new(add);
        let mut naive = NaiveSlidingWindow::new(add);

        let data = [10, 20, 5, 15, -7, 30, 100, -50];
        for (i, &val) in data.iter().enumerate() {
            saba.push(val);
            naive.push(val);
            assert_eq!(saba.query(), naive.query(), "Falha no push {i}");

            if i % 2 == 1 {
                let s_pop = saba.pop();
                let n_pop = naive.pop();
                assert_eq!(s_pop, n_pop, "Falha no pop {i}");
                assert_eq!(saba.query(), naive.query(), "Falha no query pós-pop {i}");
            }
        }
    }

    #[test]
    fn test_non_invertible_minimum() {
        // MIN é clássica operação não-invertível onde subtração de janela falha
        let min_op = |a: &i64, b: &i64| *a.min(b);
        let mut saba = TwoStacksQueue::new(min_op);
        let mut naive = NaiveSlidingWindow::new(min_op);

        let stream = [5, 3, 8, 1, 9, 2, 0, 7, 4, 6];
        for &v in &stream {
            saba.push(v);
            naive.push(v);
            assert_eq!(saba.query(), naive.query(), "Inserção de {v}");
        }

        while !saba.is_empty() {
            assert_eq!(saba.query(), naive.query());
            assert_eq!(saba.pop(), naive.pop());
            assert_eq!(saba.query(), naive.query());
        }
    }

    #[test]
    fn test_non_invertible_maximum() {
        // MAX é não-invertível
        let max_op = |a: &i64, b: &i64| *a.max(b);
        let mut saba = TwoStacksQueue::new(max_op);
        let mut naive = NaiveSlidingWindow::new(max_op);

        let stream = [12, 99, 45, 100, 3, 77, 88, 101, 5];
        for &v in &stream {
            saba.push(v);
            naive.push(v);
            assert_eq!(saba.query(), naive.query());
        }

        while !saba.is_empty() {
            assert_eq!(saba.pop(), naive.pop());
            assert_eq!(saba.query(), naive.query());
        }
    }

    #[test]
    fn test_non_invertible_gcd() {
        // Maior divisor comum (MDC / GCD) é associativo e não-invertível
        fn gcd(mut a: u64, mut b: u64) -> u64 {
            while b != 0 {
                let t = b;
                b = a % b;
                a = t;
            }
            a
        }
        let gcd_op = |a: &u64, b: &u64| gcd(*a, *b);

        let mut saba = TwoStacksQueue::new(gcd_op);
        let mut naive = NaiveSlidingWindow::new(gcd_op);

        let nums = [48, 72, 108, 36, 18, 54, 90];
        for &n in &nums {
            saba.push(n);
            naive.push(n);
            assert_eq!(
                saba.query(),
                naive.query(),
                "Invariante GCD violada para {n}"
            );
        }

        while !saba.is_empty() {
            assert_eq!(saba.pop(), naive.pop());
            assert_eq!(saba.query(), naive.query());
        }
    }

    #[test]
    fn test_non_commutative_associative_string_concat() {
        // Concatenação de string é associativa mas NÃO-COMUTATIVA: (A + B) + C == A + (B + C),
        // porém A + B != B + A.
        // Isso verifica estritamente que a ordem FIFO dos operandos é preservada.
        let concat_op = |a: &String, b: &String| format!("{a}{b}");

        let mut saba = TwoStacksQueue::new(concat_op);
        let mut naive = NaiveSlidingWindow::new(concat_op);

        let words = ["A", "B", "C", "D", "E", "F"];
        for &w in &words {
            saba.push(w.to_string());
            naive.push(w.to_string());
            assert_eq!(saba.query(), naive.query());
        }

        // Remove 2 elementos ("A", "B") -> sobram "C", "D", "E", "F"
        assert_eq!(saba.pop(), naive.pop());
        assert_eq!(saba.pop(), naive.pop());
        assert_eq!(saba.query(), Some("CDEF".to_string()));
        assert_eq!(saba.query(), naive.query());

        // Insere mais elementos
        for &w in &["G", "H"] {
            saba.push(w.to_string());
            naive.push(w.to_string());
            assert_eq!(saba.query(), naive.query());
        }
        assert_eq!(saba.query(), Some("CDEFGH".to_string()));

        while !saba.is_empty() {
            assert_eq!(saba.pop(), naive.pop());
            assert_eq!(saba.query(), naive.query());
        }
    }

    #[test]
    fn test_non_commutative_matrix_multiplication() {
        // Multiplicação de matrizes 2x2: clássico semigrupo associativo e NÃO-COMUTATIVO.
        // [a b] * [e f] = [a*e + b*g, a*f + b*h]
        // [c d]   [g h]   [c*e + d*g, c*f + d*h]
        type Mat2 = [[i64; 2]; 2];
        let mat_mul = |m1: &Mat2, m2: &Mat2| -> Mat2 {
            [
                [
                    m1[0][0] * m2[0][0] + m1[0][1] * m2[1][0],
                    m1[0][0] * m2[0][1] + m1[0][1] * m2[1][1],
                ],
                [
                    m1[1][0] * m2[0][0] + m1[1][1] * m2[1][0],
                    m1[1][0] * m2[0][1] + m1[1][1] * m2[1][1],
                ],
            ]
        };

        let mut saba = TwoStacksQueue::new(mat_mul);
        let mut naive = NaiveSlidingWindow::new(mat_mul);

        let matrices: [Mat2; 5] = [
            [[1, 2], [3, 4]],
            [[2, 0], [1, 2]],
            [[0, 1], [1, 0]],
            [[1, 1], [0, 1]],
            [[3, 1], [2, 1]],
        ];

        for m in &matrices {
            saba.push(*m);
            naive.push(*m);
            assert_eq!(saba.query(), naive.query());
        }

        assert_eq!(saba.pop(), naive.pop());
        assert_eq!(saba.pop(), naive.pop());
        assert_eq!(saba.query(), naive.query());

        while !saba.is_empty() {
            assert_eq!(saba.pop(), naive.pop());
            assert_eq!(saba.query(), naive.query());
        }
    }

    #[test]
    fn test_differential_fuzzing_equivalence() {
        // Fuzzing determinístico com 5.000 operações alternadas simulando carga caótica
        let agg = |a: &i64, b: &i64| a + b;
        let mut saba = TwoStacksQueue::new(agg);
        let mut naive = NaiveSlidingWindow::new(agg);

        let mut seed: u64 = 0xDEADBEEFCAFE;
        let mut prng = || {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            seed
        };

        for step in 0..5_000 {
            let op_choice = prng() % 3;
            if op_choice < 2 || saba.is_empty() {
                // Inserção
                let val = (prng() % 1000) as i64;
                saba.push(val);
                naive.push(val);
            } else {
                // Remoção
                let s_pop = saba.pop();
                let n_pop = naive.pop();
                assert_eq!(s_pop, n_pop, "Desalinhamento de pop no passo {step}");
            }

            assert_eq!(
                saba.len(),
                naive.len(),
                "Divergência de tamanho no passo {step}"
            );
            assert_eq!(
                saba.query(),
                naive.query(),
                "Divergência matemática do agregado no passo {step}"
            );
        }
    }

    #[test]
    fn test_two_stacks_window_accumulator_adr029_contract() {
        let mut acc = TwoStacksWindowAccumulator::new(|a: &i64, b: &i64| *a.min(b));
        assert!(acc.is_empty());
        acc.push(10);
        acc.push(5);
        acc.push(20);
        assert_eq!(acc.query(), Some(5));
        assert_eq!(acc.pop(), Some(10));
        assert_eq!(acc.query(), Some(5));
        assert_eq!(acc.pop(), Some(5));
        assert_eq!(acc.query(), Some(20));
        assert_eq!(acc.pop(), Some(20));
        assert_eq!(acc.query(), None);
    }

    #[test]
    fn test_saba_sliding_window_operator() {
        let mut op = SabaSlidingWindow::min(3, 1).expect("operador válido");

        let r1 = Record::new("k1", 10, 100, Offset::new(0, 1));
        let r2 = Record::new("k1", 5, 200, Offset::new(0, 2));
        let r3 = Record::new("k1", 20, 300, Offset::new(0, 3));
        let r4 = Record::new("k1", 2, 400, Offset::new(0, 4));

        let out1 = op.on_record(&r1);
        assert!(out1.is_empty()); // Janela ainda não atingiu tamanho 3

        let out2 = op.on_record(&r2);
        assert!(out2.is_empty());

        let out3 = op.on_record(&r3);
        assert_eq!(out3.len(), 1);
        assert_eq!(out3[0].aggregate, 5); // min(10, 5, 20) = 5
        assert_eq!(out3[0].window_start, 100);

        let out4 = op.on_record(&r4);
        assert_eq!(out4.len(), 1);
        assert_eq!(out4[0].aggregate, 2); // min(5, 20, 2) = 2
    }

    #[test]
    fn test_saba_large_scale_performance() {
        // Valida que 50.000 operações executam instantaneamente em O(1) amortizado
        let mut saba = TwoStacksQueue::new(|a: &i64, b: &i64| *a.max(b));
        let start = std::time::Instant::now();

        for i in 0..50_000 {
            saba.push(i);
            if i >= 1_000 {
                saba.pop();
            }
            let _ = saba.query();
        }

        let elapsed = start.elapsed();
        assert!(
            elapsed.as_secs() < 2,
            "Execução de 50.000 iterações em tempo amortizado O(1) excedeu 2 segundos: {elapsed:?}"
        );
    }

    #[test]
    fn test_saba_min_max_combiner() {
        let mut saba = TwoStacksQueue::new(|a: &MinMax<i64>, b: &MinMax<i64>| a.combine(b));
        saba.push(MinMax::new(10));
        saba.push(MinMax::new(5));
        saba.push(MinMax::new(42));
        assert_eq!(saba.query(), Some(MinMax { min: 5, max: 42 }));
        assert_eq!(saba.pop(), Some(MinMax { min: 10, max: 10 }));
        assert_eq!(saba.query(), Some(MinMax { min: 5, max: 42 }));
        saba.push(MinMax::new(3));
        assert_eq!(saba.query(), Some(MinMax { min: 3, max: 42 }));
    }

    #[test]
    fn test_saba_running_stats_welford() {
        let mut saba = TwoStacksQueue::new(|a: &RunningStats, b: &RunningStats| a.combine(b));
        // Adiciona 10.0, 20.0, 30.0 -> count=3, mean=20.0, min=10.0, max=30.0
        saba.push(RunningStats::new(10.0));
        saba.push(RunningStats::new(20.0));
        saba.push(RunningStats::new(30.0));

        let stats = saba.query().expect("estatísticas presentes");
        assert_eq!(stats.count, 3);
        assert!((stats.mean - 20.0).abs() < 1e-9);
        assert!((stats.sample_variance() - 100.0).abs() < 1e-9);
        assert!((stats.sample_std_dev() - 10.0).abs() < 1e-9);
        assert_eq!(stats.min, 10.0);
        assert_eq!(stats.max, 30.0);

        // Desempilha 10.0 -> sobram 20.0 e 30.0
        saba.pop();
        let stats2 = saba.query().expect("estatísticas presentes após pop");
        assert_eq!(stats2.count, 2);
        assert!((stats2.mean - 25.0).abs() < 1e-9);
        assert_eq!(stats2.min, 20.0);
        assert_eq!(stats2.max, 30.0);
    }
}
