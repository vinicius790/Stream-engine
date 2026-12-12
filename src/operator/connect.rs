//! Operador `connect`: une **dois streams de tipos diferentes** (`L` e `R`)
//! processados por uma única [`CoProcessFunction`] com estado compartilhado.
//!
//! Diferente de `union` (mesmo tipo, N entradas), `connect` preserva o tipo de
//! cada lado: a função recebe `process_element1` para o lado esquerdo e
//! `process_element2` para o direito, e pode manter estado entre as chamadas
//! (ex.: regras vindas de um lado aplicadas aos eventos do outro).
//!
//! # Ordem de processamento
//! Os dois lados são mesclados por `event_time` (empate: esquerdo antes do
//! direito; dentro de cada lado a ordem original é preservada).
//!
//! # Watermark efetiva
//! `min(wm_esquerda, wm_direita)`. Por padrão a watermark de cada lado é o maior
//! `event_time` visto nele (stream limitado e já drenado); pode ser definida
//! explicitamente com [`ConnectedStreams::with_watermarks`] ou vir de elementos
//! `Watermark` em [`ConnectedStreams::from_stream_elements`]. Um lado **vazio**
//! não segura a watermark; se ambos estiverem vazios ela é `None`.

use crate::types::{Record, StreamElement};

/// Elemento do fluxo conectado: vem do lado esquerdo (`L`) ou direito (`R`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CoElement<L, R> {
    /// Elemento do primeiro stream (`process_element1`).
    Left { event_time: i64, value: L },
    /// Elemento do segundo stream (`process_element2`).
    Right { event_time: i64, value: R },
}

impl<L, R> CoElement<L, R> {
    /// Timestamp de evento do elemento.
    pub fn event_time(&self) -> i64 {
        match self {
            CoElement::Left { event_time, .. } | CoElement::Right { event_time, .. } => *event_time,
        }
    }

    /// `true` se o elemento vem do lado esquerdo.
    pub fn is_left(&self) -> bool {
        matches!(self, CoElement::Left { .. })
    }

    /// `true` se o elemento vem do lado direito.
    pub fn is_right(&self) -> bool {
        matches!(self, CoElement::Right { .. })
    }
}

/// Função de co-processamento (estilo Flink `CoProcessFunction`).
///
/// Pode manter estado em `self`; cada chamada recebe o `event_time` do elemento
/// e um coletor `out` onde emite 0..N saídas.
pub trait CoProcessFunction<L, R> {
    /// Tipo das saídas emitidas.
    type Output;

    /// Processa um elemento do primeiro stream (esquerdo).
    fn process_element1(&mut self, event_time: i64, value: L, out: &mut Vec<Self::Output>);

    /// Processa um elemento do segundo stream (direito).
    fn process_element2(&mut self, event_time: i64, value: R, out: &mut Vec<Self::Output>);

    /// Chamado uma vez ao fim dos dois streams (ex.: emitir estado pendente).
    /// O padrão não emite nada.
    fn on_finish(&mut self, _out: &mut Vec<Self::Output>) {}
}

/// Dois streams tipados conectados, prontos para um [`CoProcessFunction`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectedStreams<L, R> {
    left: Vec<(i64, L)>,
    right: Vec<(i64, R)>,
    left_watermark: Option<i64>,
    right_watermark: Option<i64>,
}

/// Conecta dois streams `(event_time, valor)` de tipos possivelmente diferentes.
///
/// A watermark de cada lado assume o maior `event_time` visto nele.
pub fn connect<L, R>(left: Vec<(i64, L)>, right: Vec<(i64, R)>) -> ConnectedStreams<L, R> {
    let left_watermark = left.iter().map(|(t, _)| *t).max();
    let right_watermark = right.iter().map(|(t, _)| *t).max();
    ConnectedStreams {
        left,
        right,
        left_watermark,
        right_watermark,
    }
}

impl<K1, V1, K2, V2> ConnectedStreams<Record<K1, V1>, Record<K2, V2>> {
    /// Conecta dois fluxos de [`StreamElement`]: registros viram elementos de
    /// cada lado e a última `Watermark` de cada fluxo vira a watermark do lado
    /// (`None` se o fluxo não tiver watermark). Barreiras são ignoradas.
    pub fn from_stream_elements(
        left: Vec<StreamElement<K1, V1>>,
        right: Vec<StreamElement<K2, V2>>,
    ) -> Self {
        /// Registros `(event_time, record)` de um lado + sua última watermark.
        type Side<T> = (Vec<(i64, T)>, Option<i64>);

        fn split<K, V>(elems: Vec<StreamElement<K, V>>) -> Side<Record<K, V>> {
            let mut wm: Option<i64> = None;
            let mut records = Vec::with_capacity(elems.len());
            for el in elems {
                match el {
                    StreamElement::Record(r) => records.push((r.event_time, r)),
                    StreamElement::Watermark(w) => wm = Some(wm.map_or(w, |o| o.max(w))),
                    StreamElement::CheckpointBarrier(_) => {}
                }
            }
            (records, wm)
        }
        let (left, left_watermark) = split(left);
        let (right, right_watermark) = split(right);
        ConnectedStreams {
            left,
            right,
            left_watermark,
            right_watermark,
        }
    }
}

impl<L, R> ConnectedStreams<L, R> {
    /// Define explicitamente a watermark de cada lado.
    pub fn with_watermarks(mut self, left: Option<i64>, right: Option<i64>) -> Self {
        self.left_watermark = left;
        self.right_watermark = right;
        self
    }

    /// Quantidade de elementos em cada lado `(esquerdo, direito)`.
    pub fn side_lens(&self) -> (usize, usize) {
        (self.left.len(), self.right.len())
    }

    /// `true` se os dois lados estiverem vazios.
    pub fn is_empty(&self) -> bool {
        self.left.is_empty() && self.right.is_empty()
    }

    /// Watermark efetiva: mínimo das watermarks dos lados não vazios.
    ///
    /// Um lado não vazio sem watermark segura o resultado em `None`.
    pub fn effective_watermark(&self) -> Option<i64> {
        let sides = [
            (self.left.is_empty(), self.left_watermark),
            (self.right.is_empty(), self.right_watermark),
        ];
        let mut min: Option<i64> = None;
        let mut any = false;
        for (empty, wm) in sides {
            if empty {
                continue;
            }
            any = true;
            let w = wm?;
            min = Some(min.map_or(w, |m| m.min(w)));
        }
        if any {
            min
        } else {
            None
        }
    }

    /// Mescla os dois lados por `event_time` (empate: esquerdo primeiro; ordem
    /// interna de cada lado preservada).
    pub fn into_elements(self) -> Vec<CoElement<L, R>> {
        let mut out = Vec::with_capacity(self.left.len() + self.right.len());
        out.extend(
            self.left
                .into_iter()
                .map(|(event_time, value)| CoElement::Left { event_time, value }),
        );
        out.extend(
            self.right
                .into_iter()
                .map(|(event_time, value)| CoElement::Right { event_time, value }),
        );
        // Ordenação estável: esquerdos já vêm antes dos direitos em empates.
        out.sort_by_key(CoElement::event_time);
        out
    }

    /// Executa a `CoProcessFunction` sobre o fluxo mesclado e devolve as saídas
    /// (incluindo as emitidas em `on_finish`).
    pub fn run<F>(self, f: &mut F) -> Vec<F::Output>
    where
        F: CoProcessFunction<L, R>,
    {
        let mut out = Vec::new();
        for el in self.into_elements() {
            match el {
                CoElement::Left { event_time, value } => {
                    f.process_element1(event_time, value, &mut out)
                }
                CoElement::Right { event_time, value } => {
                    f.process_element2(event_time, value, &mut out)
                }
            }
        }
        f.on_finish(&mut out);
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Offset;
    use std::collections::HashMap;

    /// Lado esquerdo define limites por chave; lado direito é filtrado por eles.
    #[derive(Default)]
    struct Threshold {
        limits: HashMap<&'static str, i64>,
        seen: usize,
    }

    impl CoProcessFunction<(&'static str, i64), (&'static str, i64)> for Threshold {
        type Output = String;
        fn process_element1(
            &mut self,
            _event_time: i64,
            (k, limit): (&'static str, i64),
            _out: &mut Vec<String>,
        ) {
            self.limits.insert(k, limit);
        }
        fn process_element2(
            &mut self,
            event_time: i64,
            (k, v): (&'static str, i64),
            out: &mut Vec<String>,
        ) {
            self.seen += 1;
            if self.limits.get(k).is_some_and(|l| v > *l) {
                out.push(format!("{k}@{event_time}={v}"));
            }
        }
        fn on_finish(&mut self, out: &mut Vec<String>) {
            out.push(format!("seen={}", self.seen));
        }
    }

    #[test]
    fn merges_by_event_time_left_first_on_ties() {
        let c = connect(vec![(5, 'a'), (1, 'b')], vec![(5, 10u8), (0, 20u8)]);
        let order: Vec<(bool, i64)> = c
            .into_elements()
            .iter()
            .map(|e| (e.is_left(), e.event_time()))
            .collect();
        assert_eq!(order, vec![(false, 0), (true, 1), (true, 5), (false, 5)]);
    }

    #[test]
    fn stateful_coprocess_applies_rules_from_other_side() {
        let rules = vec![(0, ("a", 10)), (50, ("a", 100))];
        let events = vec![(10, ("a", 20)), (20, ("b", 99)), (60, ("a", 50))];
        let c = connect(rules, events);
        assert_eq!(c.effective_watermark(), Some(50));
        let mut f = Threshold::default();
        let out = c.run(&mut f);
        // t=10: limite 10 → 20 passa; "b" sem regra; t=60: limite 100 → 50 barrado.
        assert_eq!(out, vec!["a@10=20".to_string(), "seen=3".to_string()]);
    }

    #[test]
    fn watermark_is_min_and_empty_side_ignored() {
        let c = connect(vec![(30, 1)], vec![(10, "x")]);
        assert_eq!(c.effective_watermark(), Some(10));
        let c = c.with_watermarks(Some(25), None);
        assert_eq!(c.effective_watermark(), None);

        let only_left = connect::<i32, ()>(vec![(7, 1)], Vec::new());
        assert_eq!(only_left.effective_watermark(), Some(7));
        assert!(connect::<(), ()>(Vec::new(), Vec::new())
            .effective_watermark()
            .is_none());
    }

    #[test]
    fn from_stream_elements_uses_watermark_elements() {
        let left = vec![
            StreamElement::Record(Record::new("k", 1i64, 5, Offset::new(0, 0))),
            StreamElement::Watermark(8),
        ];
        let right = vec![
            StreamElement::Record(Record::new(2u8, "r", 3, Offset::new(1, 0))),
            StreamElement::CheckpointBarrier(1),
            StreamElement::Watermark(4),
        ];
        let c = ConnectedStreams::from_stream_elements(left, right);
        assert_eq!(c.side_lens(), (1, 1));
        assert_eq!(c.effective_watermark(), Some(4));
        let els = c.into_elements();
        assert!(els[0].is_right() && els[1].is_left());
    }
}
