//! Trie de tópicos: indexa filtros (com `+` e `#`) e encontra os que casam
//! com um tópico em tempo proporcional ao número de níveis do tópico e dos
//! ramos de curinga visitados, sem varrer todas as assinaturas.
//!
//! O casamento usa uma pilha explícita (sem recursão), então a profundidade
//! do tópico nunca consome a pilha de chamadas. Nós vazios são podados na
//! remoção, o que mantém a memória proporcional às assinaturas ativas.

use std::collections::btree_map::Entry;
use std::collections::BTreeMap;

use super::topic::{Filter, Level, Topic};

#[derive(Debug, Clone)]
struct Node<V> {
    /// Filhos literais (a chave nunca é `+` nem `#`).
    literal: BTreeMap<String, Node<V>>,
    /// Filho do curinga `+`.
    plus: Option<Box<Node<V>>>,
    /// Filtros que terminam exatamente neste nó.
    here: Vec<V>,
    /// Filtros que terminam em `#` abaixo deste nó.
    hash: Vec<V>,
}

impl<V> Node<V> {
    fn new() -> Self {
        Self {
            literal: BTreeMap::new(),
            plus: None,
            here: Vec::new(),
            hash: Vec::new(),
        }
    }

    fn is_empty(&self) -> bool {
        self.literal.is_empty()
            && self.plus.is_none()
            && self.here.is_empty()
            && self.hash.is_empty()
    }
}

/// Índice de filtros de tópico associados a valores do tipo `V`.
#[derive(Debug, Clone)]
pub struct Trie<V> {
    root: Node<V>,
    entries: usize,
    nodes: usize,
}

impl<V> Default for Trie<V> {
    fn default() -> Self {
        Self::new()
    }
}

impl<V> Trie<V> {
    /// Cria um índice vazio.
    pub fn new() -> Self {
        Self {
            root: Node::new(),
            entries: 0,
            nodes: 0,
        }
    }

    /// Número de entradas (pares filtro/valor) indexadas.
    pub fn len(&self) -> usize {
        self.entries
    }

    /// `true` se não há entradas.
    pub fn is_empty(&self) -> bool {
        self.entries == 0
    }

    /// Número de nós alocados (sem contar a raiz).
    pub fn node_count(&self) -> usize {
        self.nodes
    }

    /// Indexa `value` sob `filter`. Valores repetidos são mantidos.
    pub fn insert(&mut self, filter: &Filter, value: V) {
        let mut node = &mut self.root;
        let mut ends_with_hash = false;
        for level in filter.levels() {
            match level {
                Level::Hash => {
                    ends_with_hash = true;
                    break;
                }
                Level::Plus => {
                    if node.plus.is_none() {
                        self.nodes = self.nodes.saturating_add(1);
                    }
                    let child = node.plus.get_or_insert_with(|| Box::new(Node::new()));
                    node = &mut **child;
                }
                Level::Literal(name) => {
                    node = match node.literal.entry(name.clone()) {
                        Entry::Occupied(slot) => slot.into_mut(),
                        Entry::Vacant(slot) => {
                            self.nodes = self.nodes.saturating_add(1);
                            slot.insert(Node::new())
                        }
                    };
                }
            }
        }
        if ends_with_hash {
            node.hash.push(value);
        } else {
            node.here.push(value);
        }
        self.entries = self.entries.saturating_add(1);
    }

    /// Remove sob `filter` os valores para os quais `pred` devolve `true` e
    /// poda os nós que ficaram vazios. Devolve quantos valores saíram.
    pub fn remove_where<F: FnMut(&V) -> bool>(&mut self, filter: &Filter, mut pred: F) -> usize {
        let (removed, pruned) = Self::remove_rec(&mut self.root, filter.levels(), &mut pred);
        self.entries = self.entries.saturating_sub(removed);
        self.nodes = self.nodes.saturating_sub(pruned);
        removed
    }

    fn remove_rec<F: FnMut(&V) -> bool>(
        node: &mut Node<V>,
        levels: &[Level],
        pred: &mut F,
    ) -> (usize, usize) {
        let Some((first, rest)) = levels.split_first() else {
            let before = node.here.len();
            node.here.retain(|v| !pred(v));
            return (before.saturating_sub(node.here.len()), 0);
        };
        match first {
            Level::Hash => {
                let before = node.hash.len();
                node.hash.retain(|v| !pred(v));
                (before.saturating_sub(node.hash.len()), 0)
            }
            Level::Plus => {
                let Some(child) = node.plus.as_mut() else {
                    return (0, 0);
                };
                let (removed, mut pruned) = Self::remove_rec(child, rest, pred);
                if child.is_empty() {
                    node.plus = None;
                    pruned = pruned.saturating_add(1);
                }
                (removed, pruned)
            }
            Level::Literal(name) => {
                let Some(child) = node.literal.get_mut(name) else {
                    return (0, 0);
                };
                let (removed, mut pruned) = Self::remove_rec(child, rest, pred);
                if child.is_empty() {
                    node.literal.remove(name);
                    pruned = pruned.saturating_add(1);
                }
                (removed, pruned)
            }
        }
    }

    /// Devolve os valores de todos os filtros que casam com `topic`.
    ///
    /// A ordem é arbitrária; cada entrada aparece no máximo uma vez. Filtros
    /// que começam com `+` ou `#` não casam com tópicos de sistema (`$...`).
    pub fn matching(&self, topic: &Topic) -> Vec<&V> {
        let levels: Vec<&str> = topic.levels().collect();
        let wild_blocked_at_root = topic.is_system();
        let mut out = Vec::new();
        let mut stack: Vec<(&Node<V>, usize)> = vec![(&self.root, 0)];
        while let Some((node, depth)) = stack.pop() {
            let wild_ok = !(wild_blocked_at_root && depth == 0);
            if wild_ok {
                out.extend(node.hash.iter());
            }
            let Some(&level) = levels.get(depth) else {
                out.extend(node.here.iter());
                continue;
            };
            let next = depth.saturating_add(1);
            if let Some(child) = node.literal.get(level) {
                stack.push((child, next));
            }
            if wild_ok {
                if let Some(child) = node.plus.as_deref() {
                    stack.push((child, next));
                }
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::super::topic::TopicLimits;
    use super::*;

    fn f(s: &str) -> Filter {
        Filter::new(s, &TopicLimits::default()).expect("filtro")
    }

    fn t(s: &str) -> Topic {
        Topic::new(s, &TopicLimits::default()).expect("tópico")
    }

    fn found(trie: &Trie<u32>, topic: &str) -> Vec<u32> {
        let mut v: Vec<u32> = trie.matching(&t(topic)).into_iter().copied().collect();
        v.sort_unstable();
        v
    }

    fn sample() -> Trie<u32> {
        let mut trie = Trie::new();
        for (i, s) in [
            "a/b", "a/+", "a/#", "#", "+/b", "+/+", "a/b/c", "a/+/c", "$SYS/#", "+",
        ]
        .iter()
        .enumerate()
        {
            trie.insert(&f(s), u32::try_from(i).expect("pequeno"));
        }
        trie
    }

    #[test]
    fn exact_plus_and_hash_matches() {
        let trie = sample();
        // a/b: a/b(0), a/+(1), a/#(2), #(3), +/b(4), +/+(5)
        assert_eq!(found(&trie, "a/b"), vec![0, 1, 2, 3, 4, 5]);
        // a/b/c: a/#(2), #(3), a/b/c(6), a/+/c(7)
        assert_eq!(found(&trie, "a/b/c"), vec![2, 3, 6, 7]);
        // a: a/#(2) casa o pai, #(3), +(9)
        assert_eq!(found(&trie, "a"), vec![2, 3, 9]);
        // x: #(3), +(9)
        assert_eq!(found(&trie, "x"), vec![3, 9]);
        assert_eq!(found(&trie, "x/b"), vec![3, 4, 5]);
    }

    #[test]
    fn system_topics_skip_leading_wildcards() {
        let trie = sample();
        assert_eq!(found(&trie, "$SYS/x"), vec![8]);
        assert_eq!(found(&trie, "$SYS"), vec![8]);
        assert_eq!(found(&trie, "$other"), Vec::<u32>::new());
    }

    #[test]
    fn hash_alone_and_empty_levels() {
        let mut trie = Trie::new();
        trie.insert(&f("#"), 1u32);
        trie.insert(&f("+/+"), 2);
        trie.insert(&f("/"), 3);
        trie.insert(&f("a/"), 4);
        assert_eq!(found(&trie, "/"), vec![1, 2, 3]);
        assert_eq!(found(&trie, "a/"), vec![1, 2, 4]);
        assert_eq!(found(&trie, "a"), vec![1]);
        assert_eq!(found(&trie, "a//b"), vec![1]);
    }

    #[test]
    fn duplicates_are_kept_and_counted() {
        let mut trie = Trie::new();
        trie.insert(&f("a/#"), 1u32);
        trie.insert(&f("a/#"), 1);
        trie.insert(&f("a/b"), 1);
        assert_eq!(trie.len(), 3);
        assert_eq!(found(&trie, "a/b"), vec![1, 1, 1]);
    }

    #[test]
    fn remove_prunes_nodes_and_is_selective() {
        let mut trie = Trie::new();
        trie.insert(&f("a/b/c"), 1u32);
        trie.insert(&f("a/b/c"), 2);
        trie.insert(&f("a/+/#"), 3);
        // Nós: a, a/b, a/b/c e a/+ .
        assert_eq!(trie.node_count(), 4);
        assert_eq!(trie.remove_where(&f("a/b/c"), |v| *v == 1), 1);
        assert_eq!(found(&trie, "a/b/c"), vec![2, 3]);
        assert_eq!(trie.remove_where(&f("a/b/c"), |v| *v == 2), 1);
        // `a/b/c` saiu por inteiro; `a/b` (ramo literal) foi podado.
        assert_eq!(trie.node_count(), 2);
        assert_eq!(trie.remove_where(&f("a/+/#"), |_| true), 1);
        assert_eq!(trie.node_count(), 0);
        assert!(trie.is_empty());
        assert_eq!(trie.len(), 0);
    }

    #[test]
    fn remove_missing_is_noop() {
        let mut trie = Trie::new();
        trie.insert(&f("a/b"), 1u32);
        assert_eq!(trie.remove_where(&f("a/c"), |_| true), 0);
        assert_eq!(trie.remove_where(&f("a/+"), |_| true), 0);
        assert_eq!(trie.remove_where(&f("a/#"), |_| true), 0);
        assert_eq!(trie.remove_where(&f("a"), |_| true), 0);
        assert_eq!(trie.remove_where(&f("a/b"), |v| *v == 9), 0);
        assert_eq!(trie.len(), 1);
        assert_eq!(trie.node_count(), 2);
    }

    #[test]
    fn remove_keeps_nodes_that_still_serve_other_filters() {
        let mut trie = Trie::new();
        trie.insert(&f("a/b"), 1u32);
        trie.insert(&f("a/b/c"), 2);
        assert_eq!(trie.remove_where(&f("a/b"), |_| true), 1);
        assert_eq!(found(&trie, "a/b/c"), vec![2]);
        assert_eq!(trie.node_count(), 3);
    }

    #[test]
    fn deep_topics_do_not_recurse() {
        let limits = TopicLimits {
            max_len: 4_000,
            max_levels: 1_000,
        };
        let deep = vec!["x"; 900].join("/");
        let topic = Topic::new(&deep, &limits).expect("tópico");
        let mut trie = Trie::new();
        trie.insert(
            &Filter::new(&format!("{deep}/#"), &limits).expect("filtro"),
            7u32,
        );
        let hits: Vec<u32> = trie.matching(&topic).into_iter().copied().collect();
        assert_eq!(hits, vec![7]);
    }

    #[test]
    fn default_is_empty() {
        let trie: Trie<u8> = Trie::default();
        assert!(trie.is_empty());
        assert_eq!(trie.node_count(), 0);
        assert!(trie.matching(&t("a")).is_empty());
    }

    #[test]
    fn agrees_with_filter_matches_on_a_grid() {
        let filters = [
            "#", "+", "a", "a/#", "a/+", "+/b", "+/+", "a/b", "a//b", "+/+/#", "/", "+/#",
            "$SYS/#", "$a/+",
        ];
        let topics = [
            "a", "b", "a/b", "a/", "/b", "a//b", "a/b/c", "/", "$SYS/x", "$a/b", "$a",
        ];
        let mut trie = Trie::new();
        for (i, s) in filters.iter().enumerate() {
            trie.insert(&f(s), i);
        }
        for tp in topics {
            let mut got: Vec<usize> = trie.matching(&t(tp)).into_iter().copied().collect();
            got.sort_unstable();
            let want: Vec<usize> = filters
                .iter()
                .enumerate()
                .filter(|(_, s)| f(s).matches_topic_str(tp))
                .map(|(i, _)| i)
                .collect();
            assert_eq!(got, want, "tópico {tp}");
        }
    }
}
