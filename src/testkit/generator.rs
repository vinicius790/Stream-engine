//! Geradores componíveis com *shrinking integrado*.
//!
//! Cada geração produz uma [`Tree`]: o valor gerado e, de forma preguiçosa, a lista de
//! candidatos "menores". Como `map`, `filter`, `zip` e `vec` operam sobre a árvore, o
//! shrinking funciona automaticamente para qualquer combinação de geradores.

use std::fmt;
use std::sync::Arc;

use super::error::{Result, TestkitError};
use super::rng::Rng;

/// Tamanho máximo permitido para coleções geradas (limite de memória).
pub const MAX_COLLECTION_LEN: usize = 1_000_000;

type Kids<T> = Arc<dyn Fn() -> Vec<Tree<T>> + Send + Sync>;
type Pred<T> = Arc<dyn Fn(&T) -> bool + Send + Sync>;
type GenFn<T> = Arc<dyn Fn(&mut Rng) -> Result<Tree<T>> + Send + Sync>;

/// Árvore de shrinking: um valor e seus candidatos menores (calculados sob demanda).
pub struct Tree<T> {
    value: T,
    kids: Kids<T>,
}

impl<T: Clone> Clone for Tree<T> {
    fn clone(&self) -> Self {
        Tree {
            value: self.value.clone(),
            kids: Arc::clone(&self.kids),
        }
    }
}

impl<T: fmt::Debug> fmt::Debug for Tree<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Tree")
            .field("value", &self.value)
            .finish_non_exhaustive()
    }
}

impl<T: Send + Sync + 'static> Tree<T> {
    /// Árvore sem filhos (valor que não encolhe).
    pub fn leaf(value: T) -> Self {
        Tree {
            value,
            kids: Arc::new(Vec::new),
        }
    }

    /// Árvore com filhos calculados por `kids` quando solicitados.
    pub fn new<F>(value: T, kids: F) -> Self
    where
        F: Fn() -> Vec<Tree<T>> + Send + Sync + 'static,
    {
        Tree {
            value,
            kids: Arc::new(kids),
        }
    }

    /// Valor da raiz.
    pub fn value(&self) -> &T {
        &self.value
    }

    /// Consome a árvore e devolve o valor da raiz.
    pub fn into_value(self) -> T {
        self.value
    }

    /// Candidatos menores, do mais agressivo para o mais conservador.
    pub fn children(&self) -> Vec<Tree<T>> {
        (self.kids)()
    }

    /// Aplica `f` à raiz e, preguiçosamente, a todos os descendentes.
    pub fn map<U>(self, f: Arc<dyn Fn(&T) -> U + Send + Sync>) -> Tree<U>
    where
        U: Send + Sync + 'static,
    {
        let value = f(&self.value);
        let kids = self.kids;
        Tree {
            value,
            kids: Arc::new(move || kids().into_iter().map(|c| c.map(Arc::clone(&f))).collect()),
        }
    }

    /// Poda descendentes que não satisfazem `pred` (a raiz é mantida).
    pub fn filter_tree(self, pred: Pred<T>) -> Tree<T> {
        let kids = self.kids;
        Tree {
            value: self.value,
            kids: Arc::new(move || {
                kids()
                    .into_iter()
                    .filter(|c| pred(&c.value))
                    .map(|c| c.filter_tree(Arc::clone(&pred)))
                    .collect()
            }),
        }
    }
}

impl<T: Clone + Send + Sync + 'static> Tree<T> {
    /// Combina duas árvores; encolhe primeiro o lado esquerdo, depois o direito.
    pub fn pair<U>(self, other: Tree<U>) -> Tree<(T, U)>
    where
        U: Clone + Send + Sync + 'static,
    {
        let value = (self.value.clone(), other.value.clone());
        Tree {
            value,
            kids: Arc::new(move || {
                let mut out = Vec::new();
                for a in self.children() {
                    out.push(a.pair(other.clone()));
                }
                for b in other.children() {
                    out.push(self.clone().pair(b));
                }
                out
            }),
        }
    }
}

/// Árvore de um vetor: remoções (blocos grandes primeiro) e depois shrink de elementos.
fn vec_tree<T>(trees: Vec<Tree<T>>, min_len: usize) -> Tree<Vec<T>>
where
    T: Clone + Send + Sync + 'static,
{
    let value: Vec<T> = trees.iter().map(|t| t.value.clone()).collect();
    Tree {
        value,
        kids: Arc::new(move || {
            let n = trees.len();
            let mut out = Vec::new();
            let mut chunk = n;
            while chunk >= 1 {
                let mut start = 0;
                while start < n {
                    let end = (start + chunk).min(n);
                    if n - (end - start) >= min_len {
                        let mut rest = trees[..start].to_vec();
                        rest.extend_from_slice(&trees[end..]);
                        out.push(vec_tree(rest, min_len));
                    }
                    start += chunk;
                }
                chunk /= 2;
            }
            for (i, t) in trees.iter().enumerate() {
                for child in t.children() {
                    let mut next = trees.clone();
                    next[i] = child;
                    out.push(vec_tree(next, min_len));
                }
            }
            out
        }),
    }
}

/// Árvore de inteiro que encolhe em direção a `target`.
fn int_tree(value: i64, target: i64) -> Tree<i64> {
    Tree::new(value, move || {
        if value == target {
            return Vec::new();
        }
        let mut out = vec![int_tree(target, target)];
        let mut delta = (i128::from(value) - i128::from(target)) / 2;
        while delta != 0 {
            if let Ok(c) = i64::try_from(i128::from(value) - delta) {
                out.push(int_tree(c, target));
            }
            delta /= 2;
        }
        out
    })
}

/// Gerador de valores `T` com shrinking integrado.
pub struct Gen<T> {
    f: GenFn<T>,
}

impl<T> Clone for Gen<T> {
    fn clone(&self) -> Self {
        Gen {
            f: Arc::clone(&self.f),
        }
    }
}

impl<T> fmt::Debug for Gen<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Gen").finish_non_exhaustive()
    }
}

impl<T: Clone + Send + Sync + 'static> Gen<T> {
    /// Cria um gerador a partir de uma função que devolve a árvore de shrink.
    pub fn new<F>(f: F) -> Self
    where
        F: Fn(&mut Rng) -> Result<Tree<T>> + Send + Sync + 'static,
    {
        Gen { f: Arc::new(f) }
    }

    /// Gera uma árvore de shrink.
    pub fn generate(&self, rng: &mut Rng) -> Result<Tree<T>> {
        (self.f)(rng)
    }

    /// Gera apenas o valor (sem a árvore).
    pub fn sample(&self, rng: &mut Rng) -> Result<T> {
        self.generate(rng).map(Tree::into_value)
    }

    /// Gerador que sempre devolve `value`.
    pub fn constant(value: T) -> Gen<T> {
        Gen::new(move |_| Ok(Tree::leaf(value.clone())))
    }

    /// Transforma os valores gerados (o shrinking é preservado).
    pub fn map<U, F>(self, f: F) -> Gen<U>
    where
        U: Clone + Send + Sync + 'static,
        F: Fn(&T) -> U + Send + Sync + 'static,
    {
        let f: Arc<dyn Fn(&T) -> U + Send + Sync> = Arc::new(f);
        Gen::new(move |rng| self.generate(rng).map(|t| t.map(Arc::clone(&f))))
    }

    /// Mantém só valores que satisfazem `pred`; tenta até `max_retries` vezes extras.
    ///
    /// Esgotadas as tentativas, a geração falha com [`TestkitError::FilterExhausted`].
    pub fn filter<F>(self, max_retries: usize, pred: F) -> Gen<T>
    where
        F: Fn(&T) -> bool + Send + Sync + 'static,
    {
        let pred: Pred<T> = Arc::new(pred);
        Gen::new(move |rng| {
            for _ in 0..=max_retries {
                let tree = self.generate(rng)?;
                if pred(tree.value()) {
                    return Ok(tree.filter_tree(Arc::clone(&pred)));
                }
            }
            Err(TestkitError::FilterExhausted {
                retries: max_retries,
            })
        })
    }

    /// Par de dois geradores.
    pub fn zip<U>(self, other: Gen<U>) -> Gen<(T, U)>
    where
        U: Clone + Send + Sync + 'static,
    {
        Gen::new(move |rng| {
            let a = self.generate(rng)?;
            let b = other.generate(rng)?;
            Ok(a.pair(b))
        })
    }

    /// Vetor com tamanho em `[min, max]`; encolhe removendo blocos e depois elementos.
    pub fn vec(self, min: usize, max: usize) -> Gen<Vec<T>> {
        Gen::new(move |rng| {
            if min > max {
                return Err(TestkitError::InvalidRange {
                    lo: min as i128,
                    hi: max as i128,
                });
            }
            if max > MAX_COLLECTION_LEN {
                return Err(TestkitError::InvalidConfig(format!(
                    "tamanho máximo {max} excede {MAX_COLLECTION_LEN}"
                )));
            }
            let len = min + rng.below(max - min + 1);
            let mut trees = Vec::with_capacity(len);
            for _ in 0..len {
                trees.push(self.generate(rng)?);
            }
            Ok(vec_tree(trees, min))
        })
    }

    /// Escolhe uma das alternativas (uniformemente); o shrink é o da alternativa escolhida.
    pub fn one_of(gens: Vec<Gen<T>>) -> Gen<T> {
        Gen::new(move |rng| {
            if gens.is_empty() {
                return Err(TestkitError::EmptyChoice);
            }
            let i = rng.below(gens.len());
            gens[i].generate(rng)
        })
    }

    /// Escolhe um dos itens; encolhe em direção ao primeiro.
    pub fn elements(items: Vec<T>) -> Gen<T> {
        let items = Arc::new(items);
        Gen::new(move |rng| {
            if items.is_empty() {
                return Err(TestkitError::EmptyChoice);
            }
            let n = items.len();
            let idx = i64::try_from(rng.below(n)).unwrap_or(0);
            let items = Arc::clone(&items);
            Ok(int_tree(idx, 0).map(Arc::new(move |i: &i64| {
                items[usize::try_from(*i).unwrap_or(0) % n].clone()
            })))
        })
    }
}

/// Inteiro uniforme em `[lo, hi]`; encolhe em direção a 0 (ou ao limite mais próximo).
pub fn int_range(lo: i64, hi: i64) -> Gen<i64> {
    Gen::new(move |rng| {
        let v = rng.range_i64(lo, hi)?;
        Ok(int_tree(v, 0i64.clamp(lo, hi)))
    })
}

/// `usize` uniforme em `[lo, hi]`; encolhe em direção a `lo`.
pub fn usize_range(lo: usize, hi: usize) -> Gen<usize> {
    let to_i = |x: usize| i64::try_from(x).unwrap_or(i64::MAX);
    Gen::new(move |rng| {
        let (l, h) = (to_i(lo), to_i(hi));
        let v = rng.range_i64(l, h)?;
        Ok(int_tree(v, l).map(Arc::new(|x: &i64| usize::try_from(*x).unwrap_or(0))))
    })
}

/// Booleano; encolhe para `false`.
pub fn bool_gen() -> Gen<bool> {
    int_range(0, 1).map(|v| *v == 1)
}

/// String de letras minúsculas com tamanho em `[min, max]`.
pub fn string(min: usize, max: usize) -> Gen<String> {
    string_from("abcdefghijklmnopqrstuvwxyz", min, max)
}

/// String com caracteres de `alphabet` e tamanho em `[min, max]`; encolhe para o primeiro
/// caractere do alfabeto e para tamanhos menores.
pub fn string_from(alphabet: &str, min: usize, max: usize) -> Gen<String> {
    let chars: Vec<char> = alphabet.chars().collect();
    Gen::elements(chars)
        .vec(min, max)
        .map(|v| v.iter().collect::<String>())
}

/// Tripla de geradores.
pub fn tuple3<A, B, C>(a: Gen<A>, b: Gen<B>, c: Gen<C>) -> Gen<(A, B, C)>
where
    A: Clone + Send + Sync + 'static,
    B: Clone + Send + Sync + 'static,
    C: Clone + Send + Sync + 'static,
{
    a.zip(b)
        .zip(c)
        .map(|((a, b), c)| (a.clone(), b.clone(), c.clone()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rng() -> Rng {
        Rng::new(12345)
    }

    /// Percorre toda a árvore até a profundidade dada, validando uma invariante.
    fn walk<T: Send + Sync + 'static>(t: &Tree<T>, depth: usize, ok: &dyn Fn(&T) -> bool) {
        assert!(ok(t.value()));
        if depth == 0 {
            return;
        }
        for c in t.children().iter().take(6) {
            walk(c, depth - 1, ok);
        }
    }

    #[test]
    fn int_range_in_bounds_and_tree_in_bounds() {
        let g = int_range(-5, 20);
        let mut r = rng();
        for _ in 0..100 {
            let t = g.generate(&mut r).unwrap();
            walk(&t, 3, &|v| (-5..=20).contains(v));
        }
    }

    #[test]
    fn int_shrinks_toward_zero_first() {
        let t = int_tree(40, 0);
        let kids = t.children();
        assert_eq!(*kids[0].value(), 0);
        assert_eq!(*kids[1].value(), 20);
        assert_eq!(*kids.last().unwrap().value(), 39);
        assert!(int_tree(0, 0).children().is_empty());
        assert_eq!(
            int_tree(1, 0)
                .children()
                .iter()
                .map(|k| *k.value())
                .collect::<Vec<_>>(),
            vec![0]
        );
    }

    #[test]
    fn int_range_target_is_clamped() {
        let g = int_range(10, 50);
        let mut r = rng();
        let t = g.generate(&mut r).unwrap();
        if *t.value() != 10 {
            assert_eq!(*t.children()[0].value(), 10);
        }
        let neg = int_range(-9, -3);
        let t = neg.generate(&mut r).unwrap();
        if *t.value() != -3 {
            assert_eq!(*t.children()[0].value(), -3);
        }
    }

    #[test]
    fn int_range_extreme_bounds() {
        let g = int_range(i64::MIN, i64::MAX);
        let mut r = rng();
        for _ in 0..20 {
            let t = g.generate(&mut r).unwrap();
            let _ = t.children();
        }
        assert!(matches!(
            int_range(3, 1).generate(&mut r),
            Err(TestkitError::InvalidRange { .. })
        ));
    }

    #[test]
    fn usize_range_shrinks_to_lo() {
        let g = usize_range(3, 9);
        let mut r = rng();
        for _ in 0..50 {
            let t = g.generate(&mut r).unwrap();
            walk(&t, 3, &|v| (3..=9).contains(v));
            if *t.value() != 3 {
                assert_eq!(*t.children()[0].value(), 3);
            }
        }
    }

    #[test]
    fn bool_gen_produces_both_and_shrinks_to_false() {
        let g = bool_gen();
        let mut r = rng();
        let samples: Vec<_> = (0..60).map(|_| g.generate(&mut r).unwrap()).collect();
        assert!(samples.iter().any(|t| *t.value()));
        assert!(samples.iter().any(|t| !*t.value()));
        let t = samples.iter().find(|t| *t.value()).unwrap();
        assert!(!*t.children()[0].value());
    }

    #[test]
    fn vec_respects_size_bounds() {
        let g = int_range(0, 9).vec(2, 6);
        let mut r = rng();
        for _ in 0..100 {
            let t = g.generate(&mut r).unwrap();
            walk(&t, 3, &|v| (2..=6).contains(&v.len()));
        }
    }

    #[test]
    fn vec_errors() {
        let mut r = rng();
        assert!(int_range(0, 1).vec(5, 2).generate(&mut r).is_err());
        assert!(matches!(
            int_range(0, 1)
                .vec(0, MAX_COLLECTION_LEN + 1)
                .generate(&mut r),
            Err(TestkitError::InvalidConfig(_))
        ));
    }

    #[test]
    fn vec_shrinks_by_removal_first() {
        let t = vec_tree((1..=4).map(Tree::leaf).collect(), 0);
        let kids = t.children();
        assert!(kids[0].value().is_empty());
        assert!(kids.iter().any(|k| k.value() == &vec![3, 4]));
        assert!(kids.iter().any(|k| k.value() == &vec![1, 2, 4]));
        // com mínimo 2, nunca encolhe abaixo de 2
        let t = vec_tree((1..=4).map(Tree::leaf).collect(), 2);
        assert!(t.children().iter().all(|k| k.value().len() >= 2));
    }

    #[test]
    fn vec_shrinks_elements_after_removal() {
        let t = vec_tree(vec![int_tree(8, 0)], 1);
        let kids = t.children();
        assert_eq!(kids[0].value(), &vec![0]);
        assert!(kids.iter().any(|k| k.value() == &vec![7]));
    }

    #[test]
    fn map_preserves_shrinking() {
        let g = int_range(0, 100).map(|x| x * 2);
        let mut r = rng();
        for _ in 0..30 {
            let t = g.generate(&mut r).unwrap();
            walk(&t, 3, &|v| v % 2 == 0);
            if *t.value() != 0 {
                assert_eq!(*t.children()[0].value(), 0);
            }
        }
    }

    #[test]
    fn filter_keeps_invariant_in_tree() {
        let g = int_range(0, 200).filter(50, |x| x % 2 == 0);
        let mut r = rng();
        for _ in 0..50 {
            let t = g.generate(&mut r).unwrap();
            walk(&t, 4, &|v| v % 2 == 0);
        }
    }

    #[test]
    fn filter_exhausts_retries() {
        let g = int_range(0, 10).filter(3, |x| *x > 100);
        let mut r = rng();
        assert_eq!(
            g.generate(&mut r).unwrap_err(),
            TestkitError::FilterExhausted { retries: 3 }
        );
        // zero retries = uma única tentativa
        let g = Gen::constant(1i64).filter(0, |x| *x == 1);
        assert_eq!(g.sample(&mut r).unwrap(), 1);
    }

    #[test]
    fn zip_shrinks_both_sides() {
        let t = int_tree(4, 0).pair(int_tree(6, 0));
        assert_eq!(t.value(), &(4, 6));
        let vals: Vec<_> = t.children().iter().map(|k| *k.value()).collect();
        assert_eq!(vals[0], (0, 6));
        assert!(vals.contains(&(4, 0)));
        assert!(vals.contains(&(4, 5)));
    }

    #[test]
    fn tuple3_generates_in_ranges() {
        let g = tuple3(int_range(0, 3), bool_gen(), string(1, 3));
        let mut r = rng();
        for _ in 0..50 {
            let (a, _b, c) = g.sample(&mut r).unwrap();
            assert!((0..=3).contains(&a));
            assert!((1..=3).contains(&c.len()));
        }
    }

    #[test]
    fn one_of_and_elements() {
        let mut r = rng();
        let g = Gen::one_of(vec![
            Gen::constant(1i64),
            Gen::constant(2),
            Gen::constant(3),
        ]);
        let seen: std::collections::BTreeSet<i64> =
            (0..100).map(|_| g.sample(&mut r).unwrap()).collect();
        assert_eq!(seen.len(), 3);
        assert_eq!(
            Gen::<i64>::one_of(vec![]).generate(&mut r).unwrap_err(),
            TestkitError::EmptyChoice
        );
        let e = Gen::elements(vec!['x', 'y', 'z']);
        for _ in 0..30 {
            let t = e.generate(&mut r).unwrap();
            if *t.value() != 'x' {
                assert_eq!(*t.children()[0].value(), 'x');
            }
        }
        assert_eq!(
            Gen::<u8>::elements(vec![]).generate(&mut r).unwrap_err(),
            TestkitError::EmptyChoice
        );
    }

    #[test]
    fn strings_use_alphabet_and_bounds() {
        let mut r = rng();
        let g = string_from("ab", 0, 8);
        for _ in 0..60 {
            let s = g.sample(&mut r).unwrap();
            assert!(s.len() <= 8 && s.chars().all(|c| c == 'a' || c == 'b'));
        }
        let s = string(4, 4).sample(&mut r).unwrap();
        assert_eq!(s.len(), 4);
        // alfabeto vazio só serve para strings vazias
        let empty = string_from("", 0, 0);
        assert_eq!(empty.sample(&mut r).unwrap(), "");
        assert!(string_from("", 1, 2).sample(&mut r).is_err());
    }

    #[test]
    fn constant_and_determinism() {
        let g = Gen::constant(7i64);
        assert_eq!(g.sample(&mut rng()).unwrap(), 7);
        assert!(g.generate(&mut rng()).unwrap().children().is_empty());
        let g = int_range(0, 1000).vec(0, 10);
        assert_eq!(
            g.sample(&mut Rng::new(5)).unwrap(),
            g.sample(&mut Rng::new(5)).unwrap()
        );
    }

    #[test]
    fn debug_impls_do_not_panic() {
        let t = Tree::leaf(3);
        assert!(format!("{t:?}").contains("Tree"));
        assert!(format!("{:?}", int_range(0, 1)).contains("Gen"));
    }
}
