//! Abstração de modelo: estados, ações, invariantes e propriedades de liveness.

use std::fmt::Debug;
use std::hash::Hash;
use std::sync::Arc;

/// Invariante de segurança: predicado que deve valer em todo estado alcançável.
pub struct Property<S> {
    name: &'static str,
    check: Arc<dyn Fn(&S) -> bool + Send + Sync>,
}

impl<S> Property<S> {
    /// Cria um invariante nomeado a partir de um predicado.
    pub fn new<F>(name: &'static str, check: F) -> Self
    where
        F: Fn(&S) -> bool + Send + Sync + 'static,
    {
        Self {
            name,
            check: Arc::new(check),
        }
    }

    /// Nome do invariante.
    pub fn name(&self) -> &'static str {
        self.name
    }

    /// Avalia o predicado no estado dado.
    pub fn holds(&self, state: &S) -> bool {
        (self.check)(state)
    }
}

impl<S> Clone for Property<S> {
    fn clone(&self) -> Self {
        Self {
            name: self.name,
            check: Arc::clone(&self.check),
        }
    }
}

impl<S> Debug for Property<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Property({})", self.name)
    }
}

/// Liveness limitada: todo caminho a partir de um estado inicial deve atingir
/// um estado-objetivo em no máximo `within` passos.
pub struct Eventually<S> {
    name: &'static str,
    within: usize,
    goal: Arc<dyn Fn(&S) -> bool + Send + Sync>,
}

impl<S> Eventually<S> {
    /// Cria uma propriedade "eventualmente `goal` em até `within` passos".
    pub fn new<F>(name: &'static str, within: usize, goal: F) -> Self
    where
        F: Fn(&S) -> bool + Send + Sync + 'static,
    {
        Self {
            name,
            within,
            goal: Arc::new(goal),
        }
    }

    /// Nome da propriedade.
    pub fn name(&self) -> &'static str {
        self.name
    }

    /// Número máximo de passos permitido.
    pub fn within(&self) -> usize {
        self.within
    }

    /// Indica se o estado satisfaz o objetivo.
    pub fn reached(&self, state: &S) -> bool {
        (self.goal)(state)
    }
}

impl<S> Clone for Eventually<S> {
    fn clone(&self) -> Self {
        Self {
            name: self.name,
            within: self.within,
            goal: Arc::clone(&self.goal),
        }
    }
}

impl<S> Debug for Eventually<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Eventually({}, within={})", self.name, self.within)
    }
}

/// Sistema de transição verificável.
pub trait Model {
    /// Estado do sistema (comparável e com hash para deduplicação).
    type State: Clone + Eq + Hash + Debug;
    /// Ação (rótulo de transição).
    type Action: Clone + Debug;

    /// Estados iniciais.
    fn init_states(&self) -> Vec<Self::State>;

    /// Ações habilitadas no estado.
    fn actions(&self, state: &Self::State) -> Vec<Self::Action>;

    /// Aplica a ação; `None` se a ação não produz transição.
    fn next(&self, state: &Self::State, action: &Self::Action) -> Option<Self::State>;

    /// Invariantes de segurança (padrão: nenhum).
    fn invariants(&self) -> Vec<Property<Self::State>> {
        Vec::new()
    }

    /// Propriedades de liveness limitada (padrão: nenhuma).
    fn liveness(&self) -> Vec<Eventually<Self::State>> {
        Vec::new()
    }

    /// Estado final legítimo: sem sucessores, mas não é deadlock.
    fn is_terminal(&self, _state: &Self::State) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn property_avalia_e_clona() {
        let p = Property::new("grande", |s: &u32| *s > 3);
        let q = p.clone();
        assert!(p.holds(&4));
        assert!(!q.holds(&2));
        assert_eq!(q.name(), "grande");
        assert_eq!(format!("{p:?}"), "Property(grande)");
    }

    #[test]
    fn eventually_expoe_limites() {
        let e = Eventually::new("chega", 7, |s: &u8| *s == 3);
        let c = e.clone();
        assert_eq!(c.within(), 7);
        assert!(c.reached(&3));
        assert!(!e.reached(&2));
        assert_eq!(e.name(), "chega");
        assert!(format!("{e:?}").contains("within=7"));
    }

    struct Vazio;
    impl Model for Vazio {
        type State = u8;
        type Action = ();
        fn init_states(&self) -> Vec<u8> {
            vec![0]
        }
        fn actions(&self, _: &u8) -> Vec<()> {
            Vec::new()
        }
        fn next(&self, _: &u8, _: &()) -> Option<u8> {
            None
        }
    }

    #[test]
    fn padroes_do_trait() {
        let m = Vazio;
        assert!(m.invariants().is_empty());
        assert!(m.liveness().is_empty());
        assert!(!m.is_terminal(&0));
    }
}
