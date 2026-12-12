//! Verificador BFS de estados explícitos com contraexemplos mínimos.

use std::collections::hash_map::DefaultHasher;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};

use super::model::{Eventually, Model, Property};
use super::{Result, VerifyError};

/// Configuração do verificador.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckerConfig {
    /// Máximo de estados armazenados (memória limitada).
    pub max_states: usize,
    /// Profundidade máxima de expansão da busca.
    pub max_depth: usize,
    /// Reporta estados sem sucessores que não são terminais.
    pub check_deadlock: bool,
    /// Verifica as propriedades de liveness do modelo.
    pub check_liveness: bool,
}

impl Default for CheckerConfig {
    fn default() -> Self {
        Self {
            max_states: 1_000_000,
            max_depth: usize::MAX,
            check_deadlock: true,
            check_liveness: true,
        }
    }
}

/// Execução: estado inicial seguido de passos (ação, estado resultante).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Trace<S, A> {
    /// Estado inicial da execução.
    pub initial: S,
    /// Passos executados, em ordem.
    pub steps: Vec<(A, S)>,
}

impl<S: std::fmt::Debug, A: std::fmt::Debug> Trace<S, A> {
    /// Número de passos.
    pub fn len(&self) -> usize {
        self.steps.len()
    }

    /// Indica se não há passos (violação já no estado inicial).
    pub fn is_empty(&self) -> bool {
        self.steps.is_empty()
    }

    /// Último estado da execução.
    pub fn last_state(&self) -> &S {
        self.steps.last().map_or(&self.initial, |(_, s)| s)
    }

    /// Texto legível da execução, um passo por linha.
    pub fn render(&self) -> String {
        let mut out = format!("  init: {:?}\n", self.initial);
        for (i, (a, s)) in self.steps.iter().enumerate() {
            out.push_str(&format!("  {:>3}. {:?} -> {:?}\n", i + 1, a, s));
        }
        out
    }
}

/// Tipo de violação encontrada.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ViolationKind {
    /// Invariante violado (nome).
    Invariant(String),
    /// Estado sem sucessores e não terminal.
    Deadlock,
    /// Liveness limitada violada (nome).
    Liveness(String),
}

/// Violação com seu contraexemplo.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Violation<S, A> {
    /// Natureza da violação.
    pub kind: ViolationKind,
    /// Contraexemplo (o mais curto encontrado pela BFS).
    pub trace: Trace<S, A>,
}

/// Veredito da verificação.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict<S, A> {
    /// Espaço de estados esgotado sem violações.
    Verified,
    /// Violação encontrada.
    Violated(Violation<S, A>),
    /// Sem violações, mas a busca foi truncada por limites.
    BoundReached,
}

/// Estatísticas da exploração de segurança.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Stats {
    /// Estados distintos descobertos.
    pub states: usize,
    /// Transições examinadas.
    pub transitions: usize,
    /// Maior profundidade alcançada.
    pub max_depth: usize,
    /// Verdadeiro se algum limite truncou a busca.
    pub truncated: bool,
}

/// Relatório final.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Report<S, A> {
    /// Veredito.
    pub verdict: Verdict<S, A>,
    /// Estatísticas.
    pub stats: Stats,
}

impl<S, A> Report<S, A> {
    /// Verdadeiro se o espaço foi totalmente verificado sem violações.
    pub fn is_verified(&self) -> bool {
        matches!(self.verdict, Verdict::Verified)
    }

    /// Violação, se houver.
    pub fn violation(&self) -> Option<&Violation<S, A>> {
        match &self.verdict {
            Verdict::Violated(v) => Some(v),
            _ => None,
        }
    }
}

struct Node<S, A> {
    state: S,
    parent: Option<usize>,
    action: Option<A>,
    depth: usize,
}

/// Grafo de descoberta com índice por hash (colisões resolvidas por igualdade).
struct Graph<S, A> {
    nodes: Vec<Node<S, A>>,
    index: HashMap<u64, Vec<usize>>,
    layered: bool,
}

impl<S: Clone + Eq + Hash, A: Clone> Graph<S, A> {
    fn new(layered: bool) -> Self {
        Self {
            nodes: Vec::new(),
            index: HashMap::new(),
            layered,
        }
    }

    fn key(&self, state: &S, depth: usize) -> u64 {
        let mut h = DefaultHasher::new();
        state.hash(&mut h);
        if self.layered {
            depth.hash(&mut h);
        }
        h.finish()
    }

    fn contains(&self, state: &S, depth: usize) -> bool {
        self.index
            .get(&self.key(state, depth))
            .is_some_and(|bucket| {
                bucket.iter().any(|&i| {
                    self.nodes
                        .get(i)
                        .is_some_and(|n| n.state == *state && (!self.layered || n.depth == depth))
                })
            })
    }

    fn push(&mut self, state: S, parent: Option<usize>, action: Option<A>, depth: usize) -> usize {
        let key = self.key(&state, depth);
        let i = self.nodes.len();
        self.nodes.push(Node {
            state,
            parent,
            action,
            depth,
        });
        self.index.entry(key).or_default().push(i);
        i
    }

    fn trace(&self, mut idx: usize) -> Option<Trace<S, A>> {
        let mut steps = Vec::new();
        loop {
            let n = self.nodes.get(idx)?;
            match (n.parent, &n.action) {
                (Some(p), Some(a)) => {
                    steps.push((a.clone(), n.state.clone()));
                    idx = p;
                }
                _ => {
                    steps.reverse();
                    return Some(Trace {
                        initial: n.state.clone(),
                        steps,
                    });
                }
            }
        }
    }
}

fn first_broken<S>(props: &[Property<S>], state: &S) -> Option<&'static str> {
    props.iter().find(|p| !p.holds(state)).map(|p| p.name())
}

fn violation<S: Clone + Eq + Hash, A: Clone>(
    g: &Graph<S, A>,
    idx: usize,
    kind: ViolationKind,
) -> Result<Violation<S, A>> {
    let trace = g
        .trace(idx)
        .ok_or_else(|| VerifyError::InvalidModel("grafo de busca inconsistente".into()))?;
    Ok(Violation { kind, trace })
}

/// Verificador de modelos.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Checker {
    config: CheckerConfig,
}

impl Checker {
    /// Cria um verificador validando a configuração.
    pub fn new(config: CheckerConfig) -> Result<Self> {
        if config.max_states == 0 {
            return Err(VerifyError::InvalidConfig("max_states deve ser > 0".into()));
        }
        Ok(Self { config })
    }

    /// Configuração em uso.
    pub fn config(&self) -> &CheckerConfig {
        &self.config
    }

    /// Verifica invariantes, deadlock e liveness do modelo.
    pub fn check<M: Model>(&self, model: &M) -> Result<Report<M::State, M::Action>> {
        let inits = model.init_states();
        if inits.is_empty() {
            return Err(VerifyError::InvalidModel("sem estados iniciais".into()));
        }
        let (found, mut stats) = self.explore_safety(model, &inits)?;
        if let Some(v) = found {
            return Ok(Report {
                verdict: Verdict::Violated(v),
                stats,
            });
        }
        if self.config.check_liveness {
            for ev in model.liveness() {
                let (found, trunc) = self.explore_eventually(model, &inits, &ev)?;
                if let Some(v) = found {
                    return Ok(Report {
                        verdict: Verdict::Violated(v),
                        stats,
                    });
                }
                stats.truncated |= trunc;
            }
        }
        let verdict = if stats.truncated {
            Verdict::BoundReached
        } else {
            Verdict::Verified
        };
        Ok(Report { verdict, stats })
    }

    #[allow(clippy::type_complexity)]
    fn explore_safety<M: Model>(
        &self,
        model: &M,
        inits: &[M::State],
    ) -> Result<(Option<Violation<M::State, M::Action>>, Stats)> {
        let props = model.invariants();
        let cfg = &self.config;
        let mut g: Graph<M::State, M::Action> = Graph::new(false);
        let mut stats = Stats::default();
        for s in inits {
            if g.contains(s, 0) {
                continue;
            }
            if g.nodes.len() >= cfg.max_states {
                stats.truncated = true;
                continue;
            }
            let i = g.push(s.clone(), None, None, 0);
            stats.states = g.nodes.len();
            if let Some(name) = first_broken(&props, s) {
                let v = violation(&g, i, ViolationKind::Invariant(name.to_string()))?;
                return Ok((Some(v), stats));
            }
        }
        let mut head = 0;
        while head < g.nodes.len() {
            let idx = head;
            head += 1;
            let (state, depth) = match g.nodes.get(idx) {
                Some(n) => (n.state.clone(), n.depth),
                None => break,
            };
            let acts = model.actions(&state);
            if depth >= cfg.max_depth && !acts.is_empty() {
                stats.truncated = true;
                continue;
            }
            let mut succ = 0usize;
            for a in acts {
                let Some(ns) = model.next(&state, &a) else {
                    continue;
                };
                succ += 1;
                stats.transitions = stats.transitions.saturating_add(1);
                if g.contains(&ns, 0) {
                    continue;
                }
                if g.nodes.len() >= cfg.max_states {
                    stats.truncated = true;
                    continue;
                }
                let nd = depth.saturating_add(1);
                let broken = first_broken(&props, &ns);
                let i = g.push(ns, Some(idx), Some(a), nd);
                stats.states = g.nodes.len();
                stats.max_depth = stats.max_depth.max(nd);
                if let Some(name) = broken {
                    let v = violation(&g, i, ViolationKind::Invariant(name.to_string()))?;
                    return Ok((Some(v), stats));
                }
            }
            if succ == 0 && cfg.check_deadlock && !model.is_terminal(&state) {
                let v = violation(&g, idx, ViolationKind::Deadlock)?;
                return Ok((Some(v), stats));
            }
        }
        Ok((None, stats))
    }

    /// Exploração em camadas: um estado é distinto por (estado, profundidade),
    /// o que detecta ciclos que nunca alcançam o objetivo.
    #[allow(clippy::type_complexity)]
    fn explore_eventually<M: Model>(
        &self,
        model: &M,
        inits: &[M::State],
        ev: &Eventually<M::State>,
    ) -> Result<(Option<Violation<M::State, M::Action>>, bool)> {
        let kind = || ViolationKind::Liveness(ev.name().to_string());
        let mut g: Graph<M::State, M::Action> = Graph::new(true);
        let mut truncated = false;
        let mut frontier = Vec::new();
        for s in inits {
            if g.contains(s, 0) {
                continue;
            }
            if g.nodes.len() >= self.config.max_states {
                truncated = true;
                continue;
            }
            frontier.push(g.push(s.clone(), None, None, 0));
        }
        let mut depth = 0usize;
        while !frontier.is_empty() {
            let mut next_layer = Vec::new();
            for &i in &frontier {
                let state = match g.nodes.get(i) {
                    Some(n) => n.state.clone(),
                    None => continue,
                };
                if ev.reached(&state) {
                    continue;
                }
                if depth >= ev.within() {
                    return Ok((Some(violation(&g, i, kind())?), truncated));
                }
                let mut succ = 0usize;
                for a in model.actions(&state) {
                    let Some(ns) = model.next(&state, &a) else {
                        continue;
                    };
                    succ += 1;
                    let nd = depth.saturating_add(1);
                    if g.contains(&ns, nd) {
                        continue;
                    }
                    if g.nodes.len() >= self.config.max_states {
                        truncated = true;
                        continue;
                    }
                    next_layer.push(g.push(ns, Some(i), Some(a), nd));
                }
                if succ == 0 {
                    return Ok((Some(violation(&g, i, kind())?), truncated));
                }
            }
            frontier = next_layer;
            depth = depth.saturating_add(1);
        }
        Ok((None, truncated))
    }
}

/// Confere se um traço é uma execução legal do modelo (estado inicial válido
/// e cada passo produzido por `next`).
pub fn validate_trace<M: Model>(model: &M, trace: &Trace<M::State, M::Action>) -> bool {
    if !model.init_states().contains(&trace.initial) {
        return false;
    }
    let mut cur = trace.initial.clone();
    for (a, s) in &trace.steps {
        match model.next(&cur, a) {
            Some(n) if n == *s => cur = n,
            _ => return false,
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Toy {
        limit: u8,
        wrap: bool,
        terminal: bool,
        bad: Option<u8>,
        live: Option<(u8, usize)>,
    }

    impl Toy {
        fn new(limit: u8) -> Self {
            Self {
                limit,
                wrap: false,
                terminal: true,
                bad: None,
                live: None,
            }
        }
    }

    impl Model for Toy {
        type State = u8;
        type Action = &'static str;
        fn init_states(&self) -> Vec<u8> {
            vec![0]
        }
        fn actions(&self, s: &u8) -> Vec<&'static str> {
            if *s < self.limit {
                vec!["inc"]
            } else if self.wrap {
                vec!["wrap"]
            } else {
                Vec::new()
            }
        }
        fn next(&self, s: &u8, a: &&'static str) -> Option<u8> {
            match *a {
                "inc" => s.checked_add(1),
                "wrap" => Some(0),
                _ => None,
            }
        }
        fn invariants(&self) -> Vec<Property<u8>> {
            match self.bad {
                Some(b) => vec![Property::new("nao_ruim", move |s: &u8| *s != b)],
                None => Vec::new(),
            }
        }
        fn liveness(&self) -> Vec<Eventually<u8>> {
            match self.live {
                Some((g, k)) => vec![Eventually::new("chega", k, move |s: &u8| *s == g)],
                None => Vec::new(),
            }
        }
        fn is_terminal(&self, s: &u8) -> bool {
            self.terminal && *s == self.limit
        }
    }

    fn run(m: &Toy, cfg: CheckerConfig) -> Report<u8, &'static str> {
        Checker::new(cfg).unwrap().check(m).unwrap()
    }

    #[test]
    fn ciclo_e_verificado_com_contagem_exata() {
        let mut m = Toy::new(3);
        m.wrap = true;
        let r = run(&m, CheckerConfig::default());
        assert!(r.is_verified());
        assert_eq!(r.stats.states, 4);
        assert_eq!(r.stats.transitions, 4);
        assert!(!r.stats.truncated);
    }

    #[test]
    fn invariante_violado_gera_traco_minimo() {
        let mut m = Toy::new(9);
        m.bad = Some(4);
        let r = run(&m, CheckerConfig::default());
        let v = r.violation().unwrap();
        assert_eq!(v.kind, ViolationKind::Invariant("nao_ruim".into()));
        assert_eq!(v.trace.len(), 4);
        assert_eq!(*v.trace.last_state(), 4);
        assert!(validate_trace(&m, &v.trace));
        assert!(v.trace.render().contains("inc"));
        assert!(!v.trace.is_empty());
    }

    #[test]
    fn violacao_no_estado_inicial_tem_traco_vazio() {
        let mut m = Toy::new(3);
        m.bad = Some(0);
        let r = run(&m, CheckerConfig::default());
        let v = r.violation().unwrap();
        assert!(v.trace.is_empty());
        assert_eq!(*v.trace.last_state(), 0);
    }

    #[test]
    fn deadlock_detectado_e_terminal_aceito() {
        let mut m = Toy::new(3);
        m.terminal = false;
        let r = run(&m, CheckerConfig::default());
        let v = r.violation().unwrap();
        assert_eq!(v.kind, ViolationKind::Deadlock);
        assert_eq!(v.trace.len(), 3);
        m.terminal = true;
        assert!(run(&m, CheckerConfig::default()).is_verified());
        m.terminal = false;
        let cfg = CheckerConfig {
            check_deadlock: false,
            ..CheckerConfig::default()
        };
        assert!(run(&m, cfg).is_verified());
    }

    #[test]
    fn limite_de_estados_trunca() {
        let m = Toy::new(100);
        let cfg = CheckerConfig {
            max_states: 10,
            ..CheckerConfig::default()
        };
        let r = run(&m, cfg);
        assert_eq!(r.verdict, Verdict::BoundReached);
        assert_eq!(r.stats.states, 10);
        assert!(r.stats.truncated);
    }

    #[test]
    fn limite_de_profundidade_trunca() {
        let m = Toy::new(100);
        let cfg = CheckerConfig {
            max_depth: 5,
            ..CheckerConfig::default()
        };
        let r = run(&m, cfg);
        assert_eq!(r.verdict, Verdict::BoundReached);
        assert_eq!(r.stats.states, 6);
        assert_eq!(r.stats.max_depth, 5);
    }

    #[test]
    fn liveness_limitada() {
        let mut m = Toy::new(5);
        m.live = Some((5, 5));
        assert!(run(&m, CheckerConfig::default()).is_verified());
        m.live = Some((5, 4));
        let r = run(&m, CheckerConfig::default());
        let v = r.violation().unwrap();
        assert_eq!(v.kind, ViolationKind::Liveness("chega".into()));
        assert_eq!(v.trace.len(), 4);
        assert!(validate_trace(&m, &v.trace));
    }

    #[test]
    fn liveness_detecta_ciclo_sem_objetivo() {
        let mut m = Toy::new(3);
        m.wrap = true;
        m.live = Some((9, 100));
        let r = run(&m, CheckerConfig::default());
        let v = r.violation().unwrap();
        assert!(matches!(v.kind, ViolationKind::Liveness(_)));
        assert_eq!(v.trace.len(), 100);
    }

    #[test]
    fn liveness_detecta_estado_preso() {
        let mut m = Toy::new(3);
        m.live = Some((9, 100));
        let r = run(&m, CheckerConfig::default());
        let v = r.violation().unwrap();
        assert!(matches!(v.kind, ViolationKind::Liveness(_)));
        assert_eq!(v.trace.len(), 3);
    }

    #[test]
    fn liveness_desligada_e_ignorada() {
        let mut m = Toy::new(3);
        m.live = Some((9, 100));
        let cfg = CheckerConfig {
            check_liveness: false,
            ..CheckerConfig::default()
        };
        assert!(run(&m, cfg).is_verified());
    }

    #[test]
    fn config_invalida_e_modelo_sem_init() {
        let cfg = CheckerConfig {
            max_states: 0,
            ..CheckerConfig::default()
        };
        assert!(matches!(
            Checker::new(cfg),
            Err(VerifyError::InvalidConfig(_))
        ));

        struct Sem;
        impl Model for Sem {
            type State = u8;
            type Action = ();
            fn init_states(&self) -> Vec<u8> {
                Vec::new()
            }
            fn actions(&self, _: &u8) -> Vec<()> {
                Vec::new()
            }
            fn next(&self, _: &u8, _: &()) -> Option<u8> {
                None
            }
        }
        assert!(matches!(
            Checker::default().check(&Sem),
            Err(VerifyError::InvalidModel(_))
        ));
    }

    #[test]
    fn traco_adulterado_e_rejeitado() {
        let mut m = Toy::new(9);
        m.bad = Some(3);
        let r = run(&m, CheckerConfig::default());
        let mut t = r.violation().unwrap().trace.clone();
        assert!(validate_trace(&m, &t));
        t.steps[0].1 = 7;
        assert!(!validate_trace(&m, &t));
        let mut t2 = r.violation().unwrap().trace.clone();
        t2.initial = 5;
        assert!(!validate_trace(&m, &t2));
    }

    #[derive(Clone, PartialEq, Eq, Debug)]
    struct Colide(u8);
    impl Hash for Colide {
        fn hash<H: Hasher>(&self, _: &mut H) {}
    }

    struct Colisao;
    impl Model for Colisao {
        type State = Colide;
        type Action = ();
        fn init_states(&self) -> Vec<Colide> {
            vec![Colide(0), Colide(0)]
        }
        fn actions(&self, s: &Colide) -> Vec<()> {
            if s.0 < 5 {
                vec![()]
            } else {
                Vec::new()
            }
        }
        fn next(&self, s: &Colide, _: &()) -> Option<Colide> {
            Some(Colide(s.0 + 1))
        }
        fn is_terminal(&self, s: &Colide) -> bool {
            s.0 == 5
        }
    }

    #[test]
    fn colisoes_de_hash_nao_perdem_estados() {
        let r = Checker::default().check(&Colisao).unwrap();
        assert!(r.is_verified());
        assert_eq!(r.stats.states, 6);
    }
}
