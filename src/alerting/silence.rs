//! Silêncios de manutenção: suprimem notificações cujos rótulos casam.

use super::Labels;

/// Operador de um casador de rótulo.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MatchOp {
    /// O rótulo existe e é igual ao valor.
    Eq,
    /// O rótulo não existe ou é diferente do valor.
    Ne,
    /// O rótulo existe e começa com o valor.
    Prefix,
}

/// Casador de um único rótulo.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Matcher {
    /// Nome do rótulo.
    pub name: String,
    /// Operador de comparação.
    pub op: MatchOp,
    /// Valor de referência.
    pub value: String,
}

impl Matcher {
    /// Cria um casador.
    pub fn new(name: &str, op: MatchOp, value: &str) -> Self {
        Self {
            name: name.to_string(),
            op,
            value: value.to_string(),
        }
    }

    /// Indica se os rótulos satisfazem este casador.
    pub fn matches(&self, labels: &Labels) -> bool {
        let got = labels.get(&self.name);
        match self.op {
            MatchOp::Eq => got.is_some_and(|v| *v == self.value),
            MatchOp::Ne => got.is_none_or(|v| *v != self.value),
            MatchOp::Prefix => got.is_some_and(|v| v.starts_with(self.value.as_str())),
        }
    }
}

/// Janela de silêncio `[starts_at, ends_at)` com casadores (todos devem casar).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Silence {
    /// Identificador atribuído pelo motor.
    pub id: u64,
    /// Casadores de rótulos (conjunção).
    pub matchers: Vec<Matcher>,
    /// Início (inclusivo), em ms.
    pub starts_at: u64,
    /// Fim (exclusivo), em ms.
    pub ends_at: u64,
    /// Comentário livre.
    pub comment: String,
}

impl Silence {
    /// Indica se o silêncio está vigente em `now`.
    pub fn is_active(&self, now: u64) -> bool {
        self.starts_at <= now && now < self.ends_at
    }

    /// Indica se todos os casadores casam com os rótulos.
    pub fn matches(&self, labels: &Labels) -> bool {
        self.matchers.iter().all(|m| m.matches(labels))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn labels(pairs: &[(&str, &str)]) -> Labels {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn matcher_ops() {
        let l = labels(&[("env", "prod"), ("host", "web-1")]);
        assert!(Matcher::new("env", MatchOp::Eq, "prod").matches(&l));
        assert!(!Matcher::new("env", MatchOp::Eq, "dev").matches(&l));
        assert!(!Matcher::new("zone", MatchOp::Eq, "a").matches(&l));
        assert!(Matcher::new("zone", MatchOp::Ne, "a").matches(&l));
        assert!(Matcher::new("env", MatchOp::Ne, "dev").matches(&l));
        assert!(!Matcher::new("env", MatchOp::Ne, "prod").matches(&l));
        assert!(Matcher::new("host", MatchOp::Prefix, "web").matches(&l));
        assert!(!Matcher::new("host", MatchOp::Prefix, "db").matches(&l));
    }

    #[test]
    fn silence_window_and_conjunction() {
        let s = Silence {
            id: 1,
            matchers: vec![
                Matcher::new("env", MatchOp::Eq, "prod"),
                Matcher::new("host", MatchOp::Prefix, "web"),
            ],
            starts_at: 10,
            ends_at: 20,
            comment: String::new(),
        };
        assert!(!s.is_active(9));
        assert!(s.is_active(10));
        assert!(s.is_active(19));
        assert!(!s.is_active(20));
        assert!(s.matches(&labels(&[("env", "prod"), ("host", "web-2")])));
        assert!(!s.matches(&labels(&[("env", "prod"), ("host", "db")])));
        assert!(Silence::default().matches(&Labels::new()));
    }
}
