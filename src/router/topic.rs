//! Tópicos, filtros e casamento ao estilo MQTT.
//!
//! Regras implementadas (MQTT 3.1.1 / 5.0, seção 4.7):
//! - níveis separados por `/`; níveis vazios são válidos (`a//b`, `/a`, `a/`);
//! - `+` casa exatamente um nível (inclusive vazio) e deve ocupar o nível todo;
//! - `#` casa zero ou mais níveis, deve ser o último nível e ocupar o nível
//!   todo; `a/#` também casa o pai `a`;
//! - nomes de tópico (publicação) não aceitam curingas nem o caractere NUL;
//! - tópicos cujo primeiro nível começa com `$` (sistema) nunca casam com
//!   filtros cujo primeiro nível é `+` ou `#`;
//! - assinaturas compartilhadas usam `$share/<grupo>/<filtro>`.
//!
//! ```text
//! let f = Filter::new("sensores/+/temp", &TopicLimits::default())?;
//! assert!(f.matches_topic_str("sensores/sala/temp"));
//! assert!(!f.matches_topic_str("sensores/sala/umidade"));
//! ```

use super::error::{Result, RouterError};

/// Prefixo de assinaturas compartilhadas (`$share/<grupo>/<filtro>`).
pub const SHARE_PREFIX: &str = "$share/";
/// Teto absoluto para `TopicLimits::max_len` (limite do MQTT: 65 535 bytes).
pub const HARD_MAX_LEN: usize = 65_535;
/// Teto absoluto para `TopicLimits::max_levels`.
pub const HARD_MAX_LEVELS: usize = 1_024;

/// Limites de tamanho aplicados a tópicos e filtros.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TopicLimits {
    /// Tamanho máximo em bytes.
    pub max_len: usize,
    /// Número máximo de níveis.
    pub max_levels: usize,
}

impl Default for TopicLimits {
    fn default() -> Self {
        Self {
            max_len: 1_024,
            max_levels: 32,
        }
    }
}

impl TopicLimits {
    /// Verifica se os limites estão dentro dos tetos absolutos.
    pub fn validate(&self) -> Result<()> {
        if self.max_len == 0 || self.max_len > HARD_MAX_LEN {
            return Err(RouterError::InvalidConfig(format!(
                "max_len deve estar em 1..={HARD_MAX_LEN}"
            )));
        }
        if self.max_levels == 0 || self.max_levels > HARD_MAX_LEVELS {
            return Err(RouterError::InvalidConfig(format!(
                "max_levels deve estar em 1..={HARD_MAX_LEVELS}"
            )));
        }
        Ok(())
    }
}

/// Nome de tópico validado (sem curingas).
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Topic {
    raw: String,
}

impl Topic {
    /// Valida e cria um nome de tópico.
    pub fn new(raw: &str, limits: &TopicLimits) -> Result<Self> {
        let bad = |m: &str| RouterError::InvalidTopic(format!("{m}: {raw:?}"));
        if raw.is_empty() {
            return Err(RouterError::InvalidTopic("tópico vazio".into()));
        }
        if raw.len() > limits.max_len {
            return Err(RouterError::InvalidTopic(format!(
                "excede {} bytes",
                limits.max_len
            )));
        }
        if raw.contains('\0') {
            return Err(bad("contém caractere nulo"));
        }
        if raw.contains(['+', '#']) {
            return Err(bad("nomes de tópico não aceitam curingas"));
        }
        if raw.matches('/').count().saturating_add(1) > limits.max_levels {
            return Err(RouterError::InvalidTopic(format!(
                "excede {} níveis",
                limits.max_levels
            )));
        }
        Ok(Self {
            raw: raw.to_string(),
        })
    }

    /// Texto do tópico.
    pub fn as_str(&self) -> &str {
        &self.raw
    }

    /// Itera os níveis do tópico.
    pub fn levels(&self) -> std::str::Split<'_, char> {
        self.raw.split('/')
    }

    /// `true` para tópicos de sistema (primeiro nível começa com `$`).
    pub fn is_system(&self) -> bool {
        self.raw.starts_with('$')
    }
}

/// Um nível de filtro.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Level {
    /// Nível literal (pode ser vazio).
    Literal(String),
    /// Curinga de nível único `+`.
    Plus,
    /// Curinga multinível `#` (sempre o último nível).
    Hash,
}

/// Filtro de tópico validado, com curingas `+` e `#`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Filter {
    raw: String,
    levels: Vec<Level>,
}

impl Filter {
    /// Valida e cria um filtro (sem o prefixo `$share/`).
    pub fn new(raw: &str, limits: &TopicLimits) -> Result<Self> {
        let bad = |m: &str| RouterError::InvalidFilter(format!("{m}: {raw:?}"));
        if raw.is_empty() {
            return Err(RouterError::InvalidFilter("filtro vazio".into()));
        }
        if raw.len() > limits.max_len {
            return Err(RouterError::InvalidFilter(format!(
                "excede {} bytes",
                limits.max_len
            )));
        }
        if raw.contains('\0') {
            return Err(bad("contém caractere nulo"));
        }
        if raw.matches('/').count().saturating_add(1) > limits.max_levels {
            return Err(RouterError::InvalidFilter(format!(
                "excede {} níveis",
                limits.max_levels
            )));
        }
        let parts: Vec<&str> = raw.split('/').collect();
        let last = parts.len().saturating_sub(1);
        let mut levels = Vec::with_capacity(parts.len());
        for (i, part) in parts.iter().enumerate() {
            levels.push(match *part {
                "+" => Level::Plus,
                "#" if i == last => Level::Hash,
                "#" => return Err(bad("'#' deve ser o último nível")),
                lit if lit.contains(['+', '#']) => {
                    return Err(bad("curinga deve ocupar o nível inteiro"))
                }
                lit => Level::Literal(lit.to_string()),
            });
        }
        Ok(Self {
            raw: raw.to_string(),
            levels,
        })
    }

    /// Texto original do filtro.
    pub fn as_str(&self) -> &str {
        &self.raw
    }

    /// Níveis do filtro, em ordem.
    pub fn levels(&self) -> &[Level] {
        &self.levels
    }

    /// `true` se o filtro contém algum curinga.
    pub fn has_wildcards(&self) -> bool {
        self.levels.iter().any(|l| !matches!(l, Level::Literal(_)))
    }

    /// Verifica se o filtro casa com um tópico validado.
    pub fn matches(&self, topic: &Topic) -> bool {
        self.matches_topic_str(topic.as_str())
    }

    /// Verifica se o filtro casa com um nome de tópico em texto.
    ///
    /// Presume que `topic` é um nome válido (sem curingas); a regra de
    /// tópicos `$` impede que `+` ou `#` no primeiro nível casem com eles.
    pub fn matches_topic_str(&self, topic: &str) -> bool {
        if topic.starts_with('$') && matches!(self.levels.first(), Some(Level::Plus | Level::Hash))
        {
            return false;
        }
        let mut it = topic.split('/');
        for level in &self.levels {
            match level {
                Level::Hash => return true,
                Level::Plus => {
                    if it.next().is_none() {
                        return false;
                    }
                }
                Level::Literal(s) => {
                    if it.next() != Some(s.as_str()) {
                        return false;
                    }
                }
            }
        }
        it.next().is_none()
    }
}

/// Interpreta uma assinatura, que pode ser compartilhada.
///
/// Devolve `(grupo, filtro)`; o grupo existe apenas para
/// `$share/<grupo>/<filtro>`. O nome do grupo não pode ser vazio nem conter
/// `+`, `#` ou NUL.
pub fn parse_subscription(raw: &str, limits: &TopicLimits) -> Result<(Option<String>, Filter)> {
    if raw.len() > limits.max_len {
        return Err(RouterError::InvalidFilter(format!(
            "excede {} bytes",
            limits.max_len
        )));
    }
    let Some(rest) = raw.strip_prefix(SHARE_PREFIX) else {
        return Ok((None, Filter::new(raw, limits)?));
    };
    let Some((group, filter)) = rest.split_once('/') else {
        return Err(RouterError::InvalidFilter(format!(
            "assinatura compartilhada sem filtro: {raw:?}"
        )));
    };
    if group.is_empty() || group.contains(['+', '#', '\0']) {
        return Err(RouterError::InvalidFilter(format!(
            "nome de grupo inválido: {raw:?}"
        )));
    }
    Ok((Some(group.to_string()), Filter::new(filter, limits)?))
}

/// Atalho: valida `filter` e `topic` com os limites padrão e testa o casamento.
pub fn topic_matches(filter: &str, topic: &str) -> Result<bool> {
    let limits = TopicLimits::default();
    let f = Filter::new(filter, &limits)?;
    let t = Topic::new(topic, &limits)?;
    Ok(f.matches(&t))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn m(filter: &str, topic: &str) -> bool {
        topic_matches(filter, topic).expect("válidos")
    }

    #[test]
    fn valid_and_invalid_topics() {
        let l = TopicLimits::default();
        for ok in [
            "a",
            "a/b",
            "/",
            "//",
            "/a",
            "a/",
            "a//b",
            "$SYS/x",
            "ação/é",
        ] {
            assert!(Topic::new(ok, &l).is_ok(), "{ok}");
        }
        for bad in ["", "a/+", "+", "#", "a/#", "a#b", "a\0b", "a+b"] {
            assert!(
                matches!(Topic::new(bad, &l), Err(RouterError::InvalidTopic(_))),
                "{bad:?}"
            );
        }
    }

    #[test]
    fn topic_length_and_level_limits() {
        let l = TopicLimits {
            max_len: 8,
            max_levels: 3,
        };
        assert!(Topic::new("a/b/c", &l).is_ok());
        assert!(Topic::new("a/b/c/d", &l).is_err());
        assert!(Topic::new("abcdefghi", &l).is_err());
        assert!(Topic::new("abcdefgh", &l).is_ok());
        assert!(Filter::new("a/b/c/d", &l).is_err());
        assert!(Filter::new("abcdefghi", &l).is_err());
    }

    #[test]
    fn valid_and_invalid_filters() {
        let l = TopicLimits::default();
        for ok in [
            "#", "+", "/", "a/#", "a/+", "+/+", "+/a/#", "/+", "a//b", "a/+/b", "$SYS/#", "a/",
        ] {
            assert!(Filter::new(ok, &l).is_ok(), "{ok}");
        }
        for bad in [
            "", "a#", "#a", "a+", "+a", "a/#/b", "#/a", "a/b#", "a/+b", "a/#b", "##", "+#", "a\0",
        ] {
            assert!(
                matches!(Filter::new(bad, &l), Err(RouterError::InvalidFilter(_))),
                "{bad:?}"
            );
        }
    }

    #[test]
    fn filter_levels_and_wildcard_flag() {
        let l = TopicLimits::default();
        let f = Filter::new("a/+/#", &l).expect("ok");
        assert_eq!(
            f.levels(),
            &[Level::Literal("a".into()), Level::Plus, Level::Hash]
        );
        assert!(f.has_wildcards());
        assert_eq!(f.as_str(), "a/+/#");
        assert!(!Filter::new("a/b", &l).expect("ok").has_wildcards());
    }

    #[test]
    fn spec_examples_single_level_wildcard() {
        // MQTT 4.7.1.3
        assert!(m("sport/tennis/+", "sport/tennis/player1"));
        assert!(m("sport/tennis/+", "sport/tennis/player2"));
        assert!(!m("sport/tennis/+", "sport/tennis/player1/ranking"));
        assert!(m("sport/+", "sport/"));
        assert!(!m("sport/+", "sport"));
        assert!(m("+", "finance"));
        assert!(!m("+", "/finance"));
        assert!(m("+/+", "/finance"));
        assert!(m("/+", "/finance"));
        assert!(m("+/tennis/#", "sport/tennis"));
        assert!(m("+/+/+", "a/b/c"));
        assert!(!m("+/+/+", "a/b"));
    }

    #[test]
    fn spec_examples_multi_level_wildcard() {
        // MQTT 4.7.1.2
        assert!(m("sport/tennis/player1/#", "sport/tennis/player1"));
        assert!(m("sport/tennis/player1/#", "sport/tennis/player1/ranking"));
        assert!(m(
            "sport/tennis/player1/#",
            "sport/tennis/player1/score/wimbledon"
        ));
        assert!(m("sport/#", "sport"));
        assert!(m("#", "a"));
        assert!(m("#", "a/b/c"));
        assert!(m("#", "/"));
        assert!(m("a/#", "a/"));
        assert!(!m("sport/#", "sports"));
        assert!(!m("a/#", "b/a"));
    }

    #[test]
    fn empty_levels_are_ordinary_levels() {
        assert!(m("a//b", "a//b"));
        assert!(!m("a//b", "a/b"));
        assert!(m("a/+/b", "a//b"));
        assert!(m("a/", "a/"));
        assert!(!m("a/", "a"));
        assert!(m("/", "/"));
        assert!(!m("/", "a"));
        assert!(m("//", "//"));
    }

    #[test]
    fn literals_are_exact_and_case_sensitive() {
        assert!(m("a/b", "a/b"));
        assert!(!m("a/b", "a/b/c"));
        assert!(!m("a/b/c", "a/b"));
        assert!(!m("a/B", "a/b"));
        assert!(!m("a", "ab"));
    }

    #[test]
    fn system_topics_are_excluded_from_leading_wildcards() {
        // MQTT 4.7.2
        assert!(!m("#", "$SYS/broker/load"));
        assert!(!m("+/broker/load", "$SYS/broker/load"));
        assert!(!m("+", "$SYS"));
        assert!(m("$SYS/#", "$SYS/broker/load"));
        assert!(m("$SYS/+/load", "$SYS/broker/load"));
        assert!(m("$SYS/broker/load", "$SYS/broker/load"));
        // Só o primeiro nível conta: `$` em níveis internos casa normalmente.
        assert!(m("a/+", "a/$x"));
        assert!(m("a/#", "a/$x/y"));
        assert!(m("+/+", "a/$b"));
        // Um nível que contém `$` mas não no início não é de sistema.
        assert!(m("#", "a$/b"));
    }

    #[test]
    fn matches_topic_str_equals_matches() {
        let l = TopicLimits::default();
        let f = Filter::new("x/+/z", &l).expect("ok");
        let t = Topic::new("x/y/z", &l).expect("ok");
        assert!(f.matches(&t) && f.matches_topic_str("x/y/z"));
        assert_eq!(t.levels().collect::<Vec<_>>(), ["x", "y", "z"]);
        assert!(!t.is_system());
        assert!(Topic::new("$a", &l).expect("ok").is_system());
    }

    #[test]
    fn parse_plain_and_shared_subscriptions() {
        let l = TopicLimits::default();
        let (g, f) = parse_subscription("a/+", &l).expect("ok");
        assert_eq!((g, f.as_str()), (None, "a/+"));
        let (g, f) = parse_subscription("$share/workers/jobs/#", &l).expect("ok");
        assert_eq!((g.as_deref(), f.as_str()), (Some("workers"), "jobs/#"));
        // Sem o separador final, `$share` é um tópico de sistema comum.
        let (g, _) = parse_subscription("$share", &l).expect("ok");
        assert!(g.is_none());
    }

    #[test]
    fn invalid_shared_subscriptions() {
        let l = TopicLimits::default();
        for bad in [
            "$share/",
            "$share/g",
            "$share//a",
            "$share/g/",
            "$share/g+/a",
            "$share/g#/a",
            "$share/g/a#",
            "$share/g/a/#/b",
        ] {
            assert!(
                matches!(
                    parse_subscription(bad, &l),
                    Err(RouterError::InvalidFilter(_))
                ),
                "{bad:?}"
            );
        }
        let tiny = TopicLimits {
            max_len: 6,
            max_levels: 4,
        };
        assert!(parse_subscription("$share/group/abc", &tiny).is_err());
    }

    #[test]
    fn limits_validate() {
        assert!(TopicLimits::default().validate().is_ok());
        for bad in [
            TopicLimits {
                max_len: 0,
                max_levels: 4,
            },
            TopicLimits {
                max_len: HARD_MAX_LEN + 1,
                max_levels: 4,
            },
            TopicLimits {
                max_len: 4,
                max_levels: 0,
            },
            TopicLimits {
                max_len: 4,
                max_levels: HARD_MAX_LEVELS + 1,
            },
        ] {
            assert!(matches!(bad.validate(), Err(RouterError::InvalidConfig(_))));
        }
    }

    #[test]
    fn matcher_agrees_with_naive_reference() {
        // Referência ingênua por recursão sobre fatias de níveis.
        fn naive(f: &[&str], t: &[&str]) -> bool {
            match (f.first(), t.first()) {
                (Some(&"#"), _) => true,
                (None, None) => true,
                (Some(&"+"), Some(_)) => naive(&f[1..], &t[1..]),
                (Some(x), Some(y)) if x == y => naive(&f[1..], &t[1..]),
                _ => false,
            }
        }
        let filters = [
            "#", "+", "a", "a/#", "a/+", "+/b", "+/+", "a/b", "a//b", "+/+/#", "/", "+/#",
        ];
        let topics = ["a", "b", "a/b", "a/", "/b", "a//b", "a/b/c", "/", "x/y/z"];
        for f in filters {
            for t in topics {
                let fl: Vec<&str> = f.split('/').collect();
                let tl: Vec<&str> = t.split('/').collect();
                assert_eq!(m(f, t), naive(&fl, &tl), "{f} vs {t}");
            }
        }
    }
}
