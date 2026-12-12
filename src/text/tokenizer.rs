//! Tokenizador Unicode para texto em fluxo.
//!
//! Regras: o texto é dividido em sequências maximais de caracteres
//! alfanuméricos Unicode (`char::is_alphanumeric`); cada sequência vira um
//! token em minúsculas (`str::to_lowercase`, com tratamento do sigma final).
//! Tokens fora de `[min_token_len, max_token_len]` (em *caracteres*) e
//! *stopwords* são descartados. Não há normalização NFC/NFKC (sem dependências
//! externas): textos com formas de composição diferentes geram tokens
//! diferentes.

use std::collections::{BTreeMap, BTreeSet};

use super::error::{Result, TextError};

/// Lista básica de *stopwords* em inglês.
pub const STOPWORDS_EN: &[&str] = &[
    "a", "an", "and", "are", "as", "at", "be", "but", "by", "for", "if", "in", "into", "is", "it",
    "no", "not", "of", "on", "or", "such", "that", "the", "their", "then", "there", "these",
    "they", "this", "to", "was", "will", "with",
];

/// Lista básica de *stopwords* em português.
pub const STOPWORDS_PT: &[&str] = &[
    "a", "o", "as", "os", "um", "uma", "uns", "umas", "de", "do", "da", "dos", "das", "em", "no",
    "na", "nos", "nas", "por", "para", "com", "sem", "e", "ou", "que", "se", "ao", "aos", "à",
    "às", "é", "são", "foi", "era", "mas", "como", "seu", "sua",
];

/// O que fazer com tokens maiores que `max_token_len`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum LongTokenPolicy {
    /// Descarta o token (padrão): evita poluir o vocabulário com blobs.
    #[default]
    Drop,
    /// Mantém apenas os `max_token_len` primeiros caracteres.
    Truncate,
}

/// Configuração do [`Tokenizer`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TokenizerConfig {
    /// Converte tokens para minúsculas (padrão: `true`).
    pub lowercase: bool,
    /// Comprimento mínimo do token, em caracteres (padrão: 1).
    pub min_token_len: usize,
    /// Comprimento máximo do token, em caracteres (padrão: 64; mínimo 1).
    pub max_token_len: usize,
    /// Política para tokens acima de `max_token_len`.
    pub long_tokens: LongTokenPolicy,
    /// Teto de tokens emitidos por documento (padrão: 100 000; mínimo 1).
    /// O restante do texto é ignorado, o que limita o custo por documento.
    pub max_tokens: usize,
    /// *Stopwords* a remover (comparadas em minúsculas se `lowercase`).
    pub stopwords: BTreeSet<String>,
}

impl Default for TokenizerConfig {
    fn default() -> Self {
        Self {
            lowercase: true,
            min_token_len: 1,
            max_token_len: 64,
            long_tokens: LongTokenPolicy::Drop,
            max_tokens: 100_000,
            stopwords: BTreeSet::new(),
        }
    }
}

impl TokenizerConfig {
    /// Acrescenta *stopwords* à configuração (estilo *builder*).
    pub fn with_stopwords<I, S>(mut self, words: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        for w in words {
            self.stopwords.insert(w.as_ref().to_string());
        }
        self
    }
}

/// Tokenizador Unicode configurável.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Tokenizer {
    cfg: TokenizerConfig,
    stop: BTreeSet<String>,
}

impl Tokenizer {
    /// Cria um tokenizador validando a configuração.
    ///
    /// # Erros
    ///
    /// `InvalidConfig` se `max_token_len == 0`, `min_token_len > max_token_len`
    /// ou `max_tokens == 0`.
    pub fn new(cfg: TokenizerConfig) -> Result<Self> {
        if cfg.max_token_len == 0 {
            return Err(TextError::InvalidConfig(
                "max_token_len deve ser >= 1".into(),
            ));
        }
        if cfg.min_token_len > cfg.max_token_len {
            return Err(TextError::InvalidConfig(
                "min_token_len não pode exceder max_token_len".into(),
            ));
        }
        if cfg.max_tokens == 0 {
            return Err(TextError::InvalidConfig("max_tokens deve ser >= 1".into()));
        }
        let stop = cfg
            .stopwords
            .iter()
            .map(|w| {
                if cfg.lowercase {
                    w.to_lowercase()
                } else {
                    w.clone()
                }
            })
            .collect();
        Ok(Self { cfg, stop })
    }

    /// Configuração em uso.
    pub fn config(&self) -> &TokenizerConfig {
        &self.cfg
    }

    /// Indica se `word` é *stopword* (normalizada como os tokens).
    pub fn is_stopword(&self, word: &str) -> bool {
        if self.cfg.lowercase {
            self.stop.contains(&word.to_lowercase())
        } else {
            self.stop.contains(word)
        }
    }

    /// Aplica as regras de comprimento/stopword a um trecho bruto e, se
    /// aprovado, entrega o token normalizado a `f`. Devolve `true` se emitiu.
    fn emit<F: FnMut(&str)>(&self, raw: &str, f: &mut F) -> bool {
        let n = raw.chars().count();
        let raw = if n > self.cfg.max_token_len {
            match self.cfg.long_tokens {
                LongTokenPolicy::Drop => return false,
                LongTokenPolicy::Truncate => {
                    let end = raw
                        .char_indices()
                        .nth(self.cfg.max_token_len)
                        .map_or(raw.len(), |(i, _)| i);
                    raw.get(..end).unwrap_or(raw)
                }
            }
        } else {
            raw
        };
        if n.min(self.cfg.max_token_len) < self.cfg.min_token_len {
            return false;
        }
        if self.cfg.lowercase {
            let low = raw.to_lowercase();
            if self.stop.contains(&low) {
                return false;
            }
            f(&low);
        } else {
            if self.stop.contains(raw) {
                return false;
            }
            f(raw);
        }
        true
    }

    /// Percorre os tokens de `text` sem alocar um vetor, chamando `f` em cada
    /// um. Para após `max_tokens` tokens emitidos.
    pub fn for_each_token<F: FnMut(&str)>(&self, text: &str, mut f: F) {
        let mut emitted = 0usize;
        let mut start: Option<usize> = None;
        for (i, c) in text.char_indices() {
            if c.is_alphanumeric() {
                if start.is_none() {
                    start = Some(i);
                }
            } else if let Some(s) = start.take() {
                if let Some(raw) = text.get(s..i) {
                    if self.emit(raw, &mut f) {
                        emitted += 1;
                        if emitted >= self.cfg.max_tokens {
                            return;
                        }
                    }
                }
            }
        }
        if let Some(s) = start {
            if let Some(raw) = text.get(s..) {
                self.emit(raw, &mut f);
            }
        }
    }

    /// Tokeniza `text` em um vetor de tokens (na ordem do texto).
    pub fn tokenize(&self, text: &str) -> Vec<String> {
        let mut out = Vec::new();
        self.for_each_token(text, |t| out.push(t.to_string()));
        out
    }

    /// Frequência de cada termo em `text`, em ordem lexicográfica.
    pub fn term_counts(&self, text: &str) -> BTreeMap<String, u64> {
        let mut m: BTreeMap<String, u64> = BTreeMap::new();
        self.for_each_token(text, |t| {
            if let Some(c) = m.get_mut(t) {
                *c = c.saturating_add(1);
            } else {
                m.insert(t.to_string(), 1);
            }
        });
        m
    }

    /// Texto normalizado: tokens unidos por um espaço. Útil para n-gramas de
    /// caracteres insensíveis a caixa e pontuação.
    pub fn normalize(&self, text: &str) -> String {
        self.tokenize(text).join(" ")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tok(cfg: TokenizerConfig) -> Tokenizer {
        Tokenizer::new(cfg).unwrap()
    }

    #[test]
    fn divide_em_nao_alfanumericos_e_minusculas() {
        let t = Tokenizer::default();
        assert_eq!(
            t.tokenize("Olá, Mundo! 123 café_au_lait"),
            vec!["olá", "mundo", "123", "café", "au", "lait"]
        );
    }

    #[test]
    fn unicode_variado() {
        let t = Tokenizer::default();
        assert_eq!(t.tokenize("Ação ÇÃO"), vec!["ação", "ção"]);
        assert_eq!(t.tokenize("日本語 テスト"), vec!["日本語", "テスト"]);
        assert_eq!(t.tokenize("hi 😀 there"), vec!["hi", "there"]);
        assert_eq!(t.tokenize("abc123 4.5"), vec!["abc123", "4", "5"]);
        assert_eq!(t.tokenize("ΟΔΟΣ"), vec!["οδος"]);
    }

    #[test]
    fn entradas_vazias_ou_so_pontuacao() {
        let t = Tokenizer::default();
        assert!(t.tokenize("").is_empty());
        assert!(t.tokenize("  ,.;!? \n\t ").is_empty());
    }

    #[test]
    fn stopwords_sao_insensiveis_a_caixa() {
        let t = tok(TokenizerConfig::default().with_stopwords(["The", "DE"]));
        assert_eq!(t.tokenize("the cat DE Gato De"), vec!["cat", "gato"]);
        assert!(t.is_stopword("THE"));
        assert!(!t.is_stopword("cat"));
    }

    #[test]
    fn stopwords_sensiveis_a_caixa_sem_lowercase() {
        let t = tok(TokenizerConfig {
            lowercase: false,
            ..TokenizerConfig::default()
        }
        .with_stopwords(["the"]));
        assert_eq!(t.tokenize("The the"), vec!["The"]);
        assert!(t.is_stopword("the"));
        assert!(!t.is_stopword("The"));
    }

    #[test]
    fn listas_embutidas() {
        let pt = tok(TokenizerConfig::default().with_stopwords(STOPWORDS_PT.iter().copied()));
        assert_eq!(pt.tokenize("O gato e o rato"), vec!["gato", "rato"]);
        let en = tok(TokenizerConfig::default().with_stopwords(STOPWORDS_EN.iter().copied()));
        assert_eq!(
            en.tokenize("The quick brown fox is in the box"),
            vec!["quick", "brown", "fox", "box"]
        );
    }

    #[test]
    fn tokens_longos_sao_descartados() {
        let t = tok(TokenizerConfig {
            max_token_len: 5,
            ..TokenizerConfig::default()
        });
        assert_eq!(t.tokenize("short extraordinarily ok"), vec!["short", "ok"]);
        // O comprimento conta caracteres, não bytes.
        assert_eq!(t.tokenize("ééééé ééééééé"), vec!["ééééé"]);
    }

    #[test]
    fn tokens_longos_podem_ser_truncados() {
        let t = tok(TokenizerConfig {
            max_token_len: 2,
            long_tokens: LongTokenPolicy::Truncate,
            ..TokenizerConfig::default()
        });
        assert_eq!(t.tokenize("ééééé abc x"), vec!["éé", "ab", "x"]);
    }

    #[test]
    fn comprimento_minimo() {
        let t = tok(TokenizerConfig {
            min_token_len: 2,
            ..TokenizerConfig::default()
        });
        assert_eq!(t.tokenize("a bb c dd"), vec!["bb", "dd"]);
    }

    #[test]
    fn teto_de_tokens_por_documento() {
        let t = tok(TokenizerConfig {
            max_tokens: 3,
            ..TokenizerConfig::default()
        });
        assert_eq!(t.tokenize("a b c d e"), vec!["a", "b", "c"]);
        // O teto conta tokens emitidos, não trechos brutos.
        let t2 = tok(TokenizerConfig {
            max_tokens: 2,
            min_token_len: 2,
            ..TokenizerConfig::default()
        });
        assert_eq!(t2.tokenize("x aa y bb cc"), vec!["aa", "bb"]);
        // Teto atingido exatamente no último token.
        assert_eq!(t.tokenize("a b c"), vec!["a", "b", "c"]);
    }

    #[test]
    fn configuracao_invalida() {
        for cfg in [
            TokenizerConfig {
                max_token_len: 0,
                ..TokenizerConfig::default()
            },
            TokenizerConfig {
                min_token_len: 9,
                max_token_len: 3,
                ..TokenizerConfig::default()
            },
            TokenizerConfig {
                max_tokens: 0,
                ..TokenizerConfig::default()
            },
        ] {
            assert!(matches!(
                Tokenizer::new(cfg),
                Err(TextError::InvalidConfig(_))
            ));
        }
    }

    #[test]
    fn padrao_equivale_a_new_default() {
        assert_eq!(
            Tokenizer::default(),
            Tokenizer::new(TokenizerConfig::default()).unwrap()
        );
        assert_eq!(Tokenizer::default().config().max_token_len, 64);
    }

    #[test]
    fn contagem_de_termos_e_normalizacao() {
        let t = Tokenizer::default();
        let c = t.term_counts("Gato gato RATO gato");
        assert_eq!(c.get("gato"), Some(&3));
        assert_eq!(c.get("rato"), Some(&1));
        assert_eq!(c.len(), 2);
        assert_eq!(t.normalize("Olá,  MUNDO!!"), "olá mundo");
        assert_eq!(t.normalize("..."), "");
    }

    #[test]
    fn for_each_token_equivale_a_tokenize() {
        let t = Tokenizer::default();
        let mut v = Vec::new();
        t.for_each_token("Um dois, três", |x| v.push(x.to_string()));
        assert_eq!(v, t.tokenize("Um dois, três"));
    }
}
