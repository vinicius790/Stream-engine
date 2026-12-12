//! TF-IDF incremental com vocabulário limitado.
//!
//! O modelo mantém, por termo, a frequência de documento (`df`) e o total de
//! ocorrências. O vocabulário é limitado a `max_vocab` termos: ao excedê-lo,
//! um lote dos termos **menos frequentes** (menor `df`; empate: visto há mais
//! tempo; empate: ordem lexicográfica) é descartado até restar 90 % do teto,
//! o que amortiza o custo da seleção. Assim o vocabulário permanece
//! `<= max_vocab` ao fim de cada [`StreamingTfIdf::add_document`] (durante a
//! chamada pode exceder transitoriamente em no máximo o nº de termos distintos
//! do documento, limitado por `TokenizerConfig::max_tokens`).
//!
//! # Aproximação
//!
//! Um termo descartado que reaparece recomeça com `df = 1`, subestimando o
//! `df` real; o contador de documentos `N` nunca é reduzido. O IDF é suavizado:
//! `idf(t) = ln((1 + N) / (1 + df(t))) + 1`, sempre `>= 1`.

use std::collections::{BTreeMap, HashMap};

use super::error::{Result, TextError};
use super::tokenizer::Tokenizer;

/// Configuração do [`StreamingTfIdf`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TfIdfConfig {
    /// Teto de termos no vocabulário (padrão: 50 000; mínimo 1).
    pub max_vocab: usize,
    /// Normaliza os vetores para norma L2 unitária (padrão: `true`).
    pub l2_normalize: bool,
}

impl Default for TfIdfConfig {
    fn default() -> Self {
        Self {
            max_vocab: 50_000,
            l2_normalize: true,
        }
    }
}

/// Peso TF-IDF de um termo.
#[derive(Debug, Clone, PartialEq)]
pub struct TermWeight {
    /// Termo (já normalizado pelo tokenizador).
    pub term: String,
    /// Peso `tf * idf` (normalizado se `l2_normalize`).
    pub weight: f64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct TermStat {
    /// Documentos que contêm o termo desde que entrou no vocabulário.
    df: u64,
    /// Ocorrências totais desde que entrou no vocabulário.
    total: u64,
    /// Sequência do último documento que continha o termo.
    last_seq: u64,
}

/// Modelo TF-IDF em fluxo com vocabulário de tamanho limitado.
#[derive(Debug, Clone, Default)]
pub struct StreamingTfIdf {
    tokenizer: Tokenizer,
    cfg: TfIdfConfig,
    docs: u64,
    seq: u64,
    evicted: u64,
    vocab: BTreeMap<String, TermStat>,
}

impl StreamingTfIdf {
    /// Cria o modelo.
    ///
    /// # Erros
    ///
    /// `InvalidConfig` se `max_vocab == 0`.
    pub fn new(tokenizer: Tokenizer, cfg: TfIdfConfig) -> Result<Self> {
        if cfg.max_vocab == 0 {
            return Err(TextError::InvalidConfig("max_vocab deve ser >= 1".into()));
        }
        Ok(Self {
            tokenizer,
            cfg,
            docs: 0,
            seq: 0,
            evicted: 0,
            vocab: BTreeMap::new(),
        })
    }

    /// Incorpora um documento ao modelo e devolve o nº de tokens contados.
    ///
    /// Documentos sem nenhum token não alteram o modelo.
    pub fn add_document(&mut self, text: &str) -> usize {
        let counts = self.tokenizer.term_counts(text);
        let total = counts.values().fold(0u64, |a, &c| a.saturating_add(c));
        if total == 0 {
            return 0;
        }
        self.docs = self.docs.saturating_add(1);
        self.seq = self.seq.saturating_add(1);
        let seq = self.seq;
        for (term, c) in counts {
            let e = self.vocab.entry(term).or_insert(TermStat {
                df: 0,
                total: 0,
                last_seq: seq,
            });
            e.df = e.df.saturating_add(1);
            e.total = e.total.saturating_add(c);
            e.last_seq = seq;
        }
        self.evict_if_needed();
        usize::try_from(total).unwrap_or(usize::MAX)
    }

    fn evict_if_needed(&mut self) {
        let max = self.cfg.max_vocab;
        if self.vocab.len() <= max {
            return;
        }
        let target = max - max / 10;
        let n_evict = self.vocab.len() - target;
        let mut order: Vec<(u64, u64, &String)> = self
            .vocab
            .iter()
            .map(|(k, v)| (v.df, v.last_seq, k))
            .collect();
        order.sort();
        let victims: Vec<String> = order
            .into_iter()
            .take(n_evict)
            .map(|(_, _, k)| k.clone())
            .collect();
        for k in &victims {
            self.vocab.remove(k);
        }
        self.evicted = self.evicted.saturating_add(victims.len() as u64);
    }

    /// Nº de documentos (com ao menos um token) já incorporados.
    pub fn docs(&self) -> u64 {
        self.docs
    }

    /// Tamanho atual do vocabulário.
    pub fn vocab_len(&self) -> usize {
        self.vocab.len()
    }

    /// Teto do vocabulário.
    pub fn max_vocab(&self) -> usize {
        self.cfg.max_vocab
    }

    /// Total de termos descartados por falta de espaço.
    pub fn evicted_total(&self) -> u64 {
        self.evicted
    }

    /// Frequência de documento de um termo já normalizado (0 se ausente).
    pub fn df(&self, term: &str) -> u64 {
        self.vocab.get(term).map_or(0, |s| s.df)
    }

    /// Total de ocorrências de um termo já normalizado (0 se ausente).
    pub fn term_total(&self, term: &str) -> u64 {
        self.vocab.get(term).map_or(0, |s| s.total)
    }

    /// IDF suavizado: `ln((1 + N) / (1 + df)) + 1`. Termos ausentes têm `df = 0`.
    pub fn idf(&self, term: &str) -> f64 {
        let n = self.docs as f64;
        let df = self.df(term) as f64;
        ((1.0 + n) / (1.0 + df)).ln() + 1.0
    }

    /// Os `k` termos mais frequentes do vocabulário (por `df`; empate por
    /// ordem lexicográfica), com seus `df`.
    pub fn top_vocab(&self, k: usize) -> Vec<(String, u64)> {
        let mut v: Vec<(String, u64)> = self.vocab.iter().map(|(t, s)| (t.clone(), s.df)).collect();
        v.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        v.truncate(k);
        v
    }

    /// Vetor TF-IDF de `text` com o estado atual (sem alterá-lo), ordenado por
    /// peso decrescente (empate: termo). `tf` é a frequência relativa no texto.
    pub fn vectorize(&self, text: &str) -> Vec<TermWeight> {
        let counts = self.tokenizer.term_counts(text);
        let total = counts.values().fold(0u64, |a, &c| a.saturating_add(c));
        if total == 0 {
            return Vec::new();
        }
        let mut out: Vec<TermWeight> = counts
            .into_iter()
            .map(|(term, c)| {
                let w = (c as f64 / total as f64) * self.idf(&term);
                TermWeight { term, weight: w }
            })
            .collect();
        if self.cfg.l2_normalize {
            let norm = out.iter().map(|t| t.weight * t.weight).sum::<f64>().sqrt();
            if norm > 0.0 {
                for t in &mut out {
                    t.weight /= norm;
                }
            }
        }
        out.sort_by(|a, b| {
            b.weight
                .total_cmp(&a.weight)
                .then_with(|| a.term.cmp(&b.term))
        });
        out
    }

    /// Os `k` termos de maior peso TF-IDF em `text`.
    pub fn top_terms(&self, text: &str, k: usize) -> Vec<TermWeight> {
        let mut v = self.vectorize(text);
        v.truncate(k);
        v
    }

    /// Incorpora o documento e devolve seu vetor (já com o novo estado).
    pub fn process(&mut self, text: &str) -> Vec<TermWeight> {
        self.add_document(text);
        self.vectorize(text)
    }
}

/// Similaridade de cosseno entre dois vetores esparsos (0 se algum for nulo).
pub fn cosine_similarity(a: &[TermWeight], b: &[TermWeight]) -> f64 {
    let lookup: HashMap<&str, f64> = b.iter().map(|t| (t.term.as_str(), t.weight)).collect();
    let dot: f64 = a
        .iter()
        .map(|t| lookup.get(t.term.as_str()).map_or(0.0, |w| w * t.weight))
        .sum();
    let na = a.iter().map(|t| t.weight * t.weight).sum::<f64>().sqrt();
    let nb = b.iter().map(|t| t.weight * t.weight).sum::<f64>().sqrt();
    if na == 0.0 || nb == 0.0 {
        0.0
    } else {
        (dot / (na * nb)).clamp(-1.0, 1.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn model(max_vocab: usize) -> StreamingTfIdf {
        StreamingTfIdf::new(
            Tokenizer::default(),
            TfIdfConfig {
                max_vocab,
                l2_normalize: true,
            },
        )
        .unwrap()
    }

    #[test]
    fn configuracao_invalida() {
        let r = StreamingTfIdf::new(
            Tokenizer::default(),
            TfIdfConfig {
                max_vocab: 0,
                l2_normalize: false,
            },
        );
        assert!(matches!(r, Err(TextError::InvalidConfig(_))));
    }

    #[test]
    fn conta_documentos_df_e_total() {
        let mut m = model(100);
        assert_eq!(m.add_document("gato gato rato"), 3);
        assert_eq!(m.add_document("gato cão"), 2);
        assert_eq!(m.docs(), 2);
        assert_eq!(m.df("gato"), 2);
        assert_eq!(m.term_total("gato"), 3);
        assert_eq!(m.df("rato"), 1);
        assert_eq!(m.df("ausente"), 0);
        assert_eq!(m.vocab_len(), 3);
    }

    #[test]
    fn documento_vazio_nao_conta() {
        let mut m = model(10);
        assert_eq!(m.add_document("   ,,, "), 0);
        assert_eq!(m.docs(), 0);
        assert!(m.vectorize("!!!").is_empty());
        assert_eq!(m.vocab_len(), 0);
    }

    #[test]
    fn idf_termo_raro_maior_que_comum() {
        let mut m = model(100);
        for _ in 0..9 {
            m.add_document("comum");
        }
        m.add_document("comum raro");
        assert!(m.idf("raro") > m.idf("comum"));
        assert!(m.idf("comum") >= 1.0);
        // Termo desconhecido tem o IDF máximo.
        assert!(m.idf("nunca") > m.idf("raro"));
    }

    #[test]
    fn idf_sem_documentos_e_um() {
        let m = model(10);
        assert!((m.idf("x") - 1.0).abs() < 1e-12);
    }

    #[test]
    fn vetor_com_norma_unitaria_e_ordenado() {
        let mut m = model(100);
        for _ in 0..5 {
            m.add_document("o gato come");
        }
        let v = m.process("o gato come peixe raro");
        let norma: f64 = v.iter().map(|t| t.weight * t.weight).sum::<f64>().sqrt();
        assert!((norma - 1.0).abs() < 1e-9);
        assert!(v.windows(2).all(|w| w[0].weight >= w[1].weight));
        // O termo raro (df = 1) deve liderar.
        assert!(v[0].term == "peixe" || v[0].term == "raro");
        assert_eq!(m.top_terms("o gato come peixe raro", 2).len(), 2);
    }

    #[test]
    fn sem_normalizacao_pesos_sao_tf_vezes_idf() {
        let mut m = StreamingTfIdf::new(
            Tokenizer::default(),
            TfIdfConfig {
                max_vocab: 10,
                l2_normalize: false,
            },
        )
        .unwrap();
        m.add_document("a b");
        let v = m.vectorize("a a b b");
        // tf = 0.5 para ambos; mesmo df => mesmo peso.
        assert_eq!(v.len(), 2);
        assert!((v[0].weight - 0.5 * m.idf("a")).abs() < 1e-12);
        assert!((v[0].weight - v[1].weight).abs() < 1e-12);
    }

    #[test]
    fn vocabulario_e_limitado_e_preserva_termos_frequentes() {
        let mut m = model(20);
        for i in 0..100 {
            m.add_document(&format!("comum palavra{i} extra{i}"));
            assert!(m.vocab_len() <= 20, "vocab {} após doc {i}", m.vocab_len());
        }
        assert_eq!(m.df("comum"), 100);
        assert!(m.evicted_total() > 0);
        assert_eq!(m.docs(), 100);
        assert_eq!(m.max_vocab(), 20);
        // Os termos recentes sobrevivem aos antigos entre os de df = 1.
        assert!(m.df("palavra99") >= 1);
        assert_eq!(m.df("palavra0"), 0);
    }

    #[test]
    fn eviccao_com_teto_unitario() {
        let mut m = model(1);
        m.add_document("a b c");
        assert_eq!(m.vocab_len(), 1);
        m.add_document("zz");
        assert_eq!(m.vocab_len(), 1);
    }

    #[test]
    fn determinismo_entre_instancias() {
        let corpus = [
            "um gato preto",
            "um cão branco e um gato",
            "peixe fresco",
            "gato gato gato",
        ];
        let mut a = model(5);
        let mut b = model(5);
        for d in corpus {
            a.add_document(d);
            b.add_document(d);
        }
        assert_eq!(a.vectorize("um gato peixe"), b.vectorize("um gato peixe"));
        assert_eq!(a.top_vocab(10), b.top_vocab(10));
        assert_eq!(a.evicted_total(), b.evicted_total());
    }

    #[test]
    fn top_vocab_ordena_por_df() {
        let mut m = model(50);
        m.add_document("x y z");
        m.add_document("x y");
        m.add_document("x");
        assert_eq!(
            m.top_vocab(2),
            vec![("x".to_string(), 3), ("y".to_string(), 2)]
        );
        assert_eq!(m.top_vocab(10).len(), 3);
    }

    #[test]
    fn cosseno() {
        let mut m = model(100);
        m.add_document("gato preto");
        m.add_document("cão branco");
        let a = m.vectorize("gato preto");
        let b = m.vectorize("gato preto");
        let c = m.vectorize("cão branco");
        assert!((cosine_similarity(&a, &b) - 1.0).abs() < 1e-9);
        assert_eq!(cosine_similarity(&a, &c), 0.0);
        assert_eq!(cosine_similarity(&a, &[]), 0.0);
        let parcial = m.vectorize("gato branco");
        let s = cosine_similarity(&a, &parcial);
        assert!(s > 0.0 && s < 1.0);
    }

    #[test]
    fn padrao_funciona() {
        let mut m = StreamingTfIdf::default();
        m.add_document("olá mundo");
        assert_eq!(m.docs(), 1);
        assert_eq!(m.max_vocab(), 50_000);
    }
}
