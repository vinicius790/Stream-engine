//! MinHash e LSH por *banding* para detecção de quase-duplicatas.
//!
//! # Família de hashes
//!
//! Cada característica (*shingle*) é reduzida a um `u64` por um hash com
//! semente; a permutação `i` é `h_i(x) = mix64(x ^ sal_i)`, onde os sais saem de
//! um SplitMix64 inicializado pela semente. Como `mix64` e o XOR são bijeções,
//! cada `h_i` é uma permutação de `u64` e `P[min h_i(A) == min h_i(B)] = J(A, B)`
//! (a menos de colisões do hash de 64 bits). A assinatura guarda o mínimo de
//! cada permutação.
//!
//! # Erro da estimativa
//!
//! A fração de posições iguais em `k` permutações é uma média de `k`
//! Bernoullis(`J`); seu desvio-padrão é `sqrt(J (1 - J) / k) <= 0.5 / sqrt(k)`
//! (ver [`MinHasher::std_error_bound`]). Com `k = 128`, ~99,7 % das estimativas
//! ficam a até 0,13 do Jaccard exato; com `k = 512`, a até 0,066.
//!
//! # LSH
//!
//! Com `b` bandas de `r` linhas (`b·r = k`), dois itens com Jaccard `s` são
//! candidatos com probabilidade `1 - (1 - s^r)^b`, uma curva em "S" com limiar
//! em torno de `(1/b)^(1/r)`. [`LshConfig::for_threshold`] escolhe `(b, r)`
//! minimizando a soma das áreas de falso positivo e falso negativo. Candidatos
//! são sempre verificados pela estimativa de Jaccard da assinatura completa.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};

use super::error::{Result, TextError};
use super::hash::{hash_str, mix64, splitmix_next, GOLDEN};
use super::ngram::word_ngrams;
use super::tokenizer::Tokenizer;

/// Número máximo de permutações aceito por [`MinHasher::new`].
pub const MAX_PERMUTATIONS: usize = 1 << 16;

/// Jaccard exato entre os conjuntos de características `a` e `b`
/// (duplicatas são ignoradas). Convenção: `J(∅, ∅) = 1`.
pub fn jaccard_exact<S: AsRef<str>>(a: &[S], b: &[S]) -> f64 {
    let sa: HashSet<&str> = a.iter().map(|s| s.as_ref()).collect();
    let sb: HashSet<&str> = b.iter().map(|s| s.as_ref()).collect();
    if sa.is_empty() && sb.is_empty() {
        return 1.0;
    }
    let inter = sa.intersection(&sb).count();
    let union = sa.len() + sb.len() - inter;
    inter as f64 / union as f64
}

/// Assinatura MinHash: o mínimo de cada permutação da família.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MinHashSignature {
    seed: u64,
    values: Vec<u64>,
}

impl MinHashSignature {
    /// Nº de permutações da assinatura.
    pub fn num_perm(&self) -> usize {
        self.values.len()
    }

    /// Semente da família de hashes que a gerou.
    pub fn seed(&self) -> u64 {
        self.seed
    }

    /// Valores mínimos, um por permutação.
    pub fn values(&self) -> &[u64] {
        &self.values
    }

    /// `true` se nenhuma característica foi incorporada (conjunto vazio).
    pub fn is_empty_set(&self) -> bool {
        self.values.iter().all(|&v| v == u64::MAX)
    }

    fn check_compatible(&self, other: &Self) -> Result<()> {
        if self.values.len() != other.values.len() {
            return Err(TextError::SignatureMismatch {
                expected: self.values.len(),
                got: other.values.len(),
            });
        }
        if self.seed != other.seed {
            return Err(TextError::SeedMismatch {
                left: self.seed,
                right: other.seed,
            });
        }
        Ok(())
    }

    /// Estimativa do Jaccard: fração de permutações com o mesmo mínimo.
    /// Dois conjuntos vazios resultam em `1.0` (mesma convenção de
    /// [`jaccard_exact`]).
    ///
    /// # Erros
    ///
    /// `SignatureMismatch` (nº de permutações) ou `SeedMismatch` (família).
    pub fn jaccard(&self, other: &Self) -> Result<f64> {
        self.check_compatible(other)?;
        let eq = self
            .values
            .iter()
            .zip(&other.values)
            .filter(|(a, b)| a == b)
            .count();
        Ok(eq as f64 / self.values.len() as f64)
    }

    /// Une a assinatura de outro conjunto a esta (mínimo por posição): o
    /// resultado é a assinatura da união dos dois conjuntos.
    ///
    /// # Erros
    ///
    /// Os mesmos de [`MinHashSignature::jaccard`].
    pub fn merge(&mut self, other: &Self) -> Result<()> {
        self.check_compatible(other)?;
        for (a, &b) in self.values.iter_mut().zip(&other.values) {
            if b < *a {
                *a = b;
            }
        }
        Ok(())
    }
}

/// Família de `k` hashes com semente para gerar assinaturas MinHash.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MinHasher {
    seed: u64,
    salts: Vec<u64>,
}

impl MinHasher {
    /// Cria a família com `num_perm` permutações derivadas de `seed`.
    ///
    /// # Erros
    ///
    /// `InvalidConfig` se `num_perm == 0` ou `num_perm > MAX_PERMUTATIONS`.
    pub fn new(num_perm: usize, seed: u64) -> Result<Self> {
        if num_perm == 0 || num_perm > MAX_PERMUTATIONS {
            return Err(TextError::InvalidConfig(format!(
                "num_perm deve estar em 1..={MAX_PERMUTATIONS}, recebido {num_perm}"
            )));
        }
        let mut state = seed;
        let salts = (0..num_perm).map(|_| splitmix_next(&mut state)).collect();
        Ok(Self { seed, salts })
    }

    /// Nº de permutações.
    pub fn num_perm(&self) -> usize {
        self.salts.len()
    }

    /// Semente da família.
    pub fn seed(&self) -> u64 {
        self.seed
    }

    /// Limite superior do desvio-padrão da estimativa de Jaccard:
    /// `0.5 / sqrt(num_perm)`. Cerca de 99,7 % das estimativas ficam a até
    /// três vezes esse valor do Jaccard exato.
    pub fn std_error_bound(&self) -> f64 {
        0.5 / (self.salts.len() as f64).sqrt()
    }

    /// Assinatura de um conjunto vazio (todas as posições em `u64::MAX`).
    pub fn empty_signature(&self) -> MinHashSignature {
        MinHashSignature {
            seed: self.seed,
            values: vec![u64::MAX; self.salts.len()],
        }
    }

    fn feature_seed(&self) -> u64 {
        mix64(self.seed ^ GOLDEN)
    }

    fn add_hash(&self, values: &mut [u64], x: u64) {
        for (v, &salt) in values.iter_mut().zip(&self.salts) {
            let h = mix64(x ^ salt);
            if h < *v {
                *v = h;
            }
        }
    }

    /// Incorpora uma característica a uma assinatura existente (uso em fluxo).
    ///
    /// # Erros
    ///
    /// `SignatureMismatch` / `SeedMismatch` se `sig` veio de outra família.
    pub fn add(&self, sig: &mut MinHashSignature, feature: &str) -> Result<()> {
        if sig.values.len() != self.salts.len() {
            return Err(TextError::SignatureMismatch {
                expected: self.salts.len(),
                got: sig.values.len(),
            });
        }
        if sig.seed != self.seed {
            return Err(TextError::SeedMismatch {
                left: self.seed,
                right: sig.seed,
            });
        }
        let x = hash_str(feature, self.feature_seed());
        self.add_hash(&mut sig.values, x);
        Ok(())
    }

    /// Assinatura do conjunto de características `features`.
    pub fn signature<I, S>(&self, features: I) -> MinHashSignature
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut sig = self.empty_signature();
        let fs = self.feature_seed();
        for f in features {
            let x = hash_str(f.as_ref(), fs);
            self.add_hash(&mut sig.values, x);
        }
        sig
    }

    /// Assinatura de um texto usando *shingles* de `shingle` palavras.
    ///
    /// Se o texto tem menos de `shingle` tokens (mas ao menos um), usa o texto
    /// inteiro como um único *shingle*, evitando que textos curtos distintos
    /// colapsem no conjunto vazio.
    ///
    /// # Erros
    ///
    /// `InvalidArgument` se `shingle == 0`.
    pub fn text_signature(
        &self,
        tokenizer: &Tokenizer,
        text: &str,
        shingle: usize,
    ) -> Result<MinHashSignature> {
        let tokens = tokenizer.tokenize(text);
        let mut grams = word_ngrams(&tokens, shingle)?;
        if grams.is_empty() && !tokens.is_empty() {
            grams.push(tokens.join(" "));
        }
        Ok(self.signature(grams))
    }
}

/// Configuração do [`LshIndex`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LshConfig {
    /// Nº de permutações das assinaturas (padrão: 128).
    pub num_perm: usize,
    /// Semente da família de hashes (padrão: 0).
    pub seed: u64,
    /// Nº de bandas; `num_perm` deve ser múltiplo (padrão: 16, ou seja, 8 linhas).
    pub bands: usize,
    /// Teto de itens indexados (padrão: 100 000; mínimo 1).
    pub max_items: usize,
    /// Se `true`, ao lotar descarta o item mais antigo (janela deslizante);
    /// se `false`, `insert` falha com `CapacityExceeded`.
    pub evict_oldest: bool,
}

impl Default for LshConfig {
    fn default() -> Self {
        Self {
            num_perm: 128,
            seed: 0,
            bands: 16,
            max_items: 100_000,
            evict_oldest: false,
        }
    }
}

impl LshConfig {
    /// Linhas por banda (`num_perm / bands`; 0 se `bands == 0`).
    pub fn rows(&self) -> usize {
        self.num_perm.checked_div(self.bands).unwrap_or(0)
    }

    /// Valida a configuração.
    ///
    /// # Erros
    ///
    /// `InvalidConfig` se `num_perm` estiver fora de `1..=MAX_PERMUTATIONS`,
    /// `bands == 0`, `num_perm` não for múltiplo de `bands` ou `max_items == 0`.
    pub fn validate(&self) -> Result<()> {
        if self.num_perm == 0 || self.num_perm > MAX_PERMUTATIONS {
            return Err(TextError::InvalidConfig(
                "num_perm fora do intervalo permitido".into(),
            ));
        }
        if self.num_perm.checked_rem(self.bands) != Some(0) {
            return Err(TextError::InvalidConfig(
                "bands deve ser >= 1 e dividir num_perm".into(),
            ));
        }
        if self.max_items == 0 {
            return Err(TextError::InvalidConfig("max_items deve ser >= 1".into()));
        }
        Ok(())
    }

    /// Limiar aproximado de Jaccard da curva em "S": `(1/b)^(1/r)`.
    pub fn threshold(&self) -> f64 {
        let r = self.rows();
        if self.bands == 0 || r == 0 {
            return 1.0;
        }
        (1.0 / self.bands as f64).powf(1.0 / r as f64)
    }

    /// Probabilidade de dois itens com Jaccard `jaccard` serem candidatos:
    /// `1 - (1 - jaccard^r)^b`.
    pub fn candidate_probability(&self, jaccard: f64) -> f64 {
        let r = i32::try_from(self.rows()).unwrap_or(i32::MAX);
        let b = i32::try_from(self.bands).unwrap_or(i32::MAX);
        let j = jaccard.clamp(0.0, 1.0);
        1.0 - (1.0 - j.powi(r)).powi(b)
    }

    /// Escolhe `(bands, rows)` com `bands · rows = num_perm` que minimiza a
    /// soma das áreas de falso positivo (abaixo de `threshold`) e falso
    /// negativo (acima), integradas numericamente.
    ///
    /// # Erros
    ///
    /// `InvalidArgument` se `threshold` não estiver em `(0, 1)`; `InvalidConfig`
    /// se os demais parâmetros forem inválidos.
    pub fn for_threshold(
        num_perm: usize,
        seed: u64,
        threshold: f64,
        max_items: usize,
    ) -> Result<Self> {
        if !threshold.is_finite() || threshold <= 0.0 || threshold >= 1.0 {
            return Err(TextError::InvalidArgument(
                "threshold deve estar em (0, 1)".into(),
            ));
        }
        let mut best: Option<(f64, Self)> = None;
        for bands in 1..=num_perm.min(MAX_PERMUTATIONS) {
            let cand = Self {
                num_perm,
                seed,
                bands,
                max_items,
                evict_oldest: false,
            };
            if cand.validate().is_err() {
                continue;
            }
            let err = cand.error_area(threshold);
            if best.as_ref().is_none_or(|(e, _)| err < *e) {
                best = Some((err, cand));
            }
        }
        match best {
            Some((_, cfg)) => Ok(cfg),
            None => Err(TextError::InvalidConfig(
                "nenhuma divisão de bandas válida para os parâmetros".into(),
            )),
        }
    }

    /// Área de falso positivo + falso negativo da curva em "S" (integração por
    /// pontos médios).
    fn error_area(&self, threshold: f64) -> f64 {
        const STEPS: usize = 200;
        let mut total = 0.0;
        for i in 0..STEPS {
            let s = (i as f64 + 0.5) / STEPS as f64;
            let p = self.candidate_probability(s);
            total += if s < threshold { p } else { 1.0 - p };
        }
        total / STEPS as f64
    }
}

/// Resultado verificado de uma consulta LSH.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LshMatch {
    /// Id do item indexado.
    pub id: u64,
    /// Jaccard estimado pela assinatura completa.
    pub jaccard: f64,
}

#[derive(Debug, Clone)]
struct Entry {
    sig: MinHashSignature,
    seq: u64,
}

/// Chave de uma banda: hash das `rows` linhas, separado por índice de banda.
fn band_key(rows: &[u64], band: usize) -> u64 {
    let mut h = mix64((band as u64) ^ GOLDEN);
    for &v in rows {
        h = mix64(h ^ v).wrapping_add(GOLDEN);
    }
    h
}

/// Índice LSH (*banding*) de assinaturas MinHash com capacidade limitada.
#[derive(Debug, Clone)]
pub struct LshIndex {
    cfg: LshConfig,
    rows: usize,
    hasher: MinHasher,
    tables: Vec<HashMap<u64, Vec<u64>>>,
    items: BTreeMap<u64, Entry>,
    order: VecDeque<(u64, u64)>,
    seq: u64,
}

impl LshIndex {
    /// Cria o índice validando a configuração.
    ///
    /// # Erros
    ///
    /// Os de [`LshConfig::validate`].
    pub fn new(cfg: LshConfig) -> Result<Self> {
        cfg.validate()?;
        let hasher = MinHasher::new(cfg.num_perm, cfg.seed)?;
        let tables = (0..cfg.bands).map(|_| HashMap::new()).collect();
        Ok(Self {
            rows: cfg.rows(),
            hasher,
            tables,
            items: BTreeMap::new(),
            order: VecDeque::new(),
            seq: 0,
            cfg,
        })
    }

    /// Família de hashes compatível com o índice (use-a para gerar assinaturas).
    pub fn hasher(&self) -> &MinHasher {
        &self.hasher
    }

    /// Configuração em uso.
    pub fn config(&self) -> &LshConfig {
        &self.cfg
    }

    /// Nº de itens indexados.
    pub fn len(&self) -> usize {
        self.items.len()
    }

    /// `true` se não há itens.
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// `true` se `id` está indexado.
    pub fn contains(&self, id: u64) -> bool {
        self.items.contains_key(&id)
    }

    /// Assinatura indexada de `id`.
    pub fn signature(&self, id: u64) -> Option<&MinHashSignature> {
        self.items.get(&id).map(|e| &e.sig)
    }

    fn check(&self, sig: &MinHashSignature) -> Result<()> {
        if sig.values.len() != self.cfg.num_perm {
            return Err(TextError::SignatureMismatch {
                expected: self.cfg.num_perm,
                got: sig.values.len(),
            });
        }
        if sig.seed != self.cfg.seed {
            return Err(TextError::SeedMismatch {
                left: self.cfg.seed,
                right: sig.seed,
            });
        }
        Ok(())
    }

    /// Indexa `sig` sob `id`. Devolve o id descartado, se `evict_oldest`
    /// removeu o item mais antigo para abrir espaço.
    ///
    /// # Erros
    ///
    /// `SignatureMismatch`/`SeedMismatch` (assinatura incompatível),
    /// `DuplicateId` ou `CapacityExceeded` (índice cheio sem `evict_oldest`).
    pub fn insert(&mut self, id: u64, sig: MinHashSignature) -> Result<Option<u64>> {
        self.check(&sig)?;
        if self.items.contains_key(&id) {
            return Err(TextError::DuplicateId(id));
        }
        let mut evicted = None;
        if self.items.len() >= self.cfg.max_items {
            if !self.cfg.evict_oldest {
                return Err(TextError::CapacityExceeded(self.cfg.max_items));
            }
            evicted = self.evict_oldest();
        }
        self.seq = self.seq.wrapping_add(1);
        for (b, chunk) in sig.values.chunks_exact(self.rows).enumerate() {
            if let Some(table) = self.tables.get_mut(b) {
                table.entry(band_key(chunk, b)).or_default().push(id);
            }
        }
        self.order.push_back((id, self.seq));
        self.items.insert(id, Entry { sig, seq: self.seq });
        self.compact_order();
        Ok(evicted)
    }

    fn evict_oldest(&mut self) -> Option<u64> {
        while let Some((id, seq)) = self.order.pop_front() {
            if self.items.get(&id).is_some_and(|e| e.seq == seq) {
                self.remove(id);
                return Some(id);
            }
        }
        None
    }

    /// Mantém a fila de inserções limitada (remoções deixam entradas obsoletas).
    fn compact_order(&mut self) {
        if self.order.len() > self.cfg.max_items.saturating_mul(2).saturating_add(16) {
            let items = &self.items;
            self.order
                .retain(|(id, seq)| items.get(id).is_some_and(|e| e.seq == *seq));
        }
    }

    /// Remove `id` do índice. Devolve `true` se existia.
    pub fn remove(&mut self, id: u64) -> bool {
        let Some(entry) = self.items.remove(&id) else {
            return false;
        };
        for (b, chunk) in entry.sig.values.chunks_exact(self.rows).enumerate() {
            let Some(table) = self.tables.get_mut(b) else {
                continue;
            };
            let key = band_key(chunk, b);
            let empty = match table.get_mut(&key) {
                Some(bucket) => {
                    bucket.retain(|x| *x != id);
                    bucket.is_empty()
                }
                None => false,
            };
            if empty {
                table.remove(&key);
            }
        }
        true
    }

    /// Ids candidatos (compartilham ao menos uma banda com `sig`), em ordem
    /// crescente e sem repetição. Não verifica a similaridade real.
    ///
    /// # Erros
    ///
    /// `SignatureMismatch`/`SeedMismatch` se `sig` não for compatível.
    pub fn candidates(&self, sig: &MinHashSignature) -> Result<Vec<u64>> {
        self.check(sig)?;
        let mut out = BTreeSet::new();
        for (b, chunk) in sig.values.chunks_exact(self.rows).enumerate() {
            let hit = self.tables.get(b).and_then(|t| t.get(&band_key(chunk, b)));
            if let Some(ids) = hit {
                out.extend(ids.iter().copied());
            }
        }
        Ok(out.into_iter().collect())
    }

    /// Candidatos verificados: itens cujo Jaccard estimado é `>= min_jaccard`,
    /// do mais para o menos similar (empate: menor id primeiro).
    ///
    /// # Erros
    ///
    /// `InvalidArgument` se `min_jaccard` não estiver em `[0, 1]`, além dos
    /// erros de [`LshIndex::candidates`].
    pub fn query(&self, sig: &MinHashSignature, min_jaccard: f64) -> Result<Vec<LshMatch>> {
        if !(0.0..=1.0).contains(&min_jaccard) {
            return Err(TextError::InvalidArgument(
                "min_jaccard deve estar em [0, 1]".into(),
            ));
        }
        let mut out = Vec::new();
        for id in self.candidates(sig)? {
            if let Some(e) = self.items.get(&id) {
                let j = sig.jaccard(&e.sig)?;
                if j >= min_jaccard {
                    out.push(LshMatch { id, jaccard: j });
                }
            }
        }
        out.sort_by(|a, b| {
            b.jaccard
                .total_cmp(&a.jaccard)
                .then_with(|| a.id.cmp(&b.id))
        });
        Ok(out)
    }

    /// Deduplicação em fluxo: se existe item com Jaccard estimado
    /// `>= min_jaccard`, devolve o melhor e **não** indexa `sig`; caso
    /// contrário indexa `sig` sob `id` e devolve `None`.
    ///
    /// # Erros
    ///
    /// Os de [`LshIndex::query`] e [`LshIndex::insert`].
    pub fn check_and_insert(
        &mut self,
        id: u64,
        sig: MinHashSignature,
        min_jaccard: f64,
    ) -> Result<Option<LshMatch>> {
        if let Some(best) = self.query(&sig, min_jaccard)?.into_iter().next() {
            return Ok(Some(best));
        }
        self.insert(id, sig)?;
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn items(range: std::ops::Range<usize>) -> Vec<String> {
        range.map(|i| format!("w{i}")).collect()
    }

    #[test]
    fn jaccard_exato() {
        assert_eq!(jaccard_exact(&["a", "b", "c"], &["b", "c", "d"]), 0.5);
        assert_eq!(jaccard_exact(&["a"], &["a"]), 1.0);
        assert_eq!(jaccard_exact(&["a"], &["b"]), 0.0);
        assert_eq!(jaccard_exact::<&str>(&[], &[]), 1.0);
        assert_eq!(jaccard_exact(&["a"], &[]), 0.0);
        // Duplicatas são ignoradas.
        assert_eq!(jaccard_exact(&["a", "a", "b"], &["a", "b"]), 1.0);
    }

    #[test]
    fn configuracao_do_hasher() {
        assert!(MinHasher::new(0, 1).is_err());
        assert!(MinHasher::new(MAX_PERMUTATIONS + 1, 1).is_err());
        let h = MinHasher::new(64, 9).unwrap();
        assert_eq!(h.num_perm(), 64);
        assert_eq!(h.seed(), 9);
        assert!((h.std_error_bound() - 0.0625).abs() < 1e-12);
    }

    #[test]
    fn assinatura_e_deterministica_e_independe_da_ordem() {
        let h = MinHasher::new(64, 3).unwrap();
        let a = h.signature(["x", "y", "z"]);
        let b = h.signature(["z", "x", "y", "x"]);
        assert_eq!(a, b);
        assert_eq!(a, MinHasher::new(64, 3).unwrap().signature(["x", "y", "z"]));
        assert_ne!(a, MinHasher::new(64, 4).unwrap().signature(["x", "y", "z"]));
    }

    #[test]
    fn conjuntos_identicos_e_disjuntos() {
        let h = MinHasher::new(256, 1).unwrap();
        let a = h.signature(items(0..100));
        let b = h.signature(items(0..100));
        let c = h.signature(items(1000..1100));
        assert_eq!(a.jaccard(&b).unwrap(), 1.0);
        assert!(a.jaccard(&c).unwrap() < 0.05);
    }

    #[test]
    fn conjuntos_vazios() {
        let h = MinHasher::new(32, 1).unwrap();
        let e1 = h.signature(Vec::<String>::new());
        let e2 = h.empty_signature();
        assert!(e1.is_empty_set());
        assert_eq!(e1.jaccard(&e2).unwrap(), 1.0);
        let n = h.signature(["a"]);
        assert!(!n.is_empty_set());
        assert_eq!(e1.jaccard(&n).unwrap(), 0.0);
    }

    #[test]
    fn estimativa_dentro_do_erro_documentado() {
        let h = MinHasher::new(512, 2024).unwrap();
        let tol = 5.0 * h.std_error_bound();
        let n = 200;
        for shared in [20usize, 60, 100, 140, 180] {
            let a = items(0..n);
            let b = items(n - shared..2 * n - shared);
            let exato = jaccard_exact(&a, &b);
            let est = h.signature(&a).jaccard(&h.signature(&b)).unwrap();
            assert!(
                (est - exato).abs() <= tol,
                "compartilhados {shared}: exato {exato}, estimado {est}, tol {tol}"
            );
        }
    }

    #[test]
    fn incremental_equivale_ao_lote() {
        let h = MinHasher::new(64, 5).unwrap();
        let lote = h.signature(["a", "b", "c", "d"]);
        let mut inc = h.empty_signature();
        for f in ["a", "b", "c", "d"] {
            h.add(&mut inc, f).unwrap();
        }
        assert_eq!(lote, inc);
    }

    #[test]
    fn merge_e_a_assinatura_da_uniao() {
        let h = MinHasher::new(64, 5).unwrap();
        let mut a = h.signature(["a", "b"]);
        let b = h.signature(["c", "d"]);
        a.merge(&b).unwrap();
        assert_eq!(a, h.signature(["a", "b", "c", "d"]));
    }

    #[test]
    fn assinaturas_incompativeis() {
        let h1 = MinHasher::new(32, 1).unwrap();
        let h2 = MinHasher::new(64, 1).unwrap();
        let h3 = MinHasher::new(32, 2).unwrap();
        let a = h1.signature(["a"]);
        assert!(matches!(
            a.jaccard(&h2.signature(["a"])),
            Err(TextError::SignatureMismatch {
                expected: 32,
                got: 64
            })
        ));
        assert!(matches!(
            a.jaccard(&h3.signature(["a"])),
            Err(TextError::SeedMismatch { left: 1, right: 2 })
        ));
        let mut b = h1.signature(["b"]);
        assert!(b.merge(&h2.signature(["b"])).is_err());
        assert!(h2.add(&mut b, "x").is_err());
        assert!(h3.add(&mut b, "x").is_err());
    }

    #[test]
    fn assinatura_de_texto_com_shingles() {
        let tok = Tokenizer::default();
        let h = MinHasher::new(256, 7).unwrap();
        let a = h
            .text_signature(&tok, "o gato preto subiu no telhado velho", 2)
            .unwrap();
        let b = h
            .text_signature(&tok, "O GATO preto subiu no telhado velho!", 2)
            .unwrap();
        assert_eq!(a, b);
        assert!(h.text_signature(&tok, "x", 0).is_err());
        // Texto menor que o shingle usa o texto inteiro.
        let curto1 = h.text_signature(&tok, "olá", 3).unwrap();
        let curto2 = h.text_signature(&tok, "tchau", 3).unwrap();
        assert!(!curto1.is_empty_set());
        assert!(curto1.jaccard(&curto2).unwrap() < 0.1);
        // Texto sem tokens é conjunto vazio.
        assert!(h.text_signature(&tok, "...", 2).unwrap().is_empty_set());
    }

    #[test]
    fn configuracao_lsh_invalida() {
        let base = LshConfig::default();
        for cfg in [
            LshConfig {
                num_perm: 0,
                ..base.clone()
            },
            LshConfig {
                bands: 0,
                ..base.clone()
            },
            LshConfig {
                bands: 7,
                ..base.clone()
            },
            LshConfig {
                max_items: 0,
                ..base.clone()
            },
        ] {
            assert!(matches!(
                LshIndex::new(cfg),
                Err(TextError::InvalidConfig(_))
            ));
        }
        assert_eq!(base.rows(), 8);
    }

    #[test]
    fn limiar_e_probabilidade_da_curva_s() {
        let cfg = LshConfig::default(); // b = 16, r = 8
        assert!((cfg.threshold() - 0.707).abs() < 0.01);
        assert!(cfg.candidate_probability(0.95) > 0.999);
        assert!(cfg.candidate_probability(0.2) < 0.001);
        assert_eq!(cfg.candidate_probability(0.0), 0.0);
        assert_eq!(cfg.candidate_probability(1.0), 1.0);
    }

    #[test]
    fn escolha_de_bandas_por_limiar() {
        let cfg = LshConfig::for_threshold(128, 1, 0.7, 1000).unwrap();
        assert_eq!(cfg.bands * cfg.rows(), 128);
        assert!(
            (cfg.threshold() - 0.7).abs() < 0.2,
            "limiar {}",
            cfg.threshold()
        );
        assert!(LshConfig::for_threshold(128, 1, 0.0, 10).is_err());
        assert!(LshConfig::for_threshold(128, 1, 1.0, 10).is_err());
        assert!(LshConfig::for_threshold(128, 1, f64::NAN, 10).is_err());
        assert!(LshConfig::for_threshold(0, 1, 0.5, 10).is_err());
        assert!(LshConfig::for_threshold(128, 1, 0.5, 0).is_err());
    }

    fn indice(max_items: usize, evict: bool) -> LshIndex {
        LshIndex::new(LshConfig {
            max_items,
            evict_oldest: evict,
            ..LshConfig::default()
        })
        .unwrap()
    }

    #[test]
    fn insere_consulta_e_remove() {
        let mut idx = indice(10, false);
        let h = idx.hasher().clone();
        let a = h.signature(items(0..100));
        let quase = h.signature(items(0..100).into_iter().chain(["extra".to_string()]));
        let longe = h.signature(items(500..600));
        assert_eq!(idx.insert(1, a.clone()).unwrap(), None);
        assert_eq!(idx.insert(2, longe.clone()).unwrap(), None);
        assert_eq!(idx.len(), 2);
        assert!(idx.contains(1));
        assert_eq!(idx.signature(1), Some(&a));

        assert_eq!(idx.candidates(&quase).unwrap(), vec![1]);
        let m = idx.query(&quase, 0.9).unwrap();
        assert_eq!(m.len(), 1);
        assert_eq!(m[0].id, 1);
        assert!(m[0].jaccard > 0.9);
        assert!(idx.query(&longe, 0.9).unwrap().iter().all(|x| x.id == 2));

        assert!(idx.remove(1));
        assert!(!idx.remove(1));
        assert!(idx.candidates(&quase).unwrap().is_empty());
        assert_eq!(idx.len(), 1);
        assert!(!idx.is_empty());
    }

    #[test]
    fn erros_de_insercao() {
        let mut idx = indice(2, false);
        let h = idx.hasher().clone();
        idx.insert(1, h.signature(["a"])).unwrap();
        assert_eq!(
            idx.insert(1, h.signature(["b"])),
            Err(TextError::DuplicateId(1))
        );
        idx.insert(2, h.signature(["b"])).unwrap();
        assert_eq!(
            idx.insert(3, h.signature(["c"])),
            Err(TextError::CapacityExceeded(2))
        );
        let outro = MinHasher::new(64, 0).unwrap().signature(["a"]);
        assert!(matches!(
            idx.insert(9, outro.clone()),
            Err(TextError::SignatureMismatch { .. })
        ));
        assert!(idx.candidates(&outro).is_err());
        let semente = MinHasher::new(128, 99).unwrap().signature(["a"]);
        assert!(matches!(
            idx.insert(9, semente),
            Err(TextError::SeedMismatch { .. })
        ));
        assert!(idx.query(&h.signature(["a"]), 1.5).is_err());
        assert!(idx.query(&h.signature(["a"]), -0.1).is_err());
        assert!(idx.query(&h.signature(["a"]), f64::NAN).is_err());
    }

    #[test]
    fn janela_deslizante_descarta_o_mais_antigo() {
        let mut idx = indice(3, true);
        let h = idx.hasher().clone();
        for i in 0..3u64 {
            assert_eq!(idx.insert(i, h.signature([format!("k{i}")])).unwrap(), None);
        }
        assert_eq!(idx.insert(3, h.signature(["k3"])).unwrap(), Some(0));
        assert_eq!(idx.insert(4, h.signature(["k4"])).unwrap(), Some(1));
        assert_eq!(idx.len(), 3);
        assert!(!idx.contains(0) && !idx.contains(1) && idx.contains(4));
        // Item removido à mão e reinserido não é confundido com a entrada antiga.
        assert!(idx.remove(2));
        idx.insert(2, h.signature(["k2"])).unwrap();
        assert_eq!(idx.insert(5, h.signature(["k5"])).unwrap(), Some(3));
        assert_eq!(idx.len(), 3);
        assert!(idx.contains(2));
    }

    #[test]
    fn fila_de_ordem_permanece_limitada() {
        let mut idx = indice(4, false);
        let h = idx.hasher().clone();
        for i in 0..1000u64 {
            idx.insert(i, h.signature([format!("v{i}")])).unwrap();
            idx.remove(i);
        }
        assert!(idx.is_empty());
        assert!(idx.order.len() <= 4 * 2 + 16 + 1);
        assert!(idx.tables.iter().all(|t| t.is_empty()));
    }

    #[test]
    fn deduplicacao_em_fluxo() {
        let mut idx = indice(100, false);
        let h = idx.hasher().clone();
        let doc = items(0..80);
        let mut variante = doc.clone();
        variante.push("novo".into());
        assert!(idx
            .check_and_insert(1, h.signature(&doc), 0.8)
            .unwrap()
            .is_none());
        let dup = idx
            .check_and_insert(2, h.signature(&variante), 0.8)
            .unwrap()
            .unwrap();
        assert_eq!(dup.id, 1);
        assert!(dup.jaccard >= 0.8);
        assert!(!idx.contains(2));
        let outro = h.signature(items(900..980));
        assert!(idx.check_and_insert(3, outro, 0.8).unwrap().is_none());
        assert_eq!(idx.len(), 2);
    }

    #[test]
    fn candidatos_ordenados_e_sem_repeticao() {
        let mut idx = indice(10, false);
        let h = idx.hasher().clone();
        let s = h.signature(items(0..50));
        for id in [7u64, 3, 5] {
            idx.insert(id, s.clone()).unwrap();
        }
        assert_eq!(idx.candidates(&s).unwrap(), vec![3, 5, 7]);
        let q = idx.query(&s, 1.0).unwrap();
        assert_eq!(q.iter().map(|m| m.id).collect::<Vec<_>>(), vec![3, 5, 7]);
    }
}
