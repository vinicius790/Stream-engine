//! Análise de texto em fluxo (*streaming text analytics*).
//!
//! Este módulo reúne blocos de memória limitada para processar texto que chega
//! continuamente:
//!
//! - [`Tokenizer`]: tokenizador Unicode (minúsculas, divisão em não
//!   alfanuméricos, *stopwords* configuráveis, comprimento máximo de token e
//!   teto de tokens por documento);
//! - [`word_ngrams`] / [`char_ngrams`]: n-gramas de palavras e de caracteres;
//! - [`StreamingTfIdf`]: TF-IDF incremental com vocabulário limitado, que
//!   descarta os termos menos frequentes quando o teto é excedido;
//! - [`TrendingTerms`]: termos em alta com decaimento exponencial no tempo e
//!   pontuação de *burst* contra uma linha de base de meia-vida longa;
//! - [`MinHasher`] / [`LshIndex`]: assinaturas MinHash (família de hashes com
//!   semente) e *banding* LSH para detecção de quase-duplicatas, com estimativa
//!   de Jaccard;
//! - [`SimHasher`] / [`SimHashIndex`]: fingerprints SimHash de 64 bits com
//!   distância de Hamming e índice por blocos (busca exata até `d` bits).
//!
//! # Determinismo
//!
//! Nenhum componente lê relógio ou aleatoriedade do SO: tempos entram como
//! argumento (`i64`, em qualquer unidade coerente) e sementes são explícitas.
//! Estruturas internas usam `BTreeMap` ou ordenação com desempate, então as
//! saídas independem da ordem de iteração de `HashMap`.
//!
//! # Erro de estimativa do MinHash
//!
//! Com `k` permutações, a estimativa de Jaccard é a média de `k` testes de
//! Bernoulli (aprox.) independentes de média `J`, logo o desvio-padrão é
//! `sqrt(J (1 - J) / k) <= 0.5 / sqrt(k)`. Com `k = 128` o erro típico é de
//! até ~0,044 e |erro| <= 3·0,044 ≈ 0,13 com ~99,7 % de confiança.
//! [`MinHasher::std_error_bound`] devolve esse limite.
//!
//! ```text
//! let tok = Tokenizer::default();
//! let hasher = MinHasher::new(128, 42)?;
//! let a = hasher.text_signature(&tok, "o gato subiu no telhado", 2)?;
//! let b = hasher.text_signature(&tok, "o gato subiu no muro", 2)?;
//! let j = a.jaccard(&b)?; // ~ Jaccard exato dos bigramas
//! ```

mod error;
mod hash;
mod minhash;
mod ngram;
mod simhash;
mod tfidf;
mod tokenizer;
mod trending;

pub use error::{Result, TextError};
pub use hash::{hash_bytes, hash_str, mix64};
pub use minhash::{
    jaccard_exact, LshConfig, LshIndex, LshMatch, MinHashSignature, MinHasher, MAX_PERMUTATIONS,
};
pub use ngram::{char_ngrams, word_ngrams, word_ngrams_range};
pub use simhash::{hamming_distance, SimHash, SimHashIndex, SimHashMatch, SimHasher};
pub use tfidf::{cosine_similarity, StreamingTfIdf, TermWeight, TfIdfConfig};
pub use tokenizer::{LongTokenPolicy, Tokenizer, TokenizerConfig, STOPWORDS_EN, STOPWORDS_PT};
pub use trending::{TrendingConfig, TrendingTerm, TrendingTerms};
