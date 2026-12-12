//! # testkit — motor de testes baseados em propriedades
//!
//! Este módulo reúne ferramentas de teste determinísticas e autocontidas:
//!
//! * [`Rng`]: PRNG SplitMix64 com semente explícita (sem relógio nem entropia do SO);
//! * [`Gen`]: geradores componíveis (inteiros, booleanos, vetores, strings, `one_of`,
//!   `map`, `filter` com limite de tentativas, tuplas) com *shrinking integrado*;
//! * [`check`] / [`check_result`]: executor que roda N casos e devolve um relatório com o
//!   contra-exemplo mínimo e a semente para repetição;
//! * [`OperatorHarness`]: harness genérico para operadores de fluxo (elementos com
//!   timestamp, watermarks, saídas laterais, tempo de processamento);
//! * [`GoldenStore`]: arquivos *golden* (comparar/atualizar) sob o diretório temporário.
//!
//! ```text
//! let gen = int_range(0, 1000);
//! let report = check(&Config::default(), &gen, |x| *x < 100)?;
//! // report.failure.unwrap().minimal == 100
//! ```

mod error;
mod generator;
mod golden;
mod harness;
mod rng;
mod runner;

pub use error::{Result, TestkitError};
pub use generator::{
    bool_gen, int_range, string, string_from, tuple3, usize_range, Gen, Tree, MAX_COLLECTION_LEN,
};
pub use golden::{GoldenMode, GoldenOutcome, GoldenStore};
pub use harness::{Collector, HarnessOperator, OperatorHarness, SideRecord, Timestamped};
pub use rng::{mix_seed, Rng};
pub use runner::{check, check_result, CheckReport, Config, Failure};

pub mod fuzz_parsers;
pub use fuzz_parsers::{ParserFuzzReport, ParserFuzzSuite};
