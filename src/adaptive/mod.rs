//! # Controle adaptativo e tratamento de skew
//!
//! Este módulo reúne blocos para manter um pipeline de streaming saudável sob carga
//! variável e distribuição desigual de chaves:
//!
//! - [`PidController`]: controlador PID com anti-windup (integração condicional e limite do
//!   integrador), saturação da saída e derivada sobre a medição (sem "derivative kick").
//! - [`BatchSizeTuner`]: ajusta o tamanho de lote para levar a latência observada a um alvo,
//!   usando o PID; [`SimulatedPlant`] e [`simulate`] permitem demonstrar a convergência.
//! - [`SpaceSaving`]: detector de heavy hitters com memória limitada e cotas de erro.
//! - [`HotKeySplitter`]: "salga" chaves quentes em N sub-chaves para espalhar a carga.
//! - [`LocalCombiner`] / [`GlobalMerger`]: agregação em duas fases (combinação parcial local e
//!   mescla global), com resultado idêntico à agregação direta.
//! - [`SkewMetrics`] e [`RebalanceAdvisor`]: métricas de desbalanceamento (max/média, Gini,
//!   coeficiente de variação) e sugestões de movimentação de grupos de chaves.
//!
//! Toda a lógica é determinística: nenhum relógio ou fonte de aleatoriedade é lido; o tempo
//! entra como `dt` e a "aleatoriedade" do salgamento deriva de um discriminador fornecido.
//!
//! ```text
//! let mut tuner = BatchSizeTuner::new(TunerConfig::default())?;
//! let batch = tuner.observe(latencia_ms, 1.0)?;
//! ```

pub mod aggregate;
pub mod error;
pub mod heavy;
pub mod pid;
pub mod skew;
pub mod splitter;
pub mod tuner;

pub use aggregate::{
    direct_aggregate, two_phase_aggregate, GlobalMerger, LocalCombiner, PartialAgg,
};
pub use error::{AdaptiveError, Result};
pub use heavy::{HeavyHitter, SpaceSaving};
pub use pid::{PidConfig, PidController};
pub use skew::{KeyGroupLoad, Move, RebalanceAdvisor, RebalancePlan, SkewMetrics};
pub use splitter::{HotKeySplitter, SALT_SEPARATOR};
pub use tuner::{simulate, BatchSizeTuner, LoopSample, SimulatedPlant, TunerConfig};
