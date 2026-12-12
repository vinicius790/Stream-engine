//! Operadores de séries temporais em streaming.
//!
//! Todos os operadores são determinísticos (sem relógio de parede), com memória
//! limitada por parâmetros explícitos e sem `panic` em caminhos dirigidos por entrada.
//!
//! - [`resample`]: reamostragem em baldes fixos (OHLC, contagem, soma, média).
//! - [`fill`]: preenchimento de lacunas (zero, LOCF, interpolação linear) com limite.
//! - [`reorder`]: buffer de reordenação limitado com marca d'água.
//! - [`asof`]: junção *as-of* com tolerância.
//! - [`rolling`]: EWMA, média/desvio móveis e detecção de anomalia por z-score.
//! - [`cusum`]: detecção de mudança de patamar (CUSUM bilateral).
//! - [`lttb()`]: downsampling visual (Largest-Triangle-Three-Buckets).
//!
//! ```text
//! let mut r = Resampler::new(10, 0)?;
//! r.push(1, 5.0)?; r.push(4, 7.0)?;
//! let balde = r.push(12, 1.0)?; // Some(Bucket { start: 0, open: 5.0, high: 7.0, ... })
//! ```

pub mod asof;
pub mod cusum;
pub mod error;
pub mod fill;
pub mod lttb;
pub mod reorder;
pub mod resample;
pub mod rolling;

pub use self::asof::{asof_join, AsOfIndex, Joined};
pub use self::cusum::{Change, Cusum};
pub use self::error::{Result, TsError};
pub use self::fill::{FillMode, GapFiller, Sample};
pub use self::lttb::lttb;
pub use self::reorder::ReorderBuffer;
pub use self::resample::{Bucket, Resampler};
pub use self::rolling::{Ewma, Observation, RollingStats, ZScoreDetector};

/// Ponto de uma série: timestamp (inteiro, ex.: milissegundos) e valor.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct Point {
    /// Timestamp do ponto.
    pub ts: i64,
    /// Valor observado.
    pub value: f64,
}

impl Point {
    /// Cria um ponto.
    pub fn new(ts: i64, value: f64) -> Self {
        Self { ts, value }
    }
}
