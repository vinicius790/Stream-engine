//! Estatísticas em streaming: momentos, quantis, amostragem, janelas e covariância.
//!
//! Todos os estimadores são determinísticos (sementes injetadas, nenhum relógio de
//! parede), têm memória limitada por parâmetros explícitos, rejeitam `NaN`/infinito com
//! erros tipados ([`StatsError`]) e não usam `panic` em caminhos dirigidos por entrada.
//!
//! - [`moments`]: Welford com assimetria/curtose e fusão paralela (Chan/Pébay).
//! - [`p2`]: quantil P² em memória constante (heurístico, sem garantia).
//! - [`gk`]: quantis ε-aproximados de Greenwald-Khanna com resumo limitado e erro garantido.
//! - [`reservoir`]: amostragem em reservatório (Algoritmos R e L) e ponderada (A-Res).
//! - [`dgim`]: contagem de 1s em janela deslizante com erro relativo `≤ 1/k`.
//! - [`cov`]: covariância/correlação online multivariada com fusão.
//! - [`rng`]: gerador SplitMix64 semeado.
//!
//! ```text
//! let mut m = Moments::new();
//! let mut gk = GkSummary::new(0.01)?;
//! for x in dados { m.push(x)?; gk.insert(x)?; }
//! let (media, p99) = (m.mean()?, gk.quantile(0.99)?);
//! ```

pub mod cov;
pub mod dgim;
pub mod error;
pub mod gk;
pub mod moments;
pub mod p2;
pub mod reservoir;
pub mod rng;

pub use self::cov::{CovTracker, MAX_DIM};
pub use self::dgim::{Dgim, MAX_BUCKETS_PER_SIZE};
pub use self::error::{Result, StatsError};
pub use self::gk::{GkSummary, MIN_EPSILON};
pub use self::moments::Moments;
pub use self::p2::P2Quantile;
pub use self::reservoir::{ReservoirL, ReservoirR, WeightedReservoir, MAX_RESERVOIR_CAPACITY};
pub use self::rng::SplitMix64;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reexportacoes_funcionam_juntas() {
        let mut m = Moments::new();
        let mut gk = GkSummary::new(0.05).unwrap();
        for i in 1..=100 {
            m.push(f64::from(i)).unwrap();
            gk.insert(f64::from(i)).unwrap();
        }
        assert!((m.mean().unwrap() - 50.5).abs() < 1e-9);
        assert!((gk.quantile(0.5).unwrap() - 50.0).abs() <= 5.0);
        assert!(m.push(f64::NAN).is_err() && gk.insert(f64::NAN).is_err());
    }
}
