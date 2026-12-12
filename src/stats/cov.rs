//! Covariância e correlação de Pearson online (Welford multivariado) com fusão paralela.
//!
//! [`CovTracker`] acompanha `d` variáveis (`d ≤ MAX_DIM`) em `O(d²)` de memória e de
//! tempo por observação: vetor de médias e matriz de co-momentos
//! `C[i][j] = Σ (xᵢ − x̄ᵢ)(xⱼ − x̄ⱼ)`. A fusão de Chan ([`CovTracker::merge`]) permite
//! acumular partições separadamente. Observações com `NaN`/infinito são rejeitadas e
//! qualquer atualização que estourasse o `f64` devolve [`StatsError::Overflow`], sempre
//! sem alterar o estado. Para duas variáveis use `CovTracker::new(2)`.
//!
//! ```text
//! let mut c = CovTracker::new(2)?;
//! for (x, y) in pares { c.push(&[x, y])?; }
//! let r = c.correlation(0, 1)?; // em [-1, 1]
//! ```

use super::error::{ensure_finite, finite_or_overflow, Result, StatsError};

/// Dimensão máxima aceita (memória `≈ 8·d²` bytes).
pub const MAX_DIM: usize = 256;

/// Rastreador online de médias, covariâncias e correlações.
#[derive(Debug, Clone, Default)]
pub struct CovTracker {
    dim: usize,
    n: u64,
    mean: Vec<f64>,
    /// Matriz de co-momentos `dim × dim` (linha a linha), sempre simétrica.
    c: Vec<f64>,
    /// Buffers temporários (não participam da igualdade).
    d1: Vec<f64>,
    d2: Vec<f64>,
}

impl PartialEq for CovTracker {
    fn eq(&self, other: &Self) -> bool {
        self.dim == other.dim && self.n == other.n && self.mean == other.mean && self.c == other.c
    }
}

#[allow(clippy::needless_range_loop)] // indexação matricial (i, j) é o natural aqui
impl CovTracker {
    /// Cria um rastreador para `dim` variáveis (`1 ≤ dim ≤ MAX_DIM`).
    pub fn new(dim: usize) -> Result<Self> {
        if dim == 0 || dim > MAX_DIM {
            return Err(StatsError::InvalidConfig(format!(
                "dimensão {dim} fora de [1, {MAX_DIM}]"
            )));
        }
        Ok(Self {
            dim,
            n: 0,
            mean: vec![0.0; dim],
            c: vec![0.0; dim * dim],
            d1: vec![0.0; dim],
            d2: vec![0.0; dim],
        })
    }

    /// Número de variáveis.
    pub fn dim(&self) -> usize {
        self.dim
    }

    /// Quantidade de observações incorporadas.
    pub fn count(&self) -> u64 {
        self.n
    }

    /// Incorpora um vetor de observação de tamanho `dim`.
    ///
    /// # Erros
    /// [`StatsError::DimensionMismatch`], [`StatsError::NonFinite`] ou [`StatsError::Overflow`];
    /// em qualquer erro o estado não muda.
    pub fn push(&mut self, x: &[f64]) -> Result<()> {
        if x.len() != self.dim {
            return Err(StatsError::DimensionMismatch {
                expected: self.dim,
                got: x.len(),
            });
        }
        x.iter().try_for_each(|&v| ensure_finite(v).map(|_| ()))?;
        let n = self.n.checked_add(1).ok_or(StatsError::Overflow)?;
        let nf = n as f64;
        let d = self.dim;
        for i in 0..d {
            let delta = finite_or_overflow(x[i] - self.mean[i])?;
            self.d1[i] = delta;
            self.d2[i] = x[i] - (self.mean[i] + delta / nf);
        }
        for i in 0..d {
            for j in i..d {
                finite_or_overflow(self.c[i * d + j] + self.d1[i] * self.d2[j])?;
            }
        }
        for i in 0..d {
            for j in i..d {
                let v = self.c[i * d + j] + self.d1[i] * self.d2[j];
                self.c[i * d + j] = v;
                self.c[j * d + i] = v;
            }
            self.mean[i] += self.d1[i] / nf;
        }
        self.n = n;
        Ok(())
    }

    /// Funde outro rastreador de mesma dimensão (Chan). Em erro o estado não muda.
    pub fn merge(&mut self, other: &CovTracker) -> Result<()> {
        if other.dim != self.dim {
            return Err(StatsError::IncompatibleMerge);
        }
        if other.n == 0 {
            return Ok(());
        }
        if self.n == 0 {
            self.n = other.n;
            self.mean.clone_from(&other.mean);
            self.c.clone_from(&other.c);
            return Ok(());
        }
        let n = self.n.checked_add(other.n).ok_or(StatsError::Overflow)?;
        let (na, nb, nf) = (self.n as f64, other.n as f64, n as f64);
        let d = self.dim;
        let fator = na * nb / nf;
        for i in 0..d {
            self.d1[i] = other.mean[i] - self.mean[i];
            finite_or_overflow(self.d1[i])?;
        }
        for i in 0..d {
            for j in i..d {
                let k = i * d + j;
                finite_or_overflow(self.c[k] + other.c[k] + self.d1[i] * self.d1[j] * fator)?;
            }
        }
        for i in 0..d {
            for j in i..d {
                let k = i * d + j;
                let v = self.c[k] + other.c[k] + self.d1[i] * self.d1[j] * fator;
                self.c[k] = v;
                self.c[j * d + i] = v;
            }
            self.mean[i] += self.d1[i] * nb / nf;
        }
        self.n = n;
        Ok(())
    }

    fn check(&self, i: usize) -> Result<()> {
        if i >= self.dim {
            Err(StatsError::OutOfRange {
                index: i,
                len: self.dim,
            })
        } else {
            Ok(())
        }
    }

    fn need(&self, k: u64) -> Result<()> {
        if self.n < k {
            Err(StatsError::InsufficientData {
                needed: k,
                have: self.n,
            })
        } else {
            Ok(())
        }
    }

    /// Média da variável `i` (exige ao menos 1 observação).
    pub fn mean(&self, i: usize) -> Result<f64> {
        self.check(i)?;
        self.need(1)?;
        Ok(self.mean[i])
    }

    /// Covariância populacional `C[i][j] / n` (exige ao menos 1 observação).
    pub fn covariance_population(&self, i: usize, j: usize) -> Result<f64> {
        self.check(i)?;
        self.check(j)?;
        self.need(1)?;
        Ok(self.c[i * self.dim + j] / self.n as f64)
    }

    /// Covariância amostral `C[i][j] / (n − 1)` (exige ao menos 2 observações).
    pub fn covariance(&self, i: usize, j: usize) -> Result<f64> {
        self.check(i)?;
        self.check(j)?;
        self.need(2)?;
        Ok(self.c[i * self.dim + j] / (self.n - 1) as f64)
    }

    /// Variância amostral da variável `i`.
    pub fn variance(&self, i: usize) -> Result<f64> {
        self.covariance(i, i)
    }

    /// Correlação de Pearson entre `i` e `j`, em `[-1, 1]`.
    ///
    /// # Erros
    /// [`StatsError::Degenerate`] se alguma das variâncias for nula.
    pub fn correlation(&self, i: usize, j: usize) -> Result<f64> {
        self.check(i)?;
        self.check(j)?;
        self.need(2)?;
        let (cii, cjj) = (self.c[i * self.dim + i], self.c[j * self.dim + j]);
        if cii <= 0.0 || cjj <= 0.0 {
            return Err(StatsError::Degenerate(
                "variância nula: correlação indefinida",
            ));
        }
        let r = self.c[i * self.dim + j] / cii.sqrt() / cjj.sqrt();
        Ok(finite_or_overflow(r)?.clamp(-1.0, 1.0))
    }

    /// Matriz de correlação `dim × dim` (linha a linha); falha se alguma variância for nula.
    pub fn correlation_matrix(&self) -> Result<Vec<f64>> {
        let d = self.dim;
        let mut m = vec![1.0; d * d];
        for i in 0..d {
            for j in (i + 1)..d {
                let r = self.correlation(i, j)?;
                m[i * d + j] = r;
                m[j * d + i] = r;
            }
        }
        // Garante o erro de variância nula também quando dim == 1.
        self.correlation(0, 0)?;
        Ok(m)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stats::rng::SplitMix64;

    fn proximo(a: f64, b: f64, tol: f64) -> bool {
        (a - b).abs() <= tol * (1.0 + b.abs())
    }

    fn pares(n: usize, seed: u64) -> Vec<[f64; 2]> {
        let mut r = SplitMix64::new(seed);
        (0..n)
            .map(|_| {
                let x = r.next_f64() * 4.0 - 1.0;
                [x, 2.0 * x + r.next_f64()]
            })
            .collect()
    }

    fn exato(p: &[[f64; 2]]) -> (f64, f64) {
        let n = p.len() as f64;
        let (mx, my) = (
            p.iter().map(|v| v[0]).sum::<f64>() / n,
            p.iter().map(|v| v[1]).sum::<f64>() / n,
        );
        let sxy: f64 = p.iter().map(|v| (v[0] - mx) * (v[1] - my)).sum();
        let sxx: f64 = p.iter().map(|v| (v[0] - mx).powi(2)).sum();
        let syy: f64 = p.iter().map(|v| (v[1] - my).powi(2)).sum();
        (sxy / (n - 1.0), sxy / (sxx * syy).sqrt())
    }

    #[test]
    fn configuracao_e_erros_de_entrada() {
        assert!(CovTracker::new(0).is_err());
        assert!(CovTracker::new(MAX_DIM + 1).is_err());
        let mut c = CovTracker::new(2).unwrap();
        assert_eq!(
            c.push(&[1.0]),
            Err(StatsError::DimensionMismatch {
                expected: 2,
                got: 1
            })
        );
        c.push(&[1.0, 2.0]).unwrap();
        let antes = c.clone();
        for ruim in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert_eq!(c.push(&[0.0, ruim]), Err(StatsError::NonFinite));
            assert_eq!(c, antes);
        }
        assert_eq!(c.mean(2), Err(StatsError::OutOfRange { index: 2, len: 2 }));
        assert!(matches!(
            c.covariance(0, 1),
            Err(StatsError::InsufficientData { .. })
        ));
        assert_eq!(
            CovTracker::new(2).unwrap().mean(0),
            Err(StatsError::InsufficientData { needed: 1, have: 0 })
        );
    }

    #[test]
    fn confere_com_calculo_exato() {
        let dados = pares(4_000, 21);
        let mut c = CovTracker::new(2).unwrap();
        for p in &dados {
            c.push(p).unwrap();
        }
        let (cov, corr) = exato(&dados);
        assert!(proximo(c.covariance(0, 1).unwrap(), cov, 1e-10));
        assert!(proximo(c.covariance(1, 0).unwrap(), cov, 1e-10));
        assert!(proximo(c.correlation(0, 1).unwrap(), corr, 1e-10));
        assert!(corr > 0.9);
        let m = c.correlation_matrix().unwrap();
        assert_eq!((m[0], m[3]), (1.0, 1.0));
        assert_eq!(m[1], m[2]);
        assert!(proximo(
            c.variance(0).unwrap(),
            c.covariance_population(0, 0).unwrap() * 4_000.0 / 3_999.0,
            1e-12
        ));
    }

    #[test]
    fn correlacao_perfeita_e_degenerada() {
        let mut pos = CovTracker::new(2).unwrap();
        let mut neg = CovTracker::new(2).unwrap();
        let mut cte = CovTracker::new(2).unwrap();
        for i in 0..100 {
            let x = f64::from(i);
            pos.push(&[x, 3.0 * x + 1.0]).unwrap();
            neg.push(&[x, -0.5 * x]).unwrap();
            cte.push(&[x, 5.0]).unwrap();
        }
        assert!(proximo(pos.correlation(0, 1).unwrap(), 1.0, 1e-12));
        assert!(proximo(neg.correlation(0, 1).unwrap(), -1.0, 1e-12));
        assert!(matches!(
            cte.correlation(0, 1),
            Err(StatsError::Degenerate(_))
        ));
        assert!(cte.correlation_matrix().is_err());
    }

    #[test]
    fn fusao_equivale_ao_sequencial() {
        let dados = pares(3_000, 8);
        let mut seq = CovTracker::new(2).unwrap();
        dados.iter().for_each(|p| seq.push(p).unwrap());
        let mut total = CovTracker::new(2).unwrap();
        for bloco in dados.chunks(437) {
            let mut parte = CovTracker::new(2).unwrap();
            bloco.iter().for_each(|p| parte.push(p).unwrap());
            total.merge(&parte).unwrap();
        }
        assert_eq!(total.count(), seq.count());
        for (i, j) in [(0, 0), (0, 1), (1, 1)] {
            assert!(proximo(
                total.covariance(i, j).unwrap(),
                seq.covariance(i, j).unwrap(),
                1e-10
            ));
        }
        assert!(proximo(total.mean(1).unwrap(), seq.mean(1).unwrap(), 1e-12));
        let mut vazio = CovTracker::new(2).unwrap();
        vazio.merge(&seq).unwrap();
        assert_eq!(vazio, seq);
        assert_eq!(
            total.merge(&CovTracker::new(3).unwrap()),
            Err(StatsError::IncompatibleMerge)
        );
    }

    #[test]
    fn estouro_preserva_estado() {
        let mut c = CovTracker::new(1).unwrap();
        c.push(&[1e200]).unwrap();
        let antes = c.clone();
        assert_eq!(c.push(&[-1e200]), Err(StatsError::Overflow));
        assert_eq!(c, antes);
        c.n = u64::MAX;
        assert_eq!(c.push(&[0.0]), Err(StatsError::Overflow));
    }
}
