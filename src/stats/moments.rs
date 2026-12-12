//! Momentos em streaming: média, variância, assimetria e curtose.
//!
//! Atualização numericamente estável de Welford estendida por Terriberry/Pébay aos
//! momentos centrais de ordem 3 e 4, em memória constante (7 números), e fusão
//! paralela exata de Chan et al. / Pébay: acumule cada partição separadamente e
//! combine com [`Moments::merge`].
//!
//! Garantias: o resultado da fusão coincide com o do processamento sequencial a menos de
//! erro de arredondamento de ponto flutuante (relativo da ordem de 1e-12 em dados
//! bem condicionados). Entradas `NaN`/infinitas são rejeitadas sem alterar o estado, e
//! qualquer atualização que estouraria o `f64` devolve [`StatsError::Overflow`] também
//! sem alterar o estado.
//!
//! ```text
//! let mut m = Moments::new();
//! for x in [2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0] { m.push(x)?; }
//! assert_eq!(m.mean()?, 5.0);
//! assert_eq!(m.variance_population()?, 4.0);
//! ```

use super::error::{ensure_finite, finite_or_overflow, Result, StatsError};

/// Acumulador de momentos centrais até a ordem 4 (média, M2, M3, M4) com mínimo e máximo.
///
/// Assimetria e curtose são as versões populacionais (baseadas em momentos, sem correção
/// de viés): `g1 = √n·M3 / M2^1.5` e `g2 = n·M4 / M2² − 3` (curtose em excesso).
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct Moments {
    n: u64,
    mean: f64,
    m2: f64,
    m3: f64,
    m4: f64,
    min: f64,
    max: f64,
}

impl Moments {
    /// Cria um acumulador vazio.
    pub fn new() -> Self {
        Self::default()
    }

    /// Constrói um acumulador a partir de uma fatia de valores.
    pub fn from_slice(xs: &[f64]) -> Result<Self> {
        let mut m = Self::new();
        m.push_slice(xs)?;
        Ok(m)
    }

    /// Incorpora uma observação.
    ///
    /// # Erros
    /// [`StatsError::NonFinite`] para `NaN`/infinito; [`StatsError::Overflow`] se o contador
    /// ou algum momento deixar de ser representável. Em erro o estado não muda.
    pub fn push(&mut self, x: f64) -> Result<()> {
        ensure_finite(x)?;
        if self.n == 0 {
            *self = Moments {
                n: 1,
                mean: x,
                min: x,
                max: x,
                ..Moments::default()
            };
            return Ok(());
        }
        let n = self.n.checked_add(1).ok_or(StatsError::Overflow)?;
        let nf = n as f64;
        let delta = x - self.mean;
        let dn = delta / nf;
        let dn2 = dn * dn;
        let term1 = delta * dn * self.n as f64;
        let mean = self.mean + dn;
        let m4 = self.m4 + term1 * dn2 * (nf * nf - 3.0 * nf + 3.0) + 6.0 * dn2 * self.m2
            - 4.0 * dn * self.m3;
        let m3 = self.m3 + term1 * dn * (nf - 2.0) - 3.0 * dn * self.m2;
        let m2 = self.m2 + term1;
        for v in [mean, m2, m3, m4] {
            finite_or_overflow(v)?;
        }
        *self = Moments {
            n,
            mean,
            m2,
            m3,
            m4,
            min: self.min.min(x),
            max: self.max.max(x),
        };
        Ok(())
    }

    /// Incorpora várias observações. Valida todas antes (rejeição por `NaN`/infinito é atômica);
    /// um [`StatsError::Overflow`] no meio da fatia mantém as observações já incorporadas.
    pub fn push_slice(&mut self, xs: &[f64]) -> Result<()> {
        xs.iter().try_for_each(|&x| ensure_finite(x).map(|_| ()))?;
        xs.iter().try_for_each(|&x| self.push(x))
    }

    /// Funde outro acumulador (fusão paralela de Chan/Pébay). Em erro o estado não muda.
    pub fn merge(&mut self, other: &Moments) -> Result<()> {
        if other.n == 0 {
            return Ok(());
        }
        if self.n == 0 {
            *self = *other;
            return Ok(());
        }
        let n = self.n.checked_add(other.n).ok_or(StatsError::Overflow)?;
        let (na, nb, nf) = (self.n as f64, other.n as f64, n as f64);
        let delta = other.mean - self.mean;
        let d2 = delta * delta;
        let d3 = d2 * delta;
        let d4 = d2 * d2;
        let mean = self.mean + delta * nb / nf;
        let m2 = self.m2 + other.m2 + d2 * na * nb / nf;
        let m3 = self.m3
            + other.m3
            + d3 * na * nb * (na - nb) / (nf * nf)
            + 3.0 * delta * (na * other.m2 - nb * self.m2) / nf;
        let m4 = self.m4
            + other.m4
            + d4 * na * nb * (na * na - na * nb + nb * nb) / (nf * nf * nf)
            + 6.0 * d2 * (na * na * other.m2 + nb * nb * self.m2) / (nf * nf)
            + 4.0 * delta * (na * other.m3 - nb * self.m3) / nf;
        for v in [mean, m2, m3, m4] {
            finite_or_overflow(v)?;
        }
        *self = Moments {
            n,
            mean,
            m2,
            m3,
            m4,
            min: self.min.min(other.min),
            max: self.max.max(other.max),
        };
        Ok(())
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

    /// Quantidade de observações incorporadas.
    pub fn count(&self) -> u64 {
        self.n
    }

    /// Média aritmética (exige ao menos 1 observação).
    pub fn mean(&self) -> Result<f64> {
        self.need(1)?;
        Ok(self.mean)
    }

    /// Variância populacional `M2 / n` (exige ao menos 1 observação).
    pub fn variance_population(&self) -> Result<f64> {
        self.need(1)?;
        Ok(self.m2 / self.n as f64)
    }

    /// Variância amostral `M2 / (n − 1)` (exige ao menos 2 observações).
    pub fn variance(&self) -> Result<f64> {
        self.need(2)?;
        Ok(self.m2 / (self.n - 1) as f64)
    }

    /// Desvio padrão amostral (exige ao menos 2 observações).
    pub fn std_dev(&self) -> Result<f64> {
        Ok(self.variance()?.sqrt())
    }

    /// Assimetria populacional `g1` (exige variância não nula).
    pub fn skewness(&self) -> Result<f64> {
        self.need(1)?;
        if self.m2 <= 0.0 {
            return Err(StatsError::Degenerate(
                "variância nula: assimetria indefinida",
            ));
        }
        finite_or_overflow((self.m3 / self.m2) * (self.n as f64 / self.m2).sqrt())
    }

    /// Curtose em excesso `g2 = n·M4/M2² − 3` (0 para a normal; exige variância não nula).
    pub fn excess_kurtosis(&self) -> Result<f64> {
        self.need(1)?;
        if self.m2 <= 0.0 {
            return Err(StatsError::Degenerate("variância nula: curtose indefinida"));
        }
        finite_or_overflow((self.m4 / self.m2) * (self.n as f64 / self.m2) - 3.0)
    }

    /// Menor valor observado.
    pub fn min(&self) -> Result<f64> {
        self.need(1)?;
        Ok(self.min)
    }

    /// Maior valor observado.
    pub fn max(&self) -> Result<f64> {
        self.need(1)?;
        Ok(self.max)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stats::rng::SplitMix64;

    const OITO: [f64; 8] = [2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0];

    fn proximo(a: f64, b: f64, tol: f64) -> bool {
        (a - b).abs() <= tol * (1.0 + b.abs())
    }

    fn exato(xs: &[f64]) -> (f64, f64, f64, f64) {
        let n = xs.len() as f64;
        let mean = xs.iter().sum::<f64>() / n;
        let c = |k: i32| xs.iter().map(|x| (x - mean).powi(k)).sum::<f64>() / n;
        let m2 = c(2);
        (mean, m2, c(3) / m2.powf(1.5), c(4) / (m2 * m2) - 3.0)
    }

    #[test]
    fn valores_conhecidos() {
        let m = Moments::from_slice(&OITO).unwrap();
        assert_eq!(m.count(), 8);
        assert!(proximo(m.mean().unwrap(), 5.0, 1e-12));
        assert!(proximo(m.variance_population().unwrap(), 4.0, 1e-12));
        assert!(proximo(m.variance().unwrap(), 32.0 / 7.0, 1e-12));
        assert!(proximo(m.std_dev().unwrap(), (32.0f64 / 7.0).sqrt(), 1e-12));
        assert!(proximo(m.skewness().unwrap(), 0.65625, 1e-12));
        assert!(proximo(m.excess_kurtosis().unwrap(), -0.21875, 1e-12));
        assert_eq!((m.min().unwrap(), m.max().unwrap()), (2.0, 9.0));
    }

    #[test]
    fn vazio_e_amostras_insuficientes() {
        let mut m = Moments::new();
        assert_eq!(
            m.mean(),
            Err(StatsError::InsufficientData { needed: 1, have: 0 })
        );
        assert!(m.min().is_err() && m.skewness().is_err());
        m.push(3.0).unwrap();
        assert_eq!(m.variance_population().unwrap(), 0.0);
        assert_eq!(
            m.variance(),
            Err(StatsError::InsufficientData { needed: 2, have: 1 })
        );
        assert!(matches!(m.skewness(), Err(StatsError::Degenerate(_))));
        assert!(matches!(
            m.excess_kurtosis(),
            Err(StatsError::Degenerate(_))
        ));
    }

    #[test]
    fn serie_constante_e_degenerada() {
        let m = Moments::from_slice(&[4.5; 100]).unwrap();
        assert_eq!(m.mean().unwrap(), 4.5);
        assert_eq!(m.variance().unwrap(), 0.0);
        assert!(matches!(m.skewness(), Err(StatsError::Degenerate(_))));
    }

    #[test]
    fn rejeita_nao_finitos_sem_alterar_estado() {
        let mut m = Moments::from_slice(&OITO).unwrap();
        let antes = m;
        for ruim in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert_eq!(m.push(ruim), Err(StatsError::NonFinite));
            assert_eq!(m, antes);
        }
        assert_eq!(
            m.push_slice(&[1.0, f64::NAN, 2.0]),
            Err(StatsError::NonFinite)
        );
        assert_eq!(m, antes, "validação prévia: nada foi incorporado");
    }

    #[test]
    fn estouro_devolve_erro_e_preserva_estado() {
        let mut m = Moments::new();
        m.push(1e300).unwrap();
        let antes = m;
        assert_eq!(m.push(-1e300), Err(StatsError::Overflow));
        assert_eq!(m, antes);
        let mut cheio = Moments::from_slice(&[1.0, 2.0]).unwrap();
        cheio.n = u64::MAX;
        assert_eq!(cheio.push(3.0), Err(StatsError::Overflow));
        assert_eq!(cheio.merge(&antes), Err(StatsError::Overflow));
    }

    #[test]
    fn estabilidade_com_deslocamento_grande() {
        let xs: Vec<f64> = (1..=5).map(|i| 1e9 + i as f64).collect();
        let m = Moments::from_slice(&xs).unwrap();
        assert!((m.variance().unwrap() - 2.5).abs() < 1e-6);
        assert!((m.mean().unwrap() - (1e9 + 3.0)).abs() < 1e-6);
    }

    #[test]
    fn confere_com_calculo_exato_em_dados_pseudoaleatorios() {
        let mut r = SplitMix64::new(99);
        let xs: Vec<f64> = (0..5_000)
            .map(|_| -(1.0 - r.next_f64()).ln() * 3.0 + 1.0)
            .collect();
        let m = Moments::from_slice(&xs).unwrap();
        let (mean, var, skew, kurt) = exato(&xs);
        assert!(proximo(m.mean().unwrap(), mean, 1e-10));
        assert!(proximo(m.variance_population().unwrap(), var, 1e-10));
        assert!(proximo(m.skewness().unwrap(), skew, 1e-9));
        assert!(proximo(m.excess_kurtosis().unwrap(), kurt, 1e-9));
        // Exponencial: assimetria ≈ 2 e curtose em excesso ≈ 6.
        assert!((skew - 2.0).abs() < 0.5 && (kurt - 6.0).abs() < 3.0);
    }

    #[test]
    fn fusao_equivale_ao_processamento_sequencial() {
        let mut r = SplitMix64::new(5);
        let xs: Vec<f64> = (0..3_000).map(|_| r.next_f64() * 10.0 - 3.0).collect();
        let seq = Moments::from_slice(&xs).unwrap();
        for partes in [2usize, 3, 7, 50] {
            let mut total = Moments::new();
            for bloco in xs.chunks(xs.len().div_ceil(partes)) {
                total.merge(&Moments::from_slice(bloco).unwrap()).unwrap();
            }
            assert_eq!(total.count(), seq.count());
            assert!(proximo(total.mean().unwrap(), seq.mean().unwrap(), 1e-12));
            assert!(proximo(
                total.variance().unwrap(),
                seq.variance().unwrap(),
                1e-11
            ));
            assert!(proximo(
                total.skewness().unwrap(),
                seq.skewness().unwrap(),
                1e-9
            ));
            assert!(proximo(
                total.excess_kurtosis().unwrap(),
                seq.excess_kurtosis().unwrap(),
                1e-9
            ));
            assert_eq!(total.min().unwrap(), seq.min().unwrap());
            assert_eq!(total.max().unwrap(), seq.max().unwrap());
        }
    }

    #[test]
    fn fusao_com_vazio_e_assimetrica() {
        let a = Moments::from_slice(&OITO).unwrap();
        let mut b = Moments::new();
        b.merge(&a).unwrap();
        assert_eq!(b, a);
        b.merge(&Moments::new()).unwrap();
        assert_eq!(b, a);
        // Um elemento contra sete.
        let mut x = Moments::from_slice(&OITO[..1]).unwrap();
        x.merge(&Moments::from_slice(&OITO[1..]).unwrap()).unwrap();
        assert!(proximo(x.variance().unwrap(), a.variance().unwrap(), 1e-12));
        assert!(proximo(x.skewness().unwrap(), a.skewness().unwrap(), 1e-12));
    }
}
