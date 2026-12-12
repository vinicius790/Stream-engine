//! Estatísticas móveis: EWMA, média/desvio em janela e anomalias por z-score.

use std::collections::VecDeque;

use super::error::{Result, TsError};

/// Média móvel exponencial: `s = alfa * x + (1 - alfa) * s_anterior`.
#[derive(Debug, Clone, PartialEq)]
pub struct Ewma {
    alpha: f64,
    value: Option<f64>,
}

impl Ewma {
    /// Cria a EWMA com `alpha` em `(0, 1]`.
    pub fn new(alpha: f64) -> Result<Self> {
        if !(alpha > 0.0 && alpha <= 1.0) {
            return Err(TsError::InvalidConfig("alpha deve estar em (0, 1]".into()));
        }
        Ok(Self { alpha, value: None })
    }

    /// Incorpora `x` e devolve a média atualizada (a primeira amostra inicializa).
    pub fn update(&mut self, x: f64) -> Result<f64> {
        if !x.is_finite() {
            return Err(TsError::NonFinite);
        }
        let v = match self.value {
            None => x,
            Some(p) => self.alpha * x + (1.0 - self.alpha) * p,
        };
        self.value = Some(v);
        Ok(v)
    }

    /// Valor atual, se houver amostras.
    pub fn value(&self) -> Option<f64> {
        self.value
    }
}

/// Média e desvio-padrão populacional sobre uma janela deslizante de tamanho fixo.
#[derive(Debug, Clone, PartialEq)]
pub struct RollingStats {
    window: usize,
    buf: VecDeque<f64>,
}

impl RollingStats {
    /// Cria a janela com `window` >= 1 amostras.
    pub fn new(window: usize) -> Result<Self> {
        if window == 0 {
            return Err(TsError::InvalidConfig("janela deve ser >= 1".into()));
        }
        Ok(Self {
            window,
            buf: VecDeque::with_capacity(window.min(4096)),
        })
    }

    /// Adiciona uma amostra, descartando a mais antiga se a janela estiver cheia.
    pub fn push(&mut self, x: f64) -> Result<()> {
        if !x.is_finite() {
            return Err(TsError::NonFinite);
        }
        if self.buf.len() == self.window {
            self.buf.pop_front();
        }
        self.buf.push_back(x);
        Ok(())
    }

    /// Quantidade de amostras na janela.
    pub fn count(&self) -> usize {
        self.buf.len()
    }

    /// Média da janela.
    pub fn mean(&self) -> Option<f64> {
        if self.buf.is_empty() {
            return None;
        }
        Some(self.buf.iter().sum::<f64>() / self.buf.len() as f64)
    }

    /// Desvio-padrão populacional da janela (dois passos, numericamente estável).
    pub fn stddev(&self) -> Option<f64> {
        let m = self.mean()?;
        let var = self.buf.iter().map(|x| (x - m) * (x - m)).sum::<f64>() / self.buf.len() as f64;
        Some(var.sqrt())
    }
}

/// Resultado da avaliação de uma amostra pelo detector.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Observation {
    /// Z-score contra a janela anterior (`None` se amostras insuficientes ou desvio zero).
    pub z: Option<f64>,
    /// `true` se `|z| > threshold`.
    pub anomaly: bool,
}

/// Detector de anomalias por z-score contra a janela de amostras anteriores.
#[derive(Debug, Clone, PartialEq)]
pub struct ZScoreDetector {
    stats: RollingStats,
    threshold: f64,
    min_samples: usize,
}

impl ZScoreDetector {
    /// Cria o detector: `min_samples` em `[2, window]` e `threshold` > 0 finito.
    pub fn new(window: usize, threshold: f64, min_samples: usize) -> Result<Self> {
        if !(threshold.is_finite() && threshold > 0.0) || min_samples < 2 || min_samples > window {
            return Err(TsError::InvalidConfig(
                "threshold > 0 e 2 <= min_samples <= window".into(),
            ));
        }
        Ok(Self {
            stats: RollingStats::new(window)?,
            threshold,
            min_samples,
        })
    }

    /// Avalia `x` contra a janela atual e depois o incorpora a ela.
    pub fn update(&mut self, x: f64) -> Result<Observation> {
        if !x.is_finite() {
            return Err(TsError::NonFinite);
        }
        let mut obs = Observation {
            z: None,
            anomaly: false,
        };
        if self.stats.count() >= self.min_samples {
            if let (Some(m), Some(s)) = (self.stats.mean(), self.stats.stddev()) {
                if s > 0.0 {
                    let z = (x - m) / s;
                    obs = Observation {
                        z: Some(z),
                        anomaly: z.abs() > self.threshold,
                    };
                }
            }
        }
        self.stats.push(x)?;
        Ok(obs)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn close(a: f64, b: f64) -> bool {
        (a - b).abs() < 1e-12
    }

    #[test]
    fn ewma_exato() {
        let mut e = Ewma::new(0.5).unwrap();
        assert_eq!(e.value(), None);
        assert_eq!(e.update(10.0).unwrap(), 10.0);
        assert_eq!(e.update(20.0).unwrap(), 15.0);
        assert_eq!(e.update(10.0).unwrap(), 12.5);
        assert_eq!(e.value(), Some(12.5));
        let mut u = Ewma::new(1.0).unwrap();
        u.update(3.0).unwrap();
        assert_eq!(u.update(7.0).unwrap(), 7.0);
    }

    #[test]
    fn ewma_erros() {
        assert!(Ewma::new(0.0).is_err());
        assert!(Ewma::new(1.5).is_err());
        assert!(Ewma::new(f64::NAN).is_err());
        let mut e = Ewma::new(0.3).unwrap();
        assert_eq!(e.update(f64::NAN), Err(TsError::NonFinite));
        assert_eq!(e.value(), None);
    }

    #[test]
    fn janela_media_e_desvio() {
        let mut r = RollingStats::new(3).unwrap();
        assert_eq!(r.mean(), None);
        assert_eq!(r.stddev(), None);
        for x in [1.0, 2.0, 3.0, 4.0] {
            r.push(x).unwrap();
        }
        // janela [2, 3, 4]
        assert_eq!(r.count(), 3);
        assert_eq!(r.mean(), Some(3.0));
        assert!(close(r.stddev().unwrap(), (2.0f64 / 3.0).sqrt()));
        assert_eq!(r.push(f64::INFINITY), Err(TsError::NonFinite));
        assert!(RollingStats::new(0).is_err());
    }

    #[test]
    fn zscore_detecta_pico() {
        let mut d = ZScoreDetector::new(4, 3.0, 4).unwrap();
        for x in [10.0, 12.0, 10.0, 12.0] {
            let o = d.update(x).unwrap();
            assert_eq!(o.z, None);
            assert!(!o.anomaly);
        }
        // janela [10,12,10,12]: media 11, desvio 1
        let o = d.update(20.0).unwrap();
        assert!(close(o.z.unwrap(), 9.0));
        assert!(o.anomaly);
        // janela [12,10,12,20]: media 13.5; 13 fica dentro
        let o = d.update(13.0).unwrap();
        assert!(!o.anomaly);
        assert!(o.z.unwrap().abs() < 1.0);
    }

    #[test]
    fn zscore_desvio_zero_e_config() {
        let mut d = ZScoreDetector::new(3, 2.0, 2).unwrap();
        d.update(5.0).unwrap();
        d.update(5.0).unwrap();
        let o = d.update(100.0).unwrap();
        assert_eq!(
            o,
            Observation {
                z: None,
                anomaly: false
            }
        );
        assert!(ZScoreDetector::new(3, 2.0, 1).is_err());
        assert!(ZScoreDetector::new(3, 2.0, 4).is_err());
        assert!(ZScoreDetector::new(3, 0.0, 2).is_err());
        assert!(d.update(f64::NAN).is_err());
    }
}
