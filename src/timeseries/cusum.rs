//! Detecção de mudança de patamar por CUSUM bilateral.

use super::error::{Result, TsError};

/// Direção da mudança detectada.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Change {
    /// A média subiu acima do alvo.
    Up,
    /// A média caiu abaixo do alvo.
    Down,
}

/// CUSUM bilateral: `hi = max(0, hi + x - alvo - k)`, `lo = max(0, lo + alvo - x - k)`.
///
/// Alarma quando `hi > h` ou `lo > h`; após o alarme os acumuladores são zerados.
#[derive(Debug, Clone, PartialEq)]
pub struct Cusum {
    target: f64,
    slack: f64,
    threshold: f64,
    hi: f64,
    lo: f64,
}

impl Cusum {
    /// Cria o detector: `target` finito, `slack` (k) >= 0 e `threshold` (h) > 0.
    pub fn new(target: f64, slack: f64, threshold: f64) -> Result<Self> {
        if !target.is_finite()
            || !slack.is_finite()
            || slack < 0.0
            || !threshold.is_finite()
            || threshold <= 0.0
        {
            return Err(TsError::InvalidConfig(
                "target finito, slack >= 0 e threshold > 0".into(),
            ));
        }
        Ok(Self {
            target,
            slack,
            threshold,
            hi: 0.0,
            lo: 0.0,
        })
    }

    /// Incorpora `x`; devolve a mudança se algum acumulador ultrapassou o limite.
    pub fn update(&mut self, x: f64) -> Result<Option<Change>> {
        if !x.is_finite() {
            return Err(TsError::NonFinite);
        }
        let hi = (self.hi + x - self.target - self.slack).max(0.0);
        let lo = (self.lo + self.target - x - self.slack).max(0.0);
        if !hi.is_finite() || !lo.is_finite() {
            return Err(TsError::Overflow);
        }
        self.hi = hi;
        self.lo = lo;
        let change = if hi > self.threshold {
            Some(Change::Up)
        } else if lo > self.threshold {
            Some(Change::Down)
        } else {
            None
        };
        if change.is_some() {
            self.reset();
        }
        Ok(change)
    }

    /// Zera os acumuladores.
    pub fn reset(&mut self) {
        self.hi = 0.0;
        self.lo = 0.0;
    }

    /// Acumuladores atuais `(hi, lo)`.
    pub fn state(&self) -> (f64, f64) {
        (self.hi, self.lo)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn alarme_para_cima_no_nono_ponto() {
        let mut c = Cusum::new(0.0, 0.5, 4.0).unwrap();
        for i in 1..=8 {
            assert_eq!(c.update(1.0).unwrap(), None, "ponto {i}");
            assert_eq!(c.state().0, 0.5 * i as f64);
        }
        assert_eq!(c.update(1.0).unwrap(), Some(Change::Up));
        assert_eq!(c.state(), (0.0, 0.0));
    }

    #[test]
    fn alarme_para_baixo() {
        let mut c = Cusum::new(10.0, 1.0, 5.0).unwrap();
        // cada x=7 soma 10-7-1 = 2: 2, 4, 6 > 5 no terceiro
        assert_eq!(c.update(7.0).unwrap(), None);
        assert_eq!(c.update(7.0).unwrap(), None);
        assert_eq!(c.state(), (0.0, 4.0));
        assert_eq!(c.update(7.0).unwrap(), Some(Change::Down));
    }

    #[test]
    fn processo_sob_controle_nao_alarma() {
        let mut c = Cusum::new(0.0, 0.5, 1.0).unwrap();
        for i in 0..1000 {
            let x = if i % 2 == 0 { 0.4 } else { -0.4 };
            assert_eq!(c.update(x).unwrap(), None);
        }
        assert_eq!(c.state(), (0.0, 0.0));
    }

    #[test]
    fn erros_e_reset() {
        assert!(Cusum::new(f64::NAN, 0.0, 1.0).is_err());
        assert!(Cusum::new(0.0, -1.0, 1.0).is_err());
        assert!(Cusum::new(0.0, 0.0, 0.0).is_err());
        let mut c = Cusum::new(0.0, 0.0, 100.0).unwrap();
        assert_eq!(c.update(f64::NAN), Err(TsError::NonFinite));
        c.update(3.0).unwrap();
        assert_eq!(c.state(), (3.0, 0.0));
        c.reset();
        assert_eq!(c.state(), (0.0, 0.0));
        let mut o = Cusum::new(-f64::MAX, 0.0, 1.0).unwrap();
        assert_eq!(o.update(f64::MAX), Err(TsError::Overflow));
    }
}
