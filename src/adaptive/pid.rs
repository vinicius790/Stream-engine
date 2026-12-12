//! Controlador PID discreto com anti-windup e derivada sobre a medição.
//!
//! Forma posicional: `u = bias + kp*e + ki*∫e + kd*d`, onde `e = setpoint - medição` e
//! `d = -d(medição)/dt` (derivada sobre a medição, evitando picos quando o setpoint muda).
//! Anti-windup por duas camadas: o integrador só acumula quando a saída não está saturada
//! "empurrando" mais para fora, e ainda é limitado a `±integral_limit`.
//!
//! ```text
//! let mut pid = PidController::new(PidConfig { kp: 1.0, ki: 0.5, out_max: 100.0, ..Default::default() })?;
//! let u = pid.update(50.0, medicao, 1.0)?;
//! ```

use super::error::{AdaptiveError, Result};

/// Parâmetros do controlador PID.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct PidConfig {
    /// Ganho proporcional.
    pub kp: f64,
    /// Ganho integral (por segundo).
    pub ki: f64,
    /// Ganho derivativo (segundos).
    pub kd: f64,
    /// Valor de saída com erro zero e integrador zerado.
    pub bias: f64,
    /// Limite inferior da saída.
    pub out_min: f64,
    /// Limite superior da saída.
    pub out_max: f64,
    /// Módulo máximo do integrador (∫e, em unidades de erro × segundo).
    pub integral_limit: f64,
}

impl Default for PidConfig {
    fn default() -> Self {
        Self {
            kp: 1.0,
            ki: 0.0,
            kd: 0.0,
            bias: 0.0,
            out_min: 0.0,
            out_max: 1.0,
            integral_limit: 1.0e6,
        }
    }
}

impl PidConfig {
    /// Valida a configuração: tudo finito, `out_min <= out_max` e `integral_limit >= 0`.
    pub fn validate(&self) -> Result<()> {
        let all = [
            self.kp,
            self.ki,
            self.kd,
            self.bias,
            self.out_min,
            self.out_max,
            self.integral_limit,
        ];
        if all.iter().any(|v| !v.is_finite()) {
            return Err(AdaptiveError::InvalidConfig(
                "parâmetros do PID devem ser finitos".into(),
            ));
        }
        if self.out_min > self.out_max {
            return Err(AdaptiveError::InvalidConfig(
                "out_min não pode exceder out_max".into(),
            ));
        }
        if self.integral_limit < 0.0 {
            return Err(AdaptiveError::InvalidConfig(
                "integral_limit deve ser não negativo".into(),
            ));
        }
        Ok(())
    }
}

/// Controlador PID com estado (integrador e última medição).
#[derive(Debug, Clone, PartialEq, Default)]
pub struct PidController {
    cfg: PidConfig,
    integral: f64,
    prev_measurement: Option<f64>,
    last_output: f64,
}

impl PidController {
    /// Cria o controlador validando a configuração.
    pub fn new(cfg: PidConfig) -> Result<Self> {
        cfg.validate()?;
        Ok(Self {
            cfg,
            integral: 0.0,
            prev_measurement: None,
            last_output: cfg.bias.clamp(cfg.out_min, cfg.out_max),
        })
    }

    /// Configuração em uso.
    pub fn config(&self) -> &PidConfig {
        &self.cfg
    }

    /// Valor atual do integrador (∫e).
    pub fn integral(&self) -> f64 {
        self.integral
    }

    /// Última saída produzida (ou o bias, antes da primeira atualização).
    pub fn last_output(&self) -> f64 {
        self.last_output
    }

    /// Zera integrador e histórico de medição.
    pub fn reset(&mut self) {
        self.integral = 0.0;
        self.prev_measurement = None;
        self.last_output = self.cfg.bias.clamp(self.cfg.out_min, self.cfg.out_max);
    }

    /// Avança um passo de `dt` segundos e devolve a saída saturada em `[out_min, out_max]`.
    ///
    /// Erros: `setpoint`/`medição` não finitos, `dt <= 0` ou não finito, ou resultado
    /// numérico não finito. Em caso de erro o estado interno não muda.
    pub fn update(&mut self, setpoint: f64, measurement: f64, dt: f64) -> Result<f64> {
        if !setpoint.is_finite() || !measurement.is_finite() {
            return Err(AdaptiveError::InvalidInput(
                "setpoint e medição devem ser finitos".into(),
            ));
        }
        if !dt.is_finite() || dt <= 0.0 {
            return Err(AdaptiveError::InvalidInput(
                "dt deve ser finito e positivo".into(),
            ));
        }
        let c = self.cfg;
        let e = setpoint - measurement;
        let d = match self.prev_measurement {
            Some(p) => -(measurement - p) / dt,
            None => 0.0,
        };
        let base = c.bias + c.kp * e + c.kd * d;
        let cand = (self.integral + e * dt).clamp(-c.integral_limit, c.integral_limit);
        let unsat = base + c.ki * cand;
        if !base.is_finite() || !unsat.is_finite() || !cand.is_finite() {
            return Err(AdaptiveError::Overflow("cálculo do PID"));
        }
        let pushing_out = (unsat > c.out_max && e > 0.0) || (unsat < c.out_min && e < 0.0);
        let integral = if pushing_out { self.integral } else { cand };
        let out = (base + c.ki * integral).clamp(c.out_min, c.out_max);
        self.integral = integral;
        self.prev_measurement = Some(measurement);
        self.last_output = out;
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(kp: f64, ki: f64, kd: f64) -> PidConfig {
        PidConfig {
            kp,
            ki,
            kd,
            bias: 0.0,
            out_min: -100.0,
            out_max: 100.0,
            integral_limit: 1000.0,
        }
    }

    #[test]
    fn config_invalida() {
        let mut c = cfg(1.0, 0.0, 0.0);
        c.kp = f64::NAN;
        assert!(PidController::new(c).is_err());
        let mut c = cfg(1.0, 0.0, 0.0);
        c.out_min = 5.0;
        c.out_max = 1.0;
        assert!(PidController::new(c).is_err());
        let mut c = cfg(1.0, 0.0, 0.0);
        c.integral_limit = -1.0;
        assert!(PidController::new(c).is_err());
        let mut c = cfg(1.0, 0.0, 0.0);
        c.out_max = f64::INFINITY;
        assert!(c.validate().is_err());
    }

    #[test]
    fn proporcional_puro() {
        let mut p = PidController::new(cfg(2.0, 0.0, 0.0)).unwrap();
        let u = p.update(10.0, 7.0, 1.0).unwrap();
        assert!((u - 6.0).abs() < 1e-12);
    }

    #[test]
    fn integral_acumula() {
        let mut p = PidController::new(cfg(0.0, 1.0, 0.0)).unwrap();
        let u1 = p.update(10.0, 8.0, 1.0).unwrap();
        let u2 = p.update(10.0, 8.0, 1.0).unwrap();
        assert!((u1 - 2.0).abs() < 1e-12);
        assert!((u2 - 4.0).abs() < 1e-12);
        assert!((p.integral() - 4.0).abs() < 1e-12);
    }

    #[test]
    fn derivada_sobre_medicao_sem_kick() {
        let mut p = PidController::new(cfg(0.0, 0.0, 1.0)).unwrap();
        p.update(0.0, 5.0, 1.0).unwrap();
        // Mudar o setpoint de forma brusca não altera a derivada (medição constante).
        let u = p.update(50.0, 5.0, 1.0).unwrap();
        assert!(u.abs() < 1e-12);
        // Medição sobe 3 em 1s: derivada negativa, saída = -3.
        let u = p.update(50.0, 8.0, 1.0).unwrap();
        assert!((u + 3.0).abs() < 1e-12);
    }

    #[test]
    fn saida_saturada() {
        let mut p = PidController::new(cfg(1000.0, 0.0, 0.0)).unwrap();
        assert_eq!(p.update(10.0, 0.0, 1.0).unwrap(), 100.0);
        assert_eq!(p.update(-10.0, 0.0, 1.0).unwrap(), -100.0);
    }

    #[test]
    fn anti_windup_nao_acumula_saturado() {
        let mut p = PidController::new(cfg(0.0, 1.0, 0.0)).unwrap();
        for _ in 0..1000 {
            p.update(1000.0, 0.0, 1.0).unwrap();
        }
        // Saturado em 100 com ki=1: o integrador pára logo após ultrapassar out_max.
        assert!(p.integral() < 1500.0);
        // Com o erro invertido, a saída deixa a saturação rapidamente.
        let mut steps = 0;
        while p.update(0.0, 1000.0, 1.0).unwrap() >= 100.0 {
            steps += 1;
            assert!(steps < 5, "windup deixou a saída presa");
        }
    }

    #[test]
    fn integrador_limitado() {
        let mut c = cfg(0.0, 0.001, 0.0);
        c.integral_limit = 5.0;
        c.out_max = 1e9;
        c.out_min = -1e9;
        let mut p = PidController::new(c).unwrap();
        for _ in 0..100 {
            p.update(100.0, 0.0, 1.0).unwrap();
        }
        assert!((p.integral() - 5.0).abs() < 1e-12);
    }

    #[test]
    fn entradas_invalidas_nao_mudam_estado() {
        let mut p = PidController::new(cfg(1.0, 1.0, 0.0)).unwrap();
        p.update(5.0, 1.0, 1.0).unwrap();
        let antes = p.clone();
        assert!(p.update(f64::NAN, 1.0, 1.0).is_err());
        assert!(p.update(1.0, f64::INFINITY, 1.0).is_err());
        assert!(p.update(1.0, 1.0, 0.0).is_err());
        assert!(p.update(1.0, 1.0, -1.0).is_err());
        assert!(p.update(1.0, 1.0, f64::NAN).is_err());
        assert_eq!(p, antes);
    }

    #[test]
    fn overflow_numerico_detectado() {
        let mut c = cfg(1e308, 0.0, 0.0);
        c.out_max = 1e308;
        c.out_min = -1e308;
        let mut p = PidController::new(c).unwrap();
        assert_eq!(
            p.update(1e308, -1e308, 1.0),
            Err(AdaptiveError::Overflow("cálculo do PID"))
        );
    }

    #[test]
    fn reset_restaura_estado() {
        let mut c = cfg(1.0, 1.0, 0.0);
        c.bias = 7.0;
        let mut p = PidController::new(c).unwrap();
        assert_eq!(p.last_output(), 7.0);
        p.update(10.0, 0.0, 1.0).unwrap();
        p.reset();
        assert_eq!(p.integral(), 0.0);
        assert_eq!(p.last_output(), 7.0);
        assert_eq!(p.config().bias, 7.0);
    }

    #[test]
    fn default_e_valido() {
        assert!(PidConfig::default().validate().is_ok());
        let p = PidController::default();
        assert_eq!(p.integral(), 0.0);
    }
}
