//! Ajuste automático do tamanho de lote por latência-alvo e planta simulada.
//!
//! O [`BatchSizeTuner`] usa um [`PidController`] em forma posicional: a saída é o tamanho de
//! lote. Latência abaixo do alvo gera erro positivo e aumenta o lote (mais vazão); latência
//! acima do alvo reduz o lote. A [`SimulatedPlant`] modela `latência = base + custo * lote`
//! com um filtro de primeira ordem, permitindo testar a convergência sem relógio real.
//!
//! ```text
//! let mut tuner = BatchSizeTuner::new(TunerConfig { target_latency_ms: 55.0, ..Default::default() })?;
//! let mut planta = SimulatedPlant::new(5.0, 0.1, 0.5)?;
//! let amostras = simulate(&mut tuner, &mut planta, 400, 1.0)?;
//! ```

use super::error::{AdaptiveError, Result};
use super::pid::{PidConfig, PidController};

/// Número máximo de passos aceitos por [`simulate`] (limita a memória das amostras).
pub const MAX_SIM_STEPS: usize = 1_000_000;

/// Configuração do [`BatchSizeTuner`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TunerConfig {
    /// Latência-alvo em milissegundos.
    pub target_latency_ms: f64,
    /// Menor lote permitido (>= 1).
    pub min_batch: usize,
    /// Maior lote permitido.
    pub max_batch: usize,
    /// Lote inicial (dentro de `[min_batch, max_batch]`).
    pub initial_batch: usize,
    /// Ganho proporcional (itens por ms de erro).
    pub kp: f64,
    /// Ganho integral (itens por ms·s de erro acumulado).
    pub ki: f64,
    /// Ganho derivativo.
    pub kd: f64,
}

impl Default for TunerConfig {
    fn default() -> Self {
        Self {
            target_latency_ms: 50.0,
            min_batch: 1,
            max_batch: 4096,
            initial_batch: 64,
            kp: 1.0,
            ki: 0.5,
            kd: 0.0,
        }
    }
}

/// Sintonizador de tamanho de lote baseado em PID.
#[derive(Debug, Clone, PartialEq)]
pub struct BatchSizeTuner {
    cfg: TunerConfig,
    pid: PidController,
    batch: usize,
}

impl BatchSizeTuner {
    /// Cria o sintonizador validando alvo, limites e ganhos.
    pub fn new(cfg: TunerConfig) -> Result<Self> {
        if !cfg.target_latency_ms.is_finite() || cfg.target_latency_ms <= 0.0 {
            return Err(AdaptiveError::InvalidConfig(
                "latência-alvo deve ser positiva e finita".into(),
            ));
        }
        if cfg.min_batch == 0 || cfg.min_batch > cfg.max_batch {
            return Err(AdaptiveError::InvalidConfig(
                "limites de lote inválidos (min >= 1 e min <= max)".into(),
            ));
        }
        if cfg.initial_batch < cfg.min_batch || cfg.initial_batch > cfg.max_batch {
            return Err(AdaptiveError::InvalidConfig(
                "lote inicial fora dos limites".into(),
            ));
        }
        let range = (cfg.max_batch - cfg.min_batch) as f64;
        let integral_limit = if cfg.ki > 0.0 { range / cfg.ki } else { 1.0e9 };
        let pid = PidController::new(PidConfig {
            kp: cfg.kp,
            ki: cfg.ki,
            kd: cfg.kd,
            bias: cfg.initial_batch as f64,
            out_min: cfg.min_batch as f64,
            out_max: cfg.max_batch as f64,
            integral_limit,
        })?;
        Ok(Self {
            cfg,
            pid,
            batch: cfg.initial_batch,
        })
    }

    /// Lote recomendado no momento.
    pub fn batch_size(&self) -> usize {
        self.batch
    }

    /// Latência-alvo atual (ms).
    pub fn target_latency_ms(&self) -> f64 {
        self.cfg.target_latency_ms
    }

    /// Altera a latência-alvo (deve ser positiva e finita).
    pub fn set_target_latency_ms(&mut self, target: f64) -> Result<()> {
        if !target.is_finite() || target <= 0.0 {
            return Err(AdaptiveError::InvalidInput(
                "latência-alvo deve ser positiva e finita".into(),
            ));
        }
        self.cfg.target_latency_ms = target;
        Ok(())
    }

    /// Acesso somente leitura ao PID interno (útil para inspeção do integrador).
    pub fn pid(&self) -> &PidController {
        &self.pid
    }

    /// Volta ao lote inicial e zera o PID.
    pub fn reset(&mut self) {
        self.pid.reset();
        self.batch = self.cfg.initial_batch;
    }

    /// Registra a latência observada (ms) após `dt` segundos e devolve o novo lote.
    pub fn observe(&mut self, latency_ms: f64, dt: f64) -> Result<usize> {
        let out = self
            .pid
            .update(self.cfg.target_latency_ms, latency_ms, dt)?;
        // `out` é finito e está em [min_batch, max_batch]: o arredondamento é seguro.
        let b = (out.round() as usize).clamp(self.cfg.min_batch, self.cfg.max_batch);
        self.batch = b;
        Ok(b)
    }
}

/// Planta simulada: `latência_ideal = base + custo_por_item * lote * carga`, com filtro
/// de primeira ordem de fator `smoothing`.
#[derive(Debug, Clone, PartialEq)]
pub struct SimulatedPlant {
    base_ms: f64,
    per_item_ms: f64,
    smoothing: f64,
    load: f64,
    latency: f64,
}

impl SimulatedPlant {
    /// Cria a planta. `base_ms >= 0`, `per_item_ms > 0`, `smoothing` em `(0, 1]`.
    pub fn new(base_ms: f64, per_item_ms: f64, smoothing: f64) -> Result<Self> {
        if !base_ms.is_finite() || base_ms < 0.0 {
            return Err(AdaptiveError::InvalidConfig("base_ms inválido".into()));
        }
        if !per_item_ms.is_finite() || per_item_ms <= 0.0 {
            return Err(AdaptiveError::InvalidConfig("per_item_ms inválido".into()));
        }
        if !smoothing.is_finite() || smoothing <= 0.0 || smoothing > 1.0 {
            return Err(AdaptiveError::InvalidConfig(
                "smoothing deve estar em (0, 1]".into(),
            ));
        }
        Ok(Self {
            base_ms,
            per_item_ms,
            smoothing,
            load: 1.0,
            latency: base_ms,
        })
    }

    /// Altera o fator de carga (perturbação); deve ser positivo e finito.
    pub fn set_load(&mut self, load: f64) -> Result<()> {
        if !load.is_finite() || load <= 0.0 {
            return Err(AdaptiveError::InvalidInput(
                "fator de carga deve ser positivo e finito".into(),
            ));
        }
        self.load = load;
        Ok(())
    }

    /// Latência de regime permanente para um lote.
    pub fn steady_state(&self, batch: usize) -> f64 {
        self.base_ms + self.per_item_ms * batch as f64 * self.load
    }

    /// Latência filtrada atual.
    pub fn latency(&self) -> f64 {
        self.latency
    }

    /// Aplica um lote por um passo e devolve a nova latência.
    pub fn step(&mut self, batch: usize) -> f64 {
        let ideal = self.steady_state(batch);
        self.latency += self.smoothing * (ideal - self.latency);
        self.latency
    }
}

/// Uma amostra da simulação em malha fechada.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LoopSample {
    /// Índice do passo (a partir de 0).
    pub step: usize,
    /// Lote aplicado neste passo.
    pub batch: usize,
    /// Latência observada após aplicar o lote.
    pub latency_ms: f64,
}

/// Executa `steps` iterações lote → planta → tuner e devolve as amostras.
pub fn simulate(
    tuner: &mut BatchSizeTuner,
    plant: &mut SimulatedPlant,
    steps: usize,
    dt: f64,
) -> Result<Vec<LoopSample>> {
    if steps > MAX_SIM_STEPS {
        return Err(AdaptiveError::CapacityExceeded(format!(
            "steps {steps} excede o máximo {MAX_SIM_STEPS}"
        )));
    }
    let mut out = Vec::with_capacity(steps);
    for step in 0..steps {
        let batch = tuner.batch_size();
        let lat = plant.step(batch);
        out.push(LoopSample {
            step,
            batch,
            latency_ms: lat,
        });
        tuner.observe(lat, dt)?;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tuner(target: f64, max: usize) -> BatchSizeTuner {
        BatchSizeTuner::new(TunerConfig {
            target_latency_ms: target,
            max_batch: max,
            ..Default::default()
        })
        .unwrap()
    }

    #[test]
    fn config_invalida() {
        let base = TunerConfig::default();
        assert!(BatchSizeTuner::new(TunerConfig {
            target_latency_ms: 0.0,
            ..base
        })
        .is_err());
        assert!(BatchSizeTuner::new(TunerConfig {
            min_batch: 0,
            ..base
        })
        .is_err());
        assert!(BatchSizeTuner::new(TunerConfig {
            min_batch: 10,
            max_batch: 5,
            initial_batch: 7,
            ..base
        })
        .is_err());
        assert!(BatchSizeTuner::new(TunerConfig {
            initial_batch: 100_000,
            ..base
        })
        .is_err());
        assert!(BatchSizeTuner::new(TunerConfig {
            kp: f64::NAN,
            ..base
        })
        .is_err());
    }

    #[test]
    fn planta_validacao_e_filtro() {
        assert!(SimulatedPlant::new(-1.0, 0.1, 0.5).is_err());
        assert!(SimulatedPlant::new(1.0, 0.0, 0.5).is_err());
        assert!(SimulatedPlant::new(1.0, 0.1, 0.0).is_err());
        assert!(SimulatedPlant::new(1.0, 0.1, 1.5).is_err());
        let mut p = SimulatedPlant::new(5.0, 0.1, 0.5).unwrap();
        assert_eq!(p.latency(), 5.0);
        // ideal = 5 + 0.1*100 = 15; passo com 0.5: 10.
        assert!((p.step(100) - 10.0).abs() < 1e-12);
        assert!((p.steady_state(100) - 15.0).abs() < 1e-12);
        assert!(p.set_load(0.0).is_err());
        p.set_load(2.0).unwrap();
        assert!((p.steady_state(100) - 25.0).abs() < 1e-12);
    }

    #[test]
    fn converge_para_o_alvo() {
        let mut t = tuner(55.0, 2000);
        let mut p = SimulatedPlant::new(5.0, 0.1, 0.5).unwrap();
        let s = simulate(&mut t, &mut p, 400, 1.0).unwrap();
        let last = s.last().unwrap();
        assert!(
            (last.latency_ms - 55.0).abs() < 0.5,
            "lat={}",
            last.latency_ms
        );
        assert!((last.batch as i64 - 500).abs() <= 5, "batch={}", last.batch);
        assert_eq!(s[0].step, 0);
        assert_eq!(s.len(), 400);
    }

    #[test]
    fn converge_apos_perturbacao_de_carga() {
        let mut t = tuner(55.0, 2000);
        let mut p = SimulatedPlant::new(5.0, 0.1, 0.5).unwrap();
        simulate(&mut t, &mut p, 400, 1.0).unwrap();
        p.set_load(2.0).unwrap();
        let s = simulate(&mut t, &mut p, 600, 1.0).unwrap();
        let last = s.last().unwrap();
        assert!((last.latency_ms - 55.0).abs() < 0.5);
        assert!((last.batch as i64 - 250).abs() <= 5, "batch={}", last.batch);
    }

    #[test]
    fn alvo_inalcancavel_satura_e_recupera() {
        let mut t = tuner(10_000.0, 1000);
        let mut p = SimulatedPlant::new(5.0, 0.1, 0.5).unwrap();
        let s = simulate(&mut t, &mut p, 200, 1.0).unwrap();
        assert_eq!(s.last().unwrap().batch, 1000);
        // Anti-windup: integrador não explodiu.
        assert!(t.pid().integral().abs() <= 1000.0 / 0.5 + 1e-9);
        t.set_target_latency_ms(55.0).unwrap();
        let s = simulate(&mut t, &mut p, 600, 1.0).unwrap();
        assert!((s.last().unwrap().latency_ms - 55.0).abs() < 2.0);
    }

    #[test]
    fn respeita_limites_minimos() {
        let mut t = BatchSizeTuner::new(TunerConfig {
            target_latency_ms: 1.0,
            min_batch: 8,
            max_batch: 64,
            initial_batch: 32,
            ..Default::default()
        })
        .unwrap();
        let mut p = SimulatedPlant::new(50.0, 1.0, 1.0).unwrap();
        let s = simulate(&mut t, &mut p, 100, 1.0).unwrap();
        assert!(s.iter().all(|x| (8..=64).contains(&x.batch)));
        assert_eq!(s.last().unwrap().batch, 8);
    }

    #[test]
    fn observe_rejeita_entradas_invalidas() {
        let mut t = tuner(50.0, 100);
        assert!(t.observe(f64::NAN, 1.0).is_err());
        assert!(t.observe(10.0, 0.0).is_err());
        assert!(t.set_target_latency_ms(-1.0).is_err());
        assert_eq!(t.target_latency_ms(), 50.0);
    }

    #[test]
    fn reset_volta_ao_inicial() {
        let mut t = tuner(50.0, 4096);
        t.observe(1.0, 1.0).unwrap();
        assert_ne!(t.batch_size(), 64);
        t.reset();
        assert_eq!(t.batch_size(), 64);
        assert_eq!(t.pid().integral(), 0.0);
    }

    #[test]
    fn simulate_limita_passos() {
        let mut t = tuner(50.0, 100);
        let mut p = SimulatedPlant::new(1.0, 0.1, 0.5).unwrap();
        assert!(matches!(
            simulate(&mut t, &mut p, MAX_SIM_STEPS + 1, 1.0),
            Err(AdaptiveError::CapacityExceeded(_))
        ));
        assert!(simulate(&mut t, &mut p, 0, 1.0).unwrap().is_empty());
    }

    #[test]
    fn ki_zero_usa_limite_padrao() {
        let t = BatchSizeTuner::new(TunerConfig {
            ki: 0.0,
            ..Default::default()
        });
        assert!(t.is_ok());
    }
}
