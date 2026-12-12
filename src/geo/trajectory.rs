//! Estatísticas de trajetória em fluxo: distância, velocidade, paradas e rejeição de outliers.
//!
//! O analisador mantém apenas o último ponto aceito e acumuladores, portanto a memória
//! é limitada (a lista de paradas tem teto configurável). Pontos fora de ordem ou que
//! implicariam velocidade acima de `max_speed_mps` ("teletransporte") são rejeitados.
//! Se muitos pontos consecutivos forem rejeitados, o âncora é reposicionado.

use super::error::{GeoError, Result};
use super::point::Point;

/// Observação de posição com instante em milissegundos.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct Fix {
    /// Instante em ms (injetado pelo chamador).
    pub t_ms: i64,
    /// Posição.
    pub point: Point,
}

impl Fix {
    /// Cria uma observação validando latitude e longitude.
    pub fn new(t_ms: i64, lat: f64, lon: f64) -> Result<Self> {
        Ok(Self {
            t_ms,
            point: Point::new(lat, lon)?,
        })
    }
}

/// Configuração do analisador.
#[derive(Debug, Clone, PartialEq)]
pub struct TrajectoryConfig {
    /// Velocidade máxima plausível (m/s); acima disso o ponto é outlier.
    pub max_speed_mps: f64,
    /// Velocidade abaixo da qual o objeto é considerado parado (m/s).
    pub stop_speed_mps: f64,
    /// Duração mínima de uma parada (ms).
    pub stop_min_duration_ms: i64,
    /// Rejeições consecutivas toleradas antes de reposicionar o âncora.
    pub max_consecutive_rejects: usize,
    /// Máximo de paradas armazenadas.
    pub max_stops: usize,
}

impl Default for TrajectoryConfig {
    fn default() -> Self {
        Self {
            max_speed_mps: 70.0,
            stop_speed_mps: 0.5,
            stop_min_duration_ms: 60_000,
            max_consecutive_rejects: 5,
            max_stops: 10_000,
        }
    }
}

impl TrajectoryConfig {
    /// Valida os parâmetros.
    pub fn validate(&self) -> Result<()> {
        let ok = self.max_speed_mps.is_finite()
            && self.max_speed_mps > 0.0
            && self.stop_speed_mps.is_finite()
            && self.stop_speed_mps >= 0.0
            && self.stop_speed_mps <= self.max_speed_mps
            && self.stop_min_duration_ms >= 0;
        if ok {
            Ok(())
        } else {
            Err(GeoError::InvalidParameter(
                "configuração de trajetória inválida".into(),
            ))
        }
    }
}

/// Parada detectada.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct Stop {
    /// Início (ms).
    pub start_ms: i64,
    /// Fim (ms).
    pub end_ms: i64,
    /// Centro médio da parada.
    pub center: Point,
    /// Quantidade de observações na parada.
    pub fixes: usize,
}

impl Stop {
    /// Duração em ms.
    pub fn duration_ms(&self) -> i64 {
        self.end_ms.saturating_sub(self.start_ms)
    }
}

/// Resultado de [`TrajectoryAnalyzer::push`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PushOutcome {
    /// Ponto aceito.
    Accepted,
    /// Rejeitado por instante não crescente.
    RejectedOutOfOrder,
    /// Rejeitado por velocidade implausível.
    RejectedTeleport,
    /// Rejeições demais: o ponto virou novo âncora (sem somar distância).
    Reanchored,
}

/// Estatísticas acumuladas.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct TrajectoryStats {
    /// Pontos aceitos (inclui âncoras).
    pub accepted: usize,
    /// Rejeitados por ordem temporal.
    pub rejected_order: usize,
    /// Rejeitados por velocidade.
    pub rejected_teleport: usize,
    /// Reposicionamentos de âncora.
    pub resets: usize,
    /// Distância total aceita (m).
    pub distance_m: f64,
    /// Intervalo entre o primeiro e o último ponto aceito (ms).
    pub duration_ms: i64,
    /// Tempo em movimento (ms).
    pub moving_ms: i64,
    /// Maior velocidade de segmento aceita (m/s).
    pub max_speed_mps: f64,
    /// Paradas concluídas.
    pub stops: Vec<Stop>,
    /// Paradas descartadas por excederem `max_stops`.
    pub stops_dropped: usize,
}

impl TrajectoryStats {
    /// Velocidade média global (m/s); 0 sem duração.
    pub fn avg_speed_mps(&self) -> f64 {
        if self.duration_ms > 0 {
            self.distance_m / (self.duration_ms as f64 / 1000.0)
        } else {
            0.0
        }
    }

    /// Velocidade média apenas em movimento (m/s).
    pub fn moving_avg_speed_mps(&self) -> f64 {
        if self.moving_ms > 0 {
            self.distance_m / (self.moving_ms as f64 / 1000.0)
        } else {
            0.0
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
struct StopAcc {
    start_ms: i64,
    last_ms: i64,
    sum: [f64; 3],
    n: usize,
}

impl StopAcc {
    fn add(&mut self, p: &Point) {
        let v = p.to_xyz();
        for (s, x) in self.sum.iter_mut().zip(v) {
            *s += x;
        }
        self.n += 1;
    }
}

/// Analisador de trajetória em fluxo.
#[derive(Debug, Clone, PartialEq)]
pub struct TrajectoryAnalyzer {
    cfg: TrajectoryConfig,
    last: Option<Fix>,
    first_ms: i64,
    consecutive: usize,
    cur: Option<StopAcc>,
    stats: TrajectoryStats,
}

impl TrajectoryAnalyzer {
    /// Cria o analisador validando a configuração.
    pub fn new(cfg: TrajectoryConfig) -> Result<Self> {
        cfg.validate()?;
        Ok(Self {
            cfg,
            last: None,
            first_ms: 0,
            consecutive: 0,
            cur: None,
            stats: TrajectoryStats::default(),
        })
    }

    /// Estatísticas atuais (a parada em andamento ainda não está incluída).
    pub fn stats(&self) -> &TrajectoryStats {
        &self.stats
    }

    fn close_stop(&mut self) {
        if let Some(acc) = self.cur.take() {
            if acc.last_ms.saturating_sub(acc.start_ms) >= self.cfg.stop_min_duration_ms {
                if self.stats.stops.len() < self.cfg.max_stops {
                    self.stats.stops.push(Stop {
                        start_ms: acc.start_ms,
                        end_ms: acc.last_ms,
                        center: Point::from_xyz(acc.sum),
                        fixes: acc.n,
                    });
                } else {
                    self.stats.stops_dropped += 1;
                }
            }
        }
    }

    /// Processa uma observação.
    pub fn push(&mut self, fix: Fix) -> PushOutcome {
        let Some(prev) = self.last else {
            self.last = Some(fix);
            self.first_ms = fix.t_ms;
            self.stats.accepted += 1;
            return PushOutcome::Accepted;
        };
        let dt = fix.t_ms.saturating_sub(prev.t_ms);
        if dt <= 0 {
            self.stats.rejected_order += 1;
            return PushOutcome::RejectedOutOfOrder;
        }
        let d = prev.point.distance_m(&fix.point);
        let speed = d / (dt as f64 / 1000.0);
        if speed > self.cfg.max_speed_mps {
            self.stats.rejected_teleport += 1;
            self.consecutive += 1;
            if self.consecutive > self.cfg.max_consecutive_rejects {
                self.close_stop();
                self.last = Some(fix);
                self.consecutive = 0;
                self.stats.resets += 1;
                self.stats.accepted += 1;
                self.stats.duration_ms = fix.t_ms.saturating_sub(self.first_ms);
                return PushOutcome::Reanchored;
            }
            return PushOutcome::RejectedTeleport;
        }
        self.consecutive = 0;
        self.stats.accepted += 1;
        self.stats.distance_m += d;
        self.stats.max_speed_mps = self.stats.max_speed_mps.max(speed);
        self.stats.duration_ms = fix.t_ms.saturating_sub(self.first_ms);
        if speed <= self.cfg.stop_speed_mps {
            let acc = self.cur.get_or_insert_with(|| {
                let mut a = StopAcc {
                    start_ms: prev.t_ms,
                    last_ms: prev.t_ms,
                    sum: [0.0; 3],
                    n: 0,
                };
                a.add(&prev.point);
                a
            });
            acc.add(&fix.point);
            acc.last_ms = fix.t_ms;
        } else {
            self.stats.moving_ms = self.stats.moving_ms.saturating_add(dt);
            self.close_stop();
        }
        self.last = Some(fix);
        PushOutcome::Accepted
    }

    /// Encerra a análise, fechando a parada em andamento.
    pub fn finish(mut self) -> TrajectoryStats {
        self.close_stop();
        self.stats
    }
}

/// Analisa um lote de observações em ordem.
pub fn analyze(cfg: TrajectoryConfig, fixes: &[Fix]) -> Result<TrajectoryStats> {
    let mut a = TrajectoryAnalyzer::new(cfg)?;
    for f in fixes {
        a.push(*f);
    }
    Ok(a.finish())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn f(t_s: i64, lon: f64) -> Fix {
        Fix::new(t_s * 1000, 0.0, lon).unwrap()
    }

    #[test]
    fn config_invalida() {
        let c = TrajectoryConfig {
            max_speed_mps: 0.0,
            ..TrajectoryConfig::default()
        };
        assert!(TrajectoryAnalyzer::new(c).is_err());
        let c = TrajectoryConfig {
            max_speed_mps: 10.0,
            stop_speed_mps: 20.0,
            ..TrajectoryConfig::default()
        };
        assert!(c.validate().is_err());
        assert!(Fix::new(0, 100.0, 0.0).is_err());
    }

    #[test]
    fn distancia_e_velocidade() {
        // 0.001 grau no equador ~ 111.195 m a cada 10 s
        let fixes: Vec<Fix> = (0..=5).map(|i| f(i * 10, i as f64 * 0.001)).collect();
        let s = analyze(TrajectoryConfig::default(), &fixes).unwrap();
        assert_eq!(s.accepted, 6);
        assert!((s.distance_m - 555.975).abs() < 1.0);
        assert_eq!(s.duration_ms, 50_000);
        assert_eq!(s.moving_ms, 50_000);
        assert!((s.avg_speed_mps() - 11.1195).abs() < 0.05);
        assert!((s.max_speed_mps - 11.1195).abs() < 0.05);
        assert!((s.moving_avg_speed_mps() - s.avg_speed_mps()).abs() < 1e-9);
        assert!(s.stops.is_empty());
    }

    #[test]
    fn deteccao_de_parada() {
        let mut fixes: Vec<Fix> = (0..8).map(|i| f(i * 10, 0.0)).collect();
        fixes.push(f(80, 0.001));
        fixes.push(f(90, 0.002));
        let s = analyze(TrajectoryConfig::default(), &fixes).unwrap();
        assert_eq!(s.stops.len(), 1);
        let st = s.stops[0];
        assert_eq!((st.start_ms, st.end_ms), (0, 70_000));
        assert_eq!(st.duration_ms(), 70_000);
        assert_eq!(st.fixes, 8);
        assert!(st.center.lon().abs() < 1e-9);
        assert_eq!(s.moving_ms, 20_000);
    }

    #[test]
    fn parada_curta_ignorada_e_final_fechado() {
        let curta: Vec<Fix> = (0..3).map(|i| f(i * 10, 0.0)).collect();
        assert!(analyze(TrajectoryConfig::default(), &curta)
            .unwrap()
            .stops
            .is_empty());
        // parada longa que termina com o fluxo é fechada em finish()
        let longa: Vec<Fix> = (0..10).map(|i| f(i * 10, 0.0)).collect();
        let s = analyze(TrajectoryConfig::default(), &longa).unwrap();
        assert_eq!(s.stops.len(), 1);
        assert_eq!(s.stops[0].duration_ms(), 90_000);
    }

    #[test]
    fn rejeita_teletransporte_e_desordem() {
        let mut a = TrajectoryAnalyzer::new(TrajectoryConfig::default()).unwrap();
        assert_eq!(a.push(f(0, 0.0)), PushOutcome::Accepted);
        assert_eq!(a.push(f(10, 0.001)), PushOutcome::Accepted);
        assert_eq!(a.push(f(11, 10.0)), PushOutcome::RejectedTeleport);
        assert_eq!(a.push(f(5, 0.0005)), PushOutcome::RejectedOutOfOrder);
        assert_eq!(a.push(f(10, 0.001)), PushOutcome::RejectedOutOfOrder);
        assert_eq!(a.push(f(20, 0.002)), PushOutcome::Accepted);
        let s = a.finish();
        assert_eq!(s.accepted, 3);
        assert_eq!(s.rejected_teleport, 1);
        assert_eq!(s.rejected_order, 2);
        assert!(s.distance_m < 300.0);
    }

    #[test]
    fn reancora_apos_muitos_outliers() {
        let cfg = TrajectoryConfig {
            max_consecutive_rejects: 2,
            ..TrajectoryConfig::default()
        };
        let mut a = TrajectoryAnalyzer::new(cfg).unwrap();
        a.push(f(0, 0.0));
        assert_eq!(a.push(f(1, 50.0)), PushOutcome::RejectedTeleport);
        assert_eq!(a.push(f(2, 50.0001)), PushOutcome::RejectedTeleport);
        assert_eq!(a.push(f(3, 50.0002)), PushOutcome::Reanchored);
        assert_eq!(a.push(f(13, 50.001)), PushOutcome::Accepted);
        let s = a.stats();
        assert_eq!(s.resets, 1);
        assert!(s.distance_m < 200.0);
    }

    #[test]
    fn teto_de_paradas() {
        let cfg = TrajectoryConfig {
            max_stops: 1,
            stop_min_duration_ms: 10_000,
            ..TrajectoryConfig::default()
        };
        let mut fixes = Vec::new();
        let mut t = 0;
        for k in 0..3 {
            let lon = k as f64 * 0.01;
            fixes.push(f(t, lon));
            fixes.push(f(t + 20, lon));
            t += 40;
        }
        let s = analyze(cfg, &fixes).unwrap();
        assert_eq!(s.stops.len(), 1);
        assert_eq!(s.stops_dropped, 2);
    }

    #[test]
    fn centro_da_parada_no_antimeridiano() {
        let fixes = vec![
            Fix::new(0, 0.0, 179.9999).unwrap(),
            Fix::new(40_000, 0.0, -179.9999).unwrap(),
            Fix::new(80_000, 0.0, 179.9999).unwrap(),
        ];
        let s = analyze(TrajectoryConfig::default(), &fixes).unwrap();
        // 22 m em 40 s = 0,55 m/s > 0,5: com a config padrão não é parada
        assert!(s.stops.is_empty());
        let cfg = TrajectoryConfig {
            stop_speed_mps: 1.0,
            ..TrajectoryConfig::default()
        };
        let s = analyze(cfg, &fixes).unwrap();
        assert_eq!(s.stops.len(), 1);
        assert!(s.stops[0].center.lon().abs() > 179.0);
    }

    #[test]
    fn sem_dados() {
        let s = analyze(TrajectoryConfig::default(), &[]).unwrap();
        assert_eq!(s.accepted, 0);
        assert_eq!(s.avg_speed_mps(), 0.0);
        assert_eq!(s.moving_avg_speed_mps(), 0.0);
    }
}
