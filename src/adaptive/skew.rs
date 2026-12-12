//! Métricas de skew e conselheiro de rebalanceamento de grupos de chaves.
//!
//! [`SkewMetrics`] resume a distribuição de carga entre workers: razão máximo/média,
//! coeficiente de Gini (0 = perfeitamente igual) e coeficiente de variação (desvio padrão
//! populacional / média). O [`RebalanceAdvisor`] sugere movimentos de grupos de chaves do
//! worker mais carregado para o menos carregado, enquanto cada movimento reduzir estritamente
//! o maior dos dois e o desbalanceamento exceder a tolerância.
//!
//! ```text
//! let m = SkewMetrics::compute(&[100, 10, 10, 10])?;
//! let plano = RebalanceAdvisor::default().advise(&grupos, 4)?;
//! ```

use std::collections::HashSet;

use super::error::{AdaptiveError, Result};

/// Número máximo de workers aceito pelo conselheiro.
pub const MAX_WORKERS: usize = 1_000_000;

/// Métricas de desbalanceamento de carga.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SkewMetrics {
    /// Quantidade de workers.
    pub workers: usize,
    /// Carga total.
    pub total: u128,
    /// Maior carga individual.
    pub max: u64,
    /// Menor carga individual.
    pub min: u64,
    /// Carga média.
    pub mean: f64,
    /// Razão máximo/média (1.0 = balanceado; 1.0 também quando a carga total é zero).
    pub max_over_mean: f64,
    /// Coeficiente de Gini em `[0, 1)`.
    pub gini: f64,
    /// Coeficiente de variação (desvio padrão populacional / média; 0 se média zero).
    pub cv: f64,
}

impl SkewMetrics {
    /// Calcula as métricas a partir da carga de cada worker. Entrada vazia é erro.
    pub fn compute(loads: &[u64]) -> Result<Self> {
        if loads.is_empty() {
            return Err(AdaptiveError::InvalidInput(
                "é preciso ao menos um worker".into(),
            ));
        }
        let n = loads.len();
        let total: u128 = loads.iter().map(|&x| u128::from(x)).sum();
        let max = loads.iter().copied().max().unwrap_or(0);
        let min = loads.iter().copied().min().unwrap_or(0);
        let mean = total as f64 / n as f64;
        if total == 0 {
            return Ok(Self {
                workers: n,
                total,
                max,
                min,
                mean: 0.0,
                max_over_mean: 1.0,
                gini: 0.0,
                cv: 0.0,
            });
        }
        let mut sorted = loads.to_vec();
        sorted.sort_unstable();
        let mut weighted: u128 = 0;
        for (i, &x) in sorted.iter().enumerate() {
            let term = (i as u128 + 1)
                .checked_mul(u128::from(x))
                .ok_or(AdaptiveError::Overflow("cálculo do Gini"))?;
            weighted = weighted
                .checked_add(term)
                .ok_or(AdaptiveError::Overflow("cálculo do Gini"))?;
        }
        let nf = n as f64;
        let gini = ((2.0 * weighted as f64) / (nf * total as f64) - (nf + 1.0) / nf).max(0.0);
        let var = loads
            .iter()
            .map(|&x| {
                let d = x as f64 - mean;
                d * d
            })
            .sum::<f64>()
            / nf;
        Ok(Self {
            workers: n,
            total,
            max,
            min,
            mean,
            max_over_mean: max as f64 / mean,
            gini,
            cv: var.sqrt() / mean,
        })
    }
}

/// Carga de um grupo de chaves e o worker que o hospeda.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeyGroupLoad {
    /// Identificador único do grupo de chaves.
    pub group: u32,
    /// Worker atual (`0..workers`).
    pub worker: usize,
    /// Carga do grupo.
    pub load: u64,
}

/// Movimento sugerido de um grupo entre workers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Move {
    /// Grupo a mover.
    pub group: u32,
    /// Worker de origem.
    pub from: usize,
    /// Worker de destino.
    pub to: usize,
    /// Carga transferida.
    pub load: u64,
}

/// Plano de rebalanceamento: movimentos em ordem e métricas antes/depois.
#[derive(Debug, Clone, PartialEq)]
pub struct RebalancePlan {
    /// Movimentos sugeridos, na ordem de aplicação.
    pub moves: Vec<Move>,
    /// Métricas antes dos movimentos.
    pub before: SkewMetrics,
    /// Métricas após aplicar todos os movimentos.
    pub after: SkewMetrics,
}

/// Conselheiro guloso de rebalanceamento.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RebalanceAdvisor {
    /// Para quando `max/média <= 1 + tolerance`.
    pub tolerance: f64,
    /// Número máximo de movimentos sugeridos.
    pub max_moves: usize,
}

impl Default for RebalanceAdvisor {
    fn default() -> Self {
        Self {
            tolerance: 0.1,
            max_moves: 16,
        }
    }
}

impl RebalanceAdvisor {
    /// Cria o conselheiro validando `tolerance` (finita e `>= 0`).
    pub fn new(tolerance: f64, max_moves: usize) -> Result<Self> {
        if !tolerance.is_finite() || tolerance < 0.0 {
            return Err(AdaptiveError::InvalidConfig(
                "tolerância deve ser finita e não negativa".into(),
            ));
        }
        Ok(Self {
            tolerance,
            max_moves,
        })
    }

    /// Sugere movimentos para `workers` workers dados os grupos atuais.
    ///
    /// Erros: `workers` fora de `1..=MAX_WORKERS`, grupo duplicado, worker inexistente ou
    /// estouro na soma de cargas.
    pub fn advise(&self, groups: &[KeyGroupLoad], workers: usize) -> Result<RebalancePlan> {
        if workers == 0 || workers > MAX_WORKERS {
            return Err(AdaptiveError::InvalidInput(format!(
                "workers deve estar em 1..={MAX_WORKERS}"
            )));
        }
        let mut seen = HashSet::with_capacity(groups.len());
        let mut loads = vec![0u64; workers];
        for g in groups {
            if g.worker >= workers {
                return Err(AdaptiveError::InvalidInput(format!(
                    "grupo {} aponta para worker inexistente {}",
                    g.group, g.worker
                )));
            }
            if !seen.insert(g.group) {
                return Err(AdaptiveError::InvalidInput(format!(
                    "grupo {} duplicado",
                    g.group
                )));
            }
            loads[g.worker] = loads[g.worker]
                .checked_add(g.load)
                .ok_or(AdaptiveError::Overflow("carga do worker"))?;
        }
        let before = SkewMetrics::compute(&loads)?;
        let mut assign: Vec<KeyGroupLoad> = groups.to_vec();
        let mut moves = Vec::new();
        for _ in 0..self.max_moves {
            let m = SkewMetrics::compute(&loads)?;
            if m.max_over_mean <= 1.0 + self.tolerance {
                break;
            }
            let (mut h, mut l) = (0usize, 0usize);
            for (i, &x) in loads.iter().enumerate() {
                if x > loads[h] {
                    h = i;
                }
                if x < loads[l] {
                    l = i;
                }
            }
            let (hl, ll) = (loads[h], loads[l]);
            if hl <= ll {
                break;
            }
            let gap = hl - ll;
            // Melhor grupo: minimiza o maior dos dois workers após o movimento (desempate: id).
            let best = assign
                .iter()
                .enumerate()
                .filter(|(_, g)| g.worker == h && g.load > 0 && g.load < gap)
                .min_by_key(|(_, g)| ((hl - g.load).max(ll + g.load), g.group))
                .map(|(i, g)| (i, g.load));
            let Some((idx, load)) = best else { break };
            // `load < gap` garante que `ll + load < hl`: não há estouro.
            loads[h] = hl - load;
            loads[l] = ll + load;
            assign[idx].worker = l;
            moves.push(Move {
                group: assign[idx].group,
                from: h,
                to: l,
                load,
            });
        }
        let after = SkewMetrics::compute(&loads)?;
        Ok(RebalancePlan {
            moves,
            before,
            after,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn g(group: u32, worker: usize, load: u64) -> KeyGroupLoad {
        KeyGroupLoad {
            group,
            worker,
            load,
        }
    }

    #[test]
    fn metricas_balanceadas() {
        let m = SkewMetrics::compute(&[10, 10, 10, 10]).unwrap();
        assert_eq!(m.total, 40);
        assert!((m.mean - 10.0).abs() < 1e-12);
        assert!((m.max_over_mean - 1.0).abs() < 1e-12);
        assert!(m.gini.abs() < 1e-12);
        assert!(m.cv.abs() < 1e-12);
        assert_eq!((m.min, m.max, m.workers), (10, 10, 4));
    }

    #[test]
    fn metricas_totalmente_concentradas() {
        // Um worker com tudo entre 4: Gini = (n-1)/n = 0.75; max/média = 4; CV = sqrt(3).
        let m = SkewMetrics::compute(&[0, 0, 0, 100]).unwrap();
        assert!((m.gini - 0.75).abs() < 1e-12);
        assert!((m.max_over_mean - 4.0).abs() < 1e-12);
        assert!((m.cv - 3f64.sqrt()).abs() < 1e-12);
    }

    #[test]
    fn metricas_valor_conhecido() {
        // [1,2,3,4]: Gini = 0.25; média 2.5; variância 1.25.
        let m = SkewMetrics::compute(&[4, 1, 3, 2]).unwrap();
        assert!((m.gini - 0.25).abs() < 1e-12);
        assert!((m.cv - 1.25f64.sqrt() / 2.5).abs() < 1e-12);
        assert!((m.max_over_mean - 1.6).abs() < 1e-12);
    }

    #[test]
    fn metricas_casos_limite() {
        assert!(SkewMetrics::compute(&[]).is_err());
        let z = SkewMetrics::compute(&[0, 0, 0]).unwrap();
        assert_eq!(z.max_over_mean, 1.0);
        assert_eq!(z.gini, 0.0);
        assert_eq!(z.cv, 0.0);
        let u = SkewMetrics::compute(&[7]).unwrap();
        assert!(u.gini.abs() < 1e-12);
        assert_eq!(u.max_over_mean, 1.0);
        let grande = SkewMetrics::compute(&[u64::MAX, u64::MAX]).unwrap();
        assert_eq!(grande.total, u128::from(u64::MAX) * 2);
        assert!(grande.gini.abs() < 1e-9);
    }

    #[test]
    fn conselheiro_config_invalida() {
        assert!(RebalanceAdvisor::new(-0.1, 1).is_err());
        assert!(RebalanceAdvisor::new(f64::NAN, 1).is_err());
        assert!(RebalanceAdvisor::new(0.0, 0).is_ok());
    }

    #[test]
    fn rejeita_entradas_invalidas() {
        let a = RebalanceAdvisor::default();
        assert!(a.advise(&[], 0).is_err());
        assert!(a.advise(&[], MAX_WORKERS + 1).is_err());
        assert!(a.advise(&[g(1, 5, 1)], 2).is_err());
        assert!(a.advise(&[g(1, 0, 1), g(1, 1, 1)], 2).is_err());
        assert_eq!(
            a.advise(&[g(1, 0, u64::MAX), g(2, 0, 1)], 2),
            Err(AdaptiveError::Overflow("carga do worker"))
        );
    }

    #[test]
    fn ja_balanceado_nao_move() {
        let a = RebalanceAdvisor::default();
        let p = a
            .advise(&[g(1, 0, 10), g(2, 1, 10), g(3, 2, 10)], 3)
            .unwrap();
        assert!(p.moves.is_empty());
        assert_eq!(p.before, p.after);
    }

    #[test]
    fn sugere_mover_para_reduzir_skew() {
        let grupos = [
            g(1, 0, 40),
            g(2, 0, 30),
            g(3, 0, 20),
            g(4, 0, 10),
            g(5, 1, 5),
        ];
        let a = RebalanceAdvisor::new(0.1, 10).unwrap();
        let p = a.advise(&grupos, 2).unwrap();
        assert!(!p.moves.is_empty());
        assert!(p.after.max_over_mean < p.before.max_over_mean);
        assert!(p.after.gini < p.before.gini);
        assert_eq!(p.after.total, p.before.total);
        // Reaplicar os movimentos nos grupos reproduz as cargas finais.
        let mut cargas = [0u64; 2];
        let mut pos: Vec<KeyGroupLoad> = grupos.to_vec();
        for m in &p.moves {
            let item = pos.iter_mut().find(|x| x.group == m.group).unwrap();
            assert_eq!(item.worker, m.from);
            assert_eq!(item.load, m.load);
            item.worker = m.to;
        }
        for x in &pos {
            cargas[x.worker] += x.load;
        }
        assert_eq!(cargas.iter().copied().max().unwrap(), p.after.max);
    }

    #[test]
    fn respeita_max_moves() {
        let grupos: Vec<_> = (0..20).map(|i| g(i, 0, 10)).collect();
        let a = RebalanceAdvisor::new(0.0, 3).unwrap();
        let p = a.advise(&grupos, 4).unwrap();
        assert_eq!(p.moves.len(), 3);
        let zero = RebalanceAdvisor::new(0.0, 0).unwrap();
        assert!(zero.advise(&grupos, 4).unwrap().moves.is_empty());
    }

    #[test]
    fn grupo_indivisivel_nao_gera_movimento_inutil() {
        // Um único grupo gigante: mover apenas trocaria o gargalo de lugar.
        let p = RebalanceAdvisor::default()
            .advise(&[g(1, 0, 100), g(2, 1, 1)], 2)
            .unwrap();
        assert!(p.moves.is_empty());
    }

    #[test]
    fn converge_para_quase_igual_com_muitos_grupos() {
        let grupos: Vec<_> = (0..64).map(|i| g(i, 0, 10 + u64::from(i % 5))).collect();
        let a = RebalanceAdvisor::new(0.05, 200).unwrap();
        let p = a.advise(&grupos, 4).unwrap();
        assert!(p.after.max_over_mean <= 1.05 + 1e-9, "{:?}", p.after);
        assert!(p.moves.iter().all(|m| m.from != m.to));
    }
}
