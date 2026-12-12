//! Preenchimento de lacunas em séries de passo fixo.

use super::error::{Result, TsError};

/// Estratégia de preenchimento.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FillMode {
    /// Não preenche (lacunas permanecem).
    #[default]
    None,
    /// Preenche com zero.
    Zero,
    /// Repete o último valor observado (LOCF).
    Locf,
    /// Interpolação linear entre o último e o novo valor.
    Linear,
}

/// Amostra de saída, marcando se foi sintetizada.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Sample {
    /// Timestamp.
    pub ts: i64,
    /// Valor.
    pub value: f64,
    /// `true` se foi preenchida.
    pub filled: bool,
}

/// Preenchedor de lacunas em streaming.
///
/// Lacunas maiores que `max_gap` passos faltantes não são preenchidas.
#[derive(Debug, Clone, PartialEq)]
pub struct GapFiller {
    step: i64,
    mode: FillMode,
    max_gap: u64,
    last: Option<(i64, f64)>,
}

impl GapFiller {
    /// Cria o preenchedor; `step` > 0 é o intervalo esperado entre amostras.
    pub fn new(step: i64, mode: FillMode, max_gap: u64) -> Result<Self> {
        if step <= 0 {
            return Err(TsError::InvalidConfig("passo deve ser > 0".into()));
        }
        Ok(Self {
            step,
            mode,
            max_gap,
            last: None,
        })
    }

    /// Recebe uma amostra e devolve as amostras preenchidas seguidas da real.
    ///
    /// A saída tem no máximo `max_gap + 1` itens.
    pub fn push(&mut self, ts: i64, value: f64) -> Result<Vec<Sample>> {
        if !value.is_finite() {
            return Err(TsError::NonFinite);
        }
        let mut out = Vec::new();
        if let Some((lts, lv)) = self.last {
            if ts <= lts {
                return Err(TsError::OutOfOrder { ts, last: lts });
            }
            let dt = ts.checked_sub(lts).ok_or(TsError::Overflow)?;
            if dt % self.step != 0 {
                return Err(TsError::Misaligned {
                    ts,
                    step: self.step,
                });
            }
            let missing = (dt / self.step - 1) as u64;
            if missing > 0 && self.mode != FillMode::None && missing <= self.max_gap {
                out.reserve(missing as usize + 1);
                for k in 1..=missing {
                    let fts = lts + (k as i64) * self.step;
                    let v = match self.mode {
                        FillMode::Zero => 0.0,
                        FillMode::Locf => lv,
                        _ => lv + (value - lv) * (k as f64) / ((missing + 1) as f64),
                    };
                    out.push(Sample {
                        ts: fts,
                        value: v,
                        filled: true,
                    });
                }
            }
        }
        out.push(Sample {
            ts,
            value,
            filled: false,
        });
        self.last = Some((ts, value));
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(mode: FillMode, max_gap: u64) -> Vec<Sample> {
        let mut f = GapFiller::new(10, mode, max_gap).unwrap();
        let mut v = f.push(0, 1.0).unwrap();
        v.extend(f.push(40, 9.0).unwrap());
        v
    }

    fn vals(v: &[Sample]) -> Vec<(i64, f64)> {
        v.iter().map(|s| (s.ts, s.value)).collect()
    }

    #[test]
    fn modos() {
        assert_eq!(vals(&run(FillMode::None, 9)), vec![(0, 1.0), (40, 9.0)]);
        assert_eq!(
            vals(&run(FillMode::Zero, 9)),
            vec![(0, 1.0), (10, 0.0), (20, 0.0), (30, 0.0), (40, 9.0)]
        );
        assert_eq!(
            vals(&run(FillMode::Locf, 9)),
            vec![(0, 1.0), (10, 1.0), (20, 1.0), (30, 1.0), (40, 9.0)]
        );
        let l = run(FillMode::Linear, 9);
        assert_eq!(
            vals(&l),
            vec![(0, 1.0), (10, 3.0), (20, 5.0), (30, 7.0), (40, 9.0)]
        );
        assert_eq!(
            l.iter().map(|s| s.filled).collect::<Vec<_>>(),
            vec![false, true, true, true, false]
        );
    }

    #[test]
    fn limite_de_lacuna() {
        assert_eq!(run(FillMode::Linear, 2).len(), 2);
        assert_eq!(run(FillMode::Linear, 3).len(), 5);
        assert_eq!(run(FillMode::Locf, 0).len(), 2);
    }

    #[test]
    fn sem_lacuna() {
        let mut f = GapFiller::new(5, FillMode::Locf, 3).unwrap();
        f.push(0, 1.0).unwrap();
        let o = f.push(5, 2.0).unwrap();
        assert_eq!(o.len(), 1);
        assert!(!o[0].filled);
    }

    #[test]
    fn erros() {
        assert!(GapFiller::new(0, FillMode::Zero, 1).is_err());
        let mut f = GapFiller::new(10, FillMode::Zero, 5).unwrap();
        assert_eq!(f.push(0, f64::INFINITY), Err(TsError::NonFinite));
        f.push(10, 1.0).unwrap();
        assert_eq!(
            f.push(10, 1.0),
            Err(TsError::OutOfOrder { ts: 10, last: 10 })
        );
        assert_eq!(f.push(5, 1.0), Err(TsError::OutOfOrder { ts: 5, last: 10 }));
        assert_eq!(
            f.push(25, 1.0),
            Err(TsError::Misaligned { ts: 25, step: 10 })
        );
        // estado intacto: ainda aceita 20
        assert_eq!(f.push(20, 2.0).unwrap().len(), 1);
    }
}
