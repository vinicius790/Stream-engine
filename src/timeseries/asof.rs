//! Junção *as-of*: cada evento da esquerda recebe o último da direita com `ts <=`.

use std::collections::VecDeque;

use super::error::{Result, TsError};
use super::Point;

/// Índice limitado do lado direito, com timestamps não decrescentes.
#[derive(Debug, Clone, PartialEq)]
pub struct AsOfIndex {
    items: VecDeque<Point>,
    capacity: usize,
}

impl AsOfIndex {
    /// Cria o índice; mantém no máximo `capacity` (>= 1) pontos recentes.
    pub fn new(capacity: usize) -> Result<Self> {
        if capacity == 0 {
            return Err(TsError::InvalidConfig("capacity deve ser >= 1".into()));
        }
        Ok(Self {
            items: VecDeque::new(),
            capacity,
        })
    }

    /// Quantidade de pontos retidos.
    pub fn len(&self) -> usize {
        self.items.len()
    }

    /// Indica se não há pontos.
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// Adiciona um ponto do lado direito (ts não decrescente); descarta o mais antigo se cheio.
    pub fn push_right(&mut self, p: Point) -> Result<()> {
        if !p.value.is_finite() {
            return Err(TsError::NonFinite);
        }
        if let Some(l) = self.items.back() {
            if p.ts < l.ts {
                return Err(TsError::OutOfOrder {
                    ts: p.ts,
                    last: l.ts,
                });
            }
        }
        if self.items.len() == self.capacity {
            self.items.pop_front();
        }
        self.items.push_back(p);
        Ok(())
    }

    /// Último ponto com `ts_r <= ts` e `ts - ts_r <= tolerance`. Empates: o mais recente inserido.
    pub fn lookup(&self, ts: i64, tolerance: i64) -> Option<Point> {
        let idx = self.items.partition_point(|p| p.ts <= ts);
        let p = *self.items.get(idx.checked_sub(1)?)?;
        (ts.saturating_sub(p.ts) <= tolerance).then_some(p)
    }
}

/// Resultado de uma junção.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Joined {
    /// Evento da esquerda.
    pub left: Point,
    /// Evento da direita casado, se houver dentro da tolerância.
    pub right: Option<Point>,
}

/// Junção as-of em lote. `right` deve estar ordenada; `left` pode estar em qualquer ordem.
pub fn asof_join(left: &[Point], right: &[Point], tolerance: i64) -> Result<Vec<Joined>> {
    if tolerance < 0 {
        return Err(TsError::InvalidConfig("tolerância deve ser >= 0".into()));
    }
    let mut idx = AsOfIndex::new(right.len().max(1))?;
    for p in right {
        idx.push_right(*p)?;
    }
    Ok(left
        .iter()
        .map(|l| Joined {
            left: *l,
            right: idx.lookup(l.ts, tolerance),
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(ts: i64, v: f64) -> Point {
        Point::new(ts, v)
    }

    #[test]
    fn junta_com_tolerancia() {
        let right = [p(10, 1.0), p(20, 2.0), p(30, 3.0)];
        let left = [p(5, 0.0), p(10, 0.0), p(25, 0.0), p(45, 0.0), p(35, 0.0)];
        let j = asof_join(&left, &right, 10).unwrap();
        let r: Vec<Option<f64>> = j.iter().map(|x| x.right.map(|r| r.value)).collect();
        assert_eq!(r, vec![None, Some(1.0), Some(2.0), None, Some(3.0)]);
    }

    #[test]
    fn empate_pega_ultimo_e_tolerancia_zero() {
        let right = [p(20, 1.0), p(20, 2.0)];
        let j = asof_join(&[p(20, 0.0), p(21, 0.0)], &right, 0).unwrap();
        assert_eq!(j[0].right, Some(p(20, 2.0)));
        assert_eq!(j[1].right, None);
    }

    #[test]
    fn erros_e_vazio() {
        assert!(asof_join(&[], &[], -1).is_err());
        assert!(asof_join(&[p(1, 0.0)], &[p(5, 1.0), p(4, 1.0)], 1).is_err());
        let j = asof_join(&[p(1, 0.0)], &[], 5).unwrap();
        assert_eq!(j[0].right, None);
        assert!(AsOfIndex::new(0).is_err());
        let mut i = AsOfIndex::new(1).unwrap();
        assert_eq!(i.push_right(p(1, f64::NAN)), Err(TsError::NonFinite));
    }

    #[test]
    fn capacidade_descarta_antigos() {
        let mut i = AsOfIndex::new(2).unwrap();
        for t in [10, 20, 30] {
            i.push_right(p(t, t as f64)).unwrap();
        }
        assert_eq!(i.len(), 2);
        assert!(!i.is_empty());
        assert_eq!(i.lookup(15, 100), None); // 10 foi descartado
        assert_eq!(i.lookup(25, 100), Some(p(20, 20.0)));
        assert_eq!(i.lookup(i64::MIN, i64::MAX), None);
    }
}
