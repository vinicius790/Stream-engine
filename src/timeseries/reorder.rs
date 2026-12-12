//! Buffer de reordenação limitado com marca d'água.

use std::collections::BTreeMap;

use super::error::{Result, TsError};

/// Reordena eventos fora de ordem dentro de uma tolerância (`lateness`).
///
/// A marca d'água é `max_ts - lateness`. Eventos com `ts <= watermark` são liberados
/// em ordem de timestamp (estável para empates). Eventos que chegam com
/// `ts <= watermark` são atrasados e rejeitados. Se o buffer exceder `capacity`, os
/// mais antigos são liberados à força e a marca d'água avança até eles.
#[derive(Debug, Clone, PartialEq)]
pub struct ReorderBuffer<T> {
    lateness: i64,
    capacity: usize,
    items: BTreeMap<(i64, u64), T>,
    seq: u64,
    max_ts: Option<i64>,
    watermark: Option<i64>,
    late_dropped: u64,
}

impl<T> ReorderBuffer<T> {
    /// Cria o buffer: `lateness` >= 0 e `capacity` >= 1.
    pub fn new(lateness: i64, capacity: usize) -> Result<Self> {
        if lateness < 0 || capacity == 0 {
            return Err(TsError::InvalidConfig(
                "lateness deve ser >= 0 e capacity >= 1".into(),
            ));
        }
        Ok(Self {
            lateness,
            capacity,
            items: BTreeMap::new(),
            seq: 0,
            max_ts: None,
            watermark: None,
            late_dropped: 0,
        })
    }

    /// Marca d'água atual, se já definida.
    pub fn watermark(&self) -> Option<i64> {
        self.watermark
    }

    /// Quantidade de eventos retidos.
    pub fn len(&self) -> usize {
        self.items.len()
    }

    /// Indica se o buffer está vazio.
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// Quantidade de eventos rejeitados por atraso.
    pub fn late_dropped(&self) -> u64 {
        self.late_dropped
    }

    /// Insere um evento e devolve os eventos liberados, em ordem.
    pub fn push(&mut self, ts: i64, item: T) -> Result<Vec<(i64, T)>> {
        if let Some(w) = self.watermark {
            if ts <= w {
                self.late_dropped = self.late_dropped.saturating_add(1);
                return Err(TsError::Late { ts, watermark: w });
            }
        }
        self.seq = self.seq.wrapping_add(1);
        self.items.insert((ts, self.seq), item);
        let m = self.max_ts.map_or(ts, |m| m.max(ts));
        self.max_ts = Some(m);
        // Se `m - lateness` estoura i64, a marca d'água real fica abaixo de qualquer
        // timestamp representável: nada é liberado (saturar liberaria `ts == i64::MIN`).
        let mut out = match m.checked_sub(self.lateness) {
            Some(wm) => self.advance_to(wm),
            None => Vec::new(),
        };
        while self.items.len() > self.capacity {
            if let Some(((t, _), v)) = self.items.pop_first() {
                self.watermark = Some(self.watermark.map_or(t, |w| w.max(t)));
                out.push((t, v));
            }
        }
        Ok(out)
    }

    /// Avança a marca d'água (nunca regride) e libera o que ficou coberto.
    pub fn advance_to(&mut self, wm: i64) -> Vec<(i64, T)> {
        let wm = self.watermark.map_or(wm, |w| w.max(wm));
        self.watermark = Some(wm);
        let mut out = Vec::new();
        while let Some(((t, _), _)) = self.items.first_key_value() {
            if *t > wm {
                break;
            }
            if let Some(((t, _), v)) = self.items.pop_first() {
                out.push((t, v));
            }
        }
        out
    }

    /// Libera tudo o que resta, em ordem.
    pub fn flush(&mut self) -> Vec<(i64, T)> {
        std::mem::take(&mut self.items)
            .into_iter()
            .map(|((t, _), v)| (t, v))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reordena_com_watermark() {
        let mut b = ReorderBuffer::new(2, 10).unwrap();
        assert!(b.push(5, "a").unwrap().is_empty());
        assert_eq!(b.watermark(), Some(3));
        assert!(b.push(4, "b").unwrap().is_empty());
        assert_eq!(
            b.push(3, "x"),
            Err(TsError::Late {
                ts: 3,
                watermark: 3
            })
        );
        assert_eq!(b.late_dropped(), 1);
        assert_eq!(b.push(7, "c").unwrap(), vec![(4, "b"), (5, "a")]);
        assert_eq!(b.watermark(), Some(5));
        assert_eq!(b.len(), 1);
        assert_eq!(b.flush(), vec![(7, "c")]);
        assert!(b.is_empty());
    }

    #[test]
    fn empates_preservam_chegada() {
        let mut b = ReorderBuffer::new(0, 10).unwrap();
        // lateness 0: liberado imediatamente
        assert_eq!(b.push(1, 'a').unwrap(), vec![(1, 'a')]);
        let mut c = ReorderBuffer::new(5, 10).unwrap();
        c.push(2, 'x').unwrap();
        c.push(2, 'y').unwrap();
        c.push(1, 'z').unwrap();
        assert_eq!(c.flush(), vec![(1, 'z'), (2, 'x'), (2, 'y')]);
    }

    #[test]
    fn capacidade_forca_liberacao() {
        let mut b = ReorderBuffer::new(100, 2).unwrap();
        assert!(b.push(1, 1).unwrap().is_empty());
        assert!(b.push(2, 2).unwrap().is_empty());
        assert_eq!(b.push(3, 3).unwrap(), vec![(1, 1)]);
        assert_eq!(b.watermark(), Some(1));
        assert_eq!(b.len(), 2);
        assert!(matches!(b.push(1, 9), Err(TsError::Late { .. })));
    }

    #[test]
    fn avanco_externo_e_config() {
        assert!(ReorderBuffer::<u8>::new(-1, 1).is_err());
        assert!(ReorderBuffer::<u8>::new(0, 0).is_err());
        let mut b = ReorderBuffer::new(100, 10).unwrap();
        b.push(10, 'a').unwrap();
        b.push(20, 'b').unwrap();
        assert_eq!(b.advance_to(15), vec![(10, 'a')]);
        assert_eq!(b.advance_to(5), vec![]); // não regride
        assert_eq!(b.watermark(), Some(15));
    }

    #[test]
    fn extremos_sem_estouro() {
        let mut b = ReorderBuffer::new(i64::MAX, 4).unwrap();
        assert!(b.push(i64::MIN, 0).unwrap().is_empty());
        // Marca d'água = MAX - MAX = 0 libera o evento em i64::MIN; resta só o de MAX.
        assert_eq!(b.push(i64::MAX, 1).unwrap(), vec![(i64::MIN, 0)]);
        assert_eq!(b.len(), 1);
    }
}
