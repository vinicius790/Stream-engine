//! Reamostragem para baldes de largura fixa com OHLC, contagem, soma e média.

use super::error::{Result, TsError};
use super::Point;

/// Balde agregado `[start, start + width)`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Bucket {
    /// Início (inclusivo) do balde.
    pub start: i64,
    /// Primeiro valor recebido.
    pub open: f64,
    /// Maior valor.
    pub high: f64,
    /// Menor valor.
    pub low: f64,
    /// Último valor recebido.
    pub close: f64,
    /// Quantidade de amostras.
    pub count: u64,
    /// Soma dos valores.
    pub sum: f64,
}

impl Bucket {
    fn new(start: i64, v: f64) -> Self {
        Self {
            start,
            open: v,
            high: v,
            low: v,
            close: v,
            count: 1,
            sum: v,
        }
    }

    fn add(&mut self, v: f64) -> Result<()> {
        let sum = self.sum + v;
        if !sum.is_finite() {
            return Err(TsError::Overflow);
        }
        self.sum = sum;
        self.count = self.count.saturating_add(1);
        self.high = self.high.max(v);
        self.low = self.low.min(v);
        self.close = v;
        Ok(())
    }

    /// Média dos valores do balde.
    pub fn mean(&self) -> f64 {
        self.sum / self.count as f64
    }
}

/// Reamostrador em streaming: emite um balde quando chega amostra de balde posterior.
///
/// Baldes vazios não são emitidos (use [`super::GapFiller`] para preencher).
#[derive(Debug, Clone, PartialEq)]
pub struct Resampler {
    width: i64,
    origin: i64,
    current: Option<Bucket>,
}

impl Resampler {
    /// Cria um reamostrador com baldes de `width` (> 0) alinhados a `origin`.
    pub fn new(width: i64, origin: i64) -> Result<Self> {
        if width <= 0 {
            return Err(TsError::InvalidConfig(
                "largura do balde deve ser > 0".into(),
            ));
        }
        Ok(Self {
            width,
            origin,
            current: None,
        })
    }

    /// Início do balde que contém `ts`.
    pub fn bucket_start(&self, ts: i64) -> Result<i64> {
        let rel = ts.checked_sub(self.origin).ok_or(TsError::Overflow)?;
        rel.div_euclid(self.width)
            .checked_mul(self.width)
            .and_then(|b| b.checked_add(self.origin))
            .ok_or(TsError::Overflow)
    }

    /// Adiciona uma amostra; devolve o balde anterior se foi fechado.
    ///
    /// Erros: valor não finito, estouro, ou amostra de balde anterior ao corrente.
    pub fn push(&mut self, ts: i64, value: f64) -> Result<Option<Bucket>> {
        if !value.is_finite() {
            return Err(TsError::NonFinite);
        }
        let start = self.bucket_start(ts)?;
        match self.current.take() {
            None => {
                self.current = Some(Bucket::new(start, value));
                Ok(None)
            }
            Some(mut b) if start == b.start => {
                let r = b.add(value);
                self.current = Some(b);
                r.map(|_| None)
            }
            Some(b) if start > b.start => {
                self.current = Some(Bucket::new(start, value));
                Ok(Some(b))
            }
            Some(b) => {
                let last = b.start;
                self.current = Some(b);
                Err(TsError::OutOfOrder { ts, last })
            }
        }
    }

    /// Encerra o balde em andamento, se houver.
    pub fn flush(&mut self) -> Option<Bucket> {
        self.current.take()
    }

    /// Reamostra uma sequência ordenada inteira.
    pub fn resample(width: i64, origin: i64, points: &[Point]) -> Result<Vec<Bucket>> {
        let mut r = Self::new(width, origin)?;
        let mut out = Vec::new();
        for p in points {
            if let Some(b) = r.push(p.ts, p.value)? {
                out.push(b);
            }
        }
        out.extend(r.flush());
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ohlc_exato() {
        let mut r = Resampler::new(10, 0).unwrap();
        assert_eq!(r.push(1, 5.0).unwrap(), None);
        assert_eq!(r.push(4, 7.0).unwrap(), None);
        assert_eq!(r.push(9, 3.0).unwrap(), None);
        let b = r.push(10, 2.0).unwrap().unwrap();
        assert_eq!(
            b,
            Bucket {
                start: 0,
                open: 5.0,
                high: 7.0,
                low: 3.0,
                close: 3.0,
                count: 3,
                sum: 15.0
            }
        );
        assert_eq!(b.mean(), 5.0);
        let f = r.flush().unwrap();
        assert_eq!((f.start, f.count, f.sum), (10, 1, 2.0));
        assert!(r.flush().is_none());
    }

    #[test]
    fn origem_e_negativos() {
        let r = Resampler::new(10, 3).unwrap();
        assert_eq!(r.bucket_start(3).unwrap(), 3);
        assert_eq!(r.bucket_start(12).unwrap(), 3);
        assert_eq!(r.bucket_start(13).unwrap(), 13);
        assert_eq!(r.bucket_start(2).unwrap(), -7);
        assert_eq!(r.bucket_start(-7).unwrap(), -7);
    }

    #[test]
    fn pula_baldes_vazios() {
        let pts = [Point::new(0, 1.0), Point::new(35, 4.0)];
        let v = Resampler::resample(10, 0, &pts).unwrap();
        assert_eq!(v.len(), 2);
        assert_eq!(v[0].start, 0);
        assert_eq!(v[1].start, 30);
    }

    #[test]
    fn erros() {
        assert!(Resampler::new(0, 0).is_err());
        assert!(Resampler::new(-1, 0).is_err());
        let mut r = Resampler::new(10, 0).unwrap();
        assert_eq!(r.push(0, f64::NAN), Err(TsError::NonFinite));
        r.push(25, 1.0).unwrap();
        assert_eq!(r.push(5, 1.0), Err(TsError::OutOfOrder { ts: 5, last: 20 }));
        // estado preservado após erro
        assert_eq!(r.push(26, 2.0).unwrap(), None);
        assert_eq!(r.flush().unwrap().count, 2);
        assert_eq!(r.bucket_start(i64::MIN), Err(TsError::Overflow));
        let r2 = Resampler::new(10, 5).unwrap();
        assert_eq!(r2.bucket_start(i64::MIN), Err(TsError::Overflow));
    }

    #[test]
    fn estouro_de_soma() {
        let mut r = Resampler::new(10, 0).unwrap();
        r.push(0, f64::MAX).unwrap();
        assert_eq!(r.push(1, f64::MAX), Err(TsError::Overflow));
        assert_eq!(r.flush().unwrap().count, 1);
    }
}
