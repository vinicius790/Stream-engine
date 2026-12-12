//! Downsampling LTTB (Largest-Triangle-Three-Buckets).

use super::error::{Result, TsError};
use super::Point;

/// Reduz `points` (ordenados por `ts`) a `threshold` pontos preservando a forma visual.
///
/// Mantém sempre o primeiro e o último ponto. Se `threshold >= points.len()` ou há no
/// máximo 2 pontos, devolve cópia. `threshold` deve ser >= 3.
pub fn lttb(points: &[Point], threshold: usize) -> Result<Vec<Point>> {
    if threshold < 3 {
        return Err(TsError::InvalidConfig("threshold deve ser >= 3".into()));
    }
    if points.iter().any(|p| !p.value.is_finite()) {
        return Err(TsError::NonFinite);
    }
    if let Some(w) = points.windows(2).find(|w| w[1].ts < w[0].ts) {
        return Err(TsError::OutOfOrder {
            ts: w[1].ts,
            last: w[0].ts,
        });
    }
    let n = points.len();
    if threshold >= n || n <= 2 {
        return Ok(points.to_vec());
    }
    let mut out = Vec::with_capacity(threshold);
    out.push(points[0]);
    let every = (n - 2) as f64 / (threshold - 2) as f64;
    let mut a = 0usize;
    for i in 0..threshold - 2 {
        // média do próximo balde
        let avg_start = (((i + 1) as f64 * every) as usize + 1).min(n - 1);
        let avg_end = (((i + 2) as f64 * every) as usize + 1).min(n);
        let (mut ax, mut ay) = (0.0, 0.0);
        let cnt = (avg_end - avg_start).max(1) as f64;
        for p in &points[avg_start..avg_end.max(avg_start)] {
            ax += p.ts as f64;
            ay += p.value;
        }
        let (avg_x, avg_y) = (ax / cnt, ay / cnt);
        // balde corrente
        let from = (i as f64 * every) as usize + 1;
        let to = (((i + 1) as f64 * every) as usize + 1).min(n);
        let (pax, pay) = (points[a].ts as f64, points[a].value);
        let mut best = -1.0f64;
        let mut best_idx = from.min(n - 1);
        for (j, p) in points.iter().enumerate().take(to).skip(from) {
            let area =
                ((pax - avg_x) * (p.value - pay) - (pax - p.ts as f64) * (avg_y - pay)).abs() * 0.5;
            if area > best {
                best = area;
                best_idx = j;
            }
        }
        out.push(points[best_idx]);
        a = best_idx;
    }
    out.push(points[n - 1]);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn series(ys: &[f64]) -> Vec<Point> {
        ys.iter()
            .enumerate()
            .map(|(i, y)| Point::new(i as i64, *y))
            .collect()
    }

    #[test]
    fn cinco_para_tres() {
        let r = lttb(&series(&[0.0, 0.0, 10.0, 0.0, 0.0]), 3).unwrap();
        assert_eq!(
            r,
            vec![Point::new(0, 0.0), Point::new(2, 10.0), Point::new(4, 0.0)]
        );
    }

    #[test]
    fn seis_para_quatro() {
        let r = lttb(&series(&[0.0, 1.0, 5.0, 2.0, 8.0, 3.0]), 4).unwrap();
        let ts: Vec<i64> = r.iter().map(|p| p.ts).collect();
        assert_eq!(ts, vec![0, 2, 4, 5]);
    }

    #[test]
    fn sem_reducao_e_bordas() {
        let s = series(&[1.0, 2.0, 3.0]);
        assert_eq!(lttb(&s, 3).unwrap(), s);
        assert_eq!(lttb(&s, 10).unwrap(), s);
        assert_eq!(lttb(&[], 5).unwrap(), vec![]);
        let big: Vec<Point> = (0..1000)
            .map(|i| Point::new(i, ((i * 37) % 101) as f64))
            .collect();
        let r = lttb(&big, 50).unwrap();
        assert_eq!(r.len(), 50);
        assert_eq!(r[0], big[0]);
        assert_eq!(r[49], big[999]);
        assert!(r.windows(2).all(|w| w[0].ts < w[1].ts));
    }

    #[test]
    fn erros() {
        let s = series(&[1.0, 2.0, 3.0, 4.0]);
        assert!(lttb(&s, 2).is_err());
        assert!(lttb(&s, 0).is_err());
        assert_eq!(lttb(&[Point::new(0, f64::NAN)], 3), Err(TsError::NonFinite));
        let bad = [Point::new(5, 1.0), Point::new(3, 1.0)];
        assert_eq!(lttb(&bad, 3), Err(TsError::OutOfOrder { ts: 3, last: 5 }));
    }
}
