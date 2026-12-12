//! Teste de integração do módulo `timeseries`: pipeline reordenar -> reamostrar -> preencher.

use stream_engine::timeseries::{
    asof_join, lttb, Change, Cusum, Ewma, FillMode, GapFiller, Point, ReorderBuffer, Resampler,
    TsError, ZScoreDetector,
};

#[test]
fn pipeline_reordena_reamostra_e_preenche() {
    let mut buf = ReorderBuffer::new(5, 100).unwrap();
    let mut ordered = Vec::new();
    for (ts, v) in [
        (3, 1.0),
        (1, 2.0),
        (2, 3.0),
        (25, 4.0),
        (24, 6.0),
        (60, 1.0),
    ] {
        ordered.extend(buf.push(ts, v).unwrap());
    }
    ordered.extend(buf.flush());
    let ts: Vec<i64> = ordered.iter().map(|(t, _)| *t).collect();
    assert_eq!(ts, vec![1, 2, 3, 24, 25, 60]);

    let mut rs = Resampler::new(10, 0).unwrap();
    let mut buckets = Vec::new();
    for (t, v) in &ordered {
        buckets.extend(rs.push(*t, *v).unwrap());
    }
    buckets.extend(rs.flush());
    let starts: Vec<i64> = buckets.iter().map(|b| b.start).collect();
    assert_eq!(starts, vec![0, 20, 60]);
    assert_eq!(buckets[0].sum, 6.0);
    assert_eq!(buckets[1].mean(), 5.0);

    let mut gf = GapFiller::new(10, FillMode::Linear, 5).unwrap();
    let mut out = Vec::new();
    for b in &buckets {
        out.extend(gf.push(b.start, b.mean()).unwrap());
    }
    // 0 -> 2.0, 20 -> 5.0, 60 -> 1.0; lacuna 0..20 interpolada: 3.5 em 10
    assert_eq!(out.len(), 7);
    assert_eq!((out[1].ts, out[1].value, out[1].filled), (10, 3.5, true));
    assert_eq!((out[3].ts, out[3].value), (30, 4.0));
}

#[test]
fn late_event_e_asof() {
    let mut buf = ReorderBuffer::new(0, 4).unwrap();
    buf.push(10, ()).unwrap();
    assert!(matches!(buf.push(10, ()), Err(TsError::Late { .. })));
    let right = [Point::new(10, 1.0), Point::new(20, 2.0)];
    let j = asof_join(&[Point::new(19, 0.0), Point::new(40, 0.0)], &right, 10).unwrap();
    assert_eq!(j[0].right.map(|p| p.ts), Some(10));
    assert_eq!(j[1].right, None);
}

#[test]
fn rolling_cusum_e_lttb() {
    let mut e = Ewma::new(0.5).unwrap();
    e.update(4.0).unwrap();
    assert_eq!(e.update(8.0).unwrap(), 6.0);

    let mut z = ZScoreDetector::new(4, 3.0, 4).unwrap();
    for x in [1.0, 3.0, 1.0, 3.0] {
        z.update(x).unwrap();
    }
    assert!(z.update(50.0).unwrap().anomaly);

    let mut c = Cusum::new(0.0, 0.5, 2.0).unwrap();
    let mut det = None;
    for i in 0..20 {
        if let Some(ch) = c.update(if i < 5 { 0.0 } else { 1.5 }).unwrap() {
            det = Some((i, ch));
            break;
        }
    }
    // a partir de i=5 soma 1.0 por passo: 1,2,3 > 2 em i=7
    assert_eq!(det, Some((7, Change::Up)));

    let pts: Vec<Point> = [0.0, 0.0, 10.0, 0.0, 0.0]
        .iter()
        .enumerate()
        .map(|(i, y)| Point::new(i as i64, *y))
        .collect();
    let r = lttb(&pts, 3).unwrap();
    assert_eq!(r.iter().map(|p| p.ts).collect::<Vec<_>>(), vec![0, 2, 4]);
}
