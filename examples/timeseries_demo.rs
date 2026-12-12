//! Demonstração dos operadores de séries temporais.

use stream_engine::timeseries::{
    asof_join, lttb, Cusum, Ewma, FillMode, GapFiller, Point, ReorderBuffer, Resampler,
    ZScoreDetector,
};

fn main() {
    if let Err(e) = run() {
        eprintln!("erro: {e}");
    }
}

fn run() -> Result<(), stream_engine::timeseries::TsError> {
    // 1) Reordenação com tolerância de 5 unidades.
    let mut buf = ReorderBuffer::new(5, 64)?;
    let mut ordered = Vec::new();
    for (ts, v) in [
        (3, 1.0),
        (1, 2.0),
        (2, 3.0),
        (25, 4.0),
        (24, 6.0),
        (60, 1.0),
    ] {
        ordered.extend(buf.push(ts, v)?);
    }
    ordered.extend(buf.flush());
    println!(
        "ordenados: {:?}",
        ordered.iter().map(|x| x.0).collect::<Vec<_>>()
    );

    // 2) Reamostragem em baldes de 10 e preenchimento linear.
    let mut rs = Resampler::new(10, 0)?;
    let mut buckets = Vec::new();
    for (t, v) in &ordered {
        buckets.extend(rs.push(*t, *v)?);
    }
    buckets.extend(rs.flush());
    let mut gf = GapFiller::new(10, FillMode::Linear, 5)?;
    for b in &buckets {
        for s in gf.push(b.start, b.mean())? {
            println!("t={} v={:.2} preenchido={}", s.ts, s.value, s.filled);
        }
    }

    // 3) As-of join.
    let right = [Point::new(10, 1.0), Point::new(20, 2.0)];
    let left = [Point::new(15, 0.0), Point::new(50, 0.0)];
    for j in asof_join(&left, &right, 10)? {
        println!("esq {} -> dir {:?}", j.left.ts, j.right.map(|p| p.value));
    }

    // 4) Estatísticas e mudança de patamar.
    let mut ewma = Ewma::new(0.3)?;
    let mut z = ZScoreDetector::new(5, 3.0, 5)?;
    let mut cusum = Cusum::new(10.0, 0.5, 5.0)?;
    let dados = [
        10.0, 10.5, 9.5, 10.2, 9.8, 10.1, 30.0, 12.0, 12.5, 12.0, 12.5, 12.0,
    ];
    for (i, x) in dados.iter().enumerate() {
        let m = ewma.update(*x)?;
        let o = z.update(*x)?;
        let c = cusum.update(*x)?;
        println!("i={i} x={x} ewma={m:.2} anomalia={} cusum={c:?}", o.anomaly);
    }

    // 5) Downsampling LTTB.
    let serie: Vec<Point> = (0..100)
        .map(|i| Point::new(i, ((i as f64) / 10.0).sin()))
        .collect();
    let red = lttb(&serie, 12)?;
    println!("lttb: {} -> {} pontos", serie.len(), red.len());
    Ok(())
}
