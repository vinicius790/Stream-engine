//! Demonstração do módulo `stats`: estatísticas em streaming sobre dados sintéticos.
//! Sem argumentos, sem rede e sem arquivos.

use stream_engine::stats::{
    CovTracker, Dgim, GkSummary, Moments, P2Quantile, ReservoirL, SplitMix64, WeightedReservoir,
};

fn main() {
    if let Err(e) = run() {
        eprintln!("erro: {e}");
        std::process::exit(1);
    }
}

fn run() -> Result<(), stream_engine::stats::StatsError> {
    let mut rng = SplitMix64::new(2024);
    let n = 100_000;
    let dados: Vec<f64> = (0..n)
        .map(|_| -(1.0 - rng.next_f64()).ln() * 10.0)
        .collect();

    let mut m = Moments::new();
    let mut p2 = P2Quantile::new(0.99)?;
    let mut gk = GkSummary::new(0.005)?;
    let mut cov = CovTracker::new(2)?;
    let mut amostra = ReservoirL::new(5, 7)?;
    let mut pond = WeightedReservoir::new(3, 11)?;
    let mut dgim = Dgim::with_error(5_000, 0.05)?;
    for (i, &x) in dados.iter().enumerate() {
        m.push(x)?;
        p2.push(x)?;
        gk.insert(x)?;
        cov.push(&[x, 2.0 * x + rng.next_f64()])?;
        amostra.push(i)?;
        pond.push(i, 1.0 + x)?;
        dgim.push(x > 30.0)?;
    }

    println!("== stats: {n} observações (exponencial, média teórica 10) ==");
    println!(
        "momentos: média={:.3} desvio={:.3} assimetria={:.3} curtose_exc={:.3}",
        m.mean()?,
        m.std_dev()?,
        m.skewness()?,
        m.excess_kurtosis()?
    );
    println!(
        "p99: P2={:.3} GK={:.3} (teórico {:.3})",
        p2.estimate()?,
        gk.quantile(0.99)?,
        10.0 * 100f64.ln()
    );
    println!(
        "GK: {} tuplas (limite {}), erro de posto <= {:.0}",
        gk.len(),
        gk.size_bound(),
        gk.rank_error_bound()
    );
    println!("correlação(x, 2x+u) = {:.4}", cov.correlation(0, 1)?);
    println!("reservatório L (k=5): {:?}", amostra.items());
    println!("reservatório ponderado (k=3): {:?}", pond.items());
    let (lo, hi) = dgim.bounds();
    println!(
        "DGIM: ~{} valores > 30 nos últimos 5000 (garantido em [{lo}, {hi}], {} baldes)",
        dgim.estimate(),
        dgim.bucket_count()
    );
    Ok(())
}
