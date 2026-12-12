//! Testes de integração do módulo `stats`: confrontam os estimadores em streaming com
//! cálculos exatos sobre dados determinísticos, dentro dos limites documentados.

use stream_engine::stats::{
    CovTracker, Dgim, GkSummary, Moments, P2Quantile, ReservoirL, ReservoirR, SplitMix64,
    StatsError, WeightedReservoir,
};

fn uniformes(n: usize, seed: u64) -> Vec<f64> {
    let mut r = SplitMix64::new(seed);
    (0..n).map(|_| r.next_f64()).collect()
}

fn ordenado(v: &[f64]) -> Vec<f64> {
    let mut s = v.to_vec();
    s.sort_by(|a, b| a.total_cmp(b));
    s
}

fn rel(a: f64, b: f64) -> f64 {
    (a - b).abs() / (1.0 + b.abs())
}

#[test]
fn momentos_em_particoes_batem_com_dois_passos() {
    let xs: Vec<f64> = uniformes(10_000, 1)
        .iter()
        .map(|u| -(1.0 - u).ln() * 2.0 + 5.0)
        .collect();
    let n = xs.len() as f64;
    let media = xs.iter().sum::<f64>() / n;
    let c = |k: i32| xs.iter().map(|x| (x - media).powi(k)).sum::<f64>() / n;
    let (var, skew, kurt) = (c(2), c(3) / c(2).powf(1.5), c(4) / (c(2) * c(2)) - 3.0);

    let mut total = Moments::new();
    for bloco in xs.chunks(777) {
        total.merge(&Moments::from_slice(bloco).unwrap()).unwrap();
    }
    assert_eq!(total.count(), 10_000);
    assert!(rel(total.mean().unwrap(), media) < 1e-11);
    assert!(rel(total.variance_population().unwrap(), var) < 1e-10);
    assert!(rel(total.skewness().unwrap(), skew) < 1e-8);
    assert!(rel(total.excess_kurtosis().unwrap(), kurt) < 1e-8);
}

#[test]
fn entradas_nao_finitas_sao_rejeitadas_em_todos_os_estimadores() {
    let ruins = [f64::NAN, f64::INFINITY, f64::NEG_INFINITY];
    let mut m = Moments::new();
    let mut p2 = P2Quantile::new(0.5).unwrap();
    let mut gk = GkSummary::new(0.01).unwrap();
    let mut cov = CovTracker::new(2).unwrap();
    for x in ruins {
        assert_eq!(m.push(x), Err(StatsError::NonFinite));
        assert_eq!(p2.push(x), Err(StatsError::NonFinite));
        assert_eq!(gk.insert(x), Err(StatsError::NonFinite));
        assert_eq!(cov.push(&[1.0, x]), Err(StatsError::NonFinite));
        let mut w = WeightedReservoir::new(2, 1).unwrap();
        assert_eq!(w.push(0u8, x), Err(StatsError::InvalidWeight));
    }
    assert_eq!(
        (m.count(), p2.count(), gk.count(), cov.count()),
        (0, 0, 0, 0)
    );
}

#[test]
fn p2_tem_erro_de_posto_abaixo_de_1_por_cento() {
    let u = uniformes(40_000, 2);
    let e: Vec<f64> = u.iter().map(|x| -(1.0 - x).ln()).collect();
    for dados in [&u, &e] {
        let s = ordenado(dados);
        for p in [0.05, 0.5, 0.95, 0.99] {
            let mut q = P2Quantile::new(p).unwrap();
            dados.iter().for_each(|&x| q.push(x).unwrap());
            let est = q.estimate().unwrap();
            let posto = s.partition_point(|&x| x < est) as f64 / s.len() as f64;
            assert!((posto - p).abs() < 0.01, "p={p} posto={posto}");
        }
    }
}

#[test]
fn gk_respeita_epsilon_n_e_limite_de_tamanho() {
    let dados = uniformes(30_000, 3);
    let s = ordenado(&dados);
    for eps in [0.05, 0.01, 0.002] {
        let mut gk = GkSummary::new(eps).unwrap();
        dados.iter().for_each(|&x| gk.insert(x).unwrap());
        assert!(gk.len() <= gk.size_bound() && gk.len() < dados.len() / 5);
        for k in 0..=200 {
            let phi = f64::from(k) / 200.0;
            let v = gk.quantile(phi).unwrap();
            let posto = s.partition_point(|&x| x < v) + 1;
            let alvo = ((phi * s.len() as f64).ceil() as usize).clamp(1, s.len());
            assert!(
                posto.abs_diff(alvo) as f64 <= gk.rank_error_bound() + 1e-6,
                "eps={eps} phi={phi}"
            );
        }
    }
}

#[test]
fn reservatorios_sao_uniformes_deterministicos_e_limitados() {
    let (n, k, tentativas) = (60usize, 6usize, 3_000u64);
    let mut cr = vec![0u32; n];
    let mut cl = vec![0u32; n];
    for seed in 0..tentativas {
        let mut r = ReservoirR::new(k, seed).unwrap();
        let mut l = ReservoirL::new(k, seed).unwrap();
        for i in 0..n {
            r.push(i).unwrap();
            l.push(i).unwrap();
        }
        assert_eq!((r.items().len(), l.items().len()), (k, k));
        r.items().iter().for_each(|&i| cr[i] += 1);
        l.items().iter().for_each(|&i| cl[i] += 1);
    }
    for c in cr.iter().chain(&cl) {
        let f = f64::from(*c) / tentativas as f64;
        assert!((f - 0.1).abs() < 0.04, "frequência {f}");
    }
    let mut a = ReservoirL::new(k, 9).unwrap();
    let mut b = ReservoirL::new(k, 9).unwrap();
    for i in 0..10_000u32 {
        a.push(i).unwrap();
        b.push(i).unwrap();
    }
    assert_eq!(a.items(), b.items());
    assert!(ReservoirR::<u8>::new(0, 0).is_err());
}

#[test]
fn reservatorio_ponderado_favorece_pesos_altos() {
    let pesos = [1.0, 3.0, 6.0];
    let tentativas = 5_000u64;
    let mut cont = [0u32; 3];
    for seed in 0..tentativas {
        let mut w = WeightedReservoir::new(1, seed).unwrap();
        pesos
            .iter()
            .enumerate()
            .for_each(|(i, &p)| w.push(i, p).unwrap());
        cont[w.into_items()[0]] += 1;
    }
    for (c, p) in cont.iter().zip(pesos) {
        assert!((f64::from(*c) / tentativas as f64 - p / 10.0).abs() < 0.04);
    }
}

#[test]
fn dgim_contem_dentro_do_limite_de_erro() {
    let mut r = SplitMix64::new(4);
    let fluxo: Vec<bool> = (0..20_000).map(|_| r.next_f64() < 0.4).collect();
    for eps in [0.5, 0.1, 0.02] {
        let janela = 700usize;
        let mut d = Dgim::with_error(janela as u64, eps).unwrap();
        let mut ps = vec![0u64];
        for (t, &b) in fluxo.iter().enumerate() {
            d.push(b).unwrap();
            ps.push(ps[t] + u64::from(b));
            let exato = ps[t + 1] - ps[(t + 1).saturating_sub(janela)];
            let (lo, hi) = d.bounds();
            assert!(lo <= exato && exato <= hi);
            let err = d.estimate().abs_diff(exato) as f64;
            assert!(err <= eps * exato as f64 + 1e-9, "eps={eps} t={t}");
            assert!(d.bucket_count() <= d.max_buckets());
        }
    }
}

#[test]
fn covariancia_online_bate_com_exata_e_funde() {
    let mut r = SplitMix64::new(6);
    let dados: Vec<[f64; 3]> = (0..5_000)
        .map(|_| {
            let (a, b) = (r.next_f64(), r.next_f64());
            [a, 3.0 * a + 0.2 * b, -a + b]
        })
        .collect();
    let n = dados.len() as f64;
    let m = |i: usize| dados.iter().map(|v| v[i]).sum::<f64>() / n;
    let cov = |i: usize, j: usize| {
        let (mi, mj) = (m(i), m(j));
        dados.iter().map(|v| (v[i] - mi) * (v[j] - mj)).sum::<f64>() / (n - 1.0)
    };
    let mut seq = CovTracker::new(3).unwrap();
    let mut total = CovTracker::new(3).unwrap();
    for bloco in dados.chunks(999) {
        let mut parte = CovTracker::new(3).unwrap();
        for v in bloco {
            seq.push(v).unwrap();
            parte.push(v).unwrap();
        }
        total.merge(&parte).unwrap();
    }
    for i in 0..3 {
        for j in 0..3 {
            let esperado = cov(i, j);
            assert!(rel(seq.covariance(i, j).unwrap(), esperado) < 1e-10);
            assert!(rel(total.covariance(i, j).unwrap(), esperado) < 1e-10);
        }
    }
    let corr = cov(0, 1) / (cov(0, 0) * cov(1, 1)).sqrt();
    assert!(rel(total.correlation(0, 1).unwrap(), corr) < 1e-10);
    assert!(total.correlation(0, 1).unwrap() > 0.9);
}
