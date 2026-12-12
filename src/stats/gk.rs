//! Quantis ε-aproximados de Greenwald & Khanna (2001) com resumo limitado.
//!
//! O resumo guarda tuplas `(v, g, Δ)` ordenadas por `v`, onde `rmin(vᵢ) = Σⱼ≤ᵢ gⱼ` e
//! `rmax(vᵢ) = rmin(vᵢ) + Δᵢ` limitam o posto de `vᵢ`. O invariante `gᵢ + Δᵢ ≤ ⌊2εn⌋`
//! (e `rmin`/`rmax` sempre corretos) garante que
//! [`GkSummary::quantile`] devolva um valor cujo posto exato difere de `⌈φ·n⌉` em no
//! máximo `ε·n`, para qualquer sequência de entrada e qualquer `φ ∈ [0, 1]`.
//!
//! Memória: a compressão por bandas do artigo roda a cada `⌊1/(2ε)⌋` inserções e mantém o
//! resumo em `O((1/ε)·log(ε·n))` tuplas; [`GkSummary::size_bound`] devolve o limite
//! teórico `⌈(11/(2ε))·max(1, log₂(2εn))⌉` mais a folga entre compressões. Em dados reais
//! o tamanho observado é de pequenas frações desse limite. `ε` mínimo aceito: [`MIN_EPSILON`].
//!
//! ```text
//! let mut gk = GkSummary::new(0.01)?;
//! for x in dados { gk.insert(x)?; }
//! let mediana = gk.quantile(0.5)?; // posto exato em [0.49·n, 0.51·n]
//! ```

use super::error::{ensure_finite, Result, StatsError};

/// Menor `ε` aceito (limita o tamanho máximo do resumo).
pub const MIN_EPSILON: f64 = 1e-4;

#[derive(Debug, Clone, Copy, PartialEq)]
struct Tuple {
    v: f64,
    g: u64,
    delta: u64,
}

/// Resumo de Greenwald-Khanna para quantis com erro de posto `ε·n`.
#[derive(Debug, Clone, PartialEq)]
pub struct GkSummary {
    eps: f64,
    n: u64,
    tuples: Vec<Tuple>,
    compress_every: u64,
    since_compress: u64,
}

/// Banda de `delta` para o limite `p = ⌊2εn⌋`: menor `α` com `delta > p − 2^α − (p mod 2^α)`
/// (banda 0 ⇔ `delta == p`; bandas maiores = tuplas mais antigas).
fn band(delta: u64, p: u64) -> u32 {
    let (p, d) = (i128::from(p), i128::from(delta));
    for alpha in 0..64u32 {
        let pw = 1i128 << alpha;
        if d > p - pw - p % pw {
            return alpha;
        }
    }
    64
}

impl GkSummary {
    /// Cria um resumo com erro relativo de posto `epsilon`, `MIN_EPSILON ≤ ε < 1`.
    pub fn new(epsilon: f64) -> Result<Self> {
        if !epsilon.is_finite() || !(MIN_EPSILON..1.0).contains(&epsilon) {
            return Err(StatsError::InvalidConfig(format!(
                "epsilon {epsilon} fora de [{MIN_EPSILON}, 1)"
            )));
        }
        Ok(Self {
            eps: epsilon,
            n: 0,
            tuples: Vec::new(),
            compress_every: ((1.0 / (2.0 * epsilon)).floor() as u64).max(1),
            since_compress: 0,
        })
    }

    /// Erro relativo de posto configurado.
    pub fn epsilon(&self) -> f64 {
        self.eps
    }

    /// Quantidade de valores inseridos.
    pub fn count(&self) -> u64 {
        self.n
    }

    /// Quantidade de tuplas atualmente guardadas.
    pub fn len(&self) -> usize {
        self.tuples.len()
    }

    /// Indica se nada foi inserido.
    pub fn is_empty(&self) -> bool {
        self.tuples.is_empty()
    }

    /// Erro máximo de posto garantido para as consultas atuais (`ε·n`).
    pub fn rank_error_bound(&self) -> f64 {
        self.eps * self.n as f64
    }

    /// Limite teórico de tuplas (artigo) mais a folga entre compressões.
    pub fn size_bound(&self) -> usize {
        let log = (2.0 * self.eps * self.n as f64).log2().max(1.0);
        ((11.0 / (2.0 * self.eps)) * log).ceil() as usize + self.compress_every as usize
    }

    /// `⌊2εn⌋`, com leve viés para baixo contra arredondamento (nunca viola o invariante).
    fn threshold(&self) -> u64 {
        (2.0 * self.eps * self.n as f64 * (1.0 - 4.0 * f64::EPSILON)).floor() as u64
    }

    /// Insere um valor. `NaN`/infinito são rejeitados sem alterar o resumo.
    pub fn insert(&mut self, v: f64) -> Result<()> {
        ensure_finite(v)?;
        let n = self.n.checked_add(1).ok_or(StatsError::Overflow)?;
        let idx = self.tuples.partition_point(|t| t.v <= v);
        let delta = match self.tuples.get(idx) {
            Some(succ) if idx > 0 => (succ.g + succ.delta).saturating_sub(1),
            _ => 0,
        };
        self.tuples.insert(idx, Tuple { v, g: 1, delta });
        self.n = n;
        self.since_compress += 1;
        if self.since_compress >= self.compress_every {
            self.compress();
            self.since_compress = 0;
        }
        Ok(())
    }

    /// Compressão por bandas: remove a tupla `i` e seus descendentes (vizinhos à esquerda de
    /// banda menor), somando seus `g` à tupla `i+1`, quando o invariante é mantido.
    fn compress(&mut self) {
        let s = self.tuples.len();
        let p = self.threshold();
        if s < 3 || p == 0 {
            return;
        }
        let bands: Vec<u32> = self.tuples.iter().map(|t| band(t.delta, p)).collect();
        let mut right = self.tuples[s - 1];
        let mut right_band = bands[s - 1];
        let mut out_rev: Vec<Tuple> = Vec::with_capacity(s);
        let mut i = s - 2;
        while i >= 1 {
            let bi = bands[i];
            let mut gstar = self.tuples[i].g;
            let mut j = i - 1;
            while j >= 1 && bands[j] < bi {
                gstar = gstar.saturating_add(self.tuples[j].g);
                j -= 1;
            }
            if bi <= right_band && gstar.saturating_add(right.g).saturating_add(right.delta) <= p {
                right.g = right.g.saturating_add(gstar);
                i = j;
            } else {
                out_rev.push(right);
                right = self.tuples[i];
                right_band = bands[i];
                i -= 1;
            }
        }
        out_rev.push(right);
        out_rev.push(self.tuples[0]);
        out_rev.reverse();
        self.tuples = out_rev;
    }

    /// Valor cujo posto exato está em `⌈φ·n⌉ ± ε·n` (`φ ∈ [0, 1]`).
    ///
    /// # Erros
    /// [`StatsError::InvalidConfig`] se `φ` não estiver em `[0, 1]` (inclui `NaN`);
    /// [`StatsError::InsufficientData`] se o resumo estiver vazio.
    pub fn quantile(&self, phi: f64) -> Result<f64> {
        if !(0.0..=1.0).contains(&phi) {
            return Err(StatsError::InvalidConfig(format!("φ {phi} fora de [0, 1]")));
        }
        if self.n == 0 {
            return Err(StatsError::InsufficientData { needed: 1, have: 0 });
        }
        let r = ((phi * self.n as f64).ceil() as u64).clamp(1, self.n);
        let limit = r as f64 + self.eps * self.n as f64;
        let mut rmin = 0u64;
        let mut prev = self.tuples[0].v;
        for t in &self.tuples {
            rmin = rmin.saturating_add(t.g);
            if rmin.saturating_add(t.delta) as f64 > limit {
                return Ok(prev);
            }
            prev = t.v;
        }
        Ok(prev)
    }

    /// Menor valor inserido.
    pub fn min(&self) -> Result<f64> {
        self.tuples
            .first()
            .map(|t| t.v)
            .ok_or(StatsError::InsufficientData { needed: 1, have: 0 })
    }

    /// Maior valor inserido.
    pub fn max(&self) -> Result<f64> {
        self.tuples
            .last()
            .map(|t| t.v)
            .ok_or(StatsError::InsufficientData { needed: 1, have: 0 })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stats::rng::SplitMix64;

    fn aleatorios(n: usize, seed: u64) -> Vec<f64> {
        let mut r = SplitMix64::new(seed);
        (0..n).map(|_| r.next_f64()).collect()
    }

    /// Verifica a garantia ε·n contra o posto exato (valores distintos).
    fn confere(gk: &GkSummary, dados: &[f64]) {
        let mut s = dados.to_vec();
        s.sort_by(|a, b| a.total_cmp(b));
        let n = s.len();
        for k in 0..=100 {
            let phi = k as f64 / 100.0;
            let v = gk.quantile(phi).unwrap();
            let rank = s.partition_point(|&x| x < v) + 1;
            let alvo = ((phi * n as f64).ceil() as usize).clamp(1, n);
            let err = rank.abs_diff(alvo) as f64;
            assert!(err <= gk.rank_error_bound() + 1e-6, "φ={phi} erro {err}");
        }
    }

    fn invariantes(gk: &GkSummary) {
        let soma: u64 = gk.tuples.iter().map(|t| t.g).sum();
        assert_eq!(soma, gk.n, "Σg deve ser n");
        let p = gk.threshold().max(1);
        assert!(gk.tuples.iter().all(|t| t.g + t.delta <= p));
        assert!(gk.tuples.windows(2).all(|w| w[0].v <= w[1].v));
        assert!(gk.len() <= gk.size_bound());
    }

    #[test]
    fn configuracao_invalida() {
        for e in [0.0, -0.1, 1.0, 2.0, 1e-5, f64::NAN, f64::INFINITY] {
            assert!(
                matches!(GkSummary::new(e), Err(StatsError::InvalidConfig(_))),
                "{e}"
            );
        }
        assert!(GkSummary::new(MIN_EPSILON).is_ok());
    }

    #[test]
    fn bandas_conforme_o_artigo() {
        // p = 10: banda 0 = {10}, 1 = {9}, 2 = 5..=8, 3 = 1..=4, 4 = {0}.
        let esperado = [(10, 0), (9, 1), (8, 2), (5, 2), (4, 3), (1, 3), (0, 4)];
        for (delta, banda) in esperado {
            assert_eq!(band(delta, 10), banda, "delta {delta}");
        }
        assert_eq!(band(0, 0), 0);
    }

    #[test]
    fn vazio_e_entradas_invalidas() {
        let mut gk = GkSummary::new(0.05).unwrap();
        assert!(gk.is_empty());
        assert!(matches!(
            gk.quantile(0.5),
            Err(StatsError::InsufficientData { .. })
        ));
        assert!(gk.min().is_err() && gk.max().is_err());
        for ruim in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert_eq!(gk.insert(ruim), Err(StatsError::NonFinite));
        }
        assert_eq!((gk.count(), gk.len()), (0, 0));
        gk.insert(1.0).unwrap();
        for phi in [-0.1, 1.1, f64::NAN] {
            assert!(matches!(
                gk.quantile(phi),
                Err(StatsError::InvalidConfig(_))
            ));
        }
        assert_eq!(gk.quantile(0.0).unwrap(), 1.0);
        assert_eq!(gk.quantile(1.0).unwrap(), 1.0);
    }

    #[test]
    fn poucos_dados_sao_exatos() {
        let mut gk = GkSummary::new(0.01).unwrap();
        for x in [5.0, 1.0, 4.0, 2.0, 3.0] {
            gk.insert(x).unwrap();
        }
        assert_eq!(gk.len(), 5);
        assert_eq!(gk.quantile(0.0).unwrap(), 1.0);
        assert_eq!(gk.quantile(0.5).unwrap(), 3.0);
        assert_eq!(gk.quantile(1.0).unwrap(), 5.0);
        assert_eq!((gk.min().unwrap(), gk.max().unwrap()), (1.0, 5.0));
    }

    #[test]
    fn garantia_de_erro_de_posto_em_varias_ordens() {
        let base = aleatorios(20_000, 7);
        let mut asc = base.clone();
        asc.sort_by(|a, b| a.total_cmp(b));
        let mut desc = asc.clone();
        desc.reverse();
        for eps in [0.05, 0.01, 0.002] {
            for dados in [&base, &asc, &desc] {
                let mut gk = GkSummary::new(eps).unwrap();
                for (i, &x) in dados.iter().enumerate() {
                    gk.insert(x).unwrap();
                    if i % 1_499 == 0 {
                        invariantes(&gk);
                    }
                }
                invariantes(&gk);
                confere(&gk, dados);
            }
        }
    }

    #[test]
    fn resumo_fica_muito_menor_que_os_dados() {
        let mut gk = GkSummary::new(0.01).unwrap();
        for x in aleatorios(50_000, 3) {
            gk.insert(x).unwrap();
        }
        assert!(gk.len() <= gk.size_bound());
        assert!(gk.len() < 1_000, "tuplas: {}", gk.len());
    }

    #[test]
    fn valores_repetidos() {
        let mut gk = GkSummary::new(0.01).unwrap();
        let mut dados = Vec::new();
        for i in 0..10_000u32 {
            let x = f64::from(i % 10);
            dados.push(x);
            gk.insert(x).unwrap();
        }
        dados.sort_by(|a, b| a.total_cmp(b));
        let n = dados.len();
        for k in 0..=20 {
            let phi = k as f64 / 20.0;
            let v = gk.quantile(phi).unwrap();
            // Com repetições, o intervalo de postos de `v` deve tocar [r − εn, r + εn].
            let (lo, hi) = (
                dados.partition_point(|&x| x < v) + 1,
                dados.partition_point(|&x| x <= v),
            );
            let r = ((phi * n as f64).ceil() as usize).clamp(1, n) as f64;
            let eb = gk.rank_error_bound() + 1e-6;
            assert!(lo as f64 <= r + eb && hi as f64 >= r - eb, "φ={phi}");
        }
        assert!(gk.len() <= gk.size_bound());
    }
}
