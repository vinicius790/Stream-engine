//! Estimador de quantil P² (Jain & Chlamtac, 1985) em memória constante.
//!
//! Mantém apenas 5 marcadores (mínimo, `p/2`, `p`, `(1+p)/2` e máximo) cujas alturas são
//! ajustadas por interpolação parabólica (com recuo para linear) a cada observação:
//! `O(1)` de tempo e de memória, sem guardar os dados.
//!
//! Precisão: o P² **não** tem garantia determinística de erro. Empiricamente, em dados
//! i.i.d. (uniforme, exponencial) com dezenas de milhares de amostras o erro de posto
//! fica abaixo de 1 %; em sequências monotônicas lineares a estimativa é praticamente
//! exata. Para um limite garantido use [`crate::stats::GkSummary`]. Com menos de 5
//! observações o resultado é o quantil exato (interpolação linear).
//!
//! ```text
//! let mut q = P2Quantile::new(0.99)?;
//! for x in latencias { q.push(x)?; }
//! let p99 = q.estimate()?;
//! ```

use super::error::{ensure_finite, Result, StatsError};

/// Estimador de um quantil `p` pelo algoritmo P².
#[derive(Debug, Clone, PartialEq)]
pub struct P2Quantile {
    p: f64,
    count: u64,
    q: [f64; 5],
    pos: [i64; 5],
    desired: [f64; 5],
    inc: [f64; 5],
}

impl P2Quantile {
    /// Cria o estimador para o quantil `p`, com `0 < p < 1`.
    pub fn new(p: f64) -> Result<Self> {
        if !p.is_finite() || p <= 0.0 || p >= 1.0 {
            return Err(StatsError::InvalidConfig(format!(
                "quantil {p} fora do intervalo aberto (0, 1)"
            )));
        }
        Ok(Self {
            p,
            count: 0,
            q: [0.0; 5],
            pos: [1, 2, 3, 4, 5],
            desired: [1.0, 1.0 + 2.0 * p, 1.0 + 4.0 * p, 3.0 + 2.0 * p, 5.0],
            inc: [0.0, p / 2.0, p, (1.0 + p) / 2.0, 1.0],
        })
    }

    /// Quantil acompanhado.
    pub fn quantile(&self) -> f64 {
        self.p
    }

    /// Quantidade de observações incorporadas.
    pub fn count(&self) -> u64 {
        self.count
    }

    /// Incorpora uma observação. `NaN`/infinito são rejeitados sem alterar o estado.
    pub fn push(&mut self, x: f64) -> Result<()> {
        ensure_finite(x)?;
        let count = self.count.checked_add(1).ok_or(StatsError::Overflow)?;
        if self.count < 5 {
            self.q[self.count as usize] = x;
            self.count = count;
            if count == 5 {
                self.q.sort_by(|a, b| a.total_cmp(b));
            }
            return Ok(());
        }
        self.count = count;
        let q = &mut self.q;
        let k = if x < q[0] {
            q[0] = x;
            0
        } else if x < q[1] {
            0
        } else if x < q[2] {
            1
        } else if x < q[3] {
            2
        } else if x <= q[4] {
            3
        } else {
            q[4] = x;
            3
        };
        for p in &mut self.pos[k + 1..] {
            *p += 1;
        }
        for (d, inc) in self.desired.iter_mut().zip(self.inc) {
            *d += inc;
        }
        for i in 1..4 {
            self.adjust(i);
        }
        Ok(())
    }

    /// Ajusta o marcador interno `i` (1..=3) se ele estiver longe da posição desejada.
    fn adjust(&mut self, i: usize) {
        let d = self.desired[i] - self.pos[i] as f64;
        let up = d >= 1.0 && self.pos[i + 1] - self.pos[i] > 1;
        let down = d <= -1.0 && self.pos[i - 1] - self.pos[i] < -1;
        if !(up || down) {
            return;
        }
        let s: i64 = if up { 1 } else { -1 };
        let sf = s as f64;
        let (n0, n1, n2) = (
            self.pos[i - 1] as f64,
            self.pos[i] as f64,
            self.pos[i + 1] as f64,
        );
        let (q0, q1, q2) = (self.q[i - 1], self.q[i], self.q[i + 1]);
        let parabolica = q1
            + sf / (n2 - n0)
                * ((n1 - n0 + sf) * (q2 - q1) / (n2 - n1) + (n2 - n1 - sf) * (q1 - q0) / (n1 - n0));
        let novo = if q0 < parabolica && parabolica < q2 {
            parabolica
        } else {
            let (qj, nj) = if up { (q2, n2) } else { (q0, n0) };
            q1 + sf * (qj - q1) / (nj - n1)
        };
        // Diferenças enormes podem estourar o f64 na interpolação: mantém a altura anterior.
        if novo.is_finite() {
            self.q[i] = novo;
        }
        self.pos[i] += s;
    }

    /// Estimativa corrente do quantil.
    ///
    /// # Erros
    /// [`StatsError::InsufficientData`] se nada foi observado.
    pub fn estimate(&self) -> Result<f64> {
        if self.count == 0 {
            return Err(StatsError::InsufficientData { needed: 1, have: 0 });
        }
        if self.count >= 5 {
            return Ok(self.q[2]);
        }
        let m = self.count as usize;
        let mut v = self.q;
        let s = &mut v[..m];
        s.sort_by(|a, b| a.total_cmp(b));
        let h = self.p * (m - 1) as f64;
        let lo = h.floor() as usize;
        let hi = (lo + 1).min(m - 1);
        let frac = h - lo as f64;
        Ok(s[lo] * (1.0 - frac) + s[hi] * frac)
    }

    /// Mínimo e máximo observados (só disponíveis após 5 observações; antes disso, `None`).
    pub fn extremes(&self) -> Option<(f64, f64)> {
        (self.count >= 5).then(|| (self.q[0], self.q[4]))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stats::rng::SplitMix64;

    fn erro_de_posto(dados: &[f64], p: f64, est: f64) -> f64 {
        let mut s = dados.to_vec();
        s.sort_by(|a, b| a.total_cmp(b));
        let abaixo = s.partition_point(|&x| x < est);
        (abaixo as f64 / s.len() as f64 - p).abs()
    }

    #[test]
    fn configuracao_invalida() {
        for p in [0.0, 1.0, -0.1, 1.5, f64::NAN, f64::INFINITY] {
            assert!(matches!(
                P2Quantile::new(p),
                Err(StatsError::InvalidConfig(_))
            ));
        }
        assert!(P2Quantile::new(0.5).is_ok());
    }

    #[test]
    fn vazio_e_poucas_observacoes_sao_exatos() {
        let mut q = P2Quantile::new(0.5).unwrap();
        assert!(matches!(
            q.estimate(),
            Err(StatsError::InsufficientData { .. })
        ));
        assert_eq!(q.extremes(), None);
        q.push(10.0).unwrap();
        assert_eq!(q.estimate().unwrap(), 10.0);
        q.push(20.0).unwrap();
        assert_eq!(q.estimate().unwrap(), 15.0);
        q.push(0.0).unwrap();
        assert_eq!(q.estimate().unwrap(), 10.0);
        q.push(30.0).unwrap();
        assert_eq!(q.estimate().unwrap(), 15.0);
        assert_eq!(q.count(), 4);
    }

    #[test]
    fn rejeita_nao_finitos_sem_alterar_estado() {
        let mut q = P2Quantile::new(0.9).unwrap();
        for i in 0..20 {
            q.push(i as f64).unwrap();
        }
        let antes = q.clone();
        for ruim in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert_eq!(q.push(ruim), Err(StatsError::NonFinite));
            assert_eq!(q, antes);
        }
    }

    #[test]
    fn sequencias_lineares_sao_praticamente_exatas() {
        for p in [0.1, 0.5, 0.9, 0.99] {
            let mut asc = P2Quantile::new(p).unwrap();
            let mut desc = P2Quantile::new(p).unwrap();
            for i in 1..=10_000 {
                asc.push(i as f64).unwrap();
                desc.push((10_001 - i) as f64).unwrap();
            }
            let alvo = p * 10_000.0;
            assert!((asc.estimate().unwrap() - alvo).abs() <= 2.0, "asc p={p}");
            assert!((desc.estimate().unwrap() - alvo).abs() <= 2.0, "desc p={p}");
            assert_eq!(asc.extremes(), Some((1.0, 10_000.0)));
        }
    }

    #[test]
    fn serie_constante() {
        let mut q = P2Quantile::new(0.75).unwrap();
        for _ in 0..1_000 {
            q.push(7.25).unwrap();
        }
        assert_eq!(q.estimate().unwrap(), 7.25);
    }

    #[test]
    fn erro_de_posto_pequeno_em_dados_iid() {
        let mut r = SplitMix64::new(11);
        let unif: Vec<f64> = (0..50_000).map(|_| r.next_f64()).collect();
        let expo: Vec<f64> = unif.iter().map(|u| -(1.0 - u).ln()).collect();
        for dados in [&unif, &expo] {
            for p in [0.01, 0.1, 0.5, 0.9, 0.99] {
                let mut q = P2Quantile::new(p).unwrap();
                for &x in dados.iter() {
                    q.push(x).unwrap();
                }
                let e = erro_de_posto(dados, p, q.estimate().unwrap());
                assert!(e < 0.01, "p={p} erro de posto {e}");
            }
        }
    }

    #[test]
    fn valores_extremos_nao_geram_nao_finitos() {
        let mut q = P2Quantile::new(0.5).unwrap();
        for i in 0..200 {
            let x = if i % 2 == 0 { 1.0e308 } else { -1.0e308 };
            q.push(x).unwrap();
        }
        assert!(q.estimate().unwrap().is_finite());
    }
}
