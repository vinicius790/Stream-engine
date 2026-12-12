//! Histograma exponencial DGIM (Datar-Gionis-Indyk-Motwani) para contar 1s em janela deslizante.
//!
//! Conta quantos dos últimos `N` bits são 1 usando `O(k·log N)` baldes em vez de `N` bits.
//! Cada balde guarda o instante do seu 1 mais recente e representa uma potência de dois
//! de 1s; há no máximo `k` baldes por tamanho (quando surge o `(k+1)`-ésimo, os dois mais
//! antigos fundem-se em um balde de tamanho dobrado). O tempo é lógico: cada [`Dgim::push`]
//! avança um instante (nenhum relógio de parede é lido) e [`Dgim::advance`] injeta zeros.
//!
//! Garantia (`k ≥ 2`): só o balde mais antigo pode estar parcialmente fora da janela;
//! se `T` é a soma dos baldes mais novos e `S` o tamanho do mais antigo, o valor exato
//! está em `[T + 1, T + S]` ([`Dgim::bounds`]) e a estimativa `T + ⌈S/2⌉` tem erro
//! absoluto `≤ S/2` e erro relativo `≤ 1/k` ([`Dgim::relative_error_bound`]); com contagem
//! exata zero a estimativa é exatamente zero. `k = 2` é o DGIM clássico (erro ≤ 50 %).
//!
//! ```text
//! let mut d = Dgim::with_error(10_000, 0.05)?; // erro relativo <= 5 %
//! for bit in fluxo { d.push(bit)?; }
//! let (lo, hi) = d.bounds(); // o valor exato está em [lo, hi]
//! ```

use std::collections::VecDeque;

use super::error::{Result, StatsError};

/// Maior número de baldes por tamanho aceito (limita memória e erro mínimo `1/1024`).
pub const MAX_BUCKETS_PER_SIZE: usize = 1024;

/// Níveis máximos (tamanhos de balde `2^0 ..= 2^62`).
const MAX_LEVELS: usize = 63;

/// Contador DGIM de 1s na janela dos últimos `window` bits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Dgim {
    window: u64,
    k: usize,
    now: u64,
    /// `levels[j]` guarda os instantes dos baldes de tamanho `2^j`, do mais antigo ao mais novo.
    levels: Vec<VecDeque<u64>>,
}

impl Dgim {
    /// Cria um contador para a janela `window ≥ 1` com até `max_per_size` baldes por tamanho
    /// (`2 ≤ max_per_size ≤ MAX_BUCKETS_PER_SIZE`); o erro relativo fica `≤ 1/max_per_size`.
    pub fn new(window: u64, max_per_size: usize) -> Result<Self> {
        if window == 0 {
            return Err(StatsError::InvalidConfig("janela deve ser >= 1".into()));
        }
        if !(2..=MAX_BUCKETS_PER_SIZE).contains(&max_per_size) {
            return Err(StatsError::InvalidConfig(format!(
                "baldes por tamanho {max_per_size} fora de [2, {MAX_BUCKETS_PER_SIZE}]"
            )));
        }
        Ok(Self {
            window,
            k: max_per_size,
            now: 0,
            levels: vec![VecDeque::new()],
        })
    }

    /// Cria um contador com erro relativo `≤ epsilon` (`1/1024 ≤ ε ≤ 1`).
    pub fn with_error(window: u64, epsilon: f64) -> Result<Self> {
        if !epsilon.is_finite() || epsilon < 1.0 / MAX_BUCKETS_PER_SIZE as f64 || epsilon > 1.0 {
            return Err(StatsError::InvalidConfig(format!(
                "epsilon {epsilon} fora de [1/{MAX_BUCKETS_PER_SIZE}, 1]"
            )));
        }
        Self::new(window, ((1.0 / epsilon).ceil() as usize).max(2))
    }

    /// Tamanho da janela.
    pub fn window(&self) -> u64 {
        self.window
    }

    /// Instante lógico atual (quantidade de bits já processados, incluindo zeros injetados).
    pub fn now(&self) -> u64 {
        self.now
    }

    /// Limite de erro relativo garantido, `1/k`.
    pub fn relative_error_bound(&self) -> f64 {
        1.0 / self.k as f64
    }

    /// Quantidade de baldes em uso.
    pub fn bucket_count(&self) -> usize {
        self.levels.iter().map(VecDeque::len).sum()
    }

    /// Limite superior rígido de baldes: `(k + 1)` por nível, até 63 níveis.
    pub fn max_buckets(&self) -> usize {
        (self.k + 1) * MAX_LEVELS
    }

    /// Processa o próximo bit do fluxo. Em [`StatsError::Overflow`] (relógio lógico saturado) o estado não muda.
    pub fn push(&mut self, bit: bool) -> Result<()> {
        self.now = self.now.checked_add(1).ok_or(StatsError::Overflow)?;
        if bit {
            if let Some(nivel0) = self.levels.first_mut() {
                nivel0.push_back(self.now);
            }
            self.cascade();
        }
        self.expire();
        Ok(())
    }

    /// Avança o relógio lógico em `ticks` bits zero (útil em fluxos esparsos).
    pub fn advance(&mut self, ticks: u64) -> Result<()> {
        self.now = self.now.checked_add(ticks).ok_or(StatsError::Overflow)?;
        self.expire();
        Ok(())
    }

    /// Funde os dois baldes mais antigos de cada nível que passou de `k` baldes.
    fn cascade(&mut self) {
        let mut j = 0;
        while j + 1 < MAX_LEVELS {
            let Some(nivel) = self.levels.get_mut(j) else {
                break;
            };
            if nivel.len() <= self.k {
                break;
            }
            let (Some(_), Some(mais_novo)) = (nivel.pop_front(), nivel.pop_front()) else {
                break;
            };
            if self.levels.len() == j + 1 {
                self.levels.push(VecDeque::new());
            }
            if let Some(acima) = self.levels.get_mut(j + 1) {
                acima.push_back(mais_novo);
            }
            j += 1;
        }
    }

    /// Descarta baldes cujo 1 mais recente saiu da janela (só o mais antigo pode expirar).
    fn expire(&mut self) {
        loop {
            while self.levels.len() > 1 && self.levels.last().is_some_and(VecDeque::is_empty) {
                self.levels.pop();
            }
            let Some(topo) = self.levels.last_mut() else {
                break;
            };
            match topo.front() {
                Some(&t) if self.now.saturating_sub(t) >= self.window => {
                    topo.pop_front();
                }
                _ => break,
            }
        }
    }

    /// Soma dos tamanhos de todos os baldes e tamanho do mais antigo (`None` sem baldes).
    fn total_and_oldest(&self) -> Option<(u64, u64)> {
        let topo = self.levels.iter().rposition(|l| !l.is_empty())?;
        let total = self.levels.iter().enumerate().fold(0u64, |acc, (j, l)| {
            acc.saturating_add((l.len() as u64).saturating_mul(1u64 << j))
        });
        Some((total, 1u64 << topo))
    }

    /// Estimativa de quantos dos últimos `window` bits são 1 (erro relativo `≤ 1/k`).
    pub fn estimate(&self) -> u64 {
        self.total_and_oldest()
            .map_or(0, |(total, s)| total.saturating_sub(s / 2))
    }

    /// Intervalo garantido `[lo, hi]` que contém a contagem exata de 1s na janela.
    pub fn bounds(&self) -> (u64, u64) {
        self.total_and_oldest().map_or((0, 0), |(total, s)| {
            (total.saturating_sub(s).saturating_add(1), total)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stats::rng::SplitMix64;

    fn bits(n: usize, densidade: f64, seed: u64) -> Vec<bool> {
        let mut r = SplitMix64::new(seed);
        (0..n).map(|_| r.next_f64() < densidade).collect()
    }

    /// Alimenta `fluxo` e confere, a cada passo, limites, erro relativo e memória.
    fn confere(janela: u64, k: usize, fluxo: &[bool]) {
        let mut d = Dgim::new(janela, k).unwrap();
        let mut prefixo = vec![0u64];
        let niveis = 64 - janela.leading_zeros() as usize + 3;
        for (t, &b) in fluxo.iter().enumerate() {
            d.push(b).unwrap();
            prefixo.push(prefixo[t] + u64::from(b));
            let exato = prefixo[t + 1] - prefixo[(t + 1).saturating_sub(janela as usize)];
            let (lo, hi) = d.bounds();
            let est = d.estimate();
            assert!(
                lo <= exato && exato <= hi || (exato == 0 && hi == 0),
                "t={t} [{lo},{hi}] exato {exato}"
            );
            assert!(
                est.abs_diff(exato) * k as u64 <= exato,
                "t={t} est {est} exato {exato}"
            );
            assert_eq!(est == 0, exato == 0);
            assert!(
                d.bucket_count() <= (k + 1) * niveis,
                "t={t} baldes {}",
                d.bucket_count()
            );
        }
    }

    #[test]
    fn configuracao_invalida() {
        assert!(Dgim::new(0, 2).is_err());
        assert!(Dgim::new(10, 1).is_err());
        assert!(Dgim::new(10, MAX_BUCKETS_PER_SIZE + 1).is_err());
        for e in [0.0, 1e-9, 1.5, -1.0, f64::NAN, f64::INFINITY] {
            assert!(
                matches!(Dgim::with_error(10, e), Err(StatsError::InvalidConfig(_))),
                "{e}"
            );
        }
        let d = Dgim::with_error(100, 0.1).unwrap();
        assert!(d.relative_error_bound() <= 0.1);
        assert_eq!(
            Dgim::with_error(100, 1.0).unwrap().relative_error_bound(),
            0.5
        );
        assert_eq!((d.window(), d.now()), (100, 0));
    }

    #[test]
    fn fluxo_vazio_e_so_zeros() {
        let mut d = Dgim::new(50, 2).unwrap();
        assert_eq!((d.estimate(), d.bounds(), d.bucket_count()), (0, (0, 0), 0));
        for _ in 0..500 {
            d.push(false).unwrap();
        }
        assert_eq!((d.estimate(), d.bucket_count(), d.now()), (0, 0, 500));
    }

    #[test]
    fn tudo_um_e_janela_unitaria() {
        confere(64, 2, &[true; 1_000]);
        let fluxo = bits(300, 0.5, 4);
        let mut d = Dgim::new(1, 2).unwrap();
        for &b in &fluxo {
            d.push(b).unwrap();
            assert_eq!(d.estimate(), u64::from(b));
        }
    }

    #[test]
    fn erro_e_limites_em_fluxos_pseudoaleatorios() {
        let fluxo = bits(30_000, 0.3, 5);
        for k in [2, 3, 5, 10] {
            confere(500, k, &fluxo);
        }
        confere(1, 2, &fluxo[..200]);
    }

    #[test]
    fn rajadas_e_periodicidade() {
        let rajada: Vec<bool> = (0..10_000).map(|i| i % 1_000 < 300).collect();
        confere(1_000, 4, &rajada);
        let periodico: Vec<bool> = (0..20_000).map(|i| i % 7 == 0).collect();
        confere(1_000, 2, &periodico);
    }

    #[test]
    fn avanco_de_zeros_expira_tudo() {
        let mut d = Dgim::new(100, 2).unwrap();
        for _ in 0..100 {
            d.push(true).unwrap();
        }
        assert!(d.estimate() >= 50);
        d.advance(99).unwrap();
        assert!(d.estimate() >= 1, "o 1 mais novo ainda está na janela");
        d.advance(1).unwrap();
        assert_eq!((d.estimate(), d.bucket_count()), (0, 0));
        assert_eq!(d.now(), 200);
    }

    #[test]
    fn limite_rigido_de_baldes() {
        let mut d = Dgim::new(1 << 20, 3).unwrap();
        for _ in 0..200_000 {
            d.push(true).unwrap();
        }
        assert!(d.bucket_count() <= d.max_buckets());
        assert!(d.bucket_count() < 100);
    }

    #[test]
    fn relogio_saturado_devolve_estouro_sem_alterar_estado() {
        let mut d = Dgim::new(10, 2).unwrap();
        d.push(true).unwrap();
        d.now = u64::MAX;
        let antes = d.clone();
        assert_eq!(d.push(true), Err(StatsError::Overflow));
        assert_eq!(d.advance(1), Err(StatsError::Overflow));
        assert_eq!(d, antes);
    }
}
