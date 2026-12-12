//! Termos em alta com decaimento exponencial e *burst score*.
//!
//! Cada termo mantém dois contadores com decaimento exponencial:
//!
//! - `fast`: meia-vida curta `half_life` — a "temperatura" atual do termo;
//! - `slow`: meia-vida longa `baseline_half_life` — a linha de base histórica.
//!
//! Uma observação de peso `w` no instante `t` soma `w` aos dois contadores
//! depois de decaí-los por `2^(-Δt / meia-vida)`. Em regime estacionário com
//! taxa `r` eventos por unidade de tempo, `fast ≈ r·half_life/ln 2`, logo
//!
//! - `rate = fast · ln 2` estima os eventos por `half_life`;
//! - `baseline = slow · ln 2 · half_life / baseline_half_life` estima o mesmo
//!   número segundo a linha de base;
//! - `burst = (rate + s) / (baseline + s)`, com `s = smoothing`, é ≈ 1 para um
//!   termo estável e cresce quando a taxa recente supera o histórico. O
//!   suavizador `s` evita que termos raros dominem o ranking.
//!
//! O tempo é um `i64` injetado pelo chamador (qualquer unidade, desde que
//! `half_life` e `baseline_half_life` usem a mesma). Eventos fora de ordem são
//! aceitos: um evento atrasado entra com o peso já decaído até o instante mais
//! recente do termo. Consultas com `now` anterior ao último evento não decaem.
//!
//! # Limitações
//!
//! A linha de base inclui o próprio *burst* e o absorve lentamente. O nº de
//! termos é limitado a `max_terms`; ao excedê-lo, os de menor `fast` (no
//! instante do evento mais recente) são descartados em lote.

use std::collections::BTreeMap;
use std::f64::consts::LN_2;

use super::error::{Result, TextError};
use super::tokenizer::Tokenizer;

/// Teto dos contadores, para evitar overflow para infinito.
const MAX_SCORE: f64 = 1e300;

/// Configuração do [`TrendingTerms`].
#[derive(Debug, Clone, PartialEq)]
pub struct TrendingConfig {
    /// Meia-vida do contador rápido (padrão: 3600, ou seja, 1 h em segundos).
    pub half_life: f64,
    /// Meia-vida da linha de base; deve ser maior que `half_life` (padrão: 86 400).
    pub baseline_half_life: f64,
    /// Suavizador `s` do *burst*, em eventos por `half_life` (padrão: 1,0).
    pub smoothing: f64,
    /// Taxa mínima (eventos por `half_life`) para listar em
    /// [`TrendingTerms::top_bursting`] (padrão: 2,0).
    pub min_support: f64,
    /// Teto de termos rastreados (padrão: 10 000; mínimo 1).
    pub max_terms: usize,
}

impl Default for TrendingConfig {
    fn default() -> Self {
        Self {
            half_life: 3600.0,
            baseline_half_life: 86_400.0,
            smoothing: 1.0,
            min_support: 2.0,
            max_terms: 10_000,
        }
    }
}

/// Estado de um termo em um instante de consulta.
#[derive(Debug, Clone, PartialEq)]
pub struct TrendingTerm {
    /// Termo.
    pub term: String,
    /// Contador rápido decaído até `now`.
    pub score: f64,
    /// Eventos esperados por `half_life` segundo o contador rápido (`score·ln 2`).
    pub rate: f64,
    /// Eventos esperados por `half_life` segundo a linha de base.
    pub baseline: f64,
    /// Razão `(rate + s) / (baseline + s)`.
    pub burst: f64,
    /// Nº de observações recebidas desde que o termo entrou no rastreio.
    pub count: u64,
}

#[derive(Debug, Clone, PartialEq)]
struct Stat {
    fast: f64,
    slow: f64,
    last: i64,
    count: u64,
}

/// Contadores `(fast, slow)` decaídos até `now` (sem decair se `now <= last`).
fn decayed(lam_fast: f64, lam_slow: f64, st: &Stat, now: i64) -> (f64, f64) {
    if now <= st.last {
        return (st.fast, st.slow);
    }
    let dt = now as f64 - st.last as f64;
    (
        st.fast * (-lam_fast * dt).exp(),
        st.slow * (-lam_slow * dt).exp(),
    )
}

/// Rastreador de termos em alta com decaimento exponencial.
#[derive(Debug, Clone)]
pub struct TrendingTerms {
    cfg: TrendingConfig,
    lam_fast: f64,
    lam_slow: f64,
    latest: i64,
    terms: BTreeMap<String, Stat>,
}

impl Default for TrendingTerms {
    fn default() -> Self {
        let cfg = TrendingConfig::default();
        Self {
            lam_fast: LN_2 / cfg.half_life,
            lam_slow: LN_2 / cfg.baseline_half_life,
            cfg,
            latest: i64::MIN,
            terms: BTreeMap::new(),
        }
    }
}

impl TrendingTerms {
    /// Cria o rastreador validando a configuração.
    ///
    /// # Erros
    ///
    /// `InvalidConfig` se alguma meia-vida não for finita e positiva, se
    /// `baseline_half_life <= half_life`, se `smoothing <= 0` ou não finito,
    /// se `min_support` for negativo/não finito ou se `max_terms == 0`.
    pub fn new(cfg: TrendingConfig) -> Result<Self> {
        let pos = |x: f64| x.is_finite() && x > 0.0;
        if !pos(cfg.half_life) || !pos(cfg.baseline_half_life) {
            return Err(TextError::InvalidConfig(
                "meias-vidas devem ser finitas e positivas".into(),
            ));
        }
        if cfg.baseline_half_life <= cfg.half_life {
            return Err(TextError::InvalidConfig(
                "baseline_half_life deve ser maior que half_life".into(),
            ));
        }
        if !pos(cfg.smoothing) {
            return Err(TextError::InvalidConfig(
                "smoothing deve ser finito e positivo".into(),
            ));
        }
        if !cfg.min_support.is_finite() || cfg.min_support < 0.0 {
            return Err(TextError::InvalidConfig(
                "min_support deve ser finito e não negativo".into(),
            ));
        }
        if cfg.max_terms == 0 {
            return Err(TextError::InvalidConfig("max_terms deve ser >= 1".into()));
        }
        Ok(Self {
            lam_fast: LN_2 / cfg.half_life,
            lam_slow: LN_2 / cfg.baseline_half_life,
            cfg,
            latest: i64::MIN,
            terms: BTreeMap::new(),
        })
    }

    /// Registra uma ocorrência (peso 1) de `term` no instante `ts`.
    /// Termos vazios são ignorados.
    pub fn observe(&mut self, term: &str, ts: i64) {
        // Peso 1,0 é sempre válido.
        let _ = self.observe_weighted(term, ts, 1.0);
    }

    /// Registra uma ocorrência com `weight` no instante `ts`.
    ///
    /// # Erros
    ///
    /// `InvalidArgument` se `weight` não for finito e positivo.
    pub fn observe_weighted(&mut self, term: &str, ts: i64, weight: f64) -> Result<()> {
        if !weight.is_finite() || weight <= 0.0 {
            return Err(TextError::InvalidArgument(
                "weight deve ser finito e positivo".into(),
            ));
        }
        if term.is_empty() {
            return Ok(());
        }
        self.latest = self.latest.max(ts);
        let (lf, ls) = (self.lam_fast, self.lam_slow);
        if let Some(st) = self.terms.get_mut(term) {
            if ts > st.last {
                let dt = ts as f64 - st.last as f64;
                st.fast *= (-lf * dt).exp();
                st.slow *= (-ls * dt).exp();
                st.last = ts;
                st.fast = (st.fast + weight).min(MAX_SCORE);
                st.slow = (st.slow + weight).min(MAX_SCORE);
            } else {
                // Evento atrasado: entra decaído até o instante mais recente.
                let dt = st.last as f64 - ts as f64;
                st.fast = (st.fast + weight * (-lf * dt).exp()).min(MAX_SCORE);
                st.slow = (st.slow + weight * (-ls * dt).exp()).min(MAX_SCORE);
            }
            st.count = st.count.saturating_add(1);
            return Ok(());
        }
        let w = weight.min(MAX_SCORE);
        self.terms.insert(
            term.to_string(),
            Stat {
                fast: w,
                slow: w,
                last: ts,
                count: 1,
            },
        );
        self.evict_if_needed();
        Ok(())
    }

    /// Tokeniza `text` e observa cada token em `ts`; devolve o nº de tokens.
    pub fn observe_text(&mut self, tokenizer: &Tokenizer, text: &str, ts: i64) -> usize {
        let mut n = 0usize;
        tokenizer.for_each_token(text, |t| {
            self.observe(t, ts);
            n += 1;
        });
        n
    }

    fn evict_if_needed(&mut self) {
        let max = self.cfg.max_terms;
        if self.terms.len() <= max {
            return;
        }
        let target = max - max / 10;
        let n_evict = self.terms.len() - target;
        let (lf, ls, now) = (self.lam_fast, self.lam_slow, self.latest);
        let mut order: Vec<(f64, &String)> = self
            .terms
            .iter()
            .map(|(k, s)| (decayed(lf, ls, s, now).0, k))
            .collect();
        order.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(b.1)));
        let victims: Vec<String> = order
            .into_iter()
            .take(n_evict)
            .map(|(_, k)| k.clone())
            .collect();
        for k in &victims {
            self.terms.remove(k);
        }
    }

    /// Remove termos cujo contador rápido, decaído até `now`, ficou abaixo de
    /// `epsilon`. Devolve quantos foram removidos.
    pub fn prune(&mut self, now: i64, epsilon: f64) -> usize {
        let (lf, ls) = (self.lam_fast, self.lam_slow);
        let before = self.terms.len();
        self.terms
            .retain(|_, st| decayed(lf, ls, st, now).0 >= epsilon);
        before - self.terms.len()
    }

    fn snapshot(&self, term: &str, st: &Stat, now: i64) -> TrendingTerm {
        let (fast, slow) = decayed(self.lam_fast, self.lam_slow, st, now);
        let rate = fast * LN_2;
        let baseline = slow * LN_2 * self.cfg.half_life / self.cfg.baseline_half_life;
        let s = self.cfg.smoothing;
        TrendingTerm {
            term: term.to_string(),
            score: fast,
            rate,
            baseline,
            burst: (rate + s) / (baseline + s),
            count: st.count,
        }
    }

    /// Estado completo de um termo em `now` (`None` se não rastreado).
    pub fn get(&self, term: &str, now: i64) -> Option<TrendingTerm> {
        self.terms.get(term).map(|st| self.snapshot(term, st, now))
    }

    /// Contador rápido decaído de um termo em `now`.
    pub fn score(&self, term: &str, now: i64) -> Option<f64> {
        self.get(term, now).map(|t| t.score)
    }

    /// *Burst score* de um termo em `now`.
    pub fn burst(&self, term: &str, now: i64) -> Option<f64> {
        self.get(term, now).map(|t| t.burst)
    }

    /// Os `k` termos mais "quentes" (maior contador rápido em `now`).
    pub fn top_hot(&self, now: i64, k: usize) -> Vec<TrendingTerm> {
        let mut v: Vec<TrendingTerm> = self
            .terms
            .iter()
            .map(|(t, st)| self.snapshot(t, st, now))
            .collect();
        v.sort_by(|a, b| {
            b.score
                .total_cmp(&a.score)
                .then_with(|| a.term.cmp(&b.term))
        });
        v.truncate(k);
        v
    }

    /// Os `k` termos com maior *burst score* em `now`, entre os que têm
    /// `rate >= min_support`.
    pub fn top_bursting(&self, now: i64, k: usize) -> Vec<TrendingTerm> {
        let mut v: Vec<TrendingTerm> = self
            .terms
            .iter()
            .map(|(t, st)| self.snapshot(t, st, now))
            .filter(|t| t.rate >= self.cfg.min_support)
            .collect();
        v.sort_by(|a, b| {
            b.burst
                .total_cmp(&a.burst)
                .then_with(|| b.score.total_cmp(&a.score))
                .then_with(|| a.term.cmp(&b.term))
        });
        v.truncate(k);
        v
    }

    /// Nº de termos rastreados.
    pub fn len(&self) -> usize {
        self.terms.len()
    }

    /// `true` se nenhum termo é rastreado.
    pub fn is_empty(&self) -> bool {
        self.terms.is_empty()
    }

    /// Configuração em uso.
    pub fn config(&self) -> &TrendingConfig {
        &self.cfg
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tracker() -> TrendingTerms {
        TrendingTerms::new(TrendingConfig::default()).unwrap()
    }

    #[test]
    fn configuracao_invalida() {
        let base = TrendingConfig::default();
        let ruins = [
            TrendingConfig {
                half_life: 0.0,
                ..base.clone()
            },
            TrendingConfig {
                half_life: f64::NAN,
                ..base.clone()
            },
            TrendingConfig {
                baseline_half_life: 10.0,
                ..base.clone()
            },
            TrendingConfig {
                smoothing: 0.0,
                ..base.clone()
            },
            TrendingConfig {
                min_support: -1.0,
                ..base.clone()
            },
            TrendingConfig {
                max_terms: 0,
                ..base.clone()
            },
        ];
        for cfg in ruins {
            assert!(matches!(
                TrendingTerms::new(cfg),
                Err(TextError::InvalidConfig(_))
            ));
        }
    }

    #[test]
    fn decaimento_pela_metade_a_cada_meia_vida() {
        let mut t = tracker();
        t.observe("rust", 0);
        assert!((t.score("rust", 0).unwrap() - 1.0).abs() < 1e-12);
        assert!((t.score("rust", 3600).unwrap() - 0.5).abs() < 1e-9);
        assert!((t.score("rust", 7200).unwrap() - 0.25).abs() < 1e-9);
        assert_eq!(t.score("ausente", 0), None);
        assert_eq!(t.burst("ausente", 0), None);
    }

    #[test]
    fn observacoes_somam_com_decaimento() {
        let mut t = tracker();
        t.observe("a", 0);
        t.observe("a", 3600);
        // 1 * 0,5 + 1
        assert!((t.score("a", 3600).unwrap() - 1.5).abs() < 1e-9);
        assert_eq!(t.get("a", 3600).unwrap().count, 2);
    }

    #[test]
    fn evento_atrasado_entra_decaido() {
        let mut t = tracker();
        t.observe("a", 3600);
        t.observe("a", 0);
        assert!((t.score("a", 3600).unwrap() - 1.5).abs() < 1e-9);
        // A ordem de chegada não altera o resultado final.
        let mut u = tracker();
        u.observe("a", 0);
        u.observe("a", 3600);
        assert!((t.score("a", 5000).unwrap() - u.score("a", 5000).unwrap()).abs() < 1e-9);
    }

    #[test]
    fn consulta_anterior_ao_ultimo_evento_nao_decai() {
        let mut t = tracker();
        t.observe("a", 100);
        assert!((t.score("a", 0).unwrap() - 1.0).abs() < 1e-12);
    }

    #[test]
    fn peso_invalido_e_termo_vazio() {
        let mut t = tracker();
        for w in [0.0, -1.0, f64::NAN, f64::INFINITY] {
            assert!(matches!(
                t.observe_weighted("a", 0, w),
                Err(TextError::InvalidArgument(_))
            ));
        }
        assert!(t.is_empty());
        t.observe("", 0);
        assert!(t.is_empty());
        t.observe_weighted("a", 0, 2.5).unwrap();
        assert!((t.score("a", 0).unwrap() - 2.5).abs() < 1e-12);
    }

    #[test]
    fn termo_estavel_tem_burst_proximo_de_um() {
        let mut t = tracker();
        // 10 dias, uma ocorrência por minuto.
        for i in 0..14_400i64 {
            t.observe("estavel", i * 60);
        }
        let now = 14_400 * 60;
        let b = t.burst("estavel", now).unwrap();
        assert!(b > 0.9 && b < 1.1, "burst {b}");
    }

    #[test]
    fn rajada_eleva_o_burst_e_lidera_o_ranking() {
        let mut t = tracker();
        let dia10 = 14_400i64 * 60;
        for i in 0..14_400i64 {
            t.observe("estavel", i * 60);
            t.observe("rajada", i * 60);
        }
        // Na última hora, "rajada" passa a 10x a taxa; "estavel" segue igual.
        for i in 0..600i64 {
            t.observe("rajada", dia10 + i * 6);
        }
        for i in 0..60i64 {
            t.observe("estavel", dia10 + i * 60);
        }
        let now = dia10 + 3600;
        let b_rajada = t.burst("rajada", now).unwrap();
        let b_estavel = t.burst("estavel", now).unwrap();
        assert!(b_rajada > 3.0, "burst rajada {b_rajada}");
        assert!(b_estavel < 1.5, "burst estavel {b_estavel}");
        let top = t.top_bursting(now, 5);
        assert_eq!(top[0].term, "rajada");
        assert!(top[0].burst > top[1].burst);
        let quentes = t.top_hot(now, 1);
        assert_eq!(quentes[0].term, "rajada");
    }

    #[test]
    fn termo_novo_em_rajada_tem_burst_alto() {
        let mut t = tracker();
        for i in 0..200i64 {
            t.observe("novo", i);
        }
        let b = t.burst("novo", 200).unwrap();
        assert!(b > 5.0, "burst {b}");
    }

    #[test]
    fn min_support_filtra_termos_raros() {
        let mut t = tracker();
        t.observe("raro", 0);
        for i in 0..50i64 {
            t.observe("comum", i);
        }
        let v = t.top_bursting(50, 10);
        assert_eq!(v.len(), 1);
        assert_eq!(v[0].term, "comum");
        assert_eq!(t.top_hot(50, 10).len(), 2);
    }

    #[test]
    fn ranking_e_deterministico_com_empate() {
        let mut t = tracker();
        t.observe("b", 0);
        t.observe("a", 0);
        let v = t.top_hot(0, 2);
        assert_eq!(v[0].term, "a");
        assert_eq!(v[1].term, "b");
        assert!(t.top_hot(0, 0).is_empty());
    }

    #[test]
    fn numero_de_termos_e_limitado() {
        let mut t = TrendingTerms::new(TrendingConfig {
            max_terms: 10,
            ..TrendingConfig::default()
        })
        .unwrap();
        for i in 0..100i64 {
            t.observe("quente", i);
            t.observe(&format!("u{i}"), i);
            assert!(t.len() <= 10, "len {}", t.len());
        }
        assert!(t.score("quente", 99).unwrap() > 50.0);
    }

    #[test]
    fn poda_remove_termos_frios() {
        let mut t = tracker();
        t.observe("velho", 0);
        t.observe("novo", 3600 * 40);
        let removidos = t.prune(3600 * 40, 1e-6);
        assert_eq!(removidos, 1);
        assert_eq!(t.len(), 1);
        assert!(t.get("novo", 3600 * 40).is_some());
    }

    #[test]
    fn observa_texto_tokenizado() {
        let mut t = tracker();
        let tok = Tokenizer::default();
        assert_eq!(t.observe_text(&tok, "Rust é Rust!", 10), 3);
        assert_eq!(t.get("rust", 10).unwrap().count, 2);
        assert_eq!(t.len(), 2);
    }

    #[test]
    fn contadores_saturam_sem_virar_infinito() {
        let mut t = tracker();
        for _ in 0..5 {
            t.observe_weighted("x", 0, 1e299).unwrap();
        }
        let s = t.score("x", 0).unwrap();
        assert!(s.is_finite());
        assert!(s <= MAX_SCORE);
    }

    #[test]
    fn instancias_iguais_dao_resultados_iguais() {
        let run = || {
            let mut t = tracker();
            for i in 0..500i64 {
                t.observe(&format!("t{}", i % 7), i * 13);
            }
            t.top_bursting(7000, 5)
        };
        assert_eq!(run(), run());
    }
}
