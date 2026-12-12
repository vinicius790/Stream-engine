//! Watermarks monotônicos, allowed lateness e contadores de atraso.
//!
//! Conforme a Seção VII do Plano Mestre do stream-engine:
//! - `WatermarkTracker`: Rastreia o progresso monotônico do watermark em tempo de evento.
//! - Classificação segura de timeliness: `OnTime`, `LateButAccepted`, `Drop`.
//! - Contadores de `late_dropped` e `late_accepted` protegidos contra overflow.
//! - Aritmética temporal defensiva com proteção contra underflow/overflow (`saturating_sub`, saturação positiva de atrasos).
//! - `BoundedOutOfOrdernessGenerator`: Gerador padrão de watermarks com tolerância finita de atraso.
//! - Fim de stream (EOF): [`WATERMARK_END`] (`i64::MAX`) fecha todas as janelas pendentes.
//! - Proteção contra timestamps futuros absurdos: com [`WatermarkTracker::with_max_future_skew`],
//!   um evento além de `max_visto + skew` é rejeitado (contado em `future_rejected`) em vez de
//!   levar o watermark heurístico a ~`i64::MAX` e descartar todo o resto do stream.
//!
//! # Fronteira `event_time == watermark`
//! Um evento só é *late* quando `event_time < watermark` ([`crate::late::late`]). As janelas
//! disparam com `watermark >= end - 1`; portanto um evento com `event_time == end - 1` que chegue
//! depois do disparo de uma janela já purgada é contabilizado como descarte pelo operador de janela
//! (não reabre a janela nem gera emissão duplicada).

use crate::types::Record;

/// Watermark de fim de stream: nenhum evento futuro pode ter timestamp maior.
pub const WATERMARK_END: i64 = i64::MAX;

/// Classificação temporal de um registro em relação ao watermark e à tolerância (`allowed_lateness`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EventTimeliness {
    /// O registro chegou a tempo (event_time >= watermark ou watermark ainda indefinido).
    OnTime,
    /// O registro está atrasado (event_time < watermark), mas dentro da margem permitida (`allowed_lateness`).
    LateButAccepted,
    /// O registro está além da margem permitida (event_time < watermark - allowed_lateness) e deve ser descartado.
    Drop,
}

/// Rastreador de watermark com avanço estritamente monotônico, tolerância a atrasos e métricas.
#[derive(Debug, Clone)]
pub struct WatermarkTracker {
    watermark: Option<i64>,
    allowed_lateness: i64,
    max_future_skew: Option<i64>,
    pub late_dropped: u64,
    pub late_accepted: u64,
    /// Eventos rejeitados por estarem além de `max_future_skew` (ver [`Self::observe_event_time_checked`]).
    pub future_rejected: u64,
}

impl Default for WatermarkTracker {
    fn default() -> Self {
        Self::new(0)
    }
}

impl WatermarkTracker {
    /// Cria um novo rastreador com tolerância de atraso `allowed_lateness` (em ms).
    ///
    /// Se `allowed_lateness` for negativo, aplica saturação positiva para 0.
    pub fn new(allowed_lateness: i64) -> Self {
        let safe_lateness = allowed_lateness.max(0);
        Self {
            watermark: None,
            allowed_lateness: safe_lateness,
            max_future_skew: None,
            late_dropped: 0,
            late_accepted: 0,
            future_rejected: 0,
        }
    }

    /// Limita quanto um evento pode estar à frente do maior tempo já observado
    /// (`watermark + lag`). Negativo vira 0. Sem limite por padrão.
    pub fn with_max_future_skew(mut self, max_future_skew: i64) -> Self {
        self.max_future_skew = Some(max_future_skew.max(0));
        self
    }

    /// Limite de skew futuro configurado.
    #[inline]
    pub fn max_future_skew(&self) -> Option<i64> {
        self.max_future_skew
    }

    /// `true` se `timestamp` excede `watermark + lag + max_future_skew`.
    ///
    /// Sempre `false` sem limite configurado ou antes do primeiro watermark.
    pub fn is_too_far_in_future(&self, timestamp: i64, lag: i64) -> bool {
        match (self.max_future_skew, self.watermark) {
            (Some(skew), Some(wm)) => {
                timestamp > wm.saturating_add(lag.max(0)).saturating_add(skew)
            }
            _ => false,
        }
    }

    /// Como [`Self::observe_event_time`], mas rejeita (sem avançar o watermark) eventos além
    /// do skew futuro permitido. Retorna `false` e incrementa `future_rejected` na rejeição.
    pub fn observe_event_time_checked(&mut self, timestamp: i64, lag: i64) -> bool {
        if self.is_too_far_in_future(timestamp, lag) {
            self.future_rejected = self.future_rejected.saturating_add(1);
            return false;
        }
        self.observe_event_time(timestamp, lag);
        true
    }

    /// Retorna o valor atual do watermark, se já tiver sido inicializado.
    #[inline]
    pub fn current(&self) -> Option<i64> {
        self.watermark
    }

    /// Retorna a tolerância a atrasos configurada (`allowed_lateness`).
    #[inline]
    pub fn allowed_lateness(&self) -> i64 {
        self.allowed_lateness
    }

    /// Avança o watermark de forma estritamente monotônica para `timestamp`.
    ///
    /// Se um timestamp inferior ao watermark atual for fornecido, ele é ignorado.
    pub fn advance(&mut self, timestamp: i64) {
        self.watermark = Some(self.watermark.map_or(timestamp, |old| old.max(timestamp)));
    }

    /// Sinaliza EOF/fim de stream: avança o watermark para [`WATERMARK_END`].
    ///
    /// Após esta chamada todas as janelas ficam elegíveis para disparo e qualquer
    /// evento posterior com atraso maior que `allowed_lateness` é classificado como `Drop`.
    pub fn advance_to_end(&mut self) {
        self.advance(WATERMARK_END);
    }

    /// `true` se o watermark já atingiu [`WATERMARK_END`] (stream encerrado).
    #[inline]
    pub fn is_at_end(&self) -> bool {
        self.watermark == Some(WATERMARK_END)
    }

    /// Observa o tempo de um evento aplicando uma defasagem (`lag`) com saturação positiva.
    ///
    /// O novo watermark candidato é `timestamp.saturating_sub(lag.max(0))`.
    pub fn observe_event_time(&mut self, timestamp: i64, lag: i64) {
        let safe_lag = lag.max(0);
        self.advance(timestamp.saturating_sub(safe_lag));
    }

    /// Verifica a timeliness de um evento pelo seu `event_time` sem alterar os contadores.
    pub fn check_timeliness(&self, event_time: i64) -> EventTimeliness {
        match self.watermark {
            None => EventTimeliness::OnTime,
            Some(w) if !crate::late::late(event_time, w) => EventTimeliness::OnTime,
            Some(w) if crate::late::within_lateness(event_time, w, self.allowed_lateness) => {
                EventTimeliness::LateButAccepted
            }
            _ => EventTimeliness::Drop,
        }
    }

    /// Classifica a timeliness de um `event_time` e incrementa com saturação os contadores de late.
    pub fn classify_timestamp(&mut self, event_time: i64) -> EventTimeliness {
        let timeliness = self.check_timeliness(event_time);
        match timeliness {
            EventTimeliness::OnTime => EventTimeliness::OnTime,
            EventTimeliness::LateButAccepted => {
                self.late_accepted = self.late_accepted.saturating_add(1);
                EventTimeliness::LateButAccepted
            }
            EventTimeliness::Drop => {
                self.late_dropped = self.late_dropped.saturating_add(1);
                EventTimeliness::Drop
            }
        }
    }

    /// Classifica um `Record` e incrementa com saturação os contadores de late.
    #[inline]
    pub fn classify<K, V>(&mut self, record: &Record<K, V>) -> EventTimeliness {
        self.classify_timestamp(record.event_time)
    }

    /// Reinicia os contadores de eventos atrasados (`late_dropped` e `late_accepted`).
    pub fn reset_counters(&mut self) {
        self.late_dropped = 0;
        self.late_accepted = 0;
        self.future_rejected = 0;
    }
}

/// Avança a watermark monotonicamente a partir de um valor corrente, evento e atraso máximo (`lag`).
///
/// Aplica proteção contra underflow/overflow com `saturating_sub` e saturação positiva do `lag`.
#[inline]
pub fn advance(cur: i64, event: i64, lag: i64) -> i64 {
    cur.max(event.saturating_sub(lag.max(0)))
}

/// Gerador de watermark por atraso limitado (BoundedOutOfOrderness).
/// Conforme Seção 7.3 do Plano Mestre: candidate = max_seen - max_out_of_orderness_ms - 1.
#[derive(Debug, Clone)]
pub struct BoundedOutOfOrdernessGenerator {
    max_seen_timestamp: Option<i64>,
    max_out_of_orderness_ms: i64,
    last_emitted_watermark: Option<i64>,
}

impl Default for BoundedOutOfOrdernessGenerator {
    fn default() -> Self {
        Self::new(0)
    }
}

impl BoundedOutOfOrdernessGenerator {
    /// Cria um novo gerador com limite máximo de desordem (`max_out_of_orderness_ms`).
    ///
    /// Aplica saturação positiva para garantir que a desordem não seja negativa.
    pub fn new(max_out_of_orderness_ms: i64) -> Self {
        Self {
            max_seen_timestamp: None,
            max_out_of_orderness_ms: max_out_of_orderness_ms.max(0),
            last_emitted_watermark: None,
        }
    }

    /// Registra um evento observado e retorna um novo watermark se houver avanço estrito.
    pub fn on_event(&mut self, timestamp: i64) -> Option<i64> {
        let max_seen = match self.max_seen_timestamp {
            None => timestamp,
            Some(prev) => prev.max(timestamp),
        };
        self.max_seen_timestamp = Some(max_seen);

        // candidate = max_seen - max_out_of_orderness_ms - 1
        let safe_lag = self.max_out_of_orderness_ms.max(0);
        let candidate = max_seen.saturating_sub(safe_lag).saturating_sub(1);

        match self.last_emitted_watermark {
            None => {
                self.last_emitted_watermark = Some(candidate);
                Some(candidate)
            }
            Some(last) if candidate > last => {
                self.last_emitted_watermark = Some(candidate);
                Some(candidate)
            }
            _ => None,
        }
    }

    /// Sinaliza fim de stream (EOF): emite [`WATERMARK_END`] uma única vez.
    ///
    /// Retorna `None` se o watermark final já tinha sido emitido; eventos posteriores
    /// nunca fazem o watermark regredir.
    pub fn on_eof(&mut self) -> Option<i64> {
        if self.last_emitted_watermark == Some(WATERMARK_END) {
            return None;
        }
        self.last_emitted_watermark = Some(WATERMARK_END);
        Some(WATERMARK_END)
    }

    /// Retorna o último watermark emitido por este gerador.
    #[inline]
    pub fn current_watermark(&self) -> Option<i64> {
        self.last_emitted_watermark
    }

    /// Retorna o maior timestamp observado até o momento.
    #[inline]
    pub fn max_seen_timestamp(&self) -> Option<i64> {
        self.max_seen_timestamp
    }

    /// Retorna o atraso máximo configurado.
    #[inline]
    pub fn max_out_of_orderness_ms(&self) -> i64 {
        self.max_out_of_orderness_ms
    }

    /// Reinicia o estado do gerador.
    pub fn reset(&mut self) {
        self.max_seen_timestamp = None;
        self.last_emitted_watermark = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Offset;

    #[test]
    fn tracker_default() {
        let t = WatermarkTracker::default();
        assert_eq!(t.current(), None);
        assert_eq!(t.allowed_lateness(), 0);
        assert_eq!(t.late_dropped, 0);
        assert_eq!(t.late_accepted, 0);
    }

    #[test]
    fn tracker_advance_monotonic() {
        let mut t = WatermarkTracker::new(100);
        assert_eq!(t.current(), None);
        t.advance(500);
        assert_eq!(t.current(), Some(500));
        t.advance(400); // regressão é ignorada
        assert_eq!(t.current(), Some(500));
        t.advance(600);
        assert_eq!(t.current(), Some(600));
    }

    #[test]
    fn tracker_negative_timestamps() {
        let mut t = WatermarkTracker::new(50);
        t.advance(-500);
        assert_eq!(t.current(), Some(-500));
        t.advance(-600); // menor: não regride
        assert_eq!(t.current(), Some(-500));
        t.advance(-300); // maior: avança
        assert_eq!(t.current(), Some(-300));
        t.advance(0);
        assert_eq!(t.current(), Some(0));
    }

    #[test]
    fn tracker_observe_event_time_arithmetic() {
        let mut t = WatermarkTracker::new(100);
        // lag positivo normal: 1000 - 200 = 800
        t.observe_event_time(1000, 200);
        assert_eq!(t.current(), Some(800));

        // lag negativo é saturado para 0 (não causa panic nem avanço indevido além de timestamp)
        t.observe_event_time(850, -50);
        assert_eq!(t.current(), Some(850));

        // underflow com saturating_sub
        let mut t_underflow = WatermarkTracker::new(0);
        t_underflow.observe_event_time(i64::MIN, 100);
        assert_eq!(t_underflow.current(), Some(i64::MIN));
    }

    #[test]
    fn tracker_classification_boundaries() {
        let mut t = WatermarkTracker::new(100);

        // Sem watermark inicial -> sempre OnTime
        let r0 = Record::new("k", 1, 50, Offset::new(0, 0));
        assert_eq!(t.classify(&r0), EventTimeliness::OnTime);
        assert_eq!(t.late_accepted, 0);
        assert_eq!(t.late_dropped, 0);

        t.advance(1000);

        // Exatamente no watermark -> OnTime
        let r_wm = Record::new("k", 1, 1000, Offset::new(0, 1));
        assert_eq!(t.classify(&r_wm), EventTimeliness::OnTime);

        // Acima do watermark -> OnTime
        let r_future = Record::new("k", 1, 1050, Offset::new(0, 2));
        assert_eq!(t.classify(&r_future), EventTimeliness::OnTime);

        // Atrasado mas dentro de allowed_lateness (1000 - 100 = 900)
        let r_late_accepted = Record::new("k", 1, 950, Offset::new(0, 3));
        assert_eq!(
            t.classify(&r_late_accepted),
            EventTimeliness::LateButAccepted
        );
        assert_eq!(t.late_accepted, 1);

        // Exatamente no limite inferior da tolerância (900)
        let r_late_exact = Record::new("k", 1, 900, Offset::new(0, 4));
        assert_eq!(t.classify(&r_late_exact), EventTimeliness::LateButAccepted);
        assert_eq!(t.late_accepted, 2);

        // Abaixo do limite de tolerância (899) -> Drop
        let r_drop = Record::new("k", 1, 899, Offset::new(0, 5));
        assert_eq!(t.classify(&r_drop), EventTimeliness::Drop);
        assert_eq!(t.late_dropped, 1);
    }

    #[test]
    fn tracker_check_timeliness_non_mutating() {
        let mut t = WatermarkTracker::new(100);
        t.advance(1000);

        assert_eq!(t.check_timeliness(1000), EventTimeliness::OnTime);
        assert_eq!(t.check_timeliness(950), EventTimeliness::LateButAccepted);
        assert_eq!(t.check_timeliness(850), EventTimeliness::Drop);

        // Contadores continuam zerados
        assert_eq!(t.late_accepted, 0);
        assert_eq!(t.late_dropped, 0);
    }

    #[test]
    fn tracker_counter_saturation() {
        let mut t = WatermarkTracker::new(100);
        t.advance(1000);
        t.late_accepted = u64::MAX;
        t.late_dropped = u64::MAX;

        // Classificar LateButAccepted deve saturar em u64::MAX sem panic/wrap
        let r_late = Record::new("k", 1, 950, Offset::new(0, 0));
        assert_eq!(t.classify(&r_late), EventTimeliness::LateButAccepted);
        assert_eq!(t.late_accepted, u64::MAX);

        // Classificar Drop deve saturar em u64::MAX sem panic/wrap
        let r_drop = Record::new("k", 1, 500, Offset::new(0, 1));
        assert_eq!(t.classify(&r_drop), EventTimeliness::Drop);
        assert_eq!(t.late_dropped, u64::MAX);

        t.reset_counters();
        assert_eq!(t.late_accepted, 0);
        assert_eq!(t.late_dropped, 0);
    }

    #[test]
    fn advance_fn_arithmetic() {
        // cur=500, event=700, lag=100 -> max(500, 600) = 600
        assert_eq!(advance(500, 700, 100), 600);
        // cur=600, event=550, lag=50 -> max(600, 500) = 600
        assert_eq!(advance(600, 550, 50), 600);
        // lag negativo saturado a 0
        assert_eq!(advance(500, 700, -50), 700);
        // underflow seguro
        assert_eq!(advance(i64::MIN, i64::MIN, 100), i64::MIN);
    }

    #[test]
    fn bounded_generator_candidate() {
        let mut gen = BoundedOutOfOrdernessGenerator::new(100);
        assert_eq!(gen.max_out_of_orderness_ms(), 100);
        assert_eq!(gen.max_seen_timestamp(), None);

        // t=1000 -> candidate = 1000 - 100 - 1 = 899
        assert_eq!(gen.on_event(1000), Some(899));
        assert_eq!(gen.max_seen_timestamp(), Some(1000));
        assert_eq!(gen.current_watermark(), Some(899));

        // t=950 (desordem, max_seen continua 1000) -> candidate 899, não emite
        assert_eq!(gen.on_event(950), None);
        assert_eq!(gen.max_seen_timestamp(), Some(1000));

        // t=1100 -> candidate = 1100 - 100 - 1 = 999
        assert_eq!(gen.on_event(1100), Some(999));
        assert_eq!(gen.current_watermark(), Some(999));

        gen.reset();
        assert_eq!(gen.current_watermark(), None);
        assert_eq!(gen.max_seen_timestamp(), None);
    }

    #[test]
    fn future_skew_rejects_outlier_instead_of_jumping_to_max() {
        let mut t = WatermarkTracker::new(0).with_max_future_skew(10_000);
        assert!(t.observe_event_time_checked(1_000, 100)); // primeiro evento: referência
        assert_eq!(t.current(), Some(900));
        // ~i64::MAX: rejeitado, watermark intacto.
        assert!(!t.observe_event_time_checked(i64::MAX - 1, 100));
        assert_eq!(t.current(), Some(900));
        assert_eq!(t.future_rejected, 1);
        // Dentro do skew (1000 + 10_000): aceito.
        assert!(t.observe_event_time_checked(11_000, 100));
        assert_eq!(t.current(), Some(10_900));
        assert_eq!(t.check_timeliness(10_950), EventTimeliness::OnTime);
        // Sem limite, o comportamento antigo é mantido.
        let mut free = WatermarkTracker::new(0);
        assert!(free.observe_event_time_checked(1, 0));
        assert!(free.observe_event_time_checked(i64::MAX, 0));
        assert_eq!(free.current(), Some(i64::MAX));
    }

    #[test]
    fn tracker_end_of_stream() {
        let mut t = WatermarkTracker::new(10);
        t.advance(100);
        assert!(!t.is_at_end());
        t.advance_to_end();
        assert!(t.is_at_end());
        assert_eq!(t.current(), Some(WATERMARK_END));
        // Monotônico: avanços menores após o EOF são ignorados.
        t.advance(5);
        assert_eq!(t.current(), Some(WATERMARK_END));
        assert_eq!(t.check_timeliness(0), EventTimeliness::Drop);
    }

    #[test]
    fn bounded_generator_eof_emits_once_and_never_regresses() {
        let mut gen = BoundedOutOfOrdernessGenerator::new(10);
        assert_eq!(gen.on_event(100), Some(89));
        assert_eq!(gen.on_eof(), Some(WATERMARK_END));
        assert_eq!(gen.on_eof(), None);
        assert_eq!(gen.on_event(1_000), None);
        assert_eq!(gen.current_watermark(), Some(WATERMARK_END));
    }

    #[test]
    fn bounded_generator_extreme_arithmetic() {
        let mut gen = BoundedOutOfOrdernessGenerator::new(i64::MAX);
        // candidate = 0 - i64::MAX - 1 saturado -> i64::MIN
        assert_eq!(gen.on_event(0), Some(i64::MIN));
    }
}
