//! Dados atrasados vs watermark (Plano Mestre Parte XI).
//!
//! Funções puras e determinísticas para cálculo de pontualidade,
//! tolerância a atrasos (`allowed_lateness`) e limites de descarte.

/// Classificação da pontualidade de um timestamp em relação ao watermark e allowed lateness.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum Lateness {
    /// O evento chegou a tempo (`event_ts >= watermark`).
    #[default]
    OnTime,
    /// O evento está atrasado (`event_ts < watermark`), mas dentro da tolerância (`allowed_lateness`).
    LateWithinAllowed,
    /// O evento está atrasado além da tolerância (`event_ts < watermark - allowed_lateness`).
    TooLate,
}

impl Lateness {
    /// Retorna `true` se o evento chegou a tempo.
    #[inline]
    pub fn is_on_time(&self) -> bool {
        matches!(self, Self::OnTime)
    }

    /// Retorna `true` se o evento é aceito no fluxo principal (on-time ou atrasado tolerado).
    #[inline]
    pub fn is_accepted(&self) -> bool {
        matches!(self, Self::OnTime | Self::LateWithinAllowed)
    }

    /// Retorna `true` se o evento excedeu a tolerância e deve ser descartado ou desviado para side output.
    #[inline]
    pub fn is_too_late(&self) -> bool {
        matches!(self, Self::TooLate)
    }
}

/// `true` se o evento está estritamente antes do watermark (usado por `WatermarkTracker::classify`).
#[inline]
pub fn late(event_ts: i64, watermark: i64) -> bool {
    event_ts < watermark
}

/// `true` se, mesmo atrasado, o evento ainda cabe em `allowed_lateness`.
///
/// Aplica proteção contra overflow/underflow com `saturating_sub` e saturação positiva de `allowed_lateness`.
#[inline]
pub fn within_lateness(event_ts: i64, watermark: i64, allowed_lateness: i64) -> bool {
    let safe_lateness = allowed_lateness.max(0);
    event_ts >= watermark.saturating_sub(safe_lateness)
}

/// `true` se o evento está atrasado E além do limite permitido por `allowed_lateness`.
#[inline]
pub fn is_too_late(event_ts: i64, watermark: i64, allowed_lateness: i64) -> bool {
    late(event_ts, watermark) && !within_lateness(event_ts, watermark, allowed_lateness)
}

/// Retorna o timestamp mínimo aceitável (inclusive) para que um evento não seja considerado `TooLate`.
///
/// Qualquer evento com `event_ts < lateness_boundary(watermark, allowed_lateness)` é considerado excessivamente atrasado.
#[inline]
pub fn lateness_boundary(watermark: i64, allowed_lateness: i64) -> i64 {
    let safe_lateness = allowed_lateness.max(0);
    watermark.saturating_sub(safe_lateness)
}

/// Calcula a defasagem temporal positiva do evento em relação ao watermark.
///
/// Se o evento estiver adiantado ou no tempo (`event_ts >= watermark`), retorna 0.
#[inline]
pub fn lateness_delay(event_ts: i64, watermark: i64) -> i64 {
    watermark.saturating_sub(event_ts).max(0)
}

/// Classifica um `event_ts` frente ao `watermark` e `allowed_lateness`.
#[inline]
pub fn classify(event_ts: i64, watermark: i64, allowed_lateness: i64) -> Lateness {
    if !late(event_ts, watermark) {
        Lateness::OnTime
    } else if within_lateness(event_ts, watermark, allowed_lateness) {
        Lateness::LateWithinAllowed
    } else {
        Lateness::TooLate
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_late_predicate() {
        assert!(late(99, 100));
        assert!(!late(100, 100));
        assert!(!late(101, 100));
        assert!(!late(0, 0));
        assert!(late(-1, 0));
        assert!(!late(0, -1));
        assert!(!late(i64::MIN, i64::MIN));
        assert!(late(i64::MIN, 0));
        assert!(!late(i64::MAX, i64::MAX));
        assert!(!late(i64::MAX, 0));
    }

    #[test]
    fn test_within_lateness() {
        assert!(within_lateness(100, 100, 0));
        assert!(within_lateness(95, 100, 10));
        assert!(within_lateness(90, 100, 10)); // Fronteira exata
        assert!(!within_lateness(89, 100, 10));

        // Lateness negativa tratada defensivamente como 0
        assert!(!within_lateness(95, 100, -5));
        assert!(within_lateness(100, 100, -5));

        // Saturação
        assert!(within_lateness(i64::MIN, i64::MIN + 5, 10));
    }

    #[test]
    fn test_is_too_late() {
        // No tempo
        assert!(!is_too_late(110, 100, 10));
        assert!(!is_too_late(100, 100, 10));

        // Atrasado, mas dentro do permitido
        assert!(!is_too_late(95, 100, 10));
        assert!(!is_too_late(90, 100, 10));

        // Excessivamente atrasado
        assert!(is_too_late(89, 100, 10));
        assert!(is_too_late(50, 100, 10));
    }

    #[test]
    fn test_lateness_boundary() {
        assert_eq!(lateness_boundary(100, 10), 90);
        assert_eq!(lateness_boundary(100, 0), 100);
        assert_eq!(lateness_boundary(100, -10), 100);
        assert_eq!(lateness_boundary(i64::MIN + 5, 10), i64::MIN);
    }

    #[test]
    fn test_lateness_delay() {
        assert_eq!(lateness_delay(100, 100), 0);
        assert_eq!(lateness_delay(150, 100), 0);
        assert_eq!(lateness_delay(90, 100), 10);
        assert_eq!(lateness_delay(0, 50), 50);
        assert_eq!(lateness_delay(-20, -10), 10);
    }

    #[test]
    fn test_classify_and_enum_helpers() {
        let on_time = classify(100, 100, 10);
        assert_eq!(on_time, Lateness::OnTime);
        assert!(on_time.is_on_time());
        assert!(on_time.is_accepted());
        assert!(!on_time.is_too_late());

        let accepted = classify(95, 100, 10);
        assert_eq!(accepted, Lateness::LateWithinAllowed);
        assert!(!accepted.is_on_time());
        assert!(accepted.is_accepted());
        assert!(!accepted.is_too_late());

        let too_late = classify(80, 100, 10);
        assert_eq!(too_late, Lateness::TooLate);
        assert!(!too_late.is_on_time());
        assert!(!too_late.is_accepted());
        assert!(too_late.is_too_late());

        assert_eq!(Lateness::default(), Lateness::OnTime);
    }
}
