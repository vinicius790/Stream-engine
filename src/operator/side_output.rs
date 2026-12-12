//! Side output para eventos atrasados (Plano Mestre Parte XI).
//!
//! # Semântica Canônica
//! Conforme as Partes VII e XI do Plano Mestre:
//! - Um registro é classificado como pontual se `event_time >= watermark` ([`crate::late::late`]).
//! - Se `event_time < watermark`, o registro é atrasado (*late*).
//! - Se o atraso estiver dentro de `allowed_lateness` (`event_time >= watermark - allowed_lateness`),
//!   o registro segue normalmente no fluxo principal ([`Lateness::LateWithinAllowed`]).
//! - Se o registro exceder a tolerância (`event_time < watermark - allowed_lateness`),
//!   ele é considerado [`Lateness::TooLate`] e seu destino é ditado por [`LatePolicy`]:
//!   - [`LatePolicy::SideOutput`]: Desvia o registro para o fluxo secundário (`SideOutputResult::Late(Record)`).
//!   - [`LatePolicy::Drop`]: Descarta o registro silenciosamente (contabilizado em `dropped`).
//!   - [`LatePolicy::Accept`]: Mantém o registro no fluxo principal apesar do atraso.
//!
//! A classificação temporal (predicados puros) vive em [`crate::late`]; este módulo
//! só implementa o **roteamento** e reexporta `classify`/`Lateness` de lá, sem duplicação.

pub use crate::late::{classify, Lateness};
use crate::types::Record;

/// Política para registros atrasados além da tolerância (`allowed_lateness`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Hash)]
pub enum LatePolicy {
    /// Descarta silenciosamente (contabilizado no contador `dropped`).
    Drop,
    /// Desvia o registro rejeitado para o fluxo secundário (side output).
    #[default]
    SideOutput,
    /// Mantém o registro no caminho principal mesmo atrasado além da tolerância.
    Accept,
}

/// Decisão de roteamento para um registro individual.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SideOutputItem<K, V> {
    /// Registro mantido no fluxo principal.
    Main(Record<K, V>),
    /// Registro rejeitado enviado para o fluxo secundário (side output).
    Late(Record<K, V>),
    /// Registro descartado pela política de atraso.
    Dropped(Record<K, V>),
}

impl<K, V> SideOutputItem<K, V> {
    /// Retorna `true` se o registro seguiu para o fluxo principal.
    #[inline]
    pub fn is_main(&self) -> bool {
        matches!(self, Self::Main(_))
    }

    /// Retorna `true` se o registro foi desviado para a side output.
    #[inline]
    pub fn is_late(&self) -> bool {
        matches!(self, Self::Late(_))
    }

    /// Retorna `true` se o registro foi descartado.
    #[inline]
    pub fn is_dropped(&self) -> bool {
        matches!(self, Self::Dropped(_))
    }

    /// Retorna uma referência ao registro interno, independentemente do destino.
    #[inline]
    pub fn record(&self) -> &Record<K, V> {
        match self {
            Self::Main(r) | Self::Late(r) | Self::Dropped(r) => r,
        }
    }

    /// Consome o item e retorna o registro interno.
    #[inline]
    pub fn into_record(self) -> Record<K, V> {
        match self {
            Self::Main(r) | Self::Late(r) | Self::Dropped(r) => r,
        }
    }
}

/// Resultado consolidado do roteamento: caminho principal, fluxo secundário e descartes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SideOutputResult<K, V> {
    /// Registros aceitos no fluxo principal (pontuais, atrasados dentro de allowed_lateness ou aceitos por política).
    pub main: Vec<Record<K, V>>,
    /// Registros rejeitados desviados para o fluxo secundário (side output).
    pub late: Vec<Record<K, V>>,
    /// Quantidade de registros descartados pela política [`LatePolicy::Drop`].
    pub dropped: usize,
}

impl<K, V> Default for SideOutputResult<K, V> {
    fn default() -> Self {
        Self {
            main: Vec::new(),
            late: Vec::new(),
            dropped: 0,
        }
    }
}

impl<K, V> SideOutputResult<K, V> {
    /// Cria uma nova estrutura vazia.
    pub fn new() -> Self {
        Self::default()
    }

    /// Cria uma estrutura com capacidade pré-alocada.
    pub fn with_capacity(main_cap: usize, late_cap: usize) -> Self {
        Self {
            main: Vec::with_capacity(main_cap),
            late: Vec::with_capacity(late_cap),
            dropped: 0,
        }
    }

    /// Construtor de conveniência para um único registro no fluxo principal.
    #[allow(non_snake_case)]
    pub fn Main(record: Record<K, V>) -> Self {
        Self {
            main: vec![record],
            late: Vec::new(),
            dropped: 0,
        }
    }

    /// Construtor de conveniência para um registro rejeitado enviado ao fluxo secundário (side output).
    #[allow(non_snake_case)]
    pub fn Late(record: Record<K, V>) -> Self {
        Self {
            main: Vec::new(),
            late: vec![record],
            dropped: 0,
        }
    }

    /// Construtor de conveniência para contabilização de um descarte.
    #[allow(non_snake_case)]
    pub fn Dropped() -> Self {
        Self {
            main: Vec::new(),
            late: Vec::new(),
            dropped: 1,
        }
    }

    /// Retorna `true` se nenhum registro foi roteado nem descartado.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.main.is_empty() && self.late.is_empty() && self.dropped == 0
    }

    /// Retorna `true` se existem registros desviados para o fluxo secundário.
    #[inline]
    pub fn has_late(&self) -> bool {
        !self.late.is_empty()
    }

    /// Retorna a contagem total de registros processados (main + late + dropped).
    #[inline]
    pub fn total(&self) -> usize {
        self.main.len() + self.late.len() + self.dropped
    }

    /// Adiciona um registro ao fluxo principal.
    #[inline]
    pub fn push_main(&mut self, record: Record<K, V>) {
        self.main.push(record);
    }

    /// Adiciona um registro ao fluxo secundário.
    #[inline]
    pub fn push_late(&mut self, record: Record<K, V>) {
        self.late.push(record);
    }

    /// Incrementa a contagem de registros descartados.
    #[inline]
    pub fn record_dropped(&mut self) {
        self.dropped = self.dropped.saturating_add(1);
    }

    /// Incorpora um item individual roteado.
    pub fn append_item(&mut self, item: SideOutputItem<K, V>) {
        match item {
            SideOutputItem::Main(r) => self.push_main(r),
            SideOutputItem::Late(r) => self.push_late(r),
            SideOutputItem::Dropped(_) => self.record_dropped(),
        }
    }

    /// Funde outro resultado a este.
    pub fn merge(&mut self, other: Self) {
        self.main.extend(other.main);
        self.late.extend(other.late);
        self.dropped = self.dropped.saturating_add(other.dropped);
    }

    /// Desmembra o resultado em uma tupla `(main, late, dropped)`.
    #[allow(clippy::type_complexity)] // (main, late, dropped) tuple kept for API stability
    pub fn split(self) -> (Vec<Record<K, V>>, Vec<Record<K, V>>, usize) {
        (self.main, self.late, self.dropped)
    }
}

/// Roteia um registro individual de acordo com watermark, tolerância e política.
pub fn route_record<K, V>(
    record: Record<K, V>,
    watermark: i64,
    allowed_lateness: i64,
    policy: LatePolicy,
) -> SideOutputItem<K, V> {
    match classify(record.event_time, watermark, allowed_lateness) {
        Lateness::OnTime | Lateness::LateWithinAllowed => SideOutputItem::Main(record),
        Lateness::TooLate => match policy {
            LatePolicy::Drop => SideOutputItem::Dropped(record),
            LatePolicy::SideOutput => SideOutputItem::Late(record),
            LatePolicy::Accept => SideOutputItem::Main(record),
        },
    }
}

/// Roteia um lote de registros com base em watermark fixo e allowed lateness.
///
/// Registros pontuais ou dentro de `allowed_lateness` são roteados para `out.main`.
/// Registros com atraso excessivo são roteados conforme a `policy` configurada.
pub fn route_late<K, V>(
    records: Vec<Record<K, V>>,
    watermark: i64,
    allowed_lateness: i64,
    policy: LatePolicy,
) -> SideOutputResult<K, V> {
    let mut out = SideOutputResult::with_capacity(records.len(), 0);
    for r in records {
        push(&mut out, r, watermark, allowed_lateness, policy);
    }
    out
}

/// Roteia registros com watermark monotônico derivado progressivamente do stream:
/// `candidate_wm = max_seen_event_time - max_out_of_orderness`.
///
/// Semântica de stream contínuo:
/// 1. Cada registro é avaliado e roteado frente ao watermark corrente no instante de sua chegada.
/// 2. O watermark avança monotonicamente: `wm = max(wm_anterior, event_time - max_out_of_orderness)`.
pub fn route_late_bounded<K, V>(
    records: Vec<Record<K, V>>,
    max_out_of_orderness: i64,
    allowed_lateness: i64,
    policy: LatePolicy,
) -> SideOutputResult<K, V> {
    let safe_ooo = max_out_of_orderness.max(0);
    let safe_lateness = allowed_lateness.max(0);
    let mut out = SideOutputResult::with_capacity(records.len(), 0);
    let mut wm: Option<i64> = None;

    for r in records {
        let et = r.event_time;
        match wm {
            None => {
                // Primeiro registro não possui watermark anterior e é aceito como OnTime
                out.main.push(r);
            }
            Some(current_wm) => {
                push(&mut out, r, current_wm, safe_lateness, policy);
            }
        }
        let candidate = et.saturating_sub(safe_ooo);
        wm = Some(wm.map_or(candidate, |old| old.max(candidate)));
    }
    out
}

#[inline]
fn push<K, V>(
    out: &mut SideOutputResult<K, V>,
    r: Record<K, V>,
    watermark: i64,
    allowed_lateness: i64,
    policy: LatePolicy,
) {
    out.append_item(route_record(r, watermark, allowed_lateness, policy));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Offset;

    fn r(t: i64, o: u64) -> Record<&'static str, i64> {
        Record::new("k", t, t, Offset::new(0, o))
    }

    #[test]
    fn classify_matches_late_rs() {
        assert_eq!(classify(100, 100, 0), Lateness::OnTime);
        assert_eq!(classify(95, 100, 10), Lateness::LateWithinAllowed);
        assert_eq!(classify(80, 100, 10), Lateness::TooLate);
    }

    #[test]
    fn side_output_routes_too_late() {
        let res = route_late(
            vec![r(100, 0), r(95, 1), r(50, 2)],
            100,
            10,
            LatePolicy::SideOutput,
        );
        assert_eq!(res.main.len(), 2);
        assert_eq!(res.late, vec![r(50, 2)]);
        assert_eq!(res.dropped, 0);
        assert!(res.has_late());
        assert_eq!(res.total(), 3);
    }

    #[test]
    fn drop_and_accept_policies() {
        let d = route_late(vec![r(50, 0)], 100, 0, LatePolicy::Drop);
        assert_eq!((d.main.len(), d.late.len(), d.dropped), (0, 0, 1));
        assert_eq!(d.total(), 1);

        let a = route_late(vec![r(50, 0)], 100, 0, LatePolicy::Accept);
        assert_eq!(a.main.len(), 1);
        assert_eq!(a.late.len(), 0);
        assert_eq!(a.dropped, 0);
    }

    #[test]
    fn bounded_watermark_advances() {
        // Inicialmente sem WM -> r(100, 0) vai para main. WM avança para 100 - 10 = 90.
        // r(95, 1) contra WM=90: 95 >= 90 (OnTime) -> main. WM mantém 90.
        // r(85, 2) contra WM=90: 85 < 90 com lateness 0 -> TooLate -> late. WM mantém 90.
        // r(120, 3) contra WM=90: 120 >= 90 (OnTime) -> main. WM avança para 120 - 10 = 110.
        let res = route_late_bounded(
            vec![r(100, 0), r(95, 1), r(85, 2), r(120, 3)],
            10,
            0,
            LatePolicy::SideOutput,
        );
        assert_eq!(res.late, vec![r(85, 2)]);
        assert_eq!(res.main.len(), 3);
        assert_eq!(res.dropped, 0);
    }

    #[test]
    fn route_record_individual_item() {
        let rec_ontime = r(120, 1);
        let rec_tolerated = r(95, 2);
        let rec_late = r(70, 3);

        let item1 = route_record(rec_ontime.clone(), 100, 10, LatePolicy::SideOutput);
        assert_eq!(item1, SideOutputItem::Main(rec_ontime));

        let item2 = route_record(rec_tolerated.clone(), 100, 10, LatePolicy::SideOutput);
        assert_eq!(item2, SideOutputItem::Main(rec_tolerated));

        let item3 = route_record(rec_late.clone(), 100, 10, LatePolicy::SideOutput);
        assert_eq!(item3, SideOutputItem::Late(rec_late.clone()));

        let item4 = route_record(rec_late.clone(), 100, 10, LatePolicy::Drop);
        assert_eq!(item4, SideOutputItem::Dropped(rec_late));
    }

    #[test]
    fn side_output_result_constructors_and_helpers() {
        let single_late = SideOutputResult::Late(r(50, 1));
        assert_eq!(single_late.late.len(), 1);
        assert_eq!(single_late.main.len(), 0);
        assert_eq!(single_late.dropped, 0);

        let single_main = SideOutputResult::Main(r(100, 2));
        assert_eq!(single_main.main.len(), 1);
        assert_eq!(single_main.late.len(), 0);

        let single_drop: SideOutputResult<&'static str, i64> = SideOutputResult::Dropped();
        assert_eq!(single_drop.dropped, 1);

        let mut res = SideOutputResult::new();
        assert!(res.is_empty());
        res.append_item(SideOutputItem::Main(r(100, 3)));
        res.append_item(SideOutputItem::Late(r(40, 4)));
        res.append_item(SideOutputItem::Dropped(r(30, 5)));
        assert_eq!(res.total(), 3);
        assert_eq!(res.main.len(), 1);
        assert_eq!(res.late.len(), 1);
        assert_eq!(res.dropped, 1);

        let (main, late, dropped) = res.split();
        assert_eq!(main.len(), 1);
        assert_eq!(late.len(), 1);
        assert_eq!(dropped, 1);
    }

    #[test]
    fn defensive_against_negative_params() {
        // max_out_of_orderness < 0 deve ser tratado como 0
        // allowed_lateness < 0 deve ser tratado como 0
        let res = route_late_bounded(vec![r(100, 0), r(90, 1)], -5, -10, LatePolicy::SideOutput);
        // Após 100: WM = 100.
        // 90 é late frente a 100, lateness clamped a 0 -> vai para late.
        assert_eq!(res.main.len(), 1);
        assert_eq!(res.late, vec![r(90, 1)]);
    }
}
