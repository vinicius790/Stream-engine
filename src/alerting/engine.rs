//! Motor de alertas: ciclo de vida, deduplicação, supressão, silêncios,
//! escalonamento e estado limitado.

use std::collections::BTreeMap;

use super::error::{AlertError, Result};
use super::rule::{CondState, Rule};
use super::silence::{Matcher, Silence};
use super::{Labels, MetricEvent};

/// Fase do ciclo de vida de um alerta (por regra e chave).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Phase {
    /// Condição inativa.
    #[default]
    Inactive,
    /// Condição ativa desde `since`, aguardando a duração `for`.
    Pending {
        /// Instante em que a condição foi vista ativa pela primeira vez.
        since: u64,
    },
    /// Alerta disparado desde `since`.
    Firing {
        /// Instante do disparo.
        since: u64,
    },
}

/// Tipo de notificação emitida.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotificationKind {
    /// O alerta passou a `Firing`.
    Firing,
    /// O alerta subiu de nível de escalonamento.
    Escalated,
    /// O alerta foi resolvido.
    Resolved,
}

/// Notificação produzida pelo motor.
#[derive(Debug, Clone, PartialEq)]
pub struct Notification {
    /// Nome da regra.
    pub rule: String,
    /// Chave do alerta.
    pub key: String,
    /// Tipo da notificação.
    pub kind: NotificationKind,
    /// Nível de escalonamento vigente (0 = sem escalonamento).
    pub level: u8,
    /// Instante lógico da emissão.
    pub at: u64,
    /// Rótulos do evento, da regra e `alertname`/`key`.
    pub labels: Labels,
}

/// Política de despejo quando o limite de chaves é atingido.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum EvictionPolicy {
    /// Despeja o estado menos recentemente atualizado.
    Lru,
    /// Despeja o estado mais antigo (por criação).
    Fifo,
    /// Como `Lru`, mas prefere estados que não estão em `Firing`.
    #[default]
    IdleFirst,
    /// Não despeja: rejeita eventos que criariam novos estados.
    Reject,
}

/// Limites e parâmetros do motor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineConfig {
    /// Máximo de estados (regra, chave) rastreados.
    pub max_keys: usize,
    /// Política de despejo.
    pub eviction: EvictionPolicy,
    /// Máximo de silêncios simultâneos.
    pub max_silences: usize,
    /// Máximo de amostras por janela de taxa (>= 2).
    pub max_samples: usize,
    /// Tamanho máximo da chave, em bytes.
    pub max_key_len: usize,
    /// Máximo de rótulos por evento.
    pub max_labels: usize,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            max_keys: 10_000,
            eviction: EvictionPolicy::default(),
            max_silences: 1_024,
            max_samples: 256,
            max_key_len: 256,
            max_labels: 32,
        }
    }
}

impl EngineConfig {
    fn validate(&self) -> Result<()> {
        if self.max_keys == 0
            || self.max_silences == 0
            || self.max_key_len == 0
            || self.max_labels == 0
        {
            return Err(AlertError::InvalidConfig("limites devem ser > 0".into()));
        }
        if self.max_samples < 2 {
            return Err(AlertError::InvalidConfig(
                "max_samples deve ser >= 2".into(),
            ));
        }
        Ok(())
    }
}

/// Contadores de operação do motor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct EngineStats {
    /// Eventos aceitos.
    pub events: u64,
    /// Transições para `Firing`.
    pub fired: u64,
    /// Resoluções notificadas.
    pub resolved: u64,
    /// Subidas de nível de escalonamento.
    pub escalations: u64,
    /// Disparos descartados pela deduplicação.
    pub deduplicated: u64,
    /// Disparos descartados pela supressão por regra.
    pub suppressed: u64,
    /// Notificações descartadas por silêncios.
    pub silenced: u64,
    /// Notificações efetivamente emitidas.
    pub emitted: u64,
    /// Estados despejados.
    pub evicted: u64,
    /// Estados em `Firing` despejados (alertas perdidos).
    pub evicted_firing: u64,
    /// Eventos rejeitados por falta de espaço (política `Reject`).
    pub rejected: u64,
}

#[derive(Debug, Clone)]
struct Entry {
    conds: CondState,
    phase: Phase,
    level: u8,
    notified: bool,
    last_notified: Option<u64>,
    labels: Labels,
    touched: u64,
    created: u64,
}

struct Ctx<'a> {
    silences: &'a [Silence],
    rule_last: &'a mut [Option<u64>],
    stats: &'a mut EngineStats,
}

/// Motor de regras de alerta com tempo injetado.
#[derive(Debug, Clone)]
pub struct AlertEngine {
    config: EngineConfig,
    rules: Vec<Rule>,
    rule_last: Vec<Option<u64>>,
    entries: BTreeMap<(usize, String), Entry>,
    silences: Vec<Silence>,
    next_silence: u64,
    now: u64,
    seq: u64,
    stats: EngineStats,
}

fn labels_of(rule: &Rule, key: &str, entry: &Entry) -> Labels {
    let mut l = entry.labels.clone();
    l.extend(rule.labels.iter().map(|(k, v)| (k.clone(), v.clone())));
    l.insert("alertname".into(), rule.name.clone());
    l.insert("key".into(), key.to_string());
    l
}

fn is_silenced(silences: &[Silence], labels: &Labels, now: u64) -> bool {
    silences
        .iter()
        .any(|s| s.is_active(now) && s.matches(labels))
}

fn emit(
    out: &mut Vec<Notification>,
    ctx: &mut Ctx<'_>,
    n: (&Rule, &str, NotificationKind, u8, u64, Labels),
) {
    let (rule, key, kind, level, at, labels) = n;
    ctx.stats.emitted = ctx.stats.emitted.saturating_add(1);
    out.push(Notification {
        rule: rule.name.clone(),
        key: key.to_string(),
        kind,
        level,
        at,
        labels,
    });
}

/// Avalia um estado e aplica as transições do ciclo de vida.
fn drive(
    rule: &Rule,
    idx: usize,
    key: &str,
    entry: &mut Entry,
    now: u64,
    ctx: &mut Ctx<'_>,
    out: &mut Vec<Notification>,
) {
    let active = entry.conds.is_active(&rule.condition, now);
    match (entry.phase, active) {
        (Phase::Inactive, true) => {
            if rule.for_ms == 0 {
                fire(rule, idx, key, entry, now, ctx, out);
            } else {
                entry.phase = Phase::Pending { since: now };
            }
        }
        (Phase::Pending { since }, true) => {
            if now.saturating_sub(since) >= rule.for_ms {
                fire(rule, idx, key, entry, now, ctx, out);
            }
        }
        (Phase::Pending { .. }, false) => entry.phase = Phase::Inactive,
        (Phase::Firing { .. }, false) => {
            if entry.notified {
                ctx.stats.resolved = ctx.stats.resolved.saturating_add(1);
                let l = labels_of(rule, key, entry);
                emit(
                    out,
                    ctx,
                    (rule, key, NotificationKind::Resolved, entry.level, now, l),
                );
            }
            entry.phase = Phase::Inactive;
            entry.level = 0;
            entry.notified = false;
        }
        (Phase::Firing { since }, true) => {
            let elapsed = now.saturating_sub(since);
            let step = rule.escalation.iter().rev().find(|s| elapsed >= s.after_ms);
            if let Some(step) = step {
                if step.level > entry.level {
                    entry.level = step.level;
                    ctx.stats.escalations = ctx.stats.escalations.saturating_add(1);
                    let l = labels_of(rule, key, entry);
                    if is_silenced(ctx.silences, &l, now) {
                        ctx.stats.silenced = ctx.stats.silenced.saturating_add(1);
                    } else {
                        let kind = NotificationKind::Escalated;
                        emit(out, ctx, (rule, key, kind, step.level, now, l));
                    }
                }
            }
        }
        (Phase::Inactive, false) => {}
    }
}

/// Transição para `Firing`, aplicando deduplicação, supressão e silêncios.
fn fire(
    rule: &Rule,
    idx: usize,
    key: &str,
    entry: &mut Entry,
    now: u64,
    ctx: &mut Ctx<'_>,
    out: &mut Vec<Notification>,
) {
    entry.phase = Phase::Firing { since: now };
    entry.level = 0;
    entry.notified = false;
    ctx.stats.fired = ctx.stats.fired.saturating_add(1);
    let recent = |t: Option<u64>, win: u64| t.is_some_and(|t| now.saturating_sub(t) < win);
    if recent(entry.last_notified, rule.dedup_window_ms) {
        ctx.stats.deduplicated = ctx.stats.deduplicated.saturating_add(1);
        return;
    }
    if recent(ctx.rule_last[idx], rule.suppress_ms) {
        ctx.stats.suppressed = ctx.stats.suppressed.saturating_add(1);
        return;
    }
    let labels = labels_of(rule, key, entry);
    if is_silenced(ctx.silences, &labels, now) {
        ctx.stats.silenced = ctx.stats.silenced.saturating_add(1);
        return;
    }
    entry.notified = true;
    entry.last_notified = Some(now);
    ctx.rule_last[idx] = Some(now);
    emit(
        out,
        ctx,
        (rule, key, NotificationKind::Firing, 0, now, labels),
    );
}

impl AlertEngine {
    /// Cria um motor validando a configuração.
    pub fn new(config: EngineConfig) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            config,
            rules: Vec::new(),
            rule_last: Vec::new(),
            entries: BTreeMap::new(),
            silences: Vec::new(),
            next_silence: 1,
            now: 0,
            seq: 0,
            stats: EngineStats::default(),
        })
    }

    /// Registra uma regra validada; nomes devem ser únicos.
    pub fn add_rule(&mut self, rule: Rule) -> Result<()> {
        rule.validate()?;
        if self.rules.iter().any(|r| r.name == rule.name) {
            return Err(AlertError::DuplicateRule(rule.name));
        }
        self.rules.push(rule);
        self.rule_last.push(None);
        Ok(())
    }

    /// Agenda um silêncio e devolve seu identificador.
    pub fn add_silence(
        &mut self,
        matchers: Vec<Matcher>,
        starts_at: u64,
        ends_at: u64,
        comment: &str,
    ) -> Result<u64> {
        if matchers.is_empty() {
            return Err(AlertError::InvalidSilence("sem casadores".into()));
        }
        if ends_at <= starts_at {
            return Err(AlertError::InvalidSilence("fim deve ser > início".into()));
        }
        let now = self.now;
        self.silences.retain(|s| s.ends_at > now);
        if self.silences.len() >= self.config.max_silences {
            return Err(AlertError::InvalidSilence(
                "limite de silêncios atingido".into(),
            ));
        }
        let id = self.next_silence;
        self.next_silence = self.next_silence.saturating_add(1);
        self.silences.push(Silence {
            id,
            matchers,
            starts_at,
            ends_at,
            comment: comment.to_string(),
        });
        Ok(id)
    }

    /// Remove um silêncio; devolve `true` se existia.
    pub fn remove_silence(&mut self, id: u64) -> bool {
        let before = self.silences.len();
        self.silences.retain(|s| s.id != id);
        self.silences.len() != before
    }

    /// Silêncios atualmente registrados.
    pub fn silences(&self) -> &[Silence] {
        &self.silences
    }

    fn check_event(&self, ev: &MetricEvent) -> Result<()> {
        if !ev.value.is_finite() {
            return Err(AlertError::InvalidEvent("valor não finito".into()));
        }
        if ev.key.is_empty() || ev.key.len() > self.config.max_key_len {
            return Err(AlertError::InvalidEvent(
                "chave vazia ou grande demais".into(),
            ));
        }
        if ev.labels.len() > self.config.max_labels {
            return Err(AlertError::InvalidEvent("rótulos demais".into()));
        }
        Ok(())
    }

    fn evict_one(&mut self) {
        let policy = self.config.eviction;
        let victim = self
            .entries
            .iter()
            .min_by_key(|(_, e)| match policy {
                EvictionPolicy::Fifo => (0u8, e.created),
                EvictionPolicy::IdleFirst => {
                    (u8::from(matches!(e.phase, Phase::Firing { .. })), e.touched)
                }
                _ => (0u8, e.touched),
            })
            .map(|(k, _)| k.clone());
        if let Some(k) = victim {
            if let Some(e) = self.entries.remove(&k) {
                self.stats.evicted = self.stats.evicted.saturating_add(1);
                if matches!(e.phase, Phase::Firing { .. }) {
                    self.stats.evicted_firing = self.stats.evicted_firing.saturating_add(1);
                }
            }
        }
    }

    /// Processa um evento e devolve as notificações geradas.
    pub fn observe(&mut self, ev: &MetricEvent) -> Result<Vec<Notification>> {
        self.check_event(ev)?;
        self.stats.events = self.stats.events.saturating_add(1);
        self.now = self.now.max(ev.ts);
        let now = self.now;
        let mut out = Vec::new();
        for idx in 0..self.rules.len() {
            if !self.rules[idx].condition.uses_metric(&ev.metric) {
                continue;
            }
            let k = (idx, ev.key.clone());
            if !self.entries.contains_key(&k) {
                if self.entries.len() >= self.config.max_keys {
                    if self.config.eviction == EvictionPolicy::Reject {
                        self.stats.rejected = self.stats.rejected.saturating_add(1);
                        continue;
                    }
                    self.evict_one();
                }
                self.seq = self.seq.saturating_add(1);
                let entry = Entry {
                    conds: CondState::new(&self.rules[idx].condition),
                    phase: Phase::Inactive,
                    level: 0,
                    notified: false,
                    last_notified: None,
                    labels: Labels::new(),
                    touched: self.seq,
                    created: self.seq,
                };
                self.entries.insert(k.clone(), entry);
            }
            self.seq = self.seq.saturating_add(1);
            let seq = self.seq;
            let max_samples = self.config.max_samples;
            let rule = &self.rules[idx];
            let mut ctx = Ctx {
                silences: &self.silences,
                rule_last: &mut self.rule_last,
                stats: &mut self.stats,
            };
            if let Some(entry) = self.entries.get_mut(&k) {
                entry.touched = seq;
                entry.labels.clone_from(&ev.labels);
                entry
                    .conds
                    .observe(&rule.condition, &ev.metric, ev.value, ev.ts, max_samples);
                drive(rule, idx, &ev.key, entry, now, &mut ctx, &mut out);
            }
        }
        Ok(out)
    }

    /// Avança o tempo lógico (watermark) e reavalia todos os estados.
    /// Valores menores que o tempo atual são ignorados (o tempo não regride).
    pub fn advance(&mut self, now: u64) -> Vec<Notification> {
        self.now = self.now.max(now);
        let now = self.now;
        self.silences.retain(|s| s.ends_at > now);
        let mut out = Vec::new();
        let mut ctx = Ctx {
            silences: &self.silences,
            rule_last: &mut self.rule_last,
            stats: &mut self.stats,
        };
        for ((idx, key), entry) in self.entries.iter_mut() {
            drive(&self.rules[*idx], *idx, key, entry, now, &mut ctx, &mut out);
        }
        out
    }

    /// Tempo lógico atual.
    pub fn now(&self) -> u64 {
        self.now
    }

    /// Quantidade de estados (regra, chave) rastreados.
    pub fn tracked_keys(&self) -> usize {
        self.entries.len()
    }

    /// Fase atual de um alerta, se rastreado.
    pub fn phase_of(&self, rule: &str, key: &str) -> Option<Phase> {
        let idx = self.rules.iter().position(|r| r.name == rule)?;
        self.entries.get(&(idx, key.to_string())).map(|e| e.phase)
    }

    /// Nível de escalonamento atual de um alerta, se rastreado.
    pub fn level_of(&self, rule: &str, key: &str) -> Option<u8> {
        let idx = self.rules.iter().position(|r| r.name == rule)?;
        self.entries.get(&(idx, key.to_string())).map(|e| e.level)
    }

    /// Contadores acumulados.
    pub fn stats(&self) -> EngineStats {
        self.stats
    }
}

#[cfg(test)]
mod tests {
    use super::super::rule::Condition;
    use super::super::silence::MatchOp;
    use super::*;

    fn hot() -> Rule {
        Rule::new(
            "hot",
            Condition::Threshold {
                metric: "cpu".into(),
                fire_above: 80.0,
                resolve_below: 60.0,
            },
        )
    }

    fn ev(key: &str, v: f64, ts: u64) -> MetricEvent {
        MetricEvent::new(key, "cpu", v, ts)
    }

    fn engine(rule: Rule) -> AlertEngine {
        let mut e = AlertEngine::new(EngineConfig::default()).unwrap();
        e.add_rule(rule).unwrap();
        e
    }

    #[test]
    fn config_and_rule_errors() {
        let bad = EngineConfig {
            max_keys: 0,
            ..EngineConfig::default()
        };
        assert!(AlertEngine::new(bad).is_err());
        let bad = EngineConfig {
            max_samples: 1,
            ..EngineConfig::default()
        };
        assert!(AlertEngine::new(bad).is_err());
        let mut e = engine(hot());
        assert_eq!(
            e.add_rule(hot()),
            Err(AlertError::DuplicateRule("hot".into()))
        );
    }

    #[test]
    fn event_validation() {
        let mut e = engine(hot());
        assert!(e.observe(&ev("a", f64::NAN, 1)).is_err());
        assert!(e.observe(&ev("a", f64::INFINITY, 1)).is_err());
        assert!(e.observe(&ev("", 1.0, 1)).is_err());
        assert!(e.observe(&ev(&"x".repeat(1000), 1.0, 1)).is_err());
        assert_eq!(e.stats().events, 0);
    }

    #[test]
    fn fire_and_resolve_lifecycle() {
        let mut e = engine(hot());
        assert!(e.observe(&ev("a", 70.0, 1)).unwrap().is_empty());
        assert_eq!(e.phase_of("hot", "a"), Some(Phase::Inactive));
        let n = e.observe(&ev("a", 90.0, 2)).unwrap();
        assert_eq!(n.len(), 1);
        assert_eq!(n[0].kind, NotificationKind::Firing);
        assert_eq!(
            n[0].labels.get("alertname").map(String::as_str),
            Some("hot")
        );
        assert_eq!(e.phase_of("hot", "a"), Some(Phase::Firing { since: 2 }));
        assert!(e.observe(&ev("a", 70.0, 3)).unwrap().is_empty());
        let n = e.observe(&ev("a", 50.0, 4)).unwrap();
        assert_eq!(n[0].kind, NotificationKind::Resolved);
        assert_eq!(e.phase_of("hot", "a"), Some(Phase::Inactive));
        assert_eq!(e.phase_of("nope", "a"), None);
    }

    #[test]
    fn pending_then_firing_or_cancel() {
        let mut e = engine(hot().with_for(100));
        assert!(e.observe(&ev("a", 90.0, 0)).unwrap().is_empty());
        assert_eq!(e.phase_of("hot", "a"), Some(Phase::Pending { since: 0 }));
        assert!(e.advance(99).is_empty());
        let n = e.advance(100);
        assert_eq!(n.len(), 1);
        assert_eq!(e.phase_of("hot", "a"), Some(Phase::Firing { since: 100 }));

        e.observe(&ev("b", 90.0, 200)).unwrap();
        assert!(e.observe(&ev("b", 10.0, 250)).unwrap().is_empty());
        assert_eq!(e.phase_of("hot", "b"), Some(Phase::Inactive));
        assert!(e.advance(1000).iter().all(|n| n.key != "b"));
    }

    #[test]
    fn time_never_regresses() {
        let mut e = engine(hot());
        e.advance(500);
        e.advance(100);
        assert_eq!(e.now(), 500);
        e.observe(&ev("a", 1.0, 10)).unwrap();
        assert_eq!(e.now(), 500);
    }

    #[test]
    fn silence_validation_and_limits() {
        let mut e = AlertEngine::new(EngineConfig {
            max_silences: 1,
            ..EngineConfig::default()
        })
        .unwrap();
        let m = || vec![Matcher::new("a", MatchOp::Eq, "b")];
        assert!(e.add_silence(vec![], 0, 10, "").is_err());
        assert!(e.add_silence(m(), 10, 10, "").is_err());
        let id = e.add_silence(m(), 0, 10, "x").unwrap();
        assert!(e.add_silence(m(), 0, 10, "y").is_err());
        assert!(e.remove_silence(id));
        assert!(!e.remove_silence(id));
        assert!(e.add_silence(m(), 0, 10, "z").is_ok());
        e.advance(10); // expira e é podado
        assert!(e.silences().is_empty());
    }

    #[test]
    fn eviction_policies() {
        let cfg = |p| EngineConfig {
            max_keys: 2,
            eviction: p,
            ..EngineConfig::default()
        };
        let run = |p, rule: Rule| {
            let mut e = AlertEngine::new(cfg(p)).unwrap();
            e.add_rule(rule).unwrap();
            e.observe(&ev("k1", 90.0, 1)).unwrap();
            e.observe(&ev("k2", 10.0, 2)).unwrap();
            e.observe(&ev("k1", 90.0, 3)).unwrap();
            e.observe(&ev("k3", 10.0, 4)).unwrap();
            e
        };
        let e = run(EvictionPolicy::Lru, hot());
        assert_eq!(e.phase_of("hot", "k2"), None);
        assert!(e.phase_of("hot", "k1").is_some());
        let e = run(EvictionPolicy::Fifo, hot());
        assert_eq!(e.phase_of("hot", "k1"), None);
        assert_eq!(e.stats().evicted_firing, 1);
        let e = run(EvictionPolicy::Reject, hot());
        assert_eq!(e.phase_of("hot", "k3"), None);
        assert_eq!(e.stats().rejected, 1);
        assert_eq!(e.tracked_keys(), 2);
    }
}
