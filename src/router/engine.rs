//! O roteador: assinaturas, publicação, filas por assinante e retidas.
//!
//! Fluxo de uma publicação:
//! 1. valida o tópico e o tamanho do payload;
//! 2. guarda (ou apaga) a retida, se pedido;
//! 3. consulta a trie e obtém as assinaturas cujo filtro casa;
//! 4. aplica os predicados de conteúdo;
//! 5. escolhe um membro por grupo compartilhado (round-robin) e deduplica por
//!    assinante: cada assinante recebe no máximo uma cópia por mensagem;
//! 6. enfileira nas filas limitadas, aplicando a política de estouro de cada
//!    fila, e atualiza as métricas.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use serde_json::Value;

use super::error::{Result, RouterError};
use super::message::{estimate_payload_size, Delivery, Message, SubscriptionId};
use super::metrics::{bump, RouterMetrics};
use super::predicate::Predicate;
use super::queue::{BoundedQueue, PushOutcome, QueueConfig, QueueStats};
use super::retained::RetainedStore;
use super::topic::{parse_subscription, Filter, Topic, TopicLimits, SHARE_PREFIX};
use super::trie::Trie;

/// Tamanho máximo, em bytes, do nome de um assinante.
pub const MAX_SUBSCRIBER_NAME: usize = 256;

/// Configuração e limites do roteador.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RouterConfig {
    /// Limites de tamanho de tópicos e filtros.
    pub limits: TopicLimits,
    /// Máximo de assinantes registrados.
    pub max_subscribers: usize,
    /// Máximo de assinaturas ativas (somadas todas).
    pub max_subscriptions: usize,
    /// Maior capacidade de fila que um assinante pode pedir.
    pub max_queue_capacity: usize,
    /// Máximo de tópicos com mensagem retida (`0` desliga a retenção).
    pub max_retained: usize,
    /// Tamanho máximo estimado do payload, em bytes.
    pub max_payload_bytes: usize,
}

impl Default for RouterConfig {
    fn default() -> Self {
        Self {
            limits: TopicLimits::default(),
            max_subscribers: 10_000,
            max_subscriptions: 100_000,
            max_queue_capacity: 65_536,
            max_retained: 10_000,
            max_payload_bytes: 1 << 20,
        }
    }
}

impl RouterConfig {
    /// Verifica se todos os limites são utilizáveis.
    pub fn validate(&self) -> Result<()> {
        self.limits.validate()?;
        for (name, value) in [
            ("max_subscribers", self.max_subscribers),
            ("max_subscriptions", self.max_subscriptions),
            ("max_queue_capacity", self.max_queue_capacity),
            ("max_payload_bytes", self.max_payload_bytes),
        ] {
            if value == 0 {
                return Err(RouterError::InvalidConfig(format!("{name} deve ser >= 1")));
            }
        }
        Ok(())
    }
}

/// Opções de uma assinatura.
#[derive(Debug, Clone, PartialEq)]
pub struct SubscribeOptions {
    /// Predicado de conteúdo opcional sobre o payload.
    pub predicate: Option<Predicate>,
    /// Entregar as retidas que casam logo após assinar (padrão: sim; nunca
    /// ocorre em assinaturas compartilhadas).
    pub send_retained: bool,
}

impl Default for SubscribeOptions {
    fn default() -> Self {
        Self {
            predicate: None,
            send_retained: true,
        }
    }
}

impl SubscribeOptions {
    /// Opções padrão: sem predicado e com entrega de retidas.
    pub fn new() -> Self {
        Self::default()
    }

    /// Define o predicado de conteúdo.
    pub fn with_predicate(mut self, predicate: Predicate) -> Self {
        self.predicate = Some(predicate);
        self
    }

    /// Não entrega retidas ao assinar.
    pub fn without_retained(mut self) -> Self {
        self.send_retained = false;
        self
    }
}

/// Resumo do que uma publicação provocou.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PublishReport {
    /// Número de sequência da mensagem.
    pub seq: u64,
    /// Assinantes distintos selecionados como destino.
    pub matched: usize,
    /// Destinos em cuja fila a mensagem entrou.
    pub delivered: usize,
    /// Itens antigos descartados nas filas por estouro.
    pub dropped_oldest: usize,
    /// Destinos em que a mensagem nova foi descartada por estouro.
    pub dropped_newest: usize,
    /// Assinantes cuja fila recusou a mensagem (política `Reject`).
    pub rejected: Vec<String>,
    /// A retida do tópico foi guardada.
    pub retained_stored: bool,
    /// A retida do tópico foi apagada (publicação retida com `null`).
    pub retained_cleared: bool,
    /// Retidas de outros tópicos despejadas pelo teto.
    pub retained_evicted: usize,
}

/// Descrição de uma assinatura existente.
#[derive(Debug, Clone, PartialEq)]
pub struct SubscriptionInfo {
    /// Identificador da assinatura.
    pub id: SubscriptionId,
    /// Assinante dono.
    pub subscriber: String,
    /// Texto original da assinatura (inclui `$share/<grupo>/` se houver).
    pub filter: String,
    /// Grupo compartilhado, se houver.
    pub group: Option<String>,
    /// Predicado de conteúdo, se houver.
    pub predicate: Option<Predicate>,
}

#[derive(Debug, Clone)]
struct Sub {
    subscriber: Arc<str>,
    raw: String,
    filter: Filter,
    group: Option<u64>,
    predicate: Option<Predicate>,
}

#[derive(Debug, Clone)]
struct SubscriberState {
    queue: BoundedQueue<Delivery>,
    by_raw: BTreeMap<String, SubscriptionId>,
}

#[derive(Debug, Clone)]
struct SharedGroup {
    name: String,
    filter: String,
    members: Vec<SubscriptionId>,
    cursor: usize,
}

#[derive(Debug, Clone)]
struct Target {
    subscriber: Arc<str>,
    subscription: SubscriptionId,
    shared: bool,
}

#[derive(Debug, Default)]
struct Plan {
    targets: Vec<Target>,
    cursors: Vec<(u64, usize)>,
    candidates: u64,
    filtered: u64,
    deduplicated: u64,
}

fn passes(sub: &Sub, payload: Option<&Value>) -> bool {
    match (&sub.predicate, payload) {
        (Some(p), Some(v)) => p.eval(v),
        _ => true,
    }
}

/// Registra o destino de `sub`; `false` se o assinante já era destino.
fn add_target(
    chosen: &mut BTreeMap<Arc<str>, Target>,
    sub: &Sub,
    id: SubscriptionId,
    shared: bool,
) -> bool {
    match chosen.entry(Arc::clone(&sub.subscriber)) {
        Entry::Occupied(_) => false,
        Entry::Vacant(slot) => {
            slot.insert(Target {
                subscriber: Arc::clone(&sub.subscriber),
                subscription: id,
                shared,
            });
            true
        }
    }
}

/// Contabiliza o resultado de um `push`; `true` se a mensagem entrou na fila.
fn account(metrics: &mut RouterMetrics, outcome: &Result<PushOutcome>, retained: bool) -> bool {
    let entered = |m: &mut RouterMetrics| {
        if retained {
            bump(&mut m.retained_delivered, 1);
        } else {
            bump(&mut m.delivered, 1);
        }
    };
    match outcome {
        Ok(PushOutcome::Enqueued) => {
            entered(metrics);
            true
        }
        Ok(PushOutcome::EvictedOldest) => {
            entered(metrics);
            bump(&mut metrics.dropped_oldest, 1);
            true
        }
        Ok(PushOutcome::DroppedNewest) => {
            bump(&mut metrics.dropped_newest, 1);
            false
        }
        Err(_) => {
            bump(&mut metrics.rejected, 1);
            false
        }
    }
}

/// Roteador de mensagens por conteúdo e tópico (publicação/assinatura).
///
/// Todo o estado é limitado pela [`RouterConfig`]. O roteador é puramente
/// determinístico: o tempo vem de quem publica e as escolhas de
/// round-robin dependem só da ordem das operações.
#[derive(Debug, Clone)]
pub struct Router {
    config: RouterConfig,
    trie: Trie<SubscriptionId>,
    subs: HashMap<SubscriptionId, Sub>,
    subscribers: HashMap<Arc<str>, SubscriberState>,
    groups: HashMap<u64, SharedGroup>,
    group_index: HashMap<(String, String), u64>,
    retained: RetainedStore,
    next_sub: u64,
    next_group: u64,
    next_seq: u64,
    metrics: RouterMetrics,
}

impl Default for Router {
    fn default() -> Self {
        Self::build(RouterConfig::default())
    }
}

impl Router {
    /// Cria um roteador validando a configuração.
    pub fn new(config: RouterConfig) -> Result<Self> {
        config.validate()?;
        Ok(Self::build(config))
    }

    fn build(config: RouterConfig) -> Self {
        Self {
            config,
            trie: Trie::new(),
            subs: HashMap::new(),
            subscribers: HashMap::new(),
            groups: HashMap::new(),
            group_index: HashMap::new(),
            retained: RetainedStore::new(config.max_retained),
            next_sub: 1,
            next_group: 1,
            next_seq: 0,
            metrics: RouterMetrics::default(),
        }
    }

    /// Configuração em uso.
    pub fn config(&self) -> &RouterConfig {
        &self.config
    }

    fn state(&self, subscriber: &str) -> Result<&SubscriberState> {
        self.subscribers
            .get(subscriber)
            .ok_or_else(|| RouterError::UnknownSubscriber(subscriber.to_string()))
    }

    fn state_mut(&mut self, subscriber: &str) -> Result<&mut SubscriberState> {
        self.subscribers
            .get_mut(subscriber)
            .ok_or_else(|| RouterError::UnknownSubscriber(subscriber.to_string()))
    }

    /// Registra um assinante com sua fila limitada.
    pub fn register(&mut self, subscriber: &str, queue: QueueConfig) -> Result<()> {
        if subscriber.is_empty()
            || subscriber.len() > MAX_SUBSCRIBER_NAME
            || subscriber.contains('\0')
        {
            return Err(RouterError::InvalidSubscriber(format!("{subscriber:?}")));
        }
        if self.subscribers.contains_key(subscriber) {
            return Err(RouterError::SubscriberExists(subscriber.to_string()));
        }
        let queue = BoundedQueue::new(queue)?;
        if queue.capacity() > self.config.max_queue_capacity {
            return Err(RouterError::LimitExceeded {
                what: "capacidade da fila",
                max: self.config.max_queue_capacity,
            });
        }
        if self.subscribers.len() >= self.config.max_subscribers {
            return Err(RouterError::LimitExceeded {
                what: "assinantes",
                max: self.config.max_subscribers,
            });
        }
        self.subscribers.insert(
            Arc::from(subscriber),
            SubscriberState {
                queue,
                by_raw: BTreeMap::new(),
            },
        );
        Ok(())
    }

    /// Remove um assinante, suas assinaturas e sua fila.
    ///
    /// Devolve quantas mensagens ainda estavam na fila (descartadas).
    pub fn unregister(&mut self, subscriber: &str) -> Result<usize> {
        let ids = self.subscriptions_of(subscriber)?;
        for id in ids {
            self.unsubscribe(id)?;
        }
        Ok(self
            .subscribers
            .remove(subscriber)
            .map_or(0, |state| state.queue.len()))
    }

    /// Nomes dos assinantes registrados, em ordem alfabética.
    pub fn subscribers(&self) -> Vec<String> {
        let mut names: Vec<String> = self.subscribers.keys().map(|k| k.to_string()).collect();
        names.sort_unstable();
        names
    }

    /// Cria (ou atualiza) uma assinatura.
    ///
    /// `filter` aceita curingas `+`/`#` e a forma `$share/<grupo>/<filtro>`.
    /// Assinar de novo o mesmo texto pelo mesmo assinante é idempotente:
    /// devolve o mesmo id e substitui o predicado. Ao assinar (sem grupo) as
    /// retidas que casam são enfileiradas, salvo `send_retained = false`.
    pub fn subscribe(
        &mut self,
        subscriber: &str,
        filter: &str,
        options: SubscribeOptions,
    ) -> Result<SubscriptionId> {
        let state = self.state(subscriber)?;
        let (group, parsed) = parse_subscription(filter, &self.config.limits)?;
        let SubscribeOptions {
            predicate,
            send_retained,
        } = options;
        if let Some(p) = &predicate {
            p.validate()?;
        }
        let shared = group.is_some();
        let id = match state.by_raw.get(filter).copied() {
            Some(id) => {
                if let Some(sub) = self.subs.get_mut(&id) {
                    sub.predicate = predicate;
                }
                id
            }
            None => self.insert_subscription(subscriber, filter, group, parsed, predicate)?,
        };
        bump(&mut self.metrics.subscribes, 1);
        if send_retained && !shared {
            self.send_retained(id);
        }
        Ok(id)
    }

    /// Atalho para `subscribe` com `$share/<grupo>/<filtro>`.
    pub fn subscribe_shared(
        &mut self,
        subscriber: &str,
        group: &str,
        filter: &str,
        options: SubscribeOptions,
    ) -> Result<SubscriptionId> {
        let raw = format!("{SHARE_PREFIX}{group}/{filter}");
        self.subscribe(subscriber, &raw, options)
    }

    fn insert_subscription(
        &mut self,
        subscriber: &str,
        raw: &str,
        group: Option<String>,
        filter: Filter,
        predicate: Option<Predicate>,
    ) -> Result<SubscriptionId> {
        if self.subs.len() >= self.config.max_subscriptions {
            return Err(RouterError::LimitExceeded {
                what: "assinaturas",
                max: self.config.max_subscriptions,
            });
        }
        let who: Arc<str> = match self.subscribers.get_key_value(subscriber) {
            Some((name, _)) => Arc::clone(name),
            None => return Err(RouterError::UnknownSubscriber(subscriber.to_string())),
        };
        let id = SubscriptionId(self.next_sub);
        let next_sub = self
            .next_sub
            .checked_add(1)
            .ok_or(RouterError::IdsExhausted)?;
        // Último passo falível: daqui em diante nada mais pode falhar.
        let group_id = match group {
            Some(name) => Some(self.join_group(name, filter.as_str(), id)?),
            None => None,
        };
        self.next_sub = next_sub;
        self.trie.insert(&filter, id);
        if let Some(state) = self.subscribers.get_mut(subscriber) {
            state.by_raw.insert(raw.to_string(), id);
        }
        self.subs.insert(
            id,
            Sub {
                subscriber: who,
                raw: raw.to_string(),
                filter,
                group: group_id,
                predicate,
            },
        );
        Ok(id)
    }

    fn join_group(&mut self, name: String, filter: &str, id: SubscriptionId) -> Result<u64> {
        let key = (name, filter.to_string());
        let gid = match self.group_index.get(&key) {
            Some(existing) => *existing,
            None => {
                let fresh = self.next_group;
                self.next_group = fresh.checked_add(1).ok_or(RouterError::IdsExhausted)?;
                self.groups.insert(
                    fresh,
                    SharedGroup {
                        name: key.0.clone(),
                        filter: key.1.clone(),
                        members: Vec::new(),
                        cursor: 0,
                    },
                );
                self.group_index.insert(key, fresh);
                fresh
            }
        };
        if let Some(group) = self.groups.get_mut(&gid) {
            group.members.push(id);
        }
        Ok(gid)
    }

    fn leave_group(&mut self, gid: u64, id: SubscriptionId) {
        let Some(group) = self.groups.get_mut(&gid) else {
            return;
        };
        if let Some(pos) = group.members.iter().position(|m| *m == id) {
            group.members.remove(pos);
            if pos < group.cursor {
                group.cursor = group.cursor.saturating_sub(1);
            }
            if group.cursor >= group.members.len() {
                group.cursor = 0;
            }
        }
        if group.members.is_empty() {
            let key = (group.name.clone(), group.filter.clone());
            self.groups.remove(&gid);
            self.group_index.remove(&key);
        }
    }

    /// Cancela uma assinatura e poda o índice.
    pub fn unsubscribe(&mut self, id: SubscriptionId) -> Result<()> {
        let sub = self
            .subs
            .remove(&id)
            .ok_or(RouterError::UnknownSubscription(id.get()))?;
        self.trie.remove_where(&sub.filter, |v| *v == id);
        if let Some(state) = self.subscribers.get_mut(&*sub.subscriber) {
            state.by_raw.remove(&sub.raw);
        }
        if let Some(gid) = sub.group {
            self.leave_group(gid, id);
        }
        bump(&mut self.metrics.unsubscribes, 1);
        Ok(())
    }

    /// Ids das assinaturas de um assinante, em ordem crescente.
    pub fn subscriptions_of(&self, subscriber: &str) -> Result<Vec<SubscriptionId>> {
        let mut ids: Vec<SubscriptionId> =
            self.state(subscriber)?.by_raw.values().copied().collect();
        ids.sort_unstable();
        Ok(ids)
    }

    /// Descreve uma assinatura, se existir.
    pub fn describe(&self, id: SubscriptionId) -> Option<SubscriptionInfo> {
        let sub = self.subs.get(&id)?;
        Some(SubscriptionInfo {
            id,
            subscriber: sub.subscriber.to_string(),
            filter: sub.raw.clone(),
            group: sub
                .group
                .and_then(|g| self.groups.get(&g))
                .map(|g| g.name.clone()),
            predicate: sub.predicate.clone(),
        })
    }

    /// Número de assinaturas ativas.
    pub fn subscription_count(&self) -> usize {
        self.subs.len()
    }

    /// Número de nós do índice de tópicos (útil para checar a poda).
    pub fn index_nodes(&self) -> usize {
        self.trie.node_count()
    }

    fn plan(&self, topic: &Topic, payload: Option<&Value>) -> Plan {
        let mut ids: Vec<SubscriptionId> = self.trie.matching(topic).into_iter().copied().collect();
        ids.sort_unstable();
        let mut plan = Plan {
            candidates: ids.len() as u64,
            ..Plan::default()
        };
        let mut chosen: BTreeMap<Arc<str>, Target> = BTreeMap::new();
        let mut groups: BTreeSet<u64> = BTreeSet::new();
        for id in ids {
            let Some(sub) = self.subs.get(&id) else {
                continue;
            };
            if let Some(gid) = sub.group {
                groups.insert(gid);
                continue;
            }
            if !passes(sub, payload) {
                plan.filtered = plan.filtered.saturating_add(1);
            } else if !add_target(&mut chosen, sub, id, false) {
                plan.deduplicated = plan.deduplicated.saturating_add(1);
            }
        }
        for gid in groups {
            let Some(group) = self.groups.get(&gid) else {
                continue;
            };
            let n = group.members.len();
            let mut picked = None;
            for k in 0..n {
                let idx = group.cursor.saturating_add(k) % n;
                let Some(id) = group.members.get(idx).copied() else {
                    continue;
                };
                let Some(sub) = self.subs.get(&id) else {
                    continue;
                };
                if passes(sub, payload) {
                    picked = Some((idx, id, sub));
                    break;
                }
                plan.filtered = plan.filtered.saturating_add(1);
            }
            if let Some((idx, id, sub)) = picked {
                plan.cursors.push((gid, idx.saturating_add(1) % n));
                if !add_target(&mut chosen, sub, id, true) {
                    plan.deduplicated = plan.deduplicated.saturating_add(1);
                }
            }
        }
        plan.targets = chosen.into_values().collect();
        plan
    }

    fn peek(&self, topic: &str, payload: Option<&Value>) -> Result<Vec<String>> {
        let topic = Topic::new(topic, &self.config.limits)?;
        let plan = self.plan(&topic, payload);
        Ok(plan
            .targets
            .iter()
            .map(|t| t.subscriber.to_string())
            .collect())
    }

    /// Assinantes que receberiam uma mensagem neste tópico, sem enfileirar.
    ///
    /// A lista é deduplicada e ordenada. Predicados de conteúdo são ignorados
    /// (não há payload) e cada grupo compartilhado contribui com o próximo
    /// membro, sem avançar o round-robin.
    pub fn match_topic(&self, topic: &str) -> Result<Vec<String>> {
        self.peek(topic, None)
    }

    /// Como [`Router::match_topic`], mas avaliando também os predicados
    /// de conteúdo contra `payload`.
    pub fn match_message(&self, topic: &str, payload: &Value) -> Result<Vec<String>> {
        self.peek(topic, Some(payload))
    }

    /// Publica uma mensagem e a entrega às filas dos assinantes que casam.
    ///
    /// `ts` é o instante lógico da publicação (injetado). Com `retain`, a
    /// mensagem vira a retida do tópico; um payload `null` retido apaga a
    /// retida (a mensagem `null` ainda é entregue aos assinantes ao vivo).
    /// Erros de validação não alteram o estado nem consomem sequência.
    pub fn publish(
        &mut self,
        topic: &str,
        payload: Value,
        retain: bool,
        ts: u64,
    ) -> Result<PublishReport> {
        let result = self.publish_inner(topic, payload, retain, ts);
        if result.is_err() {
            bump(&mut self.metrics.publish_errors, 1);
        }
        result
    }

    fn publish_inner(
        &mut self,
        topic: &str,
        payload: Value,
        retain: bool,
        ts: u64,
    ) -> Result<PublishReport> {
        let parsed = Topic::new(topic, &self.config.limits)?;
        let size = estimate_payload_size(&payload);
        if size > self.config.max_payload_bytes {
            return Err(RouterError::PayloadTooLarge {
                size,
                max: self.config.max_payload_bytes,
            });
        }
        let seq = self.next_seq;
        self.next_seq = seq.checked_add(1).ok_or(RouterError::IdsExhausted)?;
        let message = Arc::new(Message {
            seq,
            topic: topic.to_string(),
            payload,
            retain,
            ts,
        });
        bump(&mut self.metrics.published, 1);
        let mut report = PublishReport {
            seq,
            ..PublishReport::default()
        };
        if retain {
            self.apply_retain(&message, &mut report);
        }
        let plan = self.plan(&parsed, Some(&message.payload));
        bump(&mut self.metrics.matched, plan.candidates);
        bump(&mut self.metrics.deduplicated, plan.deduplicated);
        bump(&mut self.metrics.predicate_filtered, plan.filtered);
        for (gid, cursor) in &plan.cursors {
            if let Some(group) = self.groups.get_mut(gid) {
                group.cursor = *cursor;
            }
        }
        report.matched = plan.targets.len();
        if plan.targets.is_empty() {
            bump(&mut self.metrics.unroutable, 1);
        }
        self.deliver(&plan.targets, &message, &mut report);
        Ok(report)
    }

    fn apply_retain(&mut self, message: &Arc<Message>, report: &mut PublishReport) {
        if message.payload.is_null() {
            if self.retained.clear_topic(&message.topic) {
                report.retained_cleared = true;
                bump(&mut self.metrics.retained_cleared, 1);
            }
            return;
        }
        let set = self.retained.set(Arc::clone(message));
        if set.stored {
            report.retained_stored = true;
            bump(&mut self.metrics.retained_stored, 1);
        }
        report.retained_evicted = set.evicted;
        bump(&mut self.metrics.retained_evicted, set.evicted as u64);
    }

    fn deliver(&mut self, targets: &[Target], message: &Arc<Message>, report: &mut PublishReport) {
        for target in targets {
            let Some(state) = self.subscribers.get_mut(&*target.subscriber) else {
                continue;
            };
            let delivery = Delivery {
                message: Arc::clone(message),
                subscription: target.subscription,
                retained: false,
            };
            let outcome = state.queue.push(delivery);
            let entered = account(&mut self.metrics, &outcome, false);
            if entered && target.shared {
                bump(&mut self.metrics.shared_deliveries, 1);
            }
            match outcome {
                Ok(PushOutcome::Enqueued) => report.delivered += 1,
                Ok(PushOutcome::EvictedOldest) => {
                    report.delivered += 1;
                    report.dropped_oldest += 1;
                }
                Ok(PushOutcome::DroppedNewest) => report.dropped_newest += 1,
                Err(_) => report.rejected.push(target.subscriber.to_string()),
            }
        }
    }

    fn send_retained(&mut self, id: SubscriptionId) {
        let Some(sub) = self.subs.get(&id) else {
            return;
        };
        let Some(state) = self.subscribers.get_mut(&*sub.subscriber) else {
            return;
        };
        for message in self.retained.matching(&sub.filter) {
            if let Some(p) = &sub.predicate {
                if !p.eval(&message.payload) {
                    bump(&mut self.metrics.predicate_filtered, 1);
                    continue;
                }
            }
            let outcome = state.queue.push(Delivery {
                message,
                subscription: id,
                retained: true,
            });
            account(&mut self.metrics, &outcome, true);
        }
    }

    /// Retira a mensagem mais antiga da fila do assinante.
    pub fn poll(&mut self, subscriber: &str) -> Result<Option<Delivery>> {
        Ok(self.state_mut(subscriber)?.queue.pop())
    }

    /// Retira até `max` mensagens da fila, da mais antiga à mais nova.
    pub fn drain(&mut self, subscriber: &str, max: usize) -> Result<Vec<Delivery>> {
        Ok(self.state_mut(subscriber)?.queue.drain(max))
    }

    /// Mensagens aguardando na fila do assinante.
    pub fn pending(&self, subscriber: &str) -> Result<usize> {
        Ok(self.state(subscriber)?.queue.len())
    }

    /// Contadores da fila de um assinante.
    pub fn queue_stats(&self, subscriber: &str) -> Result<QueueStats> {
        Ok(self.state(subscriber)?.queue.stats())
    }

    /// Mensagem retida de um tópico exato.
    pub fn retained(&self, topic: &str) -> Option<&Arc<Message>> {
        self.retained.get(topic)
    }

    /// Número de tópicos com mensagem retida.
    pub fn retained_count(&self) -> usize {
        self.retained.len()
    }

    /// Apaga a retida de um tópico; `true` se existia.
    pub fn clear_retained(&mut self, topic: &str) -> bool {
        let cleared = self.retained.clear_topic(topic);
        if cleared {
            bump(&mut self.metrics.retained_cleared, 1);
        }
        cleared
    }

    /// Instantâneo das métricas (contadores e medidores).
    pub fn metrics(&self) -> RouterMetrics {
        let mut m = self.metrics;
        m.subscriptions = self.subs.len();
        m.subscribers = self.subscribers.len();
        m.retained_topics = self.retained.len();
        m.queued = self
            .subscribers
            .values()
            .fold(0usize, |acc, s| acc.saturating_add(s.queue.len()));
        m
    }
}

#[cfg(test)]
mod tests {
    use super::super::queue::OverflowPolicy;
    use super::*;
    use serde_json::json;

    fn router() -> Router {
        Router::new(RouterConfig::default()).expect("config")
    }

    fn add(r: &mut Router, name: &str) {
        r.register(name, QueueConfig::default()).expect("registro");
    }

    fn sub(r: &mut Router, who: &str, filter: &str) -> SubscriptionId {
        r.subscribe(who, filter, SubscribeOptions::default())
            .expect("assinatura")
    }

    fn put(r: &mut Router, topic: &str, v: Value) -> PublishReport {
        r.publish(topic, v, false, 0).expect("publicação")
    }

    fn payloads(r: &mut Router, who: &str) -> Vec<Value> {
        r.drain(who, usize::MAX)
            .expect("drain")
            .into_iter()
            .map(|d| d.message.payload.clone())
            .collect()
    }

    #[test]
    fn config_validation() {
        assert!(RouterConfig::default().validate().is_ok());
        for bad in [
            RouterConfig {
                max_subscribers: 0,
                ..RouterConfig::default()
            },
            RouterConfig {
                max_subscriptions: 0,
                ..RouterConfig::default()
            },
            RouterConfig {
                max_queue_capacity: 0,
                ..RouterConfig::default()
            },
            RouterConfig {
                max_payload_bytes: 0,
                ..RouterConfig::default()
            },
            RouterConfig {
                limits: TopicLimits {
                    max_len: 0,
                    max_levels: 1,
                },
                ..RouterConfig::default()
            },
        ] {
            assert!(matches!(
                Router::new(bad),
                Err(RouterError::InvalidConfig(_))
            ));
        }
        assert_eq!(Router::default().config(), &RouterConfig::default());
    }

    #[test]
    fn registration_rules() {
        let cfg = RouterConfig {
            max_subscribers: 2,
            max_queue_capacity: 8,
            ..RouterConfig::default()
        };
        let mut r = Router::new(cfg).expect("config");
        for bad in ["", "a\0b", &"x".repeat(MAX_SUBSCRIBER_NAME + 1)] {
            assert!(matches!(
                r.register(bad, QueueConfig::default()),
                Err(RouterError::InvalidSubscriber(_))
            ));
        }
        r.register("a", QueueConfig::new(8, OverflowPolicy::Reject))
            .expect("ok");
        assert_eq!(
            r.register("a", QueueConfig::default()),
            Err(RouterError::SubscriberExists("a".into()))
        );
        assert!(matches!(
            r.register("b", QueueConfig::new(0, OverflowPolicy::Reject)),
            Err(RouterError::InvalidConfig(_))
        ));
        assert_eq!(
            r.register("b", QueueConfig::new(9, OverflowPolicy::Reject)),
            Err(RouterError::LimitExceeded {
                what: "capacidade da fila",
                max: 8
            })
        );
        // `add` usa a fila padrão (256), acima do limite de 8 desta configuração.
        r.register("b", QueueConfig::new(8, OverflowPolicy::Reject))
            .expect("ok");
        assert_eq!(
            r.register("c", QueueConfig::new(1, OverflowPolicy::Reject)),
            Err(RouterError::LimitExceeded {
                what: "assinantes",
                max: 2
            })
        );
        assert_eq!(r.subscribers(), vec!["a".to_string(), "b".to_string()]);
    }

    #[test]
    fn subscribe_errors_leave_no_trace() {
        let mut r = router();
        assert!(matches!(
            r.subscribe("ghost", "a/b", SubscribeOptions::default()),
            Err(RouterError::UnknownSubscriber(_))
        ));
        add(&mut r, "alice");
        assert!(matches!(
            r.subscribe("alice", "a/#/b", SubscribeOptions::default()),
            Err(RouterError::InvalidFilter(_))
        ));
        assert!(matches!(
            r.subscribe("alice", "$share/g", SubscribeOptions::default()),
            Err(RouterError::InvalidFilter(_))
        ));
        let bad = SubscribeOptions::default().with_predicate(Predicate::exists(""));
        assert!(matches!(
            r.subscribe("alice", "a/b", bad),
            Err(RouterError::InvalidPredicate(_))
        ));
        assert_eq!(r.subscription_count(), 0);
        assert_eq!(r.index_nodes(), 0);
        assert_eq!(r.metrics().subscribes, 0);
    }

    #[test]
    fn basic_delivery_and_sequence() {
        let mut r = router();
        add(&mut r, "alice");
        add(&mut r, "bob");
        sub(&mut r, "alice", "sensors/+/temp");
        sub(&mut r, "bob", "sensors/#");
        let rep = put(&mut r, "sensors/room/temp", json!({"v": 1}));
        assert_eq!((rep.seq, rep.matched, rep.delivered), (0, 2, 2));
        let d = r.poll("alice").expect("ok").expect("entrega");
        assert_eq!(d.message.topic, "sensors/room/temp");
        assert!(!d.retained);
        assert!(r.poll("alice").expect("ok").is_none());
        let rep = put(&mut r, "sensors/room/hum", json!(1));
        assert_eq!((rep.seq, rep.matched), (1, 1));
        let rep = put(&mut r, "other", json!(1));
        assert_eq!((rep.seq, rep.matched, rep.delivered), (2, 0, 0));
        assert_eq!(r.metrics().unroutable, 1);
        assert_eq!(r.pending("bob"), Ok(2));
    }

    #[test]
    fn overlapping_filters_are_deduplicated_per_subscriber() {
        let mut r = router();
        add(&mut r, "alice");
        let i1 = sub(&mut r, "alice", "a/#");
        let i2 = sub(&mut r, "alice", "a/+");
        let i3 = sub(&mut r, "alice", "a/b");
        assert!(i1 < i2 && i2 < i3);
        assert_eq!(r.match_topic("a/b"), Ok(vec!["alice".to_string()]));
        let rep = put(&mut r, "a/b", json!(1));
        assert_eq!((rep.matched, rep.delivered), (1, 1));
        let d = r.poll("alice").expect("ok").expect("entrega");
        assert_eq!(d.subscription, i1);
        assert!(r.poll("alice").expect("ok").is_none());
        let m = r.metrics();
        assert_eq!((m.matched, m.deduplicated, m.delivered), (3, 2, 1));
    }

    #[test]
    fn system_topics_ignore_leading_wildcards() {
        let mut r = router();
        for n in ["all", "sys", "plus"] {
            add(&mut r, n);
        }
        sub(&mut r, "all", "#");
        sub(&mut r, "sys", "$SYS/#");
        sub(&mut r, "plus", "+/x");
        let rep = put(&mut r, "$SYS/x", json!(1));
        assert_eq!(rep.matched, 1);
        assert_eq!(r.pending("sys"), Ok(1));
        assert_eq!(r.pending("all"), Ok(0));
        assert_eq!(r.pending("plus"), Ok(0));
        let rep = put(&mut r, "a/x", json!(1));
        assert_eq!(rep.matched, 2);
        assert_eq!(r.match_topic("$SYS/x"), Ok(vec!["sys".to_string()]));
    }

    #[test]
    fn resubscribing_is_idempotent_and_replaces_the_predicate() {
        let mut r = router();
        add(&mut r, "alice");
        let id = sub(&mut r, "alice", "a/+");
        let gated = SubscribeOptions::default().with_predicate(Predicate::gt("v", json!(5)));
        assert_eq!(r.subscribe("alice", "a/+", gated), Ok(id));
        assert_eq!(r.subscription_count(), 1);
        assert_eq!(put(&mut r, "a/x", json!({"v": 1})).matched, 0);
        assert_eq!(put(&mut r, "a/x", json!({"v": 9})).delivered, 1);
        assert_eq!(r.metrics().predicate_filtered, 1);
        let info = r.describe(id).expect("existe");
        assert_eq!((info.filter.as_str(), info.group.clone()), ("a/+", None));
        assert!(info.predicate.is_some());
        assert_eq!(sub(&mut r, "alice", "a/+"), id);
        assert_eq!(put(&mut r, "a/x", json!({"v": 1})).delivered, 1);
        assert_eq!(r.describe(id).and_then(|i| i.predicate), None);
        assert!(r.describe(SubscriptionId(999)).is_none());
    }

    #[test]
    fn subscription_limit_counts_only_new_subscriptions() {
        let cfg = RouterConfig {
            max_subscriptions: 2,
            ..RouterConfig::default()
        };
        let mut r = Router::new(cfg).expect("config");
        add(&mut r, "alice");
        sub(&mut r, "alice", "a");
        sub(&mut r, "alice", "b");
        assert_eq!(
            r.subscribe("alice", "c", SubscribeOptions::default()),
            Err(RouterError::LimitExceeded {
                what: "assinaturas",
                max: 2
            })
        );
        assert!(r
            .subscribe("alice", "a", SubscribeOptions::default())
            .is_ok());
        assert_eq!(r.subscription_count(), 2);
    }

    #[test]
    fn unsubscribe_stops_delivery_and_prunes_the_index() {
        let mut r = router();
        add(&mut r, "alice");
        let id = sub(&mut r, "alice", "a/b/c");
        assert_eq!(r.index_nodes(), 3);
        r.unsubscribe(id).expect("ok");
        assert_eq!((r.index_nodes(), r.subscription_count()), (0, 0));
        assert_eq!(
            r.unsubscribe(id),
            Err(RouterError::UnknownSubscription(id.get()))
        );
        assert_eq!(put(&mut r, "a/b/c", json!(1)).matched, 0);
        assert_eq!(r.metrics().unsubscribes, 1);
        assert_eq!(r.subscriptions_of("alice"), Ok(vec![]));
    }

    #[test]
    fn unregister_drops_subscriptions_and_queue() {
        let mut r = router();
        add(&mut r, "alice");
        sub(&mut r, "alice", "a/#");
        sub(&mut r, "alice", "$share/g/b/+");
        put(&mut r, "a/1", json!(1));
        put(&mut r, "a/2", json!(2));
        assert_eq!(r.unregister("alice"), Ok(2));
        assert_eq!((r.subscription_count(), r.index_nodes()), (0, 0));
        assert!(r.subscribers().is_empty());
        assert!(matches!(
            r.poll("alice"),
            Err(RouterError::UnknownSubscriber(_))
        ));
        assert!(matches!(
            r.unregister("alice"),
            Err(RouterError::UnknownSubscriber(_))
        ));
        // O grupo sumiu junto: um novo membro recomeça do zero.
        add(&mut r, "bob");
        assert!(r
            .subscribe_shared("bob", "g", "b/+", SubscribeOptions::default())
            .is_ok());
        assert_eq!(put(&mut r, "b/1", json!(1)).delivered, 1);
    }

    #[test]
    fn shared_subscription_round_robin() {
        let mut r = router();
        for n in ["m1", "m2", "m3"] {
            add(&mut r, n);
            r.subscribe_shared(n, "workers", "jobs/#", SubscribeOptions::default())
                .expect("ok");
        }
        let mut got = Vec::new();
        for i in 0..6 {
            let rep = put(&mut r, "jobs/x", json!(i));
            assert_eq!((rep.matched, rep.delivered), (1, 1));
            for n in ["m1", "m2", "m3"] {
                if r.pending(n) == Ok(1) {
                    got.push((i, n));
                    r.poll(n).expect("ok");
                }
            }
        }
        let owners: Vec<&str> = got.iter().map(|(_, n)| *n).collect();
        assert_eq!(owners, ["m1", "m2", "m3", "m1", "m2", "m3"]);
        assert_eq!(r.metrics().shared_deliveries, 6);
    }

    #[test]
    fn shared_group_membership_changes_keep_rotation_fair() {
        let mut r = router();
        let mut ids = Vec::new();
        for n in ["m1", "m2", "m3"] {
            add(&mut r, n);
            ids.push(
                r.subscribe_shared(n, "g", "t", SubscribeOptions::default())
                    .expect("ok"),
            );
        }
        put(&mut r, "t", json!(0)); // m1; próximo é m2
        put(&mut r, "t", json!(0)); // m2; próximo é m3
        r.unsubscribe(ids[1]).expect("ok"); // sai m2 (antes do cursor)
        assert_eq!(r.match_topic("t"), Ok(vec!["m3".to_string()]));
        put(&mut r, "t", json!(0)); // m3; volta para m1
        assert_eq!(r.match_topic("t"), Ok(vec!["m1".to_string()]));
        r.unsubscribe(ids[0]).expect("ok");
        assert_eq!(r.match_topic("t"), Ok(vec!["m3".to_string()]));
        r.unsubscribe(ids[2]).expect("ok");
        assert_eq!(put(&mut r, "t", json!(0)).matched, 0);
        assert_eq!(r.index_nodes(), 0);
    }

    #[test]
    fn shared_members_are_chosen_by_predicate_and_groups_are_independent() {
        let mut r = router();
        for n in ["m1", "m2", "other"] {
            add(&mut r, n);
        }
        let hot = SubscribeOptions::default().with_predicate(Predicate::gt("t", json!(10)));
        r.subscribe_shared("m1", "g", "x", hot).expect("ok");
        r.subscribe_shared("m2", "g", "x", SubscribeOptions::default())
            .expect("ok");
        r.subscribe_shared("other", "h", "x", SubscribeOptions::default())
            .expect("ok");
        // m1 falha no predicado: m2 assume; "other" é outro grupo e também recebe.
        let rep = put(&mut r, "x", json!({"t": 5}));
        assert_eq!((rep.matched, rep.delivered), (2, 2));
        assert_eq!((r.pending("m1"), r.pending("m2")), (Ok(0), Ok(1)));
        // Cursor voltou para m1, que agora passa.
        put(&mut r, "x", json!({"t": 50}));
        assert_eq!((r.pending("m1"), r.pending("m2")), (Ok(1), Ok(1)));
        assert_eq!(r.pending("other"), Ok(2));
        // Ninguém do grupo passa: sem entrega para ele.
        let hot_only = SubscribeOptions::default().with_predicate(Predicate::gt("t", json!(10)));
        r.subscribe_shared("m2", "g", "x", hot_only).expect("ok");
        let rep = put(&mut r, "x", json!({"t": 1}));
        assert_eq!(rep.matched, 1);
    }

    #[test]
    fn same_subscriber_via_direct_and_shared_gets_one_copy() {
        let mut r = router();
        add(&mut r, "alice");
        sub(&mut r, "alice", "a/b");
        r.subscribe_shared("alice", "g", "a/+", SubscribeOptions::default())
            .expect("ok");
        let rep = put(&mut r, "a/b", json!(1));
        assert_eq!((rep.matched, rep.delivered), (1, 1));
        assert_eq!(r.pending("alice"), Ok(1));
        assert_eq!(r.metrics().deduplicated, 1);
    }

    #[test]
    fn match_peeks_without_advancing_and_honors_predicates() {
        let mut r = router();
        for n in ["m1", "m2"] {
            add(&mut r, n);
            r.subscribe_shared(n, "g", "jobs/#", SubscribeOptions::default())
                .expect("ok");
        }
        assert_eq!(r.match_topic("jobs/x"), Ok(vec!["m1".to_string()]));
        assert_eq!(r.match_topic("jobs/x"), Ok(vec!["m1".to_string()]));
        put(&mut r, "jobs/x", json!(1));
        assert_eq!(r.match_topic("jobs/x"), Ok(vec!["m2".to_string()]));

        add(&mut r, "alice");
        let only_one = SubscribeOptions::default().with_predicate(Predicate::eq("k", json!(1)));
        r.subscribe("alice", "a/+", only_one).expect("ok");
        assert_eq!(r.match_topic("a/x"), Ok(vec!["alice".to_string()]));
        assert_eq!(r.match_message("a/x", &json!({"k": 2})), Ok(vec![]));
        assert_eq!(
            r.match_message("a/x", &json!({"k": 1})),
            Ok(vec!["alice".to_string()])
        );
        assert!(matches!(
            r.match_topic("a/+"),
            Err(RouterError::InvalidTopic(_))
        ));
    }

    #[test]
    fn overflow_policies_apply_per_subscriber() {
        let mut r = router();
        r.register("old", QueueConfig::new(2, OverflowPolicy::DropOldest))
            .expect("ok");
        r.register("new", QueueConfig::new(2, OverflowPolicy::DropNewest))
            .expect("ok");
        r.register("strict", QueueConfig::new(2, OverflowPolicy::Reject))
            .expect("ok");
        for n in ["old", "new", "strict"] {
            sub(&mut r, n, "t");
        }
        for i in 1..=2i64 {
            let rep = put(&mut r, "t", Value::from(i));
            assert_eq!(rep.delivered, 3);
        }
        let rep = put(&mut r, "t", json!(3));
        assert_eq!(rep.matched, 3);
        assert_eq!(rep.delivered, 1);
        assert_eq!((rep.dropped_oldest, rep.dropped_newest), (1, 1));
        assert_eq!(rep.rejected, vec!["strict".to_string()]);
        assert_eq!(payloads(&mut r, "old"), vec![json!(2), json!(3)]);
        assert_eq!(payloads(&mut r, "new"), vec![json!(1), json!(2)]);
        assert_eq!(payloads(&mut r, "strict"), vec![json!(1), json!(2)]);
        let m = r.metrics();
        assert_eq!(
            (m.dropped_oldest, m.dropped_newest, m.rejected, m.delivered),
            (1, 1, 1, 7)
        );
        assert_eq!(m.total_dropped(), 3);
        assert_eq!(r.queue_stats("strict").expect("ok").rejected, 1);
        // Depois de consumir, a fila volta a aceitar.
        assert_eq!(put(&mut r, "t", json!(4)).delivered, 3);
    }

    #[test]
    fn retained_messages_are_delivered_on_subscribe() {
        let mut r = router();
        add(&mut r, "alice");
        add(&mut r, "bob");
        let rep = r.publish("home/temp", json!(20), true, 5).expect("ok");
        assert!(rep.retained_stored);
        assert_eq!((rep.matched, r.retained_count()), (0, 1));
        sub(&mut r, "alice", "home/+");
        let d = r.poll("alice").expect("ok").expect("retida");
        assert!(d.retained);
        assert_eq!((d.message.ts, d.message.payload.clone()), (5, json!(20)));
        assert_eq!(r.metrics().retained_delivered, 1);
        // A retida é substituída; só a última chega a novos assinantes.
        r.publish("home/temp", json!(21), true, 6).expect("ok");
        assert_eq!(r.retained_count(), 1);
        sub(&mut r, "bob", "home/#");
        let got = r.drain("bob", 10).expect("ok");
        assert_eq!(got.len(), 1);
        assert!(got[0].retained);
        assert_eq!(got[0].message.payload, json!(21));
        // Alice recebeu a publicação ao vivo (sem a marca de retida).
        let live = r.poll("alice").expect("ok").expect("ao vivo");
        assert!(!live.retained);
    }

    #[test]
    fn null_retained_publish_clears_the_topic() {
        let mut r = router();
        add(&mut r, "alice");
        sub(&mut r, "alice", "t/#");
        r.publish("t/a", json!(1), true, 0).expect("ok");
        let rep = r.publish("t/a", Value::Null, true, 1).expect("ok");
        assert!(rep.retained_cleared && !rep.retained_stored);
        assert_eq!(r.retained_count(), 0);
        let rep = r.publish("t/none", Value::Null, true, 2).expect("ok");
        assert!(!rep.retained_cleared);
        // Os assinantes ao vivo ainda recebem as mensagens `null`.
        assert_eq!(payloads(&mut r, "alice").len(), 3);
        r.publish("t/b", json!(2), true, 3).expect("ok");
        assert!(r.clear_retained("t/b"));
        assert!(!r.clear_retained("t/b"));
        assert_eq!(r.metrics().retained_cleared, 2);
    }

    #[test]
    fn retained_cap_evicts_and_zero_disables() {
        let cfg = RouterConfig {
            max_retained: 2,
            ..RouterConfig::default()
        };
        let mut r = Router::new(cfg).expect("config");
        r.publish("r/1", json!(1), true, 0).expect("ok");
        r.publish("r/2", json!(2), true, 0).expect("ok");
        let rep = r.publish("r/3", json!(3), true, 0).expect("ok");
        assert_eq!((rep.retained_stored, rep.retained_evicted), (true, 1));
        assert!(r.retained("r/1").is_none() && r.retained("r/3").is_some());
        assert_eq!((r.retained_count(), r.metrics().retained_evicted), (2, 1));

        let off = RouterConfig {
            max_retained: 0,
            ..RouterConfig::default()
        };
        let mut r = Router::new(off).expect("config");
        let rep = r.publish("r/1", json!(1), true, 0).expect("ok");
        assert!(!rep.retained_stored);
        assert_eq!(r.retained_count(), 0);
    }

    #[test]
    fn retained_respects_options_predicates_shared_and_system_rule() {
        let mut r = router();
        for n in ["a", "b", "c", "d", "e", "f"] {
            add(&mut r, n);
        }
        r.publish("d/1", json!({"v": 1}), true, 0).expect("ok");
        r.publish("d/2", json!({"v": 9}), true, 0).expect("ok");
        r.publish("$SYS/up", json!(1), true, 0).expect("ok");
        r.subscribe("a", "d/+", SubscribeOptions::default().without_retained())
            .expect("ok");
        assert_eq!(r.pending("a"), Ok(0));
        let gated = SubscribeOptions::default().with_predicate(Predicate::gt("v", json!(5)));
        r.subscribe("b", "d/+", gated).expect("ok");
        assert_eq!(r.pending("b"), Ok(1));
        assert_eq!(r.metrics().predicate_filtered, 1);
        r.subscribe_shared("c", "g", "d/+", SubscribeOptions::default())
            .expect("ok");
        assert_eq!(r.pending("c"), Ok(0));
        sub(&mut r, "d", "#");
        assert_eq!(r.pending("d"), Ok(2));
        sub(&mut r, "e", "$SYS/#");
        assert_eq!(r.pending("e"), Ok(1));
        // Reassinar reenvia as retidas (como no MQTT).
        sub(&mut r, "f", "d/1");
        assert_eq!(r.pending("f"), Ok(1));
        sub(&mut r, "f", "d/1");
        assert_eq!(r.pending("f"), Ok(2));
    }

    #[test]
    fn publish_errors_do_not_change_state() {
        let cfg = RouterConfig {
            max_payload_bytes: 32,
            ..RouterConfig::default()
        };
        let mut r = Router::new(cfg).expect("config");
        add(&mut r, "alice");
        sub(&mut r, "alice", "#");
        assert!(matches!(
            r.publish("a/+", json!(1), true, 0),
            Err(RouterError::InvalidTopic(_))
        ));
        assert!(matches!(
            r.publish("", json!(1), false, 0),
            Err(RouterError::InvalidTopic(_))
        ));
        let big = json!("x".repeat(100));
        assert!(matches!(
            r.publish("a", big, true, 0),
            Err(RouterError::PayloadTooLarge { max: 32, .. })
        ));
        let m = r.metrics();
        assert_eq!((m.published, m.publish_errors, m.queued), (0, 3, 0));
        assert_eq!(r.retained_count(), 0);
        assert_eq!(put(&mut r, "a", json!(1)).seq, 0);
    }

    #[test]
    fn metrics_gauges_track_state() {
        let mut r = router();
        add(&mut r, "alice");
        add(&mut r, "bob");
        sub(&mut r, "alice", "a");
        sub(&mut r, "bob", "a");
        r.publish("a", json!(1), true, 0).expect("ok");
        let m = r.metrics();
        assert_eq!(
            (m.subscriptions, m.subscribers, m.retained_topics, m.queued),
            (2, 2, 1, 2)
        );
        assert_eq!(
            (m.published, m.matched, m.delivered, m.subscribes),
            (1, 2, 2, 2)
        );
        assert_eq!(m.delivery_ratio(), 1.0);
        r.poll("alice").expect("ok");
        assert_eq!(r.metrics().queued, 1);
    }

    #[test]
    fn router_is_send_and_sync() {
        fn check<T: Send + Sync>() {}
        check::<Router>();
        check::<RouterConfig>();
        check::<PublishReport>();
        check::<SubscribeOptions>();
    }
}
