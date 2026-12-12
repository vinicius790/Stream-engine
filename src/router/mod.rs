//! Roteamento por tópico e conteúdo (publicação/assinatura) ao estilo MQTT.
//!
//! Recursos:
//! - trie de tópicos com curingas `+` (um nível) e `#` (multinível), validação
//!   de tópicos e filtros e exclusão de tópicos `$...` dos curingas iniciais;
//! - assinar/cancelar com [`SubscriptionId`], casamento deduplicado por
//!   assinante e assinaturas compartilhadas (`$share/<grupo>/<filtro>`) com
//!   round-robin;
//! - filas limitadas por assinante com política de estouro
//!   ([`OverflowPolicy`]: descartar antiga, descartar nova ou rejeitar);
//! - mensagens retidas por tópico, com teto;
//! - predicados de conteúdo sobre campos do payload JSON ([`Predicate`]);
//! - métricas de roteamento ([`RouterMetrics`]).
//!
//! Tudo é determinístico e limitado por [`RouterConfig`]: o tempo é injetado
//! em cada publicação e não há relógio nem aleatoriedade internos.
//!
//! ```text
//! let mut r = Router::new(RouterConfig::default())?;
//! r.register("alice", QueueConfig::new(64, OverflowPolicy::DropOldest))?;
//! r.subscribe("alice", "sensores/+/temp", SubscribeOptions::default()
//!     .with_predicate(Predicate::gt("valor", json!(30))))?;
//! r.publish("sensores/sala/temp", json!({"valor": 35}), false, 1_000)?;
//! let entrega = r.poll("alice")?;
//! ```

mod engine;
mod error;
mod message;
mod metrics;
mod predicate;
mod queue;
mod retained;
mod topic;
mod trie;

pub use engine::{
    PublishReport, Router, RouterConfig, SubscribeOptions, SubscriptionInfo, MAX_SUBSCRIBER_NAME,
};
pub use error::{Result, RouterError};
pub use message::{estimate_payload_size, Delivery, Message, SubscriptionId};
pub use metrics::RouterMetrics;
pub use predicate::{CmpOp, Predicate, MAX_DEPTH, MAX_IN_VALUES, MAX_NODES, MAX_PATH_LEN};
pub use queue::{BoundedQueue, OverflowPolicy, PushOutcome, QueueConfig, QueueStats};
pub use retained::{RetainedSet, RetainedStore};
pub use topic::{
    parse_subscription, topic_matches, Filter, Level, Topic, TopicLimits, HARD_MAX_LEN,
    HARD_MAX_LEVELS, SHARE_PREFIX,
};
pub use trie::Trie;
