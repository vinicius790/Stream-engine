//! Kafka broker adapters backed by librdkafka through `rdkafka`.
//!
//! The consumer disables automatic offset commits. Call `commit_processed`
//! only after the application has durably handled the returned record.

use std::marker::PhantomData;
use std::time::Duration;

use futures::executor::block_on;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer};
use rdkafka::message::{Message, Timestamp};
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rdkafka::util::Timeout;
use rdkafka::Offset as KafkaOffset;
use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::error::{Result, StreamError};
use crate::sink::Sink;
use crate::source::Source;
use crate::types::{Offset, Record, StreamElement, WindowResult};

fn config_error(message: impl Into<String>) -> StreamError {
    StreamError::Config(message.into())
}

fn source_error(message: impl std::fmt::Display) -> StreamError {
    StreamError::Source(format!("Kafka: {message}"))
}

fn decode_json<T: DeserializeOwned>(bytes: Option<&[u8]>, field: &str) -> Result<T> {
    let bytes = bytes.unwrap_or(b"null");
    serde_json::from_slice(bytes)
        .map_err(|error| source_error(format!("invalid JSON {field}: {error}")))
}

/// Blocking Kafka consumer for JSON-encoded keys and values.
///
/// The consumer never commits offsets automatically. Since the engine's
/// `Source` trait has no acknowledgement hook, callers must explicitly invoke
/// `commit_processed` after their sink/checkpoint is durable.
pub struct KafkaJsonSource<K, V> {
    consumer: BaseConsumer,
    topic: String,
    name: String,
    _types: PhantomData<fn() -> (K, V)>,
}

impl<K, V> KafkaJsonSource<K, V> {
    /// Connects to a broker using a caller-configured client, preserving TLS
    /// and SASL options while enforcing manual offset commits.
    pub fn from_config(
        mut config: ClientConfig,
        topic: impl Into<String>,
        group_id: &str,
    ) -> Result<Self> {
        let topic = topic.into();
        if topic.trim().is_empty() || group_id.trim().is_empty() {
            return Err(config_error("Kafka topic and group id must not be empty"));
        }

        config
            .set("group.id", group_id)
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("auto.offset.reset", "earliest");
        let consumer: BaseConsumer = config
            .create()
            .map_err(|error| source_error(format!("consumer configuration failed: {error}")))?;
        consumer
            .subscribe(&[topic.as_str()])
            .map_err(|error| source_error(format!("subscribe failed: {error}")))?;

        Ok(Self {
            consumer,
            name: format!("kafka:{topic}"),
            topic,
            _types: PhantomData,
        })
    }

    /// Commits the offset immediately after `processed` synchronously to Kafka.
    pub fn commit_processed(&self, processed: Offset) -> Result<()> {
        let partition = i32::try_from(processed.partition)
            .map_err(|_| config_error("Kafka partition exceeds i32"))?;
        let next_offset = i64::try_from(processed.offset)
            .ok()
            .and_then(|offset| offset.checked_add(1))
            .ok_or_else(|| config_error("Kafka offset exceeds i64"))?;
        let mut offsets = rdkafka::TopicPartitionList::new();
        offsets
            .add_partition_offset(&self.topic, partition, KafkaOffset::Offset(next_offset))
            .map_err(|error| source_error(format!("offset construction failed: {error}")))?;
        self.consumer
            .commit(&offsets, CommitMode::Sync)
            .map_err(|error| source_error(format!("offset commit failed: {error}")))
    }

    /// Assigns and positions partitions at `committed_offset + 1` using an [`crate::offset::OffsetStore`]
    /// restored from a checkpoint, enabling deterministic replay after crash recovery.
    pub fn assign_from_offset_store(&self, store: &crate::offset::OffsetStore) -> Result<usize> {
        let snapshot = store.snapshot();
        if snapshot.is_empty() {
            return Ok(0);
        }
        let mut tpl = rdkafka::TopicPartitionList::new();
        for (&partition, &offset) in &snapshot {
            let p = i32::try_from(partition)
                .map_err(|_| config_error("Kafka partition exceeds i32"))?;
            let next_off = i64::try_from(offset)
                .ok()
                .and_then(|o| o.checked_add(1))
                .ok_or_else(|| config_error("Kafka offset exceeds i64"))?;
            tpl.add_partition_offset(&self.topic, p, KafkaOffset::Offset(next_off))
                .map_err(|error| source_error(format!("assign offset failed: {error}")))?;
        }
        self.consumer
            .assign(&tpl)
            .map_err(|error| source_error(format!("partition assign failed: {error}")))?;
        Ok(snapshot.len())
    }
}

impl<K, V> KafkaJsonSource<K, V>
where
    K: DeserializeOwned,
    V: DeserializeOwned,
{
    /// Builds a consumer for a broker address, topic, and consumer group.
    pub fn connect(brokers: &str, topic: impl Into<String>, group_id: &str) -> Result<Self> {
        if brokers.trim().is_empty() {
            return Err(config_error("Kafka bootstrap servers must not be empty"));
        }
        let mut config = ClientConfig::new();
        config.set("bootstrap.servers", brokers);
        Self::from_config(config, topic, group_id)
    }
}

impl<K, V> Source<K, V> for KafkaJsonSource<K, V>
where
    K: DeserializeOwned,
    V: DeserializeOwned,
{
    fn next_element(&mut self) -> Result<Option<StreamElement<K, V>>> {
        loop {
            match self.consumer.poll(Duration::from_millis(250)) {
                None => continue,
                Some(Err(error)) => return Err(source_error(error)),
                Some(Ok(message)) => {
                    let event_time = match message.timestamp() {
                        Timestamp::CreateTime(timestamp) | Timestamp::LogAppendTime(timestamp) => {
                            timestamp
                        }
                        Timestamp::NotAvailable => {
                            return Err(source_error(
                                "message has no Kafka timestamp; event time is required",
                            ));
                        }
                    };
                    let partition = u32::try_from(message.partition())
                        .map_err(|_| source_error("negative Kafka partition"))?;
                    let offset = u64::try_from(message.offset())
                        .map_err(|_| source_error("negative Kafka offset"))?;
                    let key = decode_json(message.key(), "key")?;
                    let value = decode_json(message.payload(), "value")?;
                    return Ok(Some(StreamElement::Record(Record::new(
                        key,
                        value,
                        event_time,
                        Offset::new(partition, offset),
                    ))));
                }
            }
        }
    }

    fn name(&self) -> &str {
        &self.name
    }
}

/// Kafka producer for JSON-encoded window results.
///
/// `invoke` waits for broker delivery and returns delivery failures instead of
/// treating a queued message as committed.
pub struct KafkaJsonSink {
    producer: FutureProducer,
    topic: String,
    delivery_timeout: Duration,
    name: String,
}

impl KafkaJsonSink {
    /// Creates a producer with a bounded queue and delivery timeout.
    pub fn connect(
        brokers: &str,
        topic: impl Into<String>,
        delivery_timeout: Duration,
    ) -> Result<Self> {
        let topic = topic.into();
        if brokers.trim().is_empty() || topic.trim().is_empty() {
            return Err(config_error(
                "Kafka bootstrap servers and topic must not be empty",
            ));
        }
        if delivery_timeout.is_zero() {
            return Err(config_error("Kafka delivery timeout must be non-zero"));
        }

        let mut config = ClientConfig::new();
        let delivery_timeout_ms = delivery_timeout.as_millis().max(1).to_string();
        config
            .set("bootstrap.servers", brokers)
            .set("delivery.timeout.ms", delivery_timeout_ms.as_str());
        let producer: FutureProducer = config
            .create()
            .map_err(|error| source_error(format!("producer configuration failed: {error}")))?;

        Ok(Self {
            producer,
            name: format!("kafka:{topic}"),
            topic,
            delivery_timeout,
        })
    }
}

impl<K, A> Sink<K, A> for KafkaJsonSink
where
    K: Serialize + Sync,
    A: Serialize + Sync,
{
    fn invoke(&mut self, result: &WindowResult<K, A>) -> Result<()> {
        let key = serde_json::to_vec(&result.key)?;
        let payload = serde_json::to_vec(result)?;
        let record = FutureRecord::to(&self.topic)
            .key(key.as_slice())
            .payload(payload.as_slice());

        match block_on(
            self.producer
                .send(record, Timeout::After(self.delivery_timeout)),
        ) {
            Ok(_) => Ok(()),
            Err((error, _)) => Err(StreamError::Execution(format!(
                "Kafka delivery failed: {error}"
            ))),
        }
    }

    fn flush(&mut self) -> Result<()> {
        self.producer
            .flush(Timeout::After(self.delivery_timeout))
            .map_err(|error| StreamError::Execution(format!("Kafka flush failed: {error}")))
    }

    fn name(&self) -> &str {
        &self.name
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn invalid_source_configuration_fails_before_network_access() {
        assert!(matches!(
            KafkaJsonSource::<String, String>::connect("", "topic", "group"),
            Err(StreamError::Config(_))
        ));
        assert!(matches!(
            KafkaJsonSource::<String, String>::connect("localhost:9092", "", "group"),
            Err(StreamError::Config(_))
        ));
    }

    #[test]
    fn invalid_sink_configuration_fails_before_network_access() {
        assert!(matches!(
            KafkaJsonSink::connect("", "topic", Duration::from_secs(1)),
            Err(StreamError::Config(_))
        ));
        assert!(matches!(
            KafkaJsonSink::connect("localhost:9092", "topic", Duration::ZERO),
            Err(StreamError::Config(_))
        ));
    }
}
