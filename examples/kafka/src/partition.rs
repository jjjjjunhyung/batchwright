//! A partition of a topic as a source. The position is the offset of a message.
//!
//! What goes wrong if this is left out:
//!
//! - **The end.** Others write into the topic all the time, so a step without an end of its own never ends. Each part has the offset up to
//!   which it reads, from before the first start.
//! - **Offsets without a message.** The marks at the end of a transaction have one, and so has what was aborted or compacted. If the last
//!   one of a part is among them, whoever waits for its message waits for ever. So the client has to say that it has come to the end of
//!   the partition.
//! - **Messages that expire** before the next start. Unless the client is told otherwise it goes on with the newest one then, and
//!   nobody hears of those in between.
//! - **A topic that is made anew** under the same name. Its offsets begin at 0 again, so a saved one means something else. So the source
//!   describes itself with the id of the topic.

use crate::topic_id::topic_id;
use batchwright::{Error, ErrorKind, Reader, Record, Result, Source, passing};
use rdkafka::consumer::{Consumer, ConsumerContext, StreamConsumer};
use rdkafka::error::KafkaError;
use rdkafka::message::{Message, OwnedMessage};
use rdkafka::{ClientConfig, ClientContext, Offset, TopicPartitionList};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Arc;
use std::time::Duration;

/// How long to wait for an answer of the brokers.
const ANSWER: Duration = Duration::from_secs(10);

pub type Client = StreamConsumer<Quiet>;

/// By itself the client logs an error whenever it comes to the end of a partition. Whoever reads gets all of its errors anyway.
pub struct Quiet;

impl ClientContext for Quiet {
    fn error(&self, _: KafkaError, _: &str) {}
}

impl ConsumerContext for Quiet {}

/// What a run reads of one partition.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Range {
    pub topic: String,
    pub topic_id: String,
    pub partition: i32,
    /// The offset of the first message, and the one behind the last.
    pub from: i64,
    pub to: i64,
}

/// The way to the brokers.
#[derive(Clone)]
pub struct Kafka {
    config: ClientConfig,
    /// For questions. Whoever reads has a client of its own.
    client: Arc<Client>,
}

impl Kafka {
    pub fn new(mut config: ClientConfig) -> Result<Self> {
        // The client wants the name of a group that it may use, although nothing is kept for it.
        config.set("group.id", "batchwright");
        config.set("enable.auto.commit", "false");
        // What was aborted is left out, and a partition ends in front of the first transaction that is still open.
        config.set("isolation.level", "read_committed");
        config.set("enable.partition.eof", "true");
        config.set("auto.offset.reset", "error");
        // By itself each client keeps 64 MB ready, and here each partition has one. With less than that it waits for a second whenever
        // it has enough, unless the other setting says something else.
        config.set("queued.max.messages.kbytes", "8192");
        config.set("fetch.queue.backoff.ms", "50");
        let client = Arc::new(config.create_with_context(Quiet)?);
        Ok(Kafka { config, client })
    }

    /// Asks the brokers. The functions for that hold the thread until the answer is there, so they get one of their own.
    async fn ask<T: Send + 'static>(
        &self,
        question: impl FnOnce(&Client) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let client = Arc::clone(&self.client);
        tokio::task::spawn_blocking(move || question(&client)).await?
    }

    /// What there is of each partition at this moment.
    pub async fn look(&self, topic: &str) -> Result<Vec<Range>> {
        let topic = topic.to_string();
        let look = self.ask(move |client| {
            let topic_id = topic_id(client, &topic, ANSWER)?;
            let about = client.fetch_metadata(Some(&topic), ANSWER);
            let about = about.map_err(passing)?;
            let partitions = about.topics().iter().flat_map(|topic| topic.partitions());
            let ranges = partitions.map(|partition| {
                let partition = partition.id();
                let ends = client.fetch_watermarks(&topic, partition, ANSWER);
                let (from, to) = ends.map_err(passing)?;
                Ok(Range {
                    topic: topic.clone(),
                    topic_id: topic_id.clone(),
                    partition,
                    from,
                    to,
                })
            });
            ranges.collect()
        });
        look.await
    }

    /// The messages of a range, as a source.
    pub fn messages(&self, range: Range) -> Messages {
        let kafka = self.clone();
        Messages { kafka, range }
    }
}

/// Made by [`Kafka::messages`].
pub struct Messages {
    kafka: Kafka,
    range: Range,
}

impl Source for Messages {
    type Item = OwnedMessage;
    type Position = i64;
    type Reader = MessagesReader;

    async fn describe(&self) -> Result<Value> {
        let topic = self.range.topic.clone();
        let now = self.kafka.ask(move |it| topic_id(it, &topic, ANSWER));
        let now = now.await?;
        if now != self.range.topic_id {
            let topic = &self.range.topic;
            let what =
                format!("the topic {topic} was deleted and made anew since the run has begun");
            return Err(Error::new(ErrorKind::Changed, what).into());
        }
        Ok(json!({ "topic": now, "partition": self.range.partition }))
    }

    async fn open(&self, after: Option<i64>) -> Result<MessagesReader> {
        let Range {
            topic,
            partition,
            from,
            to,
            ..
        } = self.range.clone();
        let next = after.map_or(from, |last| last + 1);
        let name = topic.clone();
        let ends = self.kafka.ask(move |client| {
            let ends = client.fetch_watermarks(&name, partition, ANSWER);
            ends.map_err(passing)
        });
        let (first, end) = ends.await?;
        if next < first.min(to) || end < to {
            let what = format!(
                "the run still has to read from {next} to {to} of partition {partition}, and there are only the messages from {first} to \
                 {end} any more"
            );
            return Err(what.into());
        }
        let consumer: Client = self.kafka.config.create_with_context(Quiet)?;
        let mut list = TopicPartitionList::new();
        list.add_partition_offset(&topic, partition, Offset::Offset(next))?;
        consumer.assign(&list)?;
        Ok(MessagesReader { consumer, next, to })
    }
}

/// Reads [`Messages`].
pub struct MessagesReader {
    consumer: Client,
    next: i64,
    to: i64,
}

impl Reader for MessagesReader {
    type Item = OwnedMessage;
    type Position = i64;

    async fn next(&mut self) -> Result<Option<Record<OwnedMessage, i64>>> {
        if self.next >= self.to {
            return Ok(None);
        }
        // A client whose topic was deleted says nothing for a long time. After this one the engine asks the source anew what it is.
        let next = tokio::time::timeout(2 * ANSWER, self.consumer.recv());
        match next.await? {
            Ok(message) if message.offset() < self.to => {
                let offset = message.offset();
                self.next = offset + 1;
                Ok(Some((Ok(message.detach()), offset)))
            }
            Ok(_) | Err(KafkaError::PartitionEOF(_)) => {
                self.next = self.to;
                Ok(None)
            }
            Err(error) => Err(passing(error)),
        }
    }
}
