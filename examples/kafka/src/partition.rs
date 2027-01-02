//! A partition of a topic as a source. The position is the offset of a message.
//!
//! What goes wrong if this is left out:
//!
//! - **An end of its own.** Others write into the topic all the time, so a step that reads to the end of the partition never ends. Each
//!   part has the offset up to which it reads, from the moment at which the messages were given to the run.
//! - **Offsets without a message.** The marks at the end of a transaction have one each, and what was aborted or compacted leaves gaps. If the
//!   last offset of a part has no message, whoever waits for it waits for ever. So the client has to say that it is at the end.
//! - **An end that comes too early.** The client says so as soon as the broker that answers has nothing more. That one can be behind the
//!   others for a moment: a replica nearby (`client.rack`), or one that has just become the leader. Whoever takes this for the end
//!   leaves out the last messages, and the run is completed without them. So the source looks where that end is.
//! - **Messages that expire** before the next start. Unless the client is told otherwise it goes on with the newest one then, and nobody
//!   hears of those in between.
//! - **A topic that is made anew** under the same name. Its offsets begin at 0 again, so a saved one means another message. So the source
//!   knows the topic by its id. The client does not care, and goes on with the new one. So ask once more before you save what it
//!   has read: [`Kafka::check`].

#[cfg(test)]
mod tests;

use crate::topic_id::topic_id;
use batchwright::{Error, ErrorKind, Reader, Record, Result, Source, passing};
use rdkafka::consumer::{Consumer, ConsumerContext, StreamConsumer};
use rdkafka::error::KafkaError;
use rdkafka::message::{Message, OwnedMessage};
use rdkafka::{ClientConfig, ClientContext, Offset, TopicPartitionList};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// How long to wait for an answer of the brokers.
const ANSWER: Duration = Duration::from_secs(10);

pub type Client = StreamConsumer<Listener>;

/// Hears what the client says about its errors. By itself that logs all of them, and whoever reads gets them anyway.
#[derive(Default)]
pub struct Listener {
    /// The offset at which a partition ends, if that was the last one of them.
    end: Mutex<Option<i64>>,
}

impl ClientContext for Listener {
    /// The error for the end of a partition does not say where that is. Only its text does: `.. reached end of partition at offset 17 (..`.
    fn error(&self, _: KafkaError, text: &str) {
        let end = text.split_once("end of partition at offset ");
        let end = end.and_then(|(_, end)| end.split(' ').next()?.parse().ok());
        *self.end.lock().unwrap() = end;
    }
}

impl ConsumerContext for Listener {}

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
        // What was aborted is left out, and a partition ends in front of the first transaction that is still open. Its messages and those
        // behind it are for a later run.
        config.set("isolation.level", "read_committed");
        config.set("enable.partition.eof", "true");
        config.set("auto.offset.reset", "error");
        // By itself each client keeps 64 MB ready, and here each partition has one. With less than that it waits for a second whenever
        // it has enough, unless the other setting says something else.
        config.set("queued.max.messages.kbytes", "8192");
        config.set("fetch.queue.backoff.ms", "50");
        let client = Arc::new(config.create_with_context(Listener::default())?);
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

    /// Whether the topic still is the one that the range was taken from. Messages that were read before this are from that one then.
    pub async fn check(&self, range: &Range) -> Result<()> {
        let topic = range.topic.clone();
        let now = self.ask(move |client| topic_id(client, &topic, ANSWER));
        if now.await? != range.topic_id {
            let topic = &range.topic;
            let what =
                format!("the topic {topic} was deleted and made anew since the run has begun");
            return Err(Error::new(ErrorKind::Changed, what).into());
        }
        Ok(())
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
        self.kafka.check(&self.range).await?;
        Ok(json!({ "topic": self.range.topic_id, "partition": self.range.partition }))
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
        let consumer: Client = self.kafka.config.create_with_context(Listener::default())?;
        let mut list = TopicPartitionList::new();
        list.add_partition_offset(&topic, partition, Offset::Offset(next))?;
        consumer.assign(&list)?;
        Ok(MessagesReader { consumer, next, to })
    }
}

/// Reads [`Messages`].
pub struct MessagesReader {
    consumer: Client,
    /// Everything in front of this offset was read.
    next: i64,
    to: i64,
}

impl Reader for MessagesReader {
    type Item = OwnedMessage;
    type Position = i64;

    async fn next(&mut self) -> Result<Option<Record<OwnedMessage, i64>>> {
        while self.next < self.to {
            match self.consumer.recv().await {
                Ok(message) if message.offset() < self.to => {
                    let offset = message.offset();
                    self.next = offset + 1;
                    return Ok(Some((Ok(message.detach()), offset)));
                }
                Ok(_) => self.next = self.to,
                // If that is in front of `to`, there is more to come.
                Err(KafkaError::PartitionEOF(_)) => {
                    let end = *self.consumer.context().end.lock().unwrap();
                    self.next = end.ok_or("the client does not say where the partition ends")?;
                }
                // The engine opens the source anew then, and hears that the topic was deleted or what has expired.
                Err(error) => return Err(passing(error)),
            }
        }
        Ok(None)
    }
}
