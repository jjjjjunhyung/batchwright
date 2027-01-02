//! Writes some messages into a topic, and makes it with 3 partitions if it is not there:
//!
//! ```sh
//! cargo run -p kafka-partitions --bin fill -- orders 3000000
//! ```

use futures_util::{StreamExt, stream};
use rdkafka::ClientConfig;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::producer::{FutureProducer, FutureRecord};
use std::env::var;
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().collect();
    let [_, topic, number] = &args[..] else {
        return Err("usage: fill <topic> <number>".into());
    };
    let mut config = ClientConfig::new();
    let brokers = var("KAFKA").unwrap_or("127.0.0.1:9092".into());
    config.set("bootstrap.servers", brokers);
    let admin: AdminClient<DefaultClientContext> = config.create()?;
    let new = NewTopic::new(topic, 3, TopicReplication::Fixed(1));
    let made = admin.create_topics([&new], &AdminOptions::new()).await?;
    println!("{made:?}");

    // If an answer gets lost the client sends the message again, and it is there once all the same.
    let producer: FutureProducer = config.set("enable.idempotence", "true").create()?;
    let send = async |number: u64| {
        let (key, text) = (format!("C{}", number % 99), format!("order {number}"));
        let message = FutureRecord::to(topic).key(&key).payload(&text);
        let sent = producer.send(message, Duration::from_secs(60)).await;
        sent.map_err(|(error, _)| error)
    };
    let mut sent = stream::iter(0..number.parse()?).map(send).buffered(10_000);
    while let Some(sent) = sent.next().await {
        sent?;
    }
    Ok(())
}
