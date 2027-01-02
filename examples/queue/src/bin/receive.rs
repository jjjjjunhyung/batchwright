//! Takes messages out of a queue of RabbitMQ and puts them into the table `inbox`, where the job in `work.rs` finds them.
//!
//! ```sh
//! docker compose up -d --wait postgres rabbitmq     # in the folder `examples`
//! cargo run -p queue-inbox --bin send -- payments 2027-01-02 10000
//! cargo run -p queue-inbox --bin receive -- payments
//! ```
//!
//! It runs all the time, and more than one of them can. Kill it at any moment: the queue keeps a message until it is acknowledged, and
//! that happens after the message is committed. So none gets lost. One can come a second time, and then its id is there already.
//!
//! It does not look into a message. What is wrong with one is for the job to find, which can set it aside. An error here would end this
//! program, and the next one would begin with the same message.

use futures_util::StreamExt;
use lapin::message::Delivery;
use lapin::options::{BasicAckOptions, BasicConsumeOptions, BasicQosOptions, QueueDeclareOptions};
use lapin::types::FieldTable;
use lapin::{Connection, ConnectionProperties};
use sqlx::PgPool;
use std::env::var;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// How many messages come without waiting for an answer, and go into the table together.
const AT_ONCE: u16 = 500;

async fn save(pool: &PgPool, messages: &[Delivery]) -> Result<()> {
    let ids = messages.iter().map(|m| m.properties.message_id().as_ref());
    let ids: Vec<_> = ids.map(|id| id.map(|id| id.as_str())).collect();
    let bodies: Vec<_> = messages.iter().map(|m| &*m.data).collect();
    let sql = "insert into inbox (id, body) select * from unnest($1::text[], $2::bytea[])
               on conflict (id) do nothing";
    sqlx::query(sql)
        .bind(ids)
        .bind(bodies)
        .execute(pool)
        .await?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt().init();
    let queue = std::env::args().nth(1).ok_or("usage: receive <queue>")?;
    let address = var("DATABASE_URL");
    let address = address.unwrap_or("postgres://postgres:batch@127.0.0.1/queue".into());
    let pool = PgPool::connect(&address).await?;
    let broker = var("AMQP").unwrap_or("amqp://guest:guest@127.0.0.1:5672/%2f".into());
    let connection = Connection::connect(&broker, ConnectionProperties::default()).await?;
    let channel = connection.create_channel().await?;

    let durable = QueueDeclareOptions::durable();
    channel
        .queue_declare(queue.as_str().into(), durable, FieldTable::default())
        .await?;
    channel
        .basic_qos(AT_ONCE, BasicQosOptions::default())
        .await?;
    let options = BasicConsumeOptions::default();
    let messages = channel.basic_consume(
        queue.as_str().into(),
        "".into(),
        options,
        FieldTable::default(),
    );
    // What is there already goes together, and nothing waits until there are so many.
    let mut messages = messages.await?.ready_chunks(AT_ONCE.into());
    while let Some(some) = messages.next().await {
        let some = some.into_iter().collect::<lapin::Result<Vec<_>>>()?;
        save(&pool, &some).await?;
        // Only now the queue may forget them: this one and all before it.
        let last = some.last().ok_or("no message")?;
        last.ack(BasicAckOptions { multiple: true }).await?;
    }
    Err("the connection to the broker has ended")?
}
