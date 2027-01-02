//! Loads the messages of a Kafka topic into PostgreSQL, each of them once.
//!
//! Every run takes what has come since the last one, up to the end of this moment, and reads each partition as a part of its own. Kill
//! it at any moment and start it again with the same key. The tables are in `tables.sql`.
//!
//! ```sh
//! docker compose up -d --wait postgres kafka     # in the folder `examples`
//! cargo run -p kafka-partitions -- orders 2027-01-02
//! ```
//!
//! It does not use the offsets that a consumer group commits to Kafka. After a crash these say more or less than what is in the
//! database. Here each chunk saves the offset of its last message together with the messages, and a table says which messages were given
//! to a run. What else goes wrong in a source that is written quickly stands in `partition.rs`.

mod partition;
mod topic_id;

use batchwright::postgres::{Pg, PgTx};
use batchwright::{Cx, Error, Job, Result};
use partition::{Kafka, Range};
use rdkafka::ClientConfig;
use rdkafka::message::{Message, OwnedMessage};
use std::env::var;
use std::process::ExitCode;
use std::time::Duration;

async fn load(cx: Cx<PgTx>, kafka: &Kafka, topic: &str) -> Result<()> {
    let take = cx.step("take").tx(async |tx| take(tx, kafka, topic).await);
    let ranges: Vec<Range> = take.await?;

    let partitions = cx.step("load").parts(async || Ok(ranges.clone()));
    let load = partitions.each(4, async |part, range| {
        let topic_id = range.topic_id.clone();
        let messages = part.read(kafka.messages(range)).chunks(1000);
        let save = async |tx: &mut PgTx, some: &[OwnedMessage]| save(tx, &topic_id, some).await;
        messages.write(save).await?;
        Ok(())
    });
    load.await?;
    Ok(())
}

/// Gives this run the messages that no other one has. From then on they are its own, also if it fails and the next run comes first. If
/// somebody gives it up, nobody reads the rest of them, unless `handed_out` is set back.
async fn take(tx: &mut PgTx, kafka: &Kafka, topic: &str) -> Result<Vec<Range>> {
    // If two runs begin at the same moment, the second one waits here, and gets what the first one leaves.
    let lock = sqlx::query("lock table handed_out in exclusive mode");
    lock.execute(&mut **tx).await?;
    let mut ranges = kafka.look(topic).await?;
    for range in &mut ranges {
        let Range {
            topic_id,
            partition,
            from,
            to,
            ..
        } = range;
        let sql = "select up_to from handed_out where topic_id = $1 and partition = $2";
        let before = sqlx::query_scalar(sql).bind(&*topic_id).bind(*partition);
        if let Some(before) = before.fetch_optional(&mut **tx).await? {
            if !(*from..=*to).contains(&before) {
                let next = before.clamp(*from, *to);
                let what = format!(
                    "partition {partition} has the messages from {from} to {to}, and the last run has read up to {before}. Either some \
                     have expired before anybody has read them, or the brokers have lost some. To go on with those that are there: \
                     update handed_out set up_to = {next} where topic_id = '{topic_id}' and partition = {partition}"
                );
                return Err(what.into());
            }
            *from = before;
        }
        let sql = "insert into handed_out values ($1, $2, $3)
                   on conflict (topic_id, partition) do update set up_to = excluded.up_to";
        let given = sqlx::query(sql).bind(&*topic_id).bind(*partition).bind(*to);
        given.execute(&mut **tx).await?;
    }
    ranges.retain(|range| range.from < range.to);
    Ok(ranges)
}

async fn save(tx: &mut PgTx, topic_id: &str, messages: &[OwnedMessage]) -> Result<()> {
    let partitions: Vec<_> = messages.iter().map(|m| m.partition()).collect();
    let offsets: Vec<_> = messages.iter().map(|m| m.offset()).collect();
    let keys: Vec<_> = messages.iter().map(|m| m.key()).collect();
    let bodies: Vec<_> = messages.iter().map(|m| m.payload()).collect();
    let sql = "insert into message
               select $1, * from unnest($2::int[], $3::bigint[], $4::bytea[], $5::bytea[])";
    let insert = sqlx::query(sql)
        .bind(topic_id)
        .bind(partitions)
        .bind(offsets);
    insert.bind(keys).bind(bodies).execute(&mut **tx).await?;
    Ok(())
}

async fn run(topic: &str, key: &str) -> Result<(), Error> {
    let address = var("DATABASE_URL");
    let address = address.unwrap_or("postgres://postgres:batch@127.0.0.1/postgres".into());
    let store = Pg::connect(&address).await?;
    store.prepare().await?;

    // Whatever else the client needs to get in, such as `security.protocol`, belongs here as well.
    let mut config = ClientConfig::new();
    let brokers = var("KAFKA").unwrap_or("127.0.0.1:9092".into());
    config.set("bootstrap.servers", brokers);
    let kafka = Kafka::new(config);

    let report = Job::new("load-messages", key)
        .params(&topic)
        .stop_on_signals()
        .stop_within(Duration::from_secs(25))
        .run(&store, async |cx| load(cx, &kafka?, topic).await)
        .await?;
    for step in report.steps {
        println!("{step:?}");
    }
    Ok(())
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt().init();
    let args: Vec<_> = std::env::args().collect();
    let [_, topic, key] = &args[..] else {
        eprintln!("usage: kafka-partitions <topic> <key of the run>");
        return ExitCode::from(64);
    };
    match run(topic, key).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error:?}");
            error.exit_code().into()
        }
    }
}
