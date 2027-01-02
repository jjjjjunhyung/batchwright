//! Needs PostgreSQL and Kafka: `docker compose up -d --wait postgres kafka`. Other addresses go into `BATCHWRIGHT_PG` and `KAFKA`.

use kit::{Db, new_name, run, server, signal};
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rdkafka::{ClientConfig, Offset, TopicPartitionList};
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::Duration;
use tokio::process::Command;
use tokio::time::sleep;

const TABLES: &str = include_str!("../tables.sql");
const TEN: Duration = Duration::from_secs(10);

/// A topic that only one test has.
struct Topic {
    name: String,
    kafka: ClientConfig,
    admin: AdminClient<DefaultClientContext>,
}

impl Topic {
    async fn new(partitions: i32) -> Topic {
        let mut kafka = ClientConfig::new();
        kafka.set("bootstrap.servers", server("KAFKA", "127.0.0.1:9092"));
        kafka
            .set("linger.ms", "5")
            .set("queue.buffering.max.messages", "1000000");
        let admin = kafka.create().unwrap();
        let topic = Topic {
            name: new_name("orders"),
            kafka,
            admin,
        };
        topic.make(partitions).await;
        topic
    }

    async fn make(&self, partitions: i32) {
        let topic = NewTopic::new(&self.name, partitions, TopicReplication::Fixed(1));
        let made = self
            .admin
            .create_topics(&[topic], &options())
            .await
            .unwrap();
        made[0].as_ref().unwrap();
        for partition in 0..partitions {
            self.ends_at(partition, 0).await;
        }
    }

    /// Waits until the partition ends there for somebody who only reads what is committed. The brokers say that a topic is made, or that a
    /// transaction is over, a moment before that.
    async fn ends_at(&self, partition: i32, offset: i64) {
        let mut kafka = self.kafka.clone();
        kafka.set("isolation.level", "read_committed");
        let reader: BaseConsumer = kafka.create().unwrap();
        let end = || reader.fetch_watermarks(&self.name, partition, TEN);
        while end().ok().map(|(_, end)| end) != Some(offset) {
            sleep(Duration::from_millis(20)).await;
        }
    }

    async fn delete(&self) {
        let gone = self
            .admin
            .delete_topics(&[&self.name], &options())
            .await
            .unwrap();
        gone[0].as_ref().unwrap();
    }

    /// Lets the messages in front of this offset of partition 0 expire.
    async fn expire(&self, offset: i64) {
        let mut first = TopicPartitionList::new();
        first
            .add_partition_offset(&self.name, 0, Offset::Offset(offset))
            .unwrap();
        self.admin.delete_records(&first, &options()).await.unwrap();
    }

    fn producer(&self) -> FutureProducer {
        self.kafka.create().unwrap()
    }

    /// Writes the numbers of a range as messages of 200 bytes, so that the client does not have all of them at once.
    async fn fill(
        &self,
        producer: &FutureProducer,
        numbers: std::ops::Range<i32>,
        partitions: i32,
    ) {
        let mut sent = vec![];
        for number in numbers {
            let text = format!("{number:0200}");
            let message = FutureRecord::<str, str>::to(&self.name)
                .partition(number % partitions)
                .payload(&text);
            sent.push(producer.send_result(message).map_err(|(e, _)| e).unwrap());
        }
        for sent in sent {
            sent.await.unwrap().unwrap();
        }
    }
}

fn options() -> AdminOptions {
    AdminOptions::new().operation_timeout(Some(TEN))
}

/// The program, for a run with this key.
fn load(db: &Db, topic: &Topic, key: &str) -> Command {
    let mut program = Command::new(env!("CARGO_BIN_EXE_kafka-partitions"));
    program
        .args([&topic.name, key])
        .env("DATABASE_URL", &db.url)
        .env("KAFKA", server("KAFKA", "127.0.0.1:9092"));
    program
}

const ALL: &str = "select count(*) from message";
const DIFFERENT: &str = "select count(distinct body) from message";

/// The offsets and the end: others write into the topic all the time.
#[tokio::test(flavor = "multi_thread")]
async fn a_killed_run_goes_on_and_each_message_is_there_once() {
    let (db, topic) = (Db::new(TABLES).await, Topic::new(3).await);
    let (producer, is_over) = (topic.producer(), AtomicBool::new(false));
    topic.fill(&producer, 0..150_000, 3).await;
    let others = async {
        let mut next = 150_000;
        while !is_over.load(Relaxed) {
            topic.fill(&producer, next..next + 10, 3).await;
            next += 10;
        }
        i64::from(next)
    };
    let job = async {
        let some = async || db.number(ALL).await > 0;
        let killed = signal("KILL", &mut load(&db, &topic, "1"), some).await;
        assert_eq!(killed.code, None);
        let before = db.number(ALL).await;
        assert!(before < 150_000, "that was too late");

        // Two processes for the next run. They go on with this one first, and share its partitions.
        let (mut one, mut other) = (load(&db, &topic, "2"), load(&db, &topic, "2"));
        let (one, other) = tokio::join!(run(&mut one), run(&mut other));
        one.with(0);
        other.with(0);
        assert!(db.number(ALL).await >= 150_000);
        is_over.store(true, Relaxed);
    };
    let (written, ()) = tokio::join!(others, job);
    assert!(db.number(ALL).await < written, "nothing has come meanwhile");

    run(&mut load(&db, &topic, "3")).await.with(0);
    assert_eq!(
        (db.number(ALL).await, db.number(DIFFERENT).await),
        (written, written)
    );
    topic.delete().await;
    db.remove().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn transactions_leave_gaps() {
    let (db, topic) = (Db::new(TABLES).await, Topic::new(1).await);
    let mut kafka = topic.kafka.clone();
    let transactions: FutureProducer = kafka.set("transactional.id", &topic.name).create().unwrap();
    let wait = |work: fn(&FutureProducer) -> rdkafka::error::KafkaResult<()>| {
        let transactions = transactions.clone();
        async move {
            tokio::task::spawn_blocking(move || work(&transactions))
                .await
                .unwrap()
                .unwrap()
        }
    };
    wait(|it| it.init_transactions(TEN)).await;
    transactions.begin_transaction().unwrap();
    topic.fill(&transactions, 0..10, 1).await;
    wait(|it| it.commit_transaction(TEN)).await;
    transactions.begin_transaction().unwrap();
    topic.fill(&transactions, 10..20, 1).await;
    wait(|it| it.abort_transaction(TEN)).await;
    topic.ends_at(0, 22).await;

    // The last offsets have no message that anybody could wait for.
    run(&mut load(&db, &topic, "1")).await.with(0);
    assert_eq!(db.number(ALL).await, 10);

    // One is still open, and there are messages behind it.
    transactions.begin_transaction().unwrap();
    topic.fill(&transactions, 20..30, 1).await;
    topic.fill(&topic.producer(), 30..40, 1).await;
    run(&mut load(&db, &topic, "2")).await.with(0);
    assert_eq!(db.number(ALL).await, 10);
    wait(|it| it.commit_transaction(TEN)).await;
    topic.ends_at(0, 43).await;

    // The run has its messages, and cannot save them. What comes meanwhile belongs to the next one.
    db.run("alter table message rename to away").await;
    run(&mut load(&db, &topic, "3")).await.with(1);
    topic.fill(&topic.producer(), 40..50, 1).await;
    db.run("alter table away rename to message").await;
    run(&mut load(&db, &topic, "3")).await.with(0);
    assert_eq!(db.number(ALL).await, 30);
    run(&mut load(&db, &topic, "4")).await.with(0);
    assert_eq!((db.number(ALL).await, db.number(DIFFERENT).await), (40, 40));
    topic.delete().await;
    db.remove().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn messages_that_have_expired_are_missed() {
    let (db, topic) = (Db::new(TABLES).await, Topic::new(1).await);
    let producer = topic.producer();
    topic.fill(&producer, 0..200_000, 1).await;
    let mut first = load(&db, &topic, "1");
    let expire = async {
        while db.number(ALL).await == 0 {
            sleep(Duration::from_millis(2)).await;
        }
        topic.expire(190_000).await;
    };
    let (ended, ()) = tokio::join!(run(&mut first), expire);
    let before = db.number(ALL).await;
    assert!(before < 190_000, "that was too late");

    // Every start ends like this, and nobody takes the rest for all there was.
    let what = format!("the run still has to read from {before} to 200000 of partition 0");
    for ended in [ended, run(&mut load(&db, &topic, "1")).await] {
        let text = ended.with(1);
        assert!(text.contains(&what), "{text}");
    }
    assert_eq!(db.number(ALL).await, before);

    // The same between two runs. The next one would go on with the first one before, so somebody has to give that up.
    topic.fill(&producer, 200_000..200_100, 1).await;
    topic.expire(200_050).await;
    db.give_up(&format!("load {}", topic.name), "1").await;
    let text = run(&mut load(&db, &topic, "2")).await.with(1);
    let (_, sql) = text
        .rsplit_once("To go on with those that are there: ")
        .expect("it does not say what to do");
    db.run(sql.lines().next().unwrap()).await;
    run(&mut load(&db, &topic, "2")).await.with(0);
    assert_eq!(db.number(ALL).await, before + 50);
    topic.delete().await;
    db.remove().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_topic_that_was_made_anew_is_another_one() {
    let (db, topic) = (Db::new(TABLES).await, Topic::new(1).await);
    topic.fill(&topic.producer(), 100_000..500_000, 1).await;
    // In the middle of a start. The new one soon has more messages than the old one, so the offsets alone would not show it.
    let mut first = load(&db, &topic, "1");
    let anew = async {
        while db.number(ALL).await == 0 {
            sleep(Duration::from_millis(2)).await;
        }
        topic.delete().await;
        topic.make(1).await;
        topic.fill(&topic.producer(), 500_000..950_000, 1).await;
    };
    let (ended, ()) = tokio::join!(run(&mut first), anew);
    let new = "select count(*) from message where body >= lpad('500000', 200, '0')::bytea";
    assert_eq!(db.number(new).await, 0);
    let before = db.number(ALL).await;
    assert!(before < 400_000, "that was too late");
    // 1 if the start has looked while there was none.
    assert!(matches!(ended.code, Some(1 | 78)), "{}", ended.text);
    let again = async || {
        let text = run(&mut load(&db, &topic, "1")).await.with(78);
        assert!(text.contains("was deleted and made anew"), "{text}");
    };
    again().await;
    // The same with one that has fewer messages.
    topic.delete().await;
    topic.make(1).await;
    again().await;
    assert_eq!(db.number(ALL).await, before);

    db.give_up(&format!("load {}", topic.name), "1").await;
    topic.fill(&topic.producer(), 500_000..500_010, 1).await;
    run(&mut load(&db, &topic, "2")).await.with(0);
    assert_eq!(db.number(new).await, 10);
    topic.delete().await;
    db.remove().await;
}
