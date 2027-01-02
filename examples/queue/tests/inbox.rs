//! Needs PostgreSQL and RabbitMQ: `docker compose up -d --wait postgres rabbitmq`. Other addresses go into `BATCHWRIGHT_PG` and `AMQP`.

use batchwright::{Job, postgres::Pg};
use kit::{Db, new_name, run, server, signal};
use lapin::options::{
    BasicPublishOptions, ConfirmSelectOptions, QueueDeclareOptions, QueueDeleteOptions,
};
use lapin::types::FieldTable;
use lapin::{BasicProperties, Channel, Connection, ConnectionProperties};
use std::time::Duration;
use tokio::process::Command;
use tokio::time::sleep;

const ALL: i64 = 60_000;

fn amqp() -> String {
    server("AMQP", "amqp://guest:guest@127.0.0.1:5672/%2f")
}

/// One of the two programs, with its database and its broker.
fn program(path: &str, db: &Db) -> Command {
    let mut program = Command::new(path);
    program.env("DATABASE_URL", &db.url).env("AMQP", amqp());
    program
}

async fn send(channel: &Channel, queue: &str, id: Option<String>, body: String) {
    let about = BasicProperties::default().with_delivery_mode(2);
    let about = match id {
        Some(id) => about.with_message_id(id.into()),
        None => about,
    };
    let options = BasicPublishOptions::default();
    let sent = channel.basic_publish("".into(), queue.into(), options, body.as_bytes(), about);
    drop(sent.await.unwrap());
}

/// How many messages are there that nobody has at this moment.
async fn left(channel: &Channel, queue: &str) -> u32 {
    let options = QueueDeclareOptions {
        passive: true,
        ..QueueDeclareOptions::durable()
    };
    let queue = channel.queue_declare(queue.into(), options, FieldTable::default());
    queue.await.unwrap().message_count()
}

#[tokio::test(flavor = "multi_thread")]
async fn each_message_counts_once_whoever_is_killed() {
    let (db, queue) = (
        Db::new(include_str!("../tables.sql")).await,
        new_name("payments"),
    );
    let connection = Connection::connect(&amqp(), ConnectionProperties::default()).await;
    let connection = connection.expect("there is no RabbitMQ, see compose.yml");
    let channel = connection.create_channel().await.unwrap();
    channel
        .confirm_select(ConfirmSelectOptions::default())
        .await
        .unwrap();
    channel
        .queue_declare(
            queue.as_str().into(),
            QueueDeclareOptions::durable(),
            FieldTable::default(),
        )
        .await
        .unwrap();
    let body = |n: i64| format!(r#"{{"account": "{}", "amount": {n}}}"#, n % 7);
    for n in 0..ALL {
        send(&channel, &queue, Some(format!("m{n}")), body(n)).await;
        // The sender was not sure.
        if n % 10 == 0 {
            send(&channel, &queue, Some(format!("m{n}")), body(n)).await;
        }
    }
    for n in 0..3 {
        send(
            &channel,
            &queue,
            Some(format!("broken {n}")),
            "not a payment".into(),
        )
        .await;
        send(&channel, &queue, None, body(1_000_000)).await;
    }
    channel.wait_for_confirms().await.unwrap();

    let receive = || {
        let mut program = program(env!("CARGO_BIN_EXE_receive"), &db);
        program.arg(&queue);
        program
    };
    let work = || program(env!("CARGO_BIN_EXE_work"), &db);
    let there = async || db.number("select count(*) from inbox").await;
    let sum = async || {
        db.number("select coalesce(sum(balance), 0)::bigint from account")
            .await
    };
    for more in [0, 2_000] {
        signal("KILL", &mut receive(), async || there().await > more).await;
    }
    run(&mut work()).await.with(0);
    let (first, before) = (sum().await, there().await);
    assert!(before < ALL / 2, "that was too late");
    let is_empty = async || {
        sleep(Duration::from_millis(50)).await;
        there().await == ALL + 6 && left(&channel, &queue).await == 0
    };
    signal("KILL", &mut receive(), is_empty).await;

    let all = ALL * (ALL - 1) / 2 + 3 * 1_000_000;
    signal("KILL", &mut work(), async || sum().await > first).await;
    assert!(sum().await < all, "that was too late");
    // It goes on with the messages of the one that was killed. In the same second it would have the same key anyway.
    sleep(Duration::from_secs(1)).await;
    run(&mut work()).await.with(0);
    assert_eq!(sum().await, all);
    let set_aside = "select count(*) from batchwright_reject where item = 'not a payment'";
    assert_eq!(db.number(set_aside).await, 3);

    // Somebody has repaired one of these.
    let payment = r#"{ "account": "1", "amount": 1000000 }"#;
    let repaired = format!("update inbox set body = '{payment}', run = null where id = 'broken 1'");
    db.run(&repaired).await;
    run(&mut work()).await.with(0);
    assert_eq!(sum().await, all + 1_000_000);

    // An old message is forgotten, unless the run that has it is still open.
    let store = Pg::connect(&db.url).await.unwrap();
    let open = Job::new("another", "1").run(&store, async |_| Err::<(), _>("it fails".into()));
    open.await.unwrap_err();
    let old = "update inbox set received_at = now() - interval '31 days' where id in ('m1', 'm2');
               update inbox set run = (select run from batchwright_run where job = 'another') where id = 'm2'";
    db.run(old).await;
    run(&mut work()).await.with(0);
    let left_of_these = "select count(*) from inbox where id in ('m1', 'm2')";
    assert_eq!(db.number(left_of_these).await, 1);
    assert_eq!(there().await, ALL + 5);

    // Those that were not acknowledged would be there again by now.
    sleep(Duration::from_millis(500)).await;
    assert_eq!(left(&channel, &queue).await, 0);
    channel
        .queue_delete(queue.as_str().into(), QueueDeleteOptions::default())
        .await
        .unwrap();
    db.remove().await;
}
