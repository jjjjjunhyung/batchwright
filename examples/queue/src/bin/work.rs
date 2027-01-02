//! Adds up the payments that `receive.rs` has put into the table `inbox`. Each of them counts once.
//!
//! Start it again and again, such as every five minutes, and as often as you like at the same time. Each run takes the messages that no
//! other one has:
//!
//! ```sh
//! cargo run -p queue-inbox --bin work
//! ```
//!
//! Each start leaves a run behind, with some rows about it. `batchwright delete 90d --yes` takes the old ones away.
//!
//! # Why it does not read from the queue
//!
//! A step goes on behind a position, and a queue has none. A source that acknowledges what it has read loses what was not saved yet
//! when the process dies, and the run is completed without it.
//!
//! A source can also wait with that. The engine calls its `Reader::saved` after each save, and there it could acknowledge. Then
//! nothing gets lost in a crash, but messages come again, so you need a table with their ids all the same. And such a step must do nothing
//! but write. If a function of `map` fails with an error that passes, the engine asks the source for the same items once more. A queue has
//! only others to give. They are worked on in place of those that were asked for, which are acknowledged and gone.
//!
//! In a table every message stays where it is. A bad one can be looked at and repaired, and with `set run = null` the next run takes it
//! again. And the work can be split into parts, for more than one process.

use batchwright::postgres::{Pg, PgTx, rows};
use batchwright::store::{RunQuery, Store};
use batchwright::{Cx, Error, Job, Result};
use serde::Deserialize;
use std::env::var;
use std::process::ExitCode;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[derive(sqlx::FromRow)]
struct Message {
    body: Vec<u8>,
}

#[derive(Deserialize)]
struct Payment {
    account: String,
    amount: i64,
}

const JOB: &str = "add-up-payments";

async fn work(cx: Cx<PgTx>, store: &Pg) -> Result<()> {
    let run = cx.run();
    // Not all up to some number: a message gets its number before it is committed, so a smaller one can come later.
    let take = cx.step("take").tx(async |tx| {
        let take = sqlx::query("update inbox set run = $1 where run is null").bind(run);
        Ok(take.execute(&mut **tx).await?.rows_affected())
    });
    take.await?;

    let messages = rows::<Message>(store, "select n, body from inbox where run = $1").bind(run);
    cx.step("add up")
        .read(messages.key("n"))
        .max_rejects(100)
        .keep_rejected(|message| String::from_utf8_lossy(&message.body).into())
        .map(async |message| Ok(serde_json::from_slice::<Payment>(&message.body)?))
        .write(add_up)
        .await?;

    // An id has to stay for as long as its message can come again.
    let tidy_up = cx.step("tidy up").tx(async |tx| {
        let sql = "delete from inbox i where received_at < now() - interval '30 days' and run is not null
                   and not exists (select from batchwright_run r where r.run = i.run and r.state = 'open')";
        Ok(sqlx::query(sql).execute(&mut **tx).await?.rows_affected())
    });
    tidy_up.await?;
    Ok(())
}

async fn add_up(tx: &mut PgTx, payments: &[Payment]) -> Result<()> {
    let of = |payment: &Payment| (payment.account.clone(), payment.amount);
    let (names, amounts): (Vec<_>, Vec<_>) = payments.iter().map(of).unzip();
    let sql = "insert into account
               select name, sum(amount)::bigint from unnest($1::text[], $2::bigint[]) as payment (name, amount) group by name
               on conflict (name) do update set balance = account.balance + excluded.balance";
    sqlx::query(sql)
        .bind(names)
        .bind(amounts)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

async fn run() -> Result<(), Error> {
    let address = var("DATABASE_URL");
    let address = address.unwrap_or("postgres://postgres:batch@127.0.0.1/queue".into());
    let store = Pg::connect(&address).await?;
    store.prepare().await?;

    // A run that was not completed still has its messages, and no other one takes them. So these come first, and then a new one.
    let open = store.runs(&RunQuery::new().job(JOB).open()).await?;
    let open = open.into_iter().rev().map(|run| run.key);
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    let now = now.unwrap_or_default().as_millis().to_string();
    for key in open.chain([now]) {
        let job = Job::new(JOB, key).stop_on_signals();
        let job = job.stop_within(Duration::from_secs(25));
        let report = job.run(&store, async |cx| work(cx, &store).await);
        println!("{}", report.await?);
    }
    Ok(())
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt().init();
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error:?}");
            error.exit_code().into()
        }
    }
}
