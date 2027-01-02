//! Loads a file of orders, and tells Prometheus what it does. What it tells, and where it puts that, is in `numbers.rs`.
//!
//! ```sh
//! docker compose up -d --wait postgres pushgateway     # in the folder `examples`
//! PUSHGATEWAY=http://127.0.0.1:9091 cargo run -p watch-prometheus -- prometheus/orders.csv 2027-01-02
//! curl -s http://127.0.0.1:9091/metrics | grep ^batch
//!
//! # In a file. This run is completed already, so all that there is to say is when.
//! METRICS_FILE=target/orders.prom cargo run -p watch-prometheus -- prometheus/orders.csv 2027-01-02
//! ```

mod numbers;

use batchwright::postgres::{Pg, PgTx};
use batchwright::{Cx, Error, Job, Result, csv};
use numbers::Numbers;
use std::env::var;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::sleep;
use tracing::warn;

const JOB: &str = "load-orders";

#[derive(serde::Deserialize)]
struct Order {
    id: i64,
    customer: String,
    amount: i64,
}

async fn load(cx: Cx<PgTx>, file: &str) -> Result<()> {
    let orders = cx.step("load").read(csv::<Order>(file));
    orders.at_least(1).max_rejects(100).write(save).await?;
    Ok(())
}

async fn save(tx: &mut PgTx, orders: &[Order]) -> Result<()> {
    let ids: Vec<_> = orders.iter().map(|order| order.id).collect();
    let customers: Vec<_> = orders.iter().map(|order| &*order.customer).collect();
    let amounts: Vec<_> = orders.iter().map(|order| order.amount).collect();
    let sql = "insert into orders select * from unnest($1::bigint[], $2::text[], $3::bigint[])";
    sqlx::query(sql)
        .bind(ids)
        .bind(customers)
        .bind(amounts)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

async fn run(file: &str, key: &str, numbers: Arc<Numbers>) -> Result<(), Error> {
    let address = var("DATABASE_URL");
    let address = address.unwrap_or("postgres://postgres:batch@127.0.0.1/prometheus".into());
    let store = Pg::connect(&address).await?;
    store.prepare().await?;

    // Whatever becomes of the numbers, the job goes on.
    let publish = async || {
        let told = async {
            numbers.look(&store).await?;
            numbers.publish().await
        };
        if let Err(error) = told.await {
            warn!(error, "the numbers cannot be published");
        }
    };
    let watch = Arc::clone(&numbers);
    let work = Job::new(JOB, key)
        .stop_on_signals()
        .stop_within(Duration::from_secs(20))
        .watch(move |new| watch.add(new))
        .run(&store, async |cx| load(cx, file).await);
    let meanwhile = async {
        loop {
            sleep(Duration::from_secs(15)).await;
            publish().await;
        }
    };
    let ended = tokio::select! {
        ended = work => ended,
        () = meanwhile => unreachable!("it never ends"),
    };
    // Also after an error.
    publish().await;
    ended.map(drop)
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt().init();
    let args: Vec<_> = std::env::args().collect();
    let [_, file, key] = &args[..] else {
        eprintln!("usage: watch-prometheus <file> <key of the run>");
        return ExitCode::from(64);
    };
    let numbers = Arc::new(Numbers::new(JOB).expect("the names of the metrics are right"));
    match run(file, key, numbers).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error:?}");
            error.exit_code().into()
        }
    }
}
