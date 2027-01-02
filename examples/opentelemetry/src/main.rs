//! Loads a file of orders, and tells OpenTelemetry what it does. What it tells is in `telemetry.rs`.
//!
//! ```sh
//! docker compose up -d --wait postgres     # in the folder `examples`
//! docker compose up otel-collector         # in another window, it shows what it gets
//! cargo run -p watch-opentelemetry -- opentelemetry/orders.csv 2027-01-02
//! ```

mod telemetry;

use batchwright::postgres::{Pg, PgTx};
use batchwright::{Cx, Error, Job, Result, csv};
use opentelemetry::trace::Status;
use std::env::var;
use std::process::ExitCode;
use std::time::Duration;
use telemetry::{Numbers, Telemetry};
use tracing::Span;
use tracing_opentelemetry::OpenTelemetrySpanExt;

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

async fn run(file: &str, key: &str, numbers: Numbers) -> Result<(), Error> {
    let address = var("DATABASE_URL");
    let address = address.unwrap_or("postgres://postgres:batch@127.0.0.1/opentelemetry".into());
    let store = Pg::connect(&address).await?;
    store.prepare().await?;
    let job = Job::new("load-orders", key)
        .stop_on_signals()
        .stop_within(Duration::from_secs(20))
        .watch(move |new| numbers.add(new));
    let work = job.run(&store, async |cx| {
        let done = load(cx, file).await;
        if let Err(error) = &done {
            // The function of the job is called in the span of the start, which looks like a good one unless somebody says this.
            Span::current().set_status(Status::error(error.to_string()));
        }
        done
    });
    work.await.map(drop)
}

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<_> = std::env::args().collect();
    let [_, file, key] = &args[..] else {
        eprintln!("usage: watch-opentelemetry <file> <key of the run>");
        return ExitCode::from(64);
    };
    let telemetry =
        Telemetry::start("load-orders").expect("the settings of the exporter are right");
    let ended = run(file, key, telemetry.numbers()).await;
    telemetry.end();
    match ended {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error:?}");
            error.exit_code().into()
        }
    }
}
