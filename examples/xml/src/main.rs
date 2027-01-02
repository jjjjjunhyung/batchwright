//! Loads the orders of a large XML file into PostgreSQL. Kill it at any moment and start it again: it goes on in the middle of the file.
//!
//! ```sh
//! docker compose up -d --wait postgres     # in the folder `examples`
//! cargo run -p xml-file -- xml/orders.xml 2027-01-02
//! ```
//!
//! batchwright has no reader for XML. Writing one is in `elements.rs`.

mod elements;

use batchwright::postgres::{Pg, PgTx};
use batchwright::{Cx, Error, Job, Result};
use elements::elements;
use serde::Deserialize;
use std::env::var;
use std::process::ExitCode;
use std::time::Duration;

#[derive(Deserialize)]
struct Order {
    // An attribute, and two elements inside of the record.
    #[serde(rename = "@id")]
    id: i64,
    customer: String,
    amount: i64,
}

async fn load(cx: Cx<PgTx>, file: &str) -> Result<()> {
    let orders = cx.step("load").read(elements::<Order>(file));
    let orders = orders
        .at_least(1)
        .max_rejects(10)
        .keep_rejected(|order| format!("order {}", order.id));
    orders.write(save).await?;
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

async fn run(file: &str, key: &str) -> Result<(), Error> {
    let address = var("DATABASE_URL");
    let address = address.unwrap_or("postgres://postgres:batch@127.0.0.1/xml".into());
    let store = Pg::connect(&address).await?;
    store.prepare().await?;
    let job = Job::new("load-orders", key).stop_on_signals();
    let job = job.stop_within(Duration::from_secs(25));
    let report = job.run(&store, async |cx| load(cx, file).await).await?;
    // It also says how many orders were set aside. Somebody has to look at them.
    println!("{report}");
    Ok(())
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt().init();
    let args: Vec<_> = std::env::args().collect();
    let [_, file, key] = &args[..] else {
        eprintln!("usage: xml-file <file> <key of the run>");
        return ExitCode::from(64);
    };
    match run(file, key).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error:?}");
            error.exit_code().into()
        }
    }
}
