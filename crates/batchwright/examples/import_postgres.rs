//! Loads a file of orders and sums them up. Kill it at any moment and start it again. After a kill it waits for up to
//! 30 seconds before it goes on, and after Ctrl-C it goes on at once.
//!
//! It needs two tables:
//!
//! ```sql
//! create table orders (id bigint primary key, amount bigint not null);
//! create table totals (amount bigint not null);
//! ```
//!
//! ```sh
//! export DATABASE_URL=postgres://localhost/shop
//! cargo run -p batchwright --features postgres --example import_postgres -- orders.csv 2026-12-27
//! ```

use batchwright::postgres::{Pg, PgTx};
use batchwright::{Cx, Error, Job, Result, csv};
use std::process::ExitCode;

#[derive(serde::Deserialize)]
struct Order {
    id: i64,
    amount: i64,
}

async fn import(cx: Cx<PgTx>, file: &str) -> Result<()> {
    cx.step("load")
        .read(csv::<Order>(file))
        .chunks(1000)
        .max_rejects(10)
        .write(save)
        .await?;
    let total: i64 = cx
        .step("total")
        .tx(async |tx| {
            let sql = "insert into totals select coalesce(sum(amount), 0)::bigint from orders returning amount";
            Ok(sqlx::query_scalar(sql).fetch_one(&mut **tx).await?)
        })
        .await?;
    println!("total {total}");
    Ok(())
}

async fn save(tx: &mut PgTx, orders: &[Order]) -> Result<()> {
    let (ids, amounts): (Vec<_>, Vec<_>) = orders.iter().map(|o| (o.id, o.amount)).unzip();
    sqlx::query("insert into orders select * from unnest($1::bigint[], $2::bigint[])")
        .bind(ids)
        .bind(amounts)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

async fn run(file: &str, day: &str) -> Result<(), Error> {
    let address = std::env::var("DATABASE_URL").expect("DATABASE_URL says where the orders go");
    let store = Pg::connect(&address).await?;
    store.prepare().await?;

    let job = Job::new("import-orders", day).params(&file);
    let job = job.stop_on_signals();
    let report = job.run(&store, async |cx| import(cx, file).await).await?;
    println!("{report}");
    if !report.is_clean() {
        eprintln!("some rows were set aside, and somebody has to look at them");
    }
    Ok(())
}

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<_> = std::env::args().collect();
    let [_, file, day] = &args[..] else {
        eprintln!("usage: import_postgres <file> <day>");
        return ExitCode::from(64);
    };
    match run(file, day).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error:?}");
            // 75: start it again later. 78: look at it first. 1: nobody can tell.
            error.exit_code().into()
        }
    }
}
