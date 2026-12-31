//! Loads a file of orders and sums them up. Kill it at any moment and start it again. After a kill it waits for up to
//! 30 seconds before it goes on, and after Ctrl-C it goes on at once.
//!
//! ```sh
//! export DATABASE_URL=postgres://localhost/shop
//! cargo run -p batchwright --features postgres --example import_postgres -- orders.csv 2026-12-27
//! ```

use batchwright::postgres::{Pg, PgTx, pool_options};
use batchwright::{Cx, Job, Result, csv};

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

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    let [_, file, day] = &args[..] else {
        return Err("usage: import <file> <day>")?;
    };
    let url = std::env::var("DATABASE_URL")?;
    let store = Pg::new(pool_options().connect(&url).await?);
    store.prepare().await?;

    let report = Job::new("import-orders", day)
        .params(file)
        .stop_on(async { drop(tokio::signal::ctrl_c().await) })
        .run(&store, async |cx| import(cx, file).await)
        .await?;
    if report.already_completed {
        println!("run {} was done before", report.run);
    }
    for step in report.steps {
        println!("{step:?}");
    }
    Ok(())
}
