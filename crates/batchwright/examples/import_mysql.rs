//! Loads a file of orders and sums them up. Kill it at any moment and start it again. After a kill it waits for up to
//! 30 seconds before it goes on, and after Ctrl-C it goes on at once. MariaDB has the same address.
//!
//! ```sh
//! export DATABASE_URL=mysql://root@localhost/shop
//! cargo run -p batchwright --features mysql --example import_mysql -- orders.csv 2026-12-27
//! ```

use batchwright::mysql::{Mysql, MysqlTx};
use batchwright::{Cx, Job, Result, csv};
use sqlx::QueryBuilder;

#[derive(serde::Deserialize)]
struct Order {
    id: i64,
    amount: i64,
}

async fn import(cx: Cx<MysqlTx>, file: &str) -> Result<()> {
    cx.step("load")
        .read(csv::<Order>(file))
        .chunks(1000)
        .max_rejects(10)
        .write(save)
        .await?;
    let total: i64 = cx
        .step("total")
        .tx(async |tx| {
            let sum = "select cast(coalesce(sum(amount), 0) as signed) from orders";
            let total = sqlx::query_scalar(sum).fetch_one(&mut **tx).await?;
            let insert = sqlx::query("insert into totals values (?)").bind(total);
            insert.execute(&mut **tx).await?;
            Ok(total)
        })
        .await?;
    println!("total {total}");
    Ok(())
}

async fn save(tx: &mut MysqlTx, orders: &[Order]) -> Result<()> {
    let mut insert = QueryBuilder::new("insert into orders (id, amount) ");
    insert.push_values(orders, |mut row, order| {
        row.push_bind(order.id).push_bind(order.amount);
    });
    // An error undoes only this statement, and the transaction goes on. So do not pass over it.
    insert.build().execute(&mut **tx).await?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    let [_, file, day] = &args[..] else {
        return Err("usage: import <file> <day>")?;
    };
    let store = Mysql::connect(&std::env::var("DATABASE_URL")?).await?;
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
