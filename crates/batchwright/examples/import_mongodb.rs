//! Loads a file of orders and sums them up. Kill it at any moment and start it again. After a kill it waits for up to
//! 30 seconds before it goes on, and after Ctrl-C it goes on at once.
//!
//! ```sh
//! export MONGODB_URI='mongodb://localhost/?replicaSet=rs'
//! cargo run -p batchwright --features mongodb --example import_mongodb -- orders.csv 2026-12-27
//! ```

use batchwright::mongodb::{Mongo, MongoTx};
use batchwright::{Cx, Error, Job, Result, csv};
use futures_util::TryStreamExt;
use mongodb::bson::{Document, doc};
use mongodb::{Collection, Database};
use serde::{Deserialize, Serialize};
use std::process::ExitCode;

#[derive(Debug, Serialize, Deserialize)]
struct Order {
    #[serde(rename(serialize = "_id"))]
    id: i64,
    amount: i64,
}

async fn import(cx: Cx<MongoTx>, shop: Database, file: &str) -> Result<()> {
    let (orders, totals): (Collection<Order>, Collection<Document>) =
        (shop.collection("orders"), shop.collection("totals"));
    let load = cx
        .step("load")
        .read(csv::<Order>(file))
        .chunks(1000)
        .max_rejects(10);
    let save = async |tx: &mut MongoTx, some: &[Order]| {
        orders.insert_many(some).session(&mut **tx).await?;
        Ok(())
    };
    load.write(save).await?;

    let total = cx.step("total").tx(async |tx| {
        let sum = [doc! { "$group": { "_id": null, "amount": { "$sum": "$amount" } } }];
        let mut sums = orders.aggregate(sum).session(&mut **tx).await?;
        let sums: Vec<_> = sums.stream(tx).try_collect().await?;
        let total = sums
            .first()
            .and_then(|sum| sum.get_i64("amount").ok())
            .unwrap_or(0);
        totals
            .insert_one(doc! { "amount": total })
            .session(&mut **tx)
            .await?;
        Ok(total)
    });
    println!("total {}", total.await?);
    Ok(())
}

async fn run(file: &str, day: &str) -> Result<(), Error> {
    let address = std::env::var("MONGODB_URI").expect("MONGODB_URI says where the orders go");
    let store = Mongo::connect(&address, "batchwright").await?;
    store.prepare().await?;

    let shop = store.client().database("shop");
    // A transaction cannot read a collection that is made while it runs.
    let _ = shop.create_collection("orders").await;
    let _ = shop.create_collection("totals").await;

    let job = Job::new("import-orders", day).params(&file);
    let job = job.stop_on_signals();
    let work = async |cx| import(cx, shop, file).await;
    let report = job.run(&store, work).await?;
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
        eprintln!("usage: import_mongodb <file> <day>");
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
