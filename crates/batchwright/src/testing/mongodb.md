
# With MongoDB

The same with a database for each test, which takes two or three times as long:

```
use batchwright::mongodb::{Mongo, MongoTx};
use batchwright::testing::at_every_crash;
use batchwright::{Cx, Job, Result, list};
use mongodb::{Collection, bson::{Document, doc}};

async fn import(store: &Mongo, orders: &Collection<Document>, day: &str) -> Result<()> {
    let report = Job::new("import", day).run(store, async |cx: Cx<MongoTx>| {
        let new = cx.step("load").read(list("orders", vec![1_i64, 2, 3, 4, 5]));
        new.chunks(2).write(async |tx, rows: &[i64]| {
            let rows = rows.iter().map(|id| doc! { "order": id });
            orders.insert_many(rows).session(&mut **tx).await?;
            Ok(())
        }).await?;
        Ok(())
    }).await?;
    println!("{report:?}");
    Ok(())
}

/// A database with what the job needs, and with nothing from the last time.
async fn database(address: &str, name: &str) -> Result<Mongo> {
    let store = Mongo::connect(address, name).await?;
    store.client().database(name).drop().await?;
    store.prepare().await?;
    Ok(store)
}

# /*
#[tokio::test]
async fn every_order_is_there_once() -> Result<()> {
    let store = database(&std::env::var("MONGODB_URI")?, "test_import").await?;
# */
# async fn every_order_is_there_once() -> Result<()> {
#     let Ok(address) = std::env::var("BATCHWRIGHT_MONGODB") else { return Ok(()) };
#     let store = database(&address, "test_import").await?;
    let orders = store.client().database("test_import").collection("orders");
    at_every_crash(async |crash| {
        orders.delete_many(doc! {}).await?;
        let day = format!("day {}", crash.number());
        crash.run(async || import(&store, &orders, &day).await).await?;
        assert_eq!(orders.count_documents(doc! {}).await?, 5);
        Ok(())
    }).await;
    Ok(())
}
# #[tokio::main]
# async fn main() -> Result<()> { every_order_is_there_once().await }
```
