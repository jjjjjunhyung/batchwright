//! The examples for MongoDB in the guide and in the documentation of the functions, each in a job that ends.
//!
//! `BATCHWRIGHT_MONGODB` is the address of a server on which the tests make databases of their own. Without it they are skipped.

mod shop;

use batchwright::mongodb::{Mongo, MongoTx};
use batchwright::store::Store;
use batchwright::{Cx, Job, Part, Result, list};
use batchwright_guide::{
    file, first_job, mongodb as module, mongodb_documents, read_in, table_to_table,
};
use futures_util::TryStreamExt;
use futures_util::future::try_join;
use mongodb::bson::{Bson, DateTime, Document, doc};
use mongodb::{Collection, Database};
use shop::{Shop, block, folder, on_mongodb};
use std::fs;
use std::time::Duration;
use tokio::time::sleep;

const TABLES: &str = include_str!("../../../docs/tables.md");

/// Runs the function of an example as a job with this key.
async fn job<T: serde::Serialize + serde::de::DeserializeOwned>(
    shop: &Shop<Mongo>,
    key: &str,
    work: impl AsyncFnOnce(Cx<MongoTx>) -> Result<T>,
) -> Result<T> {
    Ok(Job::new("example", key).run(&shop.store, work).await?.value)
}

fn database(shop: &Shop<Mongo>) -> Database {
    shop.store.client().database(&shop.name)
}

#[tokio::test]
async fn the_first_job_works_with_the_other_writer() -> Result<()> {
    on_mongodb(&["orders"], async |shop| {
        use first_job::with_mysql_or_mongodb_2::{Order, import};
        read_in(&folder("mongodb"));
        fs::write(
            file("orders.csv"),
            "id,customer,amount\n1,kim,500\n2,lee,700\n3,park,650\n",
        )?;
        let orders: Collection<Order> = database(shop).collection("orders");
        let load = async |cx| import(cx, &file("orders.csv"), &orders).await;
        job(shop, "1", load).await?;
        let orders = orders.clone_with_type::<Document>();
        let park = orders.find_one(doc! { "_id": 3_i64 });
        let park = park.await?.expect("it is there");
        assert_eq!(park.get_str("customer")?, "park");
        Ok(())
    })
    .await
}

/// The example sends all changes with one call, which a server knows from version 8.0 on.
#[tokio::test]
async fn one_call_changes_many_documents() -> Result<()> {
    on_mongodb(&["sale"], async |shop| {
        use table_to_table::writing_with_one_statement_2::{Sale, save};
        let admin = shop.store.client().database("admin");
        let server = admin.run_command(doc! { "buildInfo": 1 }).await?;
        if server.get_array("versionArray")?[0].as_i32() < Some(8) {
            eprintln!("This is skipped: {} is too old", server.get_str("version")?);
            return Ok(());
        }
        let sales: Collection<Sale> = database(shop).collection("sale");
        for (key, amount) in [("1", 5), ("2", 7)] {
            let write = async |cx: Cx<MongoTx>| {
                let orders = cx.step("sales").read(list("orders", (1..=2_500).collect()));
                let orders = orders.map(async |order_id: i64| Ok(Sale { order_id, amount }));
                orders
                    .write(async |tx, some| save(tx, &sales, some).await)
                    .await?;
                Ok(())
            };
            job(shop, key, write).await?;
            let count = sales.count_documents(doc! { "amount": amount }).await?;
            assert_eq!(
                (count, sales.count_documents(doc! {}).await?),
                (2_500, 2_500)
            );
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn the_functions_of_the_module_do_what_they_say() -> Result<()> {
    on_mongodb(&["orders"], async |shop| {
        let orders: Collection<Document> = database(shop).collection("orders");
        // The `_id`s have several types. A query with `$gt` alone finds only some of them.
        let ids = (1..=2_000).map(|n| match n % 3 {
            0 => Bson::from(format!("order {n}")),
            1 => Bson::from(n),
            _ => Bson::from(f64::from(n) + 0.5),
        });
        let at = DateTime::parse_rfc3339_str("2026-12-27T12:00:00Z")?;
        let all = ids.map(|id| doc! { "_id": id, "day": "2025-12-27", "at": at });
        orders.insert_many(all.collect::<Vec<_>>()).await?;
        module::prepare::example().await?;

        let source = module::module_2::source(orders.clone());
        let read = async |cx: Cx<MongoTx>| {
            let items = cx
                .step("read")
                .read(source)
                .write(async |_, _| Ok(()))
                .await?;
            Ok(items.read)
        };
        assert_eq!(job(shop, "1", read).await?, 2_000);

        let (begin, end) = ("2026-12-27T00:00:00Z", "2026-12-28T00:00:00Z");
        let (begin, end) = (
            DateTime::parse_rfc3339_str(begin)?,
            DateTime::parse_rfc3339_str(end)?,
        );
        let of_day =
            async |cx| mongodb_documents::documents_2::job(cx, orders.clone(), begin, end).await;
        job(shop, "2", of_day).await?;
        let run = shop.store.find("example", "2").await?.expect("it is there");
        assert_eq!(run.counts.read, 2_000);

        // What is there already is left out.
        let write = async |cx: Cx<MongoTx>| {
            let new = vec![
                doc! { "_id": 1, "day": "new" },
                doc! { "_id": "new", "day": "new" },
            ];
            let new = cx.step("write").read(list("new", new));
            new.write(async |tx, new| module::mongotx::write(orders.clone(), tx, new).await)
                .await?;
            Ok(())
        };
        job(shop, "3", write).await?;
        let new: Vec<Document> = orders
            .find(doc! { "day": "new" })
            .await?
            .try_collect()
            .await?;
        assert_eq!(new, [doc! { "_id": "new", "day": "new" }]);

        // The example at the top deletes those of one day.
        module::module::start().await?;
        assert_eq!(orders.count_documents(doc! {}).await?, 1);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn the_documents_of_a_day_are_read() -> Result<()> {
    on_mongodb(&["orders"], async |shop| {
        use mongodb_documents::documents::{Order, job as of_day};
        let orders = database(shop).collection::<Document>("orders");
        let all = (1..=3_000_i64)
            .map(|id| doc! { "_id": id, "amount": id, "day": format!("{}", id % 2) });
        orders.insert_many(all.collect::<Vec<_>>()).await?;
        let orders = orders.clone_with_type::<Order>();
        job(shop, "1", async |cx| of_day(cx, orders, "1").await).await?;
        let run = shop.store.find("example", "1").await?.expect("it is there");
        assert_eq!(run.counts.read, 1_500);
        Ok(())
    })
    .await
}

/// The chapter about the settings counts up to 20 connections of a process, if its address does not say anything about it.
#[tokio::test]
async fn a_process_has_no_more_connections_than_the_page_says() -> Result<()> {
    on_mongodb(&["rows"], async |shop| {
        let address = format!("{}&appName={}", shop.address, shop.name);
        let store = Mongo::connect(&address, &shop.name).await?;
        let rows: Collection<Document> = store.client().database(&shop.name).collection("rows");
        let work = async |cx: Cx<MongoTx>| {
            let parts = cx.step("rows").parts(async || Ok((0..60).collect()));
            let each = async |part: Part<MongoTx>, number: i64| {
                let write = async |tx: &mut MongoTx| {
                    sleep(Duration::from_millis(50)).await;
                    rows.insert_one(doc! { "_id": number }).session(&mut **tx).await?;
                    Ok(())
                };
                Ok(part.tx(write).await?)
            };
            parts.each(20, each).await?;
            Ok(())
        };
        let working = async {
            let report = Job::new("example", "1").run(&store, work).await?;
            assert!(report.is_clean());
            Ok(())
        };
        let (admin, mut most) = (shop.store.client().database("admin"), 0);
        let looking = async {
            while rows.count_documents(doc! {}).await? < 60 {
                // Beside these the driver has some of its own, by which it watches the server.
                let all = doc! { "$currentOp": { "allUsers": true, "idleConnections": true } };
                let its = doc! { "$match": { "appName": &shop.name, "connectionId": { "$exists": true } } };
                let its = admin.aggregate([all, its, doc! { "$count": "count" }]).await?;
                let its: Vec<Document> = its.try_collect().await?;
                let count = its.first().map_or(Ok(0), |its| its.get_i32("count"))?;
                most = most.max(count);
            }
            Ok::<_, batchwright::BoxError>(())
        };
        try_join(working, looking).await?;
        assert!((8..=24).contains(&most), "{most}");
        Ok(())
    })
    .await
}

/// An object of JavaScript as it stands in a script, with names and without quotes around them.
fn from_javascript(script: &str) -> Result<Bson> {
    let mut json = String::new();
    let mut is_text = false;
    let mut letters = script.chars().peekable();
    while let Some(letter) = letters.next() {
        is_text ^= letter == '"';
        // A comma behind the last item is no JSON.
        let next = letters.clone().find(|next| !next.is_whitespace());
        if letter == ',' && !is_text && next.is_some_and(|next| "]}".contains(next)) {
            continue;
        }
        if is_text || !(letter.is_alphabetic() || letter == '$') {
            json.push(letter);
            continue;
        }
        let mut word = letter.to_string();
        while let Some(more) = letters.next_if(|c| c.is_alphanumeric() || "_$".contains(*c)) {
            word.push(more);
        }
        json += &match &*word {
            "null" | "true" | "false" => word,
            name => format!("\"{name}\""),
        };
    }
    let value: serde_json::Value = serde_json::from_str(&json)?;
    Ok(mongodb::bson::to_bson(&value)?)
}

/// What the page about the tables shows for a client of MongoDB: the runs that nobody works on, and how to delete old ones by hand.
#[tokio::test]
async fn the_queries_for_the_collections_work() -> Result<()> {
    on_mongodb(&[], async |shop| {
        let (query, delete) = (block(TABLES, "js", 0), block(TABLES, "js", 1));
        let (_, query) = query
            .split_once("db.batchwright_run.aggregate(")
            .expect("a query");
        let (query, _) = query.rsplit_once(')').expect("its end");
        let Bson::Array(stages) = from_javascript(query)? else {
            panic!("these are no stages: {query}");
        };
        let stages: Vec<_> = stages
            .iter()
            .filter_map(Bson::as_document)
            .cloned()
            .collect();
        let failed = Job::new("import", "failed").run(&shop.store, async |cx| {
            Ok(cx
                .step("load")
                .run(async |_| Err::<(), _>("there is no file".into()))
                .await?)
        });
        assert!(failed.await.is_err());
        job(shop, "completed", async |_| Ok(())).await?;
        let runs: Collection<Document> = database(shop).collection("batchwright_run");
        let open: Vec<Document> = runs.aggregate(stages).await?.try_collect().await?;
        let [run] = &open[..] else {
            panic!("one run is open: {open:?}");
        };
        let last = run.get_array("last")?[0]
            .as_document()
            .expect("its last start");
        assert_eq!(
            (run.get_str("key")?, last.get_str("ending")?),
            ("failed", "failed")
        );
        assert!(last.get_str("failure")?.contains("there is no file"));

        // Nothing stays behind that belongs to a run.
        let (_, names) = delete
            .split_once("const name of ")
            .expect("the collections");
        let (names, _) = names.split_once(')').expect("its end");
        let Bson::Array(mut names) = from_javascript(names)? else {
            panic!("these are no names: {names}");
        };
        names.extend(["run", "version"].map(Bson::from));
        let mut names: Vec<_> = names
            .iter()
            .filter_map(Bson::as_str)
            .map(|name| format!("batchwright_{name}"))
            .collect();
        names.sort();
        let mut all = database(shop).list_collection_names().await?;
        all.sort();
        assert_eq!(names, all);
        Ok(())
    })
    .await
}
