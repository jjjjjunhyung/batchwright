//! As the JSON that MongoDB has for its types.

use super::{start, stop_here};
use crate::old::recorded::Around;
use crate::work::Place;
use batchwright::Result;
use batchwright_old::mongodb::{Mongo, MongoTx};
use futures_util::TryStreamExt;
use mongodb::bson::{Bson, Document, doc};
use mongodb::{Collection, Database};
use serde_json::{Map, Value};
use std::path::PathBuf;

const COLLECTIONS: [&str; 8] = [
    "batchwright_version",
    "batchwright_run",
    "batchwright_start",
    "batchwright_step",
    "batchwright_part",
    "batchwright_lease",
    "batchwright_reject",
    "rows",
];

pub async fn make(place: &Place) -> Result<()> {
    let store = store(place).await?;
    store.prepare().await?;
    of(&store, place).create_collection("rows").await?;
    Ok(())
}

async fn store(place: &Place) -> Result<Mongo> {
    Mongo::connect(&place.server, &place.database).await
}

fn of(store: &Mongo, place: &Place) -> Database {
    store.client().database(&place.database)
}

struct Here {
    rows: Collection<Document>,
    folder: PathBuf,
}

impl Around for Here {
    type Tx = MongoTx;

    async fn put(&self, tx: &mut MongoTx, row: i64) -> Result<()> {
        let insert = self.rows.insert_one(doc! { "_id": row });
        insert.session(&mut **tx).await?;
        Ok(())
    }

    fn send(&self, _: &str, _: Vec<i64>, _: bool) {}

    async fn stop_here(&self, point: &str) {
        stop_here(point).await;
    }

    fn folder(&self) -> PathBuf {
        self.folder.clone()
    }
}

pub async fn half(place: &Place, folder: PathBuf) -> Result<()> {
    let store = store(place).await?;
    let rows = of(&store, place).collection("rows");
    start(&store, &Here { rows, folder }).await
}

/// The collections with all of their documents, and the database goes away.
pub async fn take(place: &Place) -> Result<String> {
    let store = store(place).await?;
    let database = of(&store, place);
    let mut all = Map::new();
    for name in COLLECTIONS {
        let rows = database.collection::<Document>(name);
        let rows = rows.find(doc! {}).sort(doc! { "_id": 1 }).await?;
        let rows: Vec<_> = rows.try_collect().await?;
        let rows = rows.into_iter();
        let rows = rows.map(|row| Bson::Document(row).into_canonical_extjson());
        all.insert(name.into(), rows.collect());
    }
    database.drop().await?;
    Ok(serde_json::to_string_pretty(&Value::Object(all))? + "\n")
}
