//! What the job writes in MongoDB.

use super::batchwright::mongodb::{Mongo, MongoTx};
use super::batchwright::{Error, Result};
use super::{Db, Row};
use crate::work::Place;
use futures_util::TryStreamExt;
use mongodb::Collection;
use mongodb::bson::oid::ObjectId;
use mongodb::bson::{Document, doc};

#[derive(Clone)]
pub struct Mongodb {
    store: Mongo,
    written: Collection<Document>,
}

impl Db for Mongodb {
    type Tx = MongoTx;
    type Store = Mongo;
    type Key = ObjectId;

    async fn connect(place: &Place) -> Result<Self> {
        let Place { server, database } = place;
        // So that the parent can tell what the processes of this case have left open.
        let store = Mongo::connect(&format!("{server}&appName={database}"), database).await?;
        let written = store.client().database(database).collection("written");
        Ok(Mongodb { store, written })
    }

    fn store(&self) -> &Mongo {
        &self.store
    }

    async fn prepare(&self) -> Result<(), Error> {
        self.store.prepare().await
    }

    fn key(id: i64) -> ObjectId {
        // All behind the last letter is the number.
        let text = format!("6a0fb3cf{id:016}");
        ObjectId::parse_str(text).expect("it has 24 digits")
    }

    async fn write(&self, tx: &mut MongoTx, step: &str, rows: &[Row]) -> Result<()> {
        let rows = rows.iter();
        let rows = rows.map(|(id, n)| doc! { "step": step, "id": id, "n": n });
        self.written.insert_many(rows).session(&mut **tx).await?;
        Ok(())
    }

    async fn total(&self, tx: &mut MongoTx, steps: &[&str]) -> Result<Row> {
        let these = doc! { "step": { "$in": steps } };
        let mut rows = self.written.find(these).session(&mut **tx).await?;
        let rows: Vec<Document> = rows.stream(tx).try_collect().await?;
        let numbers = rows.iter().map(|row| row.get_i64("n"));
        let sum: i64 = numbers.sum::<Result<_, _>>()?;
        Ok((rows.len() as i64, sum))
    }
}
