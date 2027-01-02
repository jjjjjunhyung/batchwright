//! Where the cases are played: a database, some processes that share it, and somebody who looks at it from nearby.

use crate::cluster::Cluster;
use crate::door::Process;
use batchwright::Result;
use batchwright::mongodb::Mongo;
use futures_util::TryStreamExt;
use mongodb::bson::{Document, doc};
use mongodb::{Client, Collection};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering::SeqCst};

/// How many processes a case has at most.
const PROCESSES: usize = 4;

pub struct Place {
    /// The store without a door. What is asked here is done at once.
    pub near: Mongo,
    client: Client,
    database: String,
    pub all: Vec<Process>,
    pub cluster: Arc<Cluster>,
}

impl Place {
    /// Makes the database, and those for the older states of a cluster.
    pub async fn new(address: &str, database: &str, is_cluster: bool) -> Result<Self> {
        let client = Client::with_uri_str(address).await?;
        let cluster = Arc::new(Cluster::new(client.clone(), database, is_cluster));
        for name in cluster.databases() {
            Mongo::connect(address, &name).await?.prepare().await?;
        }
        let mut all = vec![];
        for _ in 0..PROCESSES {
            all.push(Process::new(address, database, &client, &cluster).await?);
        }
        Ok(Place {
            near: Mongo::connect(address, database).await?,
            client,
            database: database.into(),
            all,
            cluster,
        })
    }

    /// The same with new processes, and without anything that was there.
    pub async fn anew(&self, address: &str) -> Result<Self> {
        self.remove().await?;
        Place::new(address, &self.database, self.cluster.is_on).await
    }

    pub async fn remove(&self) -> Result<()> {
        for name in self.cluster.databases() {
            self.client.database(&name).drop().await?;
        }
        Ok(())
    }

    fn of(&self, table: &str) -> Collection<Document> {
        let database = self.client.database(&self.database);
        database.collection(&format!("batchwright_{table}"))
    }

    /// The rows of a table that are there now, whether that is sure or not.
    pub async fn rows(&self, table: &str, filter: Document) -> Vec<Document> {
        let table = self.of(table);
        let found = table.find(filter).sort(doc! { "_id": 1 }).await;
        let found = found.expect("the server is there");
        found.try_collect().await.expect("the server is there")
    }

    /// Somebody takes a row away by hand.
    pub async fn take_away(&self, table: &str, filter: Document) {
        let gone = self.of(table).delete_one(filter).await;
        gone.expect("the server is there");
    }
}

/// Another number each time, for a start or an owner.
pub fn number() -> i64 {
    static NEXT: AtomicI64 = AtomicI64::new(i64::MAX / 2);
    NEXT.fetch_sub(1, SeqCst)
}

/// A field that every row of this table has.
pub fn text<'a>(row: &'a Document, field: &str) -> &'a str {
    row.get_str(field).expect("every row has it")
}

/// The same for a number.
pub fn whole(row: &Document, field: &str) -> i64 {
    let number = row
        .get_i64(field)
        .or_else(|_| row.get_i32(field).map(Into::into));
    number.expect("every row has it")
}
