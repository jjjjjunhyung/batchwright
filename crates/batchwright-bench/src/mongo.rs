//! MongoDB.

use crate::db::{Db, Hand, REFUSED, Row};
use batchwright::mongodb::{Mongo, MongoTx, documents};
use batchwright::{Result, Source};
use futures_util::TryStreamExt;
use mongodb::bson::{Document, doc};
use mongodb::error::ErrorKind;
use mongodb::{ClientSession, Collection, Database};

#[derive(Clone)]
pub struct Mongodb {
    store: Mongo,
    database: Database,
}

pub struct Session(ClientSession);

impl Hand for Session {
    type Link = ClientSession;

    async fn begin(&mut self) -> Result<()> {
        Ok(self.0.start_transaction().await?)
    }

    async fn commit(&mut self) -> Result<()> {
        Ok(self.0.commit_transaction().await?)
    }

    fn link(&mut self) -> &mut ClientSession {
        &mut self.0
    }
}

impl Mongodb {
    fn of(&self, table: &str) -> Collection<Document> {
        self.database.collection(table)
    }

    fn source(&self) -> Collection<Row> {
        self.database.collection("bench_source")
    }
}

fn stored(rows: &[Row]) -> impl Iterator<Item = Document> {
    rows.iter()
        .map(|row| doc! { "_id": row.id, "amount": row.amount })
}

impl Db for Mongodb {
    type Tx = MongoTx;
    type Store = Mongo;
    type Link = ClientSession;
    type Hand = Session;

    const SCHEME: &str = "mongodb";

    async fn connect(address: &str, name: &str) -> Result<Self> {
        let store = Mongo::connect(address, name).await?;
        let database = store.client().database(name);
        Ok(Mongodb { store, database })
    }

    #[cfg(test)]
    async fn remove(self) -> Result<()> {
        Ok(self.database.drop().await?)
    }

    fn store(&self) -> &Mongo {
        &self.store
    }

    fn link(tx: &mut MongoTx) -> &mut ClientSession {
        tx
    }

    async fn hand(&self) -> Result<Session> {
        Ok(Session(self.store.client().start_session().await?))
    }

    async fn name(&self) -> Result<String> {
        let build = self.database.run_command(doc! { "buildInfo": 1 }).await?;
        Ok(format!("MongoDB {}", build.get_str("version")?))
    }

    async fn prepare(&self, source: &[Row]) -> Result<()> {
        self.store.prepare().await?;
        self.of("bench_source").drop().await?;
        for some in source.chunks(10_000) {
            self.of("bench_source").insert_many(stored(some)).await?;
        }
        Ok(())
    }

    async fn clear(&self) -> Result<()> {
        for table in ["bench_rows", "bench_place", "bench_bad"] {
            self.of(table).drop().await?;
        }
        // No transaction can make a collection that others use at the same time.
        let rows = self.database.create_collection("bench_rows");
        rows.validator(doc! { "amount": { "$ne": REFUSED } })
            .await?;
        self.database.create_collection("bench_place").await?;
        self.database.create_collection("bench_bad").await?;
        // Otherwise it does this when it wants to, and one of the two has to wait for it.
        let admin = self.store.client().database("admin");
        admin.run_command(doc! { "fsync": 1 }).await?;
        Ok(())
    }

    async fn written(&self) -> Result<(i64, i64)> {
        let sum =
            doc! { "$group": { "_id": null, "n": { "$sum": 1 }, "sum": { "$sum": "$amount" } } };
        let mut sums = self.of("bench_rows").aggregate([sum]).await?;
        let Some(sum) = sums.try_next().await? else {
            return Ok((0, 0));
        };
        Ok((sum.get_i32("n")?.into(), sum.get_i64("sum")?))
    }

    fn rows(&self) -> impl Source<Item = Row> {
        documents(self.source(), doc! {})
    }

    async fn page(&self, after: i64, rows: usize) -> Result<Vec<Row>> {
        let source = self.source();
        let page = source.find(doc! { "_id": { "$gt": after } });
        let page = page.sort(doc! { "_id": 1 }).limit(rows as i64).await?;
        Ok(page.try_collect().await?)
    }

    async fn insert(&self, link: &mut ClientSession, rows: &[Row]) -> Result<()> {
        let table = self.of("bench_rows");
        table.insert_many(stored(rows)).session(link).await?;
        Ok(())
    }

    async fn save(&self, link: &mut ClientSession, what: &str, at: i64) -> Result<()> {
        let places = self.of("bench_place");
        let save = places.update_one(doc! { "_id": what }, doc! { "$set": { "at": at } });
        save.upsert(true).session(link).await?;
        Ok(())
    }

    async fn saved(&self, link: &mut ClientSession, what: &str) -> Result<i64> {
        let places = self.of("bench_place");
        let place = places.find_one(doc! { "_id": what }).session(link).await?;
        Ok(place.map_or(Ok(0), |place| place.get_i64("at"))?)
    }

    /// An error ends the transaction, but it says which document it is about. So that one is left out the next time.
    async fn insert_good(&self, hand: &mut Session, rows: &[Row], at: i64) -> Result<()> {
        let table = self.of("bench_rows");
        let (mut rows, mut bad) = (rows.to_vec(), vec![]);
        loop {
            hand.begin().await?;
            let insert = table.insert_many(stored(&rows));
            let Err(error) = insert.session(hand.link()).await else {
                break;
            };
            hand.0.abort_transaction().await?;
            let ErrorKind::InsertMany(many) = &*error.kind else {
                Err(error)?
            };
            let refused = many.write_errors.iter().flatten().next();
            let Some(refused) = refused else { Err(error)? };
            let row = rows.remove(refused.index);
            bad.push(doc! { "_id": row.id, "reason": refused.message.as_str() });
        }
        if !bad.is_empty() {
            let table = self.of("bench_bad");
            table.insert_many(bad).session(hand.link()).await?;
        }
        self.save(hand.link(), "bad", at).await?;
        hand.commit().await
    }
}
