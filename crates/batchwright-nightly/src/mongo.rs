//! MongoDB.

use crate::db::{Count, Db, Goes, Total};
use batchwright::Result;
use batchwright::mongodb::{Mongo, MongoTx};
use futures_util::TryStreamExt;
use mongodb::bson::{Bson, DateTime, Document, doc};
use mongodb::options::ClientOptions;
use mongodb::{Collection, Database};

#[derive(Clone)]
pub struct Mongodb {
    store: Mongo,
    database: Database,
}

impl Mongodb {
    fn of(&self, table: &str) -> Collection<Document> {
        self.database.collection(table)
    }
}

/// Documents with the same fields are in the order of these. So the `_id` is the only index that is needed.
fn id(day: &str, version: impl Into<Bson>) -> Document {
    doc! { "day": day, "version": version.into() }
}

fn versions(rows: &[Count]) -> impl Iterator<Item = i64> {
    rows.iter().map(|row| row.version)
}

impl Db for Mongodb {
    type Tx = MongoTx;
    type Store = Mongo;

    async fn connect(address: &str) -> Result<Self> {
        let database = ClientOptions::parse(address).await?.default_database;
        let database = database.ok_or("the address has to name a database")?;
        let store = Mongo::connect(address, &database).await?;
        let database = store.client().database(&database);
        Ok(Mongodb { store, database })
    }

    fn store(&self) -> &Mongo {
        &self.store
    }

    async fn prepare(&self) -> Result<()> {
        self.store.prepare().await?;
        // No transaction can make a collection that others use at the same time.
        let there = self.database.list_collection_names().await?;
        for table in ["downloads", "sums", "days"] {
            if !there.iter().any(|name| name == table) {
                self.database.create_collection(table).await?;
            }
        }
        Ok(())
    }

    async fn insert(&self, tx: &mut MongoTx, day: &str, rows: &[Count]) -> Result<()> {
        let rows = rows.iter();
        let rows = rows.map(|row| doc! { "_id": id(day, row.version), "downloads": row.downloads });
        let table = self.of("downloads");
        table.insert_many(rows).session(&mut **tx).await?;
        Ok(())
    }

    async fn sum(&self, tx: &mut MongoTx, rows: &[Count], goes: Goes) -> Result<()> {
        let sign = goes.sign();
        let sum = rows.iter().map(|row| {
            let more = doc! { "days": sign, "downloads": sign * row.downloads };
            doc! { "q": { "_id": row.version }, "u": { "$inc": more }, "upsert": true }
        });
        let sum = doc! { "update": "sums", "updates": Bson::from_iter(sum), "ordered": false };
        let answer = self.database.run_command(sum).session(&mut **tx).await?;
        // The driver does not look into the answer to a command.
        if let Ok(errors) = answer.get_array("writeErrors") {
            return Err(format!("the sums cannot be written: {errors:?}").into());
        }
        if let Goes::Out = goes {
            let none = doc! { "_id": { "$in": Bson::from_iter(versions(rows)) }, "days": 0 };
            self.of("sums").delete_many(none).session(&mut **tx).await?;
        }
        Ok(())
    }

    async fn remove(&self, tx: &mut MongoTx, day: &str, rows: &[Count]) -> Result<()> {
        let ids = versions(rows).map(|version| id(day, version));
        let these = doc! { "_id": { "$in": Bson::from_iter(ids) } };
        let table = self.of("downloads");
        table.delete_many(these).session(&mut **tx).await?;
        Ok(())
    }

    async fn page(&self, day: &str, after: Option<i64>) -> Result<Vec<Count>> {
        let after = id(day, after.map_or(Bson::MinKey, Bson::Int64));
        let page = doc! { "_id": { "$gt": after, "$lt": id(day, Bson::MaxKey) } };
        let table = self.of("downloads");
        let page = table.find(page).sort(doc! { "_id": 1 }).limit(2000).await?;
        let page: Vec<_> = page.try_collect().await?;
        let count = |row: &Document| {
            Ok(Count {
                version: row.get_document("_id")?.get_i64("version")?,
                downloads: row.get_i64("downloads")?,
            })
        };
        page.iter().map(count).collect()
    }

    async fn too_old(&self, keep: u32) -> Result<Vec<String>> {
        let table = self.of("days");
        let old = table.find(doc! { "is_gone": false });
        let old = old.sort(doc! { "at": -1, "_id": 1 }).skip(keep.into());
        let old: Vec<_> = old.await?.try_collect().await?;
        let day = |row: &Document| Ok(row.get_str("_id")?.to_owned());
        old.iter().map(day).collect()
    }

    async fn total(&self, tx: &mut MongoTx, day: &str) -> Result<Total> {
        let (rows, days) = (self.of("downloads"), self.of("days"));
        let there = doc! { "is_gone": false };
        let mut there = days.find(there).session(&mut **tx).await?;
        let there: Vec<_> = there.stream(tx).try_collect().await?;
        for row in there {
            let day = row.get_str("_id")?;
            let any = rows.find_one(all_of(day)).session(&mut **tx).await?;
            if any.is_none() {
                let gone = doc! { "$set": { "is_gone": true } };
                let gone = days.update_one(doc! { "_id": day }, gone);
                gone.session(&mut **tx).await?;
            }
        }
        let sum = doc! { "_id": null, "versions": { "$sum": 1_i64 }, "downloads": { "$sum": "$downloads" } };
        let sum = [doc! { "$match": all_of(day) }, doc! { "$group": sum }];
        let mut sums = rows.aggregate(sum).session(&mut **tx).await?;
        let sums: Vec<_> = sums.stream(tx).try_collect().await?;
        let number = |name| sums.first().map_or(Ok(0), |sum| sum.get_i64(name));
        let total = Total {
            versions: number("versions")?,
            downloads: number("downloads")?,
        };
        let row = doc! {
            "_id": day, "versions": total.versions, "downloads": total.downloads, "at": DateTime::now(), "is_gone": false
        };
        days.insert_one(row).session(&mut **tx).await?;
        Ok(total)
    }
}

/// All rows of a day.
fn all_of(day: &str) -> Document {
    doc! { "_id": { "$gt": id(day, Bson::MinKey), "$lt": id(day, Bson::MaxKey) } }
}
