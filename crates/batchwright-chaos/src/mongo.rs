//! The jobs and the checks in MongoDB.

use crate::db::{Db, Kept, Left, PartKept, RejectKept, SOURCE, TABLES, counts};
use crate::plan::{Case, REFUSED, Row, SOURCE_ROWS, number};
use crate::trace::Traced;
use batchwright::Result;
use batchwright::mongodb::{Mongo, MongoTx};
use futures_util::TryStreamExt;
#[cfg(test)]
use mongodb::bson::Bson;
use mongodb::bson::{Document, doc};
use mongodb::options::{ClientOptions, IndexOptions};
use mongodb::{Collection, Database, IndexModel};
use std::collections::BTreeMap;

#[derive(Clone)]
pub struct Mongodb {
    store: Traced<Mongo>,
    database: Database,
}

impl Mongodb {
    fn of(&self, table: &str) -> Collection<Document> {
        self.database.collection(table)
    }

    async fn admin(&self, command: Document) -> Result<Document> {
        let admin = self.store.0.client().database("admin");
        Ok(admin.run_command(command).await?)
    }

    /// What the database is doing for connections whose name fits, also in transactions that wait
    /// for the next command.
    async fn operations(&self, name: &str) -> Result<Vec<Document>> {
        let admin = self.store.0.client().database("admin");
        let all = doc! { "$currentOp": { "allUsers": true, "idleSessions": true } };
        let ours = doc! { "$match": { "appName": { "$regex": name } } };
        Ok(admin.aggregate([all, ours]).await?.try_collect().await?)
    }

    /// The first number of the version of the server.
    #[cfg(test)]
    pub async fn version(&self) -> Result<i32> {
        let about = self.admin(doc! { "buildInfo": 1 }).await?;
        let first = about.get_array("versionArray")?.first();
        Ok(first
            .and_then(Bson::as_i32)
            .ok_or("the server has no version")?)
    }

    async fn find(&self, table: &str, filter: Document) -> Result<Vec<Document>> {
        Ok(self.of(table).find(filter).await?.try_collect().await?)
    }
}

fn documents(rows: &[Row]) -> Vec<Document> {
    rows.iter()
        .map(|(id, n)| doc! { "id": id, "n": n })
        .collect()
}

fn row(document: &Document) -> Result<Row> {
    Ok((document.get_i64("id")?, document.get_i64("n")?))
}

/// Whether there was only one statement in a transaction so far. As the server counts it, each of them takes one more
/// `Mutex`, but only the first one also the lock for all databases. In a session that is new to the server it takes more of
/// them, but as many of both. From 7.0 on the server does not count a `Mutex`, and it says nothing else about that.
fn has_only_begun(operation: &Document) -> Option<bool> {
    let taken = |what, mode| {
        let locks = operation.get_document("lockStats").ok()?;
        let count = locks.get_document(what).ok()?.get_document("acquireCount");
        count.ok()?.get_i64(mode).ok()
    };
    taken("Mutex", "r").map(|n| taken("Global", "w") == Some(n))
}

fn text(document: &Document, name: &str) -> Option<String> {
    document.get_str(name).ok().map(Into::into)
}

impl Db for Mongodb {
    type Tx = MongoTx;
    type Store = Traced<Mongo>;

    async fn connect(url: &str, name: &str) -> Result<Self> {
        let database = ClientOptions::parse(url).await?.default_database;
        let database = database.ok_or("the address has to name a database")?;
        let store = Mongo::connect(&format!("{url}&appName={name}"), &database).await?;
        let database = store.client().database(&database);
        Ok(Mongodb {
            store: Traced(store),
            database,
        })
    }

    fn store(&self) -> &Self::Store {
        &self.store
    }

    async fn prepare(&self) -> Result<()> {
        self.store.0.prepare().await?;
        let there = self.of(SOURCE).count_documents(doc! {}).await?;
        if there != SOURCE_ROWS as u64 {
            let index = IndexModel::builder().keys(doc! { "id": 1 }).build();
            self.of(SOURCE).create_index(index).await?;
            // Others may be doing the same right now, and then some of the rows are there already.
            let rows = (1..=SOURCE_ROWS).map(|id| doc! { "_id": id, "id": id, "n": number(id) });
            let filled = self.of(SOURCE).insert_many(rows).ordered(false).await;
            if self.of(SOURCE).count_documents(doc! {}).await? != SOURCE_ROWS as u64 {
                filled?;
            }
        }
        Ok(())
    }

    async fn make_tables(&self, case: &Case) -> Result<()> {
        // No transaction can make a collection that others use at the same time.
        for name in TABLES {
            let table = case.table(name);
            self.of(&table).drop().await?;
            let made = self.database.create_collection(&table);
            match name {
                "out" => {
                    made.validator(doc! { "n": { "$ne": REFUSED } }).await?;
                    let options = IndexOptions::builder().unique(case.unique).build();
                    let index = IndexModel::builder()
                        .keys(doc! { "id": 1 })
                        .options(options)
                        .build();
                    self.of(&table).create_index(index).await?;
                }
                _ => made.await?,
            }
        }
        Ok(())
    }

    async fn drop_tables(&self, case: &Case) -> Result<()> {
        for name in TABLES {
            self.of(&case.table(name)).drop().await?;
        }
        Ok(())
    }

    async fn page(&self, after: i64, to: i64) -> Result<Vec<Row>> {
        let source = self.of(SOURCE);
        let rows = source.find(doc! { "id": { "$gt": after, "$lte": to } });
        let rows = rows.sort(doc! { "id": 1 }).limit(200).await?;
        let rows: Vec<_> = rows.try_collect().await?;
        rows.iter().map(row).collect()
    }

    async fn insert(&self, tx: &mut MongoTx, table: &str, rows: &[Row]) -> Result<()> {
        self.of(table)
            .insert_many(documents(rows))
            .session(&mut **tx)
            .await?;
        Ok(())
    }

    async fn sum(&self, tx: &mut MongoTx, table: &str) -> Result<i64> {
        let sum = [doc! { "$group": { "_id": null, "n": { "$sum": "$n" } } }];
        let mut sums = self.of(table).aggregate(sum).session(&mut **tx).await?;
        let sums: Vec<_> = sums.stream(tx).try_collect().await?;
        Ok(sums
            .first()
            .map(|sum| sum.get_i64("n"))
            .transpose()?
            .unwrap_or(0))
    }

    async fn add(&self, table: &str, rows: &[Row]) -> Result<()> {
        self.of(table).insert_many(documents(rows)).await?;
        Ok(())
    }

    async fn rows(&self, table: &str) -> Result<Vec<Row>> {
        let rows = self.find(table, doc! {}).await?;
        let mut rows: Vec<_> = rows.iter().map(row).collect::<Result<_>>()?;
        rows.sort_unstable();
        Ok(rows)
    }

    async fn kept(&self, key: &str) -> Result<Kept> {
        let run = self
            .find("batchwright_run", doc! { "job": "chaos", "key": key })
            .await?
            .pop()
            .ok_or("there is no such run")?;
        let this = doc! { "run": run.get_i64("_id")? };
        let part = |part: &Document| {
            let count = |name| part.get_i64(name);
            Ok(PartKept {
                step: part.get_str("step")?.into(),
                part: part.get_i32("part")?,
                done: part.get_bool("done")?,
                sending: text(part, "sending"),
                counts: counts(
                    count("read")?,
                    count("written")?,
                    count("rejected")?,
                    count("in_doubt")?,
                ),
            })
        };
        let reject = |reject: &Document| {
            Ok(RejectKept {
                step: reject.get_str("step")?.into(),
                part: reject.get_i32("part")?,
                kind: reject.get_str("kind")?.into(),
                position: serde_json::from_str(reject.get_str("position")?)?,
            })
        };
        let mut parts = self.find("batchwright_part", this.clone()).await?;
        parts.sort_by_key(|part| (text(part, "step"), part.get_i32("part").ok()));
        let rejects = self.find("batchwright_reject", this.clone()).await?;
        let starts = self.find("batchwright_start", this.clone()).await?;
        Ok(Kept {
            state: run.get_str("state")?.into(),
            value: text(&run, "value"),
            parts: parts.iter().map(part).collect::<Result<_>>()?,
            rejects: rejects.iter().map(reject).collect::<Result<_>>()?,
            leases: self.of("batchwright_lease").count_documents(this).await?,
            endings: starts.iter().map(|start| text(start, "ending")).collect(),
        })
    }

    async fn left_open(&self, case: &Case) -> Result<BTreeMap<String, Left>> {
        let mut all = self.operations(&format!("^{}-", case.name)).await?;
        // The first statement is one of the engine and locks nothing. It can arrive when its process is gone and the part has
        // a new owner. Nobody but the server ends that transaction then, but it is in nobody's way.
        all.retain(|op| op.contains_key("transaction") && has_only_begun(op) != Some(true));
        let named = all.iter().map(|op| {
            let (open, session) = (op.get_document("transaction"), op.get_document("lsid"));
            let which = open.as_ref().map(|open| open.get_document("parameters"));
            let left = Left {
                by: text(op, "appName").unwrap_or_default(),
                about: format!("{open:?}"),
                may_have_only_begun: has_only_begun(op).is_none(),
            };
            (format!("{session:?} {which:?}"), left)
        });
        Ok(named.collect())
    }

    async fn end_connections(&self, name: Option<&str>) -> Result<()> {
        let Some(name) = name else {
            let down =
                doc! { "replSetStepDown": 1, "secondaryCatchUpPeriodSecs": 0, "force": true };
            self.admin(down).await?;
            return Ok(());
        };
        let operations = self.operations(&format!("^{name}$")).await?;
        let sessions: Vec<_> = operations
            .iter()
            .filter_map(|op| op.get_document("lsid").ok()?.get("id"))
            .map(|id| doc! { "id": id })
            .collect();
        if !sessions.is_empty() {
            self.admin(doc! { "killSessions": sessions }).await?;
        }
        for op in operations.iter().filter_map(|op| op.get("opid")) {
            self.admin(doc! { "killOp": 1, "op": op }).await?;
        }
        Ok(())
    }

    async fn look(&self, case: &Case) -> Result<String> {
        let mut all = String::from("operations:\n");
        for op in self.operations(&format!("^{}-", case.name)).await? {
            let mut short = Document::new();
            for name in [
                "appName",
                "type",
                "desc",
                "op",
                "secs_running",
                "lsid",
                "waitingForLock",
                "command",
                "transaction",
            ] {
                short.extend(op.get(name).map(|value| (name.to_owned(), value.clone())));
            }
            let short: String = short.to_string().chars().take(900).collect();
            all += &format!("  {short}\n");
        }
        all += "parts that are not done:\n";
        let run = self
            .find(
                "batchwright_run",
                doc! { "job": "chaos", "key": &case.name },
            )
            .await?
            .pop()
            .unwrap_or_default();
        let run = run.get_i64("_id").unwrap_or(0);
        let open = doc! { "run": run, "done": false };
        for part in self.find("batchwright_part", open).await? {
            let id = doc! { "_id": part.get_str("_id")? };
            let lease = self.find("batchwright_lease", id).await?.pop();
            all += &format!("  {part}\n    {}\n", lease.unwrap_or_default());
        }
        Ok(all)
    }
}
