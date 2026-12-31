//! The checks of `batchwright_testkit::conformance` on MongoDB, and what an error of it means.
//!
//! `BATCHWRIGHT_MONGODB` is the address of a replica set in which the tests make databases of their
//! own. The server keeps the files of a removed database for some minutes, about 2,000 for one run of
//! all tests. So leave pauses if you run them many times, or its memory runs out.

use batchwright::mongodb::{Mongo, MongoTx};
use batchwright::store::{
    Cause, Claim, CommitError, Counts, Ending, Fut, Save, Settled, StepId, Store, Take, causes,
};
use batchwright::{BoxError, Cx, ErrorKind, Job, Part, Result, pages};
use batchwright_testkit::conformance;
use batchwright_testkit::conformance::{
    Database, Line, Remote, assert_causes, new_name, run, server,
};
use batchwright_testkit::records::records;
use futures_util::TryStreamExt;
use futures_util::future::{join, join_all};
use mongodb::bson::oid::ObjectId;
use mongodb::bson::{Bson, DateTime, Document, bson, doc};
use mongodb::error::{CommandError, Error, ErrorKind as ErrorKindOf, WriteFailure};
use mongodb::options::{
    Acknowledgment, ClientOptions, Hint, ServerAddress, ServerApi, ServerApiVersion,
    ServerMonitoringMode, UpdateModifications, WriteConcern,
};
use mongodb::{Client, ClientSession, Collection, IndexModel};
use serde::Serialize;
use serde_json::{Value, json};
use std::any::Any;
use std::fmt::Debug;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicI64, Ordering::Relaxed};
use std::thread;
use std::time::Duration;
use tokio::sync::Notify;
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, timeout};

/// Nobody waits for longer than this, unless it is for a transaction that only the server ends, after a minute.
const SOON: Duration = Duration::from_secs(10);

/// Whether an owner is told that the part is not its own any more.
fn is_lost(error: &(dyn std::error::Error + 'static)) -> bool {
    let error = error.downcast_ref::<batchwright::Error>();
    error.is_some_and(|error| error.kind() == ErrorKind::Lost)
}

/// A database of its own on the server.
struct MongoDb {
    address: String,
    name: String,
    client: Client,
}

async fn database() -> Option<MongoDb> {
    let address = server("BATCHWRIGHT_MONGODB")?;
    let client = Client::with_uri_str(&address).await.expect("no server");
    let name = new_name();
    let database = MongoDb {
        address,
        name,
        client,
    };
    let prepared = database.process().await.prepare().await;
    prepared.expect("the collections cannot be made");
    let rows = database.client.database(&database.name);
    rows.create_collection("rows").await.expect("no collection");
    Some(database)
}

impl MongoDb {
    fn of(&self, name: &str) -> Collection<Document> {
        self.client.database(&self.name).collection(name)
    }

    /// A client whose requests with this word can be held up.
    async fn line(&self, word: &'static str) -> (Client, Line) {
        let (client, [line]) = self.lines([word]).await;
        (client, line)
    }

    /// The same for several words, each by itself.
    async fn lines<const N: usize>(&self, words: [&'static str; N]) -> (Client, [Line; N]) {
        let mut options = ClientOptions::parse(&self.address)
            .await
            .expect("no address");
        let ServerAddress::Tcp { host, port } = &options.hosts[0] else {
            panic!("the tests need a server with a port");
        };
        let (mut host, mut port) = (host.clone(), port.unwrap_or(27017));
        // One behind the other.
        let lines = words.map(|word| {
            let line = Line::new(&host, port, word);
            (host, port) = ("127.0.0.1".into(), line.port);
            line
        });
        let port = Some(port);
        options.hosts = vec![ServerAddress::Tcp { host, port }];
        options.direct_connection = Some(true);
        options.app_name = Some(self.name.clone());
        options.server_selection_timeout = Some(Duration::from_secs(1));
        // So that hardly anything but the calls goes over the line.
        options.server_monitoring_mode = Some(ServerMonitoringMode::Poll);
        options.heartbeat_freq = Some(Duration::from_secs(60));
        (Client::with_options(options).expect("no client"), lines)
    }

    async fn begin(&self) -> ClientSession {
        let mut session = self.client.start_session().await.expect("no session");
        let begun = session.start_transaction().await;
        begun.expect("no transaction");
        session
    }

    /// What the program does next with this client, in a session that the driver had before if there is one.
    async fn other_transaction(&self, client: &Client, row: i64) -> ClientSession {
        // The driver takes a session back in a task of its own.
        sleep(SHORT / 10).await;
        let mut other = client.start_session().await.expect("no session");
        let begun = other.start_transaction().await;
        begun.expect("no transaction");
        let rows = client.database(&self.name).collection("rows");
        let insert = rows.insert_one(doc! { "_id": row });
        insert.session(&mut other).await.expect("no row");
        other
    }

    /// The lease of the only part.
    async fn lease(&self) -> Document {
        let lease = self.of("batchwright_lease").find_one(doc! {}).await;
        lease.expect("no answer").expect("no lease")
    }

    /// Locks the row of the only part, as an owner does that is about to commit.
    async fn lock_part(&self, tx: &mut MongoTx) {
        let parts = tx.client().database(&self.name);
        let parts = parts.collection::<Document>("batchwright_part");
        let change = parts.update_one(doc! {}, doc! { "$inc": { "seq": 1_i64 } });
        let changed = change.session(&mut **tx).await;
        changed.expect("nobody else has the row");
    }

    async fn index(&self, name: &str, keys: Document) {
        let index = IndexModel::builder().keys(keys).build();
        let made = self.of(name).create_index(index).await;
        made.expect("no index");
    }

    fn store_of(&self, client: &Client) -> Mongo {
        Mongo::with_clients(client.clone(), client.clone(), &self.name)
    }

    async fn assert_causes(&self, expected: Cause, errors: Errors) {
        assert_causes(&self.store_of(&self.client), expected, errors, |e| {
            anyhow::Error::new(e).context("while saving").into()
        });
    }
}

impl Database for MongoDb {
    type Store = Mongo;

    async fn process(&self) -> Mongo {
        let store = Mongo::connect(&self.address, &self.name).await;
        store.expect("no store")
    }

    async fn put(&self, tx: &mut MongoTx, row: i64) -> Result<()> {
        let rows = tx.client().database(&self.name).collection("rows");
        let insert = rows.insert_one(doc! { "_id": row });
        insert.session(&mut **tx).await?;
        Ok(())
    }

    async fn put_late(&self, _: &mut MongoTx) -> Result<bool> {
        Ok(false)
    }

    async fn end(&self, tx: &mut MongoTx, commit: bool) {
        let ended = if commit {
            tx.commit_transaction().await
        } else {
            tx.abort_transaction().await
        };
        ended.expect("the transaction cannot be ended");
    }

    async fn rows(&self) -> Vec<i64> {
        let rows = self.of("rows").find(doc! {}).sort(doc! { "_id": 1 }).await;
        let rows: Vec<_> = rows.expect("no rows").try_collect().await.expect("no rows");
        let rows = rows.iter().map(|row| row.get_i64("_id"));
        rows.collect::<Result<_, _>>().expect("no number")
    }

    async fn table(&self, name: &str) -> Vec<Value> {
        let rows = self.of(&format!("batchwright_{name}")).find(doc! {}).await;
        let rows: Vec<_> = rows.expect("no rows").try_collect().await.expect("no rows");
        let rows = rows.into_iter().map(|mut row| {
            // The key of a run and of a start is the number itself.
            if let Some(number @ Bson::Int64(_)) = row.remove("_id") {
                row.insert(name, number);
            }
            serde_json::to_value(row).expect("no JSON")
        });
        rows.collect()
    }

    async fn set_version(&self, version: Option<i32>) {
        let database = self.client.database(&self.name);
        let Some(version) = version else {
            for name in database.list_collection_names().await.expect("no names") {
                let dropped = self.of(&name).drop().await;
                dropped.expect("the collection cannot be removed");
            }
            return;
        };
        let set = doc! { "$set": { "version": version } };
        let set = self
            .of("batchwright_version")
            .update_one(doc! {}, set)
            .await;
        assert_eq!(set.expect("no version").matched_count, 1);
    }

    async fn remove(self) {
        // What a line that was cut has left open would block this for a minute.
        let admin = self.client.database("admin");
        let open = [
            doc! { "$currentOp": { "idleSessions": true } },
            doc! { "$match": { "appName": &self.name, "transaction": { "$exists": true } } },
            doc! { "$project": { "lsid": 1 } },
        ];
        let open = admin.aggregate(open).await.expect("no sessions");
        let open: Vec<_> = open.try_collect().await.expect("no sessions");
        if !open.is_empty() {
            let ended = admin
                .run_command(doc! { "killAllSessionsByPattern": open })
                .await;
            ended.expect("the transactions cannot be ended");
        }
        let dropped = self.client.database(&self.name).drop().await;
        dropped.expect("the database cannot be removed");
    }
}

impl Remote for MongoDb {
    async fn remote(&self) -> (Mongo, Line) {
        let (client, line) = self.line("commitTransaction").await;
        (self.store_of(&client), line)
    }

    async fn busy(&self) -> (Mongo, Box<dyn Any>) {
        let and = if self.address.contains('?') { '&' } else { '?' };
        let few = format!("{}{and}maxPoolSize=3", self.address);
        let store = Mongo::connect(&few, &self.name).await.expect("no store");
        let slow = store.client().database(&self.name).collection("slow");
        slow.insert_one(doc! {}).await.expect("no row");
        let mut used = JoinSet::new();
        for _ in 0..3 {
            let slow = slow.clone();
            used.spawn(async move {
                slow.find_one(doc! { "$where": "sleep(2500) || true" })
                    .await
            });
        }
        sleep(Duration::from_millis(50)).await;
        (store, Box::new(used))
    }
}

conformance!(database);

type Errors = Vec<(&'static str, Error)>;

/// There are no foreign keys, and no constraints that are only checked at the end.
async fn data_errors(db: &MongoDb) -> Errors {
    let rows = db.of("rows");
    rows.insert_one(doc! { "_id": 1 }).await.expect("no row");
    let strict = doc! { "$jsonSchema": {
        "required": ["name"], "properties": { "amount": { "bsonType": "int", "minimum": 1 } },
    } };
    let database = db.client.database(&db.name);
    let made = database.create_collection("strict").validator(strict).await;
    made.expect("no collection");
    let strict = db.of("strict");
    let mut session = db.begin().await;
    let twice = rows
        .insert_one(doc! { "_id": 1 })
        .session(&mut session)
        .await;

    #[derive(Serialize)]
    struct Large {
        amount: u64,
    }
    let large = Large { amount: u64::MAX };
    let large = database.collection::<Large>("rows").insert_one(large).await;
    vec![
        (
            "a second row with the key",
            rows.insert_one(doc! { "_id": 1 }).await.unwrap_err(),
        ),
        (
            "one of several rows",
            rows.insert_many([doc! { "_id": 1 }]).await.unwrap_err(),
        ),
        ("a second row in a transaction", twice.unwrap_err()),
        (
            "a check",
            strict
                .insert_one(doc! { "name": "a", "amount": 0 })
                .await
                .unwrap_err(),
        ),
        (
            "null",
            strict.insert_one(doc! { "amount": 1 }).await.unwrap_err(),
        ),
        (
            "a text that is no number",
            strict
                .insert_one(doc! { "name": "a", "amount": "1" })
                .await
                .unwrap_err(),
        ),
        ("a number out of range", large.unwrap_err()),
        (
            "the character 0",
            rows.insert_one(doc! { "a\0": 1 }).await.unwrap_err(),
        ),
    ]
}

async fn passing_errors(db: &MongoDb) -> Errors {
    let (rows, other) = (db.of("rows"), db.of("other"));
    for rows in [&rows, &other] {
        rows.insert_one(doc! { "_id": 11 }).await.expect("no row");
    }
    let set = async |session: &mut ClientSession| {
        let set = doc! { "$inc": { "count": 1 } };
        rows.update_one(doc! { "_id": 11 }, set)
            .session(session)
            .await
    };
    let (mut one, mut two) = (db.begin().await, db.begin().await);
    set(&mut one).await.expect("nobody else has the row");
    let met = set(&mut two).await;

    // To remove a collection takes a lock that waits for the first transaction, and the next one
    // waits for that.
    other
        .insert_one(doc! {})
        .session(&mut one)
        .await
        .expect("no row");
    let meanwhile = async {
        let lock = loop {
            let mut late = db.begin().await;
            let lock = other.insert_one(doc! {}).session(&mut late).await;
            // The removal has not come to its lock yet.
            let ended = late.abort_transaction().await;
            match lock {
                Ok(_) => ended.expect("the transaction cannot be ended"),
                Err(lock) => break lock,
            }
            sleep(SHORT / 10).await;
        };
        let ended = doc! { "killSessions": [one.id()] };
        let ended = db.client.database("admin").run_command(ended).await;
        ended.expect("the transaction cannot be ended");
        (lock, set(&mut one).await)
    };
    let (_, (lock, gone)) = tokio::join!(async { other.drop().await }, meanwhile);

    let (client, line) = db.line("nothing").await;
    let far = client.database(&db.name).collection::<Document>("rows");
    far.find_one(doc! {}).await.expect("no row");
    line.cut();
    let lost = far.insert_one(doc! {}).await;
    let nobody = far.insert_one(doc! {}).await;

    // A real one needs a second server.
    let other = json!({ "code": 10107, "codeName": "NotWritablePrimary", "errmsg": "not primary" });
    let other: CommandError = serde_json::from_value(other).expect("no such error");
    vec![
        ("two transactions that met", met.unwrap_err()),
        ("a lock that takes too long", lock),
        ("a transaction that was ended", gone.unwrap_err()),
        ("a connection that broke", lost.unwrap_err()),
        ("no server", nobody.unwrap_err()),
        (
            "a server that only reads",
            mongodb::error::ErrorKind::Command(other).into(),
        ),
    ]
}

/// What MongoDB says about a document is held against the item.
#[test]
fn r21_errors_about_a_row_blame_the_data() {
    run(database(), async |db: &MongoDb| {
        db.assert_causes(Cause::Data, data_errors(db).await).await;
    });
}

/// The same for what is wrong with a single document, although no rule for it was made.
#[test]
fn r21_a_document_that_cannot_be_stored_is_to_blame() {
    run(database(), async |db: &MongoDb| {
        let rows = db.of("rows");
        db.index("rows", doc! { "at": "2dsphere" }).await;
        db.index("rows", doc! { "one": 1, "two": 1 }).await;
        let nowhere = doc! { "at": { "type": "Point", "coordinates": [200, 100] } };
        let large = doc! { "text": "x".repeat(17 << 20) };
        let full = doc! { "_id": 2, "list": ["x".repeat((16 << 20) - 200)], "number": "two" };
        rows.insert_one(full).await.expect("no row");
        let more = async |update: Document| rows.update_one(doc! { "_id": 2 }, update).await;
        let twice = rows
            .update_one(
                doc! { "_id": 3, "text": "x".repeat(9 << 20) },
                vec![doc! { "$set": { "again": "$text" } }],
            )
            .upsert(true);
        let number = rows.update_one(
            doc! { "_id": 2 },
            vec![doc! { "$set": { "number": { "$toInt": "$number" } } }],
        );
        let errors = vec![
            (
                "a list that is full",
                more(doc! { "$push": { "list": "y".repeat(500) } })
                    .await
                    .unwrap_err(),
            ),
            (
                "a number that is added to a text",
                more(doc! { "$inc": { "number": 1 } }).await.unwrap_err(),
            ),
            (
                "a document that gets too large while it is made",
                twice.await.unwrap_err(),
            ),
            (
                "a text that cannot be converted to a number",
                number.await.unwrap_err(),
            ),
            (
                "a place that is not there",
                rows.insert_one(nowhere).await.unwrap_err(),
            ),
            (
                "a document that is too large",
                rows.insert_one(large).await.unwrap_err(),
            ),
            (
                "a list as the key",
                rows.insert_one(doc! { "_id": [1] }).await.unwrap_err(),
            ),
            (
                "two lists in one index",
                rows.insert_one(doc! { "one": [1], "two": [1] })
                    .await
                    .unwrap_err(),
            ),
        ];
        db.assert_causes(Cause::Data, errors).await;
    });
}

/// What can work the next time is tried again.
#[test]
fn r19_passing_errors_are_known() {
    run(database(), async |db: &MongoDb| {
        db.assert_causes(Cause::Passing, passing_errors(db).await)
            .await;
    });
}

/// Mistakes of the program are neither tried again nor held against an item. A collection that is
/// missing is none: it is made by the first row.
#[test]
fn r21_errors_of_the_program_blame_nobody() {
    run(database(), async |db: &MongoDb| {
        let (rows, database) = (db.of("rows"), db.client.database(&db.name));
        let nothing = doc! { "$nothing": { "a": 1 } };
        let errors = vec![
            (
                "no such operator",
                rows.update_one(doc! {}, nothing.clone()).await.unwrap_err(),
            ),
            ("no such filter", rows.find_one(nothing).await.unwrap_err()),
            (
                "no such command",
                database
                    .run_command(doc! { "nothing": 1 })
                    .await
                    .unwrap_err(),
            ),
            (
                "no rows",
                rows.insert_many(Vec::<Document>::new()).await.unwrap_err(),
            ),
        ];
        db.assert_causes(Cause::Other, errors).await;
    });
}

/// What fits and what does not, for the ways in which the server says so: the name, what is in the field `f` of a
/// document, once with a value that fits and once with one that does not, and a change to the document. If the value of
/// the item does not fit, there is another change for that one.
fn misfits() -> Vec<Bson> {
    macro_rules! all {
        ($([$($one:tt)*],)*) => { vec![$(bson!([$($one)*])),*] };
    }
    let far = format!("f{}", ".f".repeat(200));
    let large = "x".repeat(9 << 20);
    all![
        ["`$push` to a text", [1], "a", { "$push": { "f": 1 } }],
        ["`$addToSet` to a text", [1], "a", { "$addToSet": { "f": 1 } }],
        ["`$pull` from a text", [1], "a", { "$pull": { "f": 1 } }],
        ["`$pop` from a text", [1], "a", { "$pop": { "f": 1 } }],
        ["all elements of a text", [1], "a", { "$set": { "f.$[]": 1 } }],
        ["`$inc` of a text", 1, "a", { "$inc": { "f": 1 } }],
        ["`$inc` past the largest number", 1, (i64::MAX), { "$inc": { "f": 1 } }],
        ["`$mul` past the largest number", 1, (i64::MAX), { "$mul": { "f": 2 } }],
        ["`$bit` of a text", 1, "a", { "$bit": { "f": { "and": 1 } } }],
        ["a field inside of a number", { "a": 1 }, 1, { "$set": { "f.b": 1 } }],
        ["a text in the place of several values", [1], [1], { "$push": { "f": { "$each": [1] } } }, { "$push": { "f": { "$each": "a" } } }],
        ["a place far behind a list", [1], [1], { "$set": { "f.2": 1 } }, { "$set": { "f.9999999": 1 } }],
        ["a field without a name", 1, 1, { "$set": { "a.b": 1 } }, { "$set": { "a.": 1 } }],
        ["another `_id`", 1, 1, { "$set": { "f": 2 } }, { "$set": { "_id": 9 } }],
        ["too deep a document", null, { "f": 1 }, { "$set": { "f": 1 } }, { "$set": { (far): 1 } }],
        ["a place outside of a flat index", 1, 1, { "$set": { "flat": [1, 1] } }, { "$set": { "flat": [200, 1] } }],
        ["one number for a flat index", 1, 1, { "$set": { "flat": [1, 1] } }, { "$set": { "flat": [1] } }],
        ["texts in a flat index", 1, 1, { "$set": { "flat": [1, 1] } }, { "$set": { "flat": ["a", "b"] } }],
        ["a language that nobody knows", 1, 1, { "$set": { "words": "a" } }, { "$set": { "words": "a", "language": "klingon" } }],
        ["a language that is no text", 1, 1, { "$set": { "words": "a" } }, { "$set": { "words": "a", "language": 5 } }],
        ["a list in a hashed index", 1, 1, { "$set": { "hash": 1 } }, { "$set": { "hash": [1] } }],
        ["no document in the place of one", { "a": 1 }, 1, [{ "$replaceWith": "$f" }]],
        ["a division by zero", 1, 0, [{ "$set": { "f": { "$divide": [1, "$f"] } } }]],
        ["a remainder by zero", 1, 0, [{ "$set": { "f": { "$mod": [1, "$f"] } } }]],
        ["a sum with a text", 1, "a", [{ "$set": { "f": { "$add": [1, "$f"] } } }]],
        ["the root of a negative number", 1, (-1), [{ "$set": { "f": { "$sqrt": "$f" } } }]],
        ["the logarithm of zero", 1, 0, [{ "$set": { "f": { "$ln": "$f" } } }]],
        ["a number out of range", 1, 1e300, [{ "$set": { "f": { "$toInt": "$f" } } }]],
        ["the size of a text", [1], "a", [{ "$set": { "f": { "$size": "$f" } } }]],
        ["a number in a text", "a", 1, [{ "$set": { "f": { "$concat": ["a", "$f"] } } }]],
        ["a text in a list", [1], "a", [{ "$set": { "f": { "$concatArrays": [[1], "$f"] } } }]],
        ["an element of a text", [1], "a", [{ "$set": { "f": { "$arrayElemAt": ["$f", 0] } } }]],
        ["a number that is split", "a", 1, [{ "$set": { "f": { "$split": ["$f", " "] } } }]],
        ["the elements of a text", [1], "a", [{ "$set": { "f": { "$map": { "input": "$f", "in": 1 } } } }]],
        ["the fields of a text", { "a": 1 }, "a", [{ "$set": { "f": { "$mergeObjects": ["$f", { "b": 1 }] } } }]],
        ["the year of a text", (DateTime::now()), "a", [{ "$set": { "f": { "$year": "$f" } } }]],
        ["a day after a text", (DateTime::now()), "a", [{ "$set": { "f": { "$dateToString": { "date": "$f" } } } }]],
        ["a text that is no day", "2026-12-31", "a", [{ "$set": { "f": { "$toDate": "$f" } } }]],
        ["no time zone", "Asia/Seoul", "nowhere", [{ "$set": { "f": { "$hour": { "date": "$$NOW", "timezone": "$f" } } } }]],
        ["no pattern", "a", "(", [{ "$set": { "f": { "$regexMatch": { "input": "a", "regex": "$f" } } } }]],
        ["no branch for a value", 1, 2, [{ "$set": { "f": { "$switch": { "branches": [{ "case": { "$eq": ["$f", 1] }, "then": 1 }] } } } }]],
        ["a script that finds nothing", { "a": 1 }, null, [{ "$set": { "f": { "$function": { "body": "function(f) { return f.a; }", "args": ["$f"], "lang": "js" } } } }]],
        ["a text that gets too large", "a", (large), [{ "$set": { "f": { "$concat": ["$f", "$f"] } } }]],
    ]
}

/// Three items change a document each, and the second one or its document has a value that does not go together with
/// the change. Then the others are written, and that one is set aside.
#[test]
fn r21_an_item_with_a_value_that_does_not_fit_is_set_aside() {
    run(database(), async |db: &MongoDb| {
        let store = db.store_of(&db.client);
        db.index("rows", doc! { "flat": "2d" }).await;
        db.index("rows", doc! { "at": "2dsphere" }).await;
        db.index("rows", doc! { "words": "text" }).await;
        db.index("rows", doc! { "hash": "hashed" }).await;
        let (rows, mut wrong) = (db.of("rows"), vec![]);
        for (number, misfit) in misfits().iter().enumerate() {
            let misfit = misfit.as_array().unwrap();
            let (what, change) = (&misfit[0], misfit.last().unwrap());
            let new = [1, 2, 1].iter().zip(1..);
            let new = new.map(|(which, id)| doc! { "_id": id, "f": misfit[*which].clone() });
            rows.delete_many(doc! {}).await.expect("the rows are there");
            rows.insert_many(new).await.expect("no rows");
            let write = async |tx: &mut MongoTx, items: &[i64]| {
                for id in items {
                    let change = if *id == 2 { change } else { &misfit[3] };
                    let change = match change.as_array() {
                        Some(stages) => {
                            let stages = stages.iter().map(|stage| stage.as_document().unwrap());
                            stages.cloned().collect::<Vec<_>>().into()
                        }
                        None => UpdateModifications::from(change.as_document().unwrap().clone()),
                    };
                    let change = rows.update_one(doc! { "_id": id }, change);
                    let changed = change.session(&mut **tx).await?;
                    assert_eq!(changed.matched_count, 1);
                }
                Ok(())
            };
            let job = Job::new("job", number).run(&store, async |cx: Cx<MongoTx>| {
                let items = cx.step("change").read(records(1..=3)).max_rejects(1);
                Ok(items.write(write).await?)
            });
            let run = match job.await {
                Ok(report) => report.run,
                Err(e) => {
                    wrong.push(format!("{what}: {}", causes(&e).last().unwrap()));
                    continue;
                }
            };
            let rejects = db.of("batchwright_reject");
            let rejects = rejects.find(doc! { "run": run }).await.expect("no rejects");
            let rejects: Vec<_> = rejects.try_collect().await.expect("no rejects");
            let found: Vec<_> = rejects.iter().map(|r| r.get_str("position").ok()).collect();
            if found != [Some("2")] {
                wrong.push(format!("{what}: {rejects:?}"));
            }
        }
        assert!(wrong.is_empty(), "not set aside:\n{}", wrong.join("\n"));
    });
}

/// A change that also returns the document fails as a command, and not as a write.
#[test]
fn r21_a_document_that_is_changed_and_returned_can_be_to_blame() {
    run(database(), async |db: &MongoDb| {
        let rows = db.of("rows");
        rows.insert_one(doc! { "_id": 1, "f": "a" })
            .await
            .expect("no row");
        let push = doc! { "$push": { "f": 1 } };
        let push = rows.find_one_and_update(doc! { "_id": 1 }, push).await;
        let errors = vec![("`$push` to a text", push.unwrap_err())];
        db.assert_causes(Cause::Data, errors).await;
    });
}

/// The server refuses a whole command with too deep a document in it, before it looks at what it is told to write. And the
/// driver sends no name of a field with a zero in it. Both are only the fault of the second item.
#[test]
fn r21_an_item_that_does_not_get_as_far_as_the_collection_is_set_aside() {
    let check = || {
        run(database(), async |db: &MongoDb| {
            let deep = (0..200).fold(doc! {}, |inside, _| doc! { "f": inside });
            let (store, rows) = (db.store_of(&db.client), db.of("rows"));
            for (name, wrong) in [("deep", deep), ("zero", doc! { "a\0b": 1 })] {
                rows.delete_many(doc! {}).await.expect("no answer");
                let write = async |tx: &mut MongoTx, items: &[i64]| {
                    for id in items {
                        let row = if *id == 2 {
                            wrong.clone()
                        } else {
                            doc! { "f": 1 }
                        };
                        let new = rows.update_one(doc! { "_id": id }, doc! { "$setOnInsert": row });
                        new.upsert(true).session(&mut **tx).await?;
                    }
                    Ok(())
                };
                let job = Job::new("job", name).run(&store, async |cx: Cx<MongoTx>| {
                    let items = cx.step("load").read(records(1..=3)).max_rejects(1);
                    Ok(items.write(write).await?)
                });
                let report = job.await.expect("one item stops all of them");
                assert_eq!(report.steps[0].counts.rejected, 1, "{name}");
                assert_eq!(db.rows().await, [1, 3], "{name}");
            }
        });
    };
    // The driver goes into the document level by level, and a test has only 2 MiB for that.
    let checks = std::thread::Builder::new()
        .stack_size(16 << 20)
        .spawn(check);
    let checked = checks.expect("no thread").join();
    checked.unwrap_or_else(|panic| std::panic::resume_unwind(panic));
}

/// If these were held against the items, good ones would be set aside.
#[test]
fn r21_errors_that_say_nothing_about_a_document_blame_nobody() {
    run(database(), async |db: &MongoDb| {
        let rows = db.of("rows");
        rows.insert_one(doc! { "_id": 1, "f": 1 })
            .await
            .expect("no row");
        let update = async |update: UpdateModifications| {
            let updated = rows.update_one(doc! { "_id": 1 }, update).await;
            updated.unwrap_err()
        };
        let set = |expression: Document| vec![doc! { "$set": { "f": expression } }].into();
        let no_index = rows.find_one(doc! {}).hint(Hint::Name("nothing".into()));
        let mut session = db.begin().await;
        let names = db.client.database(&db.name);
        let names = names.run_command(doc! { "listCollections": 1 });
        let names = names.session(&mut session).await;
        let refused = |code: i32| {
            let refused = json!({ "code": code, "codeName": "", "errmsg": "" });
            serde_json::from_value::<CommandError>(refused).expect("no such error")
        };
        let concern = json!({ "code": 2, "codeName": "", "errmsg": "", "errInfo": null });
        let concern = serde_json::from_value(concern).expect("no such error");
        let mut errors = vec![
            (
                "two operators for one field",
                update(doc! { "$set": { "f": 1 }, "$inc": { "f": 1 } }.into()).await,
            ),
            (
                "no such stage",
                update(vec![doc! { "$nothing": {} }].into()).await,
            ),
            (
                "a stage that changes nothing",
                update(vec![doc! { "$match": {} }].into()).await,
            ),
            (
                "no such expression",
                update(set(doc! { "$nothing": 1 })).await,
            ),
            (
                "too few arguments",
                update(set(doc! { "$divide": [1] })).await,
            ),
            ("no such index", no_index.await.unwrap_err()),
            ("not in a transaction", names.unwrap_err()),
            (
                "a wrong write concern",
                ErrorKindOf::Write(WriteFailure::WriteConcernError(concern)).into(),
            ),
        ];
        // The last one is from Atlas, for a quota.
        for (what, code) in [
            ("an internal error", 1),
            ("an unknown error", 8),
            ("no right", 13),
            ("a full disk", 14_031),
            ("a quota", 8000),
        ] {
            errors.push((what, ErrorKindOf::Command(refused(code)).into()));
        }
        db.assert_causes(Cause::Other, errors).await;
    });
}

/// Processes that start for the first time can all make the collections, and later ones leave them.
#[test]
fn r6_collections_are_made_once() {
    run(database(), async |db: &MongoDb| {
        db.set_version(None).await;
        let (one, two, three) = (db.process().await, db.process().await, db.process().await);
        let prepared = tokio::try_join!(one.prepare(), two.prepare(), three.prepare());
        prepared.expect("several processes cannot make the collections at the same time");
        assert_eq!(db.table("version").await.len(), 1);

        one.open("job", "key", &Value::Null, 1)
            .await
            .expect("no run");
        one.prepare().await.expect("the collections are there");
        assert_eq!(
            db.table("run").await.len(),
            1,
            "`prepare` has removed a run"
        );

        // The next version does without one of the indexes.
        db.set_version(Some(2)).await;
        let leases = db.of("batchwright_lease");
        leases.drop_index("owner_1").await.expect("no index");
        let newer = one.prepare().await.expect_err("collections that are newer");
        assert_eq!(newer.kind(), ErrorKind::Tables, "{newer}");
        let left = leases.list_index_names().await.expect("no indexes");
        assert!(!left.contains(&"owner_1".into()), "{left:?}");
    });
}

/// The inputs of a split go into one document.
#[test]
fn r10_a_split_that_is_too_large_is_refused_with_a_reason() {
    run(database(), async |db: &MongoDb| {
        let store = db.process().await;
        let (at, start) = one_part(&store).await;
        let at = StepId {
            step: "large".into(),
            ..at
        };
        let inputs = vec![Value::from("x".repeat(1 << 20)); 17];
        let split = store.split(&at, start, &inputs, None, &[]).await;
        let refused = split.expect_err("it does not fit").to_string();
        assert!(refused.contains("16 MB"), "{refused}");
    });
}

const LONG: Duration = Duration::from_secs(60);
const SHORT: Duration = Duration::from_millis(200);

fn number() -> i64 {
    static NEXT: AtomicI64 = AtomicI64::new(1);
    NEXT.fetch_add(1, Relaxed)
}

/// Another start of a run with a step of one part.
async fn one_part(store: &Mongo) -> (StepId, i64) {
    parts(store, 1).await
}

async fn parts(store: &Mongo, count: usize) -> (StepId, i64) {
    let start = number();
    let opened = store.open("job", "key", &Value::Null, start).await;
    let run = opened.expect("no run").run;
    let step = "step".into();
    let at = StepId { run, step };
    let inputs = vec![Value::Null; count];
    let split = store.split(&at, start, &inputs, None, &[]).await;
    split.expect("no part");
    (at, start)
}

async fn own(store: &Mongo, at: &StepId, start: i64, lease: Duration) -> Claim {
    let taken = store.take(at, start, number(), lease, &[], &[]).await;
    match taken.expect("nothing was taken") {
        Take::Part(claim) => claim,
        other => panic!("the part is free, but `take` says {other:?}"),
    }
}

/// Saves a chunk with this row.
async fn save(db: &MongoDb, store: &Mongo, claim: &mut Claim, row: i64) -> Result<()> {
    save_and(db, store, claim, row, false).await
}

/// The same, and it can be the last one.
async fn save_and(
    db: &MongoDb,
    store: &Mongo,
    claim: &mut Claim,
    row: i64,
    done: bool,
) -> Result<()> {
    let mut tx = store.begin(claim).await?;
    if let Err(e) = db.put(&mut tx, row).await {
        store.rollback(tx).await;
        return Err(e);
    }
    let mut counts = Counts::default();
    (counts.read, counts.written) = (1, 1);
    let save = Save {
        seq: claim.seq + 1,
        counts,
        done,
        ..Save::default()
    };
    let saved = store.commit(tx, claim, &save).await;
    saved.map_err(|e| format!("{e:?}"))?;
    claim.seq += 1;
    Ok(())
}

/// The same for an owner that nobody may hold up.
async fn save_soon(db: &MongoDb, store: &Mongo, claim: &mut Claim, row: i64) {
    let saved = async {
        while let Err(e) = save(db, store, claim, row).await {
            println!("the owner cannot save yet: {e}");
            sleep(SHORT).await;
        }
    };
    let saved = timeout(SOON, saved).await;
    saved.expect("the owner waits for a transaction of somebody else");
}

/// Commits a transaction with a command that the driver only passes on.
async fn commit_unseen(tx: &mut MongoTx) {
    let admin = tx.client().database("admin");
    let commit = admin.run_command(doc! { "commitTransaction": 1 });
    let committed = commit.session(&mut **tx).await;
    committed.expect("the function cannot commit");
}

/// Cuts a call off as soon as its request waits on the line.
async fn cut_off<T: Debug>(call: impl Future<Output = T>, line: &Line) {
    tokio::select! {
        answer = call => panic!("the call was not held up: {answer:?}"),
        () = line.holds() => {}
    }
}

/// The words of a call that writes to one of our collections.
macro_rules! on {
    ($call:literal, part) => {
        concat!($call, "\0\u{11}\0\0\0batchwright_part")
    };
    ($call:literal, lease) => {
        concat!($call, "\0\u{12}\0\0\0batchwright_lease")
    };
}

/// The number of a session stays in the lease, and whoever takes the part or gives the run up ends
/// what runs in it. The driver would use the session again for whatever the program does next.
#[test]
fn r11_only_the_transaction_of_the_owner_is_ended() {
    run(database(), async |db: &MongoDb| {
        let (old, near) = (db.store_of(&db.client), db.process().await);
        let (at, start) = one_part(&old).await;
        let mut claim = own(&old, &at, start, SHORT).await;
        let rows = db.of("rows");
        for (row, call) in [(1, "take"), (2, "abandon")] {
            let saved = save(db, &old, &mut claim, row).await;
            saved.expect("the owner cannot save");
            let mut other = db.begin().await;
            let insert = rows.insert_one(doc! { "_id": 10 * row });
            insert.session(&mut other).await.expect("no row");
            if call == "take" {
                sleep(SHORT * 2).await;
                let (_, start) = one_part(&near).await;
                claim = own(&near, &at, start, LONG).await;
            } else {
                let abandoned = near.abandon("job", "key").await;
                abandoned.expect("the run cannot be given up");
            }
            let committed = other.commit_transaction().await;
            committed
                .unwrap_or_else(|e| panic!("`{call}` ended a transaction of the program: {e}"));
        }
    });
}

/// The next owner has read the number of the session, and freezes before it ends what runs in it. The old one
/// hears of its loss meanwhile, and the program goes on with something else.
#[test]
fn r11_a_session_is_kept_while_somebody_may_end_it() {
    run(database(), async |db: &MongoDb| {
        let old = db.store_of(&db.client);
        let (at, start) = one_part(&old).await;
        let mut claim = own(&old, &at, start, SHORT).await;
        let saved = save(db, &old, &mut claim, 1).await;
        saved.expect("the owner cannot save");
        let (client, line) = db.line("killSessions").await;
        let far = db.store_of(&client);
        let (_, start) = one_part(&far).await;
        sleep(SHORT * 2).await;
        line.hold();
        let goes_on = async {
            line.holds().await;
            let released = old.release(claim.owner).await;
            released.expect("no answer");
            let other = db.other_transaction(&db.client, 2).await;
            line.go();
            other
        };
        let (_, mut other) = join(own(&far, &at, start, LONG), goes_on).await;
        let committed = other.commit_transaction().await;
        committed.expect("the next owner has ended a transaction of the program");
    });
}

/// The network fails while this process ends what runs in a session of its own. The request is still on its way
/// when the part has long been given back, and arrives while the program does something else.
#[test]
fn r11_a_session_is_kept_while_a_call_of_our_own_may_end_it() {
    run(database(), async |db: &MongoDb| {
        let (client, line) = db.line("killSessions").await;
        let store = db.store_of(&client);
        let (at, start) = one_part(&store).await;
        let mut claim = own(&store, &at, start, LONG).await;
        let saved = save(db, &store, &mut claim, 1).await;
        saved.expect("the owner cannot save");
        drop(store.begin(&claim).await.expect("no transaction"));
        line.silence();
        // Every call that is cut off takes one of the silent connections with it.
        let released = loop {
            if let Ok(released) = timeout(SHORT * 5, store.release(claim.owner)).await {
                break released;
            }
        };
        released.expect("the part cannot be given back");
        let mut other = db.other_transaction(&client, 2).await;
        line.go();
        sleep(SHORT).await;
        let committed = other.commit_transaction().await;
        committed.expect("a late call has ended a transaction of the program");
    });
}

/// The last chunk is committed while the part is given back. So the lease keeps the number of its session, and the next owner
/// ends what runs there, although nothing does. The program is at something else by then.
#[test]
fn r11_a_session_is_kept_as_long_as_the_lease_names_it() {
    run(database(), async |db: &MongoDb| {
        let (client, line) = db.line(on!("findAndModify", lease)).await;
        let (store, near) = (db.store_of(&client), db.process().await);
        let (at, start) = one_part(&store).await;
        let claim = own(&store, &at, start, LONG).await;
        let mut tx = store.begin(&claim).await.expect("no transaction");
        db.put(&mut tx, 1).await.expect("no row");
        line.hold();
        let goes_on = async {
            line.holds().await;
            let save = Save {
                seq: 1,
                ..Save::default()
            };
            let committed = store.commit(tx, &claim, &save).await;
            committed.expect("the part still has its owner");
            line.go();
        };
        let (released, ()) = join(store.release(claim.owner), goes_on).await;
        released.expect("the part cannot be given back");
        let mut other = db.other_transaction(&client, 2).await;
        own(&near, &at, start, LONG).await;
        let committed = other.commit_transaction().await;
        committed.expect("the next owner has ended a transaction of the program");
    });
}

/// The owner has given the part back, and the program goes on in the session that it has used. Nobody ends that.
#[test]
fn r11_a_session_that_the_driver_has_back_is_not_ended() {
    for call in ["take", "abandon"] {
        run(database(), async |db: &MongoDb| {
            let (old, near) = (db.store_of(&db.client), db.process().await);
            let (at, start) = one_part(&old).await;
            let mut claim = own(&old, &at, start, LONG).await;
            let saved = save(db, &old, &mut claim, 1).await;
            saved.expect("the owner cannot save");
            let released = old.release(claim.owner).await;
            released.expect("the part cannot be given back");
            let mut other = db.other_transaction(&db.client, 2).await;
            if call == "take" {
                own(&near, &at, start, LONG).await;
            } else {
                let given_up = near.abandon("job", "key").await;
                given_up.expect("the run cannot be given up");
            }
            let committed = other.commit_transaction().await;
            committed
                .unwrap_or_else(|e| panic!("`{call}` ended a transaction of the program: {e}"));
        });
    }
}

/// The call that takes part 1 is cut off, and the next one takes part 0 for the same owner. Somebody else gets that
/// in time, and only now the first call arrives. So the old owner gives a part back in which it never worked, and
/// this says nothing about the session that it has used in the other one.
#[test]
fn r11_a_session_is_kept_if_its_owner_gives_another_part_back() {
    run(database(), async |db: &MongoDb| {
        let old = db.store_of(&db.client);
        let (client, first) = db.line("findAndModify").await;
        let slow = db.store_of(&client);
        let (client, line) = db.line("killSessions").await;
        let far = db.store_of(&client);
        let ((at, start), owner) = (parts(&old, 2).await, number());
        let (_, next) = parts(&far, 2).await;
        let owner_of = async |part: i32| {
            let leases = db.of("batchwright_lease");
            let lease = leases.find_one(doc! { "part": part }).await;
            let lease = lease.expect("no answer").expect("no lease");
            lease.get_i64("owner").expect("no owner")
        };

        let busy = own(&old, &at, start, LONG).await;
        first.hold();
        let late = slow.take(&at, start, owner, LONG, &[], &[]);
        cut_off(late, &first).await;
        let released = old.release(busy.owner).await;
        released.expect("the part cannot be given back");
        let taken = old.take(&at, start, owner, SHORT, &[], &[]).await;
        let Ok(Take::Part(mut claim)) = taken else {
            panic!("the part is free, but `take` says {taken:?}");
        };
        assert_eq!(claim.part, 0);
        let saved = save(db, &old, &mut claim, 1).await;
        saved.expect("the owner cannot save");
        sleep(SHORT * 2).await;

        line.hold();
        let goes_on = async {
            while owner_of(0).await == owner {
                sleep(SHORT / 10).await;
            }
            first.go();
            while owner_of(1).await != owner {
                sleep(SHORT / 10).await;
            }
            let released = old.release(owner).await;
            released.expect("the part cannot be given back");
            let other = db.other_transaction(&db.client, 2).await;
            line.go();
            other
        };
        let next = far.take(&at, next, number(), LONG, &[1], &[]);
        let (_, mut other) = join(next, goes_on).await;
        let committed = other.commit_transaction().await;
        committed.expect("the next owner has ended a transaction of the program");
    });
}

/// The call that makes the lease of a part and the first one that takes it are cut off. The next call takes the part for
/// the same owner, and somebody else finishes it, so that its lease is gone. Only now the two calls arrive. The old owner
/// gives back what they have made, and this says nothing about the session that it has used before.
#[test]
fn r11_a_session_is_kept_if_the_lease_of_its_part_is_made_again() {
    run(database(), async |db: &MongoDb| {
        let (old, last) = (db.store_of(&db.client), db.process().await);
        let (client, making) = db.line("vanished").await;
        let maker = db.store_of(&client);
        let (client, taking) = db.line("findAndModify").await;
        let slow = db.store_of(&client);
        let (client, line) = db.line("killSessions").await;
        let far = db.store_of(&client);
        let lease = async || {
            let leases = db.of("batchwright_lease");
            leases.find_one(doc! {}).await.expect("no answer")
        };

        let (start, owner) = (number(), number());
        let is_his = async || {
            let lease = lease().await;
            lease.is_some_and(|lease| lease.get_i64("owner").ok() == Some(owner))
        };
        let opened = maker.open("job", "key", &Value::Null, start).await;
        let run = opened.expect("no run").run;
        let step = "step".into();
        let at = StepId { run, step };
        making.hold();
        let split = maker.split(&at, start, &[Value::Null], None, &[]);
        cut_off(split, &making).await;
        taking.hold();
        let late = slow.take(&at, start, owner, LONG, &[], &[]);
        cut_off(late, &taking).await;
        let taken = old.take(&at, start, owner, SHORT, &[], &[]).await;
        let Ok(Take::Part(mut claim)) = taken else {
            panic!("the part is free, but `take` says {taken:?}");
        };
        let saved = save(db, &old, &mut claim, 1).await;
        saved.expect("the owner cannot save");
        sleep(SHORT * 2).await;

        line.hold();
        let goes_on = async {
            while is_his().await {
                sleep(SHORT / 10).await;
            }
            sleep(SHORT * 2).await;
            let mut done = own(&last, &at, start, LONG).await;
            let saved = save_and(db, &last, &mut done, 2, true).await;
            saved.expect("the last owner cannot save");
            making.go();
            while lease().await.is_none() {
                sleep(SHORT / 10).await;
            }
            taking.go();
            while !is_his().await {
                sleep(SHORT / 10).await;
            }
            let released = old.release(owner).await;
            released.expect("the part cannot be given back");
            let other = db.other_transaction(&db.client, 3).await;
            line.go();
            other
        };
        let next = far.take(&at, start, number(), SHORT, &[], &[]);
        let (_, mut other) = join(next, goes_on).await;
        let committed = other.commit_transaction().await;
        committed.expect("an owner in between has ended a transaction of the program");
    });
}

/// Another process asks what became of a commit, and ends the transaction in case it is still open. But the owner has its
/// answer by then, gives the part back, and the program goes on with something else.
#[test]
fn r11_a_session_is_kept_while_another_process_settles_a_commit() {
    run(database(), async |db: &MongoDb| {
        let old = db.store_of(&db.client);
        let (at, start) = one_part(&old).await;
        let mut claim = own(&old, &at, start, LONG).await;
        let saved = save(db, &old, &mut claim, 1).await;
        saved.expect("the owner cannot save");
        let (client, line) = db.line("killSessions").await;
        let far = db.store_of(&client);
        line.hold();
        let goes_on = async {
            line.holds().await;
            let released = old.release(claim.owner).await;
            released.expect("the part cannot be given back");
            let other = db.other_transaction(&db.client, 2).await;
            line.go();
            other
        };
        let (settled, mut other) = join(far.settle(&claim, 1), goes_on).await;
        assert_eq!(settled.expect("no answer"), Settled::Saved);
        let committed = other.commit_transaction().await;
        committed.expect("`settle` has ended a transaction of the program");
    });
}

/// The same, but the other process freezes when it has read the number of the session. The owner gives the part back, and a
/// late call with its number takes the part once more. The lease does not name the session any more.
#[test]
fn r11_a_session_that_the_driver_has_back_is_not_ended_by_who_settles_a_commit() {
    run(database(), async |db: &MongoDb| {
        let (old, near) = (db.store_of(&db.client), db.process().await);
        let (at, start) = one_part(&old).await;
        let mut claim = own(&old, &at, start, LONG).await;
        let saved = save(db, &old, &mut claim, 1).await;
        saved.expect("the owner cannot save");
        let (client, line) = db.line(on!("update", lease)).await;
        let far = db.store_of(&client);
        line.hold();
        let goes_on = async {
            line.holds().await;
            let released = old.release(claim.owner).await;
            released.expect("the part cannot be given back");
            let other = db.other_transaction(&db.client, 2).await;
            let late = near.take(&at, start, claim.owner, LONG, &[], &[]).await;
            assert!(matches!(late, Ok(Take::Part(_))), "{late:?}");
            line.go();
            other
        };
        let (settled, mut other) = join(far.settle(&claim, 1), goes_on).await;
        assert_eq!(settled.expect("no answer"), Settled::Saved);
        let committed = other.commit_transaction().await;
        committed.expect("`settle` has ended a transaction of the program");
    });
}

/// Somebody gives the run up, and is slow with it. A late call with the number of the owner takes the part once more in
/// between. The owner cannot go on with it all the same, so it locks nothing. It gives the part back, and the program goes
/// on with something else.
#[test]
fn r5_a_late_call_does_not_bring_an_owner_back() {
    run(database(), async |db: &MongoDb| {
        let old = db.store_of(&db.client);
        let (at, start) = one_part(&old).await;
        let mut claim = own(&old, &at, start, LONG).await;
        let saved = save(db, &old, &mut claim, 1).await;
        saved.expect("the owner cannot save");
        let (owner, turn) = (claim.owner, db.lease().await.get_i64("turn").ok());

        // This one has seen that the run is open, and comes as far as the lease.
        let words = ["batchwright_step", on!("findAndModify", part)];
        let (client, [step, part]) = db.lines(words).await;
        let slow = db.store_of(&client);
        step.hold();
        part.hold();
        let late = tokio::spawn(async move {
            let _ = slow.take(&at, start, owner, LONG, &[], &[]).await;
        });
        step.holds().await;
        // And this one waits before it looks for the sessions, and before it ends what runs in them.
        let (client, [look, kill]) = db.lines(["$exists", "killSessions"]).await;
        let far = db.store_of(&client);
        look.hold();
        kill.hold();
        let given_up = tokio::spawn(async move { far.abandon("job", "key").await });
        while db.lease().await.get_i64("owner").ok() == Some(owner) {
            sleep(SHORT / 10).await;
        }
        step.go();
        while db.lease().await.get_i64("turn").ok() == turn {
            sleep(SHORT / 10).await;
        }
        late.abort();
        let mut begun = old.begin(&claim).await;
        if let Ok(tx) = &mut begun {
            db.lock_part(tx).await;
        }
        look.go();
        kill.holds().await;
        let released = old.release(owner).await;
        released.expect("the part cannot be given back");
        let mut other = db.other_transaction(&db.client, 3).await;
        kill.go();
        let given_up = timeout(SOON, given_up).await;
        let given_up = given_up.expect("`abandon` waits for an owner that is frozen");
        let given_up = given_up.expect("no end");
        given_up.expect("the run cannot be given up");
        let refused = begun.expect_err("an owner goes on in a run that was given up");
        assert!(is_lost(&*refused), "{refused}");
        let committed = other.commit_transaction().await;
        committed.expect("whoever gave the run up has ended a transaction of the program");
    });
}

/// A late call takes a part of a run that was given up, and gives it back at once. Its owner is frozen in a transaction, and
/// whoever gives the run up still has to find that one.
#[test]
fn r5_a_late_call_hides_no_transaction() {
    run(database(), async |db: &MongoDb| {
        let old = db.process().await;
        let (at, start) = one_part(&old).await;
        let claim = own(&old, &at, start, LONG).await;
        let mut tx = old.begin(&claim).await.expect("no transaction");
        db.lock_part(&mut tx).await;
        let turn = db.lease().await.get_i64("turn").ok();

        let (client, part) = db.line(on!("findAndModify", part)).await;
        let (slow, owner) = (db.store_of(&client), claim.owner);
        part.hold();
        let late = tokio::spawn(async move { slow.take(&at, start, owner, LONG, &[], &[]).await });
        while db.lease().await.get_i64("turn").ok() == turn {
            sleep(SHORT / 10).await;
        }
        let (client, leases) = db.line(on!("update", lease)).await;
        let far = db.store_of(&client);
        leases.hold();
        let given_up = tokio::spawn(async move { far.abandon("job", "key").await });
        let open = doc! { "state": "open" };
        let runs = db.of("batchwright_run");
        while runs
            .find_one(open.clone())
            .await
            .expect("no answer")
            .is_some()
        {
            sleep(SHORT / 10).await;
        }
        part.go();
        let late = late.await.expect("no end");
        assert!(matches!(late, Ok(Take::Closed)), "{late:?}");
        leases.go();
        let given_up = timeout(SOON, given_up).await;
        let given_up = given_up.expect("`abandon` waits for an owner that is frozen");
        let given_up = given_up.expect("no end");
        given_up.expect("the run cannot be given up");
        old.rollback(tx).await;
    });
}

/// The same if that call has the lease, but not the part yet, when somebody looks for the transactions to end.
#[test]
fn r5_a_late_call_that_goes_on_hides_no_transaction() {
    run(database(), async |db: &MongoDb| {
        let old = db.process().await;
        let (at, start) = one_part(&old).await;
        let claim = own(&old, &at, start, LONG).await;
        let mut tx = old.begin(&claim).await.expect("no transaction");
        db.lock_part(&mut tx).await;
        let (owner, turn) = (claim.owner, db.lease().await.get_i64("turn").ok());

        let words = ["batchwright_step", on!("findAndModify", part)];
        let (client, [step, part]) = db.lines(words).await;
        let slow = db.store_of(&client);
        step.hold();
        part.hold();
        let late = tokio::spawn(async move { slow.take(&at, start, owner, LONG, &[], &[]).await });
        step.holds().await;
        let (client, look) = db.line("$exists").await;
        let far = db.store_of(&client);
        look.hold();
        let given_up = tokio::spawn(async move { far.abandon("job", "key").await });
        while db.lease().await.get_i64("owner").ok() == Some(owner) {
            sleep(SHORT / 10).await;
        }
        step.go();
        while db.lease().await.get_i64("turn").ok() == turn {
            sleep(SHORT / 10).await;
        }
        look.go();
        let given_up = timeout(SOON, given_up).await;
        let given_up = given_up.expect("`abandon` waits for an owner that is frozen");
        let given_up = given_up.expect("no end");
        given_up.expect("the run cannot be given up");
        part.go();
        let late = late.await.expect("no end");
        assert!(matches!(late, Ok(Take::Closed)), "{late:?}");
        old.rollback(tx).await;
    });
}

/// The next owner freezes before it ends what runs in the session, until its own lease has run out. Then a call with the
/// number of the old one gets the part once more, so the old one still gives it back in the end.
#[test]
fn r11_a_session_is_kept_if_its_owner_gets_the_part_back() {
    run(database(), async |db: &MongoDb| {
        let (old, again) = (db.store_of(&db.client), db.process().await);
        let (at, start) = one_part(&old).await;
        let mut claim = own(&old, &at, start, SHORT).await;
        let saved = save(db, &old, &mut claim, 1).await;
        saved.expect("the owner cannot save");
        let (client, line) = db.line("killSessions").await;
        let far = db.store_of(&client);
        let (_, next) = one_part(&far).await;
        sleep(SHORT * 2).await;
        line.hold();
        let goes_on = async {
            line.holds().await;
            sleep(SHORT * 2).await;
            let taken = again.take(&at, start, claim.owner, LONG, &[], &[]).await;
            assert!(matches!(taken, Ok(Take::Part(_))), "{taken:?}");
            let released = old.release(claim.owner).await;
            released.expect("the part cannot be given back");
            let other = db.other_transaction(&db.client, 2).await;
            line.go();
            other
        };
        let (_, mut other) = join(own(&far, &at, next, SHORT), goes_on).await;
        let committed = other.commit_transaction().await;
        committed.expect("the owner in between has ended a transaction of the program");
    });
}

/// The call that begins a transaction is cut off, and the part is given back. Only when the same number has got it once
/// more, the request arrives that names the session. The program uses that one for something else by then.
#[test]
fn r11_a_session_is_not_named_any_more_once_the_driver_has_it_back() {
    run(database(), async |db: &MongoDb| {
        // The owner number that goes with the session, as it is on the wire.
        let (client, line) = db.line("\u{12}by\0").await;
        let store = db.store_of(&client);
        let (at, start) = one_part(&store).await;
        let claim = own(&store, &at, start, LONG).await;
        let rows = [doc! { "_id": 11 }, doc! { "_id": 12 }];
        db.of("rows").insert_many(rows).await.expect("no rows");
        line.hold();
        cut_off(store.begin(&claim), &line).await;
        // The driver sends every write in a session, too, and the server refuses one that comes after a later one in the
        // same. Here something else has that session meanwhile: a query that is not read to its end.
        sleep(SHORT / 10).await;
        let rows = client.database(&db.name).collection::<Document>("rows");
        let query = rows.find(doc! {}).batch_size(1).await.expect("no rows");
        let released = store.release(claim.owner).await;
        released.expect("the part cannot be given back");
        let mut other = db.other_transaction(&client, 2).await;
        let taken = store.take(&at, start, claim.owner, SHORT * 2, &[], &[]);
        let taken = taken.await;
        assert!(matches!(taken, Ok(Take::Part(_))), "{taken:?}");
        line.go();
        sleep(SHORT * 3).await;
        own(&db.process().await, &at, start, LONG).await;
        let committed = other.commit_transaction().await;
        committed.expect("the next owner has ended a transaction of the program");
        drop(query);
    });
}

/// Another process has looked at the part before somebody else gets it, works on it, and gives it back. The lease is the
/// same after that as if it all happened within one millisecond, or as if the clock of a new primary was behind.
#[test]
fn r9_a_part_that_somebody_had_in_between_is_not_taken_as_one_that_nobody_had() {
    run(database(), async |db: &MongoDb| {
        let store = db.store_of(&db.client);
        let (at, start) = one_part(&store).await;
        let (client, line) = db.line("findAndModify").await;
        let slow = db.store_of(&client);
        line.hold();
        let goes_on = async {
            line.holds().await;
            let claim = own(&store, &at, start, LONG).await;
            assert!(!claim.again, "nobody had the part before");
            let released = store.release(claim.owner).await;
            released.expect("the part cannot be given back");
            let (leases, never) = (db.of("batchwright_lease"), DateTime::from_millis(0));
            let as_before = doc! { "$set": { "until": never } };
            let changed = leases.update_one(doc! {}, as_before).await;
            assert_eq!(changed.expect("no answer").modified_count, 1);
            line.go();
        };
        let (claim, ()) = join(own(&slow, &at, start, LONG), goes_on).await;
        assert!(claim.again, "nobody says that the part had an owner before");
    });
}

/// Two calls with the same number, as after one that did not answer in time. The slow one gets the part when its owner is at
/// work on it already, and there is nobody before that whose transaction has to be ended.
#[test]
fn r11_a_slow_take_does_not_end_the_transaction_of_its_own_owner() {
    run(database(), async |db: &MongoDb| {
        let (quick, slow) = (db.process().await, db.process().await);
        let (at, start) = one_part(&quick).await;
        let claim = own(&quick, &at, start, LONG).await;
        let mut tx = quick.begin(&claim).await.expect("no transaction");
        db.put(&mut tx, 1).await.expect("no row");
        let take = slow.take(&at, start, claim.owner, LONG, &[], &[]).await;
        let Ok(Take::Part(late)) = take else {
            panic!("the owner has the part, but `take` says {take:?}");
        };
        assert_eq!((late.part, late.owner), (claim.part, claim.owner));
        let save = Save {
            seq: 1,
            ..Save::default()
        };
        let committed = quick.commit(tx, &claim, &save).await;
        committed.expect("the slow call has ended the transaction");
    });
}

/// The driver refuses to begin a transaction for a client that does not want to hear what became of its writes. That does
/// not mean that there is one already.
#[test]
fn r20_a_transaction_that_has_ended_is_noticed_whatever_the_client_is_set_to() {
    run(database(), async |db: &MongoDb| {
        let mut options = ClientOptions::parse(&db.address).await.expect("no address");
        let nobody = WriteConcern::builder().w(Acknowledgment::Nodes(0)).build();
        options.write_concern = Some(nobody);
        let store = db.store_of(&Client::with_options(options).expect("no client"));
        let (at, start) = one_part(&store).await;
        let claim = own(&store, &at, start, LONG).await;
        for call in ["check", "commit"] {
            let mut tx = store.begin(&claim).await.expect("no transaction");
            let ended = tx.commit_transaction().await;
            ended.expect("the function cannot commit");
            let save = Save {
                seq: 1,
                ..Save::default()
            };
            let answer = match call {
                "check" => store.check(&mut tx, &claim).await,
                _ => store.commit(tx, &claim, &save).await,
            };
            assert!(
                matches!(answer, Err(CommitError::Ended)),
                "`{call}` says {answer:?}"
            );
        }
    });
}

/// The driver only passes such a command on, so it believes that the transaction is still there. And the answer does not wait
/// for the end of what runs in the session, or the step could be cut off before anybody hears of it.
#[test]
fn r20_a_commit_that_the_driver_does_not_know_of_is_noticed_at_once() {
    run(database(), async |db: &MongoDb| {
        let (client, line) = db.line("killSessions").await;
        let store = db.store_of(&client);
        let (at, start) = one_part(&store).await;
        let claim = own(&store, &at, start, LONG).await;
        for (row, call) in [(1, "check"), (2, "commit")] {
            let mut tx = store.begin(&claim).await.expect("no transaction");
            db.put(&mut tx, row).await.expect("no row");
            commit_unseen(&mut tx).await;
            line.hold();
            let save = Save {
                seq: 1,
                ..Save::default()
            };
            let answer = match call {
                "check" => timeout(SOON, store.check(&mut tx, &claim)).await,
                _ => timeout(SOON, store.commit(tx, &claim, &save)).await,
            };
            line.go();
            assert!(
                matches!(answer, Ok(Err(CommitError::Ended))),
                "`{call}` says {answer:?}"
            );
        }
        assert_eq!(db.rows().await, [1, 2]);
    });
}

/// The server refuses what is larger than a document may be before it looks at the transaction. So it does not say by itself
/// that the function has committed that one.
#[test]
fn r20_such_a_commit_is_noticed_also_if_the_save_is_too_large() {
    run(database(), async |db: &MongoDb| {
        let store = db.process().await;
        let (at, start) = one_part(&store).await;
        let claim = own(&store, &at, start, LONG).await;
        let save = Save {
            seq: 1,
            output: Some("x".repeat(17 << 20).into()),
            ..Save::default()
        };
        for (row, commits) in [(1, true), (2, false)] {
            let mut tx = store.begin(&claim).await.expect("no transaction");
            db.put(&mut tx, row).await.expect("no row");
            if commits {
                commit_unseen(&mut tx).await;
            }
            match store.commit(tx, &claim, &save).await {
                Err(CommitError::Ended) if commits => {}
                Err(CommitError::Refused(e)) if !commits => {
                    assert_eq!(store.cause(&*e), Cause::Data, "{e}");
                }
                other => panic!("the function commits: {commits}, but the answer is {other:?}"),
            }
        }
        assert_eq!(db.rows().await, [1]);
    });
}

/// Nobody ends what runs in the session of a part that is done or was given back. The driver waits for every
/// session that somebody still has when the program ends.
#[test]
fn r11_a_session_is_not_kept_for_longer_than_its_part() {
    run(database(), async |db: &MongoDb| {
        let client = Client::with_uri_str(&db.address).await.expect("no server");
        let store = db.store_of(&client);
        let (at, start) = one_part(&store).await;
        for (row, done) in [(1, false), (2, true)] {
            let mut claim = own(&store, &at, start, LONG).await;
            let saved = save_and(db, &store, &mut claim, row, done).await;
            saved.expect("the owner cannot save");
            let released = store.release(claim.owner).await;
            released.expect("the part cannot be given back");
        }
        let ended = timeout(SOON, client.shutdown()).await;
        ended.expect("the store has kept a session");
        drop(store);
    });
}

/// The part of an owner that is storing a split gets another one, who does its work without this step. The
/// split comes in after that, whole or cut off in the middle. Whoever worked on it now would do it beside
/// what the new owner has done.
#[test]
fn r11_a_split_that_comes_after_the_next_owner_is_for_nobody() {
    for is_cut_off in [false, true] {
        run(database(), async |db: &MongoDb| {
            let (client, line) = db.line("inputs").await;
            let (far, near) = (db.store_of(&client), db.process().await);
            let (at, start) = one_part(&near).await;
            let around = own(&near, &at, start, SHORT).await;
            let step = "step[0] > load";
            let load = StepId {
                step: step.into(),
                ..at.clone()
            };
            let is_saved = Notify::new();
            let late = async {
                if is_cut_off {
                    is_saved.notified().await;
                    let split = doc! {
                        "_id": format!("{}/{step}", at.run), "run": at.run, "step": step, "parts": 1,
                        "inputs": ["null"], "ready": false, "start": start, "created_at": DateTime::now(),
                    };
                    let stored = db.of("batchwright_step").insert_one(split).await;
                    stored.expect("no step");
                    return;
                }
                line.hold();
                let split = far.split(&load, start, &[Value::Null], Some(&around), &[]);
                assert_eq!(split.await.expect("no split"), [""; 0]);
            };
            let next = async {
                if !is_cut_off {
                    line.holds().await;
                }
                sleep(SHORT * 2).await;
                let (_, start) = one_part(&near).await;
                let mut claim = own(&near, &at, start, LONG).await;
                let begun = near.begun(at.run, "step[0] > ").await;
                assert_eq!(begun.expect("no steps"), [""; 0]);
                let saved = save_and(db, &near, &mut claim, 1, true).await;
                saved.expect("the next owner cannot save");
                line.go();
                is_saved.notify_one();
                start
            };
            let ((), next) = join(late, next).await;
            let begun = near.begun(at.run, "step[0] > ").await;
            assert_eq!(begun.expect("no steps"), [step], "it is there");
            let taken = near.take(&load, start, number(), LONG, &[], &[]).await;
            assert_eq!(taken.expect("no answer"), Take::NotSplit);
            let end = Ending::Completed(Value::Null);
            let left = near.finish(at.run, next, &end, &[]).await;
            assert_eq!(left.expect("the start cannot end"), [""; 0]);
        });
    }
}

/// The new owner of such a part saves some items, then the split comes in, and the owner dies. The next one
/// can only go on with the items.
#[test]
fn r11_a_split_that_comes_after_the_next_owner_is_in_nobodys_way() {
    run(database(), async |db: &MongoDb| {
        let store = db.process().await;
        let start = async |last: i64| {
            let job = Job::new("job", "key").run(&store, async |cx: Cx<MongoTx>| {
                let step = cx.step("load").parts(async || Ok(vec![()]));
                let load = async |part: Part<MongoTx>, ()| {
                    let items = part.read(records(1..=3)).chunks(1);
                    let write = async |tx: &mut MongoTx, items: &[i64]| match items[0] <= last {
                        true => db.put(tx, items[0]).await,
                        false => Err("it dies".into()),
                    };
                    items.write(write).await?;
                    Ok(())
                };
                step.each(1, load).await?;
                Ok(())
            });
            job.await
        };
        start(1).await.expect_err("it goes on after its death");
        let run = db.table("run").await[0]["run"].as_i64();
        let run = run.expect("no number");
        let split = doc! {
            "_id": format!("{run}/load[0] > inner"), "run": run, "step": "load[0] > inner", "parts": 1,
            "inputs": ["null"], "ready": false, "start": 1_i64, "created_at": DateTime::now(),
        };
        let stored = db.of("batchwright_step").insert_one(split).await;
        stored.expect("no step");
        let report = start(3).await.expect("nobody can finish the part");
        assert_eq!(report.steps[0].counts.written, 3);
        assert_eq!(db.rows().await, [1, 2, 3]);
    });
}

/// A failover takes a step away at the very moment in which somebody takes a part that comes after it, before
/// the lease has its mark or after the look at the steps. The owner of the part was only slow, and its lease has
/// run out. It goes on, or gives the part back meanwhile.
#[test]
fn r12_nobody_loses_a_part_because_a_step_before_it_got_lost_just_now() {
    for (is_marked, goes_on) in [(false, true), (true, true), (false, false), (true, false)] {
        run(database(), async |db: &MongoDb| {
            lose_a_step(db, is_marked, goes_on).await;
        });
    }
}

async fn lose_a_step(db: &MongoDb, is_marked: bool, goes_on: bool) {
    // As if there was never a mark.
    let leases = async || {
        let mut leases = db.table("lease").await;
        for lease in &mut leases {
            lease.as_object_mut().expect("no row").remove("marks");
        }
        leases
    };
    let near = db.process().await;
    let (at, start) = one_part(&near).await;
    let before = StepId {
        step: "before".into(),
        ..at.clone()
    };
    // It has no parts, so it is done.
    let split = near.split(&before, start, &[], None, &[]).await;
    split.expect("no step");
    let mut slow = own(&near, &at, start, SHORT).await;
    let saved = save(db, &near, &mut slow, 1).await;
    saved.expect("the owner cannot save");
    sleep(SHORT * 2).await;

    let word = if is_marked { "taken" } else { "marks" };
    let (client, line) = db.line(word).await;
    let far = db.store_of(&client);
    line.hold();
    let seen = ["before".to_owned()];
    let failover = async {
        line.holds().await;
        let steps = db.of("batchwright_step");
        let gone = steps.delete_one(doc! { "step": "before" }).await;
        assert_eq!(gone.expect("no answer").deleted_count, 1);
        // Whatever is newer than the step is gone, too.
        let mark = doc! { "$unset": { "marks": "" } };
        let marked = db.of("batchwright_lease").update_many(doc! {}, mark).await;
        assert_eq!(
            marked.expect("no answer").modified_count,
            u64::from(is_marked)
        );
        if !goes_on {
            let released = near.release(slow.owner).await;
            released.expect("the part cannot be given back");
        }
        let left = leases().await;
        line.go();
        left
    };
    let taken = far.take(&at, start, number(), LONG, &[], &seen);
    let (taken, left) = join(taken, failover).await;
    assert_eq!(taken.expect("no answer"), Take::Undone(seen.to_vec()));
    assert_eq!(leases().await, left, "as if nobody had come to it");
    if goes_on {
        let lost = near.beat(start, &[(slow.owner, LONG)]).await;
        assert_eq!(lost.expect("no answer"), [0; 0], "nobody has the part");
        let saved = save(db, &near, &mut slow, 2).await;
        saved.expect("the owner cannot save any more");
        let released = near.release(slow.owner).await;
        released.expect("the part cannot be given back");
    }

    // Now it is known from the beginning, and nobody even tries.
    line.hold();
    let taken = far.take(&at, start, number(), LONG, &[], &seen);
    let taken = timeout(SOON, taken).await;
    let taken = taken.expect("the part was taken before the look at the steps");
    assert_eq!(taken.expect("no answer"), Take::Undone(seen.to_vec()));

    // Once the step is done again, nothing is left of those who could not take the part.
    let split = near.split(&before, start, &[], None, &[]).await;
    split.expect("no step");
    line.go();
    let taken = far.take(&at, start, number(), LONG, &[], &seen).await;
    let taken = taken.expect("no answer");
    assert!(matches!(taken, Take::Part(_)), "{taken:?}");
    assert_eq!(db.table("lease").await, leases().await);
}

/// Holds up what `store` asks for once it has looked at the step, but not what it only wants as new as it gets. Then comes a
/// failover, and takes back what nobody but the last primary has had.
async fn fail_over(lines: &[Line; 2], takes_back: impl AsyncFnOnce()) {
    let [step, durable] = lines;
    step.holds().await;
    durable.hold();
    step.go();
    durable.holds().await;
    takes_back().await;
    durable.go();
}

/// The owner of a part has saved its end, and has not come to deleting its lease. Somebody finds that, and would delete the
/// lease, right before a failover takes the end back. Nobody could take the part any more without its lease.
#[test]
fn r11_a_part_whose_end_a_failover_takes_back_is_taken_again() {
    run(database(), async |db: &MongoDb| {
        let near = db.process().await;
        let (at, start) = one_part(&near).await;
        let set = async |done: bool| {
            let set = doc! { "$set": { "done": done } };
            let set = db.of("batchwright_part").update_one(doc! {}, set).await;
            assert_eq!(set.expect("no answer").modified_count, 1);
        };
        set(true).await;
        let (client, lines) = db.lines(["batchwright_step", "majority"]).await;
        let far = db.store_of(&client);
        lines[0].hold();
        let taken = far.take(&at, start, number(), LONG, &[], &[]);
        let failover = fail_over(&lines, async || set(false).await);
        let (taken, ()) = join(taken, failover).await;
        taken.expect("no answer");
        own(&near, &at, start, LONG).await;
    });
}

/// The same for a split of which no parts are made yet. The next one can be another one.
#[test]
fn r10_a_split_that_a_failover_takes_back_leaves_no_parts() {
    run(database(), async |db: &MongoDb| {
        let near = db.process().await;
        let (at, start) = one_part(&near).await;
        let at = StepId {
            step: "load".into(),
            ..at
        };
        let steps = db.of("batchwright_step");
        let split = doc! {
            "_id": format!("{}/load", at.run), "run": at.run, "step": "load", "parts": 2, "inputs": ["1", "2"],
            "ready": false, "start": start, "created_at": DateTime::now(),
        };
        steps.insert_one(split).await.expect("no step");
        let (client, lines) = db.lines(["batchwright_step", "majority"]).await;
        let far = db.store_of(&client);
        lines[0].hold();
        let taken = far.take(&at, start, number(), LONG, &[], &[]);
        let failover = fail_over(&lines, async || {
            let gone = steps.delete_one(doc! { "step": "load" }).await;
            assert_eq!(gone.expect("no answer").deleted_count, 1);
        });
        let (taken, ()) = join(taken, failover).await;
        assert_eq!(taken.expect("no answer"), Take::Wait);
        let split = near.split(&at, start, &[json!(3)], None, &[]).await;
        split.expect("no step");
        assert_eq!(own(&near, &at, start, LONG).await.input, json!(3));
    });
}

/// The same for the end of a run. It is open after that, and its owners go on.
#[test]
fn r5_a_run_whose_end_a_failover_takes_back_is_not_begun_anew() {
    run(database(), async |db: &MongoDb| {
        one_part(&db.process().await).await;
        let runs = db.of("batchwright_run");
        let set = async |state: &str| {
            let set = doc! { "$set": { "state": state } };
            let set = runs.update_one(doc! {}, set).await;
            assert_eq!(set.expect("no answer").modified_count, 1);
        };
        set("completed").await;
        let (client, durable) = db.line("majority").await;
        let far = db.store_of(&client);
        durable.hold();
        let failover = async {
            durable.holds().await;
            set("open").await;
            durable.go();
        };
        let (begun, ()) = join(far.again("job", "key"), failover).await;
        begun.expect_err("a run that is open was begun anew");
        assert_eq!(db.table("run").await.len(), 1);
    });
}

/// The old owner commits the end of its part while the next one is taking it, and has not come to deleting its lease.
/// If the answer to that commit got lost, it has to hear that the part is done.
#[test]
fn r18_a_part_that_is_done_keeps_its_last_owner() {
    run(database(), async |db: &MongoDb| {
        let (client, its_line) = db.line("remove").await;
        let old = db.store_of(&client);
        let (at, start) = one_part(&old).await;
        let mut claim = own(&old, &at, start, SHORT).await;
        let (client, line) = db.line("taken").await;
        let far = db.store_of(&client);
        let (_, start) = one_part(&far).await;
        sleep(SHORT * 2).await;
        line.hold();
        its_line.hold();
        let ends = async {
            // The next owner has seen that the part is not done.
            line.holds().await;
            let goes_on = async {
                its_line.holds().await;
                line.go();
                sleep(SHORT).await;
                its_line.go();
            };
            join(save_and(db, &old, &mut claim, 1, true), goes_on)
                .await
                .0
        };
        let take = far.take(&at, start, number(), LONG, &[], &[]);
        let (taken, saved) = join(take, ends).await;
        saved.expect("nobody else had the part yet");
        assert!(matches!(taken, Ok(Take::Done(_))), "{taken:?}");
        let settled = old.settle(&claim, claim.seq).await;
        assert_eq!(settled.expect("no answer"), Settled::Saved);
    });
}

/// The driver waits for a server for as long as it was told, and nobody else limits these calls. Nothing happens here
/// but that time goes by, and it does not take any. So this is not a check with a database, because the driver would
/// lose its connections to one if the clock runs ahead.
#[tokio::test(start_paused = true)]
async fn r15_a_call_from_outside_of_a_start_does_not_wait_without_an_end() {
    let minutes = |n: u64| Duration::from_secs(60 * n);
    let patient = || {
        let nobody = ServerAddress::Tcp {
            host: "127.0.0.1".into(),
            port: Some(1),
        };
        let options = ClientOptions::builder().hosts(vec![nobody]);
        let options = options.server_selection_timeout(minutes(10)).build();
        Client::with_options(options).expect("no client")
    };
    let store = Mongo::with_clients(patient(), patient(), "batchwright");
    let calls: [Fut<'_, Result<(), batchwright::Error>>; 4] = [
        Box::pin(store.prepare()),
        store.abandon("job", "1"),
        store.again("job", "1"),
        store.unblock("job", "1"),
    ];
    for call in calls {
        let since = Instant::now();
        let end = timeout(minutes(3), call).await;
        let took = since.elapsed();
        assert!(
            took < minutes(2) + Duration::from_secs(1),
            "it took {took:?}"
        );
        let error = end
            .expect("it still waits")
            .expect_err("there is no server");
        assert_eq!(error.kind(), ErrorKind::Database);
        let text = format!("{error:?}");
        assert!(text.contains("did not answer"), "{text}");
    }
}

/// No server is needed to see that. With two, a function in a transaction and one that writes about what was sent would leave the
/// engine none.
#[tokio::test]
async fn r30_a_pool_that_is_too_small_is_refused() {
    for few in [1, 2, 3, 10] {
        let address = format!("mongodb://localhost/?maxPoolSize={few}");
        let connected = Mongo::connect(&address, "shop").await;
        let refused = connected.err().map(|e| e.to_string());
        assert_eq!(refused.is_some(), few < 3, "{few}: {refused:?}");
        let says_why = refused.is_none_or(|e| e.contains(&format!("maxPoolSize={few}")));
        assert!(says_why, "{few}");
    }
}

/// No server is needed to see that.
#[tokio::test]
async fn r30_an_address_with_a_load_balancer_is_refused() {
    let refused = Mongo::connect("mongodb://localhost/?loadBalanced=true", "shop").await;
    let refused = refused.expect_err("nobody said a word").to_string();
    assert!(refused.contains("loadBalanced"), "{refused}");
}

/// Whoever completes the run takes away the leases that are left. If it does not come to that, for example because another server
/// takes over, it hears at its next try that the run is completed.
#[test]
fn r7_no_lease_is_left_of_a_completed_run() {
    run(database(), async |db: &MongoDb| {
        let store = db.process().await;
        let (at, start) = one_part(&store).await;
        let mut claim = own(&store, &at, start, LONG).await;
        let leases = db.of("batchwright_lease");
        let left = leases.find_one(doc! {}).await.expect("no answer");
        let left = left.expect("there is no lease");
        let saved = save_and(db, &store, &mut claim, 1, true).await;
        saved.expect("it was not saved");
        for call in 1..=2 {
            leases.insert_one(&left).await.expect("it is not back");
            let end = Ending::Completed(json!(1));
            let undone = store.finish(at.run, start, &end, &[]).await;
            assert_eq!(undone.expect("the run is not completed"), [""; 0]);
            let left = leases.count_documents(doc! {}).await.expect("no answer");
            assert_eq!(left, 0, "after {call} calls");
        }
    });
}

/// An owner begins a transaction and freezes, and its part gets another owner. When it wakes up, its first
/// statement must not begin the transaction once more, because nobody would end that one.
#[test]
fn r15_a_transaction_that_was_ended_is_not_begun_again() {
    run(database(), async |db: &MongoDb| {
        let (old, new) = (db.process().await, db.process().await);
        let (at, start) = one_part(&old).await;
        let claim = own(&old, &at, start, SHORT).await;
        let mut tx = old.begin(&claim).await.expect("no transaction");
        let (_, start) = one_part(&new).await;
        sleep(SHORT * 2).await;
        own(&new, &at, start, LONG).await;
        let late = db.put(&mut tx, 1).await;
        old.rollback(tx).await;
        late.expect_err("the transaction has begun again");
    });
}

/// An owner begins a transaction at the very moment in which its part is taken or its run is given up,
/// and freezes in it. The server would keep what it has locked for a minute.
#[test]
fn r15_a_transaction_that_was_begun_meanwhile_is_in_nobodys_way() {
    run(database(), async |db: &MongoDb| {
        let old = db.process().await;
        let (at, start) = one_part(&old).await;
        let mut claim = own(&old, &at, start, SHORT).await;
        let saved = save(db, &old, &mut claim, 1).await;
        saved.expect("the owner cannot save");

        let (client, line) = db.line("taken").await;
        let far = db.store_of(&client);
        let (_, start) = one_part(&far).await;
        sleep(SHORT * 2).await;
        line.hold();
        let freeze = async {
            line.holds().await;
            // The first one is in the session of the last chunk, which is known already.
            let first = old.begin(&claim).await.expect("the part is not taken yet");
            let mut last = old.begin(&claim).await.expect("the part is not taken yet");
            db.put(&mut last, 2).await.expect("no row");
            line.go();
            [first, last]
        };
        let (mut new, frozen) = join(own(&far, &at, start, LONG), freeze).await;
        let saved = async {
            while let Err(e) = save(db, &far, &mut new, 2).await {
                println!("the new owner cannot save yet: {e}");
                sleep(SHORT).await;
            }
        };
        let saved = timeout(SOON, saved).await;
        for tx in frozen {
            old.rollback(tx).await;
        }
        saved.expect("the new owner waits for a transaction of the old one");

        let (client, line) = db.line("killSessions").await;
        let operator = db.store_of(&client);
        line.hold();
        let parts = db.of("batchwright_part");
        let abandon = timeout(SOON, operator.abandon("job", "key"));
        let freeze = async {
            line.holds().await;
            let mut begun = far.begin(&new).await;
            if let Ok(tx) = &mut begun {
                let change = doc! { "$inc": { "seq": 1_i64 } };
                let change = parts.update_one(doc! {}, change);
                let changed = change.session(&mut **tx).await;
                changed.expect("nobody else has the row");
            }
            line.go();
            begun
        };
        let (abandoned, frozen) = join(abandon, freeze).await;
        if let Ok(tx) = frozen {
            far.rollback(tx).await;
        }
        let abandoned = abandoned.expect("`abandon` waits for an owner that is frozen");
        abandoned.expect("the run cannot be given up");
    });
}

/// The first statement of a transaction arrives when whoever takes the part or gives the run up has already ended what runs
/// in its session. Nobody would end what begins after that.
#[test]
fn r15_a_transaction_that_begins_too_late_is_in_nobodys_way() {
    let calls = [
        ("take", on!("findAndModify", part)),
        ("abandon", on!("update", part)),
    ];
    for (call, words) in calls {
        run(database(), async |db: &MongoDb| {
            let (client, first) = db.line("startTransaction").await;
            let old = db.store_of(&client);
            let (at, start) = one_part(&old).await;
            let claim = own(&old, &at, start, SHORT * 2).await;
            first.hold();
            let begun = tokio::spawn(async move { old.begin(&claim).await });
            while !db.lease().await.contains_key("session") {
                sleep(SHORT / 10).await;
            }
            sleep(SHORT * 2).await;
            let (client, part) = db.line(words).await;
            let far = db.store_of(&client);
            part.hold();
            let next = tokio::spawn(async move {
                match call {
                    "take" => {
                        let taken = far.take(&at, start, number(), LONG, &[], &[]).await?;
                        assert!(matches!(taken, Take::Part(_)), "{taken:?}");
                    }
                    _ => far.abandon("job", "key").await?,
                }
                Ok::<_, BoxError>(())
            });
            part.holds().await;
            first.go();
            let mut begun = begun.await.expect("no end");
            if let Ok(tx) = &mut begun {
                db.lock_part(tx).await;
            }
            part.go();
            let next = timeout(SOON, next).await;
            let next = next
                .unwrap_or_else(|_| panic!("`{call}` waits for what has begun too late"))
                .expect("no end");
            next.unwrap_or_else(|e| panic!("`{call}` has failed: {e}"));
            let refused = begun.expect_err("an owner that has lost its part begins");
            assert!(is_lost(&*refused), "{refused}");
        });
    }
}

/// A call that takes a part is cut off before it has ended what the last owner has left open, and the part is given back. So
/// the next owner has to end it.
#[test]
fn r15_a_call_that_was_cut_off_hides_no_transaction() {
    run(database(), async |db: &MongoDb| {
        let (old, new) = (db.process().await, db.process().await);
        let (at, start) = one_part(&old).await;
        let claim = own(&old, &at, start, SHORT).await;
        let mut tx = old.begin(&claim).await.expect("no transaction");
        db.put(&mut tx, 1).await.expect("no row");
        sleep(SHORT * 2).await;
        let (client, line) = db.line("killSessions").await;
        let (far, owner) = (db.store_of(&client), number());
        line.hold();
        let late = far.take(&at, start, owner, LONG, &[], &[]);
        cut_off(late, &line).await;
        let released = far.release(owner).await;
        released.expect("the part cannot be given back");
        let mut claim = own(&new, &at, start, LONG).await;
        save_soon(db, &new, &mut claim, 1).await;
        old.rollback(tx).await;
    });
}

/// The request that writes the name of a session into the lease is cut off, and arrives when its owner has begun again and
/// locks the part. What it names is still the session of the owner, and so the next one can end what runs there.
#[test]
fn r15_a_name_that_comes_late_hides_no_transaction() {
    run(database(), async |db: &MongoDb| {
        let (client, line) = db.line(on!("update", lease)).await;
        let (old, near) = (db.store_of(&client), db.process().await);
        let (at, start) = one_part(&old).await;
        let claim = own(&old, &at, start, SHORT).await;
        line.hold();
        cut_off(old.begin(&claim), &line).await;
        line.go_past();
        // The server refuses the late request if the driver writes something in the same session before it arrives. The driver
        // has it back by now, and somebody else uses it.
        sleep(SHORT / 10).await;
        let _used = client.start_session().await.expect("no session");
        let mut tx = old.begin(&claim).await.expect("no transaction");
        db.lock_part(&mut tx).await;
        line.go();
        sleep(SHORT).await;
        let mut new = own(&near, &at, start, LONG).await;
        save_soon(db, &near, &mut new, 1).await;
        old.rollback(tx).await;
    });
}

/// The request that ends the transaction of an owner is cut off, and arrives in its next one. That one is tried again, and
/// nothing else becomes of it.
#[test]
fn r15_a_late_request_to_end_a_transaction_costs_its_owner_only_the_next_one() {
    run(database(), async |db: &MongoDb| {
        let (client, line) = db.line("killSessions").await;
        let store = db.store_of(&client);
        let (at, start) = one_part(&store).await;
        let mut claim = own(&store, &at, start, LONG).await;
        let tx = store.begin(&claim).await.expect("no transaction");
        line.hold();
        cut_off(store.rollback(tx), &line).await;
        line.go_past();
        let mut tx = store.begin(&claim).await.expect("no transaction");
        db.put(&mut tx, 1).await.expect("no row");
        line.go();
        sleep(SHORT).await;
        let first = Save {
            seq: 1,
            ..Save::default()
        };
        let saved = store.commit(tx, &claim, &first).await;
        assert!(matches!(saved, Err(CommitError::Refused(_))), "{saved:?}");
        let saved = save(db, &store, &mut claim, 1).await;
        saved.expect("the owner cannot go on");
    });
}

/// The request that ends the transaction of an owner gets lost. Whoever has made it hears of that and makes it once more,
/// instead of waiting for the limit of the server.
#[test]
fn r15_a_request_to_end_a_transaction_is_made_again_if_it_got_lost() {
    for call in ["take", "abandon", "settle", "settle its own"] {
        run(database(), async |db: &MongoDb| {
            let (client, line) = db.line("killSessions").await;
            let (far, owner) = (db.store_of(&client), number());
            let is_own = call == "settle its own";
            let old = match is_own {
                true => far.clone(),
                false => db.process().await,
            };
            let (at, start) = one_part(&old).await;
            let claim = own(&old, &at, start, SHORT).await;
            let mut tx = old.begin(&claim).await.expect("no transaction");
            db.lock_part(&mut tx).await;
            // Its own one was cut off, and that of another process goes on.
            let frozen = (!is_own).then_some(tx);
            sleep(SHORT * 2).await;
            let make = async || {
                match call {
                    "take" => {
                        let taken = far.take(&at, start, owner, LONG, &[], &[]).await?;
                        assert!(matches!(taken, Take::Part(_)), "{taken:?}");
                    }
                    "abandon" => far.abandon("job", "key").await?,
                    _ => assert_eq!(far.settle(&claim, 1).await?, Settled::NotSaved),
                }
                Ok::<_, BoxError>(())
            };
            let in_time = async || {
                let made = timeout(SOON, make()).await;
                made.unwrap_or_else(|_| panic!("`{call}` waits for the limit of the server"))
            };
            line.lose();
            let lost = in_time().await.expect_err("nobody hears of what got lost");
            assert_eq!(far.cause(&*lost), Cause::Passing, "{lost}");
            line.go();
            let made = in_time().await;
            made.unwrap_or_else(|e| panic!("`{call}` cannot be made again: {e}"));
            if let Some(tx) = frozen {
                old.rollback(tx).await;
            }
        });
    }
}

/// Two calls begin a transaction for the same owner, and nobody knows yet whether its last one is over. The lease names the
/// session of the new one from then on, so nobody could end the old one any more.
#[test]
fn r15_no_transaction_begins_before_the_last_one_is_over() {
    run(database(), async |db: &MongoDb| {
        let (client, line) = db.line("killSessions").await;
        let store = db.store_of(&client);
        let (at, start) = one_part(&store).await;
        let claim = own(&store, &at, start, LONG).await;
        let mut tx = store.begin(&claim).await.expect("no transaction");
        db.put(&mut tx, 1).await.expect("no row");
        drop(tx);
        line.hold();
        let begin = async || timeout(SHORT * 5, store.begin(&claim)).await.is_ok();
        let begun = join(begin(), begin()).await;
        assert_eq!(begun, (false, false), "a transaction may still be open");
        line.go();
        let begun = store.begin(&claim).await;
        store.rollback(begun.expect("no transaction")).await;
    });
}

/// The part is being given back, and a task that the job has left behind begins one more transaction. The lease does not name
/// a session any more once the request has arrived, so nobody could end that one.
#[test]
fn r15_no_transaction_begins_while_the_part_is_given_back() {
    run(database(), async |db: &MongoDb| {
        let (client, line) = db.line(on!("findAndModify", lease)).await;
        let (store, near) = (db.store_of(&client), db.process().await);
        let (at, start) = one_part(&store).await;
        let mut claim = own(&store, &at, start, LONG).await;
        let saved = save(db, &store, &mut claim, 1).await;
        saved.expect("the owner cannot save");
        line.hold();
        let goes_on = async {
            line.holds().await;
            let mut begun = store.begin(&claim).await;
            if let Ok(tx) = &mut begun {
                db.put(tx, 2).await.expect("no row");
            }
            line.go();
            begun
        };
        let (released, begun) = join(store.release(claim.owner), goes_on).await;
        released.expect("the part cannot be given back");
        let mut new = own(&near, &at, start, LONG).await;
        save_soon(db, &near, &mut new, 2).await;
        let refused = begun.expect_err("a transaction has begun");
        assert!(is_lost(&*refused), "{refused}");
    });
}

/// A transaction of one part may still be open, and nobody hears whether it has ended. The other parts of the process go on.
#[test]
fn r15_a_transaction_that_was_left_open_holds_up_no_other_part() {
    run(database(), async |db: &MongoDb| {
        let (client, line) = db.line("killSessions").await;
        let store = db.store_of(&client);
        let (at, start) = parts(&store, 2).await;
        let first = own(&store, &at, start, LONG).await;
        let mut second = own(&store, &at, start, LONG).await;
        let mut tx = store.begin(&first).await.expect("no transaction");
        db.put(&mut tx, 1).await.expect("no row");
        drop(tx);
        line.hold();
        save_soon(db, &store, &mut second, 2).await;
    });
}

/// A transaction was cut off, and nobody takes the part after that. What it has locked is free as soon as the part is, or the
/// start is over.
#[test]
fn r15_a_transaction_that_was_left_open_ends_with_its_owner() {
    for call in ["release", "finish"] {
        run(database(), async |db: &MongoDb| {
            let store = db.process().await;
            let (at, start) = one_part(&store).await;
            let claim = own(&store, &at, start, LONG).await;
            let mut tx = store.begin(&claim).await.expect("no transaction");
            db.put(&mut tx, 1).await.expect("no row");
            drop(tx);
            if call == "release" {
                let released = store.release(claim.owner).await;
                released.expect("the part cannot be given back");
            } else {
                let end = Ending::Stopped(None);
                let ended = store.finish(at.run, start, &end, &[]).await;
                ended.expect("the start cannot end");
            }
            let rows = db.of("rows");
            let same = rows.insert_one(doc! { "_id": 1_i64 }).into_future();
            let same = timeout(SOON, same).await;
            let same = same.unwrap_or_else(|_| panic!("after `{call}` its row is still locked"));
            same.expect("no row");
        });
    }
}

/// A start ends, and the owner of another one has left a transaction open. That is for the other one to end. If this one asked
/// for it as well, its request could be late, and end the next transaction there.
#[test]
fn r15_the_end_of_a_start_leaves_the_transactions_of_others_alone() {
    run(database(), async |db: &MongoDb| {
        let (client, line) = db.line("killSessions").await;
        let store = db.store_of(&client);
        let (at, start) = one_part(&store).await;
        let (_, other) = one_part(&store).await;
        let mut claim = own(&store, &at, start, LONG).await;
        drop(store.begin(&claim).await.expect("no transaction"));
        line.hold();
        let end = Ending::Stopped(None);
        let ended = timeout(SOON, store.finish(at.run, other, &end, &[])).await;
        let ended = ended.expect("the start ends what another one has left open");
        ended.expect("the start cannot end");
        line.go();
        let saved = save(db, &store, &mut claim, 1).await;
        saved.expect("the other start cannot go on");
    });
}

/// The server does not do it if it is told to end what runs in a session. Then its own limit has to do, and nobody fails for
/// that reason.
#[test]
fn r15_a_server_that_ends_no_session_stops_nobody() {
    run(database(), async |db: &MongoDb| {
        let (old, new) = (db.process().await, db.process().await);
        let (at, start) = one_part(&old).await;
        own(&old, &at, start, SHORT).await;
        // It does not know what this is.
        let odd = doc! { "$set": { "session": { "id": "odd" }, "by": number() } };
        let leases = db.of("batchwright_lease");
        let named = leases.update_one(doc! {}, odd).await.expect("no answer");
        assert_eq!(named.matched_count, 1);
        sleep(SHORT * 2).await;
        let claim = own(&new, &at, start, LONG).await;
        let settled = old.settle(&claim, 1).await;
        assert_eq!(settled.expect("no answer"), Settled::NotSaved);
        let given_up = new.abandon("job", "key").await;
        given_up.expect("the run cannot be given up");
    });
}

/// A server that answers every command with what this returns for it. Returns its address.
fn server_that(answers: impl Fn(&Document) -> Document + Clone + Send + 'static) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("no free port");
    let address = listener.local_addr().expect("no address");
    thread::spawn(move || {
        for mut client in listener.incoming().flatten() {
            let answers = answers.clone();
            thread::spawn(move || -> std::io::Result<()> {
                loop {
                    // The length of all, two numbers, what it is, the flags and the kind of what follows.
                    let mut head = [0; 21];
                    client.read_exact(&mut head)?;
                    let length = |bytes: &[u8]| u32::from_le_bytes(bytes.try_into().unwrap());
                    let mut body = vec![0; length(&head[..4]) as usize - head.len()];
                    client.read_exact(&mut body)?;
                    let command = Document::from_reader(&*body).expect("no command");
                    let mut answer = vec![];
                    let answered = answers(&command).to_writer(&mut answer);
                    answered.expect("no answer");
                    let length = (head.len() + answer.len()) as u32;
                    let mut reply = length.to_le_bytes().to_vec();
                    reply.extend([0; 4]);
                    reply.extend(&head[4..8]);
                    reply.extend(&head[12..16]);
                    reply.extend([0; 5]);
                    reply.extend(answer);
                    client.write_all(&reply)?;
                }
            });
        }
    });
    address.to_string()
}

/// What a server says about itself that stands alone.
fn alone() -> Document {
    doc! {
        "ok": 1, "isWritablePrimary": true, "ismaster": true, "helloOk": true, "minWireVersion": 0, "maxWireVersion": 17,
        "maxBsonObjectSize": 16 << 20, "maxMessageSizeBytes": 48_000_000, "maxWriteBatchSize": 100_000,
    }
}

/// Every step would fail there, and the server gives an advice that does not help.
#[tokio::test]
async fn r30_a_server_without_transactions_is_refused() {
    let address = server_that(|_| alone());
    let store = Mongo::connect(&format!("mongodb://{address}"), "shop").await;
    let refused = store.expect("no store").prepare().await;
    let refused = refused.expect_err("nobody said a word");
    assert_eq!(refused.kind(), ErrorKind::Misuse, "{refused}");
    assert!(refused.to_string().contains("replica set"), "{refused}");
}

/// A router says so in another way.
#[tokio::test]
async fn r30_a_router_has_transactions() {
    let address = server_that(|_| {
        let mut router = alone();
        router.insert("msg", "isdbgrid");
        router
    });
    let store = Mongo::connect(&format!("mongodb://{address}"), "shop").await;
    let failed = store.expect("no store").prepare().await;
    // It can do nothing else.
    let failed = failed.expect_err("there are no collections");
    assert_ne!(failed.kind(), ErrorKind::Misuse, "{failed}");
}

/// A server that ends while a connection logs in. The driver says that the login has failed, and only the cause of that
/// is what the server has said.
#[tokio::test]
async fn r19_a_server_that_ends_during_a_login_is_passing() {
    for (code, cause) in [
        (11_600, Cause::Passing),
        (91, Cause::Passing),
        (18, Cause::Other),
    ] {
        let address = server_that(move |command| match command.contains_key("saslStart") {
            true => doc! { "ok": 0, "code": code, "codeName": "", "errmsg": "no login" },
            false => alone(),
        });
        let uri = format!("mongodb://me:secret@{address}/?authMechanism=SCRAM-SHA-256");
        let store = Mongo::connect(&uri, "shop").await.expect("no store");
        let error = store.client().list_database_names().await.unwrap_err();
        let kind = &*error.kind;
        assert!(
            matches!(kind, ErrorKindOf::Authentication { .. }),
            "{error}"
        );
        assert_eq!(store.cause(&error), cause, "{code}: {error}");
    }
}

/// The server has a code for that, but newer ones can have others. The labels stay.
#[tokio::test]
async fn r19_what_the_server_calls_passing_is_passing() {
    for (label, cause) in [
        ("RetryableError", Cause::Passing),
        ("SystemOverloadedError", Cause::Passing),
        ("RetryableWriteError", Cause::Passing),
        ("NoWritesPerformed", Cause::Other),
    ] {
        let address = server_that(move |command| match command.contains_key("insert") {
            true => {
                doc! { "ok": 0, "code": 462, "codeName": "", "errmsg": "too much", "errorLabels": [label] }
            }
            false => alone(),
        });
        let store = Mongo::connect(&format!("mongodb://{address}"), "shop").await;
        let store = store.expect("no store");
        let rows = store.client().database("shop").collection("rows");
        let error = rows.insert_one(doc! {}).await.unwrap_err();
        assert_eq!(store.cause(&error), cause, "{label}: {error}");
    }
}

/// Many runs renew their leases at the same time, and the answers to some of them take long. The others get through.
#[test]
fn r11_a_lease_is_renewed_while_others_wait_for_their_answers() {
    run(database(), async |db: &MongoDb| {
        let store = db.process().await;
        let (_, slow) = one_part(&store).await;
        let (_, quick) = one_part(&store).await;
        let mut lock = db.begin().await;
        let starts = db.of("batchwright_start");
        let change = starts.update_one(doc! { "_id": slow }, doc! { "$set": { "host": "" } });
        change.session(&mut lock).await.expect("no start");
        let slow = join_all((0..5).map(|_| store.beat(slow, &[])));
        let others = async {
            sleep(SHORT).await;
            let beat = timeout(SOON, store.beat(quick, &[])).await;
            let ended = lock.abort_transaction().await;
            ended.expect("the transaction cannot be ended");
            beat
        };
        let (slow, quick) = join(slow, others).await;
        let quick = quick.expect("it waits for the leases of others");
        quick.expect("no answer");
        for slow in slow {
            slow.expect("no answer");
        }
    });
}

/// There are twice as many parts as connections, and their statements take longer than the engine waits for an answer. A
/// part that has to wait for its turn does not mean that the database is silent. Two connections are left for the engine.
#[test]
fn r15_a_part_waits_for_its_turn_if_all_connections_are_in_use() {
    run(database(), async |db: &MongoDb| {
        let and = if db.address.contains('?') { '&' } else { '?' };
        let few = format!("{}{and}maxPoolSize=4", db.address);
        let store = Mongo::connect(&few, &db.name).await.expect("no store");
        let rows = store.client().database(&db.name);
        let rows = rows.collection::<Document>("rows");
        rows.insert_one(doc! { "_id": 0_i64 })
            .await
            .expect("no row");
        let (now, most) = (AtomicI64::new(0), AtomicI64::new(0));
        let job = Job::new("job", "key").lease(Duration::from_secs(1));
        let job = job.patience(Duration::from_millis(300));
        let job = job.run(&store, async |cx: Cx<MongoTx>| {
            let step = cx.step("load").parts(async || Ok((1..=8).collect()));
            let load = async |part: Part<MongoTx>, row: i64| {
                let write = async |tx: &mut MongoTx, _: &[i64]| {
                    most.fetch_max(now.fetch_add(1, Relaxed) + 1, Relaxed);
                    let slow = doc! { "$where": "sleep(1600) || true" };
                    rows.find_one(slow).session(&mut **tx).await?;
                    now.fetch_sub(1, Relaxed);
                    db.put(tx, row).await
                };
                part.read(records([row])).write(write).await?;
                Ok(())
            };
            step.each(8, load).await?;
            Ok(())
        });
        let report = job.await.expect("a part did not wait for its turn");
        assert_eq!(report.steps[0].counts.written, 8);
        assert_eq!(db.rows().await, (0..=8).collect::<Vec<_>>());
        assert_eq!(most.into_inner(), 2);
    });
}

/// The server refuses every command there that is not in the stable API.
#[test]
fn r12_a_client_with_only_the_stable_api_is_enough() {
    run(database(), async |db: &MongoDb| {
        let mut options = ClientOptions::parse(&db.address).await.expect("no address");
        let api = ServerApi::builder().version(ServerApiVersion::V1);
        options.server_api = Some(api.strict(true).build());
        let client = Client::with_options(options).expect("no client");
        let store = db.store_of(&client);
        store
            .prepare()
            .await
            .expect("the collections cannot be made");
        let job = Job::new("job", "key").run(&store, async |cx: Cx<MongoTx>| {
            let first = async |tx: &mut MongoTx| db.put(tx, 1).await;
            cx.step("first").tx(first).await?;
            let step = cx.step("load").parts(async || Ok(vec![2, 3]));
            let load = async |part: Part<MongoTx>, row: i64| {
                let write = async |tx: &mut MongoTx, _: &[i64]| db.put(tx, row).await;
                part.read(records([row])).write(write).await?;
                Ok(())
            };
            step.each(2, load).await?;
            Ok(())
        });
        let report = job.await.expect("a command is not in the stable API");
        assert_eq!(report.steps[1].counts.written, 2);
        assert_eq!(db.rows().await, [1, 2, 3]);
    });
}

/// The query in the documentation of `batchwright::mongodb`. With `$gt` alone the numbers would be all.
#[test]
fn r27_pages_with_keys_of_several_types_come_to_the_end() {
    run(database(), async |db: &MongoDb| {
        let (from, to) = (db.of("from"), db.of("rows"));
        let ids = |n: i32| -> [Bson; 5] {
            let day = DateTime::from_millis(n.into());
            [
                n.into(),
                (f64::from(n) + 0.5).into(),
                format!("$a{n}").into(),
                ObjectId::new().into(),
                day.into(),
            ]
        };
        let new = (0..4).flat_map(ids).map(|id| doc! { "_id": id });
        from.insert_many(new).await.expect("no rows");
        let store = db.store_of(&db.client);
        let source = pages(
            "_id",
            |last: Option<Bson>| {
                let from = from.clone();
                async move {
                    let after = match last {
                        Some(last) => doc! { "$expr": { "$gt": ["$_id", { "$literal": last }] } },
                        None => doc! {},
                    };
                    let page = from.find(after).sort(doc! { "_id": 1 }).limit(3).await?;
                    Ok(page.try_collect().await?)
                }
            },
            |row: &Document| row["_id"].clone(),
        );
        let start = async |last: usize| {
            let rows = AtomicI64::new(0);
            let job = Job::new("job", "key").run(&store, async |cx: Cx<MongoTx>| {
                let write = async |tx: &mut MongoTx, items: &[Document]| {
                    if rows.fetch_add(items.len() as i64, Relaxed) >= last as i64 {
                        return Err("it dies".into());
                    }
                    to.insert_many(items).session(&mut **tx).await?;
                    Ok(())
                };
                let items = cx.step("copy").read(source.clone()).chunks(2);
                Ok(items.write(write).await?)
            });
            job.await
        };
        // So that it also goes on after a key that was stored.
        for last in [6, 6] {
            start(last).await.expect_err("it goes on after its death");
        }
        let report = start(100).await.expect("not all rows can be copied");
        assert_eq!(report.steps[0].counts.written, 20);
        let copied = to.count_documents(doc! {}).await.expect("no number");
        assert_eq!(copied, 20);
    });
}

/// The statement in the documentation of `MongoTx`. An insert that fails would end the transaction.
#[test]
fn r19_a_row_that_is_there_is_left_out_without_an_error() {
    run(database(), async |db: &MongoDb| {
        let rows = db.of("rows");
        rows.insert_one(doc! { "_id": 2_i64, "is": "old" })
            .await
            .expect("no row");
        let calls = AtomicI64::new(0);
        let store = db.store_of(&db.client);
        let job = Job::new("job", "key").run(&store, async |cx: Cx<MongoTx>| {
            let write = async |tx: &mut MongoTx, items: &[i64]| {
                calls.fetch_add(1, Relaxed);
                for id in items {
                    let new = doc! { "$setOnInsert": { "_id": id, "is": "new" } };
                    let new = rows.update_one(doc! { "_id": id }, new).upsert(true);
                    new.session(&mut **tx).await?;
                }
                Ok(())
            };
            let items = cx.step("load").read(records(1..=3));
            Ok(items.write(write).await?)
        });
        let report = job.await.expect("a row is in the way");
        assert_eq!(report.steps[0].counts.written, 3);
        assert_eq!(calls.into_inner(), 1);
        assert_eq!(db.rows().await, [1, 2, 3]);
        let old = rows.find_one(doc! { "_id": 2_i64, "is": "old" }).await;
        assert!(old.expect("no answer").is_some(), "the row was changed");
    });
}
