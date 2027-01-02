//! The checks of `batchwright_testkit::conformance` on MongoDB, and what an error of it means.
//!
//! `BATCHWRIGHT_MONGODB` is the address of a replica set in which the tests make databases of their
//! own. The server keeps the files of a removed database for some minutes, about 2,000 for one run of
//! all tests. So leave pauses if you run them many times, or its memory runs out.

#[path = "run-0.1.0/mod.rs"]
mod half;

use batchwright::mongodb::{Mongo, MongoTx};
use batchwright::store::{
    Cause, Claim, CommitError, Counts, Done, Ending, Fut, Inside, Reject, RunQuery, RunState, Save,
    Settled, StepId, Store, TAKEN_OUT, Take, Work, causes,
};
use batchwright::{BoxError, Cx, ErrorKind, Job, Part, Result, Times, pages};
use batchwright_testkit::conformance;
use batchwright_testkit::conformance::{
    Database, End, Line, Remote, assert_causes, new_name, run, server, undone,
};
use batchwright_testkit::random::{self, Setting};
use batchwright_testkit::records::records;
use futures_util::TryStreamExt;
use futures_util::future::{join, join_all};
use mongodb::bson::oid::ObjectId;
use mongodb::bson::{Bson, DateTime, Document, bson, doc};
use mongodb::error::{CommandError, Error, ErrorKind as ErrorKindOf, WriteFailure};
use mongodb::event::EventHandler;
use mongodb::event::command::CommandEvent;
use mongodb::options::{
    Acknowledgment, ClientOptions, Hint, ServerAddress, ServerApi, ServerApiVersion,
    ServerMonitoringMode, UpdateModifications, WriteConcern,
};
use mongodb::{Client, ClientSession, Collection, IndexModel};
use serde::Serialize;
use serde_json::{Value, json};
use std::any::Any;
use std::collections::BTreeMap;
use std::fmt::Debug;
use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::pin::pin;
use std::sync::atomic::{AtomicI64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, SystemTime};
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

/// The words of a call that writes to one of our collections.
macro_rules! on {
    ($call:literal, run) => {
        concat!($call, "\0\u{10}\0\0\0batchwright_run")
    };
    ($call:literal, part) => {
        concat!($call, "\0\u{11}\0\0\0batchwright_part")
    };
    ($call:literal, lease) => {
        concat!($call, "\0\u{12}\0\0\0batchwright_lease")
    };
    ($call:literal, start) => {
        concat!($call, "\0\u{12}\0\0\0batchwright_start")
    };
    ($call:literal, step) => {
        concat!($call, "\0\u{11}\0\0\0batchwright_step")
    };
}

/// The word of the call with which `again` makes the next round of a run.
const NEW_ROUND: &str = "$replaceWith";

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

    /// The same database, over a line to a primary that can keep something back.
    async fn over_primary(&self) -> (MongoDb, Primary) {
        let options = ClientOptions::parse(&self.address).await;
        let server = options.expect("no address").hosts[0].to_string();
        let listener = TcpListener::bind("127.0.0.1:0").expect("no free port");
        let port = listener.local_addr().expect("no address").port();
        let keeps = Arc::new(Mutex::new(Keeps::Nothing));
        let primary = Primary {
            keeps: Arc::clone(&keeps),
            older: older(&self.name),
        };
        let (name, older) = (self.name.clone(), primary.older.clone());
        let hides = move |request: &mut [u8]| {
            let at = |what: &[u8]| request.windows(what.len()).position(|some| some == what);
            let hides = match *keeps.lock().unwrap() {
                Keeps::Nothing => false,
                Keeps::Unknown => at(b"afterClusterTime").is_none(),
                Keeps::Unsure => true,
            };
            let is_kept = hides && at(b"level\0\x09\0\0\0majority").is_some();
            if let Some(at) = at(name.as_bytes()).filter(|_| is_kept) {
                request[at..at + name.len()].copy_from_slice(older.as_bytes());
            }
        };
        thread::spawn(move || {
            for client in listener.incoming().flatten() {
                let server = TcpStream::connect(&server).expect("no server");
                let both = |one: &TcpStream| one.try_clone().expect("no second end");
                let (requests, answers) = (both(&client), both(&server));
                let hides = hides.clone();
                thread::spawn(move || pass_on(requests, server, hides));
                thread::spawn(move || pass_on(answers, client, |_| {}));
            }
        });
        let address = format!("mongodb://127.0.0.1:{port}/?directConnection=true");
        let client = Client::with_uri_str(&address).await.expect("no server");
        let name = self.name.clone();
        let over = MongoDb {
            address,
            name,
            client,
        };
        (over, primary)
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

    /// The rows of one of our collections, as `docs/tables.md` has them.
    async fn rows_like(&self, name: &str, like: Document) -> Vec<Value> {
        let rows = self.of(&format!("batchwright_{name}")).find(like).await;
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

/// What a primary keeps back from whoever asks for what is sure. They get the state from before.
#[derive(Debug, Clone, Copy)]
enum Keeps {
    Nothing,
    /// It has just taken over. All that was acknowledged is there, but it does not know yet that this is sure. Whoever says how new
    /// the answer has to be would wait, and gets it here at once.
    Unknown,
    /// Most members do not have it yet, and a failover can take it back.
    Unsure,
}

/// The primary at the other end of such a line.
struct Primary {
    keeps: Arc<Mutex<Keeps>>,
    /// The database with the state from before. Its name is as long as the other one.
    older: String,
}

impl Primary {
    /// What comes after this is kept back.
    async fn keeps(&self, db: &MongoDb, what: Keeps) {
        let older = db.client.database(&self.older);
        older.drop().await.expect("the last one is still there");
        let names = db.client.database(&db.name).list_collection_names().await;
        for name in names.expect("no collections") {
            let rows = db.of(&name).find(doc! {}).await.expect("no rows");
            let rows: Vec<_> = rows.try_collect().await.expect("no rows");
            if !rows.is_empty() {
                let copied = older.collection(&name).insert_many(rows).await;
                copied.expect("no older state");
            }
        }
        *self.keeps.lock().unwrap() = what;
    }

    /// It tells everything, after a while.
    async fn tells(&self) {
        sleep(SHORT).await;
        *self.keeps.lock().unwrap() = Keeps::Nothing;
    }
}

fn older(name: &str) -> String {
    format!("o{}", &name[1..])
}

/// Passes on what comes, with this done to it.
fn pass_on(mut from: TcpStream, mut to: TcpStream, changes: impl Fn(&mut [u8])) {
    let _ = (from.set_nodelay(true), to.set_nodelay(true));
    let mut bytes = vec![0; 1 << 16];
    while let Ok(n @ 1..) = from.read(&mut bytes) {
        changes(&mut bytes[..n]);
        if to.write_all(&bytes[..n]).is_err() {
            break;
        }
    }
    let _ = (from.shutdown(Shutdown::Both), to.shutdown(Shutdown::Both));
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

    async fn rows_between(&self, first: i64, last: i64) -> Vec<i64> {
        let rows = doc! { "_id": { "$gte": first, "$lt": last } };
        let rows = self.of("rows").find(rows).sort(doc! { "_id": 1 }).await;
        let rows: Vec<_> = rows.expect("no rows").try_collect().await.expect("no rows");
        let rows = rows.iter().map(|row| row.get_i64("_id"));
        rows.collect::<Result<_, _>>().expect("no number")
    }

    async fn table(&self, name: &str) -> Vec<Value> {
        self.rows_like(name, doc! {}).await
    }

    async fn table_of(&self, name: &str, run: i64) -> Vec<Value> {
        let number = if name == "run" { "_id" } else { "run" };
        self.rows_like(name, doc! { number: run }).await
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

    async fn set_additions(&self, additions: i32) {
        let set = doc! { "$set": { "additions": additions } };
        let version = self.of("batchwright_version");
        let set = version.update_one(doc! {}, set).await;
        assert_eq!(set.expect("no version").matched_count, 1);
    }

    /// An index for the new collection is all that `prepare` makes beside the number.
    async fn make_older(&self) {
        let process = self.process().await;
        self.set_version(None).await;
        process
            .prepare()
            .await
            .expect("the collections cannot be made");
        let version = self.of("batchwright_version");
        let older = doc! { "$unset": { "additions": "" } };
        let older = version.update_one(doc! {}, older).await;
        assert_eq!(older.expect("no version").modified_count, 1);
        let dropped = self.of("batchwright_work").drop().await;
        dropped.expect("the collection cannot be removed");
    }

    async fn set_state(&self, run: i64, state: &'static str) {
        let set = doc! { "$set": { "state": state } };
        let runs = self.of("batchwright_run");
        let set = runs.update_one(doc! { "_id": run }, set).await;
        assert_eq!(set.expect("no run").matched_count, 1);
    }

    async fn forget_totals(&self, run: i64) {
        let forget = doc! { "$unset": { "read": "", "written": "", "rejected": "", "in_doubt": "", "left_out": "" } };
        let runs = self.of("batchwright_run");
        let forget = runs.update_one(doc! { "_id": run }, forget).await;
        assert_eq!(forget.expect("no run").matched_count, 1);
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
        for name in [&self.name, &older(&self.name)] {
            let dropped = self.client.database(name).drop().await;
            dropped.expect("the database cannot be removed");
        }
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

/// A few random jobs that are always the same ones. See `batchwright_testkit::random` for how to run more of them.
#[tokio::test]
async fn r16_random_jobs_write_every_item_once() {
    let database = async |_| database().await;
    random::write::write(random::seeds(12), &Setting::in_real_time(), database).await;
}

/// The same for jobs that send, with a receiver that remembers what it got.
#[tokio::test]
async fn r22_random_jobs_send_every_item_as_they_say() {
    let database = async |_| database().await;
    random::send::send(random::seeds(12), &Setting::in_real_time(), database).await;
}

/// The same for both, with several processes for each, of which some vanish.
#[test]
fn r11_random_jobs_are_done_by_several_processes() {
    random::many::many(random::seeds(8), 8, database);
}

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
        let half = vec![doc! { "$set": { "first": { "$substrBytes": ["über", 1, "$_id"] } } }];
        let half = rows.update_one(doc! { "_id": 2 }, half);
        let errors = vec![
            (
                "a text that is cut in the middle of a letter",
                half.await.unwrap_err(),
            ),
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

        one.open("job", "key", &Value::Null, 1, LONG, false)
            .await
            .expect("no run");
        one.prepare().await.expect("the collections are there");
        assert_eq!(
            db.table("run").await.len(),
            1,
            "`prepare` has removed a run"
        );

        // A newer program does without one of the indexes. It has added something, or the collections have another version.
        let leases = db.of("batchwright_lease");
        leases.drop_index("owner_1").await.expect("no index");
        db.set_additions(99).await;
        one.prepare().await.expect("nothing is missing");
        db.set_version(Some(3)).await;
        let newer = one.prepare().await.expect_err("collections that are newer");
        assert_eq!(newer.kind(), ErrorKind::Tables, "{newer}");
        let left = leases.list_index_names().await.expect("no indexes");
        assert!(!left.contains(&"owner_1".into()), "{left:?}");
    });
}

/// A newer version adds something while `prepare` of this one stands still. What it has written down about that stays.
#[test]
fn r6_prepare_takes_nothing_back_from_a_newer_version() {
    run(database(), async |db: &MongoDb| {
        db.make_older().await;
        let (client, line) = db.line("update").await;
        let store = db.store_of(&client);
        line.hold();
        let newer = async {
            line.holds().await;
            db.set_additions(99).await;
            line.go();
        };
        let (prepared, ()) = join(store.prepare(), newer).await;
        prepared.expect("there is more than it needs");
        assert_eq!(db.table("version").await[0]["additions"], 99);
    });
}

/// 0.1.0 deletes a run with all that it knows of it, and that is not the history of its starts. `delete` finds these rows, and so does
/// `prepare`. But every process calls that one before its first start, so it only looks once a day.
#[test]
fn r33_what_0_1_0_leaves_of_a_deleted_run_goes_away() {
    run(database(), async |db: &MongoDb| {
        let store = db.process().await;
        let begin = async |key: &str| {
            let start = number();
            let opened = store.open("job", key, &Value::Null, start, LONG, false);
            let run = opened.await.expect("no run").run;
            let work = Work {
                step: "step".into(),
                began: SHORT,
                ended: None,
                ending: None,
                failure: None,
                parts: 1,
                counts: Counts::default(),
                times: Times::default(),
            };
            let noted = store.note(run, start, &[work]).await;
            noted.expect("the start is at work");
            run
        };
        let leave_behind = async |run: i64| {
            let rows = [("start", doc! { "run": run }), ("run", doc! { "_id": run })];
            for (name, its) in rows {
                let rows = db.of(&format!("batchwright_{name}"));
                let gone = rows.delete_many(its).await.expect("no answer");
                assert_eq!(gone.deleted_count, 1);
            }
        };
        let works = async || {
            let works = db.table("work").await;
            let runs = works.iter().map(|work| work["run"].as_i64());
            runs.map(|run| run.expect("no number")).collect::<Vec<_>>()
        };
        let stays = begin("stays").await;
        leave_behind(begin("first").await).await;
        store.prepare().await.expect("nothing is missing");
        assert_eq!(works().await.len(), 2, "somebody has looked today");
        let yesterday = DateTime::from_millis(DateTime::now().timestamp_millis() - 25 * 3_600_000);
        let version = db.of("batchwright_version");
        let yesterday = doc! { "$set": { "swept_at": yesterday } };
        let set = version.update_one(doc! {}, yesterday).await;
        assert_eq!(set.expect("no version").modified_count, 1);
        store.prepare().await.expect("nothing is missing");
        assert_eq!(works().await, [stays]);

        leave_behind(begin("second").await).await;
        let deleted = store.delete(LONG).await.expect("no answer");
        assert_eq!((deleted, works().await), (0, vec![stays]));
    });
}

/// All times in here but the one that stands for none.
fn times_in(value: &Bson, times: &mut Vec<DateTime>) {
    match value {
        Bson::DateTime(time) if time.timestamp_millis() != 0 => times.push(*time),
        Bson::Array(all) => all.iter().for_each(|value| times_in(value, times)),
        Bson::Document(all) => all.iter().for_each(|(_, value)| times_in(value, times)),
        _ => {}
    }
}

/// The clock of a program can be wrong by hours, and then a run would end before it has begun. So every time that is written is one of the
/// server: no call has one in it that it wants to have written, unless the server has said it before. Only a split comes with that of its
/// program, because all of it can be too large for anything else. It gets another one as soon as the parts are made.
#[test]
fn r33_every_time_is_one_of_the_server() {
    run(database(), async |db: &MongoDb| {
        let written = Arc::<Mutex<Vec<(String, Vec<DateTime>)>>>::default();
        let mut options = ClientOptions::parse(&db.address).await.expect("no address");
        let (heard, said) = (Arc::clone(&written), Mutex::new(vec![]));
        options.command_event_handler = Some(EventHandler::callback(move |event| {
            let mut said = said.lock().expect("no panic");
            let call = match event {
                CommandEvent::Started(call) => call,
                CommandEvent::Succeeded(answer) => {
                    return times_in(&answer.reply.into(), &mut said);
                }
                _ => return,
            };
            let mut times = vec![];
            for name in ["documents", "update", "u"] {
                let here = call.command.get(name);
                let each = call.command.get_array("updates").into_iter().flatten();
                let each = each.filter_map(|update| update.as_document()?.get(name));
                here.into_iter()
                    .chain(each)
                    .for_each(|new| times_in(new, &mut times));
            }
            times.retain(|time| !said.contains(time));
            let into = call.command.get_str(&call.command_name).unwrap_or_default();
            let call = format!("{} {into}", call.command_name);
            heard.lock().expect("no panic").push((call, times));
        }));
        let store = db.store_of(&Client::with_options(options).expect("no client"));
        store.prepare().await.expect("nothing is in the way");

        // A process has died before the parts of its step were made, and its clock was wrong by years.
        let (at, start) = one_part(&store).await;
        let late = StepId {
            step: "late".into(),
            ..at.clone()
        };
        let split = doc! {
            "_id": format!("{}/late", at.run), "run": at.run, "step": "late", "parts": 1, "inputs": ["null"], "ready": false,
            "start": start, "created_at": DateTime::from_millis(1),
        };
        let stored = db.of("batchwright_step").insert_one(split).await;
        stored.expect("no step");
        let mut claim = own(&store, &late, start, LONG).await;
        // One item is set aside, and another one is in doubt when the step ends without a result.
        let aside = Save {
            seq: 1,
            sending: Some(json!({ "maybe": [2] })),
            rejects: vec![Reject {
                position: json!(1),
                kind: "work",
                reason: "it is broken".into(),
                item: None,
            }],
            ..Save::default()
        };
        let tx = store.begin(&claim).await.expect("no transaction");
        store
            .commit(tx, &claim, &aside)
            .await
            .expect("it is the owner");
        claim.seq = 1;
        store
            .fail(&late, start, "it is broken", &[])
            .await
            .expect("it is open");
        let prices = StepId {
            step: "prices".into(),
            ..at.clone()
        };
        store
            .fail(&prices, start, "there is no file", &[])
            .await
            .expect("it is open");
        let mut claim = own(&store, &at, start, LONG).await;
        let saved = save_and(db, &store, &mut claim, number(), true).await;
        saved.expect("it is the owner");
        store.beat(start, LONG, &[]).await.expect("no answer");
        let work = Work {
            step: "step".into(),
            began: SOON,
            ended: Some(Duration::ZERO),
            ending: Some("completed"),
            failure: None,
            parts: 1,
            counts: Counts::default(),
            times: Times::default(),
        };
        store.note(at.run, start, &[work]).await.expect("no answer");
        let end = Ending::Completed(Value::Null);
        let ended = store.finish(at.run, start, &end, &[]).await;
        assert_eq!(undone(ended.expect("all is done")), [""; 0]);
        store.again("job", "key").await.expect("it is completed");
        store.stop("job", "key").await.expect("it is open");
        store.unblock("job", "key").await.expect("it is open");
        store.abandon("job", "key").await.expect("it is open");

        let calls = written.lock().expect("no panic").clone();
        let with_times = calls.iter().filter(|(_, times)| !times.is_empty());
        let with_times: Vec<_> = with_times.map(|(call, _)| &**call).collect();
        assert_eq!(with_times, ["insert batchwright_step"], "the split");
        for call in [
            "update batchwright_run",
            "insert batchwright_reject",
            "insert batchwright_lease",
        ] {
            assert!(
                calls.iter().any(|(its, _)| its == call),
                "{call} is heard: {calls:?}"
            );
        }
        let now = store.now().await.expect("no answer");
        let hour = Duration::from_secs(60 * 60);
        let is_now = |time: SystemTime| time > now - hour && time <= now;
        let runs = store.runs(&RunQuery::new()).await.expect("no answer");
        let [anew, first] = &runs[..] else {
            panic!("there are two rounds: {runs:?}");
        };
        let ends = [anew, first].map(|run| (run.created_at, run.ended_at.expect("it has ended")));
        assert!(ends.iter().all(|(began, ended)| began <= ended), "{ends:?}");
        let steps = store.steps(at.run).await.expect("no answer");
        let names: Vec<_> = steps.iter().map(|step| &*step.step).collect();
        assert_eq!(
            names,
            ["step", "late", "prices"],
            "in the order in which they began"
        );
        let rejects = store.rejects(at.run, 0, 9).await.expect("no answer");
        let kinds: Vec<_> = rejects.iter().map(|reject| &*reject.kind).collect();
        assert_eq!(kinds, ["work", "doubt"]);
        let all = ends.iter().flat_map(|(began, ended)| [*began, *ended]);
        let all = all.chain(steps.iter().map(|step| step.created_at));
        let mut all = all.chain(rejects.iter().map(|reject| reject.created_at));
        assert!(all.all(is_now), "{ends:?} {steps:?} {rejects:?}");
    });
}

/// A program of version 1 has begun a run, which goes on after `prepare`. Its start said nothing about how long it is alive. While it is
/// heard of, it is in the way of one that wants to be alone, and half a minute after that it is in nobody's.
#[test]
fn r6_older_collections_are_brought_up_to_date() {
    run(database(), async |db: &MongoDb| {
        let store = db.process().await;
        let (at, start) = parts(&store, 2).await;
        let mut claim = own(&store, &at, start, Duration::from_millis(1)).await;
        save(db, &store, &mut claim, 1)
            .await
            .expect("the owner can save");
        let old = doc! { "$unset": { "until": "" } };
        let changed = db.of("batchwright_start").update_many(doc! {}, old).await;
        assert_eq!(changed.expect("no start").modified_count, 1);
        db.set_version(Some(1)).await;

        let open = async |alone| {
            let next = number();
            let opened = store
                .open("job", "key", &Value::Null, next, LONG, alone)
                .await;
            opened.map(|opened| (opened, next))
        };
        let refused = open(false).await.expect_err("they are older").to_string();
        assert!(
            refused.contains("`Mongo::prepare` brings them up to date"),
            "{refused}"
        );
        store
            .prepare()
            .await
            .expect("they can be brought up to date");
        store.prepare().await.expect("they are");
        let (opened, _) = open(true).await.expect("they are up to date");
        let left = opened.other.expect("nobody sees the older one").left;
        assert!(
            left > LONG / 3 && left <= Duration::from_secs(30),
            "{left:?}"
        );
        let runs = store.runs(&RunQuery::new()).await.expect("no runs");
        assert!(
            runs[0]
                .last_start
                .as_ref()
                .is_some_and(|start| start.is_alive)
        );
        assert_eq!(store.stop("job", "key").await.expect("no answer"), 1);
        let long_ago = DateTime::from_millis(DateTime::now().timestamp_millis() - 31_000);
        let silent = doc! { "$set": { "seen_at": long_ago } };
        let changed = db
            .of("batchwright_start")
            .update_many(doc! {}, silent)
            .await;
        assert_eq!(changed.expect("no start").modified_count, 1);
        let (opened, next) = open(true).await.expect("no answer");
        assert_eq!((opened.run, opened.other), (at.run, None));
        let taken = store.take(&at, next, number(), LONG, &[1], &[]).await;
        let Take::Part(taken) = taken.expect("no answer") else {
            panic!("the first part is free");
        };
        assert_eq!((taken.part, taken.seq), (0, 1));
    });
}

/// A process with 0.1.0 was killed in the middle of two files, with items on their way out. All that it has left is in the file, and
/// the run is carried on as if the same program had begun it.
#[test]
fn r6_a_run_that_0_1_0_has_begun_is_carried_on() {
    run(database(), async |db: &MongoDb| {
        db.set_version(None).await;
        let all = include_str!("run-0.1.0/mongodb.json");
        // The JSON says of each number and each time what type it has.
        let all: BTreeMap<String, Vec<Document>> = serde_json::from_str(all).expect("no rows");
        for (name, rows) in all {
            let written = db.of(&name).insert_many(rows).await;
            written.expect("the rows cannot be written");
        }
        let store = db.process().await;
        let prepared = store.prepare().await;
        prepared.expect("the collections cannot be changed");
        half::is_carried_on(db, "half-mongodb").await;
    });
}

/// The driver makes this of an id, and a run of 0.1.0 that reads pages by it goes on after such a text. Its features change the type, and
/// must not change the letters.
#[test]
fn r27_an_id_as_a_key_has_the_form_of_0_1_0() {
    let form = r#"{"$oid":"6a0fb3cf0000000000000003"}"#;
    assert!(include_str!("run-0.1.0/postgres.sql").contains(form));
    let id = ObjectId::parse_str("6a0fb3cf0000000000000003").expect("it has 24 digits");
    assert_eq!(json!(id).to_string(), form);
    let back: ObjectId = serde_json::from_str(form).expect("it cannot be read");
    assert_eq!(back, id);
}

/// A process that wants to be alone has written itself into the run and died before it was among the starts. It is in the way for
/// one lease, as if it had come that far.
#[test]
fn r2_a_start_that_died_while_it_began_is_in_the_way_for_one_lease() {
    run(database(), async |db: &MongoDb| {
        let store = db.process().await;
        let (at, start) = one_part(&store).await;
        let ended = Ending::Stopped(None);
        let ended = store.finish(at.run, start, &ended, &[]).await;
        ended.expect("the start is known");
        let now = DateTime::now().timestamp_millis();
        let until = DateTime::from_millis(now + 500);
        let claim = doc! { "start": -1_i64, "host": "a", "seen_at": DateTime::from_millis(now), "until": until };
        let claimed = db.of("batchwright_run");
        let claimed = claimed
            .update_one(doc! {}, doc! { "$set": { "alone": claim } })
            .await;
        assert_eq!(claimed.expect("no run").matched_count, 1);
        let open = async || {
            let opened = store
                .open("job", "key", &Value::Null, number(), LONG, true)
                .await;
            opened.expect("no answer").other
        };
        let other = open().await.expect("it may be alive");
        assert_eq!((&*other.host, other.heard), ("a", now));
        assert!(other.left <= Duration::from_millis(500), "{other:?}");
        sleep(Duration::from_millis(550)).await;
        assert_eq!(open().await, None);
    });
}

/// So many pairs of processes, each with a line on which nothing is held by its words. They are used again and again, because each needs
/// several connections.
async fn pairs_of_lines(db: &MongoDb, count: usize) -> Vec<([Mongo; 2], [Line; 2])> {
    let pairs = (0..count).map(async |_| {
        let (one, one_line) = db.line("no such word").await;
        let (two, two_line) = db.line("no such word").await;
        let stores = [db.store_of(&one), db.store_of(&two)];
        // So that only the calls are counted.
        for store in &stores {
            let admin = store.client().database("admin");
            let answer = admin.run_command(doc! { "ping": 1 }).await;
            answer.expect("no answer");
        }
        (stores, [one_line, two_line])
    });
    join_all(pairs).await
}

/// Two versions of a program begin a step at the same moment. Each knows the name that the other one has for it, or both know the same
/// older names. The first one stands still at some request, and then the second one. The first one goes on, and after that the second
/// one. Or the second one does not stand still, and has the step before the first one goes on. Or two have died before that, right
/// after each had written its step. When both come again, the step is there under a single name, and both know it.
#[test]
fn r8_two_versions_that_stand_still_begin_a_step_once() {
    run(database(), async |db: &MongoDb| {
        let near = db.process().await;
        let lines = pairs_of_lines(db, 16).await;
        // Each one splits it in another way.
        let inputs = |name: &str| [json!(name), json!(name)];
        // Whether each of them has so many requests.
        let both = async |versions: [(&str, &[&str]); 2], before, first: usize, second: usize| {
            let key = format!("{versions:?}, {before}, {first}, {second}");
            let ([one, two], [one_line, two_line]) = &lines[second % lines.len()];
            let starts = [number(), number()];
            let mut run = 0;
            for start in starts {
                let opened = near.open("job", &key, &Value::Null, start, LONG, false);
                run = opened.await.expect("no run").run;
            }
            if before {
                let steps = [("a", "b"), ("b", "a")].map(|(name, formerly)| {
                    let mut step = undecided(run, starts[0], name, formerly);
                    let inputs = inputs(name).map(|input| input.to_string());
                    step.extend(doc! { "parts": 2, "inputs": inputs.to_vec() });
                    step
                });
                let rows = db.of("batchwright_step");
                rows.insert_many(steps).await.expect("no answer");
            }
            let split = async |store: &Mongo, which: usize| {
                let (name, formerly) = versions[which];
                let at = StepId {
                    run,
                    step: name.into(),
                };
                let formerly: Vec<_> = formerly.iter().map(|&name| name.to_owned()).collect();
                let inputs = inputs(name);
                let split = store.split(&at, starts[which], &inputs, None, &[], &formerly);
                split.await.expect("no answer");
                at
            };

            one_line.end_after(first, End::Frozen);
            let mut one = pin!(split(one, 0));
            tokio::select! {
                _ = &mut one => return (false, false),
                () = one_line.frozen() => {}
            }
            // The first one of them does not stand still, and begins the step.
            let (begins, requests) = (second == 0, second.wrapping_sub(1));
            two_line.end_after(requests, End::Frozen);
            let two = async {
                let at = split(two, 1).await;
                if begins {
                    let owner = number();
                    let taken = near.take(&at, starts[1], owner, LONG, &[], &[]).await;
                    taken.expect("no answer");
                    near.release(owner).await.expect("no answer");
                }
            };
            let mut two = pin!(two);
            let is_late = tokio::select! {
                _ = &mut two => false,
                () = two_line.frozen() => true,
            };
            one_line.thaw();
            one.await;
            two_line.thaw();
            if is_late {
                two.await;
            }
            let mut its = vec![];
            for which in [0, 1] {
                let begins = async {
                    loop {
                        let at = split(&near, which).await;
                        let owner = number();
                        let taken = near.take(&at, starts[which], owner, LONG, &[], &[]).await;
                        match taken.expect("no answer") {
                            Take::Part(_) => {
                                near.release(owner).await.expect("no answer");
                                break at.step.to_string();
                            }
                            Take::Done(Done {
                                renamed_to: Some(its),
                                ..
                            }) => break its,
                            _ => sleep(SHORT / 20).await,
                        }
                    }
                };
                let begins = timeout(SOON, begins).await;
                its.push(begins.unwrap_or_else(|_| panic!("{key}: nobody can begin it")));
            }
            assert_eq!(its[0], its[1], "{key}");
            // Whoever works on it does that with the split that was made for this name.
            let at = StepId {
                run,
                step: its[0].as_str().into(),
            };
            let split = inputs(&its[0]);
            for _ in &split {
                let input = own(&near, &at, starts[0], LONG).await.input;
                assert_eq!(input, split[0], "{key}");
            }
            (true, is_late || begins)
        };
        let exchanged: [(&str, &[&str]); 2] = [("a", &["b"]), ("b", &["a"])];
        let same: [(&str, &[&str]); 2] = [("a", &["x", "y"]), ("b", &["y", "x"])];
        let third: [(&str, &[&str]); 2] = [("b", &["a"]), ("c", &["a"])];
        let all = [
            (exchanged, false),
            (exchanged, true),
            (same, false),
            (third, true),
        ];
        for (versions, before) in all {
            for versions in [versions, [versions[1], versions[0]]] {
                let both = async |first, second| both(versions, before, first, second).await;
                each_twice(lines.len(), both).await;
            }
        }
    });
}

/// The row of a step that has older names, as it is before they are taken. Its process has died right after that, or stands still.
fn undecided(run: i64, start: i64, step: &str, formerly: &str) -> Document {
    doc! {
        "_id": format!("{run}/{step}"), "run": run, "step": step, "parts": 1, "inputs": ["null"], "ready": false,
        "formerly": [formerly], "start": start, "created_at": DateTime::now(),
    }
}

/// The same after it has become another name for this one.
fn renamed(run: i64, start: i64, step: &str, to: &str) -> Document {
    doc! {
        "_id": format!("{run}/{step}"), "run": run, "step": step, "parts": 0, "ready": true, "start": start,
        "created_at": DateTime::now(), "renamed_to": to,
    }
}

/// A start of a run of its own, for what happens to the names of its steps.
struct Named {
    near: Mongo,
    run: i64,
    start: i64,
}

impl Named {
    async fn new(db: &MongoDb, key: &str) -> Self {
        let (near, start) = (db.process().await, number());
        let opened = near.open("job", key, &Value::Null, start, LONG, false);
        let run = opened.await.expect("no run").run;
        Named { near, run, start }
    }

    fn at(&self, step: &str) -> StepId {
        StepId {
            run: self.run,
            step: step.into(),
        }
    }

    async fn split(&self, store: &Mongo, step: &str, formerly: &[&str]) {
        let formerly: Vec<_> = formerly.iter().map(|&name| name.to_owned()).collect();
        let (at, null) = (self.at(step), [Value::Null]);
        let split = store.split(&at, self.start, &null, None, &[], &formerly);
        assert_eq!(split.await.expect("no answer"), [""; 0]);
    }

    async fn take(&self, store: &Mongo, step: &str) -> Take {
        let at = self.at(step);
        let taken = store.take(&at, self.start, number(), LONG, &[], &[]).await;
        taken.expect("no answer")
    }

    /// What the step is called, and why it has failed, for whoever comes to it under this name and finds that it is over.
    async fn ends(&self, step: &str) -> (Option<String>, Option<String>) {
        let ends = async {
            loop {
                match self.take(&self.near, step).await {
                    Take::Wait => sleep(SHORT / 20).await,
                    Take::Done(done) => break (done.renamed_to, done.failure),
                    other => panic!("somebody can work on it: {other:?}"),
                }
            }
        };
        timeout(SOON, ends).await.expect("no end")
    }

    async fn its_name(&self, step: &str) -> Option<String> {
        self.ends(step).await.0
    }
}

/// Two versions of a program begin a step at the same moment, and both know the same older name, which the second one has taken. The first
/// one has decided that the step of the second one becomes another name for its own, and is slow with that. If that one has its parts by now,
/// or is about to make them, the late decision does not count. If it was not settled yet that it stays a step, it does not any more.
#[test]
fn r8_a_step_that_was_begun_does_not_become_another_name() {
    run(database(), async |db: &MongoDb| {
        for is_late in [true, false] {
            let its = Named::new(db, &format!("{is_late}")).await;
            let steps = db.of("batchwright_step");
            let rows = [
                undecided(its.run, its.start, "b", "x"),
                renamed(its.run, its.start, "x", "b"),
            ];
            steps.insert_many(rows).await.expect("no step");

            let (client, decides) = db.line(on!("update", step)).await;
            let late = db.store_of(&client);
            decides.hold();
            let mut split = pin!(its.split(&late, "a", &["x"]));
            tokio::select! {
                () = &mut split => panic!("the other one has the older name"),
                () = decides.holds() => {}
            }
            let (client, settles) = match is_late {
                true => db.line(on!("insert", part)).await,
                false => db.line(on!("update", step)).await,
            };
            let second = db.store_of(&client);
            settles.hold();
            let mut begins = pin!(its.take(&second, "b"));
            tokio::select! {
                _ = &mut begins => panic!("it has to settle that, and to make the parts"),
                () = settles.holds() => {}
            }
            decides.go();
            split.await;
            settles.go();
            let begun = begins.await;

            // Somebody has the only part, and nobody gets one under the other name.
            let (step, other) = if is_late { ("b", "a") } else { ("a", "b") };
            if is_late {
                assert!(matches!(begun, Take::Part(_)), "{begun:?}");
            } else {
                assert_eq!(begun, Take::Wait);
                own(&its.near, &its.at("a"), its.start, LONG).await;
            }
            assert_eq!(its.take(&its.near, step).await, Take::Wait);
            assert_eq!(its.its_name(other).await.as_deref(), Some(step));
            assert_eq!(its.its_name("x").await.as_deref(), Some(step));
            let parts = db.of("batchwright_part");
            let parts = parts.count_documents(doc! { "run": its.run }).await;
            assert_eq!(parts.expect("no answer"), 1, "is late: {is_late}");
        }
    });
}

/// Two versions of a program have died right after each had written its step, and each knows the name that the other one has for it. Whoever
/// comes next, and under whichever name: the first one of them is the step, and the other one is another name for it.
#[test]
fn r8_of_two_steps_that_are_not_settled_the_first_one_stays() {
    run(database(), async |db: &MongoDb| {
        for name in ["a", "b"] {
            let its = Named::new(db, name).await;
            let steps = db.of("batchwright_step");
            let rows = [("a", "b"), ("b", "a")];
            let rows = rows.map(|(step, formerly)| undecided(its.run, its.start, step, formerly));
            steps.insert_many(rows).await.expect("no step");
            if name == "b" {
                assert_eq!(its.take(&its.near, "b").await, Take::Wait);
            }
            own(&its.near, &its.at("a"), its.start, LONG).await;
            assert_eq!(its.its_name("b").await.as_deref(), Some("a"));
        }
    });
}

/// A process has made its step into another name for one that could still become another name itself, and both have died. Nobody hears
/// of that step before it has all of its names: neither whoever asks for the other name, nor whoever asks what there is to do.
#[test]
fn r8_nobody_hears_of_a_step_that_is_not_settled() {
    run(database(), async |db: &MongoDb| {
        for asks_for_all in [false, true] {
            let its = Named::new(db, &format!("{asks_for_all}")).await;
            let steps = db.of("batchwright_step");
            let rows = [
                renamed(its.run, its.start, "b", "a"),
                undecided(its.run, its.start, "a", "c"),
            ];
            steps.insert_many(rows).await.expect("no step");
            if asks_for_all {
                let open = its.near.unfinished(its.run, "", &[]).await;
                let open = open.expect("no answer");
                let open: Vec<_> = open.iter().map(|step| &*step.step).collect();
                assert_eq!(open, ["a"]);
            } else {
                let done = its.near.done(&its.at("b")).await.expect("no answer");
                let name = done.and_then(|done| done.renamed_to);
                assert_eq!(name.as_deref(), Some("a"));
            }
            let row = steps.find_one(doc! { "run": its.run, "step": "a" }).await;
            let row = row.expect("no answer").expect("it is there");
            assert!(!row.contains_key("formerly"), "{row}");
            assert_eq!(its.its_name("c").await.as_deref(), Some("a"));
            own(&its.near, &its.at("a"), its.start, LONG).await;
        }
    });
}

/// Another version of the program does not have the step, and its start wants to complete the run. Meanwhile, or before that, two versions
/// have split the step under two names, and their processes have died. Then there is something left to do, whatever it is called.
#[test]
fn r4_a_step_under_two_names_is_not_done() {
    run(database(), async |db: &MongoDb| {
        for meanwhile in [false, true] {
            let its = Named::new(db, &format!("{meanwhile}")).await;
            let steps = db.of("batchwright_step");
            let first = undecided(its.run, its.start, "a", "b");
            let splits = async || {
                steps.insert_one(&first).await.expect("no step");
                its.split(&its.near, "b", &["a"]).await;
            };
            let (client, line) = db.line(on!("update", run)).await;
            let other = db.store_of(&client);
            if !meanwhile {
                splits().await;
            }
            line.hold();
            let completed = Ending::Completed(Value::Null);
            let completes = other.finish(its.run, its.start, &completed, &[]);
            let completes = async {
                let left = timeout(SOON, completes).await.expect("no end");
                undone(left.expect("no answer"))
            };
            let goes_on = async {
                if meanwhile {
                    // It has found nothing to do.
                    line.holds().await;
                    splits().await;
                }
                line.go();
            };
            let (left, ()) = join(completes, goes_on).await;
            assert_eq!(left, ["a"], "meanwhile: {meanwhile}");
            own(&its.near, &its.at("a"), its.start, LONG).await;
        }
    });
}

/// A step was begun, its process has died before the step had any parts, and then another primary has taken over. It does not know yet that
/// the step is there for sure. Whoever wants to complete the run hears of the step all the same.
#[test]
fn r4_a_new_primary_hides_no_step_from_whoever_completes_the_run() {
    run(database(), async |db: &MongoDb| {
        let its = Named::new(db, "key").await;
        let (over, primary) = db.over_primary().await;
        let far = over.process().await;
        primary.keeps(db, Keeps::Unknown).await;
        let mut begun = undecided(its.run, its.start, "a", "");
        begun.remove("formerly");
        let steps = db.of("batchwright_step");
        steps.insert_one(begun).await.expect("no step");
        let completed = Ending::Completed(Value::Null);
        let left = far.finish(its.run, its.start, &completed, &[]).await;
        assert_eq!(undone(left.expect("no answer")), ["a"]);
    });
}

/// The same for the end of a part. The next owner has a program without the step, and the one before has begun it inside of the part.
#[test]
fn r4_a_new_primary_hides_no_step_from_whoever_ends_the_part_around_it() {
    run(database(), async |db: &MongoDb| {
        let near = db.process().await;
        let (at, start) = one_part(&near).await;
        let (over, primary) = db.over_primary().await;
        let far = over.process().await;
        primary.keeps(db, Keeps::Unknown).await;
        let inner = "step[0] > inner";
        let mut begun = undecided(at.run, start, inner, "");
        begun.remove("formerly");
        let steps = db.of("batchwright_step");
        steps.insert_one(begun).await.expect("no step");
        let claim = own(&far, &at, start, LONG).await;
        let save = Save {
            seq: claim.seq + 1,
            done: true,
            inside: Some(Inside {
                within: "step[0] > ".into(),
                begun: vec![],
            }),
            ..Save::default()
        };
        let tx = far.begin(&claim).await.expect("no transaction");
        let saved = far.commit(tx, &claim, &save).await;
        let left = match saved.expect_err("the step inside is not done") {
            CommitError::Undone(left) => left,
            other => panic!("the owner has the part: {other:?}"),
        };
        assert_eq!(left, [inner]);
    });
}

/// The last part of a run was saved as done, but most members do not have that yet. Nobody completes the run because of it, for a
/// failover could still take it back.
#[test]
fn r4_what_is_not_sure_completes_no_run() {
    run(database(), async |db: &MongoDb| {
        let near = db.process().await;
        let (at, start) = one_part(&near).await;
        let mut claim = own(&near, &at, start, LONG).await;
        let (over, primary) = db.over_primary().await;
        let far = over.process().await;
        primary.keeps(db, Keeps::Unsure).await;
        let saved = save_and(db, &near, &mut claim, 1, true).await;
        saved.expect("the owner can save");
        let completed = Ending::Completed(Value::Null);
        let left = far.finish(at.run, start, &completed, &[]).await;
        assert_eq!(undone(left.expect("no answer")), ["step"]);
    });
}

/// A step has failed, or is there under another name, and then another primary has taken over. Whoever asks for the step waits until the
/// primary knows that this is sure, and does not hear that the step is not done.
#[test]
fn r8_a_new_primary_hides_no_end_of_a_step() {
    run(database(), async |db: &MongoDb| {
        for is_renamed in [false, true] {
            let its = Named::new(db, &format!("{is_renamed}")).await;
            let at = its.at("a");
            let (over, primary) = db.over_primary().await;
            let far = over.process().await;
            if is_renamed {
                let other = renamed(its.run, its.start, "a", "b");
                let steps = db.of("batchwright_step");
                steps.insert_one(other).await.expect("no step");
            }
            primary.keeps(db, Keeps::Unknown).await;
            if is_renamed {
                its.split(&its.near, "b", &[]).await;
            } else {
                let failed = its.near.fail(&at, its.start, "it is broken", &[]).await;
                failed.expect("no answer");
            }
            let (done, ()) = join(far.done(&at), primary.tells()).await;
            let done = done.expect("no answer").expect("it is over");
            let (name, failure) = (done.renamed_to.as_deref(), done.failure.as_deref());
            match is_renamed {
                true => assert_eq!((name, failure), (Some("b"), None)),
                false => assert_eq!((name, failure), (None, Some("it is broken"))),
            }
        }
    });
}

/// Somebody has completed a run, and then a process comes to a step that is there under another name. If the step is done, it hears the name.
/// If its process had died before it had any parts, the run has ended without it.
#[test]
fn r8_another_name_in_a_run_that_has_ended() {
    run(database(), async |db: &MongoDb| {
        for is_done in [false, true] {
            let its = Named::new(db, &format!("{is_done}")).await;
            if is_done {
                its.split(&its.near, "a", &["b"]).await;
                let mut claim = own(&its.near, &its.at("a"), its.start, LONG).await;
                let saved = save_and(db, &its.near, &mut claim, 1, true).await;
                saved.expect("the owner can save");
            } else {
                let rows = [
                    undecided(its.run, its.start, "a", "x"),
                    renamed(its.run, its.start, "b", "a"),
                ];
                let steps = db.of("batchwright_step");
                steps.insert_many(rows).await.expect("no step");
            }
            let over = doc! { "$set": { "state": "completed", "value": "null" } };
            let runs = db.of("batchwright_run");
            let over = runs.update_one(doc! { "_id": its.run }, over).await;
            assert_eq!(over.expect("no answer").modified_count, 1);
            let taken = its.take(&its.near, "b").await;
            if is_done {
                let Take::Done(done) = taken else {
                    panic!("it is done: {taken:?}");
                };
                assert_eq!(done.renamed_to.as_deref(), Some("a"));
            } else {
                assert_eq!(taken, Take::Closed);
            }
        }
    });
}

/// A program goes on without a step that has failed before it was split. Another version begins the step under another name at the same
/// moment. Of the two names the first one stays. So either the step has failed, also for the other version. Or that one has it, and this
/// program hears that it cannot go on without it.
#[test]
fn r8_a_step_that_has_failed_has_failed_under_all_names_or_under_none() {
    run(database(), async |db: &MongoDb| {
        for (fails, other) in [("a", "b"), ("b", "a")] {
            let its = Named::new(db, fails).await;
            let steps = db.of("batchwright_step");
            let begun = undecided(its.run, its.start, other, fails);
            steps.insert_one(begun).await.expect("no step");
            // The step is there by then, and now one of the two becomes another name for the other one.
            let (client, decides) = db.line("$unset").await;
            let late = db.store_of(&client);
            decides.hold();
            let (at, formerly) = (its.at(fails), [other.to_owned()]);
            let mut failing = pin!(late.fail(&at, its.start, "it is broken", &formerly));
            tokio::select! {
                _ = &mut failing => panic!("it has an older name"),
                () = decides.holds() => {}
            }
            let taken = its.take(&its.near, other).await;
            assert_eq!(matches!(taken, Take::Part(_)), other == "a", "{taken:?}");
            decides.go();
            failing.await.expect("no answer");
            let done = its.near.done(&at).await.expect("no answer");
            let done = done.expect("it is over, or has another name");
            if fails == "a" {
                assert_eq!(done.failure.as_deref(), Some("it is broken"));
                assert_eq!(its.ends("b").await, (Some("a".into()), None));
            } else {
                assert_eq!(done.renamed_to.as_deref(), Some("a"));
                assert_eq!(its.take(&its.near, "a").await, Take::Wait);
            }
        }
    });
}

/// The same program has died right after it had written that the step has failed. Somebody who asks whether it is done hears that it has
/// failed, and not that it is done because it has no parts.
#[test]
fn r8_a_step_that_has_failed_before_it_was_split_is_not_done() {
    run(database(), async |db: &MongoDb| {
        let its = Named::new(db, "key").await;
        let mut row = undecided(its.run, its.start, "a", "b");
        row.remove("inputs");
        row.extend(doc! { "parts": 0, "closing": "it is broken" });
        let steps = db.of("batchwright_step");
        steps.insert_one(row).await.expect("no step");
        for (name, renamed_to) in [("a", None), ("b", Some("a"))] {
            let done = its.near.done(&its.at(name)).await.expect("no answer");
            let done = done.expect("it has ended");
            let failure = renamed_to.is_none().then_some("it is broken");
            assert_eq!(done.failure.as_deref(), failure, "{name}");
            assert_eq!(done.renamed_to.as_deref(), renamed_to, "{name}");
        }
    });
}

/// A name leads to a step that a failover takes back. So nothing is made into another name for that. The same goes for the names of a
/// step that was about to be ended.
#[test]
fn r8_a_step_that_a_failover_takes_back_keeps_no_name() {
    run(database(), async |db: &MongoDb| {
        let its = Named::new(db, "key").await;
        let steps = db.of("batchwright_step");
        let take_back = async |step: &str| {
            let gone = steps.delete_one(doc! { "step": step }).await;
            assert_eq!(gone.expect("no answer").deleted_count, 1);
        };

        let other = undecided(its.run, its.start, "a", "z");
        steps.insert_one(other).await.expect("no step");
        // First it finds that the older name is taken, and then it asks for the step that this leads to.
        let (client, lines) = db.lines(["renamed_to", "majority"]).await;
        let far = db.store_of(&client);
        lines[0].hold();
        let failover = fail_over(&lines, async || take_back("a").await);
        join(its.split(&far, "b", &["a"]), failover).await;
        own(&its.near, &its.at("b"), its.start, LONG).await;

        let mut closing = undecided(its.run, its.start, "d", "e");
        closing.insert("closing", "it is broken");
        steps.insert_one(closing).await.expect("no step");
        let (client, lines) = db.lines(["batchwright_step", "majority"]).await;
        let far = db.store_of(&client);
        lines[0].hold();
        let failover = fail_over(&lines, async || take_back("d").await);
        let (taken, ()) = join(its.take(&far, "d"), failover).await;
        assert_eq!(taken, Take::Wait);
        its.split(&its.near, "e", &[]).await;
        own(&its.near, &its.at("e"), its.start, LONG).await;
    });
}

/// Two processes want to be alone. The first one stands still at some request, for longer than its lease. The second one comes, and
/// stands still at some request as well. Then the first one goes on, and after that the second one. They never both work, whatever
/// each of them has seen and written before it stood still.
#[test]
fn r2_two_that_want_to_be_alone_and_stand_still_never_both_work() {
    run(database(), async |db: &MongoDb| {
        let lease = SHORT * 2;
        let open = async |store: &Mongo, key: &str| {
            let null = &Value::Null;
            let opened = store.open("job", key, null, number(), lease, true).await;
            opened.expect("no answer").other
        };
        let lines = pairs_of_lines(db, 16).await;
        let count = lines.len();
        // The number of the request at which each of them stands still, or `false` if it has fewer.
        let both = async |first: usize, second: usize| {
            let key = format!("{first}, {second}");
            let ([one, two], [one_line, two_line]) = &lines[second % count];
            one_line.end_after(first, End::Frozen);
            let mut one = pin!(open(one, &key));
            tokio::select! {
                _ = &mut one => return (false, false),
                () = one_line.frozen() => {}
            }
            sleep(lease + SHORT / 4).await;
            two_line.end_after(second, End::Frozen);
            let mut two = pin!(open(two, &key));
            let two_first = tokio::select! {
                other = &mut two => Some(other),
                () = two_line.frozen() => None,
            };
            // If the second one has its answer by now, its lease has begun. The first one can take longer than that.
            let mut since = Instant::now();
            one_line.thaw();
            let one = one.await;
            let stood_still = two_first.is_none();
            let two = match two_first {
                Some(other) => other,
                None => {
                    since = Instant::now();
                    two_line.thaw();
                    two.await
                }
            };
            // After that the one that came first would count as dead.
            let is_alive = since.elapsed() < lease;
            let both = one.is_none() && two.is_none() && is_alive;
            assert!(!both, "both of them work: {key}");
            (true, stood_still)
        };
        each_twice(count, both).await;
    });
}

/// What a start has written that began as long ago as this, and that is alive for as long as that.
fn start_row(start: i64, run: i64, ago: Duration, left: Duration) -> Document {
    let now = DateTime::now().timestamp_millis();
    let since = DateTime::from_millis(now - ago.as_millis() as i64);
    let until = DateTime::from_millis(now + left.as_millis() as i64);
    doc! {
        "_id": start, "run": run, "host": "a", "began_at": since, "seen_at": since, "until": until, "call": 0,
    }
}

/// What it has written into the run if it wants to be alone.
fn claim_row(call: i64, row: &Document) -> Document {
    let mut claim = row.clone();
    for name in ["_id", "run", "began_at"] {
        claim.remove(name);
    }
    claim.insert("start", row.get_i64("_id").expect("no number"));
    claim.insert("call", call);
    claim
}

impl MongoDb {
    /// A run that nobody works on.
    async fn idle_run(&self, store: &Mongo) -> i64 {
        let opened = store.open("job", "key", &Value::Null, 1, LONG, false);
        let run = opened.await.expect("no run").run;
        let ended = store.finish(run, 1, &Ending::Stopped(None), &[]).await;
        ended.expect("the start is known");
        run
    }

    async fn claim(&self, claim: Document) {
        let claim = doc! { "$set": { "alone": claim } };
        let claimed = self.of("batchwright_run").update_one(doc! {}, claim).await;
        assert_eq!(claimed.expect("no answer").matched_count, 1);
    }

    async fn write_start(&self, row: Document) {
        let written = self.of("batchwright_start").insert_one(row).await;
        written.expect("no answer");
    }
}

/// Whether a start that wants to be alone has to wait for another one.
async fn is_in_the_way(store: &Mongo, start: i64, lease: Duration) -> bool {
    let opened = store.open("job", "key", &Value::Null, start, lease, true);
    opened.await.expect("no answer").other.is_some()
}

/// A start that wants to be alone has lost its place and has taken back what it had written, all but the wish that it stops. Then it has
/// written itself into the run once more, and got no answer. So it has not looked at the others since. The next call does that.
#[test]
fn r2_a_start_that_got_no_answer_looks_at_the_others() {
    run(database(), async |db: &MongoDb| {
        let store = db.process().await;
        let run = db.idle_run(&store).await;
        let mut row = start_row(2, run, SHORT, LONG);
        row.extend(doc! { "stop": [run], "ended_at": DateTime::now(), "ending": "stopped" });
        db.claim(claim_row(3, &start_row(2, run, Duration::ZERO, LONG)))
            .await;
        db.write_start(row).await;
        let other = store.open("job", "key", &Value::Null, 4, LONG, false).await;
        assert_eq!(other.expect("no answer").other, None, "it only joins");
        assert!(is_in_the_way(&store, 2, LONG).await, "two of them work");
    });
}

/// A start has stood still for longer than its lease, was about to end then, and has died after the first request for that. So it was heard of
/// just now, and is dead all the same.
#[test]
fn r2_a_start_that_died_while_it_ended_is_in_nobodys_way() {
    run(database(), async |db: &MongoDb| {
        let store = db.process().await;
        let run = db.idle_run(&store).await;
        let mut row = start_row(2, run, LONG, Duration::ZERO);
        row.insert("seen_at", DateTime::now());
        db.write_start(row).await;
        assert!(!is_in_the_way(&store, 3, LONG).await);
    });
}

/// A start has written itself into the run twice. Another one that wants to be alone has seen the first claim, whose time was over, and
/// is slow with its own. That does not go in the place of the second one. Neither is that one over because the start had to end
/// before that, in the same millisecond.
#[test]
fn r2_the_last_claim_of_a_start_counts() {
    run(database(), async |db: &MongoDb| {
        let store = db.process().await;
        let run = db.idle_run(&store).await;
        let old = start_row(2, run, LONG, Duration::ZERO);
        db.claim(claim_row(3, &old)).await;
        let (client, line) = db.line(on!("update", run)).await;
        let slow = db.store_of(&client);
        line.hold();
        let claims = async {
            line.holds().await;
            let row = start_row(2, run, Duration::ZERO, LONG);
            db.claim(claim_row(4, &row)).await;
            line.go();
            row
        };
        let (is_late, mut row) = join(is_in_the_way(&slow, 5, LONG), claims).await;
        assert!(is_late, "it has taken the place of another one");
        row.insert("ended_at", row.get("seen_at").cloned());
        db.write_start(row).await;
        assert!(is_in_the_way(&store, 6, LONG).await);
    });
}

/// A start that wants to be alone stands still until another one has taken its place, and is about to take back what it has written.
/// That arrives so late that the start has asked again by then, and works. It does not take away what the next call has written.
#[test]
fn r2_a_late_call_does_not_hide_a_start_that_works() {
    run(database(), async |db: &MongoDb| {
        let near = db.process().await;
        let run = db.idle_run(&near).await;
        let words = [on!("update", start), on!("delete", start)];
        let (client, [writes, takes_back]) = db.lines(words).await;
        let slow = db.store_of(&client);
        let lease = SHORT * 2;
        writes.hold();
        let mut late = Box::pin(is_in_the_way(&slow, 2, lease));
        tokio::select! {
            _ = &mut late => panic!("it has to write itself down"),
            () = writes.holds() => {}
        }
        sleep(lease + SHORT / 4).await;
        assert!(!is_in_the_way(&near, 3, LONG).await, "the lease is over");
        let ended = near.finish(run, 3, &Ending::Stopped(None), &[]).await;
        ended.expect("the start is known");
        takes_back.hold();
        writes.go();
        tokio::select! {
            _ = &mut late => panic!("it has lost its place"),
            () = takes_back.holds() => {}
        }
        drop(late);
        assert!(!is_in_the_way(&near, 2, LONG).await, "nobody else is there");
        takes_back.go();
        sleep(SHORT).await;
        let asked = near.stop("job", "key").await;
        assert_eq!(asked.expect("no answer"), 1, "nobody can see that it works");
    });
}

/// A start is cut off while it writes itself down, and this is still on its way. Others complete the round and begin the next one. The start
/// asks again, is written down for that one, and somebody asks it to stop. Then the first write arrives. It does not put the start back
/// into the old round, and the wish is still there.
#[test]
fn r29_a_late_call_does_not_take_the_wish_to_stop_away() {
    run(database(), async |db: &MongoDb| {
        for alone in [false, true] {
            let near = completed(db).await;
            near.again("job", "key").await.expect("it is completed");
            let (client, line) = db.line(on!("update", start)).await;
            let slow = db.store_of(&client);
            let (null, start) = (Value::Null, number());
            line.hold();
            let mut late = Box::pin(slow.open("job", "key", &null, start, LONG, alone));
            tokio::select! {
                _ = &mut late => panic!("it has to write itself down"),
                () = line.holds() => {}
            }
            drop(late);
            if alone {
                // Nobody else waits until its lease is over.
                let gone = doc! { "$unset": { "alone": "" } };
                let gone = db.of("batchwright_run").update_many(doc! {}, gone).await;
                gone.expect("no answer");
            }
            completed(db).await;
            near.again("job", "key").await.expect("it is completed");
            let open = async || {
                let opened = near.open("job", "key", &null, start, LONG, alone).await;
                let opened = opened.expect("no answer");
                assert_eq!(opened.other, None);
                opened.run
            };
            let run = open().await;
            let asked = near.stop("job", "key").await;
            assert_eq!(asked.expect("no answer"), 1);
            line.go();
            sleep(SHORT).await;
            let rows = db.of("batchwright_start");
            let row = rows.find_one(doc! { "_id": start }).await;
            let row = row.expect("no answer").expect("it is there");
            assert_eq!(row.get_i64("run").expect("no run"), run);
            assert_eq!(open().await, run);
            let beat = near.beat(start, LONG, &[]).await.expect("no answer");
            assert!(beat.stop, "it does not hear of the wish");
            let ended = Ending::Completed(Value::Null);
            let left = near.finish(run, start, &ended, &[]).await;
            assert_eq!(undone(left.expect("no answer")), [""; 0]);
            near.delete(Duration::ZERO).await.expect("no answer");
        }
    });
}

/// Somebody asks all starts to stop, and is slow with it. Meanwhile others complete the round and begin the next one, for which a start is
/// written down, and is asked to stop there as well. A late call of the same start puts it back into the old round, and then the
/// first wish arrives. It takes nothing from the second one.
#[test]
fn r29_a_late_wish_to_stop_does_not_take_another_one_away() {
    run(database(), async |db: &MongoDb| {
        let near = completed(db).await;
        near.again("job", "key").await.expect("it is completed");
        let start = number();
        let open = async || {
            let opened = near.open("job", "key", &Value::Null, start, LONG, false);
            opened.await.expect("no answer").run
        };
        let first = open().await;
        let (client, line) = db.line(on!("update", start)).await;
        let slow = db.store_of(&client);
        line.hold();
        let mut late = pin!(slow.stop("job", "key"));
        tokio::select! {
            _ = &mut late => panic!("it has to ask the start"),
            () = line.holds() => {}
        }
        completed(db).await;
        near.again("job", "key").await.expect("it is completed");
        let second = open().await;
        let asked = near.stop("job", "key").await;
        assert_eq!(asked.expect("no answer"), 1);
        let back = doc! { "$set": { "run": first } };
        let starts = db.of("batchwright_start");
        let back = starts.update_one(doc! { "_id": start }, back).await;
        assert_eq!(back.expect("no answer").modified_count, 1);
        line.go();
        assert_eq!(late.await.expect("no answer"), 1);
        assert_eq!(open().await, second);
        let beat = near.beat(start, LONG, &[]).await.expect("no answer");
        assert!(beat.stop, "it does not hear of the second wish");
    });
}

/// The same start asks twice at once. The first call has found a round and stands still. Others complete it and begin the next one, for which
/// the second call writes the start down, and somebody asks it to stop. Then the first call goes on. The wish is still there.
#[test]
fn r29_a_call_beside_another_one_does_not_take_the_wish_to_stop_away() {
    run(database(), async |db: &MongoDb| {
        let near = completed(db).await;
        near.again("job", "key").await.expect("it is completed");
        let (client, line) = db.line(on!("find", start)).await;
        let slow = db.store_of(&client);
        let (null, start) = (Value::Null, number());
        line.hold();
        let mut first = pin!(slow.open("job", "key", &null, start, LONG, true));
        tokio::select! {
            _ = &mut first => panic!("it has to look whether the start is there"),
            () = line.holds() => {}
        }
        completed(db).await;
        near.again("job", "key").await.expect("it is completed");
        let open = async || {
            let opened = near.open("job", "key", &null, start, LONG, true).await;
            let opened = opened.expect("no answer");
            assert_eq!(opened.other, None);
            opened.run
        };
        let run = open().await;
        let asked = near.stop("job", "key").await;
        assert_eq!(asked.expect("no answer"), 1);
        line.go();
        let _ = first.await;
        assert_eq!(open().await, run);
        let beat = near.beat(start, LONG, &[]).await.expect("no answer");
        assert!(beat.stop, "it does not hear of the wish");
    });
}

/// Such a call has written the start into a round that is over by then, and that round is deleted with its starts. When the start writes
/// itself down once more, it still hears that it was asked to stop in the last round.
#[test]
fn r29_a_wish_to_stop_is_not_deleted_with_another_round() {
    run(database(), async |db: &MongoDb| {
        let near = completed(db).await;
        let runs = near.runs(&RunQuery::new()).await.expect("no answer");
        let first = runs[0].run;
        near.again("job", "key").await.expect("it is completed");
        let (null, start) = (Value::Null, number());
        let open = async || {
            let opened = near.open("job", "key", &null, start, LONG, false);
            opened.await.expect("no answer").run
        };
        let last = open().await;
        let asked = near.stop("job", "key").await;
        assert_eq!(asked.expect("no answer"), 1);
        let (starts, moved) = (db.of("batchwright_start"), doc! { "run": first });
        let moved = starts.update_one(doc! { "_id": start }, doc! { "$set": moved });
        assert_eq!(moved.await.expect("no answer").modified_count, 1);
        let deleted = near.delete(Duration::ZERO).await;
        assert_eq!(deleted.expect("no answer"), 1);
        assert_eq!(open().await, last);
        let beat = near.beat(start, LONG, &[]).await.expect("no answer");
        assert!(beat.stop, "it does not hear of the wish");
    });
}

/// A start that wants to be alone is cut off while it writes itself down, and asks again. Right before it begins, it stands still until
/// another one has taken its place. Then the first write arrives. It looks as if the start had just been heard of, but the start
/// does not take it for its own.
#[test]
fn r2_a_late_call_does_not_make_a_start_look_alive() {
    run(database(), async |db: &MongoDb| {
        let near = db.process().await;
        db.idle_run(&near).await;
        let (client, first) = db.line(on!("update", start)).await;
        let one = db.store_of(&client);
        let words = [on!("update", start), on!("find", start)];
        let (client, [writes, looks]) = db.lines(words).await;
        let two = db.store_of(&client);
        let lease = SHORT * 4;
        first.hold();
        let mut late = Box::pin(is_in_the_way(&one, 2, lease));
        tokio::select! {
            _ = &mut late => panic!("it has to write itself down"),
            () = first.holds() => {}
        }
        drop(late);
        writes.hold();
        let mut next = pin!(is_in_the_way(&two, 2, lease));
        tokio::select! {
            _ = &mut next => panic!("it has to write itself down"),
            () = writes.holds() => {}
        }
        looks.hold();
        writes.go();
        tokio::select! {
            _ = &mut next => panic!("it has to look whether it is alive"),
            () = looks.holds() => {}
        }
        sleep(lease + SHORT / 4).await;
        assert!(!is_in_the_way(&near, 3, LONG).await, "the lease is over");
        first.go();
        sleep(SHORT / 2).await;
        looks.go();
        assert!(next.await, "two of them work");
    });
}

/// A start that wants to be alone stands still at some request for as long as its lease, and somebody asks all starts to stop. If it is
/// written down by then, it was asked as well, and hears of that, although it has to write itself down once more. That holds also if it
/// gets no answer to its call then, at whatever request, and asks again, and if another start has taken its place meanwhile.
#[test]
fn r29_a_start_that_writes_itself_down_twice_hears_of_the_wish_to_stop() {
    run(database(), async |db: &MongoDb| {
        let near = db.process().await;
        let lines = pairs_of_lines(db, 8).await;
        for is_replaced in [false, true] {
            // Whether it has so many requests before and after it has stood still.
            let stands_still = async |before: usize, after: usize| {
                let (key, start) = (format!("{is_replaced}, {before}, {after}"), number());
                let ([slow, _], [line, _]) = &lines[after % 8];
                let open = async |store: &Mongo, start: i64| {
                    let opened = store.open("job", &key, &Value::Null, start, SHORT, true);
                    opened.await.expect("no answer")
                };
                line.end_after(before, End::Frozen);
                let mut opens = pin!(open(slow, start));
                tokio::select! {
                    _ = &mut opens => return (false, false),
                    () = line.frozen() => {}
                }
                // Before that there is nobody to be asked, or not even a run.
                let is_asked = near.stop("job", &key).await.is_ok_and(|asked| asked == 1);
                sleep(SHORT).await;
                let other = number();
                if is_replaced {
                    assert_eq!(open(&near, other).await.other, None);
                }
                line.end_after(after, End::Frozen);
                let is_cut_off = tokio::select! {
                    _ = &mut opens => false,
                    () = line.frozen() => true,
                };
                line.thaw();
                if is_replaced {
                    let run = open(&near, other).await.run;
                    let ended = near.finish(run, other, &Ending::Stopped(None), &[]).await;
                    assert_eq!(undone(ended.expect("no answer")), [""; 0]);
                }
                assert_eq!(open(&near, start).await.other, None, "{key}");
                let beat = near.beat(start, LONG, &[]).await.expect("no answer");
                assert_eq!(beat.stop, is_asked, "{key}, cut off: {is_cut_off}");
                (true, is_cut_off)
            };
            each_twice(8, stands_still).await;
        }
    });
}

/// Tries a call that stands still after so many requests, and once more or another one after so many others, until they have no more of
/// them. `count` of these tries go side by side.
async fn each_twice(count: usize, stands_still: impl AsyncFn(usize, usize) -> (bool, bool)) {
    for before in 0.. {
        for first in (0..).step_by(count) {
            let all = (first..first + count).map(|after| stands_still(before, after));
            let all = join_all(all).await;
            if all.iter().any(|(is_late, _)| !is_late) {
                return;
            }
            if all.iter().any(|(_, is_late)| !is_late) {
                break;
            }
        }
    }
}

/// A process has begun to end a step that has failed, or an operator to take one out, and has died after its first write. Whoever
/// comes to the step next, or tries the same again, goes on with that. The first reason counts.
#[test]
fn r4_what_was_begun_with_a_step_is_brought_to_its_end() {
    run(database(), async |db: &MongoDb| {
        let store = db.process().await;
        for (closing, by_operator) in [
            ("it is broken", false),
            ("it is broken", true),
            (TAKEN_OUT, false),
            (TAKEN_OUT, true),
        ] {
            db.set_version(None).await;
            store.prepare().await.expect("no collections");
            let (at, start) = parts(&store, 3).await;
            let mut claim = own(&store, &at, start, LONG).await;
            save_and(db, &store, &mut claim, 1, true)
                .await
                .expect("the owner can save");
            let mut claim = own(&store, &at, start, LONG).await;
            let begun = db.of("batchwright_step");
            let begun = begun.update_one(doc! {}, doc! { "$set": { "closing": closing } });
            assert_eq!(begun.await.expect("no step").matched_count, 1);
            // The owner can still save what it is at, but nobody gets a part any more.
            save(db, &store, &mut claim, 2)
                .await
                .expect("nobody has taken the part from it");
            if by_operator {
                let dropped = store.drop_step("job", "key", "step").await;
                assert_eq!(dropped.is_ok(), closing == TAKEN_OUT, "{dropped:?}");
            } else {
                let waits = store.take(&at, start, number(), LONG, &[], &[]).await;
                assert_eq!(waits.expect("no answer"), Take::Wait);
            }
            save(db, &store, &mut claim, 3)
                .await
                .expect_err("the part is gone");
            // Ends what is still open of that. Otherwise the collections could not be removed for a minute.
            store.release(claim.owner).await.expect("no answer");
            let found = store.take(&at, start, number(), LONG, &[], &[]).await;
            let Take::Done(done) = found.expect("no answer") else {
                panic!("it is over");
            };
            let expected = (Some(closing), 2);
            assert_eq!((done.failure.as_deref(), done.counts.written), expected);
            assert!(db.table("step").await[0].get("closing").is_none());
            assert!(db.table("lease").await.is_empty());
        }
    });
}

/// Somebody has done the last part since an operator has begun to take the step out. So it is done, and stays.
#[test]
fn r4_a_step_that_was_done_meanwhile_is_not_taken_out() {
    run(database(), async |db: &MongoDb| {
        let store = db.process().await;
        let (at, start) = one_part(&store).await;
        let mut claim = own(&store, &at, start, LONG).await;
        let begun = db.of("batchwright_step");
        let begun = begun.update_one(doc! {}, doc! { "$set": { "closing": TAKEN_OUT } });
        assert_eq!(begun.await.expect("no step").matched_count, 1);
        save_and(db, &store, &mut claim, 1, true)
            .await
            .expect("the owner can save");
        let refused = store.drop_step("job", "key", "step").await;
        let refused = refused.expect_err("it is done").to_string();
        assert!(refused.contains("is done"), "{refused}");
        let done = store.done(&at).await.expect("no answer");
        assert_eq!(done.expect("it is done").failure, None);
        assert_eq!(db.table("step").await[0].get("closing"), None);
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
        let split = store.split(&at, start, &inputs, None, &[], &[]).await;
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
    let opened = store
        .open("job", "key", &Value::Null, start, LONG, false)
        .await;
    let run = opened.expect("no run").run;
    let step = "step".into();
    let at = StepId { run, step };
    let inputs = vec![Value::Null; count];
    let split = store.split(&at, start, &inputs, None, &[], &[]).await;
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
        let opened = maker
            .open("job", "key", &Value::Null, start, LONG, false)
            .await;
        let run = opened.expect("no run").run;
        let step = "step".into();
        let at = StepId { run, step };
        making.hold();
        let split = maker.split(&at, start, &[Value::Null], None, &[], &[]);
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

/// A run that is completed, and the store that has done it.
async fn completed(db: &MongoDb) -> Mongo {
    let store = db.process().await;
    let (at, start) = one_part(&store).await;
    let mut claim = own(&store, &at, start, LONG).await;
    let saved = save_and(db, &store, &mut claim, number(), true).await;
    saved.expect("the owner can save");
    let ending = Ending::Completed(Value::Null);
    let left = store.finish(at.run, start, &ending, &[]).await;
    assert_eq!(undone(left.expect("the run can be completed")), [""; 0]);
    store
}

/// The numbers and rounds of the runs that are open.
async fn open_runs(store: &Mongo) -> Vec<(i64, u32)> {
    let runs = store.runs(&RunQuery::new().open()).await;
    let runs = runs.expect("no answer").into_iter();
    runs.map(|run| (run.run, run.round)).collect()
}

/// Somebody begins a run anew, and is slow with it. Meanwhile the run is deleted, and perhaps begun from the beginning by a
/// new start. If so, there is no second open round beside that one. If not, the new round is there, as if it had come first,
/// also if the slow one has died right after its write. The next start works on what is there, and completes it.
#[test]
fn r5_there_is_one_open_round_if_the_last_one_is_deleted_meanwhile() {
    run(database(), async |db: &MongoDb| {
        for (is_begun, dies) in [(true, false), (true, true), (false, false), (false, true)] {
            let when = format!("begun: {is_begun}, dies: {dies}");
            let store = completed(db).await;
            let (client, line) = db.line(NEW_ROUND).await;
            let slow = db.store_of(&client);
            line.hold();
            let again = tokio::spawn(async move { slow.again("job", "key").await });
            line.holds().await;
            let deleted = store.delete(Duration::ZERO).await;
            assert_eq!(deleted.expect("no answer"), 1);
            let begun = match is_begun {
                true => Some(one_part(&store).await.0.run),
                false => None,
            };
            if dies {
                again.abort();
                line.go();
                sleep(SHORT).await;
            } else {
                line.go();
                match again.await.expect("no end") {
                    Ok(()) => assert!(!is_begun, "{when}"),
                    Err(refused) => {
                        let refused = refused.to_string();
                        assert!(is_begun && refused.contains("is open"), "{when}: {refused}");
                    }
                }
            }
            let open = open_runs(&store).await;
            let round = if is_begun { 1 } else { 2 };
            assert_eq!((open.len(), open[0].1), (1, round), "{when}");
            assert!(begun.is_none_or(|run| run == open[0].0), "{when}");
            completed(db).await;
            assert_eq!(open_runs(&store).await, [], "{when}");
            store.delete(Duration::ZERO).await.expect("no answer");
        }
    });
}

/// Somebody begins the first round anew, and is slow with it. Meanwhile the second and the third round were completed, and the first two
/// deleted. The late round is not the last one, so no start would come to it. It becomes the next one, also if the slow one has died after
/// its write: then whoever begins the run anew next sees to that.
#[test]
fn r5_a_round_that_comes_too_late_is_not_left_behind() {
    run(database(), async |db: &MongoDb| {
        for dies in [false, true] {
            let store = completed(db).await;
            let (client, line) = db.line(NEW_ROUND).await;
            let slow = db.store_of(&client);
            line.hold();
            let again = tokio::spawn(async move { slow.again("job", "key").await });
            line.holds().await;
            for _ in 0..2 {
                store.again("job", "key").await.expect("it is completed");
                completed(db).await;
            }
            let runs = db.of("batchwright_run");
            let old = doc! { "$set": { "ended_at": DateTime::from_millis(0) } };
            let old = runs.update_many(doc! { "round": { "$lt": 3 } }, old).await;
            assert_eq!(old.expect("no answer").modified_count, 2);
            let deleted = store.delete(Duration::from_secs(3600)).await;
            assert_eq!(deleted.expect("no answer"), 2);
            if dies {
                again.abort();
                line.go();
                sleep(SHORT).await;
                assert_eq!(open_runs(&store).await[0].1, 2, "the late round");
                store.again("job", "key").await.expect("it is completed");
            } else {
                line.go();
                let again = again.await.expect("no end");
                again.expect("it is completed");
            }
            let open = open_runs(&store).await;
            assert_eq!((open.len(), open[0].1), (1, 4), "dies: {dies}");
            completed(db).await;
            store.delete(Duration::ZERO).await.expect("no answer");
        }
    });
}

/// Somebody begins a run anew, and stands still at some request. If there is a new round by then, a start completes it. However that
/// goes, the call has begun one round, and not one more.
#[test]
fn r5_a_call_begins_one_round() {
    run(database(), async |db: &MongoDb| {
        let near = db.process().await;
        let lines = pairs_of_lines(db, 8).await;
        let runs = db.of("batchwright_run");
        let stands_still = async |after: usize| {
            let key = format!("{after}");
            let ([slow, _], [line, _]) = &lines[after % 8];
            let complete = async || {
                let start = number();
                let opened = near.open("job", &key, &Value::Null, start, LONG, false);
                let opened = opened.await.expect("no run");
                if opened.state == RunState::Open {
                    let ending = Ending::Completed(Value::Null);
                    let left = near.finish(opened.run, start, &ending, &[]).await;
                    assert_eq!(undone(left.expect("no answer")), [""; 0]);
                }
            };
            complete().await;
            line.end_after(after, End::Frozen);
            let mut again = pin!(slow.again("job", &key));
            let has_ended = tokio::select! {
                begun = &mut again => Some(begun),
                () = line.frozen() => None,
            };
            complete().await;
            line.thaw();
            let stood_still = has_ended.is_none();
            let begun = match has_ended {
                Some(begun) => begun,
                None => again.await,
            };
            begun.expect("it was completed");
            let rounds = runs.count_documents(doc! { "key": &key }).await;
            assert_eq!(rounds.expect("no answer"), 2, "after {after} requests");
            stood_still
        };
        for first in (0..).step_by(8) {
            let all = (first..first + 8).map(&stands_still);
            if join_all(all).await.contains(&false) {
                break;
            }
        }
    });
}

/// Somebody has died right after giving a run up, and before its owner was told. Whoever begins the run anew does that first, so that nobody
/// works in the new round beside the old owner, and notes it, so that it is done once.
#[test]
fn r5_nobody_works_in_the_new_round_beside_an_old_owner() {
    run(database(), async |db: &MongoDb| {
        let store = db.process().await;
        let (at, start) = one_part(&store).await;
        let mut claim = own(&store, &at, start, LONG).await;
        let runs = db.of("batchwright_run");
        let given_up = doc! { "$set": { "state": "abandoned", "ended_at": DateTime::now() } };
        let given_up = runs.update_one(doc! {}, given_up).await;
        assert_eq!(given_up.expect("no answer").modified_count, 1);
        let (client, line) = db.line(NEW_ROUND).await;
        let slow = db.store_of(&client);
        line.hold();
        let mut again = pin!(slow.again("job", "key"));
        tokio::select! {
            _ = &mut again => panic!("it has to make a round"),
            () = line.holds() => {}
        }
        let saved = save(db, &store, &mut claim, 1).await;
        saved.expect_err("the run is about to begin anew");
        line.go();
        again.await.expect("it was given up");
        let left = doc! { "state": "abandoned", "left": true };
        let left = runs.count_documents(left).await;
        assert_eq!(left.expect("no answer"), 1);
    });
}

/// A round was given up by somebody who has died before its owner was told, and begun anew by somebody who has died as well. The next start
/// does that before it works in the new round, and so does whoever calls `again` once more, although the run is open.
#[test]
fn r5_whoever_comes_next_does_what_is_missing_of_a_round_that_was_given_up() {
    run(database(), async |db: &MongoDb| {
        for starts in [true, false] {
            db.set_version(None).await;
            let store = db.process().await;
            store.prepare().await.expect("no collections");
            let (at, start) = one_part(&store).await;
            let mut claim = own(&store, &at, start, LONG).await;
            let runs = db.of("batchwright_run");
            let given_up = doc! { "$set": { "state": "abandoned", "ended_at": DateTime::now() } };
            let given_up = runs.update_one(doc! {}, given_up).await;
            assert_eq!(given_up.expect("no answer").modified_count, 1);
            let next = doc! {
                "_id": at.run - 1, "job": "job", "key": "key", "round": 2, "state": "open", "params": null, "steps": 0_i64,
                "created_at": DateTime::now(),
            };
            runs.insert_one(next).await.expect("no round");
            if starts {
                let opened = store.open("job", "key", &Value::Null, number(), LONG, false);
                assert_eq!(opened.await.expect("no answer").run, at.run - 1);
            } else {
                let refused = store.again("job", "key").await.expect_err("it is open");
                assert!(refused.to_string().contains("is open"), "{refused}");
            }
            let saved = save(db, &store, &mut claim, 1).await;
            saved.expect_err("the run has begun anew");
        }
    });
}

/// Somebody begins the first round anew, and is slow with it. Meanwhile a later round was given up, or the run was deleted and its new
/// first round was. Whoever did that has died before the owner was told. When the slow one says that the run has begun anew, the
/// owner cannot save any more.
#[test]
fn r5_a_late_round_comes_after_one_that_nobody_goes_on_with() {
    run(database(), async |db: &MongoDb| {
        for is_deleted in [false, true] {
            let store = completed(db).await;
            let (client, line) = db.line(NEW_ROUND).await;
            let slow = db.store_of(&client);
            line.hold();
            let again = tokio::spawn(async move { slow.again("job", "key").await });
            line.holds().await;
            if is_deleted {
                store.delete(Duration::ZERO).await.expect("no answer");
            } else {
                store.again("job", "key").await.expect("it is completed");
                completed(db).await;
                store.again("job", "key").await.expect("it is completed");
            }
            let (at, start) = one_part(&store).await;
            let mut claim = own(&store, &at, start, LONG).await;
            let runs = db.of("batchwright_run");
            let given_up = doc! { "$set": { "state": "abandoned", "ended_at": DateTime::now() } };
            let given_up = runs.update_one(doc! { "_id": at.run }, given_up).await;
            assert_eq!(given_up.expect("no answer").modified_count, 1);
            let others = doc! { "_id": { "$ne": at.run } };
            runs.delete_many(others).await.expect("no answer");
            line.go();
            let again = again.await.expect("no end");
            again.expect("it is not open");
            let open = open_runs(&store).await;
            let round = if is_deleted { 2 } else { 4 };
            assert_eq!((open.len(), open[0].1), (1, round));
            let saved = save(db, &store, &mut claim, 1).await;
            saved.expect_err("somebody goes on with what was given up");
            completed(db).await;
            store.delete(Duration::ZERO).await.expect("no answer");
        }
    });
}

/// A run was begun anew, and then another primary has taken over. It does not know yet that the new round is sure, so the one before looks like
/// the last one, and that is completed. A start waits until the primary knows better, and works in the new round.
#[test]
fn r5_a_new_primary_hides_no_round() {
    run(database(), async |db: &MongoDb| {
        let near = completed(db).await;
        let (over, primary) = db.over_primary().await;
        let far = over.process().await;
        primary.keeps(db, Keeps::Unknown).await;
        near.again("job", "key").await.expect("it is completed");
        let opened = far.open("job", "key", &Value::Null, number(), LONG, false);
        let (opened, ()) = join(opened, primary.tells()).await;
        let opened = opened.expect("no answer");
        assert_eq!(opened.state, RunState::Open);
        assert_eq!(open_runs(&near).await, [(opened.run, 2)]);
    });
}

/// Somebody begins a run anew, and is slow with it. Meanwhile the run is deleted, and begun from the beginning by a new start. Somebody
/// gives that up, and dies before its owner is told. Then another primary takes over, and does not know yet that this is sure. When the
/// slow one says that the run has begun anew, the owner cannot save any more.
#[test]
fn r5_a_new_primary_hides_no_round_that_was_given_up() {
    run(database(), async |db: &MongoDb| {
        let near = completed(db).await;
        let (over, primary) = db.over_primary().await;
        let (client, line) = over.line(NEW_ROUND).await;
        let slow = over.store_of(&client);
        line.hold();
        let again = tokio::spawn(async move { slow.again("job", "key").await });
        line.holds().await;
        near.delete(Duration::ZERO).await.expect("no answer");
        let (at, start) = one_part(&near).await;
        let mut claim = own(&near, &at, start, LONG).await;
        primary.keeps(db, Keeps::Unknown).await;
        let given_up = doc! { "$set": { "state": "abandoned", "ended_at": DateTime::now() } };
        let given_up = db.of("batchwright_run").update_one(doc! {}, given_up).await;
        assert_eq!(given_up.expect("no answer").modified_count, 1);
        line.go();
        let (again, ()) = join(again, primary.tells()).await;
        again.expect("no end").expect("it is not open");
        let saved = save(db, &near, &mut claim, 1).await;
        saved.expect_err("the run has begun anew");
    });
}

/// Somebody begins a run anew, and stands still at some request. Others complete two more rounds and delete the older ones. It goes on,
/// and stands still once more. The others complete what is open and delete all of it, complete the run from the beginning and begin it
/// anew. When it goes on after that, there is one open round, and the next start works in it. No round that somebody has begun is gone.
#[test]
fn r5_nobody_takes_a_round_away_that_somebody_else_has_begun() {
    run(database(), async |db: &MongoDb| {
        let near = db.process().await;
        let lines = pairs_of_lines(db, 8).await;
        let runs = db.of("batchwright_run");
        let stands_still = async |before: usize, after: usize| {
            let key = format!("{before}, {after}");
            let ([slow, _], [line, _]) = &lines[after % 8];
            let complete = async || {
                let start = number();
                let opened = near.open("job", &key, &Value::Null, start, LONG, false);
                let run = opened.await.expect("no run").run;
                let ending = Ending::Completed(Value::Null);
                let left = near.finish(run, start, &ending, &[]).await;
                assert_eq!(undone(left.expect("no answer")), [""; 0]);
                run
            };
            let delete = async |round: i32| {
                let old = doc! { "key": &key, "state": "completed", "round": { "$lte": round } };
                runs.delete_many(old).await.expect("no answer");
            };
            complete().await;
            line.end_after(before, End::Frozen);
            let mut again = pin!(slow.again("job", &key));
            tokio::select! {
                _ = &mut again => return (false, false),
                () = line.frozen() => {}
            }
            for _ in 0..2 {
                let _ = near.again("job", &key).await;
                complete().await;
            }
            delete(2).await;
            line.end_after(after, End::Frozen);
            let is_late = tokio::select! {
                _ = &mut again => false,
                () = line.frozen() => true,
            };
            for _ in 0..2 {
                delete(9).await;
                complete().await;
            }
            let begun = near.again("job", &key).await;
            let open = async || {
                let open = runs.find(doc! { "key": &key, "state": "open" }).await;
                let open = open.expect("no answer").try_collect::<Vec<_>>().await;
                let open = open.expect("no answer");
                assert_eq!(open.len(), 1, "{key}: {begun:?}");
                open[0].get_i64("_id").expect("no number")
            };
            let its = open().await;
            line.thaw();
            if is_late {
                let _ = again.await;
            }
            assert_eq!(open().await, its, "{key}: that round is gone");
            assert_eq!(complete().await, its, "{key}: no start comes to it");
            (true, is_late)
        };
        each_twice(8, stands_still).await;
    });
}

/// Two begin a run anew after its third round. One of them has looked when the first one was over, so it comes too late with the second one.
/// Both stand still at some request, and the last round is deleted. If one of them says that the run has begun anew, it has.
#[test]
fn r5_a_run_that_two_have_begun_anew_is_open() {
    run(database(), async |db: &MongoDb| {
        let near = db.process().await;
        let runs = db.of("batchwright_run");
        let lines = (0..8).map(async |_| {
            let words = [NEW_ROUND, "no such word"];
            let (client, [insert, late]) = db.lines(words).await;
            let (other, line) = db.line("no such word").await;
            (
                db.store_of(&client),
                insert,
                late,
                db.store_of(&other),
                line,
            )
        });
        let lines = join_all(lines).await;
        let stands_still = async |first: usize, second: usize| {
            let key = format!("{first}, {second}");
            let (slow, insert, late, other, line) = &lines[second % 8];
            let complete = async || {
                let start = number();
                let opened = near.open("job", &key, &Value::Null, start, LONG, false);
                let run = opened.await.expect("no run").run;
                let ending = Ending::Completed(Value::Null);
                let left = near.finish(run, start, &ending, &[]).await;
                assert_eq!(undone(left.expect("no answer")), [""; 0]);
            };
            let delete = async |round: i32| {
                let old = doc! { "key": &key, "state": "completed", "round": { "$lte": round } };
                runs.delete_many(old).await.expect("no answer");
            };
            complete().await;
            insert.hold();
            let mut one = pin!(slow.again("job", &key));
            tokio::select! {
                _ = &mut one => panic!("its write is held"),
                () = insert.holds() => {}
            }
            for _ in 0..2 {
                near.again("job", &key).await.expect("it is completed");
                complete().await;
            }
            delete(2).await;
            late.end_after(first, End::Frozen);
            insert.go();
            let one_first = tokio::select! {
                begun = &mut one => Some(begun),
                () = late.frozen() => None,
            };
            line.end_after(second, End::Frozen);
            let mut two = pin!(other.again("job", &key));
            let two_first = tokio::select! {
                begun = &mut two => Some(begun),
                () = line.frozen() => None,
            };
            delete(3).await;
            late.thaw();
            let has_more = (one_first.is_none(), two_first.is_none());
            let one = match one_first {
                Some(begun) => begun,
                None => one.await,
            };
            line.thaw();
            let two = match two_first {
                Some(begun) => begun,
                None => two.await,
            };
            if one.is_ok() || two.is_ok() {
                let open = runs.count_documents(doc! { "key": &key, "state": "open" });
                let open = open.await.expect("no answer");
                assert_eq!(open, 1, "{key}: {one:?}, {two:?}");
            }
            has_more
        };
        each_twice(8, stands_still).await;
    });
}

/// A start finds no run, and is slow with it. Meanwhile others make it, complete it, begin it anew and delete the first
/// round, and perhaps the second one is completed as well. What the slow one has seen is long over, so it takes the round
/// that there is.
#[test]
fn r5_a_start_that_is_late_makes_no_round_beside_the_last_one() {
    run(database(), async |db: &MongoDb| {
        let store = db.process().await;
        for is_completed in [false, true] {
            // The first request with this word makes the run.
            let (client, line) = db.line("params").await;
            let slow = db.store_of(&client);
            let late = async move {
                let opened = slow.open("job", "key", &Value::Null, number(), LONG, false);
                opened.await.expect("no answer")
            };
            line.hold();
            let late = tokio::spawn(late);
            line.holds().await;
            completed(db).await;
            store.again("job", "key").await.expect("it is completed");
            let deleted = store.delete(Duration::ZERO).await;
            assert_eq!(deleted.expect("no answer"), 1);
            let open = open_runs(&store).await;
            assert_eq!((open.len(), open[0].1), (1, 2));
            if is_completed {
                completed(db).await;
            }
            line.go();
            let late = late.await.expect("no end");
            assert_eq!(late.run, open[0].0);
            let is_over = matches!(late.state, RunState::Completed(_));
            assert_eq!(is_over, is_completed);
            let left = open_runs(&store).await;
            assert_eq!(left.is_empty(), is_completed, "{left:?}");
            store.abandon("job", "key").await.ok();
            store.delete(Duration::ZERO).await.expect("no answer");
        }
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

/// A call wants a part, and is slow with it. When it comes to the part, somebody has begun to end the step, or the one
/// around it, and has looked already for what is not done. So the call must not get the part: what it saves would stand
/// beside the failure.
#[test]
fn r4_a_late_call_gets_no_part_of_a_step_that_is_being_ended() {
    run(database(), async |db: &MongoDb| {
        let store = db.process().await;
        for of_an_inner_one in [false, true] {
            db.set_version(None).await;
            store.prepare().await.expect("no collections");
            let (at, start) = one_part(&store).await;
            let mut wanted = at.clone();
            if of_an_inner_one {
                wanted.step = "step[0] > inner".into();
                let around = own(&store, &at, start, LONG).await;
                let split = store.split(&wanted, start, &[Value::Null], Some(&around), &[], &[]);
                split.await.expect("no part");
                store.release(around.owner).await.expect("no answer");
            }
            let (client, part) = db.line(on!("findAndModify", part)).await;
            let slow = db.store_of(&client);
            part.hold();
            let late =
                tokio::spawn(
                    async move { slow.take(&wanted, start, number(), LONG, &[], &[]).await },
                );
            part.holds().await;

            let step = doc! { "step": &*at.step };
            let begun = doc! { "$set": { "closing": "it is broken" } };
            let begun = db.of("batchwright_step").update_one(step, begun).await;
            assert_eq!(begun.expect("no step").matched_count, 1);
            // Only the calls that note the failure after the parts have no owner any more have this word.
            let (client, failure) = db.line("$and").await;
            let far = db.store_of(&client);
            failure.hold();
            let of = at.clone();
            let ends = tokio::spawn(async move { far.fail(&of, start, "", &[]).await });
            failure.holds().await;
            part.go();
            let late = late.await.expect("no end").expect("no answer");
            assert_eq!(late, Take::Wait, "inside: {of_an_inner_one}");
            failure.go();
            let ended = timeout(SOON, ends).await.expect("no end");
            ended.expect("no end").expect("the step cannot be ended");
            let done = store.done(&at).await.expect("no answer");
            let done = done.expect("it is over");
            assert_eq!(done.failure.as_deref(), Some("it is broken"));
        }
    });
}

/// The same when it has the part already, and looks once more whether somebody ends the step. By then the step has ended.
#[test]
fn r4_a_late_call_gets_no_part_of_a_step_that_has_ended() {
    run(database(), async |db: &MongoDb| {
        let near = db.process().await;
        let (at, start) = one_part(&near).await;
        let words = [on!("findAndModify", part), on!("find", step)];
        let (client, [part, step]) = db.lines(words).await;
        let slow = db.store_of(&client);
        part.hold();
        let late = slow.take(&at, start, number(), LONG, &[], &[]);
        let ends = async {
            part.holds().await;
            step.hold();
            part.go();
            step.holds().await;
            let ended = near.fail(&at, start, "it is broken", &[]).await;
            ended.expect("the step cannot be ended");
            step.go();
        };
        let (late, ()) = join(late, ends).await;
        assert_eq!(late.expect("no answer"), Take::Wait);
    });
}

/// Somebody asks what a step came to, and has the sums of its parts when another process ends it. Whoever hears of the
/// failure also hears of everything that was saved or in doubt before it.
#[test]
fn r4_whoever_hears_that_a_step_has_failed_gets_its_last_counts() {
    run(database(), async |db: &MongoDb| {
        let store = db.process().await;
        let (at, start) = one_part(&store).await;
        let claim = own(&store, &at, start, LONG).await;
        let mut counts = Counts::default();
        (counts.read, counts.written) = (3, 3);
        let save = Save {
            seq: 1,
            counts,
            sending: Some(json!({ "maybe": [4, 5] })),
            ..Save::default()
        };
        let (client, [lease, step]) = db.lines(["batchwright_lease", "batchwright_step"]).await;
        let (slow, of) = (db.store_of(&client), at.clone());
        lease.hold();
        let asked = tokio::spawn(async move { slow.done(&of).await });
        lease.holds().await;
        step.hold();
        lease.go();
        step.holds().await;

        let tx = store.begin(&claim).await.expect("no transaction");
        let saved = store.commit(tx, &claim, &save).await;
        saved.expect("the owner can save");
        let failed = store.fail(&at, start, "it is broken", &[]).await;
        failed.expect("the step cannot be ended");
        step.go();
        let done = asked.await.expect("no end").expect("no answer");
        let done = done.expect("it is over");
        assert_eq!(done.failure.as_deref(), Some("it is broken"));
        counts.in_doubt = 2;
        assert_eq!(done.counts, counts);
    });
}

/// Two processes end the same step, and both record what was sent. One of them stands still before the item of the first part, and the other
/// one behind it. So each has one item in the table, and they are in the order of their parts all the same.
#[test]
fn r22_two_who_record_the_same_items_keep_their_order() {
    run(database(), async |db: &MongoDb| {
        let store = db.process().await;
        let (at, start) = parts(&store, 2).await;
        for item in [3, 4] {
            let claim = own(&store, &at, start, LONG).await;
            let sends = Save {
                seq: 1,
                sending: Some(json!({ "maybe": [item] })),
                ..Save::default()
            };
            let tx = store.begin(&claim).await.expect("no transaction");
            let saved = store.commit(tx, &claim, &sends).await;
            saved.expect("it is the owner");
        }
        let (client, records) = db.line("batchwright_reject").await;
        let one = db.store_of(&client);
        let (client, counts) = db.line("in_doubt").await;
        let other = db.store_of(&client);
        let mut one = pin!(one.fail(&at, start, "it is broken", &[]));
        let mut other = pin!(other.fail(&at, start, "it is broken", &[]));
        records.hold();
        tokio::select! {
            _ = &mut one => panic!("it has something to record"),
            () = records.holds() => {}
        }
        // Until there is another time on the clock of the server.
        sleep(SHORT / 10).await;
        counts.hold();
        tokio::select! {
            _ = &mut other => panic!("it has something to record"),
            () = counts.holds() => {}
        }
        records.go();
        one.await.expect("the step cannot be ended");
        counts.go();
        other.await.expect("the step cannot be ended");
        let recorded = store.rejects(at.run, 0, 10).await.expect("no answer");
        let recorded: Vec<_> = recorded
            .iter()
            .map(|item| (item.part, &item.position))
            .collect();
        assert_eq!(recorded, [(0, &json!(3)), (1, &json!(4))]);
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
                    assert_eq!(store.cause(&*e), Some(Cause::Data), "{e}");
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
                let split = far.split(&load, start, &[Value::Null], Some(&around), &[], &[]);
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
            assert_eq!(undone(left.expect("the start cannot end")), [""; 0]);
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
    let split = near.split(&before, start, &[], None, &[], &[]).await;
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
        let beat = near.beat(start, LONG, &[(slow.owner, LONG)]).await;
        let lost = beat.expect("no answer").lost;
        assert_eq!(lost, [0; 0], "nobody has the part");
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
    let split = near.split(&before, start, &[], None, &[], &[]).await;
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
        let split = near.split(&at, start, &[json!(3)], None, &[], &[]).await;
        split.expect("no step");
        assert_eq!(own(&near, &at, start, LONG).await.input, json!(3));
    });
}

/// The same, and in its place there is another one by then, which has other parts. Perhaps somebody was about to end the first one. The
/// second one has its own parts, and nobody ends it.
#[test]
fn r10_a_split_in_the_place_of_one_that_a_failover_takes_back_has_its_own_parts() {
    run(database(), async |db: &MongoDb| {
        for closing in [false, true] {
            let its = Named::new(db, &format!("{closing}")).await;
            let steps = db.of("batchwright_step");
            let mut first = undecided(its.run, its.start, "a", "b");
            first.extend(doc! { "parts": 0, "inputs": [] });
            if closing {
                first.insert("closing", "it is broken");
            }
            steps.insert_one(first).await.expect("no step");
            let mut second = undecided(its.run, its.start, "a", "b");
            second.extend(doc! { "parts": 2, "inputs": ["3", "3"] });
            let (client, lines) = db.lines(["batchwright_step", "majority"]).await;
            let far = db.store_of(&client);
            lines[0].hold();
            let failover = fail_over(&lines, async || {
                let gone = steps.delete_one(doc! { "run": its.run, "step": "a" }).await;
                assert_eq!(gone.expect("no answer").deleted_count, 1);
                steps.insert_one(second).await.expect("no step");
            });
            let (taken, ()) = join(its.take(&far, "a"), failover).await;
            let first = match taken {
                Take::Part(claim) => claim,
                Take::Wait => own(&far, &its.at("a"), its.start, LONG).await,
                other => panic!("the step is there: {other:?}"),
            };
            let second = own(&its.near, &its.at("a"), its.start, LONG).await;
            assert_eq!((first.input, second.input), (json!(3), json!(3)));
        }
    });
}

/// A run was given up, and a failover takes that back right when somebody wants to begin it anew and looks for that. So its owner goes
/// on. After that it is given up once more, by somebody who dies before the owner is told. The next call does that.
#[test]
fn r5_a_run_that_was_given_up_twice_is_left_after_the_second_time() {
    run(database(), async |db: &MongoDb| {
        let near = db.process().await;
        let (at, start) = one_part(&near).await;
        let mut claim = own(&near, &at, start, LONG).await;
        let runs = db.of("batchwright_run");
        let set = async |state: &str| {
            let set = doc! { "$set": { "state": state, "ended_at": DateTime::now() } };
            let set = runs.update_one(doc! { "_id": at.run }, set).await;
            assert_eq!(set.expect("no answer").modified_count, 1);
        };
        set("abandoned").await;
        // First it looks for those whose owners were not told. That is the same request on both lines.
        let (client, [durable, looks]) = db.lines(["majority", "left"]).await;
        let far = db.store_of(&client);
        let lines = [looks, durable];
        lines[0].hold();
        let failover = fail_over(&lines, async || set("open").await);
        let (begun, ()) = join(far.again("job", "key"), failover).await;
        begun.expect_err("a run that is open was begun anew");
        let saved = save(db, &near, &mut claim, 1).await;
        saved.expect("nobody has given it up");
        set("abandoned").await;
        near.again("job", "key").await.expect("it was given up");
        let saved = save(db, &near, &mut claim, 2).await;
        saved.expect_err("the run has begun anew");
    });
}

/// The same for the end of a run. Most members do not have that yet when somebody wants to begin the run anew, and a failover takes it back.
/// The run is open after that, and its owners go on.
#[test]
fn r5_a_run_whose_end_a_failover_takes_back_is_not_begun_anew() {
    run(database(), async |db: &MongoDb| {
        one_part(&db.process().await).await;
        let (over, primary) = db.over_primary().await;
        let far = over.process().await;
        primary.keeps(db, Keeps::Unsure).await;
        let runs = db.of("batchwright_run");
        let set = async |state: &str| {
            let set = doc! { "$set": { "state": state } };
            let set = runs.update_one(doc! {}, set).await;
            assert_eq!(set.expect("no answer").modified_count, 1);
        };
        set("completed").await;
        let failover = async {
            sleep(SHORT).await;
            set("open").await;
            primary.tells().await;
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
        assert_eq!(error.kind(), ErrorKind::Unavailable);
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
    let refused = refused.expect_err("nobody said a word");
    assert_eq!(refused.kind(), ErrorKind::Misuse);
    assert!(refused.to_string().contains("loadBalanced"), "{refused}");
}

/// The error is one of this crate, with the words of the driver behind it. Nobody gets further by starting again later.
#[tokio::test]
async fn r31_an_address_that_is_none_is_refused() {
    let refused = Mongo::connect("localhost/shop", "shop").await;
    let refused = refused.expect_err("nobody said a word");
    assert_eq!(
        (refused.kind(), &*refused.to_string()),
        (
            ErrorKind::Misuse,
            "the address of the database cannot be read"
        )
    );
    assert!(
        format!("{refused:?}").contains("connection string"),
        "{refused:?}"
    );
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
            let left = store.finish(at.run, start, &end, &[]).await;
            assert_eq!(undone(left.expect("the run is not completed")), [""; 0]);
            let left = leases.count_documents(doc! {}).await.expect("no answer");
            assert_eq!(left, 0, "after {call} calls");
        }
    });
}

/// The owner of a part has died between its last save and the end of its lease, so that this is still there. An operator who looks at
/// the steps only reads: a user that may not write in this database gets the same answer.
#[test]
fn r33_whoever_looks_at_the_steps_changes_nothing() {
    run(database(), async |db: &MongoDb| {
        let store = db.process().await;
        let (at, start) = one_part(&store).await;
        let mut claim = own(&store, &at, start, LONG).await;
        let leases = db.of("batchwright_lease");
        let left = leases.find_one(doc! {}).await.expect("no answer");
        let left = left.expect("there is no lease");
        let saved = save_and(db, &store, &mut claim, 1, true).await;
        saved.expect("it was not saved");
        leases.insert_one(&left).await.expect("it is not back");
        let steps = store.steps(at.run).await.expect("no steps");
        assert_eq!((steps[0].done, steps[0].owned), (1, 0));
        let left = leases.count_documents(doc! {}).await.expect("no answer");
        assert_eq!(left, 1, "`steps` has deleted a row");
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
        // has it back by now, and somebody else uses all that it has.
        sleep(SHORT).await;
        let used = join_all((0..8).map(async |_| client.start_session().await)).await;
        assert!(used.iter().all(Result::is_ok), "no session");
        let mut tx = old.begin(&claim).await.expect("no transaction");
        db.lock_part(&mut tx).await;
        line.go();
        sleep(SHORT).await;
        // The server would end it as well, but only after a minute.
        let new = timeout(SOON, own(&near, &at, start, LONG)).await;
        let mut new = new.expect("the next owner waits for a transaction that it cannot find");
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
            assert_eq!(far.cause(&*lost), Some(Cause::Passing), "{lost}");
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
        assert_eq!(store.cause(&error), Some(cause), "{code}: {error}");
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
        assert_eq!(store.cause(&error), Some(cause), "{label}: {error}");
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
        let slow = join_all((0..5).map(|_| store.beat(slow, LONG, &[])));
        let others = async {
            sleep(SHORT).await;
            let beat = timeout(SOON, store.beat(quick, LONG, &[])).await;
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

/// 3 is there already. The function returns what the server says to each item, and the server has ended the transaction with the first
/// error. So the item is found in another way, as with `write`, and nobody tries the same until the time for it is over.
#[test]
fn r21_an_item_that_the_server_refuses_is_set_aside_with_single_results() {
    run(database(), async |db: &MongoDb| {
        let store = db.process().await;
        let rows = store.client().database(&db.name);
        let rows = rows.collection::<Document>("rows");
        let there = rows.insert_one(doc! { "_id": 3_i64 }).await;
        there.expect("the row cannot be written");
        let work = async |cx: Cx<MongoTx>| {
            let items = cx.step("step").read(records(1..=5)).max_rejects(5);
            let write = async |tx: &mut MongoTx, items: &[i64]| {
                let mut results = vec![];
                for n in items {
                    let insert = rows.insert_one(doc! { "_id": n });
                    let written = insert.session(&mut **tx).await;
                    results.push(written.map(drop).map_err(Into::into));
                }
                Ok(results)
            };
            Ok(items.write_each(write).await?)
        };
        let job = Job::new("job", 1).patience(Duration::from_secs(5));
        let done = job.run(&store, work).await;
        let counts = done.expect("only 3 is there already").value;
        assert_eq!((counts.written, counts.rejected), (4, 1));
    });
}
