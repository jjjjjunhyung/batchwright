//! The checks of `batchwright_testkit::conformance` on MongoDB, and what an error of it means.
//!
//! `BATCHWRIGHT_MONGODB` is the address of a replica set in which the tests make databases of their
//! own. The server keeps the files of a removed database for some minutes, about 2,000 for one run of
//! all tests. So leave pauses if you run them many times, or its memory runs out.

use batchwright::mongodb::{Mongo, MongoTx};
use batchwright::store::{
    Cause, Claim, CommitError, Counts, Ending, Fut, Save, Settled, StepId, Store, Take,
};
use batchwright::{Cx, ErrorKind, Job, Part, Result};
use batchwright_testkit::conformance;
use batchwright_testkit::conformance::{
    Database, Line, Remote, assert_causes, new_name, run, server,
};
use batchwright_testkit::records::records;
use futures_util::TryStreamExt;
use futures_util::future::join;
use mongodb::bson::{Bson, DateTime, Document, doc};
use mongodb::error::{CommandError, Error};
use mongodb::options::{
    Acknowledgment, ClientOptions, ServerAddress, ServerMonitoringMode, WriteConcern,
};
use mongodb::{Client, ClientSession, Collection, IndexModel};
use serde::Serialize;
use serde_json::{Value, json};
use std::any::Any;
use std::sync::atomic::{AtomicI64, Ordering::Relaxed};
use std::time::Duration;
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, timeout};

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
            Bson::Document(row).into_relaxed_extjson()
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
        let few = format!("{}{and}maxPoolSize=2", self.address);
        let store = Mongo::connect(&few, &self.name).await.expect("no store");
        let slow = store.client().database(&self.name).collection("slow");
        slow.insert_one(doc! {}).await.expect("no row");
        let mut used = JoinSet::new();
        for _ in 0..2 {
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
            sleep(SHORT).await;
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
            if let Ok(released) = timeout(SHORT * 2, store.release(claim.owner)).await {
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
        let late = timeout(SHORT * 5, late).await;
        assert!(late.is_err(), "the first call was not held up: {late:?}");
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
        let opened = maker.open("job", "key", &Value::Null, start).await;
        let run = opened.expect("no run").run;
        let step = "step".into();
        let at = StepId { run, step };
        making.hold();
        let split = maker.split(&at, start, &[Value::Null], None, &[]);
        let split = timeout(SHORT * 5, split).await;
        assert!(split.is_err(), "the lease was not held up: {split:?}");
        taking.hold();
        let late = slow.take(&at, start, owner, LONG, &[], &[]);
        let late = timeout(SHORT * 5, late).await;
        assert!(late.is_err(), "the first call was not held up: {late:?}");
        let taken = old.take(&at, start, owner, SHORT, &[], &[]).await;
        let Ok(Take::Part(mut claim)) = taken else {
            panic!("the part is free, but `take` says {taken:?}");
        };
        let saved = save(db, &old, &mut claim, 1).await;
        saved.expect("the owner cannot save");
        sleep(SHORT * 2).await;

        line.hold();
        let goes_on = async {
            while lease()
                .await
                .is_some_and(|its| its.get_i64("owner") == Ok(owner))
            {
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
            sleep(SHORT * 5).await;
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
            sleep(SHORT).await;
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

/// Somebody gives the run up, and is slow with it. A late call with the number of the owner takes the part once more in
/// between. So the owner goes on in another session, gives the part back, and the program goes on with something else.
#[test]
fn r11_a_session_is_kept_while_somebody_gives_the_run_up() {
    run(database(), async |db: &MongoDb| {
        let old = db.store_of(&db.client);
        let (at, start) = one_part(&old).await;
        let mut claim = own(&old, &at, start, LONG).await;
        let saved = save(db, &old, &mut claim, 1).await;
        saved.expect("the owner cannot save");
        let lease = async || {
            let lease = db.of("batchwright_lease").find_one(doc! {}).await;
            let lease = lease.expect("no answer").expect("no lease");
            (
                lease.get_i64("owner").unwrap(),
                lease.get_i64("turn").unwrap(),
            )
        };
        let (_, turn) = lease().await;

        // This one has seen that the run is open, and comes as far as the lease.
        let part = "findAndModify\0\u{11}\0\0\0batchwright_part";
        let (client, [step, part]) = db.lines(["batchwright_step", part]).await;
        let (slow, owner) = (db.store_of(&client), claim.owner);
        step.hold();
        part.hold();
        let late = tokio::spawn(async move {
            let _ = slow.take(&at, start, owner, LONG, &[], &[]).await;
        });
        sleep(SHORT).await;
        // And this one waits before it looks for the sessions, and before it ends what runs in them.
        let (client, [look, kill]) = db.lines(["$exists", "killSessions"]).await;
        let far = db.store_of(&client);
        look.hold();
        kill.hold();
        let given_up = tokio::spawn(async move { far.abandon("job", "key").await });
        while lease().await.0 == owner {
            sleep(SHORT / 10).await;
        }
        step.go();
        while lease().await.1 == turn {
            sleep(SHORT / 10).await;
        }
        late.abort();
        let saved = save(db, &old, &mut claim, 2).await;
        saved.expect("the owner cannot save");
        look.go();
        sleep(SHORT).await;
        let released = old.release(owner).await;
        released.expect("the part cannot be given back");
        let mut other = db.other_transaction(&db.client, 3).await;
        kill.go();
        let given_up = given_up.await.expect("no end");
        given_up.expect("the run cannot be given up");
        let committed = other.commit_transaction().await;
        committed.expect("whoever gave the run up has ended a transaction of the program");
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
            sleep(SHORT * 3).await;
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
        let begun = timeout(SHORT * 5, store.begin(&claim)).await;
        assert!(begun.is_err(), "the request was not held up");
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
            sleep(SHORT).await;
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
            let admin = tx.client().database("admin");
            let commit = admin.run_command(doc! { "commitTransaction": 1 });
            let ended = commit.session(&mut *tx).await;
            ended.expect("the function cannot commit");
            line.hold();
            let save = Save {
                seq: 1,
                ..Save::default()
            };
            let answer = match call {
                "check" => timeout(20 * SHORT, store.check(&mut tx, &claim)).await,
                _ => timeout(20 * SHORT, store.commit(tx, &claim, &save)).await,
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
        let ended = timeout(SHORT * 25, client.shutdown()).await;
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
            let late = async {
                if is_cut_off {
                    sleep(SHORT * 6).await;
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
                sleep(SHORT * 2).await;
                let (_, start) = one_part(&near).await;
                let mut claim = own(&near, &at, start, LONG).await;
                let begun = near.begun(at.run, "step[0] > ").await;
                assert_eq!(begun.expect("no steps"), [""; 0]);
                let saved = save_and(db, &near, &mut claim, 1, true).await;
                saved.expect("the next owner cannot save");
                line.go();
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
        sleep(SHORT).await;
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
    let taken = timeout(SHORT * 10, taken).await;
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
            sleep(SHORT).await;
            let goes_on = async {
                sleep(SHORT).await;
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

/// No server is needed to see that.
#[tokio::test]
async fn r30_an_address_with_a_load_balancer_is_refused() {
    let refused = Mongo::connect("mongodb://localhost/?loadBalanced=true", "shop").await;
    let refused = refused.expect_err("nobody said a word").to_string();
    assert!(refused.contains("loadBalanced"), "{refused}");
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
            sleep(SHORT).await;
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
        let saved = timeout(SHORT * 25, saved).await;
        for tx in frozen {
            old.rollback(tx).await;
        }
        saved.expect("the new owner waits for a transaction of the old one");

        let (client, line) = db.line("killSessions").await;
        let operator = db.store_of(&client);
        line.hold();
        let parts = db.of("batchwright_part");
        let abandon = timeout(SHORT * 25, operator.abandon("job", "key"));
        let freeze = async {
            sleep(SHORT).await;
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
