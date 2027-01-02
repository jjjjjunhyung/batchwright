//! Keeps the runs of jobs in MongoDB. Needs the feature `mongodb`.
//!
//! It needs transactions, so a replica set or a sharded cluster, but [not one behind a load
//! balancer](Mongo::connect). The values that a split returns are stored in one document, so all of them
//! together can have up to 16 MB.
//!
//! ```no_run
//! use batchwright::{Cx, Job, Result};
//! use batchwright::mongodb::{Mongo, MongoTx};
//! use mongodb::bson::{Document, doc};
//!
//! async fn job(cx: Cx<MongoTx>, orders: mongodb::Collection<Document>) -> Result<()> {
//!     cx.step("old orders").tx(async |tx| {
//!         orders.delete_many(doc! { "day": "2025-12-27" }).session(&mut **tx).await?;
//!         Ok(())
//!     }).await?;
//!     Ok(())
//! }
//!
//! # async fn start() -> Result<()> {
//! let store = Mongo::connect("mongodb://localhost/?replicaSet=rs", "shop").await?;
//! store.prepare().await?; // creates the collections, if they are not there
//! let orders = store.client().database("shop").collection("orders");
//! let report = Job::new("clean-up", "2026-12-27").run(&store, async |cx| job(cx, orders).await).await?;
//! println!("{report:?}");
//! # Ok(()) }
//! ```
//!
//! # Reading a collection
//!
//! [`documents`] reads a collection in the order of its `_id`, or of another key.
//!
//! With a query of your own for [`pages`](crate::pages) mind that the `_id`s of one collection can have several types. MongoDB sorts
//! all of them, but `{ "_id": { "$gt": last } }` only finds those of the same type as `last`. So the pages end too early, and nobody
//! notices. This one finds all of them, as `documents` does:
//!
//! ```no_run
//! use batchwright::pages;
//! use futures_util::TryStreamExt;
//! use mongodb::bson::{Bson, Document, doc};
//!
//! # fn source(orders: mongodb::Collection<Document>) -> impl batchwright::Source {
//! let orders = pages("_id", move |last: Option<Bson>| {
//!     let orders = orders.clone();
//!     async move {
//!         let after = match last {
//!             Some(last) => doc! { "$expr": { "$gt": ["$_id", { "$literal": last }] } },
//!             None => doc! {},
//!         };
//!         let page = orders.find(after).sort(doc! { "_id": 1 }).limit(1000).await?;
//!         Ok(page.try_collect().await?)
//!     }
//! }, |order: &Document| order["_id"].clone());
//! # orders }
//! ```
//!
//! MongoDB 6.0 and newer go straight to the place in the index with it. 4.4 looks through all that comes before it, for
//! each page. An `Int64` that fits into an `Int32` comes back from JSON as one, and such a key is refused. So make it
//! one before that. MongoDB takes both for the same number.

mod documents;
mod errors;

use crate::progress::Times;
use crate::store::{
    Beat, Cause, Claim, CommitError, Counts, Done, Ending, FileInfo, Finished, Fut, HUNDRED_YEARS,
    Opened, Other, Reject, RejectInfo, Room, Rooms, RunInfo, RunQuery, RunState, Save, Settled,
    StartInfo, StepId, StepInfo, Store, TAKEN_OUT, Take, Totals, Unfinished, VANISHED_LIMIT, Work,
    WorkInfo, check_note, host, left_in_doubt, limited, noted_file, unknown_state,
};
use crate::{BoxError, Error, ErrorKind, Result};
pub use documents::{DocumentKey, Documents, DocumentsReader, documents};
pub(crate) use errors::cause;
use errors::{error, there_already};
use futures_util::TryStreamExt;
use futures_util::future::{join, join3};
use mongodb::bson::{Bson, DateTime, Document, doc};
use mongodb::error::{ErrorKind as ErrorKindOf, TRANSIENT_TRANSACTION_ERROR};
use mongodb::options::{
    ClientOptions, CollectionOptions, IndexOptions, ReadConcern, ReadPreference, ReturnDocument,
    SelectionCriteria, TransactionOptions, WriteConcern,
};
use mongodb::{Client, ClientSession, Collection, IndexModel};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::error::Error as StdError;
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicI64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime};

/// The version of the collections this crate works with.
const VERSION: i32 = 2;

/// How much was added to them since 0.1.0, which this crate needs all of.
const ADDITIONS: i32 = 1;

/// How many leases are looked at together to find a part to take.
const SOME: usize = 100;

/// How many rows are written at once.
const ROWS: usize = 1000;

/// How many connections a client has beside those for the functions of the job. One of them is for what a function writes about
/// items that were sent, if there is no other. So the engine always has one for its calls.
const SPARE: u32 = 2;

/// How many bytes the inputs of a split can have. A document can have 16 MB, and there is more in it.
const LARGEST: usize = (16 << 20) - 100_000;

/// Runs in MongoDB.
///
/// If another process takes a part from this one, that process ends what runs in the session of its last
/// transaction, and may do so late. This process does the same when it does not know whether a transaction of its
/// own has ended, and such a call can arrive late as well if it got no answer. The driver would use the session for
/// something else by then, so `Mongo` keeps it, which takes about a kilobyte for each such part. So have one `Mongo`
/// for as long as the program uses its client. Once the last clone is dropped, such a call can end whatever else the
/// program does. [`Client::shutdown`] waits for all sessions, so drop the `Mongo` and its clones before you call it.
#[doc(alias = "MongoDB")]
#[derive(Debug, Clone)]
pub struct Mongo {
    client: Client,
    /// For the heartbeat, because a job can use up the connections of the other one.
    own: Client,
    database: String,
    sessions: Arc<Mutex<Sessions>>,
    /// For the transactions in which a function of the job works. None if nobody knows how many connections there are.
    rooms: Option<Rooms>,
}

/// The sessions that our transactions were in. The lease of a part names the last one of its owner, so that others
/// can end what runs in it: whoever takes the part, gives its run up, or looks up what became of a commit. If the
/// driver had the session back by then, it could be somebody else's work. So it does not get one back before it is
/// sure that nobody has done so, and that nobody will.
///
/// The `turn` of the lease tells. It is another one whenever somebody takes the part. A session is only used under
/// one `turn`, and only written into a lease that has it. Whoever ends what runs in it changes the `turn` first, or
/// has taken all leases of the run from their owners, and then none of them begins anything any more. So a session is
/// free once its owner gives the part back, if the lease has its `turn` until then. This process also ends what runs
/// in its own sessions if it is unsure of them, and then every such call has to be over as well. Its owner does not wait
/// for that. If a late one ends its next transaction, that is tried again. Nobody else hears of it, because a start only
/// ends what its own owners have left open.
///
/// The other way round, a lease names a session for as long as something may be open in it. So its name goes away
/// only together with the owner, and only if everything in it is over.
#[derive(Debug, Default)]
struct Sessions {
    /// Under which `turn` an owner has its part. The part is given by the `_id` of its lease.
    turns: HashMap<(i64, String), Turn>,
    /// Nobody knows whether the end of their transactions arrived, so these may still be open. They stay here until it
    /// is sure that they are not. Each time a session comes here it gets another number.
    unsure: HashMap<i64, Unsure>,
    /// For the next transactions under the same `turn`. Those of a part that somebody else has taken stay,
    /// because nobody knows when that one has ended what runs in them.
    ended: HashMap<i64, Vec<ClientSession>>,
    /// Our own calls that end what runs in sessions, with the numbers of these. One that was cut off stays,
    /// because it can still arrive at any time.
    calls: HashMap<i64, Vec<Document>>,
}

/// One of `calls`.
#[derive(Debug)]
struct Call {
    number: i64,
    sessions: Vec<Document>,
}

#[derive(Debug, Clone, Copy, Default)]
struct Turn {
    number: i64,
    /// The start that the owner works for.
    start: i64,
    /// The owner gives the part back, and begins nothing under this `turn` any more.
    is_over: bool,
}

#[derive(Debug)]
struct Unsure {
    start: i64,
    owner: i64,
    turn: i64,
    session: ClientSession,
}

impl Sessions {
    /// An owner has its part under this `turn`.
    fn has_turn(&mut self, start: i64, owner: i64, lease: &str, number: i64) {
        let turn = Turn {
            number,
            start,
            is_over: false,
        };
        self.turns.insert((owner, lease.into()), turn);
    }

    /// The `turn` under which an owner has its part, as far as we know, and the session that it has used under this one. It
    /// goes on in the same one, because a late request can still write this name into the lease, and would hide another
    /// one. No lease with an owner has the `turn` 0. None if the owner gives the part back.
    fn next(&mut self, claim: &Claim) -> Option<(Turn, Option<ClientSession>)> {
        let its = (claim.owner, id(&claim.at, claim.part));
        let turn = self.turns.get(&its).copied().unwrap_or_default();
        if turn.is_over {
            return None;
        }
        let session = self.ended.get_mut(&turn.number).and_then(Vec::pop);
        Some((turn, session))
    }

    fn has_ended(&mut self, turn: i64, session: ClientSession) {
        self.ended.entry(turn).or_default().push(session);
    }

    /// Notes a call that ends what runs in these sessions.
    fn call(&mut self, sessions: Vec<Document>) -> Call {
        let number = random();
        self.calls.insert(number, sessions.clone());
        Call { number, sessions }
    }

    /// The same for what may still be open of these transactions, with their numbers in `unsure`. None if there is nothing.
    /// This is one step, because another task can end the same: before the call is noted it could give a session back, and
    /// the call would end what runs there by then.
    fn call_unsure(&mut self, these: impl Fn(&Unsure) -> bool) -> Option<(Call, Vec<i64>)> {
        let its = self.unsure.iter().filter(|(_, its)| these(its));
        let its = its.map(|(number, its)| (*number, its.session.id().clone()));
        let (numbers, sessions): (Vec<_>, Vec<_>) = its.unzip();
        (!numbers.is_empty()).then(|| (self.call(sessions), numbers))
    }

    /// Nothing is open in these any more.
    fn are_sure(&mut self, numbers: &[i64]) {
        for number in numbers {
            if let Some(its) = self.unsure.remove(number) {
                self.has_ended(its.turn, its.session);
            }
        }
    }

    /// Whether this is one of ours, and what ran in it has ended.
    fn knows(&self, session: &Document) -> bool {
        let mut ended = self.ended.values().flatten();
        ended.any(|its| its.id() == session)
    }

    /// The owner gives its part back. Returns the sessions in which everything is over, and it stays like that.
    fn leave(&mut self, owner: i64) -> Vec<Document> {
        let its = self.turns.iter_mut().filter(|(its, _)| its.0 == owner);
        let mut over = vec![];
        for (_, turn) in its {
            turn.is_over = true;
            let ended = self.ended.get(&turn.number).into_iter().flatten();
            over.extend(ended.map(|session| session.id().clone()));
        }
        over
    }

    /// This is how the lease was until its owner has given it back. Now it names none of these sessions any more, so
    /// those that were used under its `turn` are free.
    fn free(&mut self, lease: &Document, over: impl Fn(&Document) -> bool) -> Result<()> {
        let (owner, turn) = (lease.get_i64("owner")?, lease.get_i64("turn")?);
        self.turns.remove(&(owner, lease.get_str("_id")?.into()));
        let called: Vec<_> = self.calls.values().flatten().collect();
        let mut its = self.ended.remove(&turn).unwrap_or_default();
        its.retain(|session| !over(session.id()) || called.contains(&session.id()));
        if !its.is_empty() {
            self.ended.insert(turn, its);
        }
        Ok(())
    }
}

fn lock<T>(sessions: &Mutex<T>) -> MutexGuard<'_, T> {
    sessions.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A transaction of MongoDB. `&mut **tx` is the session that the driver wants.
///
/// MongoDB ends a transaction that takes longer than a minute
/// (`transactionLifetimeLimitSeconds`). It has begun when the function is called, so a function that
/// waits for something slow does that before its step.
///
/// MongoDB also ends one in which a statement fails, for example because a key is there already. A function that
/// ignores such an error has lost its transaction, and everything it does after that fails. To the engine this looks
/// like a transaction that the server has ended for a reason of its own. So the function is called again and again, for
/// two minutes unless [set](crate::Job::patience), and then the step fails. This is how rows that are there already are
/// left out:
///
/// ```no_run
/// # use batchwright::{Result, mongodb::MongoTx};
/// # use mongodb::bson::{Document, doc};
/// # async fn write(orders: mongodb::Collection<Document>, tx: &mut MongoTx, items: &[Document]) -> Result<()> {
/// for item in items {
///     let id = item.get("_id").ok_or("a row without an `_id`")?;
///     let new = doc! { "$setOnInsert": item.clone() };
///     orders.update_one(doc! { "_id": id }, new).upsert(true).session(&mut **tx).await?;
/// }
/// # Ok(()) }
/// ```
///
/// Without the `_id` all of them would be the same row, and only the first one would be written. It is not quite an insert:
/// MongoDB takes the name `a.b` for the field `b` inside of `a`, and puts the fields in the order of their names.
///
/// The function that gets it must not end the transaction, and must not put another session in its place. One that
/// commits it and begins another is not noticed. One that sends `abortTransaction` itself, and does not ask the driver
/// for it, looks as if the server had ended the transaction, so it is called again. Nothing of it is there then. One that
/// sends `commitTransaction` itself and gives up before the answer can be called again, too, although the commit arrives.
#[derive(Debug)]
pub struct MongoTx {
    /// Taken out as soon as it is sure that the transaction has ended.
    session: Option<ClientSession>,
    start: i64,
    owner: i64,
    /// The one of the lease that names the session.
    turn: i64,
    sessions: Arc<Mutex<Sessions>>,
}

impl MongoTx {
    /// Begins a transaction, whatever the client is set to. The driver refuses that as long as there is one.
    async fn begin(&mut self) -> Result<(), mongodb::error::Error> {
        let options = TransactionOptions::builder()
            .read_concern(ReadConcern::snapshot())
            .write_concern(WriteConcern::majority())
            .selection_criteria(primary())
            .build();
        self.start_transaction().with_options(options).await
    }

    /// Whether the function has ended the transaction (R20). If so, there is an empty one now.
    async fn is_over(&mut self) -> bool {
        self.begin().await.is_ok()
    }

    /// It is sure that the transaction has ended.
    fn has_ended(mut self) {
        if let Some(session) = self.session.take() {
            lock(&self.sessions).has_ended(self.turn, session);
        }
    }
}

/// What has become of an open round.
enum Round {
    /// It is the last one.
    Last,
    /// It was below another one, and is the next one now.
    Moved,
    /// It has changed since it was read.
    Changed,
}

/// A part that nobody works on.
struct Free {
    lease: Document,
    /// How often something was saved for it or for a step inside of it.
    saves: i64,
    /// How many owners in a row vanished without having saved anything.
    vanished: i32,
    /// The owner in the row of the part. It is another one than in the lease as long as a new owner
    /// has not come to it.
    last: i64,
}

impl Drop for MongoTx {
    fn drop(&mut self) {
        if let Some(session) = self.session.take() {
            let its = Unsure {
                start: self.start,
                owner: self.owner,
                turn: self.turn,
                session,
            };
            lock(&self.sessions).unsure.insert(random(), its);
        }
    }
}

impl Deref for MongoTx {
    type Target = ClientSession;
    fn deref(&self) -> &ClientSession {
        self.session.as_ref().expect("it is there until the end")
    }
}

impl DerefMut for MongoTx {
    fn deref_mut(&mut self) -> &mut ClientSession {
        self.session.as_mut().expect("it is there until the end")
    }
}

impl Mongo {
    /// Connects, and keeps the runs in this database.
    ///
    /// The client for the job has as many connections as `maxPoolSize` says, or 10. The driver lets a call wait for one
    /// without an end. So at most that many functions less two work in a transaction at the same time, but always one.
    /// The others wait for their turn, however long that takes. A function counts until its transaction ends, also while
    /// it waits for something else. So set `maxPoolSize` if more parts than that are worked on at the same time. The
    /// heartbeat has a client of its own with up to 10 connections. Both only make those that they need.
    ///
    /// So a function that works in a transaction must not wait for another step or job with this store that needs one as
    /// well. If all that work at the same time do this, none of them ends before its
    /// [`stall_limit`](crate::Job::stall_limit) is over. That can be a single one if there are only three connections.
    ///
    /// The second function of a [`send_then`](crate::Reading::send_then) has a connection that nobody else gets, because its
    /// items are sent already. So it only waits for others of its kind.
    ///
    /// Fails if `maxPoolSize` is less than 3, because there is one of each kind: for a function in a transaction, for such a second
    /// function, and for the calls of the engine.
    ///
    /// Fails if the address has `loadBalanced=true`. With it a transaction stays on one connection, and if one of
    /// its calls is cut off, the driver (3.11) takes the late answer for that of the next call, the answer to
    /// that one for the next again, and so on, also after the transaction. But every call of the engine has a
    /// time limit.
    ///
    /// Both are errors of the kind [`Misuse`](ErrorKind::Misuse), and so is an address that cannot be read. Nobody gets further by
    /// trying again.
    pub async fn connect(uri: &str, database: &str) -> Result<Self, Error> {
        let connected = Self::connect_to(uri, database).await;
        connected.map_err(|e| error("connect to the database", e))
    }

    async fn connect_to(uri: &str, database: &str) -> Result<Self> {
        let options = ClientOptions::parse(uri).await;
        let mut options = options.map_err(|e| match *e.kind {
            // It does not get better by itself.
            ErrorKindOf::InvalidArgument { .. } => unreadable(e),
            _ => e.into(),
        })?;
        if options.load_balanced == Some(true) {
            let what = "`loadBalanced=true` does not work, because the driver mixes up answers after a time limit";
            return Err(misuse(what.into()));
        }
        // The driver waits without an end for a new connection that never gets an answer. With two
        // of them, which is what it allows unless set, it would make no others.
        options.max_connecting.get_or_insert(10);
        let connections = *options.max_pool_size.get_or_insert(10);
        let Some(rooms) = connections.checked_sub(SPARE).filter(|rooms| *rooms > 0) else {
            let what = format!(
                "`maxPoolSize={connections}` is not enough. A job needs 3 connections at least: for a function in a \
                 transaction, for what is written about items that were sent, and for the calls of the engine"
            );
            return Err(misuse(what));
        };
        let mut own = options.clone();
        // All runs of the program renew their leases over these.
        (own.max_pool_size, own.min_pool_size) = (Some(10), None);
        let (client, own) = (Client::with_options(options)?, Client::with_options(own)?);
        Ok(Mongo {
            rooms: Some(Rooms::new(rooms as usize)),
            ..Self::with_clients(client, own, database)
        })
    }

    /// Keeps the runs in this database. The second client is for the heartbeat only, so that
    /// a job that uses all connections of the first one does not lose its parts.
    ///
    /// Neither may have `loadBalanced=true`, which [`connect`](Self::connect) refuses. A client does not tell, so
    /// nobody notices it here.
    ///
    /// It does not tell how many connections it has either, so nobody limits here how many functions work in a
    /// transaction at the same time. If they are more than the first client has connections (`maxPoolSize`), and their
    /// statements take long, a call of the engine waits for one longer than its time limit, as if the database did not
    /// answer, and the step fails in the end. So let the pool have two more than parts are worked on at the same time.
    ///
    /// With `strict` in the `ServerApi` of the driver jobs work, but the server refuses to end the transaction that a
    /// process has left open when it died or lost its connection, because the stable API has no `killSessions`. Others,
    /// and [`abandon`](Store::abandon), can have to wait for it for a minute then, which is MongoDB's own limit.
    pub fn with_clients(client: Client, own: Client, database: &str) -> Self {
        Mongo {
            client,
            own,
            database: database.into(),
            sessions: Arc::default(),
            rooms: None,
        }
    }

    /// The client for the job.
    pub fn client(&self) -> &Client {
        &self.client
    }

    /// Creates the collections and their indexes, or adds what is missing. Does nothing if nothing is. So every program can call it before
    /// its first start, also many at the same moment. Fails if the server has no transactions, because it is not in a replica set.
    ///
    /// Jobs can be at work meanwhile, and programs with version 0.1.0 as well. They go on with the collections after that. What a newer
    /// version of the crate has added to stays as it is. Those of version 1, from 0.0.1, are brought up to date as well, and from then on
    /// programs with 0.0.1 are refused.
    ///
    /// The user needs the role `readWrite` of the database. All programs that work on the same runs should have the same user, because the
    /// server lets no other one end a transaction that a dead process has left open.
    ///
    /// ```no_run
    /// # use batchwright::{Result, mongodb::Mongo};
    /// # async fn example() -> Result<()> {
    /// let store = Mongo::connect("mongodb://localhost/?replicaSet=rs", "shop").await?;
    /// store.prepare().await?;
    /// # Ok(()) }
    /// ```
    #[doc(alias("create_collections", "migrate"))]
    pub async fn prepare(&self) -> Result<(), Error> {
        limited(self.prepare_all())
            .await
            .map_err(|e| error("prepare the collections", e))
    }

    async fn prepare_all(&self) -> Result<()> {
        // Some are unique only among the rows of which this is true. An owner has one part, but there can be many without an
        // owner.
        let owned = doc! { "owner": { "$gt": 0_i64 } };
        // Whoever begins a round at the same moment as somebody else, there are never two (R5).
        let open = doc! { "state": "open" };
        let indexes = [
            ("run", true, doc! { "job": 1, "key": 1, "round": 1 }, None),
            ("run", true, doc! { "job": 1, "key": 1 }, Some(open)),
            ("start", false, doc! { "run": 1 }, None),
            ("step", true, doc! { "run": 1, "step": 1 }, None),
            ("step", false, doc! { "run": 1, "ready": 1 }, None),
            (
                "part",
                false,
                doc! { "run": 1, "step": 1, "done": 1, "part": 1 },
                None,
            ),
            ("part", false, doc! { "run": 1, "done": 1 }, None),
            (
                "lease",
                false,
                doc! { "run": 1, "step": 1, "vanished": 1, "part": 1 },
                None,
            ),
            ("lease", true, doc! { "owner": 1 }, Some(owned)),
            (
                "reject",
                false,
                doc! { "run": 1, "step": 1, "part": 1 },
                None,
            ),
            ("work", false, doc! { "run": 1, "start": 1 }, None),
        ];
        self.has_transactions().await?;
        // Those that are newer stay as they are, because something of this can be gone there. In older ones only the numbers are other
        // ones: what is missing in a row counts as empty.
        if self.found().await? > Some((VERSION, ADDITIONS)) {
            return self.version().await;
        }
        // An index makes its collection, so that no transaction has to.
        for (name, unique, keys, only) in indexes {
            let options = IndexOptions::builder()
                .unique(unique)
                .partial_filter_expression(only)
                .build();
            let index = IndexModel::builder().keys(keys).options(options).build();
            self.of(name).create_index(index).await?;
        }
        let up_to_date = doc! { "$max": { "version": VERSION, "additions": ADDITIONS } };
        self.of("version")
            .update_one(doc! { "_id": "tables" }, up_to_date)
            .upsert(true)
            .await?;
        // Every program calls this before each start, and this takes a second for 100,000 runs. So one of them does it each day.
        let day = Duration::from_secs(24 * 60 * 60);
        let is_due = doc! { "_id": "tables", "$expr": { "$lt": ["$swept_at", ago(day)?] } };
        let swept = vec![doc! { "$set": { "swept_at": "$$NOW" } }];
        let swept = self.of("version").update_one(is_due, swept).await?;
        if swept.matched_count == 1 {
            self.forget_works().await?;
        }
        self.version().await
    }

    /// Removes what was noted about starts whose run is not there any more. 0.1.0 does not know these rows when it deletes a run.
    async fn forget_works(&self) -> Result<()> {
        let works = self.of("work");
        loop {
            let gone = [
                doc! { "$group": { "_id": "$run" } },
                doc! { "$lookup": {
                    "from": "batchwright_run", "localField": "_id", "foreignField": "_id", "as": "its",
                    "pipeline": [{ "$project": { "_id": 1 } }],
                } },
                doc! { "$match": { "its": [] } },
                doc! { "$limit": ROWS as i64 },
            ];
            let gone = works.aggregate(gone).read_concern(ReadConcern::local());
            let gone: Vec<_> = gone.await?.try_collect().await?;
            let gone: Vec<_> = gone.iter().filter_map(|run| run.get("_id")).collect();
            if gone.is_empty() {
                return Ok(());
            }
            works.delete_many(doc! { "run": { "$in": gone } }).await?;
        }
    }

    /// Refuses a server that stands alone (R30). All that it says about a transaction is that `retryWrites=false` is
    /// missing, and that does not help.
    async fn has_transactions(&self) -> Result<()> {
        let admin = self.client.database("admin");
        let hello = admin.run_command(doc! { "hello": 1 }).await?;
        if hello.contains_key("setName") || is_text(&hello, "msg", "isdbgrid") {
            return Ok(());
        }
        let what = "this server of MongoDB has no transactions, because it is neither in a replica set nor a router of a \
                    sharded cluster. One server is enough for a replica set: start it with `--replSet rs`, and call \
                    `rs.initiate()` once";
        Err(misuse(what.into()))
    }

    /// The version of the collections and how much was added to them, if there are any.
    async fn found(&self) -> Result<Option<(i32, i32)>> {
        let Some(found) = self.of("version").find_one(doc! {}).await? else {
            return Ok(None);
        };
        let additions = found.get_i32("additions").unwrap_or(0);
        Ok(Some((found.get_i32("version")?, additions)))
    }

    /// Refuses collections that this version does not know, and those in which something is missing. More than this program knows is no
    /// reason (R6).
    async fn version(&self) -> Result<()> {
        let what = match self.found().await? {
            Some((VERSION, additions)) if additions >= ADDITIONS => return Ok(()),
            Some((VERSION, additions)) => format!(
                "the collections of batchwright do not have everything that this program needs. Call `Mongo::prepare`, which \
                 adds it. Programs with an older version can go on meanwhile and after that. They have {additions} additions, \
                 and it needs {ADDITIONS}"
            ),
            None => "there are no collections of batchwright. `Mongo::prepare` creates them".into(),
            Some((found, _)) => {
                let what = match found < VERSION {
                    true => "`Mongo::prepare` brings them up to date",
                    false => "It is too old for them",
                };
                format!(
                    "the collections of batchwright have version {found}, and this program works with {VERSION}. {what}"
                )
            }
        };
        Err(Error::new(ErrorKind::Tables, what).into())
    }

    fn of(&self, name: &str) -> Collection<Document> {
        self.with(&self.client, name)
    }

    /// Whatever the client is set to, ours is read from the primary and survives a failover.
    fn with(&self, client: &Client, name: &str) -> Collection<Document> {
        let options = CollectionOptions::builder()
            .read_concern(ReadConcern::majority())
            .write_concern(WriteConcern::majority())
            .selection_criteria(primary())
            .build();
        client
            .database(&self.database)
            .collection_with_options(&format!("batchwright_{name}"), options)
    }

    /// Begins a transaction of this owner in the session that it has used before, if there is one.
    async fn transaction(
        &self,
        owner: i64,
        (turn, session): (Turn, Option<ClientSession>),
    ) -> Result<MongoTx> {
        let session = match session {
            Some(session) => session,
            None => self.client.start_session().await?,
        };
        // Goes back to the others, and not to the driver, if this is cut off or fails.
        let mut tx = MongoTx {
            session: Some(session),
            start: turn.start,
            owner,
            turn: turn.number,
            sessions: Arc::clone(&self.sessions),
        };
        // If the last one was ended by `kill`, the driver does not know that yet. It refuses this if there is none.
        let _ = tx.abort_transaction().await;
        tx.begin().await?;
        Ok(tx)
    }

    /// Ends what may still be open of these transactions.
    async fn end_unsure(&self, these: impl Fn(&Unsure) -> bool) -> Result<()> {
        loop {
            let unsure = lock(&self.sessions).call_unsure(&these);
            let Some((call, numbers)) = unsure else {
                return Ok(());
            };
            self.make(call).await?;
            lock(&self.sessions).are_sure(&numbers);
        }
    }

    /// Ends what runs in these sessions. If the server does not allow it, its own limit of a minute has to do. The same goes
    /// for a session of another user, for which the server does nothing and says so to nobody.
    async fn kill(&self, sessions: Vec<Document>) -> Result<()> {
        let call = lock(&self.sessions).call(sessions);
        self.make(call).await
    }

    async fn make(&self, call: Call) -> Result<()> {
        let kill = doc! { "killSessions": call.sessions };
        match self.client.database("admin").run_command(kill).await {
            // It can still arrive.
            Err(e) if !errors::is_refusal(&e) => Err(e.into()),
            _ => {
                lock(&self.sessions).calls.remove(&call.number);
                Ok(())
            }
        }
    }

    /// The highest round of a run.
    async fn find_run(&self, job: &str, key: &str, read: ReadConcern) -> Result<Option<Document>> {
        let runs = self.of("run");
        let rounds = runs.find_one(doc! { "job": job, "key": key });
        let rounds = rounds.sort(doc! { "round": -1 }).read_concern(read);
        Ok(rounds.await?)
    }

    /// The same once it is sure, so that no failover takes it back. Right after one what is sure can look older than what was
    /// acknowledged before that. So this waits until it is the last state as well.
    async fn sure_run(&self, job: &str, key: &str) -> Result<Option<Document>> {
        self.version().await?;
        let what = |run: &Option<Document>| {
            let run = run.as_ref()?;
            Some(["_id", "round", "state"].map(|name| run.get(name).cloned()))
        };
        loop {
            let new = self.find_run(job, key, ReadConcern::local());
            let sure = self.find_run(job, key, ReadConcern::majority());
            let (new, sure) = join(new, sure).await;
            let sure = sure?;
            if what(&new?) == what(&sure) {
                return Ok(sure);
            }
            pause().await;
        }
    }

    /// The highest round of a run that is there.
    async fn known_run(&self, job: &str, key: &str, read: ReadConcern) -> Result<Document> {
        self.version().await?;
        let found = self.find_run(job, key, read).await?;
        let found = found.ok_or_else(|| is_unknown(job, key))?;
        check_state(&found)?;
        Ok(found)
    }

    /// Makes sure that nobody goes on with the rounds of a run that were given up, and notes that. Whoever gave one up may have died
    /// before this.
    async fn leaves(&self, job: &str, key: &str) -> Result<()> {
        let runs = self.of("run");
        let given_up = async |read: ReadConcern| -> Result<Vec<i64>> {
            let given_up =
                doc! { "job": job, "key": key, "state": "abandoned", "left": { "$ne": true } };
            let given_up = runs.find(given_up).projection(doc! { "_id": 1 });
            let given_up: Vec<_> = given_up.read_concern(read).await?.try_collect().await?;
            let given_up = given_up.iter().map(|run| run.get_i64("_id"));
            Ok(given_up.collect::<Result<_, _>>()?)
        };
        loop {
            // As new as it gets, so that none is missing. But a failover can take one back that is not sure yet. Then the run is open
            // again, and can be given up once more. So only what is sure is noted.
            let new = given_up(ReadConcern::local()).await?;
            let sure = match new.is_empty() {
                true => vec![],
                false => given_up(ReadConcern::majority()).await?,
            };
            for &run in &sure {
                self.dispossess(doc! { "run": run }).await?;
                let left = doc! { "$set": { "left": true } };
                runs.update_one(doc! { "_id": run }, left).await?;
            }
            if new.iter().all(|run| sure.contains(run)) {
                return Ok(());
            }
            pause().await;
        }
    }

    /// Sees to it that an open round is the last one (R5). While a new one is on its way to the server, others can complete later rounds
    /// and delete the ones before them. No start comes to it then, so it becomes the next round. It can also be the one of somebody
    /// who has died before this.
    async fn comes_last(&self, open: &Document) -> Result<Round> {
        let (id, round) = (open.get_i64("_id")?, open.get_i32("round")?);
        let (job, key) = (open.get_str("job")?, open.get_str("key")?);
        let runs = self.of("run");
        let others = runs.find_one(doc! { "job": job, "key": key, "_id": { "$ne": id } });
        let last = others.sort(doc! { "round": -1 });
        let Some(last) = last.read_concern(ReadConcern::local()).await? else {
            return Ok(Round::Last);
        };
        let number = last.get_i32("round")?;
        if number < round {
            return Ok(Round::Last);
        }
        let late = doc! { "_id": id, "state": "open", "round": round };
        let next = doc! { "$set": { "round": number + 1 } };
        Ok(match runs.update_one(late, next).await?.matched_count {
            0 => Round::Changed,
            _ => Round::Moved,
        })
    }

    /// Not as new as it gets. Once this says no, what `left` finds after it must not be older.
    async fn is_open(&self, run: i64) -> Result<bool> {
        let run = self.of("run").find_one(doc! { "_id": run }).await?;
        Ok(run.is_some_and(|run| is_text(&run, "state", "open")))
    }

    /// Whether the run knows this start, and it has not ended.
    async fn knows(&self, run: i64, start: i64) -> Result<bool> {
        let start = doc! { "_id": start, "run": run, "ended_at": null };
        self.is_there("start", start).await
    }

    /// Whether an owner of this start can go on. Whoever gives a run up says so first, and then takes the parts from
    /// their owners. The same goes for the end of a start. So if this is asked after somebody has seen that an owner has
    /// its part, either the owner is seen there, or that is seen here.
    async fn goes_on(&self, run: i64, start: i64) -> Result<bool> {
        let open = doc! { "_id": run, "state": "open" };
        let (known, open) = join(self.knows(run, start), self.is_there("run", open)).await;
        Ok(known? && open?)
    }

    /// The same for a step that somebody may be closing, or has closed.
    async fn is_closed(&self, at: &StepId) -> Result<bool> {
        let marks = ["closing", "failure"].map(|mark| doc! { mark: { "$exists": true } });
        let closed = doc! { "_id": step_id(at), "$or": marks.to_vec() };
        self.is_there("step", closed).await
    }

    /// Takes the parts of a run that was given up from their owners, or of some steps that are being ended. `these` are the
    /// rows of the run or of the steps.
    async fn dispossess(&self, these: Document) -> Result<()> {
        let leases = self.of("lease");
        leases.update_many(these.clone(), nobody()).await?;
        // After this no owner gets a transaction any more. A late call can still take a part, but its owner looks at the run
        // before it goes on under the `turn` of that call. So every transaction in which something can be locked is named in
        // a lease now, and none of these sessions goes back to its driver any more. One whose process hangs would be waited
        // for until the limit of the server.
        let mut begun = these.clone();
        begun.insert("session", doc! { "$exists": true });
        // As new as it gets. What an owner has given back before is in use for something else.
        let begun = leases.find(begun).read_concern(ReadConcern::local());
        let begun: Vec<_> = begun.await?.try_collect().await?;
        let begun = begun.iter().map(|lease| lease.get_document("session"));
        let begun = begun.map(|session| session.cloned());
        let begun = begun.collect::<Result<Vec<_>, _>>()?;
        if !begun.is_empty() {
            self.kill(begun).await?;
        }
        // Waits for the chunks that are being committed. After this the owners cannot save.
        let mut undone = these;
        undone.insert("done", false);
        self.of("part").update_many(undone, nobody()).await?;
        Ok(())
    }

    /// Ends a step without a result (R4), after somebody has written into it why: `closing` is what its failure will be.
    /// Since then nobody gets a part of it any more.
    ///
    /// Every call changes only what is not over yet, and the mark goes away last. So whoever comes to the step next can do
    /// this again if it was cut off, two can do it at the same time, and one that is late changes nothing. A step whose last
    /// part was done before its owner has lost it stays as it is.
    ///
    /// Somebody else can be about to make the parts of a step right now. So one that has not all of them fails in a single
    /// change. Nobody has worked on it, and what is made after that is of no use. All parts of the others are there then.
    ///
    /// The steps inside of its parts go the same way. They come second, because one can be split there until the parts have no
    /// owner any more.
    async fn close(&self, step: &Document) -> Result<()> {
        let (steps, parts) = (self.of("step"), self.of("part"));
        // A failover can take back that somebody wants this, and the whole step with it. Then the next one can be another one.
        let sure = steps.find_one(doc! { "_id": step.get_str("_id")? }).await?;
        let Some(step) = sure.filter(|step| step.contains_key("closing")) else {
            pause().await;
            return Ok(());
        };
        let (run, name) = (step.get_i64("run")?, step.get_str("step")?);
        let failure = step.get_str("closing")?;
        if !step.get_bool("ready")? && !self.takes_names(&step).await? {
            return Ok(());
        }
        let failed = doc! {
            "$set": { "failure": failure, "ready": true }, "$unset": { "inputs": "", "formerly": "" },
        };
        let not_made = |these: &Document| {
            let mut these = these.clone();
            these.insert("ready", false);
            steps.update_many(these, failed.clone())
        };
        let itself = doc! { "run": run, "step": name };
        not_made(&itself).await?;
        self.dispossess(itself.clone()).await?;
        let inside = doc! { "run": run, "step": inside_of_step(name) };
        let closing = doc! { "$set": { "closing": failure } };
        steps.update_many(inside.clone(), closing).await?;
        not_made(&inside).await?;
        self.dispossess(inside.clone()).await?;

        // Now the parts only change by those who do the same as this.
        let all = its(run, name);
        let mut undone = all.clone();
        undone.insert("done", false);
        let open = [
            doc! { "$match": undone.clone() },
            doc! { "$group": { "_id": "$step" } },
        ];
        let open = parts.aggregate(open).read_concern(ReadConcern::local());
        let open: Vec<_> = open.await?.try_collect().await?;
        let open = open.iter().map(|step| step.get_str("_id"));
        let open = open.collect::<Result<Vec<_>, _>>()?;
        if open.contains(&name) {
            // Whoever sees that the step has failed gets the last counts with it.
            self.record_doubts(run, &undone).await?;
            // The step itself comes second: whoever sees that it has failed may look at what is inside of it.
            for these in [inside, itself] {
                let is_open = doc! { "step": { "$in": &open }, "failure": { "$exists": false } };
                let these = doc! { "$and": [these, is_open] };
                steps.update_many(these, failed.clone()).await?;
            }
            // Everybody knows it by now. This is for whoever looks at the rows.
            let done = doc! { "$set": { "done": true, "owner": 0_i64 } };
            parts.update_many(undone, done).await?;
        }
        self.of("lease").delete_many(all.clone()).await?;
        let over = doc! { "$unset": { "closing": "" } };
        steps.update_many(all, over).await?;
        Ok(())
    }

    /// What time it is for the server.
    async fn time_there(&self) -> Result<SystemTime> {
        let admin = self.client.database("admin");
        let hello = admin.run_command(doc! { "hello": 1 });
        time(&hello.selection_criteria(primary()).await?, "localTime")
    }

    /// Records the items of these parts that may have been sent (R22). The parts only change by those who do the same. So
    /// the name of a row is the same for all of them, and the note goes away after that, together with the count.
    async fn record_doubts(&self, run: i64, undone: &Document) -> Result<()> {
        let (parts, rejects) = (self.of("part"), self.of("reject"));
        let mut noted = undone.clone();
        noted.insert("sending", doc! { "$type": "string" });
        let noted = parts
            .find(noted)
            .sort(doc! { "step": 1, "part": 1 })
            .projection(doc! { "step": 1, "part": 1, "sending": 1 })
            .read_concern(ReadConcern::local());
        let noted: Vec<_> = noted.await?.try_collect().await?;
        for part in noted {
            let (id, note) = (part.get_str("_id")?, part.get_str("sending")?);
            let (step, number) = (part.get_str("step")?, part.get_i32("part")?);
            let in_doubt = left_in_doubt(&serde_json::from_str(note)?)?;
            // By now the rows of the parts before this one are there, whoever has written them. So the items stay in the order of their parts.
            let now = DateTime::from_system_time(self.time_there().await?);
            let rows = reject_rows(run, step, number, now, &in_doubt).enumerate();
            let rows = rows.map(|(place, mut row)| {
                row.insert("_id", format!("{id}/{place:06}"));
                row
            });
            let rows: Vec<_> = rows.collect();
            for some in rows.chunks(ROWS) {
                match rejects.insert_many(some).ordered(false).await {
                    Err(e) if !there_already(&e) => return Err(e.into()),
                    _ => {}
                }
            }
            let as_read = doc! { "_id": id, "sending": note };
            let count = i64::try_from(rows.len())?;
            let counted = doc! { "$inc": { "in_doubt": count }, "$set": { "sending": null } };
            parts.update_one(as_read, counted).await?;
        }
        Ok(())
    }

    /// Begins to end a step without a result, unless that has begun already.
    async fn mark(&self, at: &StepId, failure: &str) -> Result<bool> {
        // Whoever cannot read what is noted about its items does not begin with it.
        let mut noted = its(at.run, &at.step);
        noted.extend(doc! { "done": false, "sending": { "$type": "string" } });
        let parts = self.of("part");
        let noted = parts.find(noted).projection(doc! { "sending": 1 });
        let noted = noted.read_concern(ReadConcern::local()).await?;
        let noted: Vec<_> = noted.try_collect().await?;
        for part in noted {
            check_note(&serde_json::from_str(part.get_str("sending")?)?)?;
        }
        let absent = doc! { "$exists": false };
        let free = doc! {
            "_id": step_id(at), "closing": &absent, "failure": &absent, "renamed_to": &absent,
        };
        let closing = doc! { "$set": { "closing": failure } };
        let marked = self.of("step").update_one(free, closing).await?;
        Ok(marked.matched_count == 1)
    }

    /// Whether somebody works on a step or inside of it.
    async fn is_owned(&self, run: i64, name: &str) -> Result<bool> {
        let mut owned = its(run, name);
        owned.insert("owner", doc! { "$ne": 0_i64 });
        owned.insert("$expr", doc! { "$gte": ["$until", "$$NOW"] });
        self.is_there("lease", owned).await
    }

    /// Another start that is at work on the run (R2). Of two that want to be alone, only one writes itself into the run, and the
    /// other one finds that here. As long as the first one is not among the starts, this has to do. It can be there from an
    /// earlier try, whose answer it has never got.
    async fn in_the_way(&self, run: &Document, start: i64) -> Result<Option<Other>> {
        let number = run.get_i64("_id")?;
        let left = |row: &str| doc! { "$subtract": [alive_until(row), "$$NOW"] };
        // This comes first. Once it is among the starts, the others are looked at after that.
        let mut others = vec![];
        if let Ok(claim) = run.get_document("alone")
            && let first = claim.get_i64("start")?
            && let since = doc! { "$gt": *claim.get_datetime("seen_at")? }
            && let there = doc! { "_id": first, "run": number, "seen_at": since }
            && first != start
            && self.newest("start", there).await?.is_none()
        {
            let claim = [
                doc! { "$match": { "_id": number, "alone.start": first } },
                doc! { "$replaceWith": { "$mergeObjects": ["$alone", { "left": left("alone.") }] } },
            ];
            let runs = self.of("run");
            let runs = runs.aggregate(claim).read_concern(ReadConcern::local());
            others = runs.await?.try_collect::<Vec<Document>>().await?;
        }
        let at_work = [
            doc! { "$match": {
                "run": number, "_id": { "$ne": start }, "ended_at": null, "$expr": { "$gte": [alive_until(""), "$$NOW"] },
            } },
            doc! { "$sort": { "seen_at": -1 } },
            doc! { "$limit": 1 },
            doc! { "$set": { "left": left("") } },
        ];
        let starts = self.of("start");
        let at_work = starts.aggregate(at_work).read_concern(ReadConcern::local());
        let at_work = at_work.await?;
        others.extend(at_work.try_collect::<Vec<Document>>().await?);
        let others = others.iter().map(|other| {
            Ok(Other {
                host: other.get_str("host")?.into(),
                heard: other.get_datetime("seen_at")?.timestamp_millis(),
                left: Duration::from_millis(other.get_i64("left")?.max(0).unsigned_abs()),
            })
        });
        let others: Vec<_> = others.collect::<Result<_>>()?;
        let others = others.into_iter().filter(|other| !other.left.is_zero());
        Ok(others.max_by_key(|other| other.heard))
    }

    /// Writes down that this start works on the run. If it wants to be alone, only if no other one is in its way.
    ///
    /// Such a start writes itself into the run before that, and both look at what the other one has written after they have
    /// written something themselves. So also if one of them stands still in between for as long as it likes, they do not
    /// both go on.
    async fn begin_start(
        &self,
        number: i64,
        (start, call): (i64, i64),
        lease: Duration,
        alone: bool,
    ) -> Result<Option<Other>> {
        let until = doc! { "$add": ["$$NOW", millis(lease)?] };
        // If the answer to the last call was lost, it is there already. Others can only have come later, unless its lease is over.
        let known = doc! {
            "_id": start, "run": number, "ended_at": null, "$expr": { "$gte": ["$until", "$$NOW"] },
        };
        let mut is_claimed = !alone || self.is_there("start", known).await?;
        let starts = self.of("start");
        let this = doc! { "_id": start, "call": call };
        loop {
            if !std::mem::take(&mut is_claimed)
                && let Some(other) = self.claim_alone(number, start, &until).await?
            {
                return Ok(Some(other));
            }
            // It can be there from an earlier round, in which it has done nothing. If it was asked to stop, its row says in which one.
            let began = vec![
                doc! { "$set": {
                    "run": number, "host": { "$literal": host() }, "began_at": "$$NOW", "seen_at": "$$NOW", "until": &until,
                    "call": call,
                } },
                doc! { "$unset": ["ended_at", "ending"] },
            ];
            // An earlier call does not write over it, and takes nothing back but what it has written itself.
            let not_later = doc! { "_id": start, "call": { "$not": { "$gt": call } } };
            while let Err(e) = starts
                .update_one(not_later.clone(), began.clone())
                .upsert(true)
                .await
            {
                if !there_already(&e) {
                    return Err(e.into());
                }
                // A later one has written it, or an earlier one has made the row at the same moment.
                let later = doc! { "_id": start, "call": { "$gt": call } };
                if self.is_there("start", later).await? {
                    break;
                }
            }
            if !alone {
                return Ok(None);
            }
            let own = doc! { "_id": number, "alone.start": start };
            let soon = doc! { "$add": ["$$NOW", millis(lease / 2)?] };
            let alive = doc! { "_id": start, "$expr": { "$gte": ["$until", soon] } };
            if self.is_there("run", own).await? && self.is_there("start", alive).await? {
                return Ok(None);
            }
            // Another one has taken its place. Or it has stood still for so long that another one can do that before it is heard of
            // again. So it is no start any more until it has looked once more. But if somebody has asked it to stop, it has to hear
            // of that then.
            let mut gone = this.clone();
            gone.insert("stop", doc! { "$exists": false });
            if starts.delete_one(gone).await?.deleted_count == 0 {
                let ended = vec![doc! { "$set": { "ended_at": "$$NOW", "ending": "stopped" } }];
                starts.update_one(this.clone(), ended).await?;
            }
        }
    }

    /// Writes into the run that this start wants to be alone, unless another one is in its way.
    async fn claim_alone(
        &self,
        number: i64,
        start: i64,
        until: &Document,
    ) -> Result<Option<Other>> {
        let runs = self.of("run");
        let run = async || -> Result<Document> {
            let run = self.newest("run", doc! { "_id": number }).await?;
            // The next try makes another one.
            run.ok_or_else(|| crate::passing("somebody has completed the run and deleted it"))
        };
        loop {
            // First the claim, and then the starts. Whoever has made one is among the starts by then, or is not there yet, and
            // the claim says so.
            let found = run().await?;
            if let Some(other) = self.in_the_way(&found, start).await? {
                return Ok(Some(other));
            }
            // Exactly this one. The same start can have taken it back and made another one since.
            let last = found.get_document("alone");
            let last = last.and_then(|claim| claim.get_i64("call"));
            let as_found = doc! { "_id": number, "alone.call": last.ok() };
            let claim = doc! {
                "start": start, "call": random(), "host": { "$literal": host() }, "seen_at": "$$NOW", "until": until,
            };
            let claimed = runs.update_one(as_found, vec![doc! { "$set": { "alone": claim } }]);
            if claimed.await?.matched_count == 0 {
                continue;
            }
            // The last one can have written itself down since we looked.
            let other = self.in_the_way(&run().await?, start).await?;
            if other.is_some() {
                let own = doc! { "_id": number, "alone.start": start };
                let gone = doc! { "$unset": { "alone": "" } };
                runs.update_one(own, gone).await?;
            }
            return Ok(other);
        }
    }

    /// Makes the older names of a step into other names for it, before its parts are made (R8). If it has to become another name itself,
    /// `false` is returned. Can be done twice, or halfway and then again.
    ///
    /// Each name has one row, so it leads to one step only. The step itself comes first: whoever comes next finds the older names
    /// in its row and goes on with them. Once all of them lead to it, they go out of the row, and from then on it stays a step.
    ///
    /// Several versions of a program can do this at the same moment, each with names of the others. Of two steps that still have
    /// older names in their rows the first one by the alphabet stays, and the other one becomes another name for it. So a name
    /// leads to one that comes before it, or to a step that stays one. It never leads in a circle, and at its end there always is a step.
    ///
    /// That holds after a failover as well, because nothing is decided here by what it could take back. So `step` has to be sure, too.
    async fn takes_names(&self, step: &Document) -> Result<bool> {
        let Ok(names) = step.get_array("formerly") else {
            return Ok(true);
        };
        let steps = self.of("step");
        let (run, own) = (step.get_i64("run")?, step.get_str("step")?);
        for name in names.iter().filter_map(Bson::as_str) {
            loop {
                let other = doc! {
                    "_id": format!("{run}/{name}"), "run": run, "step": name, "parts": 0, "ready": true,
                    "start": step.get_i64("start")?, "created_at": DateTime::now(), "renamed_to": own,
                };
                match steps.insert_one(other).await {
                    Err(e) if !there_already(&e) => return Err(e.into()),
                    Err(_) => {}
                    Ok(_) => break,
                }
                let Some(other) = self.its_step(run, name).await? else {
                    pause().await;
                    continue;
                };
                let its = other.get_str("step")?;
                if its == own {
                    break;
                }
                let stays = own < its && other.contains_key("formerly");
                let (from, to) = if stays { (its, own) } else { (own, its) };
                // Before this, so that whoever is about to complete the run looks again, and finds the step that this leads to.
                self.counts(run).await?;
                let open = doc! { "_id": format!("{run}/{from}"), "formerly": { "$exists": true } };
                let now = doc! {
                    "$set": { "renamed_to": to, "parts": 0, "ready": true },
                    "$unset": { "inputs": "", "formerly": "", "closing": "" },
                };
                steps.update_one(open, now).await?;
                if !stays {
                    return Ok(false);
                }
            }
        }
        let this = doc! { "_id": format!("{run}/{own}"), "renamed_to": { "$exists": false } };
        let settled = doc! { "$unset": { "formerly": "" } };
        Ok(steps.update_one(this, settled).await?.matched_count == 1)
    }

    /// The step that a name leads to (R8), if there is such a name for sure.
    async fn its_step(&self, run: i64, name: &str) -> Result<Option<Document>> {
        let mut name = name.to_owned();
        loop {
            let row = doc! { "_id": format!("{run}/{name}") };
            let row = self.of("step").find_one(row).await?;
            match row.as_ref().map(|row| row.get_str("renamed_to")) {
                Some(Ok(its)) => name = its.into(),
                _ => return Ok(row),
            }
        }
    }

    /// The same once it is sure that it stays a step. Nobody hears of it before that.
    async fn settled_step(&self, run: i64, name: &str) -> Result<Option<Document>> {
        loop {
            let Some(step) = self.its_step(run, name).await? else {
                return Ok(None);
            };
            if self.takes_names(&step).await? {
                return Ok(Some(step));
            }
        }
    }

    /// Whoever is about to complete the run looks again if this number has changed. False if the run is not open any more.
    async fn counts(&self, run: i64) -> Result<bool> {
        let open = doc! { "_id": run, "state": "open" };
        let count = doc! { "$inc": { "steps": 1_i64 } };
        let counted = self.of("run").update_one(open, count).await?;
        Ok(counted.matched_count == 1)
    }

    /// Makes the parts from the split that is stored in the step. Can be done twice, or halfway
    /// and then again. False if the run has ended, and then nobody needs them.
    async fn unfold(&self, step: &Document) -> Result<bool> {
        let (id, run, name) = (
            step.get_str("_id")?,
            step.get_i64("run")?,
            step.get_str("step")?,
        );
        if !self.counts(run).await? {
            return Ok(false);
        }
        let inputs = step.get_array("inputs")?;
        let parts = inputs.iter().enumerate().map(|(part, input)| {
            doc! {
                "_id": format!("{id}/{part}"), "run": run, "step": name, "part": part as i32, "input": input.clone(),
                "owner": 0_i64, "seq": 0_i64, "read": 0_i64, "written": 0_i64, "rejected": 0_i64, "in_doubt": 0_i64,
                "done": false,
            }
        });
        let leases = (0..inputs.len()).map(|part| {
            doc! {
                "_id": format!("{id}/{part}"), "run": run, "step": name, "part": part as i32, "owner": 0_i64,
                "until": DateTime::from_millis(0), "taken": 0, "vanished": 0, "seq": 0_i64, "turn": 0_i64,
            }
        });
        for (name, rows) in [
            ("part", parts.collect::<Vec<_>>()),
            ("lease", leases.collect()),
        ] {
            // This call has the time of a lease. An earlier one can have come to its end in the middle,
            // and all rows before its last ones are there.
            let there = match rows.len() > ROWS {
                true => {
                    let there = doc! { "run": run, "step": step.get_str("step")? };
                    self.of(name).count_documents(there).await? as usize
                }
                false => 0,
            };
            for some in rows[there / ROWS * ROWS..].chunks(ROWS) {
                match self.of(name).insert_many(some).ordered(false).await {
                    Err(e) if !there_already(&e) => return Err(e.into()),
                    _ => {}
                }
            }
        }
        // The split can be too large for the server to put its time into it, and comes with that of this process. So it gets that now.
        let ready = doc! {
            "$set": { "ready": true }, "$unset": { "inputs": "" }, "$currentDate": { "created_at": true },
        };
        let steps = self.of("step");
        let made = steps.update_one(doc! { "_id": id, "ready": false }, ready);
        if made.await?.matched_count == 0 {
            let parts = self.of("part");
            // Somebody has ended the step meanwhile. Nobody works on what was made after that.
            let failed = doc! { "_id": id, "failure": { "$exists": true } };
            if self.is_there("step", failed).await? {
                let undone = doc! { "run": run, "step": name, "done": false };
                let over = doc! { "$set": { "done": true, "owner": 0_i64 } };
                parts.update_many(undone, over).await?;
            }
            // Or somebody was faster, so that a part can be done by now. Its lease was gone, and we have made it again.
            let done = doc! { "run": run, "step": name, "done": true };
            let done = parts.find(done).projection(doc! { "_id": 1 });
            let done: Vec<_> = done.await?.try_collect().await?;
            let done: Vec<_> = done.iter().filter_map(|part| part.get("_id")).collect();
            let done = doc! { "_id": { "$in": done } };
            self.of("lease").delete_many(done).await?;
        }
        Ok(true)
    }

    /// Whether this start has the part that the step is inside of.
    async fn has_around(&self, at: &StepId, start: i64) -> Result<bool> {
        let Some(around) = parts_around(at.run, &at.step).pop() else {
            return Ok(true);
        };
        let its = doc! { "_id": around, "start": start, "owner": { "$ne": 0_i64 } };
        self.is_there("lease", its).await
    }

    /// As new as it gets, because this can be about a write that was acknowledged just now. Right after a failover the
    /// other reads can be older than that. But the next failover can still take back what is found here.
    async fn newest(&self, name: &str, like: Document) -> Result<Option<Document>> {
        let rows = self.of(name);
        let found = rows.find_one(like).read_concern(ReadConcern::local());
        Ok(found.await?)
    }

    async fn is_there(&self, name: &str, like: Document) -> Result<bool> {
        Ok(self.newest(name, like).await?.is_some())
    }

    /// How often something was saved for the steps inside of the parts of these leases.
    async fn inside(&self, leases: &[Document]) -> Result<Vec<i64>> {
        // Nobody has begun a step inside of the others.
        let taken = leases
            .iter()
            .filter(|lease| !lease.get_i32("taken").is_ok_and(|taken| taken == 0));
        let taken = taken.map(|lease| Ok((lease.get_i64("run")?, inside_of(lease)?)));
        let taken: Vec<_> = taken.collect::<Result<_>>()?;
        if taken.is_empty() {
            return Ok(vec![0; leases.len()]);
        }
        let taken = taken
            .iter()
            .map(|(run, within)| doc! { "run": run, "step": beginning_with(within) });
        let sums = [
            doc! { "$match": { "$or": taken.collect::<Vec<_>>() } },
            doc! { "$group": { "_id": "$step", "seq": { "$sum": "$seq" } } },
        ];
        let parts = self.of("part");
        let sums = parts.aggregate(sums).read_concern(ReadConcern::local());
        let sums: Vec<_> = sums.await?.try_collect().await?;
        let all = leases.iter().map(|lease| {
            let within = inside_of(lease)?;
            let is_inside =
                |sum: &&Document| sum.get_str("_id").is_ok_and(|s| s.starts_with(&within));
            let seqs = sums.iter().filter(is_inside).map(|sum| sum.get_i64("seq"));
            Ok(seqs.sum::<Result<_, _>>()?)
        });
        all.collect()
    }

    /// Those of these leases whose parts are not done, as `owner` finds them. The others are left over, and go away.
    async fn look_at(&self, leases: Vec<Document>, owner: i64) -> Result<Vec<Free>> {
        let (found, over) = self.sort_out(leases, owner).await?;
        for id in over {
            // Their owners did not come to it. But if a failover takes the end back, the part needs its lease.
            let part = doc! { "_id": &id, "done": true };
            if self.of("part").find_one(part).await?.is_some() {
                self.of("lease").delete_one(doc! { "_id": &id }).await?;
            }
        }
        Ok(found)
    }

    /// The same without any change, and with the names of those that are left over.
    async fn sort_out(
        &self,
        leases: Vec<Document>,
        owner: i64,
    ) -> Result<(Vec<Free>, Vec<String>)> {
        let ids = leases.iter().map(|lease| lease.get_str("_id"));
        let ids = ids.collect::<Result<Vec<_>, _>>()?;
        // Read as new as it gets. Whatever comes of it is only written if it still holds then.
        let parts = self.of("part");
        let parts = parts
            .find(doc! { "_id": { "$in": ids } })
            .projection(doc! { "seq": 1, "done": 1, "owner": 1 })
            .read_concern(ReadConcern::local());
        let parts: Vec<_> = parts.await?.try_collect().await?;
        let inside = self.inside(&leases).await?;
        let (mut found, mut over) = (vec![], vec![]);
        for (lease, inside) in leases.into_iter().zip(inside) {
            let id = lease.get_str("_id")?;
            let Some(part) = parts.iter().find(|part| is_text(part, "_id", id)) else {
                continue;
            };
            if part.get_bool("done")? {
                over.push(id.into());
                continue;
            }
            let saves = part.get_i64("seq")? + inside;
            let vanished = match saves > lease.get_i64("seq")? {
                true => 0,
                false => {
                    let has_left = ![0, owner].contains(&lease.get_i64("owner")?);
                    lease.get_i32("vanished")? + i32::from(has_left)
                }
            };
            found.push(Free {
                lease,
                saves,
                vanished,
                last: part.get_i64("owner")?,
            });
        }
        Ok((found, over))
    }

    /// One of the first `among` parts that `owner` can take, but none that has lost more owners than the
    /// first one.
    async fn choose(
        &self,
        at: &StepId,
        owner: i64,
        except: &[i32],
        among: usize,
    ) -> Result<Option<Free>> {
        let leases = self.of("lease");
        // Of those that have lost nobody the lowest number comes first. There can be thousands.
        let new = doc! {
            "run": at.run, "step": &*at.step, "vanished": 0, "owner": 0_i64, "part": { "$nin": except.to_vec() },
        };
        let new = leases
            .find(new)
            .sort(doc! { "part": 1 })
            .limit(among as i64)
            .read_concern(ReadConcern::local());
        let new: Vec<_> = new.await?.try_collect().await?;
        // The others have to be looked at more closely, unless enough of the first come before them.
        let mut part = doc! { "$nin": except.to_vec() };
        if let Some(last) = new.get(among - 1) {
            part.insert("$lt", last.get_i32("part")?);
        }
        let others = doc! {
            "run": at.run, "step": &*at.step, "part": part,
            "$or": [
                { "vanished": { "$gt": 0 }, "owner": 0_i64 },
                { "owner": { "$ne": 0_i64 }, "$expr": { "$lt": ["$until", "$$NOW"] } },
            ],
        };
        let others = leases.find(others).read_concern(ReadConcern::local());
        let mut others = others.await?.try_chunks(SOME);
        let mut found = self.look_at(new, owner).await?;
        while let Some(some) = others.try_next().await.map_err(|e| e.1)? {
            found.extend(self.look_at(some, owner).await?);
        }
        found.retain(|free| free.vanished < VANISHED_LIMIT);
        if found.is_empty() {
            return Ok(None);
        }
        found.sort_by_key(|free| (free.vanished, free.lease.get_i32("part").ok()));
        let least = found[0].vanished;
        let first = found.iter().take(among);
        let among = first.filter(|free| free.vanished == least).count();
        Ok(Some(found.swap_remove(random() as usize % among)))
    }

    /// What there is if nothing could be taken.
    async fn left(&self, step: &Document, at: &StepId, except: &[i32], open: bool) -> Result<Take> {
        if step.contains_key("renamed_to") {
            let its = self.settled_step(at.run, &at.step).await?;
            let its = its.as_ref().map(|its| its.get_str("step")).transpose()?;
            return Ok(match its {
                Some(its) if its != &*at.step => Take::Done(Done {
                    renamed_to: Some(its.into()),
                    ..Done::default()
                }),
                // That it has become one is not sure yet, or a failover has taken it back.
                _ => Take::Wait,
            });
        }
        let this = doc! { "run": at.run, "step": &*at.step };
        let (leases, parts) = (self.of("lease"), self.of("part"));
        // The leases first, because they go away after their parts are done.
        let owned =
            doc! { "$and": [{ "$ne": ["$owner", 0_i64] }, { "$gte": ["$until", "$$NOW"] }] };
        let leases = leases
            .aggregate([
                doc! { "$match": this.clone() },
                doc! { "$set": { "owned": owned } },
            ])
            .await?;
        let leases: Vec<_> = leases.try_collect().await?;
        let sums = doc! {
            "_id": null, "done": { "$sum": { "$cond": ["$done", 1_i64, 0_i64] } }, "read": { "$sum": "$read" },
            "written": { "$sum": "$written" }, "rejected": { "$sum": "$rejected" }, "in_doubt": { "$sum": "$in_doubt" },
        };
        let sum = async || -> Result<Option<Document>> {
            let sums = [doc! { "$match": &this }, doc! { "$group": &sums }];
            Ok(parts.aggregate(sums).await?.try_next().await?)
        };
        let mut sums = sum().await?;
        let all = step.get_i32("parts")?;
        let done = sums.as_ref().map_or(Ok(0), |sums| sums.get_i64("done"))?;
        let undone = i64::from(all) - done;
        // Whoever ends a step without a result says so first, and marks the parts as done after that. So this is asked last.
        let row = self.newest("step", doc! { "_id": step_id(at) }).await?;
        let failure = row.as_ref().and_then(|row| row.get_str("failure").ok());
        if failure.is_some() {
            // Everything that was saved, and what is in doubt, was there before this.
            sums = sum().await?;
        }
        if undone == 0 || failure.is_some() {
            let output = match all {
                1 => parts.find_one(doc! { "_id": id(at, 0) }).await?,
                _ => None,
            };
            return Ok(Take::Done(Done {
                output: output
                    .map_or(Ok(None), |part| json(&part, "output"))?
                    .unwrap_or_default(),
                counts: sums.as_ref().map_or(Ok(Counts::default()), counts)?,
                failure: failure.map(Into::into),
                renamed_to: None,
            }));
        }
        if !open {
            return Ok(Take::Closed);
        }
        if (leases.len() as i64) < undone {
            // The two were not read at the same moment.
            return Ok(Take::Wait);
        }
        let mut others = vec![];
        for lease in leases {
            if lease.get_bool("owned")? {
                return Ok(Take::Wait);
            }
            if !except.contains(&lease.get_i32("part")?) {
                others.push(lease);
            }
        }
        let mut given_up = vec![];
        for some in others.chunks(SOME) {
            let free = self.look_at(some.to_vec(), 0).await?;
            // One of them is done or can be taken by now.
            if free.len() < some.len() || free.iter().any(|free| free.vanished < VANISHED_LIMIT) {
                return Ok(Take::Wait);
            }
            let parts = free.iter().map(|free| free.lease.get_i32("part"));
            given_up.extend(parts.collect::<Result<Vec<_>, _>>()?);
        }
        given_up.sort_unstable();
        Ok(Take::Left(given_up))
    }

    /// The names of the steps that are not done, of those that begin with `within`, in the order
    /// they were begun. After them those of `begun` that are not there.
    ///
    /// This takes several reads. In one `session` none of them is older than the one before, also if a failover comes in between.
    async fn undone(
        &self,
        session: &mut ClientSession,
        read: ReadConcern,
        run: i64,
        within: &str,
        begun: &[String],
    ) -> Result<Vec<String>> {
        let (steps, parts) = (self.of("step"), self.of("part"));
        let here = beginning_with(within);
        // First those whose parts are not made yet. The others have all of theirs by then.
        let made = steps.find(doc! { "run": run, "step": here.clone(), "ready": false });
        let made = made.read_concern(read.clone()).session(&mut *session);
        let made: Vec<_> = made.await?.stream(session).try_collect().await?;
        let mut undone = vec![];
        for step in made {
            // As long as it has older names it can become another name itself. Then the step that it leads to is what is left.
            let its = match step.contains_key("formerly") {
                true => self.settled_step(run, step.get_str("step")?).await?,
                false => None,
            };
            let step = its.unwrap_or(step);
            if !step.get_bool("ready")? {
                undone.push(step);
            }
        }
        let open = [
            doc! { "$match": { "run": run, "step": here, "done": false } },
            doc! { "$group": { "_id": "$step" } },
        ];
        let open = parts.aggregate(open).read_concern(read.clone());
        let mut open = open.session(&mut *session).await?;
        let open: Vec<_> = open.stream(session).try_collect().await?;
        let open: Vec<_> = open.iter().map(|step| step.get_str("_id")).collect();
        let open = open.into_iter().collect::<Result<Vec<_>, _>>()?;
        let mut missing: Vec<&str> = begun.iter().map(String::as_str).collect();
        if !(open.is_empty() && missing.is_empty()) {
            let names = [&open[..], &missing[..]].concat();
            let there = steps
                .find(doc! { "run": run, "step": { "$in": names }, "renamed_to": { "$exists": false } })
                .projection(doc! { "run": 1, "step": 1, "created_at": 1, "failure": 1 })
                .read_concern(read);
            let mut there = there.session(&mut *session).await?;
            let there: Vec<_> = there.stream(session).try_collect().await?;
            let is = |step: &Document, name: &str| is_text(step, "step", name);
            missing.retain(|name| !there.iter().any(|step| is(step, name)));
            // A process that was frozen can have made the parts of one that has failed since.
            let more = there.into_iter().filter(|step| {
                open.iter().any(|name| is(step, name)) && !step.contains_key("failure")
            });
            undone.extend(more);
        }
        self.leave_out_of_done(&mut undone).await?;
        undone.sort_by_key(|step| {
            let at = step.get_datetime("created_at").copied().ok();
            (at, step.get_str("step").map(str::to_owned).ok())
        });
        undone.dedup_by(|a, b| a.get("step") == b.get("step"));
        let undone = undone
            .iter()
            .map(|step| step.get_str("step").map(Into::into));
        let undone = undone.chain(missing.into_iter().map(|step| Ok(step.into())));
        Ok(undone.collect::<Result<_, _>>()?)
    }

    /// Those of these steps that are not done, or not there (R12).
    async fn not_done(&self, run: i64, steps: &[String]) -> Result<Vec<String>> {
        if steps.is_empty() {
            return Ok(vec![]);
        }
        // As new as it gets. Right after a failover the other reads can be older than what this start
        // has seen.
        let names = async |rows: &str, these: Document| -> Result<Vec<Document>> {
            // The server looks at one entry of the index for each step, however many parts that has. The stable API has
            // no `distinct`.
            let names = [
                doc! { "$match": these },
                doc! { "$group": { "_id": "$step" } },
            ];
            let rows = self.of(rows);
            let names = rows.aggregate(names).read_concern(ReadConcern::local());
            Ok(names.await?.try_collect().await?)
        };
        let made = doc! {
            "run": run, "step": { "$in": steps }, "ready": true, "renamed_to": { "$exists": false },
        };
        let open = doc! { "run": run, "step": { "$in": steps }, "done": false };
        let (made, open) = join(names("step", made), names("part", open)).await;
        let (made, open) = (made?, open?);
        let has =
            |names: &[Document], step: &str| names.iter().any(|name| is_text(name, "_id", step));
        let lost = steps.iter();
        let lost = lost.filter(|step| !has(&made, step) || has(&open, step));
        let mut lost: Vec<_> = lost.cloned().collect();
        if !lost.is_empty() {
            // One that has failed counts as done.
            let failed =
                doc! { "run": run, "step": { "$in": &lost }, "failure": { "$exists": true } };
            let failed = names("step", failed).await?;
            lost.retain(|step| !has(&failed, step));
        }
        Ok(lost)
    }

    /// Leaves out the steps inside of parts that are done. A process that was frozen in the middle
    /// of a split can leave one there long after somebody else has finished the part, and nobody
    /// will ever work on it.
    async fn leave_out_of_done(&self, steps: &mut Vec<Document>) -> Result<()> {
        let mut around = vec![];
        for step in &*steps {
            around.push(parts_around(step.get_i64("run")?, step.get_str("step")?));
        }
        let ids = around.concat();
        if ids.is_empty() {
            return Ok(());
        }
        let done = doc! { "_id": { "$in": ids }, "done": true };
        let done = self.of("part").find(done).await?;
        let done: Vec<_> = done.try_collect().await?;
        let is_done = |id: &String| done.iter().any(|part| is_text(part, "_id", id));
        let mut around = around.iter();
        steps.retain(|_| !around.next().is_some_and(|parts| parts.iter().any(is_done)));
        Ok(())
    }

    /// What was done in these runs, and what was left out in them. An item that a step inside of a part has read counts for the step at
    /// the top as well, so only those at the top are added up. But what was set aside in there is not among their counts if the job
    /// goes on without the step around it. So these are counted one by one.
    async fn totals(
        &self,
        session: &mut ClientSession,
        read: ReadConcern,
        runs: &[i64],
    ) -> Result<HashMap<i64, Totals>> {
        let sums = [
            (
                "part",
                doc! { "step": { "$not": { "$regex": " > " } } },
                doc! { "read": { "$sum": "$read" }, "written": { "$sum": "$written" } },
            ),
            (
                "reject",
                doc! {},
                doc! {
                    "rejected": { "$sum": { "$cond": [{ "$ne": ["$kind", "doubt"] }, 1_i64, 0_i64] } },
                    "in_doubt": { "$sum": { "$cond": [{ "$eq": ["$kind", "doubt"] }, 1_i64, 0_i64] } },
                },
            ),
            (
                "step",
                doc! { "failure": { "$exists": true } },
                doc! { "left_out": { "$sum": 1_i64 } },
            ),
        ];
        let mut all: HashMap<_, Totals> = runs.iter().map(|run| (*run, <_>::default())).collect();
        for (name, mut these, mut sums) in sums {
            these.insert("run", doc! { "$in": runs });
            sums.insert("_id", "$run");
            let rows = self.of(name);
            let sums = rows.aggregate([doc! { "$match": these }, doc! { "$group": sums }]);
            let sums = sums.read_concern(read.clone()).session(&mut *session);
            let sums: Vec<_> = sums.await?.stream(session).try_collect().await?;
            for sums in sums {
                let Some(Totals { counts, left_out }) = all.get_mut(&sums.get_i64("_id")?) else {
                    continue;
                };
                for (name, number) in [
                    ("read", &mut counts.read),
                    ("written", &mut counts.written),
                    ("rejected", &mut counts.rejected),
                    ("in_doubt", &mut counts.in_doubt),
                    ("left_out", left_out),
                ] {
                    if let Ok(sum) = sums.get_i64(name) {
                        *number = sum.try_into()?;
                    }
                }
            }
        }
        Ok(all)
    }

    /// The same for one that is completed. It has its numbers, unless an older version has done that.
    async fn totals_of(&self, session: &mut ClientSession, run: &Document) -> Result<Totals> {
        if let Some(totals) = own_totals(run)? {
            return Ok(totals);
        }
        let sure = ReadConcern::majority();
        let totals = self.totals(session, sure, &[run.get_i64("_id")?]).await?;
        Ok(totals.into_values().next().unwrap_or_default())
    }

    /// The runs that come out of these stages, with their starts and what was done in them.
    async fn with_details(&self, stages: Vec<Document>) -> Result<Vec<RunInfo>> {
        let runs = self.of("run").aggregate(stages).await?;
        let runs: Vec<_> = runs.try_collect().await?;
        let numbers = runs.iter().map(|run| run.get_i64("_id"));
        let numbers = numbers.collect::<Result<Vec<_>, _>>()?;
        let starts = self.of("start");
        // Of documents the one is greater in which the first field is that is another one. So the last start is one that is at work, if
        // there is one, and of these the one that was heard of last.
        let last = doc! { "$max": {
            "is_alive": "$is_alive", "seen_at": { "$cond": ["$is_alive", "$seen_at", null] }, "began_at": "$began_at", "start": "$_id",
        } };
        let sums = [
            doc! { "$match": { "run": { "$in": &numbers } } },
            doc! { "$set": { "is_alive": is_alive() } },
            doc! { "$group": {
                "_id": "$run", "last": last, "starts": { "$sum": 1_i64 }, "at_work": { "$sum": { "$cond": ["$is_alive", 1_i64, 0_i64] } },
            } },
        ];
        let sums: Vec<_> = starts.aggregate(sums).await?.try_collect().await?;
        let last = sums
            .iter()
            .map(|sums| sums.get_document("last")?.get_i64("start"));
        let last = last.collect::<Result<Vec<_>, _>>()?;
        let last = [
            doc! { "$match": { "_id": { "$in": last } } },
            doc! { "$set": { "is_alive": is_alive() } },
        ];
        let last: Vec<_> = starts.aggregate(last).await?.try_collect().await?;
        // One that an older version has completed has no numbers of its own, and neither has one that is not completed.
        let unknown = runs.iter().filter(|run| !run.contains_key("rejected"));
        let unknown = unknown.map(|run| run.get_i64("_id"));
        let unknown = unknown.collect::<Result<Vec<_>, _>>()?;
        let mut totals = match unknown.is_empty() {
            true => HashMap::new(),
            false => {
                let mut session = self.client.start_session().await?;
                self.totals(&mut session, ReadConcern::majority(), &unknown)
                    .await?
            }
        };
        let (sums, last) = (by_number(sums, "_id")?, by_number(last, "run")?);
        let infos = runs.iter().map(|run| {
            let mut info = run_info(run)?;
            let Totals { counts, left_out } = match totals.remove(&info.run) {
                Some(totals) => totals,
                None => own_totals(run)?.unwrap_or_default(),
            };
            (info.counts, info.left_out) = (counts, left_out);
            if let Some(sums) = sums.get(&info.run) {
                info.starts = sums.get_i64("starts")?.try_into()?;
                info.at_work = sums.get_i64("at_work")?.try_into()?;
            }
            info.last_start = last.get(&info.run).map(start_info).transpose()?;
            Ok(info)
        });
        infos.collect()
    }

    /// Marks the run as completed, unless there is something left to do in it.
    async fn complete(
        &self,
        session: &mut ClientSession,
        run: i64,
        value: &Value,
        begun: &[String],
    ) -> Result<Finished> {
        let runs = self.of("run");
        let totals = loop {
            // Only what is sure, because a failover could come before the run is completed. It can also come between two of these
            // reads, and then a step could be missing that is counted here. But in a session none is older than the one before.
            let found = runs.find_one(doc! { "_id": run });
            let found = found.session(&mut *session).await?;
            let found = found.unwrap_or_default();
            match found.get_str("state") {
                Ok("completed") => break self.totals_of(session, &found).await?,
                Ok("open") => {}
                Ok("abandoned") | Err(_) => {
                    return Err(Error::new(ErrorKind::Abandoned, "the run was given up").into());
                }
                Ok(other) => return Err(unknown_state(other).into()),
            }
            let sure = ReadConcern::majority();
            let undone = self.undone(session, sure.clone(), run, "", begun).await?;
            if !undone.is_empty() {
                return Ok(Finished::Undone(undone));
            }
            let totals = self.totals(session, sure, &[run]).await?;
            let totals = totals.into_values().next().unwrap_or_default();
            let Totals { counts, left_out } = totals;
            // Does not match if there was a split since then.
            let as_found =
                doc! { "_id": run, "state": "open", "steps": found.get_i64("steps").unwrap_or(0) };
            let done = vec![doc! { "$set": {
                "state": "completed", "value": value.to_string(), "ended_at": "$$NOW", "read": number(counts.read)?,
                "written": number(counts.written)?, "rejected": number(counts.rejected)?, "in_doubt": number(counts.in_doubt)?,
                "left_out": number(left_out)?,
            } }];
            if runs.update_one(as_found, done).await?.matched_count == 1 {
                break totals;
            }
        };
        // Those of parts whose last owner did not come to it. Whoever has completed the run may not have come to this either.
        self.of("lease").delete_many(doc! { "run": run }).await?;
        Ok(Finished::Completed(totals))
    }

    async fn take_part(
        &self,
        at: &StepId,
        start: i64,
        owner: i64,
        lease: Duration,
        except: &[i32],
        seen: &[String],
    ) -> Result<Take> {
        // Before the step, because nothing changes any more once the run has ended.
        let (known, open, lost) = join3(
            self.knows(at.run, start),
            self.is_open(at.run),
            self.not_done(at.run, seen),
        )
        .await;
        if !known? {
            return Ok(Take::Closed);
        }
        let (open, lost) = (open?, lost?);
        // As new as it gets, so that whoever was told that it is split already finds it.
        let this = doc! { "_id": step_id(at) };
        let Some(step) = self.newest("step", this.clone()).await? else {
            return Ok(if open { Take::NotSplit } else { Take::Closed });
        };
        if step.contains_key("closing") {
            // Whoever has begun with that may have died.
            self.close(&step).await?;
            return Ok(Take::Wait);
        }
        if !open || step.contains_key("failure") || step.contains_key("renamed_to") {
            let left = self.left(&step, at, except, open).await?;
            if !open
                && let Take::Done(Done {
                    renamed_to: Some(its),
                    ..
                }) = &left
            {
                // Others can have ended the run before that step was done, or had its parts.
                let its = StepId {
                    run: at.run,
                    step: its.as_str().into(),
                };
                if self.done(&its).await?.is_none() {
                    return Ok(Take::Closed);
                }
            }
            return Ok(left);
        }
        let mut step = step;
        if !step.get_bool("ready")? {
            // Whoever stored the split died before that, or came so late with it that the part around the
            // step has another owner, who may do without it.
            if !self.has_around(at, start).await? {
                return Ok(Take::NotSplit);
            }
            // A failover can still take it back, and then the next split can be another one. So this goes on with what is sure.
            step = match self.of("step").find_one(this).await? {
                Some(sure) if !sure.contains_key("closing") => sure,
                _ => return Ok(Take::Wait),
            };
            if !self.takes_names(&step).await? {
                return Ok(Take::Wait);
            }
            if !step.get_bool("ready")? && !self.unfold(&step).await? {
                return Ok(Take::Closed);
            }
        }
        let (leases, parts) = (self.of("lease"), self.of("part"));
        let mut among = 1;
        loop {
            // An earlier call with this number can have taken a part before its answer was lost.
            let mine = doc! { "run": at.run, "step": &*at.step, "owner": owner };
            let mine = self.newest("lease", mine).await?.into_iter().collect();
            let free = match self.look_at(mine, owner).await?.pop() {
                Some(mine) => Some(mine),
                None => self.choose(at, owner, except, among).await?,
            };
            let Some(free) = free else {
                let left = self.left(&step, at, except, open).await?;
                return Ok(match left {
                    Take::Wait if !lost.is_empty() => Take::Undone(lost),
                    left => left,
                });
            };
            if !lost.is_empty() {
                return Ok(Take::Undone(lost));
            }
            let (old, saves, vanished, last) = (free.lease, free.saves, free.vanished, free.last);
            let (id, turn) = (old.get_str("_id")?, old.get_i64("turn")?);
            let taken = old.get_i32("taken")? + i32::from(old.get_i64("owner")? != owner);
            // Exactly as it was read, because its owner may have come back and renewed it.
            let mut as_read = doc! {
                "_id": id, "turn": turn, "owner": old.get_i64("owner")?, "until": *old.get_datetime("until")?,
            };
            if !seen.is_empty() {
                // If a failover takes a step away just now, the part has to stay with its last owner, who can
                // still be at work: only its lease has run out. So the lease gets a mark, and then comes one
                // more look at the steps. A failover that takes a step away after that takes the mark away as
                // well, because it is newer, and then the lease is not as it was read.
                let mark = random();
                let marked = doc! { "$push": { "marks": mark } };
                leases.update_one(as_read.clone(), marked).await?;
                let lost = self.not_done(at.run, seen).await?;
                if !lost.is_empty() {
                    return Ok(Take::Undone(lost));
                }
                as_read.insert("marks", mark);
            }
            let (factor, next) = (2_u32.pow(vanished.try_into()?), random());
            let new = vec![
                doc! { "$set": {
                    "owner": owner, "start": start, "vanished": vanished, "seq": saves, "taken": taken, "turn": next,
                    "until": { "$add": ["$$NOW", i64::try_from((lease * factor).as_millis())?] },
                } },
                doc! { "$unset": "marks" },
            ];
            let updated = leases.find_one_and_update(as_read, new).await;
            if updated.as_ref().is_err_and(there_already) {
                // The earlier call is still under way, and has taken another part just now.
                continue;
            }
            let Some(before) = updated? else {
                // Somebody was faster. If everybody tries the first one again, all but one of them
                // lose again.
                among *= 2;
                continue;
            };
            // One of ours is in use: another call with this number was quicker.
            let is_ours = before.get_i64("by").is_ok_and(|by| by == owner);
            if let Some(session) = before.get_document("session").ok().filter(|_| !is_ours) {
                // The transaction that the last owner may have left open, perhaps since we looked for a
                // part. If this is not allowed, the next line waits until the server ends it.
                self.kill(vec![session.clone()]).await?;
            }
            // Waits for a chunk that the old owner is just committing, and then sees it. If this line
            // comes so late that our lease has run out, it takes nothing from the next owner. A part that is
            // done by now stays with its last owner, who may still have to find that out (R18).
            let part = parts
                .find_one_and_update(
                    doc! { "_id": id, "owner": last, "done": false },
                    doc! { "$set": { "owner": owner } },
                )
                .return_document(ReturnDocument::After);
            let Some(part) = part.await? else {
                // If it is done, the next look at our lease deletes it.
                continue;
            };
            let (goes_on, closed) = join(self.goes_on(at.run, start), self.is_closed(at)).await;
            let (goes_on, closed) = (goes_on?, closed?);
            if !goes_on || closed {
                // The lease still names its session. If an earlier call with this number was quicker, the owner can be in a
                // transaction there.
                let mine = doc! { "_id": id, "owner": owner };
                leases.update_one(mine, nobody()).await?;
                return Ok(if goes_on { Take::Wait } else { Take::Closed });
            }
            let mut claim = Claim::new(at.clone(), part.get_i32("part")?, owner);
            claim.seq = part.get_i64("seq")?;
            claim.input = json(&part, "input")?.unwrap_or_default();
            claim.source = json(&part, "source")?;
            claim.settings = json(&part, "settings")?;
            claim.position = json(&part, "position")?;
            claim.sending = json(&part, "sending")?;
            claim.counts = counts(&part)?;
            claim.again = taken > 1;
            claim.lease = lease * factor;
            claim.parts = step.get_i32("parts")?;
            claim.saves = saves;
            lock(&self.sessions).has_turn(start, owner, id, next);
            return Ok(Take::Part(claim));
        }
    }

    /// Asks the server whether the transaction still goes on.
    async fn ask(&self, tx: &mut MongoTx, claim: &Claim) -> Result<(), CommitError> {
        // For what the first statement has read, because on another shard this could begin a transaction.
        let lease = doc! { "_id": id(&claim.at, claim.part) };
        let leases = self.of("lease");
        let read = leases.find_one(lease).session(&mut **tx).await;
        read.map(|_| ()).map_err(refused)
    }

    /// Puts everything into the transaction.
    async fn save_in(
        &self,
        tx: &mut MongoTx,
        claim: &Claim,
        save: &Save,
    ) -> Result<(), CommitError> {
        let (parts, rejects) = (self.of("part"), self.of("reject"));
        let mine =
            doc! { "_id": id(&claim.at, claim.part), "owner": claim.owner, "seq": save.seq - 1 };
        // It says when that was, for the items that are set aside.
        let saved = parts
            .find_one_and_update(mine, changes(save).map_err(CommitError::Refused)?)
            .projection(doc! { "_id": 0, "saved_at": 1 })
            .return_document(ReturnDocument::After)
            .session(&mut **tx);
        // If somebody has taken the part since the transaction began, this is a conflict. If it was
        // before that, nothing matches.
        let Some(saved) = saved.await.map_err(refused)? else {
            return Err(CommitError::NotOwner);
        };
        if !save.rejects.is_empty() {
            let now = saved.get_datetime("saved_at");
            let now = *now.map_err(|e| CommitError::Refused(e.into()))?;
            let (run, step) = (claim.at.run, &claim.at.step);
            let rows = reject_rows(run, step, claim.part, now, &save.rejects);
            let rejects = rejects.insert_many(rows).session(&mut **tx);
            rejects.await.map_err(refused)?;
        }
        // From here on nobody else can take the part and begin a step inside of it.
        if let Some(inside) = &save.inside {
            // As new as it gets. Right after a failover the other reads can be older than what was acknowledged before. What a
            // failover would take back of this, it takes back together with the transaction.
            let new = ReadConcern::local();
            let undone = async {
                let mut session = self.client.start_session().await?;
                let (run, within) = (claim.at.run, &inside.within);
                let undone = self.undone(&mut session, new, run, within, &inside.begun);
                undone.await
            };
            let undone = undone.await.map_err(CommitError::Refused)?;
            if !undone.is_empty() {
                return Err(CommitError::Undone(undone));
            }
        }
        Ok(())
    }
}

/// A round of a run that nobody has started yet. The server says when that is, see [`unless_there`].
fn new_run(number: i64, job: &str, key: &str, round: i32) -> Document {
    doc! {
        "_id": number, "job": job, "key": key, "round": round, "state": "open", "params": null, "steps": 0_i64,
    }
}

/// What an upsert does to have this row there. It gets the time of the server as `created_at`, because only that clock counts (R33), and a row
/// that is there already stays as it is. The server works on all of the row for this, so it is not for a large one.
fn unless_there(row: Document) -> Vec<Document> {
    let is_new = doc! { "$eq": [{ "$type": "$created_at" }, "missing"] };
    let row = doc! { "$mergeObjects": [{ "$literal": row }, { "created_at": "$$NOW" }] };
    vec![doc! { "$replaceWith": { "$cond": [is_new, row, "$$ROOT"] } }]
}

/// The rows for items of a part that were set aside. `now` is the time of the server.
fn reject_rows<'a>(
    run: i64,
    step: &'a str,
    part: i32,
    now: DateTime,
    rejects: &'a [Reject],
) -> impl Iterator<Item = Document> + 'a {
    rejects.iter().map(move |reject| {
        let mut row = doc! {
            "run": run, "step": step, "part": part, "position": reject.position.to_string(), "kind": reject.kind,
            "reason": &reject.reason, "created_at": now,
        };
        if let Some(item) = &reject.item {
            row.insert("item", item);
        }
        row
    })
}

/// What a save changes in the row of its part.
fn changes(save: &Save) -> Result<Document> {
    let sending = save.sending.as_ref().map(Value::to_string);
    let mut set = doc! { "seq": save.seq, "done": save.done, "sending": sending };
    for (name, value) in [
        ("position", &save.position),
        ("source", &save.source),
        ("settings", &save.settings),
        ("output", &save.output),
    ] {
        if let Some(value) = value {
            set.insert(name, value.to_string());
        }
    }
    Ok(doc! {
        "$set": set, "$currentDate": { "saved_at": true },
        "$inc": {
            "read": number(save.counts.read)?, "written": number(save.counts.written)?,
            "rejected": number(save.counts.rejected)?, "in_doubt": number(save.counts.in_doubt)?,
        },
    })
}

/// A number as BSON has it.
fn number(number: u64) -> Result<i64> {
    Ok(i64::try_from(number)?)
}

/// What it means that the server refuses something in a transaction. If that was committed before, it was the function, also
/// if the driver does not know of it (R20).
fn refused(error: mongodb::error::Error) -> CommitError {
    match errors::is_committed(&error) {
        true => CommitError::Ended,
        false => CommitError::Refused(error.into()),
    }
}

/// The `_id`s of the parts that a step is inside of. The one directly around it comes last.
fn parts_around(run: i64, step: &str) -> Vec<String> {
    let parts = step.match_indices(" > ").filter_map(|(end, _)| {
        let (step, part) = step[..end].strip_suffix(']')?.rsplit_once('[')?;
        Some(format!("{run}/{step}/{part}"))
    });
    parts.collect()
}

/// What the names of the steps inside of the part of this lease begin with.
fn inside_of(lease: &Document) -> Result<String> {
    let (step, part) = (lease.get_str("step")?, lease.get_i32("part")?);
    Ok(format!("{step}[{part}] > "))
}

/// The names of the steps inside of the parts of a step, such as `files[3] > load`. The range is for the index, and the
/// backslash is the character after the bracket. Others can be in it as well, such as a step `files[old]` at the top.
fn inside_of_step(step: &str) -> Document {
    // Between `\Q` and `\E` no character means anything else.
    let name = step.replace(r"\E", r"\E\\E\Q");
    doc! {
        "$gte": format!("{step}["), "$lt": format!("{step}\\"),
        "$regex": format!(r"^\Q{name}\E\[[0-9]+\] > "),
    }
}

/// The rows of a step and of those inside of its parts.
fn its(run: i64, step: &str) -> Document {
    doc! { "run": run, "$or": [{ "step": step }, { "step": inside_of_step(step) }] }
}

/// For the names of the steps in a part. `within` ends with a space or is empty.
fn beginning_with(within: &str) -> Document {
    match within.strip_suffix(' ') {
        // The first text after all of them.
        Some(start) => doc! { "$gte": within, "$lt": format!("{start}!") },
        None => doc! { "$gte": "" },
    }
}

/// Before another look at something that is about to change.
async fn pause() {
    tokio::time::sleep(Duration::from_millis(10)).await;
}

/// Refuses a run in a state that this version does not know (R6).
fn check_state(run: &Document) -> Result<()> {
    match run.get_str("state")? {
        "open" | "completed" | "abandoned" => Ok(()),
        other => Err(unknown_state(other).into()),
    }
}

fn is_completed(run: Document) -> bool {
    is_text(&run, "state", "completed")
}

/// The errors of bson 3 cannot be compared, and a program can turn on the feature `bson-3` of the driver.
fn is_text(row: &Document, name: &str, text: &str) -> bool {
    row.get_str(name).is_ok_and(|is| is == text)
}

fn primary() -> SelectionCriteria {
    SelectionCriteria::ReadPreference(ReadPreference::Primary)
}

fn step_id(at: &StepId) -> String {
    format!("{}/{}", at.run, at.step)
}

fn id(at: &StepId, part: i32) -> String {
    format!("{}/{}/{part}", at.run, at.step)
}

/// Finds a part, or its lease, as long as it still belongs to this owner.
fn mine(claim: &Claim) -> Document {
    doc! { "_id": id(&claim.at, claim.part), "owner": claim.owner }
}

/// What takes a lease or a part from its owner.
fn nobody() -> Document {
    doc! { "$set": { "owner": 0_i64 } }
}

fn lost(why: &str) -> BoxError {
    Error::new(ErrorKind::Lost, why).into()
}

fn json(row: &Document, name: &str) -> Result<Option<Value>> {
    match row.get_str(name) {
        Ok(text) => Ok(Some(serde_json::from_str(text)?)),
        Err(_) => Ok(None),
    }
}

fn counts(row: &Document) -> Result<Counts> {
    Ok(Counts {
        read: row.get_i64("read")?.try_into()?,
        written: row.get_i64("written")?.try_into()?,
        rejected: row.get_i64("rejected")?.try_into()?,
        in_doubt: row.get_i64("in_doubt")?.try_into()?,
    })
}

/// The rows by the number that they have under this name. There can be a hundred thousand of them.
fn by_number(rows: Vec<Document>, name: &str) -> Result<HashMap<i64, Document>> {
    let rows = rows.into_iter();
    rows.map(|row| Ok((row.get_i64(name)?, row))).collect()
}

/// What was done in a run, if that is in its own row: once it is completed, unless an older version has done that.
fn own_totals(run: &Document) -> Result<Option<Totals>> {
    if !run.contains_key("rejected") {
        return Ok(None);
    }
    Ok(Some(Totals {
        counts: counts(run)?,
        left_out: run.get_i64("left_out")?.try_into()?,
    }))
}

/// A time as BSON has it.
fn millis(time: Duration) -> Result<i64> {
    Ok(i64::try_from(time.as_millis())?)
}

/// A time that has to be there.
fn time(row: &Document, name: &str) -> Result<SystemTime> {
    Ok(row.get_datetime(name)?.to_system_time())
}

/// For an address of which the driver can make nothing.
fn unreadable(error: mongodb::error::Error) -> BoxError {
    let what = "the address of the database cannot be read";
    Error::new(ErrorKind::Misuse, what).because(error).into()
}

fn misuse(what: String) -> BoxError {
    Error::new(ErrorKind::Misuse, what).into()
}

fn is_unknown(job: &str, key: &str) -> BoxError {
    misuse(format!("there is no run `{key}` of `{job}`"))
}

fn is_not_open(job: &str, key: &str) -> BoxError {
    misuse(format!("the run `{key}` of `{job}` is not open"))
}

/// The answer to `again` for a run that is open.
fn is_open(job: &str, key: &str) -> BoxError {
    misuse(format!(
        "the run `{key}` of `{job}` is open, and its next start goes on with it. To begin it anew all the same, give it \
         up with `abandon` first"
    ))
}

/// Until when a start counts as alive. A process of version 0.0.1 can still be at work after the collections were brought up to date.
/// It only says when it was heard of, and most have the usual lease. One that says more can be heard of after that once more: if it
/// was about to end and has died, it is dead all the same.
fn alive_until(row: &str) -> Document {
    let [until, seen] = ["until", "seen_at"].map(|name| format!("${row}{name}"));
    let usual = doc! { "$add": [&seen, 30_000_i64] };
    doc! { "$ifNull": [until, usual] }
}

/// Whether a start is at work, as far as anybody knows.
fn is_alive() -> Document {
    doc! { "$and": [
        { "$eq": [{ "$type": "$ended_at" }, "missing"] }, { "$gte": [alive_until(""), "$$NOW"] },
    ] }
}

/// The time so long ago.
fn ago(time: Duration) -> Result<Document> {
    Ok(doc! { "$subtract": ["$$NOW", millis(time.min(HUNDRED_YEARS))?] })
}

/// A number that nobody has had before.
fn random() -> i64 {
    let bytes = mongodb::bson::Uuid::new().bytes();
    i64::from_be_bytes(bytes[..8].try_into().expect("a UUID has 16 bytes")) >> 1 & i64::MAX
}

impl Store for Mongo {
    type Tx = MongoTx;

    fn open<'a>(
        &'a self,
        job: &'a str,
        key: &'a str,
        params: &'a Value,
        start: i64,
        lease: Duration,
        alone: bool,
    ) -> Fut<'a, Result<Opened>> {
        Box::pin(async move {
            // What was sent for a call that was cut off can still arrive. So the calls have numbers, and the last one counts.
            static CALLS: AtomicI64 = AtomicI64::new(1);
            let call = CALLS.fetch_add(1, Relaxed);
            let runs = self.of("run");
            let (number, run) = loop {
                let Some(run) = self.sure_run(job, key).await? else {
                    // The server looks once more in the same call. By then others can have made the run, begun it anew and
                    // deleted the first round.
                    let these = doc! { "job": job, "key": key };
                    // Not the number of the start, which can ask again after the run was deleted. Whatever is still on its way to that one
                    // must not reach the next one.
                    let mut new = new_run(random(), job, key, 1);
                    new.insert("params", params.to_string());
                    match runs.update_one(these, unless_there(new)).upsert(true).await {
                        Err(e) if !there_already(&e) => return Err(e.into()),
                        _ => continue,
                    }
                };
                let number = run.get_i64("_id")?;
                if run.get_str("params").is_ok() {
                    break (number, run);
                }
                // `again` leaves the parameters to the next start.
                let first = doc! { "$set": { "params": params.to_string() } };
                runs.update_one(doc! { "_id": number, "params": null }, first)
                    .await?;
            };
            let (mut other, mut totals) = (None, Totals::default());
            let state = match run.get_str("state")? {
                "completed" => {
                    let mut session = self.client.start_session().await?;
                    totals = self.totals_of(&mut session, &run).await?;
                    RunState::Completed(json(&run, "value")?.unwrap_or_default())
                }
                "abandoned" => RunState::Abandoned,
                "open" => {
                    // Nobody works in a round as long as an earlier one that was given up has an owner.
                    if run.get_i32("round")? > 1 {
                        self.leaves(job, key).await?;
                    }
                    let start = (start, call);
                    other = self.begin_start(number, start, lease, alone).await?;
                    RunState::Open
                }
                other => return Err(unknown_state(other).into()),
            };
            Ok(Opened {
                run: number,
                state,
                params: json(&run, "params")?.unwrap_or_default(),
                other,
                totals,
            })
        })
    }

    fn finish<'a>(
        &'a self,
        run: i64,
        start: i64,
        ending: &'a Ending,
        begun: &'a [String],
    ) -> Fut<'a, Result<Finished>> {
        Box::pin(async move {
            let mut session = self.client.start_session().await?;
            // Written and not only read. Whatever is read after this in the session is not older.
            let starts = self.of("start");
            let known = starts.update_one(
                doc! { "_id": start, "run": run },
                vec![doc! { "$set": { "seen_at": "$$NOW" } }],
            );
            let known = known.session(&mut session).await?.matched_count == 1;
            let mut finished = Finished::Ended;
            let (ending, failure) = match ending {
                Ending::Completed(_) if !known => {
                    let what = "the database does not know this start any more, so it has lost its last commits";
                    return Err(Error::new(ErrorKind::Database, what).into());
                }
                _ if !known => return Ok(finished),
                Ending::Completed(value) => {
                    finished = self.complete(&mut session, run, value, begun).await?;
                    if let Finished::Undone(_) = finished {
                        return Ok(finished);
                    }
                    ("completed", None)
                }
                Ending::AlreadyCompleted => ("completed", None),
                Ending::Stopped(why) => ("stopped", why.as_ref()),
                Ending::Failed(failure) => ("failed", Some(failure)),
                Ending::Refused(why) => ("refused", Some(why)),
            };
            // Before the parts, so that a `take` that is on its way for too long keeps none.
            let ended = vec![
                doc! { "$set": { "ended_at": "$$NOW", "ending": ending, "failure": failure.map(|f| doc! { "$literal": f }) } },
            ];
            starts.update_one(doc! { "_id": start }, ended).await?;
            // What is still open would lock its rows for a minute. If it cannot be ended here, its session is still in the
            // lease, and the next owner ends it.
            let _ = self.end_unsure(|its| its.start == start).await;
            let mine = doc! { "run": run, "start": start, "owner": { "$ne": 0_i64 } };
            self.of("lease").update_many(mine, nobody()).await?;
            Ok(finished)
        })
    }

    fn unfinished<'a>(
        &'a self,
        run: i64,
        within: &'a str,
        begun: &'a [String],
    ) -> Fut<'a, Result<Vec<Unfinished>>> {
        Box::pin(async move {
            let mut session = self.client.start_session().await?;
            let sure = ReadConcern::majority();
            let steps = self.undone(&mut session, sure, run, within, begun);
            let mut steps = steps.await?;
            steps.retain(|step| !step[within.len()..].contains(" > "));
            // A process that was frozen in the middle of a split can leave a step in a run that others
            // have completed.
            let runs = self.of("run");
            let run_row = runs.find_one(doc! { "_id": run }).await?;
            if steps.is_empty() || run_row.is_some_and(is_completed) {
                return Ok(vec![]);
            }
            let owned = doc! {
                "run": run, "step": { "$in": &steps }, "owner": { "$ne": 0_i64 },
                "$expr": { "$gte": ["$until", "$$NOW"] },
            };
            let owned: Vec<_> = self.of("lease").find(owned).await?.try_collect().await?;
            let is_owned = |step: &str| owned.iter().any(|lease| is_text(lease, "step", step));
            let steps = steps.into_iter().map(|step| Unfinished {
                owned: is_owned(&step),
                step,
            });
            Ok(steps.collect())
        })
    }

    fn begun<'a>(&'a self, run: i64, within: &'a str) -> Fut<'a, Result<Vec<String>>> {
        Box::pin(async move {
            // As new as it gets, and also those whose parts are not made yet. The name of a step comes before
            // the names of those inside of its parts.
            let steps = self.of("step");
            let steps = steps
                .find(doc! { "run": run, "step": beginning_with(within) })
                .sort(doc! { "step": 1 })
                .limit(10)
                .projection(doc! { "step": 1 })
                .read_concern(ReadConcern::local());
            let steps: Vec<_> = steps.await?.try_collect().await?;
            let steps = steps
                .iter()
                .map(|step| step.get_str("step").map(Into::into));
            let mut steps = steps.collect::<Result<Vec<String>, _>>()?;
            steps.retain(|step| !step[within.len()..].contains(" > "));
            Ok(steps)
        })
    }

    fn split<'a>(
        &'a self,
        at: &'a StepId,
        start: i64,
        inputs: &'a [Value],
        around: Option<&'a Claim>,
        seen: &'a [String],
        formerly: &'a [String],
    ) -> Fut<'a, Result<Vec<String>>> {
        Box::pin(async move {
            if !self.goes_on(at.run, start).await? {
                return Ok(vec![]);
            }
            let has_around = async || match around {
                Some(around) => {
                    let its = doc! { "_id": id(&around.at, around.part), "owner": around.owner };
                    self.is_there("lease", its).await
                }
                None => Ok(true),
            };
            if !has_around().await? {
                return Ok(vec![]);
            }
            let lost = self.not_done(at.run, seen).await?;
            if !lost.is_empty() {
                return Ok(lost);
            }
            let texts: Vec<_> = inputs.iter().map(Value::to_string).collect();
            // What BSON needs for a text beside its bytes is less than this.
            if texts.iter().map(|text| text.len() + 16).sum::<usize>() > LARGEST {
                return Err(misuse(format!(
                    "the inputs of its {} parts are too large. They have to go into one document, and MongoDB allows \
                     16 MB. Make fewer parts with more work in each",
                    inputs.len()
                )));
            }
            let mut step = doc! {
                "_id": step_id(at), "run": at.run, "step": &*at.step, "parts": i32::try_from(inputs.len())?,
                "inputs": texts, "ready": false, "start": start, "created_at": DateTime::now(),
            };
            if !formerly.is_empty() {
                step.insert("formerly", formerly);
            }
            // One write and no transaction, so that a process that dies here holds nobody up.
            match self.of("step").insert_one(&step).await {
                Err(e) if there_already(&e) => {}
                Err(e) => return Err(e.into()),
                // If the part around it got another owner before this was stored, that one may do without this
                // step. Every later one finds it.
                Ok(_) if !has_around().await? => {}
                Ok(_) => {
                    if self.takes_names(&step).await? {
                        self.unfold(&step).await?;
                    }
                }
            }
            Ok(vec![])
        })
    }

    fn take<'a>(
        &'a self,
        at: &'a StepId,
        start: i64,
        owner: i64,
        lease: Duration,
        except: &'a [i32],
        seen: &'a [String],
    ) -> Fut<'a, Result<Take>> {
        Box::pin(self.take_part(at, start, owner, lease, except, seen))
    }

    fn done<'a>(&'a self, at: &'a StepId) -> Fut<'a, Result<Option<Done>>> {
        Box::pin(async move {
            let steps = self.of("step");
            loop {
                // What is sure, once that is the last state as well. Right after a failover it can look older than what was
                // acknowledged before.
                let this = doc! { "_id": step_id(at) };
                let (new, sure) = (self.newest("step", this.clone()), steps.find_one(this));
                let (new, sure) = join(new, sure.into_future()).await;
                let sure = sure?;
                if new? != sure {
                    pause().await;
                    continue;
                }
                let Some(step) = sure else {
                    return Ok(None);
                };
                if step.contains_key("closing") {
                    // Whoever has begun with that may have died. It can have no parts, and is not done all the same.
                    self.close(&step).await?;
                    continue;
                }
                match self.left(&step, at, &[], false).await? {
                    Take::Done(done) => return Ok(Some(done)),
                    // It is another name, and where that leads to is about to change.
                    Take::Wait if step.contains_key("renamed_to") => {}
                    // In a run that is not open any more nothing else is of interest.
                    _ => return Ok(None),
                }
            }
        })
    }

    fn rejected<'a>(&'a self, at: &'a StepId) -> Fut<'a, Result<u64>> {
        Box::pin(async move {
            // As new as it gets, because the other parts of the step count as well.
            let sum = [
                doc! { "$match": { "run": at.run, "step": &*at.step } },
                doc! { "$group": { "_id": null, "rejected": { "$sum": "$rejected" } } },
            ];
            let parts = self.of("part");
            let sum = parts.aggregate(sum).read_concern(ReadConcern::local());
            let sum: Vec<_> = sum.await?.try_collect().await?;
            let sum = sum.first().map_or(Ok(0), |sum| sum.get_i64("rejected"))?;
            Ok(sum.try_into()?)
        })
    }

    fn fail<'a>(
        &'a self,
        at: &'a StepId,
        start: i64,
        failure: &'a str,
        formerly: &'a [String],
    ) -> Fut<'a, Result<()>> {
        Box::pin(async move {
            if !self.goes_on(at.run, start).await? {
                return Ok(());
            }
            let steps = self.of("step");
            loop {
                let this = doc! { "_id": step_id(at) };
                let Some(step) = self.newest("step", this.clone()).await? else {
                    let mut step = doc! {
                        "_id": step_id(at), "run": at.run, "step": &*at.step, "parts": 0, "start": start,
                    };
                    // With older names it is like one whose split was cut off, and that somebody is about to end.
                    step.extend(match formerly.is_empty() {
                        true => doc! { "ready": true, "failure": failure },
                        false => doc! { "ready": false, "formerly": formerly, "closing": failure },
                    });
                    let made = steps
                        .update_one(this, unless_there(step.clone()))
                        .upsert(true);
                    match made.await {
                        Err(e) if there_already(&e) => continue,
                        Ok(made) if made.upserted_id.is_none() => continue,
                        made => made?,
                    };
                    if !formerly.is_empty() {
                        self.close(&step).await?;
                    }
                    return Ok(());
                };
                if step.contains_key("closing") {
                    self.close(&step).await?;
                    continue;
                }
                if let Take::Done(_) = self.left(&step, at, &[], false).await? {
                    return Ok(());
                }
                self.mark(at, failure).await?;
            }
        })
    }

    fn beat<'a>(
        &'a self,
        start: i64,
        lease: Duration,
        owners: &'a [(i64, Duration)],
    ) -> Fut<'a, Result<Beat>> {
        Box::pin(async move {
            let (starts, leases) = (self.with(&self.own, "start"), self.with(&self.own, "lease"));
            let until = doc! { "$add": ["$$NOW", millis(lease)?] };
            let seen = vec![doc! { "$set": { "seen_at": "$$NOW", "until": until } }];
            let start = starts
                .find_one_and_update(doc! { "_id": start }, seen)
                .await?;
            let stop = start.is_some_and(|start| {
                let asked = start.get_array("stop").map(Vec::as_slice);
                let run = start.get_i64("run").ok();
                let asked = asked.unwrap_or_default().iter();
                run.is_some() && asked.map(Bson::as_i64).any(|asked| asked == run)
            });
            let mut by_length = BTreeMap::<_, Vec<i64>>::new();
            for (owner, lease) in owners {
                by_length.entry(*lease).or_default().push(*owner);
            }
            for (lease, owners) in by_length {
                let until = doc! { "$add": ["$$NOW", millis(lease)?] };
                let new = vec![doc! { "$set": { "until": until } }];
                leases
                    .update_many(doc! { "owner": { "$in": owners } }, new)
                    .await?;
            }
            let all: Vec<_> = owners.iter().map(|(owner, _)| *owner).collect();
            let held = leases.find(doc! { "owner": { "$in": &all } });
            let held: Vec<_> = held.await?.try_collect().await?;
            let is_held = |owner: &i64| {
                held.iter()
                    .any(|lease| lease.get_i64("owner").is_ok_and(|is| is == *owner))
            };
            let lost = all.into_iter().filter(|owner| !is_held(owner)).collect();
            Ok(Beat { lost, stop })
        })
    }

    fn note<'a>(&'a self, run: i64, start: i64, work: &'a [Work]) -> Fut<'a, Result<()>> {
        Box::pin(async move {
            let at_work = doc! { "_id": start, "run": run, "ended_at": null };
            let at_work = self.with(&self.own, "start").find_one(at_work).await?;
            if at_work.is_none() || work.is_empty() {
                return Ok(());
            }
            let rows = work.iter().map(|work| {
                let Work { counts, times, .. } = work;
                let text = |text: Option<&str>| text.map(|text| doc! { "$literal": text });
                let row = doc! { "$set": {
                    "run": run, "start": start, "step": { "$literal": &*work.step },
                    // The start has come to the step when it did so the first time.
                    "began_at": { "$ifNull": ["$began_at", ago(work.began)?] },
                    "seen_at": "$$NOW", "ended_at": work.ended.map(ago).transpose()?,
                    "ending": text(work.ending), "failure": text(work.failure.as_deref()), "parts": number(work.parts)?,
                    "read": number(counts.read)?, "written": number(counts.written)?, "rejected": number(counts.rejected)?,
                    "in_doubt": number(counts.in_doubt)?, "chunks": number(times.chunks)?, "tries": number(times.tries)?,
                    "read_ms": millis(times.read)?, "work_ms": millis(times.work)?, "write_ms": millis(times.write)?,
                    "save_ms": millis(times.save)?, "wait_ms": millis(times.wait)?,
                } };
                let its = doc! { "_id": format!("{start}/{}", work.step) };
                Ok(doc! { "q": its, "u": [row], "upsert": true })
            });
            // One call for all of them. The driver has none for that which older servers understand.
            let all = doc! {
                "update": "batchwright_work", "updates": rows.collect::<Result<Vec<_>>>()?, "ordered": false,
                "writeConcern": { "w": "majority" },
            };
            let database = self.own.database(&self.database);
            let noted = database.run_command(all).selection_criteria(primary());
            let noted = noted.await?;
            match noted.get_array("writeErrors") {
                Ok(errors) => Err(format!("the server refuses some rows: {errors:?}").into()),
                Err(_) => Ok(()),
            }
        })
    }

    fn sign_of_life(&self) -> Fut<'_, Result<()>> {
        Box::pin(async move {
            let database = self.own.database(&self.database);
            database.run_command(doc! { "ping": 1 }).await?;
            Ok(())
        })
    }

    fn release(&self, owner: i64) -> Fut<'_, Result<()>> {
        Box::pin(async move {
            // The next owner ends what is still open, so the lease only forgets a session in which nothing is.
            let _ = self.end_unsure(|its| its.owner == owner).await;
            let over = lock(&self.sessions).leave(owner);
            let is_over = doc! { "$in": ["$session", { "$literal": over.clone() }] };
            let free = vec![doc! { "$set": {
                "owner": 0_i64, "session": { "$cond": [is_over, "$$REMOVE", "$session"] },
            } }];
            let mine = doc! { "owner": owner };
            let lease = self.of("lease").find_one_and_update(mine, free).await?;
            let is_over = |session: &_| over.contains(session);
            lease.map_or(Ok(()), |lease| lock(&self.sessions).free(&lease, is_over))
        })
    }

    fn room(&self, is_urgent: bool) -> Fut<'_, Room> {
        Box::pin(async move {
            match &self.rooms {
                Some(rooms) => rooms.room(is_urgent).await,
                None => Room::default(),
            }
        })
    }

    fn begin<'a>(&'a self, claim: &'a Claim) -> Fut<'a, Result<MongoTx>> {
        Box::pin(async move {
            let leases = self.of("lease");
            loop {
                // The number of the last transaction is about to be written over, and then nobody else
                // could end it.
                self.end_unsure(|its| its.owner == claim.owner).await?;
                let next = lock(&self.sessions).next(claim);
                let next = next.ok_or_else(|| lost("this process has given the part back"))?;
                let turn = next.0.number;
                let mut tx = self.transaction(claim.owner, next).await?;
                // Leaves its number, so that the next owner can end this transaction. If this process
                // dies in it, its locks would stay for a minute.
                let mut lease = mine(claim);
                lease.insert("turn", turn);
                let named = doc! { "$set": { "session": tx.id().clone(), "by": claim.owner } };
                let named = leases.update_one(lease.clone(), named).into_future();
                // A transaction begins with its first statement. If that was one of the job, it could
                // arrive after somebody has ended this transaction, and would begin it anew. Whoever does
                // that has changed the lease before, so then this one does not find it.
                let begun = leases.find_one(lease).session(&mut *tx).into_future();
                let (named, begun) = join(named, begun).await;
                if named?.matched_count == 1 && begun?.is_some() {
                    return Ok(tx);
                }
                // The part can still belong to the owner, but under another `turn`.
                let lease = self.newest("lease", mine(claim)).await?.unwrap_or_default();
                let now = lease.get_i64("turn").unwrap_or(turn);
                let start = lease.get_i64("start").unwrap_or_default();
                // Whoever gives the run up may have been there before a late call has taken the part once more.
                if now == turn || !self.goes_on(claim.at.run, start).await? {
                    return Err(lost("another process works on this part now"));
                }
                let id = lease.get_str("_id")?;
                lock(&self.sessions).has_turn(start, claim.owner, id, now);
            }
        })
    }

    fn check<'a>(
        &'a self,
        tx: &'a mut MongoTx,
        claim: &'a Claim,
    ) -> Fut<'a, Result<(), CommitError>> {
        Box::pin(async move {
            if tx.is_over().await {
                return Err(CommitError::Ended);
            }
            // MongoDB checks everything at once. But it ends the transaction if a statement fails, and
            // says so to the next one only. As long as it answers, all that the function can see is from before
            // the next owner.
            let refused = match self.ask(tx, claim).await {
                Err(CommitError::Refused(e)) => CommitError::Refused(e),
                answer => return answer,
            };
            // No failover takes back what another owner has committed, so this can go over any connection.
            Err(match self.newest("lease", mine(claim)).await {
                Ok(Some(_)) => refused,
                Ok(None) => CommitError::NotOwner,
                Err(e) => CommitError::Unknown(e),
            })
        })
    }

    fn commit<'a>(
        &'a self,
        mut tx: MongoTx,
        claim: &'a Claim,
        save: &'a Save,
    ) -> Fut<'a, Result<(), CommitError>> {
        Box::pin(async move {
            if tx.is_over().await {
                return Err(CommitError::Ended);
            }
            if let Err(mut e) = self.save_in(&mut tx, claim, save).await {
                // The server refuses what is too large without a look at the transaction.
                if matches!(e, CommitError::Refused(_))
                    && let Err(CommitError::Ended) = self.ask(&mut tx, claim).await
                {
                    e = CommitError::Ended;
                }
                // What the function has done must not get lost because the step is cut off while this waits (R20).
                // Whoever begins the next transaction ends this one.
                if !matches!(e, CommitError::Ended) {
                    self.rollback(tx).await;
                }
                return Err(e);
            }
            match tx.commit_transaction().await {
                Ok(()) => tx.has_ended(),
                Err(e) if e.contains_label(TRANSIENT_TRANSACTION_ERROR) => {
                    return Err(CommitError::Refused(e.into()));
                }
                Err(e) => return Err(CommitError::Unknown(e.into())),
            }
            if save.done {
                // If this gets lost, whoever finds the lease of a part that is done deletes it.
                if let Ok(Some(lease)) = self.of("lease").find_one_and_delete(mine(claim)).await {
                    let _ = lock(&self.sessions).free(&lease, |_| true);
                }
            }
            Ok(())
        })
    }

    fn rollback<'a>(&'a self, mut tx: MongoTx) -> Fut<'a, ()> {
        Box::pin(async move {
            let owner = tx.owner;
            let _ = tx.abort_transaction().await;
            // The driver does not say whether this worked.
            drop(tx);
            let _ = self.end_unsure(|its| its.owner == owner).await;
        })
    }

    fn settle<'a>(&'a self, claim: &'a Claim, seq: i64) -> Fut<'a, Result<Settled>> {
        Box::pin(async move {
            // If the commit never arrived, the transaction is still open.
            self.end_unsure(|its| its.owner == claim.owner).await?;
            // It can also be one of another process, and then its number is in the lease.
            let lease = self.newest("lease", mine(claim)).await?.unwrap_or_default();
            if let Ok(session) = lease.get_document("session")
                && !lock(&self.sessions).knows(session)
            {
                // That process can have its answer by now, and must not give the session back to its driver.
                let mut same = mine(claim);
                same.insert("session", session.clone());
                let other = doc! { "$set": { "turn": random() } };
                let changed = self.of("lease").update_one(same, other).await?;
                if changed.matched_count == 1 {
                    self.kill(vec![session.clone()]).await?;
                }
            }
            // A write waits for a transaction that has changed the same row.
            let row = self.of("part");
            let row = row
                .find_one_and_update(
                    doc! { "_id": id(&claim.at, claim.part) },
                    doc! { "$inc": { "settled": 1_i64 } },
                )
                .return_document(ReturnDocument::After);
            let Some(row) = row.await? else {
                return Ok(Settled::NotOwner);
            };
            Ok(match row.get_i64("owner")? == claim.owner {
                false => Settled::NotOwner,
                true if row.get_i64("seq")? >= seq => Settled::Saved,
                true => Settled::NotSaved,
            })
        })
    }

    fn cause(&self, error: &(dyn StdError + 'static)) -> Option<Cause> {
        errors::cause(error)
    }

    fn words(&self, error: &(dyn StdError + 'static)) -> Option<String> {
        errors::words(error)
    }

    fn prepare(&self) -> Fut<'_, Result<(), Error>> {
        Box::pin(Mongo::prepare(self))
    }

    fn now(&self) -> Fut<'_, Result<SystemTime, Error>> {
        let now = self.time_there();
        Box::pin(async { limited(now).await.map_err(|e| error("ask for the time", e)) })
    }

    fn abandon<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<(), Error>> {
        Box::pin(async move {
            let abandoned = async {
                // As new as it gets, because `again` can have made it just now.
                let run = self.known_run(job, key, ReadConcern::local()).await?;
                let run = run.get_i64("_id")?;
                let open = doc! { "_id": run, "state": { "$ne": "completed" } };
                let given_up = vec![doc! { "$set": { "state": "abandoned", "ended_at": "$$NOW" } }];
                let given_up = self.of("run").update_one(open, given_up).await?;
                if given_up.matched_count == 0 {
                    return Err(misuse(format!("the run `{key}` of `{job}` is completed")));
                }
                self.dispossess(doc! { "run": run }).await
            };
            limited(abandoned)
                .await
                .map_err(|e| error("give up the run", e))
        })
    }

    fn again<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<(), Error>> {
        let begun = async move {
            loop {
                let old = self.sure_run(job, key).await?;
                let old = old.ok_or_else(|| is_unknown(job, key))?;
                check_state(&old)?;
                // Also if it is open. Whoever has begun it may have died before this.
                self.leaves(job, key).await?;
                if is_text(&old, "state", "open") {
                    return Err(is_open(job, key));
                }
                let (next, round) = (random(), old.get_i32("round")? + 1);
                let new = new_run(next, job, key, round);
                // If the old one was deleted since we looked, this is as if that had come after it.
                let runs = self.of("run");
                let made = runs.update_one(doc! { "_id": next }, unless_there(new.clone()));
                let (is_new, open) = match made.upsert(true).await {
                    Ok(_) => (true, Some(new)),
                    Err(e) if there_already(&e) => {
                        let open = doc! { "job": job, "key": key, "state": "open" };
                        (false, self.newest("run", open).await?)
                    }
                    Err(e) => return Err(e.into()),
                };
                let Some(open) = open else {
                    // Somebody else has begun this round, and it is over by now.
                    pause().await;
                    continue;
                };
                let is_begun = match self.comes_last(&open).await? {
                    Round::Last if !is_new => return Err(is_open(job, key)),
                    Round::Last | Round::Moved => true,
                    // Somebody else has made it the next round. Or others have worked in it, and it is over by now.
                    Round::Changed => {
                        let moved = doc! { "_id": next, "round": { "$ne": round } };
                        is_new && !self.is_there("run", moved).await?
                    }
                };
                if is_begun {
                    // The old one can have been deleted since we looked, and another one begun and given up.
                    return self.leaves(job, key).await;
                }
            }
        };
        Box::pin(async {
            let begun = limited(begun).await;
            begun.map_err(|e| error("begin the run anew", e))
        })
    }

    fn unblock<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<(), Error>> {
        Box::pin(async move {
            let unblocked = async {
                let run = self.known_run(job, key, ReadConcern::local()).await?;
                let run = run.get_i64("_id")?;
                let free = doc! { "run": run, "$or": [{ "owner": 0_i64 }, { "$expr": { "$lt": ["$until", "$$NOW"] } }] };
                let anew = doc! { "$set": { "owner": 0_i64, "vanished": 0 } };
                self.of("lease").update_many(free, anew).await?;
                let now = vec![doc! { "$set": { "unblocked_at": "$$NOW" } }];
                self.of("run").update_one(doc! { "_id": run }, now).await?;
                Ok(())
            };
            limited(unblocked)
                .await
                .map_err(|e| error("unblock the run", e))
        })
    }

    fn stop<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<u64, Error>> {
        let asked = async move {
            let run = self.known_run(job, key, ReadConcern::local()).await?;
            if !is_text(&run, "state", "open") {
                return Err(is_not_open(job, key));
            }
            let run = run.get_i64("_id")?;
            let at_work = doc! {
                "run": run, "ended_at": null, "$expr": { "$gte": [alive_until(""), "$$NOW"] },
            };
            // Not only that it was asked, because a late call can write the start into another round. And beside what others have
            // asked of it, because this can come late as well.
            let stop = doc! { "$addToSet": { "stop": run } };
            let asked = self.of("start").update_many(at_work, stop).await?;
            Ok(asked.matched_count)
        };
        Box::pin(async { limited(asked).await.map_err(|e| error("stop the run", e)) })
    }

    fn drop_step<'a>(
        &'a self,
        job: &'a str,
        key: &'a str,
        step: &'a str,
    ) -> Fut<'a, Result<(), Error>> {
        let dropped = async move {
            let run = self.known_run(job, key, ReadConcern::local()).await?;
            if !is_text(&run, "state", "open") {
                return Err(is_not_open(job, key));
            }
            let run = run.get_i64("_id")?;
            let at = StepId {
                run,
                step: step.into(),
            };
            let this = doc! { "_id": step_id(&at) };
            // Whether the step was marked by this call or by one that has died.
            let mut is_marked = false;
            let why = loop {
                let Some(row) = self.newest("step", this.clone()).await? else {
                    break "is not one of them";
                };
                if row.contains_key("closing") {
                    is_marked |= is_text(&row, "closing", TAKEN_OUT);
                    self.close(&row).await?;
                    continue;
                }
                if is_marked && is_text(&row, "failure", TAKEN_OUT) {
                    return Ok(());
                }
                if row.contains_key("renamed_to") {
                    break "is not one of them";
                }
                if let Take::Done(_) = self.left(&row, &at, &[], false).await? {
                    break "is done";
                }
                if self.is_owned(run, step).await? {
                    break "has a part on which somebody works";
                }
                is_marked = self.mark(&at, TAKEN_OUT).await?;
            };
            let what = format!(
                "of the steps of the run `{key}` of `{job}`, `{step}` cannot be taken out: it {why}"
            );
            Err(misuse(what))
        };
        Box::pin(async {
            let dropped = limited(dropped).await;
            dropped.map_err(|e| error("take a step out of the run", e))
        })
    }

    fn runs<'a>(&'a self, query: &'a RunQuery) -> Fut<'a, Result<Vec<RunInfo>, Error>> {
        let found = async move {
            self.version().await?;
            if query.most() == 0 {
                return Ok(vec![]);
            }
            let mut these = vec![doc! {}];
            these.extend(query.of_job().map(|job| doc! { "job": job }));
            these.extend(query.of_key().map(|key| doc! { "key": key }));
            if query.is_open() {
                these.push(doc! { "state": "open" });
            }
            if query.is_unclean() {
                // Most of them say themselves that they are clean. Nobody has to look at the items and the steps of those.
                let mut is_unclean = ["rejected", "in_doubt", "left_out"]
                    .map(|name| doc! { name: { "$gt": 0_i64 } })
                    .to_vec();
                is_unclean.push(doc! { "rejected": null });
                these.push(doc! { "state": "completed", "$or": is_unclean });
            }
            if let Some(time) = query.completed_for() {
                let after = doc! { "$gte": ["$ended_at", ago(time)?] };
                these.push(doc! { "state": "completed", "$expr": after });
            }
            if let Some(ended) = query.ended_for() {
                let before = doc! { "$lt": ["$ended_at", ago(ended)?] };
                these.push(doc! { "ended_at": { "$ne": null }, "$expr": before });
            }
            if let Some(idle) = query.idle_for() {
                these.push(doc! { "$expr": { "$lte": ["$created_at", ago(idle)?] } });
            }
            let mut stages = vec![
                doc! { "$match": { "$and": these } },
                doc! { "$sort": { "created_at": -1, "_id": -1 } },
            ];
            let first = |from: &str, like: Document, name: &str| {
                doc! { "$lookup": {
                    "from": from, "localField": "_id", "foreignField": "run", "as": name,
                    "pipeline": [{ "$match": like }, { "$limit": 1 }, { "$project": { "_id": 1 } }],
                } }
            };
            if let Some(idle) = query.idle_for() {
                // A run is as old as its last sign of life, and one that nobody has started is as old as itself. A start that was refused
                // has not worked.
                let seen = doc! { "$gt": [{ "$max": ["$seen_at", "$ended_at"] }, ago(idle)?] };
                let is_busy =
                    doc! { "ending": { "$ne": "refused" }, "$expr": { "$or": [is_alive(), seen] } };
                stages.push(first("batchwright_start", is_busy, "busy"));
                stages.push(doc! { "$match": { "busy": [] } });
            }
            if query.is_unclean() {
                // An older version has completed it without its numbers.
                let failed = doc! { "failure": { "$exists": true } };
                stages.push(first("batchwright_reject", doc! {}, "aside"));
                stages.push(first("batchwright_step", failed, "failed"));
                stages.push(doc! { "$match": { "$nor": [{ "aside": [], "failed": [] }] } });
            }
            stages.push(doc! { "$limit": i64::from(query.most()) });
            self.with_details(stages).await
        };
        Box::pin(async { limited(found).await.map_err(|e| error("read the runs", e)) })
    }

    fn find<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<Option<RunInfo>, Error>> {
        let found = async move {
            self.version().await?;
            let last = vec![
                doc! { "$match": { "job": job, "key": key } },
                doc! { "$sort": { "round": -1 } },
                doc! { "$limit": 1 },
            ];
            Ok(self.with_details(last).await?.pop())
        };
        Box::pin(async { limited(found).await.map_err(|e| error("read the run", e)) })
    }

    fn starts(&self, run: i64, limit: u32) -> Fut<'_, Result<Vec<StartInfo>, Error>> {
        let found = async move {
            self.version().await?;
            if limit == 0 {
                return Ok(vec![]);
            }
            let last = [
                doc! { "$match": { "run": run } },
                doc! { "$sort": { "began_at": -1, "_id": -1 } },
                doc! { "$limit": i64::from(limit) },
                doc! { "$set": { "is_alive": is_alive() } },
            ];
            let starts: Vec<_> = self
                .of("start")
                .aggregate(last)
                .await?
                .try_collect()
                .await?;
            let mut starts = starts.iter().map(start_info).collect::<Result<Vec<_>>>()?;
            let all: Vec<_> = starts.iter().map(|start| start.start).collect();
            let works = self.of("work");
            let works = works
                .find(doc! { "run": run, "start": { "$in": all } })
                .sort(doc! { "began_at": 1, "step": 1 });
            let works: Vec<_> = works.await?.try_collect().await?;
            for work in &works {
                let start = work.get_i64("start")?;
                if let Some(start) = starts.iter_mut().find(|its| its.start == start) {
                    start.steps.push(work_info(work)?);
                }
            }
            Ok(starts)
        };
        Box::pin(async {
            let found = limited(found).await;
            found.map_err(|e| error("read the starts of a run", e))
        })
    }

    fn steps(&self, run: i64) -> Fut<'_, Result<Vec<StepInfo>, Error>> {
        let found = async move {
            self.version().await?;
            let steps = self.of("step");
            let steps = steps
                .find(doc! { "run": run, "renamed_to": { "$exists": false } })
                .sort(doc! { "created_at": 1, "step": 1 });
            let steps: Vec<_> = steps.await?.try_collect().await?;
            // The note about its file, of a part that has begun one. It is a text.
            let has_file =
                doc! { "$regexMatch": { "input": "$sending", "regex": r#"^\{"file":"# } };
            let its_file = doc! { "$cond": [
                { "$and": [{ "$not": "$done" }, has_file] }, { "part": "$part", "note": "$sending" }, "$$REMOVE",
            ] };
            let sums = [
                doc! { "$match": { "run": run } },
                doc! { "$group": {
                    "_id": "$step", "done": { "$sum": { "$cond": ["$done", 1_i64, 0_i64] } }, "read": { "$sum": "$read" },
                    "written": { "$sum": "$written" }, "rejected": { "$sum": "$rejected" }, "in_doubt": { "$sum": "$in_doubt" },
                    "saved_at": { "$max": "$saved_at" }, "files": { "$push": its_file },
                } },
            ];
            let sums: Vec<_> = self.of("part").aggregate(sums).await?.try_collect().await?;
            // Those that somebody has or had. There can be thousands of others.
            let owned =
                doc! { "$and": [{ "$ne": ["$owner", 0_i64] }, { "$gte": ["$until", "$$NOW"] }] };
            let leases = [
                doc! { "$match": { "run": run, "$or": [{ "owner": { "$ne": 0_i64 } }, { "vanished": { "$gt": 0 } }] } },
                doc! { "$set": { "owned": owned } },
            ];
            let leases = self.of("lease").aggregate(leases).await?;
            let leases: Vec<_> = leases.try_collect().await?;
            let mut held = BTreeMap::<String, (u64, Vec<usize>)>::new();
            for some in leases.chunks(SOME) {
                for free in self.sort_out(some.to_vec(), 0).await?.0 {
                    let (owned, given_up) =
                        held.entry(free.lease.get_str("step")?.into()).or_default();
                    match free.lease.get_bool("owned")? {
                        true => *owned += 1,
                        false if free.vanished >= VANISHED_LIMIT => {
                            given_up.push(free.lease.get_i32("part")?.try_into()?);
                        }
                        false => {}
                    }
                }
            }
            let steps = steps.iter().map(|step| {
                let name = step.get_str("step")?;
                let sums = sums.iter().find(|sums| is_text(sums, "_id", name));
                let (owned, mut given_up) = held.remove(name).unwrap_or_default();
                given_up.sort_unstable();
                let files = sums.map_or(Ok(vec![]), files)?;
                Ok(StepInfo {
                    step: name.into(),
                    parts: step.get_i32("parts")?.try_into()?,
                    done: sums
                        .map_or(Ok(0), |sums| sums.get_i64("done"))?
                        .try_into()?,
                    owned,
                    given_up,
                    counts: sums.map_or(Ok(Counts::default()), counts)?,
                    files,
                    failure: step.get_str("failure").ok().map(Into::into),
                    created_at: time(step, "created_at")?,
                    saved_at: sums.and_then(|sums| time(sums, "saved_at").ok()),
                })
            });
            steps.collect()
        };
        Box::pin(async {
            limited(found)
                .await
                .map_err(|e| error("read the steps of a run", e))
        })
    }

    fn rejects(&self, run: i64, skip: u64, limit: u32) -> Fut<'_, Result<Vec<RejectInfo>, Error>> {
        let found = async move {
            self.version().await?;
            if limit == 0 {
                return Ok(vec![]);
            }
            let rows = self.of("reject");
            let rows = rows
                .find(doc! { "run": run })
                .sort(doc! { "created_at": 1, "_id": 1 });
            let rows: Vec<_> = rows
                .skip(skip)
                .limit(limit.into())
                .await?
                .try_collect()
                .await?;
            let rows = rows.iter().map(|row| {
                Ok(RejectInfo {
                    step: row.get_str("step")?.into(),
                    part: row.get_i32("part")?.try_into()?,
                    position: json(row, "position")?.unwrap_or_default(),
                    kind: row.get_str("kind")?.into(),
                    reason: row.get_str("reason")?.into(),
                    created_at: time(row, "created_at")?,
                    item: row.get_str("item").ok().map(Into::into),
                })
            });
            rows.collect()
        };
        let what = "read the items of a run that were set aside";
        Box::pin(async move { limited(found).await.map_err(|e| error(what, e)) })
    }

    fn delete(&self, ended: Duration) -> Fut<'_, Result<u64, Error>> {
        Box::pin(async move {
            let mut deleted = 0;
            loop {
                let some = async {
                    self.version().await?;
                    let before = doc! { "$subtract": ["$$NOW", millis(ended.min(HUNDRED_YEARS))?] };
                    let old = doc! { "ended_at": { "$ne": null }, "$expr": { "$lt": ["$ended_at", before] } };
                    let runs = self.of("run");
                    let old = runs.find(old).projection(doc! { "_id": 1 }).limit(10);
                    let old: Vec<_> = old.await?.try_collect().await?;
                    let old: Vec<_> = old.iter().filter_map(|run| run.get("_id")).collect();
                    if old.is_empty() {
                        return Ok(0);
                    }
                    let theirs = doc! { "run": { "$in": &old } };
                    // A late call can have put a start back into one of them, and then it still has to hear that it was asked to stop
                    // in another one.
                    let mut starts = theirs.clone();
                    let other = doc! { "$elemMatch": { "$nin": &old } };
                    starts.insert("stop", doc! { "$not": other });
                    self.of("start").delete_many(starts).await?;
                    for rows in ["step", "lease", "part", "reject", "work"] {
                        self.of(rows).delete_many(theirs.clone()).await?;
                    }
                    // The run comes last, so that this can be done again if it was cut off.
                    let gone = runs.delete_many(doc! { "_id": { "$in": &old } });
                    Ok(gone.await?.deleted_count)
                };
                match limited(some)
                    .await
                    .map_err(|e| error("delete old runs", e))?
                {
                    0 => break,
                    some => deleted += some,
                }
            }
            let forgotten = limited(self.forget_works()).await;
            forgotten.map_err(|e| error("delete old runs", e))?;
            Ok(deleted)
        })
    }
}

fn run_info(run: &Document) -> Result<RunInfo> {
    Ok(RunInfo {
        run: run.get_i64("_id")?,
        job: run.get_str("job")?.into(),
        key: run.get_str("key")?.into(),
        round: run.get_i32("round")?.try_into()?,
        state: run.get_str("state")?.into(),
        params: json(run, "params")?,
        value: json(run, "value")?,
        created_at: time(run, "created_at")?,
        ended_at: time(run, "ended_at").ok(),
        unblocked_at: time(run, "unblocked_at").ok(),
        ..RunInfo::default()
    })
}

/// The files that the parts of a step have begun, by what was found about them.
fn files(sums: &Document) -> Result<Vec<FileInfo>> {
    let mut files = vec![];
    for found in sums.get_array("files")? {
        let found = found.as_document().ok_or("a file without a part")?;
        let note = serde_json::from_str(found.get_str("note")?)?;
        files.extend(noted_file(found.get_i32("part")?, &note));
    }
    files.sort_by_key(|file| file.part);
    Ok(files)
}

fn start_info(start: &Document) -> Result<StartInfo> {
    let text = |name| start.get_str(name).ok().map(Into::into);
    Ok(StartInfo {
        start: start.get_i64("_id")?,
        host: start.get_str("host")?.into(),
        began_at: time(start, "began_at")?,
        seen_at: time(start, "seen_at")?,
        ended_at: time(start, "ended_at").ok(),
        is_alive: start.get_bool("is_alive")?,
        ending: text("ending"),
        failure: text("failure"),
        steps: vec![],
    })
}

fn work_info(work: &Document) -> Result<WorkInfo> {
    let text = |name| work.get_str(name).ok().map(Into::into);
    let number = |name| Ok::<u64, BoxError>(work.get_i64(name)?.try_into()?);
    let millis = |name| Ok::<_, BoxError>(Duration::from_millis(number(name)?));
    Ok(WorkInfo {
        step: work.get_str("step")?.into(),
        began_at: time(work, "began_at")?,
        seen_at: time(work, "seen_at")?,
        ended_at: time(work, "ended_at").ok(),
        ending: text("ending"),
        failure: text("failure"),
        parts: number("parts")?,
        counts: counts(work)?,
        times: Times {
            read: millis("read_ms")?,
            work: millis("work_ms")?,
            write: millis("write_ms")?,
            save: millis("save_ms")?,
            wait: millis("wait_ms")?,
            chunks: number("chunks")?,
            tries: number("tries")?,
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Nobody is asked for anything there.
    async fn session() -> ClientSession {
        let client = Client::with_uri_str("mongodb://localhost:1").await;
        client.unwrap().start_session().await.unwrap()
    }

    fn leave_open(sessions: &Arc<Mutex<Sessions>>, session: ClientSession) {
        drop(MongoTx {
            session: Some(session),
            start: 1,
            owner: 1,
            turn: 1,
            sessions: Arc::clone(sessions),
        });
    }

    /// Two calls end what runs in a session. One has its answer, and the session is in use again when the answer to the
    /// other one comes. That says nothing about what is open in it now.
    #[tokio::test]
    async fn r15_a_late_answer_does_not_count_for_the_next_transaction() {
        let sessions = Arc::default();
        leave_open(&sessions, session().await);
        let (_, asked) = lock(&sessions).call_unsure(|_| true).unwrap();
        lock(&sessions).are_sure(&asked);
        let session = lock(&sessions).ended.remove(&1).unwrap().remove(0);
        assert!(lock(&sessions).unsure.is_empty());
        leave_open(&sessions, session);
        lock(&sessions).are_sure(&asked);
        assert_eq!(lock(&sessions).unsure.len(), 1);
    }

    /// Another task also ends what an owner has left open, and its thread freezes before it sends the request. The owner has
    /// an answer to its own one by then, and gives the part back. The driver must not have the session when the other
    /// request arrives.
    #[tokio::test]
    async fn r11_a_session_is_kept_while_a_call_that_is_not_sent_yet_may_end_it() {
        let sessions = Arc::default();
        leave_open(&sessions, session().await);
        let mut sessions = lock(&sessions);
        sessions.has_turn(1, 1, "part", 1);
        let (late, _) = sessions.call_unsure(|_| true).unwrap();
        let (own, asked) = sessions.call_unsure(|_| true).unwrap();
        sessions.calls.remove(&own.number);
        sessions.are_sure(&asked);
        let over = sessions.leave(1);
        assert_eq!(over, late.sessions);
        let lease = doc! { "_id": "part", "owner": 1_i64, "turn": 1_i64 };
        let freed = sessions.free(&lease, |session| over.contains(session));
        freed.unwrap();
        assert!(sessions.knows(&over[0]), "the driver has the session back");
    }
}
