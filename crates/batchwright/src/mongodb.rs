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
//! # Pages of a collection
//!
//! The `_id`s of one collection can have several types. MongoDB sorts all of them, but `{ "_id": { "$gt": last } }`
//! only finds those of the same type as `last`. So [`pages`](crate::pages) with this query end too early, and nobody
//! notices. This one finds all of them:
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

mod errors;

use crate::store::{
    Cause, Claim, CommitError, Counts, Done, Ending, Fut, Opened, Room, Rooms, RunState, Save,
    Settled, StepId, Store, Take, Unfinished, VANISHED_LIMIT, host, limited,
};
use crate::{BoxError, Error, ErrorKind, Result};
pub(crate) use errors::cause;
use errors::{error, there_already};
use futures_util::TryStreamExt;
use futures_util::future::{join, join3};
use mongodb::bson::{DateTime, Document, doc};
use mongodb::error::TRANSIENT_TRANSACTION_ERROR;
use mongodb::options::{
    ClientOptions, CollectionOptions, IndexOptions, ReadConcern, ReadPreference, ReturnDocument,
    SelectionCriteria, TransactionOptions, WriteConcern,
};
use mongodb::{Client, ClientSession, Collection, IndexModel};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::error::Error as StdError;
use std::ops::{Deref, DerefMut};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

/// The version of the collections this crate works with.
const VERSION: i32 = 1;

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
    /// [`time_limit`](crate::Job::time_limit) is over. That can be a single one if there are only three connections.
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
    pub async fn connect(uri: &str, database: &str) -> Result<Self> {
        let mut options = ClientOptions::parse(uri).await?;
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

    /// Creates the collections and their indexes. Does nothing for those that are there. Fails if the server has no
    /// transactions, because it is not in a replica set.
    pub async fn prepare(&self) -> Result<(), Error> {
        limited(self.prepare_all())
            .await
            .map_err(|e| error("prepare the collections", e))
    }

    async fn prepare_all(&self) -> Result<()> {
        let indexes = [
            ("run", true, doc! { "job": 1, "key": 1, "round": 1 }),
            ("start", false, doc! { "run": 1 }),
            ("step", true, doc! { "run": 1, "step": 1 }),
            ("step", false, doc! { "run": 1, "ready": 1 }),
            (
                "part",
                false,
                doc! { "run": 1, "step": 1, "done": 1, "part": 1 },
            ),
            ("part", false, doc! { "run": 1, "done": 1 }),
            (
                "lease",
                false,
                doc! { "run": 1, "step": 1, "vanished": 1, "part": 1 },
            ),
            ("lease", true, doc! { "owner": 1 }),
            ("reject", false, doc! { "run": 1, "step": 1, "part": 1 }),
        ];
        self.has_transactions().await?;
        // Those of another version stay as they are.
        self.is_prepared().await?;
        // An index makes its collection, so that no transaction has to.
        for (name, unique, keys) in indexes {
            // An owner has one part. But there can be many without an owner.
            let owned = keys
                .contains_key("owner")
                .then(|| doc! { "owner": { "$gt": 0_i64 } });
            let options = IndexOptions::builder()
                .unique(unique)
                .partial_filter_expression(owned)
                .build();
            let index = IndexModel::builder().keys(keys).options(options).build();
            self.of(name).create_index(index).await?;
        }
        let first = doc! { "$setOnInsert": { "version": VERSION } };
        self.of("version")
            .update_one(doc! { "_id": "tables" }, first)
            .upsert(true)
            .await?;
        self.version().await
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

    /// Whether there are collections. Refuses those that this version does not know (R6).
    async fn is_prepared(&self) -> Result<bool> {
        let Some(found) = self.of("version").find_one(doc! {}).await? else {
            return Ok(false);
        };
        match found.get_i32("version")? {
            VERSION => Ok(true),
            found => {
                let what = format!(
                    "the collections of batchwright have version {found}, and this program works with {VERSION}"
                );
                Err(Error::new(ErrorKind::Tables, what).into())
            }
        }
    }

    async fn version(&self) -> Result<()> {
        if self.is_prepared().await? {
            return Ok(());
        }
        let what = "there are no collections of batchwright. `Mongo::prepare` creates them";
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

    /// The same for one that is there.
    async fn known_run(&self, job: &str, key: &str, read: ReadConcern) -> Result<Document> {
        let found = self.find_run(job, key, read).await?;
        found.ok_or_else(|| misuse(format!("there is no run `{key}` of `{job}`")))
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

    /// Takes the parts of a run that was given up from their owners.
    async fn dispossess(&self, run: i64) -> Result<()> {
        let leases = self.of("lease");
        leases.update_many(doc! { "run": run }, nobody()).await?;
        // After this no owner gets a transaction any more. A late call can still take a part, but its owner looks at the run
        // before it goes on under the `turn` of that call. So every transaction in which something can be locked is named in
        // a lease now, and none of these sessions goes back to its driver any more. One whose process hangs would be waited
        // for until the limit of the server.
        let begun = doc! { "run": run, "session": { "$exists": true } };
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
        let undone = doc! { "run": run, "done": false };
        self.of("part").update_many(undone, nobody()).await?;
        Ok(())
    }

    /// Makes the parts from the split that is stored in the step. Can be done twice, or halfway
    /// and then again. False if the run has ended, and then nobody needs them.
    async fn unfold(&self, step: &Document) -> Result<bool> {
        let (id, run, name) = (
            step.get_str("_id")?,
            step.get_i64("run")?,
            step.get_str("step")?,
        );
        // Whoever is about to complete the run looks again if this number has changed.
        let open = doc! { "_id": run, "state": "open" };
        let count = doc! { "$inc": { "steps": 1_i64 } };
        let counted = self.of("run").update_one(open, count).await?;
        if counted.matched_count == 0 {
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
        let ready = doc! { "$set": { "ready": true }, "$unset": { "inputs": "" } };
        let steps = self.of("step");
        let made = steps.update_one(doc! { "_id": id }, ready).await?;
        if made.modified_count == 0 {
            // Somebody else was faster, so that a part can be done by now. Its lease was gone, and we
            // have made it again.
            let done = doc! { "run": run, "step": name, "done": true };
            let parts = self.of("part");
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

    /// Those of these leases whose parts are not done, as `owner` finds them.
    async fn look_at(&self, leases: Vec<Document>, owner: i64) -> Result<Vec<Free>> {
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
        let mut found = vec![];
        for (lease, inside) in leases.into_iter().zip(inside) {
            let id = lease.get_str("_id")?;
            let Some(part) = parts.iter().find(|part| is_text(part, "_id", id)) else {
                continue;
            };
            if part.get_bool("done")? {
                // Its owner did not come to it. But if a failover takes the end back, the part needs its lease.
                let part = doc! { "_id": id, "done": true };
                if self.of("part").find_one(part).await?.is_some() {
                    self.of("lease").delete_one(doc! { "_id": id }).await?;
                }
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
        Ok(found)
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
        let sums = parts.aggregate([doc! { "$match": this }, doc! { "$group": sums }]);
        let sums: Vec<_> = sums.await?.try_collect().await?;
        let all = step.get_i32("parts")?;
        let done = sums.first().map_or(Ok(0), |sums| sums.get_i64("done"))?;
        let undone = i64::from(all) - done;
        if undone == 0 {
            let output = match all {
                1 => parts.find_one(doc! { "_id": id(at, 0) }).await?,
                _ => None,
            };
            return Ok(Take::Done(Done {
                output: output
                    .map_or(Ok(None), |part| json(&part, "output"))?
                    .unwrap_or_default(),
                counts: sums.first().map_or(Ok(Counts::default()), counts)?,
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
    async fn undone(&self, run: i64, within: &str, begun: &[String]) -> Result<Vec<String>> {
        let (steps, parts) = (self.of("step"), self.of("part"));
        let here = beginning_with(within);
        // First those whose parts are not made yet. The others have all of theirs by then.
        let made = steps.find(doc! { "run": run, "step": here.clone(), "ready": false });
        let mut undone: Vec<_> = made.await?.try_collect().await?;
        let open = [
            doc! { "$match": { "run": run, "step": here, "done": false } },
            doc! { "$group": { "_id": "$step" } },
        ];
        let open: Vec<_> = parts.aggregate(open).await?.try_collect().await?;
        let open: Vec<_> = open.iter().map(|step| step.get_str("_id")).collect();
        let open = open.into_iter().collect::<Result<Vec<_>, _>>()?;
        let mut missing: Vec<&str> = begun.iter().map(String::as_str).collect();
        if !(open.is_empty() && missing.is_empty()) {
            let names = [&open[..], &missing[..]].concat();
            let there = steps
                .find(doc! { "run": run, "step": { "$in": names } })
                .projection(doc! { "run": 1, "step": 1, "created_at": 1 });
            let there: Vec<_> = there.await?.try_collect().await?;
            let is = |step: &Document, name: &str| is_text(step, "step", name);
            missing.retain(|name| !there.iter().any(|step| is(step, name)));
            let more = there
                .into_iter()
                .filter(|step| open.iter().any(|name| is(step, name)));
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
        let made = doc! { "run": run, "step": { "$in": steps }, "ready": true };
        let open = doc! { "run": run, "step": { "$in": steps }, "done": false };
        let (made, open) = join(names("step", made), names("part", open)).await;
        let (made, open) = (made?, open?);
        let has =
            |names: &[Document], step: &str| names.iter().any(|name| is_text(name, "_id", step));
        let lost = steps.iter();
        let lost = lost.filter(|step| !has(&made, step) || has(&open, step));
        Ok(lost.cloned().collect())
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

    /// Marks the run as completed, unless there is something left to do in it.
    async fn complete(&self, run: i64, value: &Value, begun: &[String]) -> Result<Vec<String>> {
        let runs = self.of("run");
        loop {
            let found = runs.find_one(doc! { "_id": run }).await?;
            let found = found.unwrap_or_default();
            match found.get_str("state") {
                Ok("completed") => break,
                Ok("open") => {}
                _ => {
                    return Err(Error::new(ErrorKind::Abandoned, "the run was given up").into());
                }
            }
            let undone = self.undone(run, "", begun).await?;
            if !undone.is_empty() {
                return Ok(undone);
            }
            // Does not match if there was a split since then.
            let as_found =
                doc! { "_id": run, "state": "open", "steps": found.get_i64("steps").unwrap_or(0) };
            let done = vec![
                doc! { "$set": { "state": "completed", "value": value.to_string(), "ended_at": "$$NOW" } },
            ];
            if runs.update_one(as_found, done).await?.matched_count == 1 {
                break;
            }
        }
        // Those of parts whose last owner did not come to it. Whoever has completed the run may not have come to this either.
        self.of("lease").delete_many(doc! { "run": run }).await?;
        Ok(vec![])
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
        if !open {
            return self.left(&step, at, except, open).await;
        }
        if !step.get_bool("ready")? {
            // Whoever stored the split died before that, or came so late with it that the part around the
            // step has another owner, who may do without it.
            if !self.has_around(at, start).await? {
                return Ok(Take::NotSplit);
            }
            // A failover can still take it back, and then the next split can be another one.
            if self.of("step").find_one(this).await?.is_none() {
                return Ok(Take::Wait);
            }
            if !self.unfold(&step).await? {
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
            if !self.goes_on(at.run, start).await? {
                // The lease still names its session. If an earlier call with this number was quicker, the owner can be in a
                // transaction there.
                let mine = doc! { "_id": id, "owner": owner };
                leases.update_one(mine, nobody()).await?;
                return Ok(Take::Closed);
            }
            let mut claim = Claim::new(at.clone(), part.get_i32("part")?, owner);
            claim.seq = part.get_i64("seq")?;
            claim.input = json(&part, "input")?.unwrap_or_default();
            claim.source = json(&part, "source")?;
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
        let saved = parts
            .update_one(mine, changes(save).map_err(CommitError::Refused)?)
            .session(&mut **tx);
        // If somebody has taken the part since the transaction began, this is a conflict. If it was
        // before that, nothing matches.
        if saved.await.map_err(refused)?.matched_count == 0 {
            return Err(CommitError::NotOwner);
        }
        if !save.rejects.is_empty() {
            let now = DateTime::now();
            let rows = save.rejects.iter().map(|reject| {
                doc! {
                    "run": claim.at.run, "step": &*claim.at.step, "part": claim.part,
                    "position": reject.position.to_string(), "kind": reject.kind, "reason": &reject.reason,
                    "created_at": now,
                }
            });
            let rejects = rejects.insert_many(rows).session(&mut **tx);
            rejects.await.map_err(refused)?;
        }
        // From here on nobody else can take the part and begin a step inside of it.
        if let Some(inside) = &save.inside {
            let undone = self.undone(claim.at.run, &inside.within, &inside.begun);
            let undone = undone.await.map_err(CommitError::Refused)?;
            if !undone.is_empty() {
                return Err(CommitError::Undone(undone));
            }
        }
        Ok(())
    }
}

/// What a save changes in the row of its part.
fn changes(save: &Save) -> Result<Document> {
    let sending = save.sending.as_ref().map(Value::to_string);
    let mut set = doc! { "seq": save.seq, "done": save.done, "sending": sending };
    for (name, value) in [
        ("position", &save.position),
        ("source", &save.source),
        ("output", &save.output),
    ] {
        if let Some(value) = value {
            set.insert(name, value.to_string());
        }
    }
    let count = |n: u64| i64::try_from(n);
    Ok(doc! {
        "$set": set, "$currentDate": { "saved_at": true },
        "$inc": {
            "read": count(save.counts.read)?, "written": count(save.counts.written)?,
            "rejected": count(save.counts.rejected)?, "in_doubt": count(save.counts.in_doubt)?,
        },
    })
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

/// For the names of the steps in a part. `within` ends with a space or is empty.
fn beginning_with(within: &str) -> Document {
    match within.strip_suffix(' ') {
        // The first text after all of them.
        Some(start) => doc! { "$gte": within, "$lt": format!("{start}!") },
        None => doc! { "$gte": "" },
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

fn misuse(what: String) -> BoxError {
    Error::new(ErrorKind::Misuse, what).into()
}

/// The answer to `again` for a run that is open.
fn is_open(job: &str, key: &str) -> BoxError {
    misuse(format!(
        "the run `{key}` of `{job}` is open, and its next start goes on with it. To begin it anew all the same, give it \
         up with `abandon` first"
    ))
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
    ) -> Fut<'a, Result<Opened>> {
        Box::pin(async move {
            self.version().await?;
            let runs = self.of("run");
            // What others have just written can be there without being found yet.
            let (number, run) = loop {
                let run = self.find_run(job, key, ReadConcern::majority());
                let Some(run) = run.await? else {
                    let new = doc! {
                        "_id": start, "job": job, "key": key, "round": 1, "state": "open", "params": params.to_string(),
                        "steps": 0_i64, "created_at": DateTime::now(),
                    };
                    match runs.insert_one(new).await {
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
            let state = match run.get_str("state")? {
                "completed" => RunState::Completed(json(&run, "value")?.unwrap_or_default()),
                "abandoned" => RunState::Abandoned,
                _ => {
                    let began = vec![
                        doc! { "$set": { "run": number, "host": host(), "began_at": "$$NOW", "seen_at": "$$NOW" } },
                    ];
                    self.of("start")
                        .update_one(doc! { "_id": start }, began)
                        .upsert(true)
                        .await?;
                    RunState::Open
                }
            };
            Ok(Opened {
                run: number,
                state,
                params: json(&run, "params")?.unwrap_or_default(),
            })
        })
    }

    fn finish<'a>(
        &'a self,
        run: i64,
        start: i64,
        ending: &'a Ending,
        begun: &'a [String],
    ) -> Fut<'a, Result<Vec<String>>> {
        Box::pin(async move {
            // Written and not only read. Whatever is read after this is not older.
            let starts = self.of("start");
            let known = starts.update_one(
                doc! { "_id": start, "run": run },
                vec![doc! { "$set": { "seen_at": "$$NOW" } }],
            );
            let known = known.await?.matched_count == 1;
            let (ending, failure) = match ending {
                Ending::Completed(_) if !known => {
                    let what = "the database does not know this start any more, so it has lost its last commits";
                    return Err(Error::new(ErrorKind::Database, what).into());
                }
                _ if !known => return Ok(vec![]),
                Ending::Completed(value) => {
                    let undone = self.complete(run, value, begun).await?;
                    if !undone.is_empty() {
                        return Ok(undone);
                    }
                    ("completed", None)
                }
                Ending::Stopped(why) => ("stopped", why.as_ref()),
                Ending::Failed(failure) => ("failed", Some(failure)),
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
            Ok(vec![])
        })
    }

    fn unfinished<'a>(
        &'a self,
        run: i64,
        within: &'a str,
        begun: &'a [String],
    ) -> Fut<'a, Result<Vec<Unfinished>>> {
        Box::pin(async move {
            let mut steps = self.undone(run, within, begun).await?;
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
            let step = doc! {
                "_id": step_id(at), "run": at.run, "step": &*at.step, "parts": i32::try_from(inputs.len())?,
                "inputs": texts, "ready": false, "start": start, "created_at": DateTime::now(),
            };
            // One write and no transaction, so that a process that dies here holds nobody up.
            match self.of("step").insert_one(&step).await {
                Err(e) if there_already(&e) => {}
                Err(e) => return Err(e.into()),
                // If the part around it got another owner before this was stored, that one may do without this
                // step. Every later one finds it.
                Ok(_) if !has_around().await? => {}
                Ok(_) => {
                    self.unfold(&step).await?;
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
            let Some(step) = steps.find_one(doc! { "_id": step_id(at) }).await? else {
                return Ok(None);
            };
            // In a run that is not open any more nothing else is of interest.
            Ok(match self.left(&step, at, &[], false).await? {
                Take::Done(done) => Some(done),
                _ => None,
            })
        })
    }

    fn beat<'a>(&'a self, start: i64, owners: &'a [(i64, Duration)]) -> Fut<'a, Result<Vec<i64>>> {
        Box::pin(async move {
            let (starts, leases) = (self.with(&self.own, "start"), self.with(&self.own, "lease"));
            let seen = vec![doc! { "$set": { "seen_at": "$$NOW" } }];
            starts.update_one(doc! { "_id": start }, seen).await?;
            let mut by_length = BTreeMap::<_, Vec<i64>>::new();
            for (owner, lease) in owners {
                by_length.entry(*lease).or_default().push(*owner);
            }
            for (lease, owners) in by_length {
                let until = doc! { "$add": ["$$NOW", i64::try_from(lease.as_millis())?] };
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
            Ok(all.into_iter().filter(|owner| !is_held(owner)).collect())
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

    fn cause(&self, error: &(dyn StdError + 'static)) -> Cause {
        errors::cause(error)
    }

    fn words(&self, error: &(dyn StdError + 'static)) -> Option<String> {
        errors::words(error)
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
                self.dispossess(run).await
            };
            limited(abandoned)
                .await
                .map_err(|e| error("give up the run", e))
        })
    }

    fn again<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<(), Error>> {
        Box::pin(async move {
            let begun = async {
                // A failover can still take back what is newer. If there is another round by now, this one cannot be stored.
                let old = self.known_run(job, key, ReadConcern::majority()).await?;
                match old.get_str("state")? {
                    "open" => return Err(is_open(job, key)),
                    // Whoever gave it up may have died before this.
                    "abandoned" => self.dispossess(old.get_i64("_id")?).await?,
                    _ => {}
                }
                let new = doc! {
                    "_id": random(), "job": job, "key": key, "round": old.get_i32("round")? + 1, "state": "open",
                    "params": null, "steps": 0_i64, "created_at": DateTime::now(),
                };
                match self.of("run").insert_one(new).await {
                    // Somebody else has done it at the same moment.
                    Err(e) if there_already(&e) => Err(is_open(job, key)),
                    begun => Ok(begun.map(|_| ())?),
                }
            };
            limited(begun)
                .await
                .map_err(|e| error("begin the run anew", e))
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
                Ok(())
            };
            limited(unblocked)
                .await
                .map_err(|e| error("unblock the run", e))
        })
    }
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
