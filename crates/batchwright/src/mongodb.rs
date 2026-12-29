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

mod errors;

use crate::store::{
    Cause, Claim, CommitError, Counts, Done, Ending, Fut, Opened, RunState, Save, Settled, StepId,
    Store, Take, Unfinished, VANISHED_LIMIT, host, limited,
};
use crate::{BoxError, Error, ErrorKind, Result};
use errors::{error, there_already};
use futures_util::TryStreamExt;
use futures_util::future::{join, join3};
use mongodb::bson::{Bson, DateTime, Document, doc};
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

/// How many bytes the inputs of a split can have. A document can have 16 MB, and there is more in it.
const LARGEST: usize = (16 << 20) - 100_000;

/// Runs in MongoDB.
///
/// If another process takes a part from this one, that process ends what runs in the session of its last
/// transaction, and may do so late. This process does the same when it does not know whether a transaction of its
/// own has ended, and such a call can arrive late as well if it got no answer. The driver would use the session for
/// something else by then, so `Mongo` keeps it, which takes about a kilobyte for each such part. So have one `Mongo`
/// for as long as the program uses its client. [`Client::shutdown`] waits for all sessions, so drop the `Mongo` and
/// its clones before you call it.
#[derive(Debug, Clone)]
pub struct Mongo {
    client: Client,
    /// For the heartbeat, because a job can use up the connections of the other one.
    own: Client,
    database: String,
    sessions: Arc<Sessions>,
}

/// The sessions that our transactions were in. The lease of a part names the last one of its owner, so that others
/// can end what runs in it: whoever takes the part, gives its run up, or looks up what became of a commit. If the
/// driver had the session back by then, it could be somebody else's work. So it does not get one back before it is
/// sure that nobody has done so, and that nobody will.
///
/// The `turn` of the lease tells. It is another one whenever somebody takes the part. A session is only used under
/// one `turn`, and only written into a lease that has it. Whoever ends what runs in it changes the `turn` first, or
/// has found it in a lease without an owner, which changes with the next one. So a session is free once its owner
/// gives the part back, if the lease has its `turn` until then. This process also ends what runs in its own sessions
/// if it is unsure of them, and then every such call has to be over as well.
#[derive(Debug, Default)]
struct Sessions {
    /// The `turn` under which an owner has its part. The part is given by the `_id` of its lease.
    turns: Mutex<HashMap<(i64, String), i64>>,
    /// Nobody knows whether the end of their transactions arrived, so these may still be open.
    unsure: Mutex<Vec<(i64, ClientSession)>>,
    /// For the next transactions under the same `turn`. Those of a part that somebody else has taken stay,
    /// because nobody knows when that one has ended what runs in them.
    ended: Mutex<HashMap<i64, Vec<ClientSession>>>,
    /// Our own calls that end what runs in sessions, with the numbers of these. One that was cut off stays,
    /// because it can still arrive at any time.
    calls: Mutex<HashMap<i64, Vec<Document>>>,
}

impl Sessions {
    /// An owner has its part under this `turn`.
    fn has_turn(&self, owner: i64, lease: &str, turn: i64) {
        lock(&self.turns).insert((owner, lease.into()), turn);
    }

    /// The `turn` under which an owner has its part, as far as we know. No lease with an owner has 0.
    fn turn(&self, claim: &Claim) -> i64 {
        let its = (claim.owner, id(&claim.at, claim.part));
        lock(&self.turns).get(&its).copied().unwrap_or_default()
    }

    /// The one that was used last.
    fn next(&self, turn: i64) -> Option<ClientSession> {
        lock(&self.ended).get_mut(&turn)?.pop()
    }

    fn has_ended(&self, turn: i64, session: ClientSession) {
        lock(&self.ended).entry(turn).or_default().push(session);
    }

    /// Whether this is one of ours, and what ran in it has ended.
    fn knows(&self, session: &Document) -> bool {
        let ended = lock(&self.ended);
        ended.values().flatten().any(|its| its.id() == session)
    }

    /// This is how the lease was until its owner has given it back. Now it does not name a session any more.
    fn free(&self, lease: &Document) -> Result<()> {
        let (owner, turn) = (lease.get_i64("owner")?, lease.get_i64("turn")?);
        lock(&self.turns).remove(&(owner, lease.get_str("_id")?.into()));
        let calls = lock(&self.calls);
        let mut ended = lock(&self.ended);
        let mut its = ended.remove(&turn).unwrap_or_default();
        its.retain(|session| calls.values().flatten().any(|id| id == session.id()));
        if !its.is_empty() {
            ended.insert(turn, its);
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
/// waits for something slow does that before its step. MongoDB also ends one in which a statement fails, for example
/// because a key is there already. A function that ignores such an error has lost its
/// transaction, and everything it does after that fails.
///
/// The function that gets it must not end the transaction. One that commits it and begins
/// another is not noticed. One that sends `abortTransaction` itself, and does not ask the driver for it, looks as if the
/// server had ended the transaction, so it is called again. Nothing of it is there then.
#[derive(Debug)]
pub struct MongoTx {
    /// Taken out as soon as it is sure that the transaction has ended.
    session: Option<ClientSession>,
    /// The one of the lease that names the session.
    turn: i64,
    sessions: Arc<Sessions>,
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
            self.sessions.has_ended(self.turn, session);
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
            lock(&self.sessions.unsure).push((self.turn, session));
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
        let mut own = options.clone();
        (own.max_pool_size, own.min_pool_size) = (Some(2), None);
        Ok(Self::with_clients(
            Client::with_options(options)?,
            Client::with_options(own)?,
            database,
        ))
    }

    /// Keeps the runs in this database. The second client is for the heartbeat only, so that
    /// a job that uses all connections of the first one does not lose its parts.
    ///
    /// Neither may have `loadBalanced=true`, which [`connect`](Self::connect) refuses. A client does not tell, so
    /// nobody notices it here.
    pub fn with_clients(client: Client, own: Client, database: &str) -> Self {
        Mongo {
            client,
            own,
            database: database.into(),
            sessions: Arc::default(),
        }
    }

    /// The client for the job.
    pub fn client(&self) -> &Client {
        &self.client
    }

    /// Creates the collections and their indexes. Does nothing for those that are there.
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

    async fn transaction(&self, turn: i64) -> Result<MongoTx> {
        let session = match self.sessions.next(turn) {
            Some(session) => session,
            None => self.client.start_session().await?,
        };
        // Goes back to the others, and not to the driver, if this is cut off or fails.
        let mut tx = MongoTx {
            session: Some(session),
            turn,
            sessions: Arc::clone(&self.sessions),
        };
        tx.begin().await?;
        Ok(tx)
    }

    /// Ends the transactions of this process that may still be open.
    async fn end_unsure(&self) -> Result<()> {
        loop {
            let next = lock(&self.sessions.unsure).pop();
            let Some((turn, session)) = next else {
                return Ok(());
            };
            // Goes back to the others if this call is cut off or fails.
            let mut tx = MongoTx {
                session: Some(session),
                turn,
                sessions: Arc::clone(&self.sessions),
            };
            let ended = self.kill(vec![tx.id().clone()]).await;
            match ended {
                Err(e) if errors::cause(&e) == Cause::Passing => return Err(e.into()),
                // If the server does not allow it, its own limit of a minute has to do.
                _ => {
                    // The driver does not know yet that this transaction is over.
                    let _ = tx.abort_transaction().await;
                    tx.has_ended();
                }
            }
        }
    }

    /// Ends what runs in these sessions.
    async fn kill(&self, sessions: Vec<Document>) -> Result<(), mongodb::error::Error> {
        let call = random();
        lock(&self.sessions.calls).insert(call, sessions.clone());
        let kill = doc! { "killSessions": sessions };
        let admin = self.client.database("admin");
        let killed = admin.run_command(kill).await;
        if killed.as_ref().err().is_none_or(errors::is_refusal) {
            lock(&self.sessions.calls).remove(&call);
        }
        killed.map(|_| ())
    }

    /// The highest round of a run.
    async fn find_run(&self, job: &str, key: &str) -> Result<Option<Document>> {
        let runs = self.of("run");
        let rounds = runs.find_one(doc! { "job": job, "key": key });
        Ok(rounds.sort(doc! { "round": -1 }).await?)
    }

    async fn known_run(&self, job: &str, key: &str) -> Result<Document> {
        let found = self.find_run(job, key).await?;
        found.ok_or_else(|| misuse(format!("there is no run `{key}` of `{job}`")))
    }

    async fn is_open(&self, run: i64) -> Result<bool> {
        let run = self.of("run").find_one(doc! { "_id": run }).await?;
        Ok(run.is_some_and(|run| run.get_str("state") == Ok("open")))
    }

    /// Whether the run knows this start, and it has not ended.
    async fn knows(&self, run: i64, start: i64) -> Result<bool> {
        let start = doc! { "_id": start, "run": run, "ended_at": null };
        Ok(self.of("start").find_one(start).await?.is_some())
    }

    /// What gives a lease back.
    async fn freed(&self) -> Document {
        let mut free = doc! { "$set": { "owner": 0_i64 } };
        // If one of them is still open, the next owner has to end it.
        if self.end_unsure().await.is_ok() {
            free.insert("$unset", doc! { "session": "" });
        }
        free
    }

    /// Takes the parts of a run that was given up from their owners.
    async fn dispossess(&self, run: i64) -> Result<()> {
        let nobody = doc! { "$set": { "owner": 0_i64 } };
        // After this nobody can begin a transaction, unless a late call takes the part once more.
        let leases = self.of("lease");
        leases
            .update_many(doc! { "run": run }, nobody.clone())
            .await?;
        // Ends those of the owners. One whose process hangs would be waited for until the limit of the
        // server, which has to do if this is not allowed. An owner that is there again by now is left alone, because
        // its process can give the session back to the driver before this arrives.
        let begun = doc! { "run": run, "owner": 0_i64, "session": { "$exists": true } };
        let begun: Vec<_> = leases.find(begun).await?.try_collect().await?;
        let begun = begun.iter().map(|lease| lease.get_document("session"));
        let begun = begun.map(|session| session.cloned());
        let begun = begun.collect::<Result<Vec<_>, _>>()?;
        if !begun.is_empty() {
            let _ = self.kill(begun).await;
        }
        // Waits for the chunks that are being committed. After this the owners cannot save.
        let undone = doc! { "run": run, "done": false };
        self.of("part").update_many(undone, nobody).await?;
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
            let done = self.of("part").distinct("_id", done).await?;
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
        self.has_lease(its).await
    }

    /// As new as it gets, because this can be about a write that was acknowledged just now.
    async fn has_lease(&self, like: Document) -> Result<bool> {
        let leases = self.of("lease");
        let found = leases.find_one(like).read_concern(ReadConcern::local());
        Ok(found.await?.is_some())
    }

    /// How often something was saved for the steps inside of the parts of these leases.
    async fn inside(&self, leases: &[Document]) -> Result<Vec<i64>> {
        // Nobody has begun a step inside of the others.
        let taken = leases
            .iter()
            .filter(|lease| lease.get_i32("taken") != Ok(0));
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
            let Some(part) = parts.iter().find(|part| part.get_str("_id") == Ok(id)) else {
                continue;
            };
            if part.get_bool("done")? {
                // Its owner did not come to it.
                self.of("lease").delete_one(doc! { "_id": id }).await?;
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
            let is = |step: &Document, name: &str| step.get_str("step") == Ok(name);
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
        undone.dedup_by(|a, b| a.get_str("step") == b.get_str("step"));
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
        let (rows, parts) = (self.of("step"), self.of("part"));
        let made = doc! { "run": run, "step": { "$in": steps }, "ready": true };
        let made = rows.distinct("step", made);
        let open = doc! { "run": run, "step": { "$in": steps }, "done": false };
        let open = parts.distinct("step", open);
        let (made, open) = join(
            made.read_concern(ReadConcern::local()).into_future(),
            open.read_concern(ReadConcern::local()).into_future(),
        )
        .await;
        let (made, open) = (made?, open?);
        let has = |names: &[Bson], step: &str| names.iter().any(|name| name.as_str() == Some(step));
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
        let is_done = |id: &String| done.iter().any(|part| part.get_str("_id") == Ok(id));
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
                Ok("completed") => return Ok(vec![]),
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
                // Those of parts whose last owner did not come to it.
                self.of("lease").delete_many(doc! { "run": run }).await?;
                return Ok(vec![]);
            }
        }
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
        let steps = self.of("step");
        let step = steps
            .find_one(doc! { "_id": step_id(at) })
            .read_concern(ReadConcern::local());
        let Some(step) = step.await? else {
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
            if !self.unfold(&step).await? {
                return Ok(Take::Closed);
            }
        }
        let (leases, parts) = (self.of("lease"), self.of("part"));
        let mut among = 1;
        loop {
            // An earlier call with this number can have taken a part before its answer was lost.
            let mine = leases
                .find_one(doc! { "run": at.run, "step": &*at.step, "owner": owner })
                .read_concern(ReadConcern::local());
            let mine = mine.await?.into_iter().collect();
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
            let is_ours = before.get_i64("by") == Ok(owner);
            if let Some(session) = before.get_document("session").ok().filter(|_| !is_ours) {
                // The transaction that the last owner may have left open, perhaps since we looked for a
                // part. If this is not allowed, the next line waits until the server ends it.
                let _ = self.kill(vec![session.clone()]).await;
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
            // Whoever gives a run up says so first, and then takes the parts from their owners. The same
            // goes for the end of a start. So either this part is seen there, or that is seen here.
            let (known, open) = join(self.knows(at.run, start), self.is_open(at.run)).await;
            if !(known? && open?) {
                let mine = doc! { "_id": id, "owner": owner };
                leases.update_one(mine, self.freed().await).await?;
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
            self.sessions.has_turn(owner, id, next);
            return Ok(Take::Part(claim));
        }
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
    run.get_str("state") == Ok("completed")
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
                let Some(run) = self.find_run(job, key).await? else {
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
            let mine = doc! { "run": run, "start": start, "owner": { "$ne": 0_i64 } };
            let free = self.freed().await;
            self.of("lease").update_many(mine, free).await?;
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
            let is_owned = |step: &str| owned.iter().any(|lease| lease.get_str("step") == Ok(step));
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
            if !self.knows(at.run, start).await? || !self.is_open(at.run).await? {
                return Ok(vec![]);
            }
            let has_around = async || match around {
                Some(around) => {
                    let its = doc! { "_id": id(&around.at, around.part), "owner": around.owner };
                    self.has_lease(its).await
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
                    .any(|lease| lease.get_i64("owner") == Ok(*owner))
            };
            Ok(all.into_iter().filter(|owner| !is_held(owner)).collect())
        })
    }

    fn release(&self, owner: i64) -> Fut<'_, Result<()>> {
        Box::pin(async move {
            let free = self.freed().await;
            let names_none = free.contains_key("$unset");
            let mine = doc! { "owner": owner };
            let lease = self.of("lease").find_one_and_update(mine, free).await?;
            lease
                .filter(|_| names_none)
                .map_or(Ok(()), |lease| self.sessions.free(&lease))
        })
    }

    fn begin<'a>(&'a self, claim: &'a Claim) -> Fut<'a, Result<MongoTx>> {
        Box::pin(async move {
            let (leases, parts) = (self.of("lease"), self.of("part"));
            loop {
                // The number of the last transaction is about to be written over, and then nobody else
                // could end it.
                self.end_unsure().await?;
                let turn = self.sessions.turn(claim);
                let mut tx = self.transaction(turn).await?;
                // Leaves its number, so that the next owner can end this transaction. If this process
                // dies in it, its locks would stay for a minute.
                let mut lease = mine(claim);
                lease.insert("turn", turn);
                let known = doc! { "$set": { "session": tx.id().clone(), "by": claim.owner } };
                let known = leases.update_one(lease, known).into_future();
                // A transaction begins with its first statement. If that was one of the job, it could
                // arrive after the next owner has ended this transaction, and would begin it anew.
                let begun = parts.find_one(mine(claim)).session(&mut *tx).into_future();
                let (known, begun) = join(known, begun).await;
                if known?.matched_count == 1 && begun?.is_some() {
                    return Ok(tx);
                }
                // The part can still belong to the owner, but under another `turn`.
                let lease = leases.find_one(mine(claim)).await?.unwrap_or_default();
                match lease.get_i64("turn") {
                    Ok(now) if now != turn => {
                        self.sessions
                            .has_turn(claim.owner, lease.get_str("_id")?, now);
                    }
                    _ => {
                        let what = "another process works on this part now";
                        return Err(Error::new(ErrorKind::Lost, what).into());
                    }
                }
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
            let next = self.of("version");
            let next = next.find_one(doc! {}).session(&mut **tx).await;
            let refused = match next {
                Ok(_) => return Ok(()),
                Err(e) => match refused(e) {
                    CommitError::Ended => return Err(CommitError::Ended),
                    refused => refused,
                },
            };
            // No failover takes back what another owner has committed, so this can go over any connection.
            Err(match self.of("lease").find_one(mine(claim)).await {
                Ok(Some(_)) => refused,
                Ok(None) => CommitError::NotOwner,
                Err(e) => CommitError::Unknown(e.into()),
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
            if let Err(e) = self.save_in(&mut tx, claim, save).await {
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
                    let _ = self.sessions.free(&lease);
                }
            }
            Ok(())
        })
    }

    fn rollback<'a>(&'a self, mut tx: MongoTx) -> Fut<'a, ()> {
        Box::pin(async move {
            let _ = tx.abort_transaction().await;
            // The driver does not say whether this worked.
            drop(tx);
            let _ = self.end_unsure().await;
        })
    }

    fn settle<'a>(&'a self, claim: &'a Claim, seq: i64) -> Fut<'a, Result<Settled>> {
        Box::pin(async move {
            // If the commit never arrived, the transaction is still open.
            self.end_unsure().await?;
            // It can also be one of another process, and then its number is in the lease.
            let leases = self.of("lease");
            let lease = leases.find_one(mine(claim)).await?.unwrap_or_default();
            if let Ok(session) = lease.get_document("session")
                && !self.sessions.knows(session)
            {
                // That process can have its answer by now, and must not give the session back to its driver.
                let mut same = mine(claim);
                same.insert("session", session.clone());
                let other = doc! { "$set": { "turn": random() } };
                if leases.update_one(same, other).await?.matched_count == 1 {
                    let _ = self.kill(vec![session.clone()]).await;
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
                let run = self.known_run(job, key).await?.get_i64("_id")?;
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
                let old = self.known_run(job, key).await?;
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
                let run = self.known_run(job, key).await?.get_i64("_id")?;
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
