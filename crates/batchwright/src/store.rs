//! What a database has to offer so that runs can be kept in it.
//!
//! This is for the crates that connect a database. A job does not need any of it, except
//! for the calls of [`Store`] an operator uses: [`abandon`](Store::abandon),
//! [`again`](Store::again) and [`unblock`](Store::unblock).
//!
//! The rules in [`docs/rules.md`](https://github.com/jjjjjunhyung/batchwright/blob/main/docs/rules.md)
//! say what the engine promises, and [`docs/tables.md`](https://github.com/jjjjjunhyung/batchwright/blob/main/docs/tables.md) what
//! is stored. The engine makes every call again after its answer was lost, except for
//! [`commit`](Store::commit), whose outcome [`settle`](Store::settle) finds out. The three calls
//! of the operator are not made again: a second [`again`](Store::again) finds an open run and
//! says so, or begins one more round if somebody has completed that one since.

pub use crate::error::causes;
use crate::error::{BoxError, Error, Result};
use crate::shared::NoAnswer;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::any::Any;
use std::error::Error as StdError;
use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio::time::timeout;

/// A future on the heap, so that a [`Store`] can be used without its type.
pub type Fut<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// How many owners of a part may vanish in a row before it is given up (R13).
pub const VANISHED_LIMIT: i32 = 5;

/// What became of the items.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
#[non_exhaustive]
pub struct Counts {
    /// Records that came out of the source.
    pub read: u64,
    /// Items that were written or sent.
    pub written: u64,
    /// Items that were set aside, because they were to blame (R21).
    pub rejected: u64,
    /// Items that may have been sent or not, and were not sent again (R22).
    pub in_doubt: u64,
}

impl std::ops::AddAssign for Counts {
    fn add_assign(&mut self, other: Counts) {
        self.read += other.read;
        self.written += other.written;
        self.rejected += other.rejected;
        self.in_doubt += other.in_doubt;
    }
}

/// A run, as [`Store::open`] found or made it.
#[derive(Debug, Clone, PartialEq)]
pub struct Opened {
    /// The number of the run.
    pub run: i64,
    /// Whether there is anything left to do.
    pub state: RunState,
    /// The parameters of the first start.
    pub params: Value,
}

/// Where a run stands (R5).
#[derive(Debug, Clone, PartialEq)]
pub enum RunState {
    /// It can be worked on.
    Open,
    /// It is done, and the job function returned this.
    Completed(Value),
    /// It was given up.
    Abandoned,
}

/// A step of a run. Inside of a part the name begins with that of the part.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct StepId {
    /// The number of the run.
    pub run: i64,
    /// The full name.
    pub step: Arc<str>,
}

/// A part in the hands of an owner.
#[derive(Debug, Clone, PartialEq)]
pub struct Claim {
    /// The step it belongs to.
    pub at: StepId,
    /// Which part, counting from 0.
    pub part: i32,
    /// The owner number (R11).
    pub owner: i64,
    /// How often something was saved for this part (R12).
    pub seq: i64,
    /// What the split gave this part.
    pub input: Value,
    /// What the part reads from, once something was saved (R28).
    pub source: Option<Value>,
    /// Where reading goes on.
    pub position: Option<Value>,
    /// The note about items on their way out (R22).
    pub sending: Option<Value>,
    /// Counts over all starts.
    pub counts: Counts,
    /// Whether the part had an owner before.
    pub again: bool,
    /// How long the owner counts as alive without being heard of. Longer than asked for
    /// if owners vanished (R13).
    pub lease: Duration,
    /// How many parts the step has.
    pub parts: i32,
    /// How often something was saved for this part or a step inside of it (R13). It can have been counted
    /// a moment before the part was taken.
    pub saves: i64,
}

impl Claim {
    /// A part that nobody has worked on.
    pub fn new(at: StepId, part: i32, owner: i64) -> Self {
        Claim {
            at,
            part,
            owner,
            seq: 0,
            input: Value::Null,
            source: None,
            position: None,
            sending: None,
            counts: Counts::default(),
            again: false,
            lease: Duration::ZERO,
            parts: 1,
            saves: 0,
        }
    }
}

/// What [`Store::take`] found.
#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::large_enum_variant)] // There is only one of them at a time.
pub enum Take {
    /// The step has no parts yet, at least none for this start.
    NotSplit,
    /// This part belongs to the caller now.
    Part(Claim),
    /// Others work on what is left.
    Wait,
    /// Every part is done.
    Done(Done),
    /// Nobody works on what is left, and the caller cannot have it. These parts lost their
    /// owners too often. The others are those the caller did not want.
    Left(Vec<i32>),
    /// The run does not know the start, or the start has ended. Or the run is not open any more,
    /// and the step is not done.
    Closed,
    /// These steps, which the start has seen done, are not done any more. Nothing was taken (R12).
    Undone(Vec<String>),
}

/// A step that was begun and is not done.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unfinished {
    /// The full name.
    pub step: String,
    /// Whether somebody works on it, as far as the leases tell.
    pub owned: bool,
}

/// The result of a step.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Done {
    /// What its function returned. Nothing if the step has more than one part.
    pub output: Value,
    /// The counts of all parts.
    pub counts: Counts,
}

/// What is saved together with a chunk, in its transaction (R16).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Save {
    /// The number of this save. It has to be the one after the last (R12).
    pub seq: i64,
    /// The new position. `None` leaves the old one.
    pub position: Option<Value>,
    /// What the part reads from. `None` leaves what is there.
    pub source: Option<Value>,
    /// The new note about items on their way out. `None` means there are none.
    pub sending: Option<Value>,
    /// What this save adds to the counts.
    pub counts: Counts,
    /// The items set aside.
    pub rejects: Vec<Reject>,
    /// The result of the step.
    pub output: Option<Value>,
    /// Whether the part is done.
    pub done: bool,
    /// For the last save of a part that has steps of its own: they have to be done (R4).
    pub inside: Option<Inside>,
}

/// The steps inside of a part.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Inside {
    /// What their names begin with: the name of the part and ` > `.
    pub within: String,
    /// Those the program has come to. One that is not in the database is not done, because it
    /// failed before it was split, or because a failover has taken it away.
    pub begun: Vec<String>,
}

/// An item that was set aside (R21).
#[derive(Debug, Clone, PartialEq)]
pub struct Reject {
    /// Where it was read.
    pub position: Value,
    /// `read`, `work`, `write` or `doubt`.
    pub kind: &'static str,
    /// The error, at most 4,000 characters.
    pub reason: String,
}

/// Why [`Store::commit`] did not return `Ok`.
#[derive(Debug)]
pub enum CommitError {
    /// The caller is not the owner any more, or this is not the next save. Nothing was saved.
    NotOwner,
    /// The transaction had ended already, so nothing could be saved in it (R20). This goes before
    /// [`NotOwner`](Self::NotOwner): what the function has committed stays, whoever has the part.
    Ended,
    /// These steps inside of the part are not done, or not there. Nothing was saved (R4).
    Undone(Vec<String>),
    /// The database refused. Nothing was saved.
    Refused(BoxError),
    /// There was no answer. It may have been saved or not (R18).
    Unknown(BoxError),
}

/// What became of a commit without an answer (R18).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Settled {
    /// It is there.
    Saved,
    /// It is not there, and never will be.
    NotSaved,
    /// The part has another owner by now, who knows where to go on, or it is not there any more.
    NotOwner,
}

/// How a start ended (R5).
#[derive(Debug, Clone, PartialEq)]
pub enum Ending {
    /// With the value the job function returned.
    Completed(Value),
    /// Because it was asked to. If something went wrong as well, with what this was.
    Stopped(Option<String>),
    /// With this error.
    Failed(String),
}

/// What an error says about whose fault it is (R19, R21).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cause {
    /// Nobody's. The same thing can work the next time.
    Passing,
    /// The data: the database refuses the row itself.
    Data,
    /// Something else, or it cannot be told.
    Other,
}

/// Room for one more transaction in which a function of a job works, see [`Store::room`]. Others can have it once this
/// is dropped.
#[derive(Default)]
pub struct Room(Option<Box<dyn Any + Send + Sync>>);

impl Room {
    /// One that takes the place of something else for as long as it lives.
    pub fn new(place: impl Any + Send + Sync) -> Self {
        Room(Some(Box::new(place)))
    }
}

impl fmt::Debug for Room {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let is_limited = self.0.is_some();
        f.debug_struct("Room")
            .field("is_limited", &is_limited)
            .finish()
    }
}

/// So much room, and one place more for what is urgent, see [`Store::room`].
#[derive(Debug, Clone)]
pub struct Rooms([Arc<Semaphore>; 2]);

impl Rooms {
    /// For so many transactions at the same time, but one at least.
    pub fn new(places: usize) -> Self {
        let places = places.clamp(1, Semaphore::MAX_PERMITS);
        Rooms([places, 1].map(|places| Arc::new(Semaphore::new(places))))
    }

    /// Waits for one of them.
    pub async fn room(&self, is_urgent: bool) -> Room {
        let [usual, urgent] = self.0.clone();
        let place = match is_urgent {
            false => usual.acquire_owned().await,
            true => tokio::select! {
                biased;
                place = usual.acquire_owned() => place,
                place = urgent.acquire_owned() => place,
            },
        };
        Room::new(place.expect("nobody closes it"))
    }
}

/// Where this process runs, for the list of starts.
pub fn host() -> String {
    let process = format!("process {}", std::process::id());
    // A container has it in the environment, and Linux in a file. Elsewhere the number has to do.
    let host = std::env::var("HOSTNAME")
        .or_else(|_| std::fs::read_to_string("/proc/sys/kernel/hostname"))
        .unwrap_or_default();
    match host.trim() {
        "" => process,
        host => format!("{host}, {process}"),
    }
}

/// Waits for a call that nobody else limits, because the program or an operator makes it outside of a start. It fails
/// if the database does not answer for as long as the engine tries, which is 2 minutes (R15).
pub async fn limited<T>(call: impl Future<Output = Result<T>>) -> Result<T> {
    let limit = Duration::from_secs(120);
    let answer = timeout(limit, call).await;
    answer.unwrap_or_else(|_| Err(NoAnswer(limit).into()))
}

/// A database that keeps runs.
///
/// `start` is the number of a start, which [`open`](Store::open) has written down for its run. In
/// a failover a database can lose what it has saved last. So a call that names the start does
/// nothing for a run that does not know it (R12). If the number of a run can be given away a
/// second time after that, this keeps a start out of the run of somebody else.
pub trait Store: Send + Sync + 'static {
    /// A transaction of the database, as the functions of a job get it.
    type Tx: Send + 'static;

    /// Finds the run, or makes it with these parameters. If it is open, writes down that
    /// `start` works on it. The highest round counts (R5). Refuses tables of another
    /// version with an [`Error`] of the kind `Tables` (R6).
    fn open<'a>(
        &'a self,
        job: &'a str,
        key: &'a str,
        params: &'a Value,
        start: i64,
    ) -> Fut<'a, Result<Opened>>;

    /// Ends a start. The parts it still has are free after this (R14).
    ///
    /// For [`Ending::Completed`] the run becomes completed, but only if every part of every
    /// step is done, and those in `begun` are there. If not, nothing changes and the names of the
    /// steps in question are returned (R4). If the run is completed already, there is nothing to
    /// look at. A run that was given up cannot be completed: this is an [`Error`] of the kind
    /// `Abandoned`, and one of the kind `Database` if the run does not know the start. The other
    /// endings need nothing, and an unknown start is not written down.
    ///
    /// `begun` are the steps at the top that the program has come to. One that is not in the
    /// database is not done, because it failed before it was split, or because a failover has
    /// taken it away.
    fn finish<'a>(
        &'a self,
        run: i64,
        start: i64,
        ending: &'a Ending,
        begun: &'a [String],
    ) -> Fut<'a, Result<Vec<String>>>;

    /// The steps that were begun and are not done, in the order they were begun, without those
    /// inside of their parts (R8). `within` is empty for the steps at the top. For those inside of
    /// a part it is what their names begin with: the name of the part and ` > `. After them come
    /// those of `begun`, the ones the program has come to there, that are not in the database.
    fn unfinished<'a>(
        &'a self,
        run: i64,
        within: &'a str,
        begun: &'a [String],
    ) -> Fut<'a, Result<Vec<Unfinished>>>;

    /// The steps inside of a part that were ever split, done or not, but not those inside of their parts.
    /// `within` is what their names begin with. If there is one, the owner of the part cannot do its
    /// work without them (R28), so a few of them are enough.
    fn begun<'a>(&'a self, run: i64, within: &'a str) -> Fut<'a, Result<Vec<String>>>;

    /// Splits a step into one part for each input, whole or not at all. If the step is split
    /// already, the run is not open or the start has ended, nothing happens (R10). Nothing happens
    /// either if the step is inside of the part `around`, and that has another owner by now (R11).
    ///
    /// `seen` are the steps the start has seen done. If one of them is not done any more, the
    /// new step would work on what is missing. So nothing happens, and the names of these steps
    /// are returned (R12).
    ///
    /// A store may look at the owner of the part around the step a moment before it stores the split.
    /// If the part changes hands in between, the next owner can come to this step as well, and then this
    /// split is the first one (R10). Or it does its work without the step. Then nobody may work on the
    /// step, and once the part is done the run does not wait for it (R4).
    fn split<'a>(
        &'a self,
        at: &'a StepId,
        start: i64,
        inputs: &'a [Value],
        around: Option<&'a Claim>,
        seen: &'a [String],
    ) -> Fut<'a, Result<Vec<String>>>;

    /// Takes a part that is free or whose lease ran out, for the owner number `owner`.
    ///
    /// Not one of `except`, and not one whose owners vanished [`VANISHED_LIMIT`] times.
    /// The part with the fewest vanished owners comes first, then the lowest number
    /// (R13). If `owner` has a part of this step already, it is that one: the answer to
    /// the call before was lost.
    ///
    /// An owner did not vanish for nothing if something was saved since it took the part, for
    /// the part or for a step inside of it. Then the count begins anew.
    ///
    /// A start that has ended gets nothing: the call has been on its way for too long.
    ///
    /// `seen` are the steps the start has seen done, as for [`split`](Store::split). An earlier start can
    /// have split this step already, and it must not work on what is missing either. So if there is
    /// a part to take or to wait for, and one of these is not done any more, the answer is
    /// [`Take::Undone`] (R12).
    fn take<'a>(
        &'a self,
        at: &'a StepId,
        start: i64,
        owner: i64,
        lease: Duration,
        except: &'a [i32],
        seen: &'a [String],
    ) -> Fut<'a, Result<Take>>;

    /// What a step came to, if every part of it is done, as [`Take::Done`] says it. Takes nothing, whatever there is.
    fn done<'a>(&'a self, at: &'a StepId) -> Fut<'a, Result<Option<Done>>>;

    /// Says that `start` is alive, and renews the leases of these owner numbers, each for
    /// its own time. Returns the numbers that do not own a part any more. Must not need a
    /// connection that the job can use up, and must not wait for the last save of a part (R11).
    fn beat<'a>(&'a self, start: i64, owners: &'a [(i64, Duration)]) -> Fut<'a, Result<Vec<i64>>>;

    /// Gives back the part that belongs to this owner number, if there is one.
    fn release(&self, owner: i64) -> Fut<'_, Result<()>>;

    /// Waits until there is a connection for one more transaction in which a function of the job works.
    ///
    /// Such a function can take hours, and then this does, too. That says nothing about the database, so the engine gives it
    /// no time limit, and there is no error (R15). The engine asks for room before it begins such a transaction, and not
    /// for one of its own. A store whose connections can all be in use has to keep some for those: a part cannot be
    /// saved, given back or taken without.
    ///
    /// It `is_urgent` if the function writes something about items that were sent. The longer that takes, the more likely
    /// they stay in doubt. So a store has one more place for these, which they use one after the other while all others
    /// are taken by functions that can go on for hours.
    fn room(&self, is_urgent: bool) -> Fut<'_, Room> {
        let _ = is_urgent;
        Box::pin(std::future::ready(Room::default()))
    }

    /// Begins a transaction. It must not outlive its process for longer than a lease.
    fn begin<'a>(&'a self, claim: &'a Claim) -> Fut<'a, Result<Self::Tx>>;

    /// Comes back with an error once the database does not know this transaction any more, although nobody
    /// here has ended it. Its server may have vanished, and then a function that works in it can wait for an
    /// answer that never comes. It is cut off after this (R15).
    ///
    /// Must not need the connection of the transaction, nor one that the job can use up. A store that cannot tell never
    /// comes back.
    fn gone<'a>(&'a self, tx: &Self::Tx) -> Fut<'a, BoxError> {
        let _ = tx;
        Box::pin(std::future::pending())
    }

    /// Has the database check now what it would otherwise only check at the end, and whether
    /// this is still the transaction that [`begin`](Store::begin) began (R20). For a
    /// transaction that will be undone.
    ///
    /// The function that worked in it may have failed, and is called again if its error is a passing one. So
    /// [`Refused`](CommitError::Refused) also says that it has not committed the transaction before
    /// that. If it has, the answer is [`Ended`](CommitError::Ended), no matter who has the part by now, and
    /// what became of another transaction that it has begun then, as far as the database can tell.
    /// [`Unknown`](CommitError::Unknown) is for a question without an answer.
    ///
    /// Otherwise, if the part has another owner by now, the answer is [`NotOwner`](CommitError::NotOwner),
    /// also after an error. What that one has written can be why the function has failed (R21). A database that
    /// can lose commits in a failover has to be asked over the connection of the transaction. On any other the
    /// failover could have come in between, and have taken back both.
    fn check<'a>(
        &'a self,
        tx: &'a mut Self::Tx,
        claim: &'a Claim,
    ) -> Fut<'a, Result<(), CommitError>>;

    /// Puts `save` into the transaction as the last thing and commits it. Nothing stays if
    /// the owner number or the number of the save is not the right one (R12), or if a step
    /// [inside](Save::inside) of the part is not done. If the function has ended the transaction, the answer says so,
    /// as for [`check`](Store::check).
    fn commit<'a>(
        &'a self,
        tx: Self::Tx,
        claim: &'a Claim,
        save: &'a Save,
    ) -> Fut<'a, Result<(), CommitError>>;

    /// Undoes a transaction.
    fn rollback<'a>(&'a self, tx: Self::Tx) -> Fut<'a, ()>;

    /// Finds out whether save number `seq` is there, after a commit without an answer.
    /// Waits for the lost transaction to end first (R18). A part that is not there any more has
    /// no owner.
    fn settle<'a>(&'a self, claim: &'a Claim, seq: i64) -> Fut<'a, Result<Settled>>;

    /// Whose fault an error is. Looks at the error and at what caused it, see [`causes`].
    fn cause(&self, error: &(dyn StdError + 'static)) -> Cause;

    /// What an error says, without what caused it, if there are better words for it than its
    /// own: with the value that the database refused, or with what can be done about it.
    fn words(&self, error: &(dyn StdError + 'static)) -> Option<String> {
        let _ = error;
        None
    }

    /// Gives an open run up. Whoever works on it cannot save anything any more (R5). If this fails
    /// half way, it can be done again, and [`again`](Store::again) does what is missing, too.
    ///
    /// Nobody limits this call and the two below, so they have to fail by themselves if the database does not
    /// answer (R15). [`limited`] does that.
    fn abandon<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<(), Error>>;

    /// Begins a completed or abandoned run anew under the same key. What the earlier round
    /// wrote stays where it is (R5).
    ///
    /// The new round can be there although this fails, if the answer was lost. So look at the run before you call it
    /// once more. If the round is completed by then, another one would begin.
    fn again<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<(), Error>>;

    /// Lets the parts of an open run that were given up be taken again (R13).
    fn unblock<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<(), Error>>;
}
