//! What a database keeps of runs, and what an operator can do with them.
//!
//! An operator calls the functions of [`Store`], on the same `Pg`, `Mysql`, `Mongo` or [`Memory`](crate::memory::Memory) that the jobs
//! run with. Some of them only look: [`find`](Store::find) for one run and [`runs`](Store::runs) for many, and for what is in a run
//! [`starts`](Store::starts), [`steps`](Store::steps) and [`rejects`](Store::rejects). The others change a run: [`stop`](Store::stop), [`abandon`](Store::abandon), [`again`](Store::again),
//! [`unblock`](Store::unblock) and [`drop_step`](Store::drop_step), or delete old ones: [`delete`](Store::delete). The module
//! [`operate`](crate::operate) makes commands of all of them.
//!
//! ```no_run
//! # use batchwright::Result;
//! use batchwright::store::{RunQuery, Store};
//!
//! # async fn example(store: impl Store) -> Result<()> {
//! for run in store.runs(&RunQuery::new().job("import-orders").open()).await? {
//!     println!("{} is open since {:?}", run.key, run.created_at);
//! }
//! # Ok(()) }
//! ```
//!
//! # What is promised
//!
//! What this page shows stays in all versions 1.x: the functions, and the types that they take and return. More can come.
//!
//! The module has more in it, for the engine and for the modules that connect a database. The documentation does not show that, because
//! it can be another one in each version. A program can have a [`Store`] of its own all the same, but it has to be looked at again
//! before each update.
//!
//! What is stored is in [`docs/tables.md`](https://github.com/jjjjjunhyung/batchwright/blob/main/docs/tables.md).

// For whoever connects a database. The rules in docs/rules.md say what the engine promises. It makes every call again after its answer
// was lost, except for `commit`, whose outcome `settle` finds out. The calls of the operator are not made again: a second `again` finds an
// open run and says so, or begins one more round if somebody has completed that one since.
//
// `start` is the number of a start, which `open` has written down for its run. In a failover a database can lose what it has saved last.
// So a call that names the start does nothing for a run that does not know it (R12). If the number of a run can be given away a second time
// after that, this keeps a start out of the run of somebody else.

#[doc(hidden)]
pub use crate::error::causes;
use crate::error::{BoxError, Error, ErrorKind, Result};
use crate::progress::Times;
use crate::shared::{NoAnswer, OfTheEngine, refused, unavailable};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::any::Any;
use std::error::Error as StdError;
use std::fmt;
use std::future::ready;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::sync::Semaphore;
use tokio::time::timeout;

/// A future on the heap, so that a [`Store`] can be used without its type.
pub type Fut<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// How many owners of a part may vanish in a row before it is given up (R13).
#[doc(hidden)]
pub const VANISHED_LIMIT: i32 = 5;

/// Longer than anything here lasts. The databases cannot count as far as a [`Duration`].
pub(crate) const HUNDRED_YEARS: Duration = Duration::from_secs(100 * 365 * 24 * 60 * 60);

/// Why a step has no result that an operator has taken out of its run, see [`Store::drop_step`].
#[doc(hidden)]
pub const TAKEN_OUT: &str = "it was taken out of the run";

/// Why an item is in doubt whose step has ended without a result, see [`left_in_doubt`].
#[doc(hidden)]
pub const LEFT_IN_DOUBT: &str = "it may have been sent, and the job goes on without the step";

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
    #[doc(alias("skip_count", "skipped"))]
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

/// What was done in a run, over all its starts, and what was left out in it (R33). It is stored with the run once that is completed.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Totals {
    /// What the steps at the top have read and written, and how many items were set aside or are in doubt, wherever they were.
    pub counts: Counts,
    /// How many steps have no result, also inside of parts (R4).
    pub left_out: u64,
}

/// A run, as [`Store::open`] found or made it.
#[doc(hidden)]
#[derive(Debug, Clone, PartialEq)]
pub struct Opened {
    /// The number of the run.
    pub run: i64,
    /// Whether there is anything left to do.
    pub state: RunState,
    /// The parameters of the first start.
    pub params: Value,
    /// Another start that is at work on the run, if this one wants to be alone.
    pub other: Option<Other>,
    /// What was done in the run. Only for one that is completed.
    pub totals: Totals,
}

/// Where a run stands (R5).
#[doc(hidden)]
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
#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct StepId {
    /// The number of the run.
    pub run: i64,
    /// The full name.
    pub step: Arc<str>,
}

/// A part in the hands of an owner.
#[doc(hidden)]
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
    /// How it reads that, if the source has said so. A part that version 0.1.0 has begun has none.
    pub settings: Option<Value>,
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
            settings: None,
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
#[doc(hidden)]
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
#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Unfinished {
    /// The full name.
    pub step: String,
    /// Whether somebody works on it, as far as the leases tell.
    pub owned: bool,
}

/// The result of a step.
#[doc(hidden)]
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Done {
    /// What its function returned. Nothing if the step has more than one part.
    pub output: Value,
    /// The counts of all parts.
    pub counts: Counts,
    /// Why the step has no result, if the job has gone on without it or somebody has taken it out of the run (R4).
    pub failure: Option<String>,
    /// What the run calls the step, if this is only another name of it (R8). Nothing was done under this one, and nobody can begin
    /// it any more. The run is not completed because of it, and it does not count as done for a start that has come to it.
    pub renamed_to: Option<String>,
}

/// What [`Store::beat`] says to a start.
#[doc(hidden)]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Beat {
    /// The owner numbers that do not own a part any more.
    pub lost: Vec<i64>,
    /// Whether somebody wants the start to stop, see [`Store::stop`].
    pub stop: bool,
}

/// Another start that counts as alive and has not ended, see [`Store::open`].
#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Other {
    /// Where it runs.
    pub host: String,
    /// Another number whenever it was heard of.
    pub heard: i64,
    /// How long it still counts as alive if it is not heard of.
    pub left: Duration,
}

/// What is saved together with a chunk, in its transaction (R16).
#[doc(hidden)]
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Save {
    /// The number of this save. It has to be the one after the last (R12).
    pub seq: i64,
    /// The new position. `None` leaves the old one.
    pub position: Option<Value>,
    /// What the part reads from. `None` leaves what is there.
    pub source: Option<Value>,
    /// How it reads that. `None` leaves what is there.
    pub settings: Option<Value>,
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
#[doc(hidden)]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Inside {
    /// What their names begin with: the name of the part and ` > `.
    pub within: String,
    /// Those the program has come to. One that is not in the database is not done, because it
    /// failed before it was split, or because a failover has taken it away.
    pub begun: Vec<String>,
}

/// An item that was set aside (R21).
#[doc(hidden)]
#[derive(Debug, Clone, PartialEq)]
pub struct Reject {
    /// Where it was read.
    pub position: Value,
    /// `read`, `work`, `write`, `send` or `doubt`.
    pub kind: &'static str,
    /// The error, at most 4,000 characters.
    pub reason: String,
    /// The item as a text, if the step keeps it, also at most 4,000 characters.
    pub item: Option<String>,
}

/// Whether a step is inside of a part of another one, as `files[3] > load` is inside of `files`. The name of one that is not
/// can begin in the same way: `files[old]` and `files[3]` are steps like any other.
#[doc(hidden)]
pub fn is_inside(name: &str, step: &str) -> bool {
    let part = name.strip_prefix(step).and_then(|s| s.strip_prefix('['));
    let part = part.and_then(|part| Some(part.split_once("] > ")?.0));
    part.is_some_and(|part| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit()))
}

/// What a start has done for a step at the top, with all that is inside of the step, for [`Store::note`]. It says how long ago something
/// was, and the store makes a time of that, because only the clock of the database counts.
#[doc(hidden)]
#[derive(Debug, Clone, PartialEq)]
pub struct Work {
    /// The name of the step.
    pub step: Arc<str>,
    /// How long ago the start came to it.
    pub began: Duration,
    /// How long ago the start was done with it, whatever became of it. `None` as long as the start is in it.
    pub ended: Option<Duration>,
    /// `completed`, `stopped` or `failed`, once it has ended.
    pub ending: Option<&'static str>,
    /// Why it was not completed, at most 4,000 characters.
    pub failure: Option<String>,
    /// How many parts the start has taken.
    pub parts: u64,
    /// What it has saved.
    pub counts: Counts,
    /// Where its time went.
    pub times: Times,
}

/// What the [note](Claim::sending) of a part can have in it. A part sends items, or it writes a file (R34).
const NOTED: [&str; 3] = ["maybe", "settled", "file"];

/// What can be there about the file.
const OF_A_FILE: [&str; 6] = ["name", "bytes", "fingerprint", "packed", "whole", "same_as"];

/// The file that a part has begun to write, by its [note](Claim::sending). None if it writes none, or has written nothing yet.
#[doc(hidden)]
pub fn noted_file(part: i32, note: &Value) -> Option<FileInfo> {
    let file = note.get("file")?;
    let is_refused = file.get("same_as").is_some();
    let noted = FileInfo {
        part: usize::try_from(part).ok()?,
        name: file["name"].as_str()?.into(),
        bytes: file["bytes"].as_u64()?,
        whole: file["whole"] == true,
    };
    Some(noted).filter(|_| !is_refused)
}

/// Refuses a [note](Claim::sending) with something in it that this version does not know. A newer one has written that, and whoever
/// passes over it does something twice, or not at all (R6).
#[doc(hidden)]
pub fn check_note(note: &Value) -> Result<(), Error> {
    // Without what is in it, because positions can be data.
    match unknown(note, &NOTED) {
        Some(field) => Err(too_old(&format!("a note about sent items with `{field}`"))),
        None if note.get("file").is_some() => check_file(note),
        None if note["maybe"].is_array() => Ok(()),
        None => Err(too_old("a note about sent items without `maybe`")),
    }
}

fn check_file(note: &Value) -> Result<(), Error> {
    let file = &note["file"];
    match unknown(file, &OF_A_FILE) {
        Some(field) => Err(too_old(&format!("a note about a file with `{field}`"))),
        None if !file["name"].is_string() => Err(too_old("a note about a file without `name`")),
        None if note.as_object().is_some_and(|note| note.len() > 1) => {
            Err(too_old("a note about a file together with sent items"))
        }
        None => Ok(()),
    }
}

/// The first field that is none of these.
fn unknown<'a>(of: &'a Value, known: &[&str]) -> Option<&'a String> {
    let mut fields = of.as_object().into_iter().flat_map(|fields| fields.keys());
    fields.find(|field| !known.contains(&&***field))
}

/// The items that may have been sent, by the [note](Claim::sending) of a part that is not done. A store asks for them when
/// it ends the step without a result, see [`Store::fail`]. No later start comes to them, so they are recorded then, each
/// once, and count as in doubt (R22). The note goes away together with that.
///
/// There are none if the part writes a file. Nobody goes on with that, so it never gets its name, and what was written of it
/// stays beside the place where it should have been (R34).
#[doc(hidden)]
pub fn left_in_doubt(note: &Value) -> Result<Vec<Reject>, Error> {
    check_note(note)?;
    let maybe = note["maybe"].as_array().into_iter().flatten();
    let rejects = maybe.map(|position| Reject {
        position: position.clone(),
        kind: "doubt",
        reason: LEFT_IN_DOUBT.into(),
        item: None,
    });
    Ok(rejects.collect())
}

/// For a run in a state that this version does not know (R6).
#[doc(hidden)]
pub fn unknown_state(state: &str) -> Error {
    too_old(&format!("a run that is `{state}`"))
}

/// The answer to something that only a newer version can have written.
fn too_old(what: &str) -> Error {
    let what = format!("this program does not know {what}. It is too old for it");
    Error::new(ErrorKind::Tables, what)
}

/// Why [`Store::commit`] did not return `Ok`.
#[doc(hidden)]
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
#[doc(hidden)]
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
#[doc(hidden)]
#[derive(Debug, Clone, PartialEq)]
pub enum Ending {
    /// With the value the job function returned.
    Completed(Value),
    /// Without any work, because it has found the run completed.
    AlreadyCompleted,
    /// Because it was asked to. If something went wrong as well, with what this was.
    Stopped(Option<String>),
    /// With this error.
    Failed(String),
    /// Without any work, because the run was given up or begun with something else, or because the starts before this one came to nothing.
    /// This says which.
    Refused(String),
}

/// What came of [`Store::finish`].
#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Finished {
    /// The start has ended, and nothing has become of the run because of it.
    Ended,
    /// The start has ended and the run is completed, by this one or before it. This was done in it.
    Completed(Totals),
    /// These steps are not done, or not there. So nothing has changed (R4).
    Undone(Vec<String>),
}

/// What an error says about whose fault it is (R19, R21).
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cause {
    /// Nobody's. The same thing can work the next time.
    Passing,
    /// The data: the database refuses the row itself.
    Data,
    /// Something else, or it cannot be told.
    Other,
}

/// Which runs [`Store::runs`] returns. Unless something is set, the 100 that began last. What is set holds together: a run has to be
/// like all of it.
///
/// ```
/// use batchwright::store::RunQuery;
/// use std::time::Duration;
///
/// const HOUR: Duration = Duration::from_secs(60 * 60);
/// // What somebody has to look at: nobody goes on with these runs.
/// let left = RunQuery::new().idle(HOUR);
/// // These were completed, but not with everything.
/// let unclean = RunQuery::new().job("import-orders").unclean();
/// // Was there one today?
/// let last = RunQuery::new().job("import-orders").completed_within(24 * HOUR).limit(1);
/// // What would `delete` take?
/// let old = RunQuery::new().ended_before(90 * 24 * HOUR).limit(10);
/// # assert_eq!((left.most(), unclean.of_job(), old.most()), (100, Some("import-orders"), 10));
/// # assert_eq!(last.completed_for(), Some(24 * HOUR));
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
#[must_use = "it asks nothing until a store gets it with `runs`"]
pub struct RunQuery {
    job: Option<String>,
    key: Option<String>,
    open: bool,
    idle: Option<Duration>,
    unclean: bool,
    completed_within: Option<Duration>,
    ended_before: Option<Duration>,
    limit: u32,
}

impl Default for RunQuery {
    fn default() -> Self {
        RunQuery {
            job: None,
            key: None,
            open: false,
            idle: None,
            unclean: false,
            completed_within: None,
            ended_before: None,
            limit: 100,
        }
    }
}

impl RunQuery {
    /// The 100 runs that began last.
    pub fn new() -> Self {
        Self::default()
    }

    /// Only those of this job.
    pub fn job(mut self, name: impl Into<String>) -> Self {
        self.job = Some(name.into());
        self
    }

    /// Only those with this key, as [`Job::new`](crate::Job::new) got it. Together with [`job`](Self::job) these are the rounds of one
    /// run, with the last one first. For that one alone see [`Store::find`].
    pub fn key(mut self, key: impl fmt::Display) -> Self {
        self.key = Some(key.to_string());
        self
    }

    /// Only those that are open.
    pub fn open(mut self) -> Self {
        self.open = true;
        self
    }

    /// Only open ones on which nobody has worked for so long. With [`Duration::ZERO`] these are all on which nobody works now.
    ///
    /// The time counts from the last heartbeat of any of its starts, or from its beginning if it had none. So a run that stands between two
    /// tries of a scheduler is among these as well, if the time is shorter than its pause. A start that was refused is no work on the run,
    /// so a scheduler that is refused every five minutes does not hide that nothing goes on.
    pub fn idle(mut self, time: Duration) -> Self {
        self.idle = Some(time);
        self
    }

    /// Only completed ones that are not [clean](RunInfo::is_clean): some items were set aside or are in doubt, or a step has no result.
    pub fn unclean(mut self) -> Self {
        self.unclean = true;
        self
    }

    /// Only completed ones, and only if that was no longer ago than this. With [`Duration::MAX`] these are all that were ever completed.
    ///
    /// ```no_run
    /// # use batchwright::{Result, store::{RunQuery, Store}};
    /// # use std::time::Duration;
    /// # async fn example(store: impl Store) -> Result<()> {
    /// let day = Duration::from_secs(24 * 60 * 60);
    /// let last_night = RunQuery::new().job("import-orders").completed_within(day);
    /// if store.runs(&last_night).await?.is_empty() {
    ///     eprintln!("the orders of yesterday are not there yet");
    /// }
    /// # Ok(()) }
    /// ```
    pub fn completed_within(mut self, time: Duration) -> Self {
        self.completed_within = Some(time);
        self
    }

    /// Only those that ended longer ago than this, which are the ones that [`delete`](Store::delete) takes.
    pub fn ended_before(mut self, ended: Duration) -> Self {
        self.ended_before = Some(ended);
        self
    }

    /// At most so many.
    pub fn limit(mut self, runs: u32) -> Self {
        self.limit = runs;
        self
    }
}

/// What a store reads. A store that cannot follow one of these refuses the query (R30).
#[doc(hidden)]
impl RunQuery {
    /// The name of the job.
    pub fn of_job(&self) -> Option<&str> {
        self.job.as_deref()
    }

    /// The key of the run.
    pub fn of_key(&self) -> Option<&str> {
        self.key.as_deref()
    }

    /// Whether the run has to be open.
    pub fn is_open(&self) -> bool {
        self.open || self.idle.is_some()
    }

    /// For how long nobody may have worked on it.
    pub fn idle_for(&self) -> Option<Duration> {
        self.idle
    }

    /// Whether it has to be completed, and something was left out in it.
    pub fn is_unclean(&self) -> bool {
        self.unclean
    }

    /// How long ago it can have been completed at most.
    pub fn completed_for(&self) -> Option<Duration> {
        self.completed_within
    }

    /// How long ago it has to have ended at least.
    pub fn ended_for(&self) -> Option<Duration> {
        self.ended_before
    }

    /// How many runs there are at most.
    pub fn most(&self) -> u32 {
        self.limit
    }
}

fn no_savepoints() -> BoxError {
    let what = "this store cannot go back to the middle of a transaction";
    Error::new(ErrorKind::Misuse, what).into()
}

/// A run, for somebody who looks at it.
#[doc(alias = "JobInstance")]
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct RunInfo {
    /// The number of the run.
    pub run: i64,
    /// The name of the job.
    pub job: String,
    /// The key.
    pub key: String,
    /// 1, and one more with each [`again`](Store::again).
    pub round: u32,
    /// `open`, `completed` or `abandoned` (R5).
    pub state: String,
    /// The parameters of the first start. Nothing if there was none since [`again`](Store::again).
    pub params: Option<Value>,
    /// What the job function returned.
    pub value: Option<Value>,
    /// When the run began.
    pub created_at: SystemTime,
    /// When it was completed or given up.
    pub ended_at: Option<SystemTime>,
    /// When somebody called [`unblock`](Store::unblock) last, unless that was with version 0.1.0.
    pub unblocked_at: Option<SystemTime>,
    /// The start that is at work on it. Of several the one that was heard of last, and if there is none the one that began last.
    pub last_start: Option<StartInfo>,
    /// How many starts are at work on it, as far as their heartbeats tell. It can be others than the last one.
    pub at_work: u64,
    /// How many starts it has had.
    pub starts: u64,
    /// The counts of its steps at the top.
    pub counts: Counts,
    /// How many of its steps have no result, because the job has gone on without them or somebody has taken them out of the run (R4).
    pub left_out: u64,
}

impl RunInfo {
    /// Whether nothing was left out: no item was set aside or is in doubt, and every step has a result. A run is completed without that
    /// as well, because the job allows it.
    ///
    /// ```
    /// # use batchwright::{Result, store::{RunQuery, Store}};
    /// # async fn example(store: impl Store) -> Result<()> {
    /// for run in store.runs(&RunQuery::new().job("import-orders")).await? {
    ///     if run.state == "completed" && !run.is_clean() {
    ///         let (rejected, in_doubt) = (run.counts.rejected, run.counts.in_doubt);
    ///         println!("{}: {rejected} set aside, {in_doubt} in doubt, {} steps without a result", run.key, run.left_out);
    ///     }
    /// }
    /// # Ok(()) }
    /// ```
    pub fn is_clean(&self) -> bool {
        let Counts {
            rejected, in_doubt, ..
        } = self.counts;
        (rejected, in_doubt, self.left_out) == (0, 0, 0)
    }
}

/// A start of a run.
#[doc(alias = "JobExecution")]
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct StartInfo {
    /// The number of the start, which the log has as well.
    pub start: i64,
    /// Where it runs, with the number of the process.
    pub host: String,
    /// When it began.
    pub began_at: SystemTime,
    /// When it was heard of last, by its heartbeat, which comes three times in each [`lease`](crate::Job::lease). So a process that has
    /// vanished can have worked for a while after that. What was saved by then is in [`StepInfo::saved_at`].
    pub seen_at: SystemTime,
    /// When it ended.
    pub ended_at: Option<SystemTime>,
    /// Whether it is at work, as far as its heartbeats tell. If it is not and has no `ending`, the process has vanished.
    pub is_alive: bool,
    /// `completed`, `stopped`, `failed` or `refused`. It was refused if the run was given up or begun with something else, or if the starts
    /// before it came to nothing (R37).
    pub ending: Option<String>,
    /// Why it did not come to the end of the job.
    pub failure: Option<String>,
    /// What it has done for the steps at the top, in the order in which it came to them. Only [`starts`](Store::starts) looks for that.
    pub steps: Vec<WorkInfo>,
}

/// What one start has done for a step at the top, with all that is inside of the step. It is written down now and then, so after a crash
/// the last of it can be missing. What the step has come to in all starts is in [`StepInfo`].
#[doc(alias = "StepExecution")]
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct WorkInfo {
    /// The name of the step.
    pub step: String,
    /// When the start came to it.
    pub began_at: SystemTime,
    /// When this was written down.
    pub seen_at: SystemTime,
    /// When the start was done with it.
    pub ended_at: Option<SystemTime>,
    /// `completed`, `stopped` or `failed`. Without it the start is still in the step, or it has vanished there.
    pub ending: Option<String>,
    /// Why the step was not completed.
    pub failure: Option<String>,
    /// How many parts the start has worked on.
    pub parts: u64,
    /// What it has saved.
    pub counts: Counts,
    /// Where its time went.
    pub times: Times,
}

impl Default for RunInfo {
    /// For a store, which fills it in.
    fn default() -> Self {
        RunInfo {
            run: 0,
            job: String::new(),
            key: String::new(),
            round: 1,
            state: String::new(),
            params: None,
            value: None,
            created_at: SystemTime::UNIX_EPOCH,
            ended_at: None,
            unblocked_at: None,
            last_start: None,
            at_work: 0,
            starts: 0,
            counts: Counts::default(),
            left_out: 0,
        }
    }
}

impl Default for StartInfo {
    /// For a store, which fills it in.
    fn default() -> Self {
        StartInfo {
            start: 0,
            host: String::new(),
            began_at: SystemTime::UNIX_EPOCH,
            seen_at: SystemTime::UNIX_EPOCH,
            ended_at: None,
            is_alive: false,
            ending: None,
            failure: None,
            steps: vec![],
        }
    }
}

impl Default for WorkInfo {
    /// For a store, which fills it in.
    fn default() -> Self {
        WorkInfo {
            step: String::new(),
            began_at: SystemTime::UNIX_EPOCH,
            seen_at: SystemTime::UNIX_EPOCH,
            ended_at: None,
            ending: None,
            failure: None,
            parts: 0,
            counts: Counts::default(),
            times: Times::default(),
        }
    }
}

/// Those of the last starts of a run that have come to nothing in a row, and the last one comes first as in `starts` (R37). They have failed
/// or vanished, and began after `since`, when something was saved for the run or somebody has unblocked it. Those that were refused or
/// stopped, and those that still count as alive, are passed over.
pub(crate) fn in_vain(
    starts: &[StartInfo],
    since: Option<SystemTime>,
) -> impl Iterator<Item = &StartInfo> {
    let is_over = |start: &&StartInfo| {
        !start.is_alive && !matches!(start.ending.as_deref(), Some("refused" | "stopped"))
    };
    // In an open run there is one that has completed it only if a failover has taken that back. It has done something all the same.
    let came_to_nothing = move |start: &&StartInfo| {
        start.ending.as_deref() != Some("completed")
            && since.is_none_or(|since| start.began_at > since)
    };
    starts.iter().filter(is_over).take_while(came_to_nothing)
}

/// How far a step of a run has come, for somebody who looks at it.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct StepInfo {
    /// The full name. A step inside of a part is called `files[3] > load`.
    pub step: String,
    /// How many parts it has.
    pub parts: u64,
    /// How many of them are done.
    pub done: u64,
    /// How many of them somebody works on, as far as the leases tell.
    pub owned: u64,
    /// The parts that were given up, because every process that worked on them vanished (R13). The first part is 0.
    pub given_up: Vec<usize>,
    /// The counts of all parts.
    pub counts: Counts,
    /// The files that its parts have begun to [write](crate::Reading::write_to), as long as they do not have their names yet (R34).
    pub files: Vec<FileInfo>,
    /// Why it has no result, if the job has gone on without it or somebody has taken it out of the run (R4).
    pub failure: Option<String>,
    /// When it began.
    pub created_at: SystemTime,
    /// When something was saved for it last.
    pub saved_at: Option<SystemTime>,
}

impl Default for StepInfo {
    /// For a store, which fills it in.
    fn default() -> Self {
        StepInfo {
            step: String::new(),
            parts: 0,
            done: 0,
            owned: 0,
            given_up: vec![],
            counts: Counts::default(),
            files: vec![],
            failure: None,
            created_at: SystemTime::UNIX_EPOCH,
            saved_at: None,
        }
    }
}

/// A file that a part has begun to [write](crate::Reading::write_to) and that does not have its name yet (R34). It is in the folder in which
/// the finished one will be.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct FileInfo {
    /// The part that writes it, counting from 0.
    pub part: usize,
    /// What it is called until then. Each process that goes on with it makes a file with another name.
    pub name: String,
    /// How many bytes of it are saved. What is behind them does not count.
    pub bytes: u64,
    /// Whether everything is written, and only its name is missing. The next start needs the source no more.
    pub whole: bool,
}

/// An item that was set aside, for somebody who looks at it (R21).
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct RejectInfo {
    /// The full name of the step.
    pub step: String,
    /// The part of the step, counting from 0.
    pub part: usize,
    /// Where the item was read. What it looks like is up to the source.
    pub position: Value,
    /// `read`, `work`, `write`, `send` or `doubt`.
    pub kind: String,
    /// The error.
    pub reason: String,
    /// The item as a text, if the step keeps it.
    pub item: Option<String>,
    /// When it was set aside.
    pub created_at: SystemTime,
}

impl Default for RejectInfo {
    /// For a store, which fills it in.
    fn default() -> Self {
        RejectInfo {
            step: String::new(),
            part: 0,
            position: Value::Null,
            kind: String::new(),
            reason: String::new(),
            item: None,
            created_at: SystemTime::UNIX_EPOCH,
        }
    }
}

/// Room for one more transaction in which a function of a job works, see [`Store::room`]. Others can have it once this
/// is dropped.
#[doc(hidden)]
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
#[doc(hidden)]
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
#[doc(hidden)]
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
#[doc(hidden)]
pub async fn limited<T>(call: impl Future<Output = Result<T>>) -> Result<T> {
    let limit = Duration::from_secs(120);
    let answer = timeout(limit, call).await;
    answer.unwrap_or_else(|_| Err(NoAnswer(limit).into()))
}

/// The error of such a call. `cause` is what the store makes of it, see [`Store::cause`], and `words` are its words for it, see
/// [`Store::words`]. One of the engine's own stays what it is.
#[doc(hidden)]
pub fn failed_call(
    what: &str,
    error: BoxError,
    cause: Option<Cause>,
    words: impl Fn(&(dyn StdError + 'static)) -> Option<String>,
) -> Error {
    let is_over = error.is::<NoAnswer>() || error.is::<OfTheEngine>();
    let error = match is_over || cause == Some(Cause::Passing) {
        true => unavailable(what, error),
        false => refused(what, error),
    };
    error.in_words(words)
}

/// A database that keeps runs, and what an operator can do with them. See the [module](self) for an example, and for what is promised.
#[doc(alias("JobExplorer", "JobOperator", "JobRepository"))]
#[doc(alias("job_operator", "job_repository"))]
pub trait Store: Send + Sync + 'static {
    /// A transaction of the database, as the functions of a job get it.
    type Tx: Send + 'static;

    /// Finds the run, or makes it with these parameters. If it is open, writes down that
    /// `start` works on it, and counts as alive for the time of a `lease` from now on. The highest round counts (R5).
    /// A new run has a number that no other one has had, also if the same start has made one that was deleted since (R33).
    /// Refuses tables of another version with an [`Error`] of the kind `Tables` (R6).
    ///
    /// If the start wants to be `alone` and another one is at work on the run, it is not written down, and
    /// [`Opened::other`] says who is in its way (R2). If there are several, it is the one that was heard of last. Of two that
    /// want this at the same moment, one is written down, and the other one finds it in its way. A start that does not
    /// want it can still join later.
    ///
    /// Without an answer this can be called again for the same `start`, also while the first call may still be under way. Then
    /// the answer to the last one counts.
    #[doc(hidden)]
    fn open<'a>(
        &'a self,
        job: &'a str,
        key: &'a str,
        params: &'a Value,
        start: i64,
        lease: Duration,
        alone: bool,
    ) -> Fut<'a, Result<Opened>>;

    /// Ends a start. The parts it still has are free after this (R14).
    ///
    /// For [`Ending::Completed`] the run becomes completed, but only if every part of every
    /// step is done, and those in `begun` are there. If not, nothing changes and the answer has the names of the
    /// steps in question (R4). If the run is completed already, there is nothing to
    /// look at. Either way the answer says what was done in all of its starts. Whoever completes the run writes that down in the same
    /// transaction. Version 0.1.0 does not, and then it is added up. A run that was given up cannot be completed: this is an [`Error`] of the
    /// kind `Abandoned`, and one of the kind `Database` if the run does not know the start. The other
    /// endings need nothing and leave the run as it is, and an unknown start is not written down. The answer is [`Finished::Ended`] then.
    /// This holds for [`Ending::AlreadyCompleted`] too: a failover can have opened the run again.
    ///
    /// `begun` are the steps at the top that the program has come to. One that is not in the
    /// database is not done, because it failed before it was split, or because a failover has
    /// taken it away.
    #[doc(hidden)]
    fn finish<'a>(
        &'a self,
        run: i64,
        start: i64,
        ending: &'a Ending,
        begun: &'a [String],
    ) -> Fut<'a, Result<Finished>>;

    /// The steps that were begun and are not done, in the order they were begun, without those
    /// inside of their parts (R8). `within` is empty for the steps at the top. For those inside of
    /// a part it is what their names begin with: the name of the part and ` > `. After them come
    /// those of `begun`, the ones the program has come to there, that are not in the database.
    #[doc(hidden)]
    fn unfinished<'a>(
        &'a self,
        run: i64,
        within: &'a str,
        begun: &'a [String],
    ) -> Fut<'a, Result<Vec<Unfinished>>>;

    /// The steps inside of a part that were ever split, done or not, but not those inside of their parts.
    /// `within` is what their names begin with. If there is one, the owner of the part cannot do its
    /// work without them (R28), so a few of them are enough.
    #[doc(hidden)]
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
    ///
    /// `formerly` are other names that the step has in older versions of the program (R8). If the run has begun it under one of
    /// them, it is not split. The store can note then that this is another name for that one. Otherwise nobody can begin it
    /// under one of them after this: they are only other names for this one, see [`Done::renamed_to`]. Of two who come at the same
    /// moment, each with the name of the other one among the older ones, one gets it.
    #[doc(hidden)]
    fn split<'a>(
        &'a self,
        at: &'a StepId,
        start: i64,
        inputs: &'a [Value],
        around: Option<&'a Claim>,
        seen: &'a [String],
        formerly: &'a [String],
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
    #[doc(hidden)]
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
    #[doc(hidden)]
    fn done<'a>(&'a self, at: &'a StepId) -> Fut<'a, Result<Option<Done>>>;

    /// How many items all parts of a step have set aside so far (R21). Those in doubt do not count.
    #[doc(hidden)]
    fn rejected<'a>(&'a self, at: &'a StepId) -> Fut<'a, Result<u64>>;

    /// Ends a step without a result, because it has failed and the job goes on without it (R4). From then on it counts as
    /// done, and [`Done::failure`] is this text. Nobody can take or save its parts any more, or work on the steps inside of
    /// them, and those that were not done have the same failure. If it was never split, it is made without parts. `formerly` is for
    /// that, as in [`split`](Self::split): if the run has begun it under one of these names, that one goes on.
    ///
    /// Nobody comes to its items any more, so those that may have been sent are recorded as in doubt, see [`left_in_doubt`].
    /// Each of them is recorded once, also if this is cut off and done again. Whoever hears of the failure finds them there.
    ///
    /// If it is done already, it stays what it is. If somebody is just saving something for it, this waits to see what comes
    /// of that. If the run is not open or the start has ended, nothing happens.
    #[doc(hidden)]
    fn fail<'a>(
        &'a self,
        at: &'a StepId,
        start: i64,
        failure: &'a str,
        formerly: &'a [String],
    ) -> Fut<'a, Result<()>>;

    /// Says that `start` is alive for the time of a `lease` from now on, and renews the leases of these owner numbers,
    /// each for its own time. Must not need a connection that the job can use up, and must not wait for the last save
    /// of a part (R11).
    #[doc(hidden)]
    fn beat<'a>(
        &'a self,
        start: i64,
        lease: Duration,
        owners: &'a [(i64, Duration)],
    ) -> Fut<'a, Result<Beat>>;

    /// Writes down what a start has done for its steps so far, in one row for each. The numbers are all there are, and not what is new,
    /// so a row that is there gets these instead. It comes with the heartbeat and at the end of the start, and never in a transaction of
    /// the job. Must not need a connection that the job can use up (R11). An unknown start is not written down.
    ///
    /// Nothing depends on it, so nobody makes the call again if it fails: the next one has more. A store that does not keep this does
    /// nothing.
    #[doc(hidden)]
    fn note<'a>(&'a self, run: i64, start: i64, work: &'a [Work]) -> Fut<'a, Result<()>>;

    /// Comes back once the database has given a sign of life. A start asks for it every few seconds, to say soon that there is none (R32).
    /// Must not need a connection that the job can use up. Nobody hears anything of a store that does not do this.
    #[doc(hidden)]
    fn sign_of_life(&self) -> Fut<'_, Result<()>>;

    /// Gives back the part that belongs to this owner number, if there is one.
    #[doc(hidden)]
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
    #[doc(hidden)]
    fn room(&self, is_urgent: bool) -> Fut<'_, Room> {
        let _ = is_urgent;
        Box::pin(std::future::ready(Room::default()))
    }

    /// Begins a transaction. It must not outlive its process for longer than a lease.
    #[doc(hidden)]
    fn begin<'a>(&'a self, claim: &'a Claim) -> Fut<'a, Result<Self::Tx>>;

    /// Comes back with an error once the database does not know this transaction any more, although nobody
    /// here has ended it. Its server may have vanished, and then a function that works in it can wait for an
    /// answer that never comes. It is cut off after this (R15).
    ///
    /// Must not need the connection of the transaction, nor one that the job can use up. A store that cannot tell never
    /// comes back.
    #[doc(hidden)]
    fn gone<'a>(&'a self, tx: &Self::Tx) -> Fut<'a, BoxError> {
        let _ = tx;
        Box::pin(std::future::pending())
    }

    /// Whether a transaction can go back to a place in the middle of it, and go on from there after an error. Then a piece of a chunk
    /// that is refused while the engine looks for a bad item costs no transaction (R21).
    #[doc(hidden)]
    fn has_savepoints(&self) -> bool {
        false
    }

    /// [`begin`](Store::begin), and then [`savepoint`](Store::savepoint). A store that can do both with one message has one of its own.
    #[doc(hidden)]
    fn begin_with_savepoint<'a>(&'a self, claim: &'a Claim) -> Fut<'a, Result<Self::Tx>> {
        Box::pin(async move {
            let mut tx = self.begin(claim).await?;
            match self.savepoint(&mut tx).await {
                Ok(()) => Ok(tx),
                Err(CommitError::Refused(e) | CommitError::Unknown(e)) => Err(e),
                // No function has come to it yet.
                Err(other) => Err(format!("a new transaction is {other:?}").into()),
            }
        })
    }

    /// Marks this place in the transaction for [`back_to_savepoint`](Store::back_to_savepoint). The mark before it is not needed any
    /// more. If the function has ended the transaction, the answer can say so, as for [`check`](Store::check). After any answer but `Ok`
    /// the transaction can only be undone.
    #[doc(hidden)]
    fn savepoint<'a>(&'a self, tx: &'a mut Self::Tx) -> Fut<'a, Result<(), CommitError>> {
        let _ = tx;
        Box::pin(ready(Err(CommitError::Refused(no_savepoints()))))
    }

    /// Undoes what was done in the transaction since the last mark, also after an error of the database. The mark stays, so that this can
    /// be done once more. So the next call of the function finds the transaction as new.
    ///
    /// The function that has worked since then has failed. So the answers are those of [`check`](Store::check), for the same reasons: the
    /// transaction was [`Ended`](CommitError::Ended), the part has another owner by now, as far as the transaction can see that, or nobody
    /// knows. [`Refused`](CommitError::Refused) says that none of this is so, and that it cannot go back all the same. After any answer but
    /// `Ok` the transaction can only be undone.
    ///
    /// No item is blamed because of these answers alone: its last refusal is always in a transaction without a savepoint (R21).
    #[doc(hidden)]
    fn back_to_savepoint<'a>(
        &'a self,
        tx: &'a mut Self::Tx,
        claim: &'a Claim,
    ) -> Fut<'a, Result<(), CommitError>> {
        let _ = (tx, claim);
        Box::pin(ready(Err(CommitError::Refused(no_savepoints()))))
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
    #[doc(hidden)]
    fn check<'a>(
        &'a self,
        tx: &'a mut Self::Tx,
        claim: &'a Claim,
    ) -> Fut<'a, Result<(), CommitError>>;

    /// Puts `save` into the transaction as the last thing and commits it. Nothing stays if
    /// the owner number or the number of the save is not the right one (R12), or if a step
    /// [inside](Save::inside) of the part is not done. If the function has ended the transaction, the answer says so,
    /// as for [`check`](Store::check).
    #[doc(hidden)]
    fn commit<'a>(
        &'a self,
        tx: Self::Tx,
        claim: &'a Claim,
        save: &'a Save,
    ) -> Fut<'a, Result<(), CommitError>>;

    /// Undoes a transaction.
    #[doc(hidden)]
    fn rollback<'a>(&'a self, tx: Self::Tx) -> Fut<'a, ()>;

    /// Finds out whether save number `seq` is there, after a commit without an answer.
    /// Waits for the lost transaction to end first (R18). A part that is not there any more has
    /// no owner.
    #[doc(hidden)]
    fn settle<'a>(&'a self, claim: &'a Claim, seq: i64) -> Fut<'a, Result<Settled>>;

    /// Whose fault an error is. Looks at the error and at what caused it, see [`causes`]. The first one that is an error
    /// of this database counts, and one that neither passes nor says anything about the data is [`Cause::Other`]. `None`
    /// means that there is none of this database among them, so that it can say nothing about them.
    #[doc(hidden)]
    fn cause(&self, error: &(dyn StdError + 'static)) -> Option<Cause>;

    /// What an error says, without what caused it, if there are better words for it than its
    /// own: with the value that the database refused, or with what can be done about it.
    #[doc(hidden)]
    fn words(&self, error: &(dyn StdError + 'static)) -> Option<String> {
        let _ = error;
        None
    }

    // From here on nobody limits the calls, so they have to fail by themselves if the database does not answer (R15). `limited` does
    // that.

    /// Makes the tables, or adds what is missing in them (R6). Does nothing if nothing is missing, so every program can call it before its
    /// first start, also while jobs are at work. `Pg`, `Mysql` and `Mongo` have a function of the same name, which says what rights it needs.
    ///
    /// ```
    /// # use batchwright::{Cx, Job, Result, memory::{Memory, MemoryTx}};
    /// use batchwright::store::Store;
    ///
    /// # async fn import<Tx: Send>(cx: Cx<Tx>) -> Result<()> { Ok(()) }
    /// /// For any database.
    /// async fn start<S: Store + Clone>(store: S) -> Result<()> {
    ///     store.prepare().await?;
    ///     println!("{}", Job::new("import-orders", "2026-12-27").run(&store, import).await?);
    ///     Ok(())
    /// }
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<()> { start(Memory::new()).await }
    /// ```
    #[doc(alias("create_tables", "migrate"))]
    fn prepare(&self) -> Fut<'_, Result<(), Error>>;

    /// What time it is for the database. All times in the tables go by its clock, which can be another one than that of this computer.
    #[doc(hidden)]
    fn now(&self) -> Fut<'_, Result<SystemTime, Error>>;

    /// Gives an open run up. Whoever works on it cannot save anything any more (R5). If this fails
    /// half way, it can be done again. [`again`](Store::again) does what is missing, too, and so does the first start in a later round.
    #[doc(alias("cancel", "give_up"))]
    fn abandon<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<(), Error>>;

    /// Begins a completed or abandoned run anew under the same key. What the earlier round
    /// wrote stays where it is (R5). There is never more than one open round, whoever else begins the run anew, starts or
    /// deletes it at the same moment.
    ///
    /// A run that has failed or was stopped is still open and does not need this. Start the job with the same key, and it goes on.
    ///
    /// The new round can be there although this fails, if the answer was lost. So look at the run before you call it
    /// once more. If the round is completed by then, another one would begin.
    #[doc(alias("rerun", "start_next_instance"))]
    fn again<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<(), Error>>;

    /// Lets an open run go on that the engine has given up: parts whose processes vanished, one after the other, can be taken again (R13), and
    /// [`max_starts`](crate::Job::max_starts) counts from now on (R37). What has gone wrong before that should be gone by then.
    ///
    /// After a single process that has died nobody needs this. The next start goes on by itself once the [`lease`](crate::Job::lease) of that
    /// one is over.
    #[doc(alias("recover", "unlock"))]
    fn unblock<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<(), Error>>;

    /// Asks all starts that work on an open run now to stop, as with [`Job::stop_on`](crate::Job::stop_on) (R29). They
    /// hear of it with their next heartbeat, after a third of a lease at most. Returns how many there are.
    ///
    /// The next start goes on with the run. So if a scheduler starts the job again by itself, stop that first.
    #[doc(alias("cancel", "interrupt", "pause"))]
    fn stop<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<u64, Error>>;

    /// Takes a step out of an open run that the program does not have any more (R4). From then on it counts as done, with what is not
    /// done inside of it, and its [`failure`](StepInfo::failure) says that it was taken out. What it has saved stays. So the run
    /// can be completed without it. A program that comes to the step all the same gets an error with this reason, and does not
    /// begin it anew.
    ///
    /// Refuses a step that is done, one that is not there, and one that somebody works on. Somebody who takes a part of it
    /// at this very moment loses that again.
    #[doc(alias = "skip_step")]
    fn drop_step<'a>(
        &'a self,
        job: &'a str,
        key: &'a str,
        step: &'a str,
    ) -> Fut<'a, Result<(), Error>>;

    /// The runs that are like this, the one that began last first.
    ///
    /// For a run that is open the numbers are added up while this call is made, over all its parts. So it takes longer if there are
    /// many: some tenths of a second for a million. A run that is completed has them already, unless 0.1.0 has completed it.
    ///
    /// ```
    /// # use batchwright::memory::Memory;
    /// use batchwright::store::{RunQuery, Store};
    /// use std::time::Duration;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> batchwright::Result<()> {
    /// # let store = Memory::new();
    /// for run in store.runs(&RunQuery::new().idle(Duration::from_secs(60 * 60))).await? {
    ///     let why = run.last_start.and_then(|start| start.failure).unwrap_or_default();
    ///     println!("nobody goes on with {} {}: {why}", run.job, run.key);
    /// }
    /// # Ok(()) }
    /// ```
    #[doc(alias("history", "list"))]
    fn runs<'a>(&'a self, query: &'a RunQuery) -> Fut<'a, Result<Vec<RunInfo>, Error>>;

    /// The run of a job with this key, or nothing if there is none. If it was begun [`again`](Store::again), this is its last round.
    ///
    /// ```
    /// # use batchwright::{Cx, Job, memory::{Memory, MemoryTx}};
    /// use batchwright::store::Store;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> batchwright::Result<()> {
    /// # let store = Memory::new();
    /// # Job::new("import-orders", "2026-12-27").run(&store, async |_: Cx<MemoryTx>| Ok(())).await?;
    /// let run = store.find("import-orders", "2026-12-27").await?.ok_or("there is no such run")?;
    /// assert_eq!(run.state, "completed");
    /// println!("{} starts, {} of them at work, {} items written", run.starts, run.at_work, run.counts.written);
    /// # Ok(()) }
    /// ```
    #[doc(alias("get", "status"))]
    fn find<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<Option<RunInfo>, Error>>;

    /// The starts of a run, the one that began last first, and `limit` at most. Each has what it has done for the
    /// [steps](StartInfo::steps) at the top, and where its time went. So this says how long a step has taken, and which start has failed at
    /// what.
    ///
    /// A start that has found the run completed is not among them, because that is not written down. One that was refused, for example
    /// because of other parameters, is. Starts of 0.1.0 have no steps.
    ///
    /// ```
    /// # use batchwright::memory::Memory;
    /// use batchwright::store::Store;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> batchwright::Result<()> {
    /// # let store = Memory::new();
    /// if let Some(run) = store.find("import-orders", "2026-12-27").await? {
    ///     for start in store.starts(run.run, 10).await? {
    ///         println!("{} on {}: {}", start.start, start.host, start.ending.as_deref().unwrap_or("at work, or vanished"));
    ///         for step in start.steps {
    ///             let took = step.seen_at.duration_since(step.began_at)?;
    ///             println!("  {}: {} written in {took:?}, {:?} of it in the source", step.step, step.counts.written, step.times.read);
    ///         }
    ///     }
    /// }
    /// # Ok(()) }
    /// ```
    #[doc(alias("attempts", "executions", "history"))]
    fn starts(&self, run: i64, limit: u32) -> Fut<'_, Result<Vec<StartInfo>, Error>>;

    /// The steps of a run in the order they were begun, also those inside of parts. Not what is only another name for one of them
    /// (R8).
    #[doc(alias = "StepExecution")]
    fn steps(&self, run: i64) -> Fut<'_, Result<Vec<StepInfo>, Error>>;

    /// The items of a run that were set aside, in the order in which that happened. Passes over the first `skip` of them, and
    /// returns `limit` at most.
    #[doc(alias("dead_letter", "skipped"))]
    fn rejects(&self, run: i64, skip: u64, limit: u32) -> Fut<'_, Result<Vec<RejectInfo>, Error>>;

    /// Deletes the runs that ended longer ago than this, with everything about them. Returns how many there were. A run that
    /// is deleted is forgotten: a start with the same key does its work again.
    ///
    /// It deletes some at a time. If it fails half way, it can be called again.
    #[doc(alias("archive", "cleanup", "purge", "retention"))]
    fn delete(&self, ended: Duration) -> Fut<'_, Result<u64, Error>>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_run_is_clean_if_nothing_was_left_out() {
        let mut run = RunInfo::default();
        (run.counts.read, run.counts.written) = (7, 7);
        assert!(run.is_clean());
        let changes: [fn(&mut RunInfo); 3] = [
            |run| run.counts.rejected = 1,
            |run| run.counts.in_doubt = 1,
            |run| run.left_out = 1,
        ];
        for change in changes {
            let mut other = run.clone();
            change(&mut other);
            assert!(!other.is_clean(), "{other:?}");
        }
    }

    /// A run on which nobody works is an open one, also if the query does not say so.
    #[test]
    fn a_store_hears_everything_that_a_query_says() {
        let second = Duration::from_secs(1);
        let (query, all) = (RunQuery::new(), RunQuery::new);
        assert_eq!((query.of_job(), query.of_key()), (None, None));
        assert_eq!((query.idle_for(), query.ended_for()), (None, None));
        assert_eq!(query.completed_for(), None);
        assert!(!query.is_open() && !query.is_unclean());
        assert_eq!(query.most(), 100);

        let query = all().job("import").open().limit(7);
        assert_eq!((query.of_job(), query.most()), (Some("import"), 7));
        assert!(query.is_open());
        assert_eq!(all().key(2027).of_key(), Some("2027"));
        let idle = all().idle(second);
        assert_eq!((idle.idle_for(), idle.is_open()), (Some(second), true));
        assert!(all().unclean().is_unclean());
        assert_eq!(all().ended_before(second).ended_for(), Some(second));
        assert_eq!(all().completed_within(second).completed_for(), Some(second));
    }

    /// A newer version can write more into a note, and into the state of a run.
    #[test]
    fn r6_what_only_a_newer_version_can_have_written_is_refused() {
        for (known, in_doubt) in [
            (json!({ "maybe": [] }), 0),
            (json!({ "maybe": [1], "settled": [2] }), 1),
            (json!({ "file": { "name": "kim", "bytes": 7 } }), 0),
        ] {
            let left = left_in_doubt(&known).expect("it is known");
            assert_eq!(left.len(), in_doubt, "{known}");
        }
        for (unknown, what) in [
            (json!({ "maybe": ["kim"], "later": 1 }), "with `later`"),
            (json!({ "settled": ["kim"] }), "without `maybe`"),
            (json!({ "maybe": "kim" }), "without `maybe`"),
            (json!(["kim"]), "without `maybe`"),
            (Value::Null, "without `maybe`"),
            (
                json!({ "file": { "name": "kim", "later": 1 } }),
                "with `later`",
            ),
            (json!({ "file": { "bytes": 1 } }), "without `name`"),
            (json!({ "file": "kim" }), "without `name`"),
            (
                json!({ "file": { "name": "kim" }, "maybe": [] }),
                "together with sent items",
            ),
        ] {
            let refused = left_in_doubt(&unknown).expect_err("nobody knows it");
            assert_eq!(refused.kind(), ErrorKind::Tables, "{unknown}");
            let refused = refused.to_string();
            assert!(
                refused.contains(what) && !refused.contains("kim"),
                "{refused}"
            );
        }
        let paused = unknown_state("paused");
        assert_eq!(paused.kind(), ErrorKind::Tables);
        assert!(paused.to_string().contains("`paused`"), "{paused}");
    }
}
