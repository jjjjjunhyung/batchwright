//! Tests whether a job goes on after a crash, at every moment. Needs the feature `testing`, which is for the tests of a program:
//!
//! ```toml
//! [dev-dependencies]
//! batchwright = { version = "1", features = ["testing"] }
//! tokio = { version = "1", features = ["macros", "rt", "test-util"] }
//! ```
//!
//! The engine does each step once, or says that it may have done it before. But it does not see what else the functions of a job do. They
//! empty a table outside of a step, or send a mail in the middle of a transaction, and all of that works until the first real crash.
//! [`at_every_crash`] has that crash in a test, and all the others:
//!
//! ```
//! use batchwright::memory::Memory;
//! use batchwright::testing::{Fake, at_every_crash};
//! use batchwright::{Job, Result, list};
//!
//! /// What the program does. Whoever starts it brings the store.
//! async fn import(store: &Memory, orders: &Fake<i64>, mails: &Fake<String>) -> Result<()> {
//!     let report = Job::new("import", "2026-12-27").run(store, async |cx| {
//!         let new = cx.step("load").read(list("orders", vec![1, 2, 3, 4, 5]));
//!         new.chunks(2).write(async |tx, rows| orders.write(tx, rows).await).await?;
//!         cx.step("mail").run(async |again| {
//!             // An earlier start may have sent it, and died before that was saved.
//!             if again && !mails.all().is_empty() {
//!                 return Ok(());
//!             }
//!             mails.send(&["there are new orders".to_string()]).await
//!         }).await?;
//!         Ok(())
//!     }).await?;
//!     println!("{report:?}");
//!     Ok(())
//! }
//!
//! # /*
//! #[tokio::test(start_paused = true)]
//! # */
//! async fn every_order_is_there_once() {
//! #   let crashes =
//!     at_every_crash(async |crash| {
//!         // Each time with everything new.
//!         let (store, orders, mails) = (Memory::new(), Fake::new(), Fake::new());
//!         crash.run(async || import(&store, &orders, &mails).await).await?;
//!         assert_eq!(orders.all(), [1, 2, 3, 4, 5]);
//!         assert_eq!(mails.all().len(), 1);
//!         Ok(())
//!     }).await;
//! #   assert_eq!(crashes, 32, "the text below says another number");
//! }
//! # #[tokio::main(flavor = "current_thread", start_paused = true)]
//! # async fn main() { every_order_is_there_once().await }
//! ```
//!
//! These are 32 crashes, and all of them together take less than a tenth of a second. On a [paused clock] no pause takes any time either.
//! If the job does not look at `again`, the test says so:
//!
//! ```text
//! assertion `left == right` failed
//!   left: 2
//!  right: 1
//!
//! This was crash 18 of 32: the process died while the function of `mail` was at work, where it waited for the 1st time.
//!   1st start: ..
//!   2nd start: the run of `import` was begun, `mail` was begun, `mail` was saved as done, the run of `import` was completed
//! `at_crash(18, ..)` in place of `at_every_crash(..)` runs this one alone.
//! ```
//!
//! [The guide](crate::guide::first_job#a-test-that-kills-it) has such a test for a program with a database.
//!
//! [paused clock]: https://docs.rs/tokio/latest/tokio/time/fn.pause.html
//!
//! # What goes wrong
//!
//! - **The process dies**: right before each call with which the job changes something in its store, right after it, when the call has worked
//!   and nobody has heard the answer, and while a function works that is told whether its work may have been done before, each time that
//!   function waits for something. Nothing of the process goes on then. Its transactions are undone by the database, and its parts
//!   stay its own until the lease is over. The test lets that happen at once, so nobody waits for it.
//! - **The database undoes a transaction** at its end, as after a deadlock, and the same process does it once more.
//! - **The process is asked to stop**, as it is each time a new version of the program is installed. So the job sees an error in the middle.
//!
//! One of these happens each time that the test is run. Then the program is started again, until it returns without an error. If it is not done
//! after ten starts, or a start never comes to its end, the test fails. Of moments that only differ in the number of a chunk or a part
//! ten are tried, so the input can be a large one. But a small one shows the same and is quicker.
//!
//! # What it finds
//!
//! | The mistake | What to do |
//! |---|---|
//! | something is changed outside of steps, such as a table that is emptied first | do it in a step. Every start does what is outside |
//! | `run(async \|_again\| ..)` for something that must not be done twice | look whether it was done, or send a key by which the receiver knows it |
//! | `if again { return Ok(()) }` | `again` says that it may have been done. It can also be half done, or not at all |
//! | the function of a `write` or a `tx` sends something | send it in a step of its own |
//! | rows are written over another connection than `tx`, or into a file | use `tx`. Nothing takes back what is written elsewhere |
//! | a number is counted in a variable, or a step leaves something in one | let the step return it, or read it from the database |
//! | a clock or a random number in the key, in the parameters or in the name of a step | take them from outside, or let a step make them |
//! | the job goes on after an error that it has not looked at | use `?`, or [`go_on_without`](Cx::go_on_without) |
//! | the function of a `tx` or a `write` takes something away that it needs the second time | let it copy that |
//!
//! A step that sends can only promise one of two things, and the test has to ask for the right one. With [`Doubt::Resend`](crate::Doubt::Resend)
//! each item arrives once or more often. With [`Doubt::Record`](crate::Doubt::Record) it arrives once or is in doubt, and then it is among the
//! [`rejects`](Store::rejects) of the run.
#![cfg_attr(feature = "postgres", doc = include_str!("testing/postgres.md"))]
#![cfg_attr(feature = "mysql", doc = include_str!("testing/mysql.md"))]
#![cfg_attr(feature = "mongodb", doc = include_str!("testing/mongodb.md"))]
//!
//! # One step, or one chunk
//!
//! [`chunks`] runs a part of a job, and ends it after so many chunks.
//!
//! # The same job with and without a database
//!
//! A job whose functions have SQL in them needs its database, in a test as well. If it gets these functions from outside, it also works in
//! memory, where a test needs no server and is much quicker:
//!
//! ```
//! use batchwright::memory::{Memory, MemoryTx};
//! use batchwright::store::Store;
//! use batchwright::testing::{Fake, at_every_crash};
//! use batchwright::{Cx, Job, Result, list};
//!
//! /// The program calls it with its store and a function that has the type of `async fn insert(tx: &mut PgTx, rows: &[i64]) -> Result<()>`.
//! async fn import<S: Store + Clone>(
//!     store: &S,
//!     insert: impl AsyncFn(&mut S::Tx, &[i64]) -> Result<()>,
//! ) -> Result<()> {
//!     let report = Job::new("import", "2026-12-27").run(store, async |cx: Cx<S::Tx>| {
//!         let new = cx.step("load").read(list("orders", vec![1, 2, 3, 4, 5]));
//!         new.chunks(2).write(async |tx, rows| insert(tx, rows).await).await?;
//!         Ok(())
//!     }).await?;
//!     println!("{report:?}");
//!     Ok(())
//! }
//!
//! # #[tokio::main(flavor = "current_thread", start_paused = true)]
//! # async fn main() {
//! at_every_crash(async |crash| {
//!     let (store, orders) = (Memory::new(), Fake::new());
//!     let insert = async |tx: &mut MemoryTx, rows: &[i64]| orders.write(tx, rows).await;
//!     crash.run(async || import(&store, insert).await).await?;
//!     assert_eq!(orders.all(), [1, 2, 3, 4, 5]);
//!     Ok(())
//! }).await;
//! # }
//! ```
//!
//! # What it cannot see
//!
//! - What is no part of the process here, but would be gone with a real one: a `static`, and what the test has made outside of the
//!   program. A connection of a pool that the program does not make itself keeps its session, with the locks that belong to that.
//! - What a `Drop` of the program does. The functions are dropped when the process dies, and a file that is deleted by that stays after a real
//!   crash.
//! - Tasks and threads that the program has made itself, such as with `tokio::spawn`. They go on.
//! - A crash in the middle of a function that does not wait for anything. So let what stands for the outside wait for a moment after each
//!   thing that it does, as [`Fake::send`] does.
//! - A process that was only frozen and goes on, while another one has taken over. What a [`run`](crate::Step::run) does then can be done by both at
//!   the same time, and no job can keep that from happening.

mod act;
mod case;
mod fake;
mod process;
mod watched;

use crate::error::{BoxError, Error, ErrorKind, Result, chain};
use crate::shared::random;
use crate::store::{RunInfo, Store};
use crate::{Cx, Job};
use case::{Case, Plan, Trouble};
pub use fake::Fake;
use futures_util::FutureExt;
pub(crate) use process::{Process, begins, belongs_to};
use serde::{Serialize, de::DeserializeOwned};
use std::any::Any;
use std::fmt;
use std::panic::{AssertUnwindSafe, resume_unwind};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::time::sleep;

/// How often a program is started until its job has to be done.
const STARTS: usize = 10;

/// Something that goes wrong while a program works, and when it does. [`at_every_crash`] gives one to the test each time.
///
/// As a text it says what that is, such as ``the process died right after the 3rd chunk of `load` was saved``. If several parts are worked on
/// at the same moment, another one of them can be the first to come there, and then a test that fails names that one.
#[must_use = "nothing is tested until `run` is called and awaited"]
pub struct Crash {
    number: usize,
    case: Arc<Case>,
    /// How long a start may take.
    limit: Duration,
}

impl fmt::Display for Crash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Not when it has really come about, because somebody may use this as a name that has to stay the same.
        match &self.case.plan {
            Plan::Trouble(trouble) => trouble.fmt(f),
            _ => f.write_str("nothing went wrong"),
        }
    }
}

impl fmt::Debug for Crash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Crash({}: {self})", self.number)
    }
}

impl Crash {
    /// Starts a program, and starts it again until it returns without an error. Returns what it has returned then. Once in all this time
    /// something goes wrong.
    ///
    /// The program is what `main` does: it can connect to the database, work out the parameters, and start one job or several. All that
    /// it makes goes away if the process dies, and the next start makes it anew. What has to stay, such as the store or a [`Fake`], is made by
    /// the test before that.
    ///
    /// A job is seen if the program starts it with [`run`](Job::run) or with [`spawn`](Job::spawn). The latter needs a clock that is not paused.
    ///
    /// For a second process start the program once more beside this one. That one lives on, and takes over if the first one dies:
    ///
    /// ```
    /// # use batchwright::memory::Memory;
    /// # use batchwright::testing::{Fake, at_every_crash};
    /// # use batchwright::{Job, Result, list};
    /// # async fn import(store: &Memory, orders: &Fake<i64>) -> Result<()> {
    /// #     let job = Job::new("import", 1);
    /// #     let _report = job.run(store, async |cx| {
    /// #         let new = cx.step("load").read(list("orders", vec![1, 2, 3, 4, 5]));
    /// #         new.chunks(2).write(async |tx, rows| orders.write(tx, rows).await).await?;
    /// #         Ok(())
    /// #     }).await?;
    /// #     Ok(())
    /// # }
    /// # #[tokio::main(flavor = "current_thread", start_paused = true)]
    /// # async fn main() {
    /// at_every_crash(async |crash| {
    ///     let (store, orders) = (Memory::new(), Fake::new());
    ///     let dies = crash.run(async || import(&store, &orders).await);
    ///     tokio::try_join!(dies, import(&store, &orders))?;
    ///     assert_eq!(orders.all(), [1, 2, 3, 4, 5]);
    ///     Ok(())
    /// }).await;
    /// # }
    /// ```
    ///
    /// Fails if the program is not done after ten starts, if one of them takes far longer than the others, and if there was nothing to
    /// do because the run was completed before.
    pub async fn run<T, E>(&self, program: impl AsyncFn() -> Result<T, E>) -> Result<T>
    where
        E: Into<BoxError>,
    {
        let mut last: Option<BoxError> = None;
        for _ in 0..STARTS {
            self.case.starts();
            let process = Process::new(Arc::clone(&self.case));
            let began = Instant::now();
            let ended = tokio::select! {
                biased;
                ended = process.live(program()) => ended,
                () = is_over(self.limit) => {
                    let what = format!("the program has not come to its end within {:?}", self.limit);
                    return Err(Error::new(ErrorKind::Stalled, what).into());
                }
            };
            self.case.took(began.elapsed());
            match ended {
                Some(Ok(_)) if self.case.is_idle() => return Err(self.nothing_to_do().into()),
                Some(Ok(value)) => return Ok(value),
                Some(Err(error)) => last = Some(error.into()),
                None => last = None,
            }
        }
        let what = format!("the program was started {STARTS} times, and its job is not done");
        let error = Error::new(ErrorKind::Unfinished, what);
        Err(match last {
            Some(last) => error.because(last).into(),
            None => error.into(),
        })
    }

    /// Another number for each crash, and 0 if nothing goes wrong. It is for the key of the run if several crashes share a database.
    /// [`at_crash`] takes the same number.
    pub fn number(&self) -> usize {
        self.number
    }

    fn nothing_to_do(&self) -> Error {
        let what = match self.case.jobs() {
            (true, _) => {
                "the run was completed before, so the job had nothing to do. Each time the test is run it needs another run: make a new \
                 store in it, or take `crash.number()` for the key"
            }
            (false, _) => {
                "the program has not started a job that can be seen here. It has to do so itself, with `run` or `spawn` of `Job`, and \
                 not in a task that it makes with `tokio::spawn`"
            }
        };
        Error::new(ErrorKind::Misuse, what)
    }
}

/// Runs a test again and again, and each time something else goes wrong in it. See the [module](self) for what that is, and for an example.
///
/// The first time nothing goes wrong, and it notes at which moments something can. Returns how many crashes there were then. Panics at the
/// first one after which the test does not pass, and says which one it was.
///
/// The test gets a [`Crash`], hands its program to [`run`](Crash::run) of that, and looks at what is there when this comes back. It makes its store
/// anew each time, or starts another run, and everything else that the program changes as well.
#[doc(alias("chaos", "fault_injection", "kill"))]
pub async fn at_every_crash(test: impl AsyncFn(Crash) -> Result<()>) -> usize {
    let (troubles, limit) = without_a_crash(&test).await;
    let (all, mut crashes) = (troubles.len(), 0);
    for (number, trouble) in (1..).zip(troubles) {
        let (case, failed) = attempt(&test, number, Plan::Trouble(trouble), limit).await;
        crashes += usize::from(case.trouble().is_some());
        if let Some(failed) = failed {
            let alone = format!(
                "`at_crash({number}, ..)` in place of `at_every_crash(..)` runs this one alone."
            );
            fails(failed, &format!("{}\n{alone}", says(number, all, &case)));
        }
    }
    crashes
}

/// Runs a test as [`at_every_crash`] does, but only without a crash and with the one that has this number. It is for a look at one that the
/// test does not survive, with a debugger or with more output. In the log of the engine is a line where it happens.
///
/// The numbers can be others as soon as the job does something else, or with another version of this crate.
pub async fn at_crash(number: usize, test: impl AsyncFn(Crash) -> Result<()>) {
    let (troubles, limit) = without_a_crash(&test).await;
    let all = troubles.len();
    let Some(trouble) = number
        .checked_sub(1)
        .and_then(|at| troubles.into_iter().nth(at))
    else {
        let why = format!("there are {all} crashes in this test, and none has the number {number}");
        fails(Failed::Said(why), "");
    };
    let (case, failed) = attempt(&test, number, Plan::Trouble(trouble), limit).await;
    let what = says(number, all, &case);
    match failed {
        Some(failed) => fails(failed, &what),
        None => println!("{what}"),
    }
}

/// Everything that can go wrong in this test, and how long a start may take.
async fn without_a_crash(test: &impl AsyncFn(Crash) -> Result<()>) -> (Vec<Trouble>, Duration) {
    // On a paused clock only what the program computes takes any time.
    let usual = Duration::from_secs(if is_paused() { 10 } else { 60 });
    let (case, failed) = attempt(test, 0, Plan::Nothing, usual * 10).await;
    if let Some(failed) = failed {
        let mut what = "This was without any crash.".to_string();
        if is_paused() && case.jobs() != (true, false) {
            what += " The clock of this test is paused (`start_paused`). A database does not go together with that: as soon as somebody waits \
                     for an answer, all time limits are over.";
        }
        fails(failed, &what);
    }
    let troubles = case.troubles();
    if troubles.is_empty() {
        let why = "the test has not started a program. It has to call `run` of the crash that it gets, and to await that";
        fails(Failed::Said(why.into()), "");
    }
    (troubles, usual.max(case.longest() * 20))
}

/// Whether the clock of tokio stands still while the program works, and goes on at once when it waits.
fn is_paused() -> bool {
    let before = tokio::time::Instant::now();
    std::thread::sleep(Duration::from_millis(1));
    before.elapsed().is_zero()
}

/// Waits until this time is over, by a clock that nobody can pause. On a paused one it looks each time that so much has passed there.
async fn is_over(limit: Duration) {
    let began = Instant::now();
    while began.elapsed() < limit {
        sleep(limit).await;
    }
}

/// Why a test has failed.
enum Failed {
    /// It has returned this error.
    Said(String),
    /// It has panicked, and that was shown already.
    Shown(String),
}

/// Runs the test once.
async fn attempt(
    test: &impl AsyncFn(Crash) -> Result<()>,
    number: usize,
    plan: Plan,
    limit: Duration,
) -> (Arc<Case>, Option<Failed>) {
    let case = Arc::new(Case::new(plan));
    let crash = Crash {
        number,
        case: Arc::clone(&case),
        limit,
    };
    let tested = AssertUnwindSafe(test(crash)).catch_unwind();
    let failed = match Box::pin(tested).await {
        Ok(Ok(())) => None,
        Ok(Err(error)) => Some(Failed::Said(chain(&*error, |_| None))),
        Err(panic) => Some(Failed::Shown(message(&*panic))),
    };
    (case, failed)
}

fn message(panic: &(dyn Any + Send)) -> String {
    let text = panic.downcast_ref::<String>().map(String::as_str);
    let text = text.or_else(|| panic.downcast_ref::<&str>().copied());
    text.unwrap_or("a panic without a text").into()
}

/// What has happened in a case.
fn says(number: usize, of: usize, case: &Case) -> String {
    let what = match case.trouble() {
        Some(trouble) => format!(": {trouble}."),
        None => {
            ", but the job has done something else than before, and has not come to that moment."
                .into()
        }
    };
    format!("This was crash {number} of {of}{what}\n{}", case.story())
}

/// Ends the test. Not with `panic!`, which would name a line in this file.
fn fails(failed: Failed, what: &str) -> ! {
    let with_all = |why: &str| format!("{why}\n\n{what}").trim_end().to_string();
    let all = match failed {
        Failed::Said(why) => {
            eprintln!("\n{}", with_all(&why));
            with_all(&why)
        }
        Failed::Shown(why) => {
            eprintln!("\n{what}");
            with_all(&why)
        }
    };
    resume_unwind(Box::new(all))
}

/// Runs a step or a few in a run of their own, and ends that after so many chunks. So one chunk can be tested, on the database that the
/// job uses:
///
/// ```
/// use batchwright::memory::{Memory, MemoryTx};
/// use batchwright::store::Store;
/// use batchwright::testing::{Fake, chunks};
/// use batchwright::{Cx, Result, list};
///
/// async fn load(cx: &Cx<MemoryTx>, prices: &Fake<i64>) -> Result<()> {
///     let new = cx.step("load").read(list("prices", vec!["5", "7", "free", "9", "11"]));
///     let new = new.chunks(3).max_rejects(10).map(async |price| Ok(price.parse::<i64>()?));
///     new.write(async |tx, new| prices.write(tx, new).await).await?;
///     Ok(())
/// }
///
/// # /*
/// #[tokio::test(start_paused = true)]
/// # */
/// async fn what_is_no_number_is_set_aside() -> Result<()> {
///     let (store, prices) = (Memory::new(), Fake::new());
///     let run = chunks(&store, 1, async |cx| load(&cx, &prices).await).await?;
///     assert_eq!(prices.all(), [5, 7]);
///     assert_eq!((run.counts.read, run.counts.written, run.counts.rejected), (3, 2, 1));
///     let rejects = store.rejects(run.run, 0, 10).await?;
///     assert_eq!(rejects[0].reason, "invalid digit found in string");
///     Ok(())
/// }
/// # #[tokio::main(flavor = "current_thread", start_paused = true)]
/// # async fn main() -> Result<()> { what_is_no_number_is_set_aside().await }
/// ```
///
/// Returns the run as it is then. If the work was done before, it is completed, and otherwise it is given up, because nobody goes on with it. A
/// chunk is one that is written or sent, in any of the steps and parts. A `run` and a `tx` are no chunks. To test a whole step start it
/// as a job of its own, with a [`Memory`](crate::memory::Memory) or with the database.
///
/// After the last chunk the process dies, as it does in [`at_every_crash`], so nothing else of the work is saved. An error of the work comes back,
/// and so does one of the kind `Misuse` for 0 chunks.
#[doc(alias = "start_step")]
pub async fn chunks<S, T, W>(store: &S, chunks: u64, work: W) -> Result<RunInfo, Error>
where
    S: Store + Clone,
    T: Serialize + DeserializeOwned,
    W: AsyncFnOnce(Cx<S::Tx>) -> Result<T>,
{
    if chunks == 0 {
        let what = "`chunks(.., 0, ..)` would end the run before it has done anything";
        return Err(Error::new(ErrorKind::Misuse, what));
    }
    let (job, key) = ("batchwright::testing::chunks", random().to_string());
    let process = Process::new(Arc::new(Case::new(Plan::Chunks(chunks))));
    let ended = process.live(Job::new(job, &key).run(store, work)).await;
    if !matches!(ended, Some(Ok(_))) {
        // Nobody else would end what the other parts have begun. MongoDB keeps their locks for a minute.
        let given_up = store.abandon(job, &key).await;
        ended.transpose()?;
        given_up?;
    }
    let run = store.find(job, &key).await?;
    run.ok_or_else(|| Error::new(ErrorKind::Database, "the run is not there any more"))
}
