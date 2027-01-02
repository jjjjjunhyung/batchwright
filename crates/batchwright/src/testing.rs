//! Tests whether a job goes on after a crash, at every moment. Needs the feature `testing`.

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

/// Something that goes wrong while a job works, and the moment at which it does.
///
/// As a text it says what that is, such as "the process died right after the 3rd chunk of `load` was saved". [`at_every_crash`] makes them.
#[must_use = "nothing is tested until `run` is called and awaited"]
pub struct Crash {
    number: usize,
    case: Arc<Case>,
    /// How long a start may take.
    limit: Duration,
}

impl fmt::Display for Crash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.case.trouble() {
            Some(trouble) => trouble.fmt(f),
            None => f.write_str("nothing went wrong"),
        }
    }
}

impl fmt::Debug for Crash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Crash({}: {self})", self.number)
    }
}

impl Crash {
    /// Starts a program, and starts it again until it returns without an error. Returns what it has returned then. Once in all this
    /// time something goes wrong.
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

    /// Another one in each case, for the key of the run. 0 if nothing goes wrong. [`at_crash`] takes the same.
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

/// Runs a test again and again, and each time something else goes wrong in it.
pub async fn at_every_crash(test: impl AsyncFn(Crash) -> Result<()>) -> usize {
    let (troubles, limit) = without_a_crash(&test).await;
    let all = troubles.len();
    for (number, trouble) in (1..).zip(troubles) {
        let (case, failed) = attempt(&test, number, Plan::Trouble(trouble), limit).await;
        if let Some(failed) = failed {
            let alone = format!(
                "`at_crash({number}, ..)` in place of `at_every_crash(..)` runs this one alone."
            );
            fails(&failed, &format!("{}\n{alone}", says(number, all, &case)));
        }
    }
    all
}

/// Runs a test as [`at_every_crash`] does, but only with the crash that has this number there.
pub async fn at_crash(number: usize, test: impl AsyncFn(Crash) -> Result<()>) {
    let (troubles, limit) = without_a_crash(&test).await;
    let all = troubles.len();
    let Some(trouble) = number
        .checked_sub(1)
        .and_then(|at| troubles.into_iter().nth(at))
    else {
        panic!("there are {all} crashes in this test, and none has the number {number}");
    };
    let (case, failed) = attempt(&test, number, Plan::Trouble(trouble), limit).await;
    let what = says(number, all, &case);
    match failed {
        Some(failed) => fails(&failed, &what),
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
        fails(&failed, &what);
    }
    let troubles = case.troubles();
    if troubles.is_empty() {
        let why = "the test has not started a program. It has to call `run` of the crash that it gets, and to await that";
        fails(&Failed::Said(why.into()), "");
    }
    (troubles, usual.max(case.longest() * 20))
}

/// Whether the clock of tokio stands still while the program works, and goes on at once when it waits.
fn is_paused() -> bool {
    let before = tokio::time::Instant::now();
    std::thread::sleep(Duration::from_millis(1));
    before.elapsed().is_zero()
}

/// Waits until this time is over, by a clock that nobody can pause.
async fn is_over(limit: Duration) {
    let began = Instant::now();
    while began.elapsed() < limit {
        sleep(Duration::from_secs(1)).await;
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
    let trouble = case
        .trouble()
        .map_or_else(String::new, |trouble| trouble.to_string());
    format!(
        "This was crash {number} of {of}: {trouble}.\n{}",
        case.story()
    )
}

/// Ends the test. Not with `panic!`, which would name a line in this file.
fn fails(failed: &Failed, what: &str) -> ! {
    let (Failed::Said(why) | Failed::Shown(why)) = failed;
    let all = format!("{why}\n\n{what}");
    let all = all.trim_start();
    match failed {
        Failed::Said(_) => eprintln!("\n{all}"),
        Failed::Shown(_) => eprintln!("\n{what}"),
    }
    resume_unwind(Box::new(all.to_string()))
}

/// Runs a step or a few in a run of their own, and ends that after so many chunks.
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
    let run = Job::new(job, &key).run(store, work);
    if let Some(ended) = process.live(run).await {
        let _report = ended?;
    }
    let run = store.find(job, &key).await?;
    run.ok_or_else(|| Error::new(ErrorKind::Database, "the run is not there any more"))
}
