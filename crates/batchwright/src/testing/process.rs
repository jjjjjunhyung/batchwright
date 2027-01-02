//! A process inside of a test. It can die, and then nothing goes on that it has begun.

use super::act::Act;
use super::case::{Case, Goes};
use super::watched::Watched;
use crate::error::{Error, ErrorKind, Result};
use crate::memory::MemoryTx;
use crate::shared::{Dice, Flag, Shared, lock};
use crate::store::Fut;
use futures_util::stream::{FuturesUnordered, StreamExt};
use std::any::TypeId;
use std::future::{pending, poll_fn};
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;
use tokio::task::yield_now;
use tokio::time::sleep;

tokio::task_local! {
    /// The process that a task belongs to. So a program is tested as it is: nobody has to hand anything to its jobs.
    static HERE: Arc<Process>;
}

pub(crate) struct Process {
    pub(super) case: Arc<Case>,
    died: Flag,
    /// Its program has gone away, with everything that belonged to it.
    gone: Flag,
    /// How many answers of a store the program waits for.
    asked: AtomicUsize,
    jobs: Mutex<Vec<Started>>,
}

/// A job that the program has started.
struct Started {
    store: Arc<dyn Leases>,
    stop: Arc<Flag>,
}

/// What a process leaves in the database.
pub(super) trait Leases: Send + Sync {
    /// Nobody renews its leases any more, so they run out. This lets it happen now. Returns whether there can be one.
    fn run_out(&self) -> Fut<'_, bool>;
}

impl Process {
    pub(super) fn new(case: Arc<Case>) -> Arc<Self> {
        Arc::new(Process {
            case,
            died: Flag::default(),
            gone: Flag::default(),
            asked: AtomicUsize::new(0),
            jobs: Mutex::default(),
        })
    }

    /// The one that the caller belongs to, if it is in a test.
    pub(crate) fn here() -> Option<Arc<Self>> {
        HERE.try_with(Arc::clone).ok()
    }

    /// Runs a program. Returns nothing if the process dies, once all is as it would be some time later.
    pub(super) async fn live<T>(self: &Arc<Self>, program: impl Future<Output = T>) -> Option<T> {
        let ended = self.work(program).await;
        // A process also ends with its program. Then a job in a thread of its own is cut off if nobody has waited for it.
        self.died.set();
        self.gone.set();
        self.all_answers().await;
        let jobs = std::mem::take(&mut *lock(&self.jobs));
        let mut has_leases = false;
        for job in jobs {
            has_leases |= job.store.run_out().await;
        }
        if has_leases {
            // By then they are over, also by a clock that only counts milliseconds.
            sleep(Duration::from_millis(3)).await;
        }
        ended
    }

    /// The same for a job that has a thread of its own, or for the program without what comes after its death.
    async fn work<T>(self: &Arc<Self>, program: impl Future<Output = T>) -> Option<T> {
        // tokio interrupts a task that has done so much. This begins the count anew, so that a case takes the same way each time.
        yield_now().await;
        // It is dropped here, before anybody hears that the process has died. A job is large, so it is on the heap.
        let mut program = Box::pin(HERE.scope(Arc::clone(self), program));
        let works = poll_fn(|cx| {
            let polled = program.as_mut().poll(cx);
            let waits = polled.is_pending() && self.asked.load(SeqCst) == 0;
            if waits && self.case.waits() == Goes::Dies {
                self.died.set();
            }
            match self.died.is_set() {
                true => Poll::Ready(None),
                false => polled.map(Some),
            }
        });
        // This asks the program only after it was woken. Otherwise it would seem to wait once more whenever something beside it happens.
        let mut works = FuturesUnordered::from_iter([works]);
        tokio::select! {
            biased;
            () = self.died.wait() => None,
            ended = works.next() => ended?,
        }
    }

    /// Waits until the stores have answered everything that was asked. What was asked for last can take effect after the death, such as
    /// the wish for another part.
    pub(super) async fn all_answers(&self) {
        for pause in 1..50 {
            if self.asked.load(SeqCst) == 0 {
                return;
            }
            sleep(Duration::from_millis(pause)).await;
        }
    }

    pub(super) fn has_died(&self) -> bool {
        self.died.is_set()
    }

    /// Waits until nothing is left of the program.
    pub(super) async fn is_gone(&self) {
        self.gone.wait().await;
    }

    /// Lets happen what is planned. In a dead process this never ends, and so nothing comes after it.
    pub(super) async fn meets(&self, goes: Goes) -> Goes {
        match goes {
            Goes::Dies => self.died.set(),
            Goes::Stops => lock(&self.jobs).iter().for_each(|job| job.stop.set()),
            Goes::On | Goes::Undoes => {}
        }
        if self.has_died() {
            pending::<()>().await;
        }
        goes
    }

    /// Asks a store. Nobody hears the answer if the process has died meanwhile.
    pub(super) async fn asks<T>(&self, call: impl Future<Output = T>) -> T {
        self.meets(Goes::On).await;
        let answer = {
            let _asked = Asked::new(&self.asked);
            call.await
        };
        self.meets(Goes::On).await;
        answer
    }

    /// The same for a call that changes something. The answer says whether it has.
    pub(super) async fn does<T>(
        &self,
        act: Act,
        call: impl Future<Output = Result<T>>,
        has_done: impl FnOnce(&T) -> bool,
    ) -> Result<T> {
        self.meets(self.case.before(&act)).await;
        let answer = self.asks(call).await;
        if answer.as_ref().is_ok_and(has_done) {
            self.meets(self.case.after(&act)).await;
        } else {
            self.case.was_nothing(&act);
        }
        answer
    }
}

/// Counts for as long as an answer is waited for.
struct Asked<'a>(&'a AtomicUsize);

impl<'a> Asked<'a> {
    fn new(asked: &'a AtomicUsize) -> Self {
        asked.fetch_add(1, SeqCst);
        Asked(asked)
    }
}

impl Drop for Asked<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, SeqCst);
    }
}

/// A start begins. If it is in a test, its calls go through the process of that.
pub(crate) fn begins<Tx: Send + 'static>(shared: &mut Shared<Tx>) {
    let Some(process) = Process::here() else {
        return;
    };
    let in_database = TypeId::of::<Tx>() != TypeId::of::<MemoryTx>();
    process.case.has_job(in_database);
    let store = Arc::new(Watched::new(shared, Arc::clone(&process)));
    lock(&process.jobs).push(Started {
        store: store.clone(),
        stop: Arc::clone(&shared.stop),
    });
    shared.store = store;
    // So that the random part of a pause is the same each time.
    shared.dice = Dice::new(Some(1));
}

/// Runs a job that gets a thread of its own. It belongs to the process that has started it, and dies with that.
pub(crate) async fn belongs_to<T>(
    process: Option<Arc<Process>>,
    job: impl Future<Output = Result<T, Error>>,
) -> Result<T, Error> {
    let Some(process) = process else {
        return job.await;
    };
    let ended = process.work(job).await;
    // Nobody hears of it.
    ended.unwrap_or_else(|| Err(Error::new(ErrorKind::Lost, "the process has died")))
}
