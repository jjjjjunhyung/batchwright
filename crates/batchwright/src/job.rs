//! Runs, from one start to the next.

use crate::error::{Error, ErrorKind, Result};
use crate::json::{checked, stored};
use crate::shared::{
    Dice, JobAtWork, Mask, Pauses, Settings, Shared, beat, names, pause, refused, stopped,
    unavailable,
};
use crate::step::{Cx, INSIDE};
use crate::steps::StepReport;
use crate::store::{Cause, Ending, Fut, HUNDRED_YEARS, Opened, RunState, Store};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::error::Error as _;
use std::fmt;
use std::ops::RangeInclusive;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::task::AbortHandle;
use tokio::time::{Instant, sleep_until, timeout};
use tracing::{Instrument, error_span, info};

/// A job and the key of the run, with everything that can be set for a start.
#[must_use = "a job does nothing until `run` is called and awaited"]
pub struct Job {
    name: String,
    key: String,
    params: Result<Value, serde_json::Error>,
    settings: Settings,
    alone: bool,
    mask: Option<Mask>,
    stop: Option<Pin<Box<dyn Future<Output = ()> + Send>>>,
    seed: Option<u64>,
}

impl fmt::Debug for Job {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Job {
            name,
            key,
            params,
            settings,
            ..
        } = self;
        let mut all = f.debug_struct("Job");
        all.field("name", name)
            .field("key", key)
            .field("params", params)
            .field("settings", settings);
        all.finish_non_exhaustive()
    }
}

/// How a run ended.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
#[must_use = "a run also completes with items that were set aside or are in doubt, so look at the counts of its steps"]
pub struct Report<T> {
    /// The number of the run, as it is in the tables.
    pub run: i64,
    /// What the job function returned.
    pub value: T,
    /// Whether the run was completed before this start, which then did nothing.
    pub already_completed: bool,
    /// The steps the program came to. If the run was completed before, the steps of the run without those inside of parts.
    pub steps: Vec<StepReport>,
    /// How long this start took.
    pub elapsed: Duration,
}

impl Job {
    /// The run of a job for one key.
    ///
    /// The key says what the run is for: a date, a file, a number. Starting the same job with
    /// the same key again carries the run on, or does nothing if it is completed. Another key
    /// is another run.
    pub fn new(name: impl Into<String>, key: impl fmt::Display) -> Self {
        let settings = Settings {
            lease: Duration::from_secs(30),
            patience: Duration::from_secs(120),
            pauses: Pauses::USUAL,
            stall_limit: Duration::from_secs(3600),
        };
        Job {
            name: name.into(),
            key: key.to_string(),
            params: Ok(Value::Null),
            settings,
            alone: false,
            mask: None,
            stop: None,
            seed: None,
        }
    }

    /// Refuses to work on the run beside another process. Without this a start joins one that is at work, and they share the
    /// parts (R2).
    ///
    /// If another process is at work, the start ends with an error of the kind [`Running`](ErrorKind::Running). This can take
    /// a third of the [`lease`](Self::lease), because the other one can also be dead: only once it is heard of again,
    /// that is certain. If it is not, this start goes on when the lease is over, as always.
    ///
    /// It counts for this start only. One that is started later without this joins it. A process that stood still for longer than
    /// its lease counts as dead, and when it goes on it works beside this one.
    pub fn alone(mut self) -> Self {
        self.alone = true;
        self
    }

    /// Changes every text about an error before it is stored in the tables or logged. The text can have data of an item in it, such
    /// as the value that a database refuses.
    ///
    /// The error that [`run`](Self::run) returns stays as it is.
    ///
    /// ```no_run
    /// # use batchwright::Job;
    /// let job = Job::new("import", "2026-12-27").mask(|_| "see the log of the service".into());
    /// ```
    pub fn mask(mut self, mask: impl Fn(&str) -> String + Send + Sync + 'static) -> Self {
        self.mask = Some(Arc::new(mask));
        self
    }

    /// Everything else that changes what the run does. A start with other parameters than the
    /// first one is refused, because half of the work would be done with each. So is one with a value
    /// that JSON cannot bring back, such as an infinite number (R3).
    ///
    /// A field that is new in the program also makes them others. For the runs that are open at
    /// that moment, leave it out as long as it has its default
    /// (`#[serde(skip_serializing_if = "..")]`).
    pub fn params(mut self, params: &impl Serialize) -> Self {
        self.params = checked(params);
        self
    }

    /// How long a process counts as alive after it was last heard of. When it has died, others
    /// wait for this long until they take over. 30 seconds unless set, and at least one.
    ///
    /// If processes die one after the other before a part has saved anything, others wait twice as long each time. After the
    /// fifth the part is left alone until somebody calls [`unblock`](crate::store::Store::unblock) (R13).
    ///
    /// Two limits depend on it. One call of the engine to the database takes no longer. And a
    /// transaction that a function of the job was given does not wait for longer between two of
    /// its statements, or the database ends it.
    ///
    /// The process has to come to renewing its leases. If a function computes for longer than
    /// this without waiting for anything, the program needs a runtime with more than one thread.
    pub fn lease(mut self, lease: Duration) -> Self {
        self.settings.lease = lease;
        self
    }

    /// How long to try again when the database cannot be reached, when a transaction lost
    /// against another one, or after a [`passing`](crate::passing) error. 2 minutes unless set. A
    /// start whose database stays away for longer ends with an error of the kind [`Unavailable`](ErrorKind::Unavailable).
    ///
    /// How long the [`pauses`](Self::pauses) between two tries are is another setting.
    pub fn patience(mut self, patience: Duration) -> Self {
        self.settings.patience = patience;
        self
    }

    /// How long to wait before a function of the job is called again that has returned a [`passing`](crate::passing) error. From
    /// 0.2 seconds on, each pause is four times as long as the one before, up to 30 seconds, unless this says something
    /// else. A random part comes on top of each, a quarter of it at most, so that not all who wait for the same service come back at the
    /// same moment.
    ///
    /// With these pauses [five tries](crate::Reading::tries) take 17 seconds, so that a service can be away for ten. If a
    /// service needs longer to come back, begin with longer ones:
    ///
    /// ```no_run
    /// # use batchwright::Job;
    /// # use std::time::Duration;
    /// let pauses = Duration::from_secs(2)..=Duration::from_secs(120);
    /// let job = Job::new("import", "2026-12-27").pauses(pauses); // 2, 8, 32, 120, 120 and so on
    /// ```
    ///
    /// The first one is not zero, and the longest one is an hour at most. What the database says passes, such as a deadlock, is not
    /// about this: that is tried again after 10 milliseconds, and after 5 seconds at most.
    pub fn pauses(mut self, pauses: RangeInclusive<Duration>) -> Self {
        self.settings.pauses = Pauses::new(pauses);
        self
    }

    /// The random numbers of this start begin with this one, so that a test comes out the same way each time.
    #[doc(hidden)]
    pub fn seed(mut self, seed: u64) -> Self {
        self.seed = Some(seed);
        self
    }

    /// How long a part may go on without saving anything before its step fails. An hour
    /// unless set.
    ///
    /// Without a limit, a call that never returns would keep the job from ending for ever. If the server of the
    /// database vanishes, a function that works in a transaction is cut off much sooner, and called again: as soon as
    /// a server answers that does not have this transaction. One that has a connection of its own can wait for many
    /// minutes, unless it gives its queries a time limit.
    pub fn stall_limit(mut self, limit: Duration) -> Self {
        self.settings.stall_limit = limit;
        self
    }

    /// Stops the start when this future is ready, for example when the process gets a
    /// signal to end.
    ///
    /// The chunks that are being worked on are finished, and [`run`](Self::run) returns an
    /// error of the kind [`Stopped`](ErrorKind::Stopped). The next start goes on at once. A
    /// process that is just killed leaves the next one waiting for its [`lease`](Self::lease).
    ///
    /// Whoever kills the process some time after the signal has to leave enough of it: for a
    /// chunk, and for half a lease if steps run side by side. Kubernetes waits for 30 seconds
    /// unless set. A [`run`](crate::Step::run) that takes longer can look at
    /// [`Cx::stopping`](crate::Cx::stopping).
    ///
    /// ```no_run
    /// # use batchwright::Job;
    /// # #[cfg(unix)] fn job() -> std::io::Result<Job> {
    /// use tokio::signal::unix::{SignalKind, signal};
    ///
    /// let mut end = signal(SignalKind::terminate())?; // what Kubernetes sends
    /// let job = Job::new("import", "2026-12-27").stop_on(async move {
    ///     end.recv().await;
    /// });
    /// # Ok(job) }
    /// ```
    pub fn stop_on(mut self, signal: impl Future<Output = ()> + Send + 'static) -> Self {
        self.stop = Some(Box::pin(signal));
        self
    }

    /// Begins the run, carries it on, or joins the processes that work on it.
    ///
    /// The job function is called in every start that finds the run not completed. Code in
    /// it that is outside of steps runs every time, also in a process that joins while another one works. So it must
    /// not change anything: one that cleans up there deletes what the other has just written (R7).
    ///
    /// When the function returns, the work on the run ends here: a step that it has left to a task of its own is cut
    /// off, and is not done.
    ///
    /// In a program that does other things as well, see [`spawn`](Self::spawn).
    pub async fn run<S, T, W>(self, store: &S, work: W) -> Result<Report<T>, Error>
    where
        S: Store + Clone,
        T: Serialize + DeserializeOwned,
        W: AsyncFnOnce(Cx<S::Tx>) -> Result<T>,
    {
        // On this level, because a program that only logs warnings has to hear which job they are about.
        let span = error_span!("job", name = self.name, key = self.key);
        self.run_here(store, work).instrument(span).await
    }

    /// The same beside other things, such as the work of a server. The job gets a thread of its own, and works in the runtime
    /// that this is called in.
    ///
    /// `tokio::spawn` would refuse most jobs, because the compiler does not see that their closures may be moved
    /// (<https://github.com/rust-lang/rust/issues/110338>).
    ///
    /// Before the program ends, it has to [`stop`](Spawned::stop) the job and wait for it. Otherwise the job is cut off, and the
    /// next start waits for the [`lease`](Self::lease) of this one, as after a crash.
    ///
    /// In a test with a paused clock, time goes by while the job works, so it can run into its time limits. [`run`](Self::run) does not
    /// have that.
    ///
    /// ```no_run
    /// # use batchwright::{Cx, Job, Result, store::Store};
    /// # async fn import<Tx: Send>(cx: Cx<Tx>, file: &str) -> Result<()> { Ok(()) }
    /// # async fn serve() {}
    /// # async fn program(store: impl Store + Clone) -> Result<()> {
    /// let job = Job::new("import", "2026-12-27");
    /// let job = job.spawn(&store, async |cx| import(cx, "orders.csv").await);
    /// serve().await; // until the program is asked to end
    /// job.stop();
    /// println!("{:?}", job.await?);
    /// # Ok(()) }
    /// ```
    ///
    /// # Panics
    ///
    /// Outside of a tokio runtime, and if the system has no thread left. If a function of the job panics, waiting for the job
    /// does as well.
    pub fn spawn<S, T, W>(self, store: &S, work: W) -> Spawned<T>
    where
        S: Store + Clone,
        T: Serialize + DeserializeOwned + Send + 'static,
        W: AsyncFnOnce(Cx<S::Tx>) -> Result<T> + Send + 'static,
    {
        let Job {
            name,
            key,
            params,
            settings,
            alone,
            mask,
            stop: signal,
            seed,
        } = self;
        let (stop, asked) = tokio::sync::watch::channel(false);
        let signal = async move {
            let mut asked = asked;
            let asked = async {
                // The sender goes away with whoever could ask.
                if asked.wait_for(|asked| *asked).await.is_err() {
                    std::future::pending::<()>().await;
                }
            };
            match signal {
                Some(signal) => tokio::select! {
                    () = signal => {}
                    () = asked => {}
                },
                None => asked.await,
            }
        };
        let store = store.clone();
        let (runtime, span) = (tokio::runtime::Handle::current(), tracing::Span::current());
        let (send, running) = oneshot::channel();
        // Not one of those that tokio has for this. A job can take hours, and its functions may need them.
        let thread = std::thread::Builder::new().name("batchwright".into());
        let thread = thread.stack_size(STACK).spawn(move || {
            let job = Job {
                name,
                key,
                params,
                settings,
                alone,
                mask,
                stop: Some(Box::pin(signal)),
                seed,
            };
            let run = || runtime.block_on(job.run(&store, work).instrument(span));
            let _ = send.send(catch_unwind(AssertUnwindSafe(run)));
        });
        thread.expect("the system has no thread left");
        Spawned { running, stop }
    }

    async fn run_here<S, T, W>(self, store: &S, work: W) -> Result<Report<T>, Error>
    where
        S: Store + Clone,
        T: Serialize + DeserializeOwned,
        W: AsyncFnOnce(Cx<S::Tx>) -> Result<T>,
    {
        let began = Instant::now();
        let Job {
            name,
            key,
            params,
            settings,
            alone,
            mask,
            stop,
            seed,
        } = self;
        for (what, text) in [("name", &name), ("key", &key)] {
            if text.is_empty() || text.len() > 200 || text.contains(char::is_control) {
                let what = format!(
                    "the {what} of a job has 1 to 200 bytes and no control characters: {text:?}"
                );
                return Err(Error::new(ErrorKind::Misuse, what));
            }
        }
        let leases = Duration::from_secs(1)..=HUNDRED_YEARS;
        if !leases.contains(&settings.lease) || settings.stall_limit.is_zero() {
            let what =
                "a lease lasts from a second to a hundred years, and the `stall_limit` is not zero";
            return Err(Error::new(ErrorKind::Misuse, what));
        }
        if let Some(what) = settings.pauses.problem() {
            return Err(Error::new(ErrorKind::Misuse, what));
        }
        let unusable =
            |e| Error::new(ErrorKind::Misuse, "the parameters cannot be stored").because(e);
        let params = params.map_err(unusable)?;

        let mut shared = Shared::new(Arc::new(store.clone()), settings);
        (shared.mask, shared.dice) = (mask, Dice::new(seed));
        let _stop = stop.map(|signal| {
            let stop = Arc::clone(&shared.stop);
            let wait = async move {
                signal.await;
                stop.set();
            };
            Task(tokio::spawn(wait).abort_handle())
        });
        let start = shared.start;
        let tries = AtomicU32::new(0);
        let open = || {
            tries.fetch_add(1, Relaxed);
            let store = &shared.store;
            store.open(&name, &key, &params, start, settings.lease, alone)
        };
        // When a start that is in the way was heard of last.
        let mut other: Option<i64> = None;
        let opened = async {
            loop {
                let opened: Opened = match shared.call("open the run", open).await {
                    // The run may know this start already, and then it must not look like one that vanished
                    // (R5).
                    Err(e) if e.kind() == ErrorKind::Stopped => {
                        let once_more = timeout(settings.lease / 2, open()).await;
                        let opened = once_more.ok().and_then(Result::ok);
                        opened.filter(|opened| opened.other.is_none()).ok_or(e)?
                    }
                    opened => opened?,
                };
                let Some(its) = &opened.other else {
                    return Ok(opened);
                };
                match other {
                    None => {
                        info!(host = its.host, left = ?its.left, "waits to see whether another process is alive")
                    }
                    Some(heard) if its.heard > heard => return Err(Error::is_running(&its.host)),
                    Some(_) => {}
                }
                // If the lease of this one is over, the next one was heard of before it.
                other = other.max(Some(its.heard));
                let next = its
                    .left
                    .clamp(Duration::from_millis(10), settings.lease / 10);
                if !pause(next, Some(&shared.stop)).await {
                    return Err(stopped());
                }
            }
        };
        let opened = opened.await.map_err(|e| shared.says_it_failed(began, e))?;
        shared.run = opened.run;
        let shared = Arc::new(shared);
        // Only an open run notes its starts. But if the answer to the first try was lost, the run can
        // have come to its end since then, and this start must not look like one that vanished (R5).
        let is_noted = opened.state == RunState::Open || tries.into_inner() > 1;
        let refused = if opened.state == RunState::Abandoned {
            let what = format!("the run `{key}` of `{name}` was given up. `again` begins it anew");
            Some(Error::new(ErrorKind::Abandoned, what))
        } else if opened.params != params {
            let what = format!(
                "the run `{key}` of `{name}` was begun with {}, not with {params}. Start it with the first ones, or \
                 give it up with `abandon` and begin it anew with `again`",
                opened.params
            );
            Some(Error::new(ErrorKind::Changed, what))
        } else {
            None
        };
        if let Some(refused) = refused {
            let refused = match is_noted {
                true => shared.end(Err(refused)).await,
                false => Err(refused),
            };
            return refused.map_err(|e| shared.says_it_failed(began, e));
        }
        if let RunState::Completed(stored) = opened.state {
            if is_noted {
                // It has done nothing, so it cannot complete the run. If a failover takes the end of it back, somebody has to do
                // the work again.
                let _ = shared
                    .finish(&Ending::AlreadyCompleted, Instant::now())
                    .await;
            }
            let what = "the value the run ended with cannot be read back. If its type was changed, only a new run can \
                        use the new one";
            let value = serde_json::from_value(stored)
                .map_err(|e| Error::new(ErrorKind::Changed, what).because(e))
                .map_err(|e| shared.says_it_failed(began, e))?;
            info!(run = shared.run, "the run was completed before");
            // For whoever looks at the counts. An empty list would look as if nothing had been set aside.
            let steps = shared.steps_of_the_run().await;
            let steps = steps.map_err(|e| shared.says_it_failed(began, e))?;
            let steps = steps.into_iter();
            let steps = steps.filter(|step| !step.step.contains(INSIDE));
            return Ok(Report {
                run: shared.run,
                value,
                already_completed: true,
                steps: steps.map(StepReport::of_the_past).collect(),
                elapsed: began.elapsed(),
            });
        }
        info!(run = shared.run, start, "the start begins");
        // Nobody would see that it does not work until a second process takes a part (R11).
        let beat_once = || -> Fut<'_, _> { Box::pin(shared.renew(None)) };
        if let Err(e) = shared.call("renew leases", beat_once).await {
            let ended = shared.end(Err(e)).await;
            return ended.map_err(|e| shared.says_it_failed(began, e));
        }
        let beats = beat(Arc::downgrade(&shared), settings.lease).in_current_span();
        let _beat = Task(tokio::spawn(beats).abort_handle());
        let ended = {
            let _at_work = JobAtWork(&shared);
            work(Cx(Arc::clone(&shared))).await
        };
        let ended = ended.map_err(|e| Error::from_work(|| format!("`{name}` failed"), e));
        let ended = shared.end(ended).await;
        let mut report = ended.map_err(|e| shared.says_it_failed(began, e))?;
        report.elapsed = began.elapsed();
        info!(elapsed = ?report.elapsed, "the run is completed");
        Ok(report)
    }
}

/// A job on a thread of its own. Made by [`Job::spawn`]. Await it for its report.
#[derive(Debug)]
#[must_use = "the program has to stop the job and wait for it before it ends"]
pub struct Spawned<T> {
    running: oneshot::Receiver<std::thread::Result<Result<Report<T>, Error>>>,
    stop: tokio::sync::watch::Sender<bool>,
}

impl<T> Spawned<T> {
    /// Asks the job to stop, as with [`Job::stop_on`].
    pub fn stop(&self) {
        self.stop.send_replace(true);
    }
}

impl<T> Future for Spawned<T> {
    type Output = Result<Report<T>, Error>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.running)
            .poll(cx)
            .map(|ended| match ended {
                Ok(Ok(ended)) => ended,
                Ok(Err(panic)) => resume_unwind(panic),
                Err(_) => Err(Error::new(
                    ErrorKind::Lost,
                    "the runtime ended before the job",
                )),
            })
    }
}

/// As much as the main thread of a program usually has. The other threads only have a quarter of it.
const STACK: usize = 8 << 20;
/// Ends when it is dropped.
struct Task(AbortHandle);

impl Drop for Task {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl<Tx: Send + 'static> Shared<Tx> {
    /// Notes how the start ended, and says so.
    async fn end<T: Serialize + DeserializeOwned>(
        &self,
        ended: Result<T, Error>,
    ) -> Result<Report<T>, Error> {
        let since = Instant::now();
        let mut ended = ended.and_then(|value| {
            if let Some(misused) = self.misused() {
                return Err(misused);
            }
            let unusable = |e: serde_json::Error| {
                let what = "what the job returned cannot be kept as JSON";
                Error::new(ErrorKind::Misuse, what).because(e)
            };
            Ok((stored(&value).map_err(unusable)?, value))
        });
        // Something was left undone, whatever the job made of it (R29).
        if self.obeyed() {
            ended = Err(match ended {
                Err(e) if e.kind() == ErrorKind::Stopped => e,
                Err(e) => stopped().because(e),
                Ok(_) => stopped(),
            });
        }
        ended = ended.map_err(|e| match e.kind() {
            ErrorKind::Stopped => self.with_failures(e),
            _ => e,
        });
        ended = self.with_rest(ended);
        if let Ok((stored, _)) = &ended {
            match self.finish(&Ending::Completed(stored.clone()), since).await {
                Ok(undone) if undone.is_empty() => {}
                Ok(undone) => {
                    let what = || {
                        format!(
                            "the job returned without an error, but it is not done: step {} was begun, in this start or \
                             an earlier one, and is not done. If a step may fail, see `Cx::go_on_without`. One that the \
                             program does not have any more can be taken out of the run with `drop_step` of the store",
                            names(&undone)
                        )
                    };
                    ended = Err(self.undone(&undone, what));
                }
                Err(e) if [ErrorKind::Database, ErrorKind::Unavailable].contains(&e.kind()) => {
                    let text = self.text(&e);
                    return Err(e.of_start(text, self.steps.reports()));
                }
                Err(e) => ended = Err(e),
            }
        }
        let error = match ended {
            Ok((_, value)) => {
                return Ok(Report {
                    run: self.run,
                    value,
                    already_completed: false,
                    steps: self.steps.reports(),
                    elapsed: Duration::ZERO,
                });
            }
            Err(error) => error,
        };
        let ending = match error.kind() {
            ErrorKind::Stopped => Ending::Stopped(error.source().map(|_| self.reason(&error))),
            _ => Ending::Failed(self.reason(&error)),
        };
        // The error of the job says more than one about noting it.
        let _ = self.finish(&ending, since).await;
        let text = self.text(&error);
        Err(error.of_start(text, self.steps.reports()))
    }

    /// Notes the end of the start, which began at `since`. After the wish to stop there is half a
    /// lease for this, also if the database does not answer (R29).
    async fn finish(&self, ending: &Ending, since: Instant) -> Result<Vec<String>, Error> {
        let begun = self.steps.begun("");
        let finish = || self.store.finish(self.run, self.start, ending, &begun);
        let what = "note the end of the start";
        let mut patience = self.parting();
        // There is one more try at the end. This process can have been frozen until then.
        let last = self.settings.lease / 10;
        let mut left = self.settings.lease / 2 - last;
        match ending {
            // If this cannot be noted, that has to be.
            Ending::Completed(_) => left -= last * 2,
            _ => patience = patience.counted_from(self.away()),
        }
        let over = async {
            self.stop.wait().await;
            let asked = self.stop.since().unwrap_or(since);
            sleep_until(asked.max(since) + left).await;
        };
        tokio::select! {
            biased;
            noted = self.insist(patience, what, finish) => noted,
            () = over => {
                let noted = self.limited_to(last, finish()).await;
                noted.map_err(|e| match self.cause(&e) {
                    Cause::Passing => stopped().because(unavailable(what, e)),
                    _ => refused(what, e),
                })
            }
        }
    }
}
