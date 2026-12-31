//! Runs, from one start to the next.

use crate::error::{Error, ErrorKind, Result};
use crate::json::{checked, stored};
use crate::shared::{JobAtWork, Settings, Shared, beat, names, refused, stopped};
use crate::step::Cx;
use crate::steps::StepReport;
use crate::store::{Cause, Ending, Fut, RunState, Store};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::error::Error as _;
use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::time::Duration;
use tokio::task::AbortHandle;
use tokio::time::{Instant, sleep_until, timeout};

/// A job and the key of the run, with everything that can be set for a start.
#[must_use = "a job does nothing until `run` is called and awaited"]
pub struct Job {
    name: String,
    key: String,
    params: Result<Value, serde_json::Error>,
    settings: Settings,
    stop: Option<Pin<Box<dyn Future<Output = ()> + Send>>>,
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
    /// The steps the program came to.
    pub steps: Vec<StepReport>,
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
            time_limit: Duration::from_secs(3600),
        };
        Job {
            name: name.into(),
            key: key.to_string(),
            params: Ok(Value::Null),
            settings,
            stop: None,
        }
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
    /// start whose database stays away for longer ends with an error.
    pub fn patience(mut self, patience: Duration) -> Self {
        self.settings.patience = patience;
        self
    }

    /// How long a part may go on without saving anything before its step fails. An hour
    /// unless set.
    ///
    /// Without a limit, a call that never returns would keep the job from ending for ever. If the server of the
    /// database vanishes, a function that works in a transaction is cut off much sooner, and called again: as soon as
    /// a server answers that does not have this transaction. One that has a connection of its own can wait for many
    /// minutes, unless it gives its queries a time limit.
    pub fn time_limit(mut self, limit: Duration) -> Self {
        self.settings.time_limit = limit;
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
    /// # In a program that does other things
    ///
    /// A server gives a job a thread of its own. `tokio::spawn` would refuse most jobs, because
    /// the compiler does not see that their closures may be moved
    /// (<https://github.com/rust-lang/rust/issues/110338>). For the same reason the job is made
    /// inside of the closure here. Before the program ends, it has to wait for the job.
    /// Otherwise the next start waits for its lease.
    ///
    /// ```no_run
    /// # use batchwright::{Cx, Job, Result, store::Store};
    /// # async fn import<Tx: Send>(cx: Cx<Tx>, file: &str) -> Result<()> { Ok(()) }
    /// # async fn serve() {}
    /// # async fn program(store: impl Store + Clone) -> Result<()> {
    /// let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    /// let runtime = tokio::runtime::Handle::current();
    /// let running = tokio::task::spawn_blocking(move || {
    ///     let job = Job::new("import", "2026-12-27").stop_on(async {
    ///         let _ = stopped.await;
    ///     });
    ///     runtime.block_on(job.run(&store, async |cx| import(cx, "orders.csv").await))
    /// });
    /// serve().await; // until the program is asked to end
    /// drop(stop);
    /// println!("{:?}", running.await??);
    /// # Ok(()) }
    /// ```
    pub async fn run<S, T, W>(self, store: &S, work: W) -> Result<Report<T>, Error>
    where
        S: Store + Clone,
        T: Serialize + DeserializeOwned,
        W: AsyncFnOnce(Cx<S::Tx>) -> Result<T>,
    {
        let Job {
            name,
            key,
            params,
            settings,
            stop,
        } = self;
        for (what, text) in [("name", &name), ("key", &key)] {
            if text.is_empty() || text.len() > 200 || text.contains(char::is_control) {
                let what = format!(
                    "the {what} of a job has 1 to 200 bytes and no control characters: {text:?}"
                );
                return Err(Error::new(ErrorKind::Misuse, what));
            }
        }
        let leases = Duration::from_secs(1)..=LONGEST_LEASE;
        if !leases.contains(&settings.lease) || settings.time_limit.is_zero() {
            let what =
                "a lease lasts from a second to a hundred years, and the time limit is not zero";
            return Err(Error::new(ErrorKind::Misuse, what));
        }
        let unusable =
            |e| Error::new(ErrorKind::Misuse, "the parameters cannot be stored").because(e);
        let params = params.map_err(unusable)?;

        let mut shared = Shared::new(Arc::new(store.clone()), settings);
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
            shared.store.open(&name, &key, &params, start)
        };
        let opened = match shared.call("open the run", open).await {
            // The run may know this start already, and then it must not look like one that vanished
            // (R5).
            Err(e) if e.kind() == ErrorKind::Stopped => {
                let once_more = timeout(settings.lease / 2, open()).await;
                once_more.ok().and_then(Result::ok).ok_or(e)?
            }
            opened => opened?,
        };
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
            return match is_noted {
                true => shared.end(Err(refused)).await,
                false => Err(refused),
            };
        }
        if let RunState::Completed(stored) = opened.state {
            if is_noted {
                let ending = Ending::Completed(stored.clone());
                let _ = shared.finish(&ending, Instant::now()).await;
            }
            let what = "the value the run ended with cannot be read back. If its type was changed, only a new run can \
                        use the new one";
            let value = serde_json::from_value(stored)
                .map_err(|e| Error::new(ErrorKind::Changed, what).because(e))?;
            return Ok(Report {
                run: shared.run,
                value,
                already_completed: true,
                steps: vec![],
            });
        }
        // Nobody would see that it does not work until a second process takes a part (R11).
        let beat_once = || -> Fut<'_, _> { Box::pin(shared.renew(None)) };
        if let Err(e) = shared.call("renew leases", beat_once).await {
            return shared.end(Err(e)).await;
        }
        let _beat =
            Task(tokio::spawn(beat(Arc::downgrade(&shared), settings.lease)).abort_handle());
        let ended = {
            let _at_work = JobAtWork(&shared);
            work(Cx(Arc::clone(&shared))).await
        };
        let ended = ended.map_err(|e| Error::from_work(|| format!("`{name}` failed"), e));
        shared.end(ended).await
    }
}

/// The end of a lease has to be a time that a database knows.
const LONGEST_LEASE: Duration = Duration::from_secs(100 * 365 * 24 * 60 * 60);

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
                             an earlier one, and is not done. A step that may fail returns its error as a value. One \
                             that is not needed any more stays in the run, so only a new run can do without it",
                            names(&undone)
                        )
                    };
                    ended = Err(self.undone(&undone, what));
                }
                Err(e) if e.kind() == ErrorKind::Database => {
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
                    Cause::Passing => stopped().because(refused(what, e)),
                    _ => refused(what, e),
                })
            }
        }
    }
}
