//! Runs, from one start to the next.

use crate::error::{Error, ErrorKind, Result};
use crate::json::{checked, stored};
use crate::log::{Instrument, Span, error_span, info};
use crate::progress::{Progress, Watch, ending_of, tells};
use crate::report::Report;
use crate::shared::{
    Dice, JobAtWork, Mask, Pauses, Settings, Shared, asks, beat, lock, millis, names, pause,
    refused, shown, stopped, unavailable,
};
use crate::signals::Signals;
use crate::step::{Cx, INSIDE};
use crate::steps::StepReport;
use crate::store::{
    Cause, Ending, Finished, Fut, HUNDRED_YEARS, Opened, RunState, StartInfo, Store, Totals,
    in_vain,
};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;
use std::error::Error as _;
use std::fmt;
use std::ops::RangeInclusive;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep_until, timeout};

/// A job and the key of the run, with everything that can be set for a start.
///
/// [The guide](crate::guide::settings) goes from what you see or want to the setting.
#[doc(alias("JobBuilder", "JobInstance", "JobLauncher"))]
#[must_use = "a job does nothing until `run` is called and awaited"]
pub struct Job {
    name: String,
    key: String,
    params: Result<Value, serde_json::Error>,
    settings: Settings,
    alone: bool,
    mask: Option<Mask>,
    mask_data: Option<Mask>,
    watch: Option<Watch>,
    stop: Option<Pin<Box<dyn Future<Output = ()> + Send>>>,
    signals: Option<Signals>,
    within: Option<Duration>,
    max_starts: Option<u32>,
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

impl Job {
    /// The run of a job for one key.
    ///
    /// The key says what the run is for: a date, a file, a number. Starting the same job with
    /// the same key again carries the run on, or does nothing if it is completed. Another key
    /// is another run.
    ///
    /// [The guide](crate::guide::first_job#run-key-and-start) says how to choose a key.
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
            mask_data: None,
            watch: None,
            stop: None,
            signals: None,
            within: None,
            max_starts: None,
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
    #[doc(alias("exclusive", "singleton"))]
    pub fn alone(mut self) -> Self {
        self.alone = true;
        self
    }

    /// Changes every text about an error before it is stored in the tables or logged. The text can have data of an item in it, such
    /// as the value that a database refuses.
    ///
    /// ```no_run
    /// # use batchwright::Job;
    /// let job = Job::new("import", "2026-12-27").mask(|_| "see the log of the service".into());
    /// ```
    ///
    /// **The error that [`run`](Self::run) returns stays as it is**, so that the program can look at all of it. So `{error:?}` still prints
    /// the data, and so does a `main` that returns the error. Print [`Error::masked`] instead:
    ///
    /// ```no_run
    /// # use batchwright::{Cx, Job, Result, store::Store};
    /// # use std::process::ExitCode;
    /// # async fn import<Tx: Send>(cx: Cx<Tx>) -> Result<()> { Ok(()) }
    /// # async fn end<S: Store + Clone>(job: Job, store: S) -> ExitCode {
    /// match job.run(&store, import).await {
    ///     Ok(_) => ExitCode::SUCCESS,
    ///     Err(error) => {
    ///         eprintln!("{}", error.masked());
    ///         error.exit_code().into()
    ///     }
    /// }
    /// # }
    /// ```
    ///
    /// Nor does this change what Rust itself prints when a function panics.
    #[doc(alias = "redact")]
    pub fn mask(mut self, mask: impl Fn(&str) -> String + Send + Sync + 'static) -> Self {
        self.mask = Some(Arc::new(mask));
        self
    }

    /// Changes what others see of the data itself. The function gets each of these, and what it returns is shown instead:
    ///
    /// - the key of the run, in the log and in the errors of the engine,
    /// - the position of an item, as JSON, in the log, in the errors of the engine and in the table of the items that were set aside,
    /// - the raw text of a record that could not be read, if the step keeps it.
    ///
    /// ```no_run
    /// # use batchwright::Job;
    /// // The key of this run is the address of a customer.
    /// let job = Job::new("export", "kim@example.org").mask_data(|data| match data.split_once('@') {
    ///     Some((_, host)) => format!("***@{host}"),
    ///     None => data.into(),
    /// });
    /// ```
    ///
    /// The engine needs the key and the positions to go on, so `batchwright_run` and `batchwright_part` have them as they are.
    /// [`watch`](Self::watch) is a function of the program, and gets everything as it is, too. What the error of a function or of the
    /// database says is not changed by this. For that there is [`mask`](Self::mask).
    #[doc(alias("personal_data", "pii", "redact"))]
    pub fn mask_data(mut self, mask: impl Fn(&str) -> String + Send + Sync + 'static) -> Self {
        self.mask_data = Some(Arc::new(mask));
        self
    }

    /// Calls a function with what this start has done since the last time: after each save, when it is done with a step, and at its end. So
    /// whoever adds the numbers up has all that the start has done (R38). Each process tells of its own work, and together it is all of
    /// it.
    ///
    /// This is for metrics, or for a program that shows how far it has come:
    ///
    /// ```
    /// # use batchwright::{Job, Progress};
    /// use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
    ///
    /// static WRITTEN: AtomicU64 = AtomicU64::new(0);
    ///
    /// let job = Job::new("import", "2026-12-27").watch(|new: &Progress| {
    ///     let written = WRITTEN.fetch_add(new.counts.written, Relaxed) + new.counts.written;
    ///     if let (Some(step), Some(ending)) = (&new.step, new.ending) {
    ///         println!("{step} has {ending}, and {written} items are written in all");
    ///     }
    /// });
    /// ```
    ///
    /// It is called on the thread of the job, which does nothing else meanwhile, so it must be quick. If steps run in tasks of their own it
    /// can be called several times at once. It gets everything as it is, also the key. If it panics there is a warning, and it is
    /// not called any more. A start that finds the run completed does not call it.
    #[doc(alias("listener", "metrics", "on_progress"))]
    pub fn watch(mut self, watch: impl Fn(&Progress) + Send + Sync + 'static) -> Self {
        self.watch = Some(Arc::new(watch));
        self
    }

    /// Everything else that changes what the run does. A start with other parameters than the
    /// first one is refused, because half of the work would be done with each. So is one with a value
    /// that JSON cannot bring back, such as an infinite number (R3).
    ///
    /// A field that is new in the program also makes them others. For the runs that are open at
    /// that moment, leave it out as long as it has its default
    /// (`#[serde(skip_serializing_if = "..")]`).
    #[doc(alias("JobParameters", "parameters"))]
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
    #[doc(alias("heartbeat", "lock_timeout"))]
    pub fn lease(mut self, lease: Duration) -> Self {
        self.settings.lease = lease;
        self
    }

    /// How long to try again when the database cannot be reached, when a transaction lost
    /// against another one, or after a [`passing`](crate::passing) error. 2 minutes unless set. A
    /// start whose database stays away for longer ends with an error of the kind [`Unavailable`](ErrorKind::Unavailable).
    ///
    /// How long the [`pauses`](Self::pauses) between two tries are is another setting.
    #[doc(alias("max_elapsed_time", "retry_timeout"))]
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
    #[doc(alias("backoff", "exponential_backoff", "retry_delay"))]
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
    /// This is no limit for how long the job takes in all, because one that gets on is left alone. To end that after some time, stop it:
    ///
    /// ```no_run
    /// # use batchwright::Job;
    /// # use std::time::Duration;
    /// let four_hours = Duration::from_secs(4 * 60 * 60);
    /// let job = Job::new("import", "2026-12-27").stop_on(tokio::time::sleep(four_hours));
    /// ```
    ///
    /// Without a limit, a call that never returns would keep the job from ending for ever. If the server of the
    /// database vanishes, a function that works in a transaction is cut off much sooner, and called again: as soon as
    /// a server answers that does not have this transaction. One that has a connection of its own can wait for many
    /// minutes, unless it gives its queries a time limit.
    #[doc(alias("time_limit", "timeout"))]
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
    /// [`Cx::stopping`](crate::Cx::stopping), and [`stop_within`](Self::stop_within) cuts off what takes too long.
    ///
    /// For the usual signals there is [`stop_on_signals`](Self::stop_on_signals). This is for any other wish, and for a program that does
    /// something else with the signals:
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
    #[doc(alias("cancel", "graceful_shutdown"))]
    pub fn stop_on(mut self, signal: impl Future<Output = ()> + Send + 'static) -> Self {
        self.stop = Some(Box::pin(signal));
        self
    }

    /// Stops the start when the system asks the program to end: with SIGTERM, which Kubernetes, systemd and `docker stop` send, or with
    /// Ctrl-C. The rest is as with [`stop_on`](Self::stop_on). It can be used together with that, and the first wish counts.
    ///
    /// ```no_run
    /// # use batchwright::Job;
    /// # use std::time::Duration;
    /// // Kubernetes kills the program 30 seconds after the signal unless set.
    /// let job = Job::new("import", "2026-12-27").stop_on_signals().stop_within(Duration::from_secs(25));
    /// ```
    ///
    /// This is for a program whose work is the job. From the first call on these signals belong to the engine for as long as the
    /// program lives:
    ///
    /// - The first one stops all starts with this setting, also those that begin later. Each of them says so in the log. What the program
    ///   does after that is its own affair, so it should end by itself then.
    /// - The next one ends the program at once, for example if a function hangs. So does one that comes while no such start is at work.
    ///   The code is 143 after SIGTERM and 130 after Ctrl-C, as if nobody had listened. Another one within a second counts as the same,
    ///   because some programs send each of them twice, such as `timeout`.
    ///
    /// So a server, which has other things to do when it is asked to end, uses `stop_on` or [`Spawned::stop`].
    ///
    /// Windows only has Ctrl-C. Needs the feature `signal`, which is on by default.
    #[doc(alias("ctrl_c", "graceful_shutdown", "shutdown_hook", "sigterm"))]
    #[cfg(feature = "signal")]
    pub fn stop_on_signals(mut self) -> Self {
        self.signals = Some(Signals::listen());
        self
    }

    /// How long the start may take to end after it was asked to stop, for whoever kills the program after some time. Without it a function
    /// that is under way is waited for as long as it takes, and a database that does not answer for a whole
    /// [`lease`](Self::lease).
    ///
    /// ```no_run
    /// # use batchwright::Job;
    /// # use std::time::Duration;
    /// # async fn is_asked_to_end() {}
    /// // `docker stop` kills the program after 10 seconds unless set.
    /// let job = Job::new("import", "2026-12-27")
    ///     .stop_on(is_asked_to_end())
    ///     .stop_within(Duration::from_secs(8));
    /// ```
    ///
    /// Nine tenths of the time are for the chunks and functions that are under way. What still works after that is cut off: its
    /// transaction is undone, and items on their way out are in doubt, as after a crash. But its part is given back, so the next start goes on
    /// at once, and the error of this one says what was cut off. The rest of the time is for that, also if the database does not
    /// answer. So with less than some seconds there is hardly time for it, and the next start may have to wait for the lease.
    ///
    /// The time begins when this process hears of the wish. Only a function that computes without letting go of its thread can make it
    /// longer.
    #[doc(alias("grace_period", "shutdown_timeout"))]
    pub fn stop_within(mut self, time: Duration) -> Self {
        self.within = Some(time.min(HUNDRED_YEARS));
        self
    }

    /// Refuses to begin once so many starts in a row have come to nothing: each of them has failed or vanished, and nothing was saved for
    /// the run since the first of them began. Such a start ends with an error of the kind [`GivenUp`](ErrorKind::GivenUp) before it does
    /// anything, and the error says why the last one has failed (R37). Without this there is no such limit.
    ///
    /// This is for a job that is started again and again by something that does not look, such as a scheduler. If it fails at the same place
    /// each time, it can cost money or bother others for weeks. So somebody has to look at it then, and lets it begin again:
    ///
    /// ```
    /// # use batchwright::{Cx, ErrorKind, Job, Result, memory::{Memory, MemoryTx}, store::Store};
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<()> {
    /// # let store = Memory::new();
    /// # let work = async |_: Cx<MemoryTx>| Err::<(), _>("the service is gone".into());
    /// let job = || Job::new("export", "2026-12-27").max_starts(3);
    /// # for _ in 0..3 {
    /// #     assert_eq!(job().run(&store, work).await.unwrap_err().kind(), ErrorKind::Function);
    /// # }
    /// // After three that have failed.
    /// let error = job().run(&store, work).await.unwrap_err();
    /// assert_eq!(error.kind(), ErrorKind::GivenUp);
    ///
    /// // Once the reason is gone.
    /// store.unblock("export", "2026-12-27").await?;
    /// # assert_eq!(job().run(&store, work).await.unwrap_err().kind(), ErrorKind::Function);
    /// # Ok(()) }
    /// ```
    ///
    /// Whatever is saved for a part, by any start, begins the count anew, and so does [`unblock`](Store::unblock). So a run that gets
    /// further each time is never given up. Starts that were stopped or refused do not count. Each process is a start, so whoever
    /// starts five at once needs a limit that is five times as high. One that has died still counts as alive until its
    /// [`lease`](Self::lease) is over, and until then others can begin.
    ///
    /// Only a start with this setting looks at it. An `unblock` by version 0.1.0 does not count.
    #[doc(alias("backoff_limit", "start_limit"))]
    pub fn max_starts(mut self, starts: u32) -> Self {
        self.max_starts = Some(starts);
        self
    }

    /// Begins the run, carries it on, or joins the processes that work on it. So there is no other call for a restart: this one with the
    /// same name and the same key goes on after what was saved.
    ///
    /// The job function is called in every start that finds the run not completed. Code in
    /// it that is outside of steps runs every time, also in a process that joins while another one works. So it must
    /// not change anything: one that cleans up there deletes what the other has just written (R7).
    ///
    /// When the function returns, the work on the run ends here: a step that it has left to a task of its own is cut
    /// off, and is not done.
    ///
    /// In a program that does other things as well, see [`spawn`](Self::spawn).
    ///
    /// # Panics
    ///
    /// If a function of the job has panicked. To the run that is an error like any other: the other parts of the step are finished, the
    /// start is noted as failed with the text of the panic, and the next one goes on at once (R5). Only after that the panic goes on. It
    /// does not if the job has got over it, because it has come to the step once more, or [goes on](crate::Cx::go_on_without) without it.
    ///
    /// With `panic = "abort"` in its profile the program ends at the panic, as if it had been killed.
    #[doc(alias("execute", "launch", "restart", "resume"))]
    pub async fn run<S, T, W>(self, store: &S, work: W) -> Result<Report<T>, Error>
    where
        S: Store + Clone,
        T: Serialize + DeserializeOwned,
        W: AsyncFnOnce(Cx<S::Tx>) -> Result<T>,
    {
        let mask = self.mask.clone();
        // On this level, because a program that only logs warnings has to hear which job they are about.
        let key = shown(&self.mask_data, &self.key);
        let span = error_span!("job", job = self.name, key);
        let beside = Beside::default();
        let ended = self.run_here(store, work, &beside).instrument(span).await;
        beside.end().await;
        ended.map_err(|error| match mask {
            Some(mask) => error.masked_by(|text| mask(text)),
            None => error,
        })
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
    /// Outside of a tokio runtime, and if the system has no thread left. If [`run`](Self::run) would panic, because a function of the job
    /// has, waiting for the job does.
    #[doc(alias("background", "launch"))]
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
            mask_data,
            watch,
            stop: signal,
            signals,
            within,
            max_starts,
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
        let (runtime, span) = (tokio::runtime::Handle::current(), Span::current());
        #[cfg(feature = "testing")]
        let process = crate::testing::Process::here();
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
                mask_data,
                watch,
                stop: Some(Box::pin(signal)),
                signals,
                within,
                max_starts,
                seed,
            };
            let run = job.run(&store, work).instrument(span);
            #[cfg(feature = "testing")]
            let run = crate::testing::belongs_to(process, run);
            let run = || runtime.block_on(run);
            let _ = send.send(catch_unwind(AssertUnwindSafe(run)));
        });
        thread.expect("the system has no thread left");
        Spawned { running, stop }
    }

    async fn run_here<S, T, W>(
        self,
        store: &S,
        work: W,
        beside: &Beside,
    ) -> Result<Report<T>, Error>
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
            alone,
            mask,
            mask_data,
            watch,
            stop,
            signals,
            within,
            max_starts,
            seed,
        } = self;
        let shown_key = shown(&mask_data, &key);
        for (what, text, shown) in [("name", &name, &name), ("key", &key, &shown_key)] {
            if text.is_empty() || text.len() > 200 || text.contains(char::is_control) {
                let what = format!(
                    "the {what} of a job has 1 to 200 bytes and no control characters: {shown:?}"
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
        if within.is_some_and(|within| within.is_zero()) {
            let what = "`stop_within(0)` would cut everything off at once";
            return Err(Error::new(ErrorKind::Misuse, what));
        }
        if max_starts == Some(0) {
            let what = "`max_starts(0)` would never let the job begin";
            return Err(Error::new(ErrorKind::Misuse, what));
        }
        if let Some(what) = settings.pauses.problem() {
            return Err(Error::new(ErrorKind::Misuse, what));
        }
        let unusable =
            |e| Error::new(ErrorKind::Misuse, "the parameters cannot be stored").because(e);
        let params = params.map_err(unusable)?;

        let mut shared = Shared::new(Arc::new(store.clone()), &name, &key, settings);
        (shared.mask, shared.mask_data, shared.watch) = (mask, mask_data, watch);
        (shared.within, shared.dice) = (within, Dice::new(seed));
        #[cfg(feature = "testing")]
        crate::testing::begins(&mut shared);
        if let Some(signal) = stop {
            let stop = Arc::clone(&shared.stop);
            beside.add(async move {
                signal.await;
                info!("the program has asked this start to stop");
                stop.set();
            });
        }
        // As long as this lives a signal finds a start that it can stop.
        let listens = signals.map(Signals::start).transpose()?;
        if let Some(listens) = &listens {
            let (stop, asked) = (Arc::clone(&shared.stop), listens.asked());
            beside.add(async move {
                let signal = asked.await;
                info!(signal, "a signal has asked this start to stop");
                stop.set();
            });
        }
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
                        let left_ms = millis(its.left);
                        info!(
                            host = its.host,
                            left_ms, "waits to see whether another process is alive"
                        )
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
        let opened = shared.asks_in_time(pin!(opened)).await;
        let opened = opened.map_err(|e| shared.says_it_failed(e))?;
        shared.run = opened.run;
        let shared = Arc::new(shared);
        // Only an open run notes its starts. But if the answer to the first try was lost, the run can
        // have come to its end since then, and this start must not look like one that vanished (R5).
        let is_noted = opened.state == RunState::Open || tries.into_inner() > 1;
        let refused = if opened.state == RunState::Abandoned {
            let what =
                format!("the run `{shown_key}` of `{name}` was given up. `again` begins it anew");
            Some(Error::new(ErrorKind::Abandoned, what))
        } else if opened.params != params {
            let what = format!(
                "the run `{shown_key}` of `{name}` was begun with {}, not with {params}. Start it with the first ones, or \
                 give it up with `abandon` and begin it anew with `again`",
                opened.params
            );
            Some(Error::new(ErrorKind::Changed, what))
        } else if let (Some(most), RunState::Open) = (max_starts, &opened.state) {
            match shared.asks_in_time(pin!(shared.gives_up(most))).await {
                Ok(refused) => refused,
                Err(e) => return shared.over(Err(e)).await,
            }
        } else {
            None
        };
        if let Some(refused) = refused {
            if is_noted {
                // The error says more than one about noting it.
                let ending = Ending::Refused(shared.reason(&refused));
                let _ = shared.finish(&ending, Instant::now()).await;
            }
            let text = shared.text(&refused);
            return Err(shared.says_it_failed(refused.of_start(text, vec![])));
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
                .map_err(|e| shared.says_it_failed(e))?;
            // For whoever looks at the counts. An empty list would look as if nothing had been set aside.
            let steps = shared.asks_in_time(pin!(shared.steps_of_the_run())).await;
            let steps = steps.map_err(|e| shared.says_it_failed(e))?;
            let (run, elapsed_ms) = (shared.run, millis(shared.began.elapsed()));
            info!(run, start, elapsed_ms, "the run was completed before");
            let steps = steps.into_iter();
            let steps = steps.filter(|step| !step.step.contains(INSIDE));
            let steps = steps.map(StepReport::of_the_past).collect();
            let mut report = Report::new(shared.run, value, steps, opened.totals);
            report.already_completed = true;
            report.elapsed = shared.began.elapsed();
            return Ok(report);
        }
        info!(run = shared.run, start, "the start begins");
        // Nobody would see that it does not work until a second process takes a part (R11).
        let beat_once = || -> Fut<'_, _> { Box::pin(shared.renew(None)) };
        let beat_once = shared.call("renew leases", beat_once);
        if let Err(e) = shared.asks_in_time(pin!(beat_once)).await {
            return shared.over(Err(e)).await;
        }
        beside.add(beat(Arc::downgrade(&shared), settings.lease));
        beside.add(asks(Arc::downgrade(&shared)));
        beside.add(tells(Arc::downgrade(&shared)));
        let ended = {
            let _at_work = JobAtWork(&shared);
            let cx = Cx(Arc::clone(&shared));
            let work = async {
                let value = work(cx).await?;
                // In here, because that is code of the job as well.
                Ok((stored(&value), value))
            };
            let work = pin!(shared.guard(work));
            match shared.in_time(work).await {
                Some(ended) => {
                    ended.map_err(|e| Error::from_work(|| format!("`{name}` failed"), e))
                }
                None => {
                    let error = shared.cut_off();
                    // Before the function goes away, or they would look as if the job had dropped them.
                    shared.steps.leave("stopped");
                    Err(error)
                }
            }
        };
        shared.over(ended).await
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

/// What works beside the job, such as the heartbeat. It ends when this is dropped.
#[derive(Default)]
struct Beside(Mutex<Vec<JoinHandle<()>>>);

impl Beside {
    fn add(&self, work: impl Future<Output = ()> + Send + 'static) {
        lock(&self.0).push(tokio::spawn(work.in_current_span()));
    }

    /// The same, and waits until nothing is left of it. Each of them holds the span of the job. If that was still open when `run` comes back,
    /// it would get lost in a program that sends its spans away then and ends (R32).
    async fn end(self) {
        let all = std::mem::take(&mut *lock(&self.0));
        all.iter().for_each(JoinHandle::abort);
        for one in all {
            let _ = one.await;
        }
    }
}

impl Drop for Beside {
    fn drop(&mut self) {
        lock(&self.0).iter().for_each(JoinHandle::abort);
    }
}

/// What the function of the job has returned, and the same as JSON.
type Returned<T> = (Result<Value, serde_json::Error>, T);

impl<Tx: Send + 'static> Shared<Tx> {
    /// Why this start does not begin, if the last starts of the run have come to nothing, `most` of them or more (R37).
    async fn gives_up(&self, most: u32) -> Result<Option<Error>, Error> {
        let enough = most as usize;
        // Many of those that do not count can have come after them: a scheduler goes on although it is refused.
        let mut some = most.saturating_add(20);
        let starts: Vec<StartInfo> = loop {
            let read = || -> Fut<'_, _> {
                Box::pin(async { Ok(self.store.starts(self.run, some).await?) })
            };
            let mut starts = self.call("read the starts of the run", read).await?;
            let is_all = starts.len() < some as usize;
            // Its own lease can be over, if the process was frozen since it has begun.
            starts.retain(|start| start.start != self.start);
            if in_vain(&starts, None).count() >= enough {
                break starts;
            }
            // Most of the time this is all there is to ask.
            if is_all {
                return Ok(None);
            }
            some = some.saturating_mul(10);
        };
        let find = || -> Fut<'_, _> {
            Box::pin(async { Ok(self.store.find(&self.job, &self.key).await?) })
        };
        let run = self.call("read the run", find).await?;
        let unblocked = run.filter(|run| run.run == self.run);
        let unblocked = unblocked.and_then(|run| run.unblocked_at);
        let steps = self.steps_of_the_run().await?;
        let saved = steps.iter().filter_map(|step| step.saved_at);
        let last: Vec<_> = in_vain(&starts, saved.chain(unblocked).max())
            .take(enough)
            .collect();
        if last.len() < enough {
            return Ok(None);
        }
        let why = match &last[0].failure {
            Some(failure) => format!("the last one has failed: {failure}"),
            None => format!("the last one has vanished ({})", last[0].host),
        };
        let them = match most {
            1 => "the last start".into(),
            most => format!("the last {most} starts"),
        };
        let what = format!(
            "{them} of the run `{}` of `{}` came to nothing, and no other one begins (`max_starts`). Once the reason is gone, call \
             `unblock` and start it again",
            shown(&self.mask_data, &self.key),
            self.job
        );
        Ok(Some(Error::new(ErrorKind::GivenUp, what).because(why)))
    }

    /// For what a start asks the database before its work. After the wish to stop it does not wait for the answer for longer than for the
    /// work (R29).
    async fn asks_in_time<T>(
        &self,
        answer: Pin<&mut impl Future<Output = Result<T, Error>>>,
    ) -> Result<T, Error> {
        self.in_time(answer).await.unwrap_or_else(|| {
            let why = "the database has not answered until the time of `stop_within` was over";
            Err(stopped().because(why))
        })
    }

    /// For one of the calls at the end of the start. After the work there are four of these at least.
    fn short_time(&self) -> Duration {
        let usual = self.settings.lease / 10;
        self.within.map_or(usual, |within| usual.min(within / 40))
    }

    /// Notes how a start ended that has begun, and tells everybody. If a function of the job has panicked, that goes on after this (R5).
    async fn over<T>(&self, ended: Result<Returned<T>, Error>) -> Result<Report<T>, Error> {
        let mut ended = self.end(ended).await;
        if let Ok(report) = &mut ended {
            report.elapsed = self.began.elapsed();
            let (run, start, elapsed_ms) = (self.run, self.start, millis(report.elapsed));
            info!(run, start, elapsed_ms, "the run is completed");
        }
        let ended = ended.map_err(|e| self.says_it_failed(e));
        let how = ending_of(self, ended.as_ref().err()).0;
        self.tell(None, None, Some(how), || self.steps.take_new());
        if let Some(panic) = self.goes_on(&ended) {
            resume_unwind(panic);
        }
        ended
    }

    /// Notes how the start ended.
    async fn end<T>(&self, ended: Result<Returned<T>, Error>) -> Result<Report<T>, Error> {
        let since = Instant::now();
        let mut ended = ended.and_then(|(stored, value)| {
            if let Some(misused) = self.misused() {
                return Err(misused);
            }
            let unusable = |e: serde_json::Error| {
                let what = "what the job returned cannot be kept as JSON";
                Error::new(ErrorKind::Misuse, what).because(e)
            };
            Ok((stored.map_err(unusable)?, value))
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
        self.steps.leave(match self.stop.is_set() {
            true => "stopped",
            false => "failed",
        });
        let limit = self.short_time();
        let is_written = self.note(limit).await;
        let mut totals = Totals::default();
        if let Ok((stored, _)) = &ended {
            match self.finish(&Ending::Completed(stored.clone()), since).await {
                Ok(Finished::Completed(all)) => totals = all,
                Ok(Finished::Ended) => {}
                Ok(Finished::Undone(undone)) => {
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
                if !is_written {
                    self.note(limit).await;
                }
                return Ok(Report::new(self.run, value, self.steps.reports(), totals));
            }
            Err(error) => error,
        };
        let ending = match error.kind() {
            ErrorKind::Stopped => Ending::Stopped(error.source().map(|_| self.reason(&error))),
            _ => Ending::Failed(self.reason(&error)),
        };
        // The error of the job says more than one about noting it.
        let noted = self.finish(&ending, since).await;
        if !is_written && noted.is_ok() {
            self.note(limit).await;
        }
        let text = self.text(&error);
        Err(error.of_start(text, self.steps.reports()))
    }

    /// Notes the end of the start, which began at `since`. After the wish to stop there is half a
    /// lease for this, or what is left of the time of `stop_within`, also if the database does not answer (R29).
    async fn finish(&self, ending: &Ending, since: Instant) -> Result<Finished, Error> {
        let begun = self.steps.begun("");
        let finish = || self.store.finish(self.run, self.start, ending, &begun);
        let what = "note the end of the start";
        let mut patience = self.parting();
        // There is one more try at the end. This process can have been frozen until then.
        let last = self.short_time();
        let before = match ending {
            // If this cannot be noted, that has to be.
            Ending::Completed(_) => last * 3,
            _ => {
                patience = patience.counted_from(self.away());
                last
            }
        };
        let over = async {
            self.stop.wait().await;
            let asked = self.stop.since().unwrap_or(since);
            let until = match self.within {
                Some(within) => asked + within,
                None => asked.max(since) + self.settings.lease / 2,
            };
            sleep_until(until - before).await;
        };
        tokio::select! {
            biased;
            noted = self.insist(patience, what, finish) => noted,
            () = over => {
                let noted = self.limited_to(what, last, finish()).await;
                noted.map_err(|e| match self.cause(&e) {
                    Cause::Passing => stopped().because(unavailable(what, e)),
                    _ => refused(what, e),
                })
            }
        }
    }
}
