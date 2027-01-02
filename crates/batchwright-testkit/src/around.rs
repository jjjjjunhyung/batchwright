//! A store around another one. Everything that the engine asks for passes through a [`Hook`], which can look at it or hold it up. It goes
//! around any store, also around a [`Process`](crate::process::Process), which has its faults at single calls.

use batchwright::store::{
    Beat, Cause, Claim, CommitError, Done, Ending, Finished, Fut, Opened, RejectInfo, Room,
    RunInfo, RunQuery, Save, Settled, StartInfo, StepId, StepInfo, Store, Take, Unfinished, Work,
};
use batchwright::{BoxError, Error, Result};
use serde_json::Value;
use std::collections::BTreeMap;
use std::error::Error as StdError;
use std::future::pending;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime};
use tokio::sync::watch;

/// What happens to the calls.
pub trait Hook: Clone + Send + Sync + 'static {
    /// A call with this name, such as `take`. What comes back is waited for instead.
    fn call<'a, T: Send + 'a>(&'a self, name: &'static str, call: Fut<'a, T>) -> Fut<'a, T> {
        let _ = name;
        call
    }

    /// A start has written this down about its steps.
    fn notes(&self, work: &[Work]) {
        let _ = work;
    }

    /// Whether the store gets what starts write down about their steps.
    fn keeps_history(&self) -> bool {
        true
    }
}

/// A store with its hook.
#[derive(Debug, Clone)]
pub struct Around<S, H> {
    store: S,
    /// What happens to its calls.
    pub hook: H,
}

impl<S, H> Around<S, H> {
    /// Goes around this store.
    pub fn new(store: S, hook: H) -> Self {
        Around { store, hook }
    }
}

/// Remembers what was written down about steps.
#[derive(Debug, Clone, Default)]
pub struct Notes(Arc<Mutex<Vec<Vec<Work>>>>);

impl Hook for Notes {
    fn notes(&self, work: &[Work]) {
        let mut all = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        all.push(work.to_vec());
    }
}

impl Notes {
    /// What each call had.
    pub fn all(&self) -> Vec<Vec<Work>> {
        let all = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        all.clone()
    }

    /// The rows after the last call, by the names of their steps.
    pub fn rows(&self) -> BTreeMap<String, Work> {
        let rows = self.all().into_iter().flatten();
        rows.map(|work| (work.step.to_string(), work)).collect()
    }
}

/// A call gets no answer if it is made or still waits while it is silent. Such a server is still there, but the way to it is not.
#[derive(Debug, Clone, Default)]
pub struct Silence(watch::Sender<bool>);

impl Silence {
    /// From now on, also for the calls that are under way.
    pub fn begin(&self) {
        self.0.send_replace(true);
    }

    /// From now on calls are answered again, but not those that have waited.
    pub fn end(&self) {
        self.0.send_replace(false);
    }
}

impl Hook for Silence {
    fn call<'a, T: Send + 'a>(&'a self, _: &'static str, call: Fut<'a, T>) -> Fut<'a, T> {
        let mut silence = self.0.subscribe();
        Box::pin(async move {
            let silence = async {
                let _ = silence.wait_for(|is_silent| *is_silent).await;
            };
            tokio::select! {
                biased;
                () = silence => pending().await,
                answer = call => answer,
            }
        })
    }
}

/// Hands these calls on through the hook.
macro_rules! hands_on {
    ($($name:ident($($arg:ident: $type:ty),*) -> $returns:ty;)*) => {
        $(#[allow(clippy::needless_lifetimes)]
        fn $name<'a>(&'a self, $($arg: $type),*) -> Fut<'a, $returns> {
            self.hook.call(stringify!($name), self.store.$name($($arg),*))
        })*
    };
}

impl<S: Store, H: Hook> Store for Around<S, H> {
    type Tx = S::Tx;

    fn note<'a>(&'a self, run: i64, start: i64, work: &'a [Work]) -> Fut<'a, Result<()>> {
        let note = Box::pin(async move {
            if self.hook.keeps_history() {
                self.store.note(run, start, work).await?;
            }
            self.hook.notes(work);
            Ok(())
        });
        self.hook.call("note", note)
    }

    fn has_savepoints(&self) -> bool {
        self.store.has_savepoints()
    }

    fn cause(&self, error: &(dyn StdError + 'static)) -> Option<Cause> {
        self.store.cause(error)
    }

    fn words(&self, error: &(dyn StdError + 'static)) -> Option<String> {
        self.store.words(error)
    }

    fn gone<'a>(&'a self, tx: &Self::Tx) -> Fut<'a, BoxError> {
        self.hook.call("gone", self.store.gone(tx))
    }

    hands_on! {
        open(
            job: &'a str, key: &'a str, params: &'a Value, start: i64, lease: Duration, alone: bool
        ) -> Result<Opened>;
        finish(run: i64, start: i64, ending: &'a Ending, begun: &'a [String]) -> Result<Finished>;
        unfinished(run: i64, within: &'a str, begun: &'a [String]) -> Result<Vec<Unfinished>>;
        begun(run: i64, within: &'a str) -> Result<Vec<String>>;
        split(
            at: &'a StepId, start: i64, inputs: &'a [Value], around: Option<&'a Claim>, seen: &'a [String],
            formerly: &'a [String]
        ) -> Result<Vec<String>>;
        take(
            at: &'a StepId, start: i64, owner: i64, lease: Duration, except: &'a [i32], seen: &'a [String]
        ) -> Result<Take>;
        done(at: &'a StepId) -> Result<Option<Done>>;
        rejected(at: &'a StepId) -> Result<u64>;
        fail(at: &'a StepId, start: i64, failure: &'a str, formerly: &'a [String]) -> Result<()>;
        beat(start: i64, lease: Duration, owners: &'a [(i64, Duration)]) -> Result<Beat>;
        sign_of_life() -> Result<()>;
        release(owner: i64) -> Result<()>;
        room(is_urgent: bool) -> Room;
        begin(claim: &'a Claim) -> Result<Self::Tx>;
        begin_with_savepoint(claim: &'a Claim) -> Result<Self::Tx>;
        savepoint(tx: &'a mut Self::Tx) -> Result<(), CommitError>;
        back_to_savepoint(tx: &'a mut Self::Tx, claim: &'a Claim) -> Result<(), CommitError>;
        check(tx: &'a mut Self::Tx, claim: &'a Claim) -> Result<(), CommitError>;
        commit(tx: Self::Tx, claim: &'a Claim, save: &'a Save) -> Result<(), CommitError>;
        rollback(tx: Self::Tx) -> ();
        settle(claim: &'a Claim, seq: i64) -> Result<Settled>;
        prepare() -> Result<(), Error>;
        now() -> Result<SystemTime, Error>;
        abandon(job: &'a str, key: &'a str) -> Result<(), Error>;
        again(job: &'a str, key: &'a str) -> Result<(), Error>;
        unblock(job: &'a str, key: &'a str) -> Result<(), Error>;
        stop(job: &'a str, key: &'a str) -> Result<u64, Error>;
        drop_step(job: &'a str, key: &'a str, step: &'a str) -> Result<(), Error>;
        runs(query: &'a RunQuery) -> Result<Vec<RunInfo>, Error>;
        find(job: &'a str, key: &'a str) -> Result<Option<RunInfo>, Error>;
        starts(run: i64, limit: u32) -> Result<Vec<StartInfo>, Error>;
        steps(run: i64) -> Result<Vec<StepInfo>, Error>;
        rejects(run: i64, skip: u64, limit: u32) -> Result<Vec<RejectInfo>, Error>;
        delete(ended: Duration) -> Result<u64, Error>;
    }
}
