//! The store of a job in a test. Each call goes through the process that the job belongs to.

use super::act::{Act, What};
use super::case::Goes;
use super::process::{Leases, Process};
use crate::shared::{OfTheEngine, Shared, lock};
use crate::store::{
    Beat, Cause, Claim, CommitError, Done, Ending, Finished, Fut, Opened, RejectInfo, Room,
    RunInfo, RunQuery, RunState, Save, Settled, StartInfo, StepId, StepInfo, Store, Take,
    Unfinished, Work,
};
use crate::{BoxError, Error, Result};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error as StdError;
use std::future::ready;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};
use tokio::time::timeout;

pub(super) struct Watched<Tx: Send + 'static> {
    store: Arc<dyn Store<Tx = Tx>>,
    process: Arc<Process>,
    job: String,
    start: i64,
    /// Whether it is noted how the start has ended. Then it has no part any more.
    has_ended: AtomicBool,
    /// What each owner number of this start is for.
    owners: Mutex<BTreeMap<i64, Act>>,
    /// The steps that it has added to the run and not come to since.
    added: Mutex<BTreeSet<Arc<str>>>,
    /// Those of which it has had a part.
    begun: Mutex<BTreeSet<Arc<str>>>,
}

impl<Tx: Send + 'static> Watched<Tx> {
    pub fn new(shared: &Shared<Tx>, process: Arc<Process>) -> Self {
        Watched {
            store: Arc::clone(&shared.store),
            process,
            job: shared.job.clone(),
            start: shared.start,
            has_ended: AtomicBool::new(false),
            owners: Mutex::default(),
            added: Mutex::default(),
            begun: Mutex::default(),
        }
    }

    async fn takes(&self, at: &StepId, owner: i64, take: Fut<'_, Result<Take>>) -> Result<Take> {
        let process = &self.process;
        let came = Act::of_step(
            match lock(&self.begun).contains(&at.step) {
                true => What::CameAgain,
                false => What::Came,
            },
            at,
        );
        // The engine has just added the step, and the job has done nothing since.
        let is_known = lock(&self.added).remove(&at.step);
        if !is_known {
            process.meets(process.case.before(&came)).await;
        }
        lock(&self.owners).insert(owner, came.clone());
        let taken = process.asks(take).await;
        match &taken {
            Ok(Take::Part(claim)) => {
                let took = Act::of_part(What::Took, claim);
                lock(&self.owners).insert(owner, took.clone());
                lock(&self.begun).insert(Arc::clone(&at.step));
                process.meets(process.case.after(&took)).await;
            }
            // The step is new to the run.
            Ok(Take::NotSplit) => {}
            _ if is_known => {}
            _ => process.case.was_nothing(&came),
        }
        taken
    }

    /// Begins a transaction. For one in which a chunk is written this is the moment after all its items were read.
    async fn writes(&self, claim: &Claim, begin: Fut<'_, Result<Tx>>) -> Result<Tx> {
        let process = &self.process;
        let (chunks, _) = process.case.of_part(claim);
        let act = Act {
            chunk: chunks + 1,
            ..Act::of_part(What::Written, claim)
        };
        process.meets(process.case.before(&act)).await;
        process.asks(begin).await
    }
}

impl<Tx: Send + 'static> Leases for Watched<Tx> {
    fn run_out(&self) -> Fut<'_, bool> {
        Box::pin(async {
            if self.has_ended.load(Relaxed) {
                return false;
            }
            // A last heartbeat, with the shortest time that every store can count.
            let soon = Duration::from_millis(1);
            let owners: Vec<_> = lock(&self.owners).keys().map(|its| (*its, soon)).collect();
            // Twice, because it passes over a lease that is locked. A save that was cut off can do that for another moment.
            for _ in 0..2 {
                let beat = self.store.beat(self.start, soon, &owners);
                let _ = timeout(Duration::from_secs(10), beat).await;
            }
            true
        })
    }
}

impl<Tx: Send + 'static> Store for Watched<Tx> {
    type Tx = Tx;

    fn open<'a>(
        &'a self,
        job: &'a str,
        key: &'a str,
        params: &'a Value,
        start: i64,
        lease: Duration,
        alone: bool,
    ) -> Fut<'a, Result<Opened>> {
        let open = self.store.open(job, key, params, start, lease, alone);
        let is_begun = |opened: &Opened| opened.state == RunState::Open && opened.other.is_none();
        Box::pin(self.process.does(Act::begun(&self.job), open, is_begun))
    }

    fn finish<'a>(
        &'a self,
        run: i64,
        start: i64,
        ending: &'a Ending,
        begun: &'a [String],
    ) -> Fut<'a, Result<Finished>> {
        let finish = self.store.finish(run, start, ending, begun);
        let act = Act::ended(&self.job, ending);
        let is_noted = |finished: &Finished| {
            let has_ended = !matches!(finished, Finished::Undone(_));
            self.has_ended.fetch_or(has_ended, Relaxed);
            has_ended
        };
        Box::pin(self.process.does(act, finish, is_noted))
    }

    fn unfinished<'a>(
        &'a self,
        run: i64,
        within: &'a str,
        begun: &'a [String],
    ) -> Fut<'a, Result<Vec<Unfinished>>> {
        Box::pin(self.process.asks(self.store.unfinished(run, within, begun)))
    }

    fn begun<'a>(&'a self, run: i64, within: &'a str) -> Fut<'a, Result<Vec<String>>> {
        Box::pin(self.process.asks(self.store.begun(run, within)))
    }

    fn split<'a>(
        &'a self,
        at: &'a StepId,
        start: i64,
        inputs: &'a [Value],
        around: Option<&'a Claim>,
        seen: &'a [String],
        formerly: &'a [String],
    ) -> Fut<'a, Result<Vec<String>>> {
        let split = self.store.split(at, start, inputs, around, seen, formerly);
        lock(&self.added).insert(Arc::clone(&at.step));
        // The job has done nothing since it has come to the step, unless one of its functions has made the parts.
        let is_split = inputs != [Value::Null];
        Box::pin(async move {
            let process = &self.process;
            if is_split {
                let act = Act::of_step(What::Split, at);
                return process.does(act, split, Vec::is_empty).await;
            }
            let split = process.asks(split).await;
            if split.as_ref().is_ok_and(Vec::is_empty) {
                let act = Act::of_step(What::Added, at);
                process.meets(process.case.after(&act)).await;
            }
            split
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
        let take = self.store.take(at, start, owner, lease, except, seen);
        // The engine has a task of its own for this call. In a dead process it would wait for its answer, and say so in the log. This one
        // tells it nothing, but only once the real answer is there.
        let is_gone = async {
            self.process.is_gone().await;
            self.process.all_answers().await;
            Ok(Take::Wait)
        };
        Box::pin(async move {
            tokio::select! {
                biased;
                taken = self.takes(at, owner, take) => taken,
                taken = is_gone => taken,
            }
        })
    }

    fn done<'a>(&'a self, at: &'a StepId) -> Fut<'a, Result<Option<Done>>> {
        Box::pin(self.process.asks(self.store.done(at)))
    }

    fn rejected<'a>(&'a self, at: &'a StepId) -> Fut<'a, Result<u64>> {
        Box::pin(self.process.asks(self.store.rejected(at)))
    }

    fn fail<'a>(
        &'a self,
        at: &'a StepId,
        start: i64,
        failure: &'a str,
        formerly: &'a [String],
    ) -> Fut<'a, Result<()>> {
        let fail = self.store.fail(at, start, failure, formerly);
        let act = Act::of_step(What::WentOnWithout, at);
        Box::pin(self.process.does(act, fail, |()| true))
    }

    fn beat<'a>(
        &'a self,
        start: i64,
        lease: Duration,
        owners: &'a [(i64, Duration)],
    ) -> Fut<'a, Result<Beat>> {
        let beat = self.store.beat(start, lease, owners);
        match Process::here() {
            Some(_) => Box::pin(self.process.asks(beat)),
            // The program does not wait for the heartbeat, which has a task of its own.
            None => beat,
        }
    }

    fn note<'a>(&'a self, run: i64, start: i64, work: &'a [Work]) -> Fut<'a, Result<()>> {
        match self.process.has_died() {
            true => Box::pin(ready(Ok(()))),
            false => self.store.note(run, start, work),
        }
    }

    fn sign_of_life(&self) -> Fut<'_, Result<()>> {
        self.store.sign_of_life()
    }

    fn release(&self, owner: i64) -> Fut<'_, Result<()>> {
        // The functions of a dead process are dropped here, and would give their parts back. A process that was killed cannot do that.
        if self.process.has_died() {
            return Box::pin(ready(Ok(())));
        }
        let release = self.store.release(owner);
        let its = lock(&self.owners).get(&owner).cloned();
        match its.filter(|act| act.what == What::Took) {
            Some(act) => {
                let act = Act {
                    what: What::GaveBack,
                    ..act
                };
                Box::pin(self.process.does(act, release, |()| true))
            }
            None => release,
        }
    }

    fn room(&self, is_urgent: bool) -> Fut<'_, Room> {
        self.store.room(is_urgent)
    }

    fn begin<'a>(&'a self, claim: &'a Claim) -> Fut<'a, Result<Tx>> {
        Box::pin(self.writes(claim, self.store.begin(claim)))
    }

    fn gone<'a>(&'a self, tx: &Tx) -> Fut<'a, BoxError> {
        self.store.gone(tx)
    }

    fn has_savepoints(&self) -> bool {
        self.store.has_savepoints()
    }

    fn begin_with_savepoint<'a>(&'a self, claim: &'a Claim) -> Fut<'a, Result<Tx>> {
        Box::pin(self.writes(claim, self.store.begin_with_savepoint(claim)))
    }

    fn savepoint<'a>(&'a self, tx: &'a mut Tx) -> Fut<'a, Result<(), CommitError>> {
        Box::pin(self.process.asks(self.store.savepoint(tx)))
    }

    fn back_to_savepoint<'a>(
        &'a self,
        tx: &'a mut Tx,
        claim: &'a Claim,
    ) -> Fut<'a, Result<(), CommitError>> {
        Box::pin(self.process.asks(self.store.back_to_savepoint(tx, claim)))
    }

    fn check<'a>(&'a self, tx: &'a mut Tx, claim: &'a Claim) -> Fut<'a, Result<(), CommitError>> {
        Box::pin(self.process.asks(self.store.check(tx, claim)))
    }

    fn commit<'a>(
        &'a self,
        tx: Tx,
        claim: &'a Claim,
        save: &'a Save,
    ) -> Fut<'a, Result<(), CommitError>> {
        Box::pin(async move {
            let process = &self.process;
            let _turn = process.case.turn().await;
            let act = Act::save(claim, save, process.case.of_part(claim));
            if process.meets(process.case.before(&act)).await == Goes::Undoes {
                process.asks(self.store.rollback(tx)).await;
                let why = "the database has undone the transaction, as this test wants it";
                return Err(CommitError::Refused(OfTheEngine(why.into()).into()));
            }
            let saved = process.asks(self.store.commit(tx, claim, save)).await;
            if saved.is_ok() {
                process.case.saved(claim, save, &act);
                process.meets(process.case.after(&act)).await;
            }
            saved
        })
    }

    fn rollback<'a>(&'a self, tx: Tx) -> Fut<'a, ()> {
        Box::pin(self.process.asks(self.store.rollback(tx)))
    }

    fn settle<'a>(&'a self, claim: &'a Claim, seq: i64) -> Fut<'a, Result<Settled>> {
        Box::pin(self.process.asks(self.store.settle(claim, seq)))
    }

    fn cause(&self, error: &(dyn StdError + 'static)) -> Option<Cause> {
        self.store.cause(error)
    }

    fn words(&self, error: &(dyn StdError + 'static)) -> Option<String> {
        self.store.words(error)
    }

    fn prepare(&self) -> Fut<'_, Result<(), Error>> {
        self.store.prepare()
    }

    fn now(&self) -> Fut<'_, Result<SystemTime, Error>> {
        self.store.now()
    }

    fn abandon<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<(), Error>> {
        self.store.abandon(job, key)
    }

    fn again<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<(), Error>> {
        self.store.again(job, key)
    }

    fn unblock<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<(), Error>> {
        self.store.unblock(job, key)
    }

    fn stop<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<u64, Error>> {
        self.store.stop(job, key)
    }

    fn drop_step<'a>(
        &'a self,
        job: &'a str,
        key: &'a str,
        step: &'a str,
    ) -> Fut<'a, Result<(), Error>> {
        self.store.drop_step(job, key, step)
    }

    fn runs<'a>(&'a self, query: &'a RunQuery) -> Fut<'a, Result<Vec<RunInfo>, Error>> {
        Box::pin(self.process.asks(self.store.runs(query)))
    }

    fn find<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<Option<RunInfo>, Error>> {
        Box::pin(self.process.asks(self.store.find(job, key)))
    }

    fn starts(&self, run: i64, limit: u32) -> Fut<'_, Result<Vec<StartInfo>, Error>> {
        Box::pin(self.process.asks(self.store.starts(run, limit)))
    }

    fn steps(&self, run: i64) -> Fut<'_, Result<Vec<StepInfo>, Error>> {
        Box::pin(self.process.asks(self.store.steps(run)))
    }

    fn rejects(&self, run: i64, skip: u64, limit: u32) -> Fut<'_, Result<Vec<RejectInfo>, Error>> {
        Box::pin(self.process.asks(self.store.rejects(run, skip, limit)))
    }

    fn delete(&self, ended: Duration) -> Fut<'_, Result<u64, Error>> {
        self.store.delete(ended)
    }
}
