//! What a process is doing: in its log, and for its parent, which waits for certain points.

use batchwright::Result;
use batchwright::store::{
    Beat, Cause, Claim, CommitError, Done, Ending, Finished, Fut, Opened, RejectInfo, Room,
    RunInfo, RunQuery, Save, Settled, StartInfo, StepId, StepInfo, Store, Take, Unfinished, Work,
};
use batchwright::{BoxError, Error};
use serde_json::Value;
use std::collections::{BTreeMap, HashSet};
use std::error::Error as StdError;
use std::fmt::{Debug, Display};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub static LOG: Log = Log {
    going: Mutex::new(BTreeMap::new()),
    count: AtomicU64::new(0),
};

/// The log goes to stderr. Everything in it has a number, so that the end can be found for each
/// beginning.
pub struct Log {
    going: Mutex<BTreeMap<u64, (Instant, String)>>,
    count: AtomicU64,
}

/// Something that goes on until it ends or is dropped.
pub struct Going(Option<u64>);

impl Log {
    pub fn begin(&self, point: &'static str, what: impl Display) -> Going {
        let number = self.count.fetch_add(1, Relaxed);
        let text = format!("{point} {what}");
        line(format_args!("{number} > {text}"));
        let going = (Instant::now(), text);
        self.going.lock().unwrap().insert(number, going);
        // The parent reads this. It may be waiting for this point to do something bad.
        println!("{point}");
        Going(Some(number))
    }

    /// Writes down what is going on right now.
    pub fn show(&self) {
        for (number, (since, text)) in &*self.going.lock().unwrap() {
            line(format_args!(
                "{number} ! {text}, for {:?} by now",
                since.elapsed()
            ));
        }
    }
}

impl Going {
    pub fn end(mut self, how: impl Debug) {
        let short: String = format!("{how:?}").chars().take(500).collect();
        self.gone(&short);
    }

    fn gone(&mut self, how: &str) {
        if let Some(number) = self.0.take() {
            LOG.going.lock().unwrap().remove(&number);
            line(format_args!("{number} < {how}"));
        }
    }
}

impl Drop for Going {
    fn drop(&mut self) {
        self.gone("dropped");
    }
}

fn line(text: impl Display) {
    eprintln!("{} {text}", now());
}

/// How many transactions a process has asked for without hearing that they are there, by its log. It can have died before the answer.
pub fn begun_without_an_answer(log: &str) -> usize {
    let mut asked = HashSet::new();
    for line in log.lines() {
        // Such as "71234.000123 17 > begin load[0] as 42" and "71234.000456 17 < Ok(())".
        let mut words = line.splitn(5, ' ').skip(1);
        match [(); 4].map(|()| words.next().unwrap_or_default()) {
            [number, ">", "begin" | "begin_with_savepoint", _] => asked.insert(number),
            [number, "<", "Ok(())", _] => asked.remove(number),
            _ => false,
        };
    }
    asked.len()
}

/// The time in seconds, without the first digits. It is the same in every process.
pub fn now() -> String {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    format!("{:05}.{:06}", now.as_secs() % 100_000, now.subsec_micros())
}

/// A store that writes down every call.
#[derive(Clone)]
pub struct Traced<S>(pub S);

fn traced<'a, T: Debug + 'a>(
    point: &'static str,
    what: impl Display + Send + 'a,
    call: Fut<'a, T>,
) -> Fut<'a, T> {
    Box::pin(async move {
        let going = LOG.begin(point, what);
        let answer = call.await;
        going.end(&answer);
        answer
    })
}

fn part(claim: &Claim) -> String {
    format!("{}[{}] as {}", claim.at.step, claim.part, claim.owner)
}

impl<S: Store> Store for Traced<S> {
    type Tx = S::Tx;

    fn open<'a>(
        &'a self,
        job: &'a str,
        key: &'a str,
        params: &'a Value,
        start: i64,
        lease: Duration,
        alone: bool,
    ) -> Fut<'a, Result<Opened>> {
        let open = self.0.open(job, key, params, start, lease, alone);
        traced("open", key, open)
    }

    fn finish<'a>(
        &'a self,
        run: i64,
        start: i64,
        ending: &'a Ending,
        begun: &'a [String],
    ) -> Fut<'a, Result<Finished>> {
        let what = format!("{ending:?} after {begun:?}");
        traced("finish", what, self.0.finish(run, start, ending, begun))
    }

    fn unfinished<'a>(
        &'a self,
        run: i64,
        within: &'a str,
        begun: &'a [String],
    ) -> Fut<'a, Result<Vec<Unfinished>>> {
        let what = format!("{within} of {begun:?}");
        traced("unfinished", what, self.0.unfinished(run, within, begun))
    }

    fn begun<'a>(&'a self, run: i64, within: &'a str) -> Fut<'a, Result<Vec<String>>> {
        traced("begun", within, self.0.begun(run, within))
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
        let around_it = around.map(part).unwrap_or_default();
        let parts = inputs.len();
        let what = format!("{} into {parts}, in {around_it:?} after {seen:?}", at.step);
        let split = self.0.split(at, start, inputs, around, seen, formerly);
        traced("split", what, split)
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
        let what = format!("{} as {owner}, not {except:?}, after {seen:?}", at.step);
        let take = self.0.take(at, start, owner, lease, except, seen);
        traced("take", what, take)
    }

    fn done<'a>(&'a self, at: &'a StepId) -> Fut<'a, Result<Option<Done>>> {
        traced("done", &at.step, self.0.done(at))
    }

    fn rejected<'a>(&'a self, at: &'a StepId) -> Fut<'a, Result<u64>> {
        traced("rejected", &at.step, self.0.rejected(at))
    }

    fn fail<'a>(
        &'a self,
        at: &'a StepId,
        start: i64,
        failure: &'a str,
        formerly: &'a [String],
    ) -> Fut<'a, Result<()>> {
        let what = format!("{}: {failure}", at.step);
        traced("fail", what, self.0.fail(at, start, failure, formerly))
    }

    fn beat<'a>(
        &'a self,
        start: i64,
        lease: Duration,
        owners: &'a [(i64, Duration)],
    ) -> Fut<'a, Result<Beat>> {
        let what = format!("{owners:?}");
        traced("beat", what, self.0.beat(start, lease, owners))
    }

    fn note<'a>(&'a self, run: i64, start: i64, work: &'a [Work]) -> Fut<'a, Result<()>> {
        traced("note", format!("{work:?}"), self.0.note(run, start, work))
    }

    fn sign_of_life(&self) -> Fut<'_, Result<()>> {
        self.0.sign_of_life()
    }

    fn release(&self, owner: i64) -> Fut<'_, Result<()>> {
        traced("release", owner, self.0.release(owner))
    }

    fn room(&self, is_urgent: bool) -> Fut<'_, Room> {
        self.0.room(is_urgent)
    }

    fn begin<'a>(&'a self, claim: &'a Claim) -> Fut<'a, Result<S::Tx>> {
        Box::pin(async move {
            let going = LOG.begin("begin", part(claim));
            let tx = self.0.begin(claim).await;
            going.end(tx.as_ref().map(|_| ()));
            tx
        })
    }

    fn gone<'a>(&'a self, tx: &S::Tx) -> Fut<'a, BoxError> {
        self.0.gone(tx)
    }

    fn has_savepoints(&self) -> bool {
        self.0.has_savepoints()
    }

    fn begin_with_savepoint<'a>(&'a self, claim: &'a Claim) -> Fut<'a, Result<S::Tx>> {
        Box::pin(async move {
            let going = LOG.begin("begin_with_savepoint", part(claim));
            let tx = self.0.begin_with_savepoint(claim).await;
            going.end(tx.as_ref().map(|_| ()));
            tx
        })
    }

    fn savepoint<'a>(&'a self, tx: &'a mut S::Tx) -> Fut<'a, Result<(), CommitError>> {
        traced("savepoint", "", self.0.savepoint(tx))
    }

    fn back_to_savepoint<'a>(
        &'a self,
        tx: &'a mut S::Tx,
        claim: &'a Claim,
    ) -> Fut<'a, Result<(), CommitError>> {
        let back = self.0.back_to_savepoint(tx, claim);
        traced("back_to_savepoint", part(claim), back)
    }

    fn check<'a>(
        &'a self,
        tx: &'a mut S::Tx,
        claim: &'a Claim,
    ) -> Fut<'a, Result<(), CommitError>> {
        traced("check", part(claim), self.0.check(tx, claim))
    }

    fn commit<'a>(
        &'a self,
        tx: S::Tx,
        claim: &'a Claim,
        save: &'a Save,
    ) -> Fut<'a, Result<(), CommitError>> {
        let position = save.position.as_ref().map(Value::to_string);
        let what = format!(
            "{} seq {} at {} {:?} done {} sending {:?} aside {} inside {:?}",
            part(claim),
            save.seq,
            position.unwrap_or_default(),
            save.counts,
            save.done,
            save.sending.as_ref().map(Value::to_string),
            save.rejects.len(),
            save.inside.as_ref().map(|inside| &inside.begun),
        );
        traced("commit", what, self.0.commit(tx, claim, save))
    }

    fn rollback<'a>(&'a self, tx: S::Tx) -> Fut<'a, ()> {
        traced("rollback", "", self.0.rollback(tx))
    }

    fn settle<'a>(&'a self, claim: &'a Claim, seq: i64) -> Fut<'a, Result<Settled>> {
        let what = format!("{} seq {seq}", part(claim));
        traced("settle", what, self.0.settle(claim, seq))
    }

    fn cause(&self, error: &(dyn StdError + 'static)) -> Option<Cause> {
        let cause = self.0.cause(error);
        line(format_args!("? {cause:?}: {error:?}"));
        cause
    }

    fn words(&self, error: &(dyn StdError + 'static)) -> Option<String> {
        self.0.words(error)
    }

    fn prepare(&self) -> Fut<'_, Result<(), Error>> {
        self.0.prepare()
    }

    fn now(&self) -> Fut<'_, Result<SystemTime, Error>> {
        self.0.now()
    }

    fn abandon<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<(), Error>> {
        self.0.abandon(job, key)
    }

    fn again<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<(), Error>> {
        self.0.again(job, key)
    }

    fn unblock<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<(), Error>> {
        self.0.unblock(job, key)
    }

    fn stop<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<u64, Error>> {
        self.0.stop(job, key)
    }

    fn drop_step<'a>(
        &'a self,
        job: &'a str,
        key: &'a str,
        step: &'a str,
    ) -> Fut<'a, Result<(), Error>> {
        self.0.drop_step(job, key, step)
    }

    fn runs<'a>(&'a self, query: &'a RunQuery) -> Fut<'a, Result<Vec<RunInfo>, Error>> {
        self.0.runs(query)
    }

    fn find<'a>(&'a self, job: &'a str, key: &'a str) -> Fut<'a, Result<Option<RunInfo>, Error>> {
        self.0.find(job, key)
    }

    fn starts(&self, run: i64, limit: u32) -> Fut<'_, Result<Vec<StartInfo>, Error>> {
        self.0.starts(run, limit)
    }

    fn steps(&self, run: i64) -> Fut<'_, Result<Vec<StepInfo>, Error>> {
        self.0.steps(run)
    }

    fn rejects(&self, run: i64, skip: u64, limit: u32) -> Fut<'_, Result<Vec<RejectInfo>, Error>> {
        self.0.rejects(run, skip, limit)
    }

    fn delete(&self, ended: Duration) -> Fut<'_, Result<u64, Error>> {
        self.0.delete(ended)
    }
}

/// For errors in the log and in reports: with everything that caused them.
pub fn chain(error: &BoxError) -> String {
    let causes = std::iter::successors(Some(&**error as &(dyn StdError + 'static)), |e| {
        (*e).source()
    });
    causes
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(": ")
}
