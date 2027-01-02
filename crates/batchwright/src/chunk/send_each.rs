//! Sends the items of a chunk, and hears of each what became of it (R22 to R24).

use super::fill::Intake;
use super::flow::{
    Flow, Foreseen, ends_the_step, in_doubt, is_back, is_fatal, may_have_arrived, note,
};
use super::piece::{Bad, Chunk};
use super::tries::{Failed, Failures, Place, Waiting, tried};
use super::{Doubt, Process, Reading, Uses};
use crate::error::{BoxError, Error, ErrorKind, Result};
use crate::json;
use crate::progress::Phase;
use crate::shared::stopped;
use crate::source::Source;
use crate::step::Next;
use crate::store::{Cause, Counts, Reject, Save};
use futures_util::stream::{FuturesUnordered, StreamExt};
use serde::Serialize;
use serde_json::Value;
use std::collections::BTreeMap;
use std::mem;

/// How the items of a chunk go out.
pub(super) trait Sends<O, A> {
    /// Whether there is one call for each of them.
    const ONE: bool;
    /// Sends these items. Returns what it has heard of each, and nothing of one that did not go out at all. An error is about
    /// all of them.
    async fn send<Tx: Send + 'static>(
        &self,
        call: Call<'_, '_, Tx>,
        items: &[O],
        again: bool,
    ) -> Result<Vec<Option<Result<A>>>>;
}

/// With one call for all of them.
pub(super) struct Each<W>(pub(super) W);

/// With one call for each, and some of these at the same time.
pub(super) struct One<W>(pub(super) W);

/// What a call has to know about the chunk.
pub(super) struct Call<'f, 'a, Tx: Send + 'static> {
    flow: &'f Flow<'a, Tx>,
    doubt: Doubt,
    /// Which of the records each item is.
    at: &'f [usize],
    failures: &'f BTreeMap<usize, Failures>,
    end: Foreseen,
    /// How many items are in doubt by now.
    in_doubt: u64,
}

impl<O, A, W: AsyncFn(&[O], bool) -> Result<Vec<Result<A>>>> Sends<O, A> for Each<W> {
    const ONE: bool = false;

    async fn send<Tx: Send + 'static>(
        &self,
        call: Call<'_, '_, Tx>,
        items: &[O],
        again: bool,
    ) -> Result<Vec<Option<Result<A>>>> {
        let answers = call.flow.held.shared.guard(self.0(items, again)).await?;
        if answers.len() != items.len() {
            let (got, sent) = (answers.len(), items.len());
            let what = format!("the function returned {got} results for {sent} items");
            return Err(call.flow.error(ErrorKind::Misuse, what).into());
        }
        Ok(answers.into_iter().map(Some).collect())
    }
}

impl<O, A, W: AsyncFn(&O, bool) -> Result<A>> Sends<O, A> for One<W> {
    const ONE: bool = true;

    /// An item that ends the step, or as many calls in a row that fail as may be under way, and no other item goes out (R19).
    async fn send<Tx: Send + 'static>(
        &self,
        mut call: Call<'_, '_, Tx>,
        items: &[O],
        again: bool,
    ) -> Result<Vec<Option<Result<A>>>> {
        let (shared, at_once) = (&call.flow.held.shared, call.flow.sizes.at_once);
        let send = async |nth: usize| (nth, shared.guard(self.0(&items[nth], again)).await);
        let mut answers: Vec<_> = items.iter().map(|_| None).collect();
        let (mut running, mut next, mut in_a_row) = (FuturesUnordered::new(), 0, 0);
        loop {
            while running.len() < at_once && in_a_row < at_once && next < items.len() {
                if call.end.is_behind(call.at[next]) {
                    break;
                }
                running.push(send(next));
                next += 1;
            }
            let Some((nth, answer)) = running.next().await else {
                return Ok(answers);
            };
            in_a_row = match &answer {
                Err(e) if shared.cause(e) == Cause::Passing => in_a_row + 1,
                _ => 0,
            };
            if let Err(e) = &answer {
                call.look_at(call.at[nth], e);
            }
            answers[nth] = Some(answer);
        }
    }
}

impl<Tx: Send + 'static> Call<'_, '_, Tx> {
    /// Takes note of what the error of an item means for those that did not go out yet.
    fn look_at(&mut self, at: usize, error: &BoxError) {
        let (shared, sizes) = (&self.flow.held.shared, self.flow.sizes);
        if is_fatal(error) {
            return self.end.is_at(0);
        }
        if ends_the_step(error) || shared.may_be_stopping() {
            return self.end.is_at(at);
        }
        if shared.cause(error) == Cause::Passing {
            if self.doubt == Doubt::Record && !is_back(error) {
                self.in_doubt += 1;
                if self.in_doubt > sizes.max_in_doubt.unwrap_or(0) {
                    self.end.is_at(at);
                }
                return;
            }
            let mut failures = self.failures.get(&at).copied().unwrap_or_default();
            if failures.add(self.flow.place(error), sizes.tries).is_ok() {
                return;
            }
        }
        self.end.sets_aside(at);
    }
}

impl<Tx: Send + 'static, S: Source, P> Reading<Tx, S, P> {
    pub(super) async fn send_each_and<A, W, T>(
        self,
        doubt: Doubt,
        send: W,
        then: T,
        writes_too: bool,
    ) -> Result<Counts, Error>
    where
        P: Process<S::Item>,
        W: Sends<P::Out, A>,
        T: AsyncFn(&mut Tx, &[(P::Out, Option<A>)]) -> Result<()>,
    {
        let Reading {
            target,
            source,
            process,
            mut sizes,
            keep,
        } = self;
        if W::ONE {
            // So that a crash leaves no more in doubt than what was under way.
            sizes.chunk.get_or_insert(sizes.at_once);
        }
        let name = target.name();
        let mut work = target.begin()?;
        let uses = Uses {
            one: P::WORKS || W::ONE,
            each: true,
            sends: Some(doubt),
        };
        sizes.check(uses, &work, name)?;
        loop {
            let held = match work.next().await? {
                Next::Done(done) => return Ok(done.counts),
                Next::Part(held) => held,
            };
            let worked = held.watch(async {
                let _busy = held.shared.busy();
                held.has_no_steps().await?;
                let mut flow = Flow::new(&held, sizes);
                (flow.maybe, flow.settled) = flow.noted::<S::Position>()?;
                flow.writes_too = writes_too;
                let intake = Intake::new(&flow, &source, &process, keep);
                flow.send_each(intake, doubt, &send, &then).await?;
                Ok(flow.done())
            });
            let worked = worked.await;
            if let Some(done) = work.end(&held, worked).await? {
                return Ok(done.counts);
            }
        }
    }
}

pub(super) async fn nothing_of_each<Tx, O, A>(_: &mut Tx, _: &[(O, Option<A>)]) -> Result<()> {
    Ok(())
}

impl<Tx: Send + 'static> Flow<'_, Tx> {
    async fn send_each<S, P, A, W, T>(
        &mut self,
        mut intake: Intake<'_, S, P>,
        doubt: Doubt,
        send: &W,
        then: &T,
    ) -> Result<(), Error>
    where
        S: Source,
        P: Process<S::Item>,
        W: Sends<P::Out, A>,
        T: AsyncFn(&mut Tx, &[(P::Out, Option<A>)]) -> Result<()>,
    {
        loop {
            self.may_go_on()?;
            let (chunk, failed) = self.collect(&mut intake, doubt).await;
            let done = chunk.done;
            if failed.is_none() || !chunk.places.is_empty() {
                let sent = self.send_items(chunk, &mut intake, doubt, send, then).await;
                sent.map_err(|e| e.and(&failed))?;
            }
            match failed {
                Some(error) => return Err(error),
                None if done => return Ok(()),
                None => {}
            }
        }
    }

    /// Sends the items of a chunk until something has become of each of them.
    async fn send_items<S, P, A, W, T>(
        &mut self,
        chunk: Chunk<P::Out, S::Position>,
        intake: &mut Intake<'_, S, P>,
        doubt: Doubt,
        send: &W,
        then: &T,
    ) -> Result<(), Error>
    where
        S: Source,
        P: Process<S::Item>,
        W: Sends<P::Out, A>,
        T: AsyncFn(&mut Tx, &[(P::Out, Option<A>)]) -> Result<()>,
    {
        let is_doubtful = chunk.again && doubt == Doubt::Record;
        let mut posting = Posting::new(self, chunk)?;
        if is_doubtful {
            for (at, item) in mem::take(&mut posting.open) {
                posting.is_in_doubt(at, item, "it may have been sent");
            }
        }
        let mut waiting = Waiting::new(self.held);
        loop {
            let mut round = match posting.open.is_empty() {
                true => Round::default(),
                false => self.send_round(&mut posting, doubt, send).await?,
            };
            let what = match posting.settled.is_empty() {
                true => "cannot save how far the step has come",
                false => "some items were sent, but this cannot be saved",
            };
            let before = posting.passed;
            let save = self.save_posting(&mut posting, &mut round).await?;
            let items = mem::take(&mut posting.settled);
            let has_function = self.writes_too && !items.is_empty();
            let then = async |tx: &mut Tx| then(tx, &items).await;
            let saved = self.commit_sent(&save, what, has_function, &then).await;
            saved.map_err(|e| e.and(&round.end))?;
            self.after(&save);
            if posting.passed > before {
                let last = &posting.keys[posting.passed - 1];
                intake.saved(self, last, save.done).await;
            }
            if let Some(error) = round.end {
                return Err(error);
            }
            if posting.open.is_empty() {
                return Ok(());
            }
            if round.is_progress {
                waiting.goes_on();
            }
            // Without a reason to wait only those are left that go out on their own, because they may have been sent before.
            if let Some(pause) = waiting.pause(round.failed)? {
                self.held.rest(pause).await?;
            }
        }
    }

    /// Notes the items that have to go out, sends them, and looks at what became of each (R22, R23).
    async fn send_round<O, K, A>(
        &mut self,
        posting: &mut Posting<O, K, A>,
        doubt: Doubt,
        send: &impl Sends<O, A>,
    ) -> Result<Round, Error> {
        // The function is told whether its items may have been sent before, so all of them were, or none. If there are some of each
        // kind, they take turns.
        let is_doubtful = |at: usize| self.is_in_doubt(&posting.places[at]);
        let is_next = |at: usize| posting.last.is_some_and(|last| is_doubtful(at) != last);
        let next = posting.open.iter().find(|(at, _)| is_next(*at));
        let again = is_doubtful(next.unwrap_or(&posting.open[0]).0);
        let open = mem::take(&mut posting.open);
        let (these, others): (Vec<_>, Vec<_>) = open
            .into_iter()
            .partition(|(at, _)| is_doubtful(*at) == again);
        (posting.open, posting.last) = (others, Some(again));
        let (at, items): (Vec<_>, Vec<_>) = these.into_iter().unzip();
        let places: Vec<_> = at.iter().map(|at| posting.places[*at].clone()).collect();
        if again {
            self.held.confirm().await?;
        } else {
            // As for a whole chunk: nothing that can fail may come between the note and the function.
            self.held.secure().await?;
            self.save_note(&places).await?;
            self.held.secure().await?;
        }
        let failed = at.iter().filter(|at| posting.failures.contains_key(at));
        self.tried_again(failed.count());

        let mut round = Round::default();
        let answers = {
            let _writes = self.held.tally.measure(Phase::Write);
            let call = Call {
                flow: self,
                doubt,
                // They count from the position, as the limit does.
                at: &at.iter().map(|at| at - posting.passed).collect::<Vec<_>>(),
                failures: &posting.failures_from_the_position(),
                end: Foreseen::new(self.known_limit(), &posting.bad()),
                in_doubt: self.in_doubt() + posting.doubts.len() as u64,
            };
            send.send(call, &items, again).await
        };
        let answers = match answers {
            Ok(answers) => answers,
            Err(error) => {
                let (first, last) = (&places[0], &places[places.len() - 1]);
                let shown = |place| self.held.shared.shown(place);
                let which = format!("from {} to {}", shown(first), shown(last));
                let what = match is_back(&error) {
                    true => format!("cannot send the items {which}"),
                    false => may_have_arrived(&format!("the chunk {which}"), doubt),
                };
                self.none_accepted(
                    what,
                    error,
                    doubt,
                    at.into_iter().zip(items),
                    posting,
                    &mut round,
                );
                return Ok(round);
            }
        };
        for ((at, item), answer) in at.into_iter().zip(items).zip(answers) {
            match answer {
                Some(Ok(answer)) => {
                    posting.settle(at, item, Some(answer));
                    round.is_progress = true;
                }
                Some(Err(error)) => {
                    self.not_accepted((at, item, again), error, doubt, posting, &mut round);
                }
                // It did not go out at all.
                None => posting.open.push((at, item)),
            }
        }
        posting.open.sort_by_key(|(at, _)| *at);
        Ok(round)
    }

    /// Looks at an error that is about all items of a call.
    fn none_accepted<O, K, A>(
        &mut self,
        what: String,
        error: BoxError,
        doubt: Doubt,
        items: impl Iterator<Item = (usize, O)>,
        posting: &mut Posting<O, K, A>,
        round: &mut Round,
    ) {
        let shared = &self.held.shared;
        let (is_back, is_over) = (is_back(&error), shared.may_be_stopping());
        let passes = shared.cause(&error) == Cause::Passing;
        // Nobody knows whether they have arrived, and they must not go out again. So they are recorded at once (R22).
        if !is_back && doubt == Doubt::Record {
            let reason = self.lost_reason(&*error);
            items.for_each(|(at, item)| posting.is_in_doubt(at, item, &reason));
            round.is_progress = true;
            if is_over || ends_the_step(&error) || self.is_too_doubtful(posting.doubts.len()) {
                round.ends(self.unanswered(what, error));
            }
            return;
        }
        for (at, item) in items {
            if !is_back {
                self.may_have_arrived(&posting.places[at]);
            }
            posting.open.push((at, item));
        }
        posting.open.sort_by_key(|(at, _)| *at);
        if !passes {
            return round.ends(self.failed(what, error));
        }
        // It is about all of them, so none of them is to blame, however often this happens.
        let place = self.place(&error);
        if let Ok(again) = posting.together.add(place, None) {
            let error = self.stayed(what, error);
            round.failed.add(error, again, posting.together.since);
        }
    }

    /// Looks at the error of an item that did not go out, or of which nobody knows.
    fn not_accepted<O, K, A>(
        &mut self,
        (at, item, again): (usize, O, bool),
        error: BoxError,
        doubt: Doubt,
        posting: &mut Posting<O, K, A>,
        round: &mut Round,
    ) {
        let shared = &self.held.shared;
        let place = &posting.places[at];
        let which = format!("the item at {}", shared.shown(place));
        let (is_back, is_over) = (is_back(&error), shared.may_be_stopping());
        let what = match is_back {
            true => format!("{which} cannot be sent"),
            false => may_have_arrived(&which, doubt),
        };
        let passes = shared.cause(&error) == Cause::Passing;
        let ends = ends_the_step(&error) && !passes || is_over;
        // It may have arrived, unless the function says something else. An error that does not pass is an answer, if it is
        // about the item.
        if !is_back && doubt == Doubt::Record && (passes || ends) {
            posting.is_in_doubt(at, item, &self.lost_reason(&*error));
            round.is_progress = true;
            // Of several without an answer the step ends with the first one that is too many.
            if ends || self.is_too_doubtful(posting.doubts.len()) {
                round.ends(self.unanswered(what, error));
            }
            return;
        }
        if !is_back {
            self.may_have_arrived(&posting.places[at]);
        }
        if ends {
            posting.open.push((at, item));
            let error = self.failed(what, error);
            return round.ends(match is_over {
                true => stopped().because(error),
                false => error,
            });
        }
        let (mut error, mut again) = (error, again);
        if passes {
            let failures = posting.failures.entry(at).or_default();
            match failures.add(self.place(&error), self.sizes.tries) {
                Ok(next) => {
                    let since = failures.since;
                    round.failed.add(self.stayed(what, error), next, since);
                    return posting.open.push((at, item));
                }
                Err(times) => {
                    error = tried(times, error);
                    again |= !is_back;
                }
            }
        }
        let reject = Reject {
            position: posting.places[at].clone(),
            kind: "send",
            reason: self.reason(again, &error),
            item: posting.text(at),
        };
        posting.fates[at] = Fate::Bad(Bad {
            at,
            reject,
            error: Some(error),
        });
        round.is_progress = true;
    }

    /// What the step ends with if there is no answer, and no more of these are allowed.
    pub(super) fn unanswered(&self, what: String, error: BoxError) -> Error {
        let shared = &self.held.shared;
        let error = match shared.cause(&error) {
            Cause::Passing => self.stayed(what, error),
            _ => self.failed(what, error),
        };
        match shared.may_be_stopping() {
            true => stopped().because(error),
            false => error,
        }
    }

    /// What an error that passes is counted as.
    fn place(&self, error: &BoxError) -> Place {
        match self.held.shared.cause_in_database(error) {
            Cause::Passing => Place::Database,
            _ => Place::Work,
        }
    }

    fn may_have_arrived(&mut self, place: &Value) {
        self.maybe.insert(json::key(place), place.clone());
    }

    /// What is saved after a round. The position moves to the first record with which something is still to be done. A bad item
    /// is recorded when the position comes to it, because the limit counts in the order of reading (R21).
    async fn save_posting<O, K, A>(
        &mut self,
        posting: &mut Posting<O, K, A>,
        round: &mut Round,
    ) -> Result<Save, Error> {
        let (before, records) = (posting.passed, posting.places.len());
        let mut rejects = mem::take(&mut posting.doubts);
        let in_doubt = rejects.len() as u64;
        let (mut limit, mut aside) = (self.known_limit(), 0);
        while posting.passed < records {
            let (at, here) = (posting.passed, posting.passed - before);
            // The step can end in front of a good one, whatever becomes of that.
            if let Some(why) = limit.is_over(here, aside, false) {
                round.ends(self.too_many(why, &Value::Null, None));
                break;
            }
            let is_bad = match &posting.fates[at] {
                Fate::Open => break,
                Fate::Settled => false,
                Fate::Bad(_) => true,
            };
            if is_bad && aside == 0 {
                // What was sent has to be noted, also after the wish to stop.
                limit = self.limit(self.held.shared.stubborn()).await?;
            }
            let with_it = aside + usize::from(is_bad);
            let is_last = posting.done && at + 1 == records;
            let why = limit.is_over(here, with_it, is_bad).or_else(|| {
                let at_the_end = limit.is_over_at_the_end(here + 1, with_it);
                at_the_end.filter(|_| is_last)
            });
            let bad = match mem::replace(&mut posting.fates[at], Fate::Settled) {
                Fate::Bad(bad) => Some(bad),
                _ => None,
            };
            let Some(why) = why else {
                rejects.extend(bad.map(|bad| bad.reject));
                (posting.passed, aside) = (at + 1, with_it);
                continue;
            };
            let place = &posting.places[at];
            let bad = bad.map(|Bad { reject, error, .. }| {
                posting.fates[at] = Fate::Open;
                let error = error.unwrap_or_else(|| reject.reason.into());
                (reject.kind, self.is_in_doubt(place), error)
            });
            round.ends(self.too_many(why, place, bad));
            break;
        }
        let mut read = 0;
        for (at, place) in posting.places.iter().enumerate() {
            let is_behind = at < posting.passed;
            if !is_behind && !matches!(posting.fates[at], Fate::Settled) {
                continue;
            }
            read += u64::from(!mem::replace(&mut posting.is_counted[at], true));
            let key = json::key(place);
            self.maybe.remove(&key);
            match is_behind {
                true => self.settled.remove(&key),
                false => self.settled.insert(key, place.clone()),
            };
        }
        let sent = posting
            .settled
            .iter()
            .filter(|(_, answer)| answer.is_some());
        let mut save = Save {
            position: (posting.passed > before).then(|| posting.places[posting.passed - 1].clone()),
            // If the step ends with an error, the next start comes to it once more, and finds nothing left to do.
            done: posting.done && posting.passed == records && round.end.is_none(),
            counts: Counts {
                read,
                written: sent.count() as u64,
                rejected: aside as u64,
                in_doubt,
            },
            rejects,
            ..Save::default()
        };
        if save.done {
            self.leave_the_rest(&mut save);
        }
        save.sending = note(&self.maybe, &[], &self.settled);
        Ok(self.next(save))
    }
}

/// The items of a chunk that go out one by one, or some of them again.
struct Posting<O, K, A> {
    /// The position of each record, and the same as JSON.
    keys: Vec<K>,
    places: Vec<Value>,
    texts: Vec<Option<String>>,
    fates: Vec<Fate>,
    /// Whether it is among those that were read, by what is saved.
    is_counted: Vec<bool>,
    /// How many records are behind the position.
    passed: usize,
    /// The items that have to go out, and which of the records each was.
    open: Vec<(usize, O)>,
    /// Whether those that went out last may have been sent before.
    last: Option<bool>,
    /// How often each item has failed, and how often a call for all of them.
    failures: BTreeMap<usize, Failures>,
    together: Failures,
    /// What is saved next: the items that were sent, with the answers, or without one if they are in doubt, and what is recorded about
    /// these.
    settled: Vec<(O, Option<A>)>,
    doubts: Vec<Reject>,
    /// Whether the source has no more.
    done: bool,
}

/// What has become of a record.
enum Fate {
    /// Its item has to go out.
    Open,
    /// Nothing is to be done with it any more.
    Settled,
    /// It is to blame, and this is not saved yet.
    Bad(Bad),
}

/// What came of sending some items once.
#[derive(Default)]
struct Round {
    /// Why some of them have to go out again.
    failed: Failed,
    /// Why the step ends.
    end: Option<Error>,
    /// Whether something has become of one of them.
    is_progress: bool,
}

impl Round {
    /// The step ends with the first of these errors. It says what the others say as well: whether the job can go on without the step
    /// (R4), and whether it is any use to go on (R21).
    fn ends(&mut self, error: Error) {
        self.end = Some(match self.end.take() {
            Some(first) => first.and([&error]),
            None => error,
        });
    }
}

impl<O, K, A> Posting<O, K, A> {
    fn new<Tx: Send + 'static>(flow: &Flow<'_, Tx>, chunk: Chunk<O, K>) -> Result<Self, Error>
    where
        K: Serialize,
    {
        let places = chunk.places.iter().map(|place| flow.json(place));
        let places = places.collect::<Result<Vec<_>, _>>()?;
        let is_counted = places.iter().map(|place| flow.is_settled(place)).collect();
        let mut fates: Vec<_> = places.iter().map(|_| Fate::Settled).collect();
        for at in &chunk.of {
            fates[*at] = Fate::Open;
        }
        let mut doubts = vec![];
        for bad in chunk.rejects {
            if bad.counts() {
                let at = bad.at;
                fates[at] = Fate::Bad(bad);
            } else {
                doubts.push(bad.reject);
            }
        }
        Ok(Posting {
            keys: chunk.places,
            places,
            texts: chunk.texts,
            fates,
            is_counted,
            passed: 0,
            open: chunk.of.into_iter().zip(chunk.items).collect(),
            last: None,
            failures: BTreeMap::new(),
            together: Failures::default(),
            settled: vec![],
            doubts,
            done: chunk.done,
        })
    }

    fn settle(&mut self, at: usize, item: O, answer: Option<A>) {
        self.fates[at] = Fate::Settled;
        self.settled.push((item, answer));
    }

    /// The item is recorded as one in doubt, and does not go out again.
    fn is_in_doubt(&mut self, at: usize, item: O, reason: &str) {
        let mut reject = in_doubt(self.places[at].clone(), reason);
        reject.item = self.text(at);
        self.doubts.push(reject);
        self.settle(at, item, None);
    }

    /// What is kept of a record.
    fn text(&self, at: usize) -> Option<String> {
        self.texts.get(at).cloned().flatten()
    }

    /// The records behind the position that are to blame, counted from there.
    fn bad(&self) -> Vec<usize> {
        let fates = self.fates[self.passed..].iter().enumerate();
        let bad = fates.filter(|(_, fate)| matches!(fate, Fate::Bad(_)));
        bad.map(|(at, _)| at).collect()
    }

    fn failures_from_the_position(&self) -> BTreeMap<usize, Failures> {
        let behind = self.failures.range(self.passed..);
        behind.map(|(at, its)| (at - self.passed, *its)).collect()
    }
}
