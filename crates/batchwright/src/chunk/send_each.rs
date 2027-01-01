//! Sends the items of a chunk, and hears of each what became of it (R22 to R24).

use super::fill::Intake;
use super::flow::{Flow, in_doubt, is_back, is_fatal, note};
use super::piece::{Bad, Chunk};
use super::tries::{Again, Failed, Failures, Place, Waiting, tried};
use super::{Doubt, Process, Reading};
use crate::error::{BoxError, Error, ErrorKind, Result, has};
use crate::json;
use crate::progress::Phase;
use crate::shared::stopped;
use crate::source::Source;
use crate::step::Next;
use crate::store::{Cause, Counts, Reject, Save};
use serde::Serialize;
use serde_json::Value;
use std::collections::BTreeMap;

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
        W: AsyncFn(&[P::Out], bool) -> Result<Vec<Result<A>>>,
        T: AsyncFn(&mut Tx, &[(P::Out, Option<A>)]) -> Result<()>,
    {
        let Reading {
            target,
            source,
            process,
            sizes,
            keep,
        } = self;
        let name = target.name();
        let mut work = target.begin()?;
        sizes.check(P::WORKS, true, &work, name)?;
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
        W: AsyncFn(&[P::Out], bool) -> Result<Vec<Result<A>>>,
        T: AsyncFn(&mut Tx, &[(P::Out, Option<A>)]) -> Result<()>,
    {
        loop {
            self.may_go_on()?;
            let (chunk, failed) = self.collect(&mut intake, doubt).await;
            let done = chunk.done;
            if failed.is_none() || !chunk.places.is_empty() {
                let sent = self.send_items(chunk, doubt, send, then).await;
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
    async fn send_items<O, K: Serialize, A>(
        &mut self,
        chunk: Chunk<O, K>,
        doubt: Doubt,
        send: &impl AsyncFn(&[O], bool) -> Result<Vec<Result<A>>>,
        then: &impl AsyncFn(&mut Tx, &[(O, Option<A>)]) -> Result<()>,
    ) -> Result<(), Error> {
        let is_doubtful = chunk.again && doubt == Doubt::Record;
        let mut posting = Posting::new(self, chunk)?;
        if is_doubtful {
            for (at, item) in std::mem::take(&mut posting.open) {
                let place = posting.places[at].clone();
                let reject = in_doubt(place, "it may have been sent");
                posting.doubts.push(reject);
                posting.settle(at, item, None);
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
            let save = self.save_posting(&mut posting, &mut round).await?;
            let items = std::mem::take(&mut posting.settled);
            let has_function = self.writes_too && !items.is_empty();
            let then = async |tx: &mut Tx| then(tx, &items).await;
            self.commit_sent(&save, what, has_function, &then).await?;
            self.after(&save);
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
    async fn send_round<O, A>(
        &mut self,
        posting: &mut Posting<O, A>,
        doubt: Doubt,
        send: &impl AsyncFn(&[O], bool) -> Result<Vec<Result<A>>>,
    ) -> Result<Round, Error> {
        // The function is told whether its items may have been sent before, so all of them were, or none. If there are some of each
        // kind, they take turns.
        let is_doubtful = |at: usize| self.is_in_doubt(&posting.places[at]);
        let is_next = |at: usize| posting.last.is_some_and(|last| is_doubtful(at) != last);
        let next = posting.open.iter().find(|(at, _)| is_next(*at));
        let again = is_doubtful(next.unwrap_or(&posting.open[0]).0);
        let open = std::mem::take(&mut posting.open);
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

        let mut round = Round::default();
        let sent = {
            let _writes = self.held.tally.measure(Phase::Write);
            self.held.shared.guard(send(&items, again)).await
        };
        let answers: Vec<_> = match sent {
            Ok(answers) if answers.len() == items.len() => answers.into_iter().map(Some).collect(),
            Ok(answers) => {
                let (got, sent) = (answers.len(), items.len());
                let what = format!("the function returned {got} results for {sent} items");
                round.ends(self.error(ErrorKind::Misuse, what));
                items.iter().map(|_| None).collect()
            }
            Err(error) => {
                let (first, last) = (&places[0], &places[places.len() - 1]);
                let what = format!("cannot send the items from {first} to {last}");
                let is_back = is_back(&error);
                let can_try = self.held.shared.cause(&error) == Cause::Passing
                    && (is_back || doubt == Doubt::Resend);
                match can_try {
                    true => {
                        // It is about all of them, so none of them is to blame, however often this happens.
                        let place = self.place(&error);
                        let again = posting.together.add(place, None).unwrap_or(Again::Later(1));
                        let error = self.stayed(what, error);
                        round.failed.add(error, again, posting.together.since);
                    }
                    false => round.ends(self.failed(what, error)),
                }
                if !is_back {
                    self.doubts(&places);
                }
                posting.open.extend(at.into_iter().zip(items));
                posting.open.sort_by_key(|(at, _)| *at);
                return Ok(round);
            }
        };
        for (((at, item), place), answer) in at.into_iter().zip(items).zip(places).zip(answers) {
            match answer {
                Some(Ok(answer)) => {
                    posting.settle(at, item, Some(answer));
                    round.is_progress = true;
                }
                Some(Err(error)) => {
                    let of = (at, place, again);
                    match self.not_accepted(of, error, doubt, posting, &mut round) {
                        Some(bad) => {
                            posting.fates[at] = Fate::Bad(bad);
                            round.is_progress = true;
                        }
                        None => posting.open.push((at, item)),
                    }
                }
                None => {
                    self.doubts(&[place]);
                    posting.open.push((at, item));
                }
            }
        }
        posting.open.sort_by_key(|(at, _)| *at);
        Ok(round)
    }

    /// Looks at the error of an item that did not go out, or of which nobody knows. Returns what is recorded about it, if it is to blame.
    /// Otherwise it stays open.
    fn not_accepted<O, A>(
        &mut self,
        (at, place, again): (usize, Value, bool),
        error: BoxError,
        doubt: Doubt,
        posting: &mut Posting<O, A>,
        round: &mut Round,
    ) -> Option<Bad> {
        // From now on it is in doubt, unless the function says that it did not go out.
        let is_back = is_back(&error);
        if !is_back {
            self.doubts(std::slice::from_ref(&place));
        }
        let shared = &self.held.shared;
        let what = || format!("the item at {place} cannot be sent");
        let is_passing = shared.cause(&error) == Cause::Passing;
        if is_fatal(&error) || has::<Error>(&*error) && !is_passing {
            round.ends(self.failed(what(), error));
            return None;
        }
        if shared.may_be_stopping() {
            round.ends(stopped().because(self.failed(what(), error)));
            return None;
        }
        let (mut error, mut again) = (error, again);
        if is_passing {
            // Nobody knows whether it has arrived, and it must not go out again (R23).
            if !is_back && doubt == Doubt::Record {
                round.ends(self.stayed(what(), error));
                return None;
            }
            let failures = posting.failures.entry(at).or_default();
            match failures.add(self.place(&error), self.sizes.tries) {
                Ok(next) => {
                    let since = failures.since;
                    round.failed.add(self.stayed(what(), error), next, since);
                    return None;
                }
                Err(times) => {
                    error = tried(times, error);
                    again |= !is_back;
                }
            }
        }
        let reject = Reject {
            position: place,
            kind: "send",
            reason: self.reason(again, &error),
            item: None,
        };
        Some(Bad {
            at,
            reject,
            error: Some(error),
        })
    }

    /// What an error that passes is counted as.
    fn place(&self, error: &BoxError) -> Place {
        match self.held.shared.cause_in_database(error) {
            Cause::Passing => Place::Database,
            _ => Place::Work,
        }
    }

    /// These may have been sent.
    fn doubts(&mut self, places: &[Value]) {
        for place in places {
            self.maybe.insert(json::key(place), place.clone());
        }
    }

    /// What is saved after a round. The position moves to the first record with which something is still to be done. A bad item is recorded
    /// when the position comes to it, because the limit counts in the order of reading (R21).
    async fn save_posting<O, A>(
        &mut self,
        posting: &mut Posting<O, A>,
        round: &mut Round,
    ) -> Result<Save, Error> {
        let before = posting.passed;
        let mut rejects = std::mem::take(&mut posting.doubts);
        let in_doubt = rejects.len() as u64;
        let (mut known, mut here) = (None, 0);
        while let Some(fate) = posting.fates.get_mut(posting.passed) {
            match std::mem::replace(fate, Fate::Settled) {
                Fate::Open => {
                    *fate = Fate::Open;
                    break;
                }
                Fate::Settled => {}
                Fate::Bad(Bad { reject, error, .. }) => {
                    let limit = match known {
                        Some(limit) => limit,
                        // What was sent has to be noted, also after the wish to stop.
                        None => *known.insert(self.limit(self.held.shared.stubborn()).await?),
                    };
                    if let Some(why) = limit.is_over(posting.passed - before, here + 1, true) {
                        *fate = Fate::Open;
                        let again = self.is_in_doubt(&reject.position);
                        let error = error.unwrap_or_else(|| reject.reason.into());
                        let bad = Some((reject.kind, again, error));
                        round.ends(self.too_many(why, &reject.position, bad));
                        break;
                    }
                    here += 1;
                    rejects.push(reject);
                }
            }
            posting.passed += 1;
        }
        let mut read = 0;
        for (at, place) in posting.places.iter().enumerate() {
            let is_behind = at < posting.passed;
            if !is_behind && !matches!(posting.fates[at], Fate::Settled) {
                continue;
            }
            read += u64::from(!std::mem::replace(&mut posting.is_counted[at], true));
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
            done: posting.done && posting.passed == posting.places.len(),
            counts: Counts {
                read,
                written: sent.count() as u64,
                rejected: here as u64,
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
struct Posting<O, A> {
    /// The position of each record.
    places: Vec<Value>,
    fates: Vec<Fate>,
    /// Whether it is among those that were read, by what is saved.
    is_counted: Vec<bool>,
    /// How many records are behind the position.
    passed: usize,
    /// The items that have to go out, and which of the records each was.
    open: Vec<(usize, O)>,
    /// Whether those that went out last may have been sent before.
    last: Option<bool>,
    /// How often each item has failed, and how often all of them together.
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

impl<O, A> Posting<O, A> {
    fn new<Tx: Send + 'static, K: Serialize>(
        flow: &Flow<'_, Tx>,
        chunk: Chunk<O, K>,
    ) -> Result<Self, Error> {
        let places = chunk.places.iter().map(|place| flow.json(place));
        let places = places.collect::<Result<Vec<_>, _>>()?;
        let is_counted = places.iter().map(|place| flow.is_settled(place)).collect();
        let mut fates: Vec<_> = places.iter().map(|_| Fate::Settled).collect();
        for at in &chunk.of {
            fates[*at] = Fate::Open;
        }
        let mut doubts = vec![];
        for bad in chunk.rejects {
            match bad.counts() {
                false => doubts.push(bad.reject),
                true => {
                    let at = bad.at;
                    fates[at] = Fate::Bad(bad);
                }
            }
        }
        Ok(Posting {
            places,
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
}
