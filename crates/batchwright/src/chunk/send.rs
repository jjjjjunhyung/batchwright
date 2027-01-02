//! Sends the items of a chunk together (R22 to R24).

use super::fill::Intake;
use super::flow::{Flow, ends_the_step, is_back, is_bad, may_have_arrived, note};
use super::piece::Chunk;
use super::{Doubt, Process, Reading, Uses};
use crate::error::{BoxError, Error, Result};
use crate::held::{Tried, lost};
use crate::json;
use crate::progress::Phase;
use crate::source::Source;
use crate::step::Next;
use crate::store::{Cause, Counts, Reject, Save};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::Value;
use tokio::time::Instant;

impl<Tx: Send + 'static, S: Source, P> Reading<Tx, S, P> {
    pub(super) async fn send_and<A, W, T>(
        self,
        doubt: Doubt,
        send: W,
        then: T,
        writes_too: bool,
    ) -> Result<Counts, Error>
    where
        P: Process<S::Item>,
        W: AsyncFn(&[P::Out], bool) -> Result<A>,
        T: AsyncFn(&mut Tx, &[P::Out], Option<&A>) -> Result<()>,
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
        let uses = Uses {
            one: P::WORKS,
            each: P::SAYS || S::WORKS,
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
                flow.send(intake, doubt, &send, &then).await?;
                Ok(flow.done())
            });
            let worked = worked.await;
            if let Some(done) = work.end(&held, worked).await? {
                return Ok(done.counts);
            }
        }
    }
}

/// What has become of a chunk.
enum Sent<A> {
    /// The function has returned this.
    Answer(A),
    /// It has only one item, and that is to blame.
    Bad(Reject),
    /// An earlier start may have sent it, and it does not go out again.
    Before,
    /// There is no answer, and it does not go out again. This is what is recorded, the error, and whether the step ends with it
    /// in any case.
    Lost(String, Error, bool),
}

pub(super) async fn nothing<Tx, O>(_: &mut Tx, _: &[O], _: Option<&()>) -> Result<()> {
    Ok(())
}

impl<Tx: Send + 'static> Flow<'_, Tx> {
    async fn send<S, P, A, W, T>(
        &mut self,
        mut intake: Intake<'_, S, P>,
        doubt: Doubt,
        send: &W,
        then: &T,
    ) -> Result<(), Error>
    where
        S: Source,
        P: Process<S::Item>,
        W: AsyncFn(&[P::Out], bool) -> Result<A>,
        T: AsyncFn(&mut Tx, &[P::Out], Option<&A>) -> Result<()>,
    {
        loop {
            self.may_go_on()?;
            let (mut chunk, failed) = self.collect(&mut intake, doubt).await;
            if failed.is_none() || !chunk.places.is_empty() {
                let sent = self.send_all(&mut chunk, doubt, send, then).await;
                sent.map_err(|e| e.and(&failed))?;
                if let Some(last) = chunk.places.last() {
                    intake.saved(self, last, chunk.done).await;
                }
            }
            match failed {
                Some(error) => return Err(error),
                None if chunk.done => return Ok(()),
                None => {}
            }
        }
    }

    /// Sends the items of a chunk, or records that they are in doubt, and saves the position.
    async fn send_all<O, K, A>(
        &mut self,
        chunk: &mut Chunk<O, K>,
        doubt: Doubt,
        send: &impl AsyncFn(&[O], bool) -> Result<A>,
        then: &impl AsyncFn(&mut Tx, &[O], Option<&A>) -> Result<()>,
    ) -> Result<(), Error>
    where
        K: Serialize + DeserializeOwned,
    {
        let mut save = self.save(chunk)?;
        let places = chunk.of.iter().map(|at| self.json(&chunk.places[*at]));
        let places = places.collect::<Result<Vec<_>, _>>()?;
        let sent = if places.is_empty() {
            None
        } else if chunk.again && doubt == Doubt::Record {
            Some(Sent::Before)
        } else {
            Some(self.send_chunk(chunk, &places, doubt, send).await?)
        };
        // What the step ends with, if there is no answer.
        let (mut answer, mut lost, mut is_bad) = (None, None, false);
        let is_in_doubt = |save: &mut Save, reason: &str| {
            for (place, at) in places.iter().zip(&chunk.of) {
                save.add_doubt(place.clone(), reason, chunk.text(*at));
            }
        };
        match sent {
            None => {}
            Some(Sent::Before) => is_in_doubt(&mut save, "it may have been sent"),
            Some(Sent::Lost(reason, error, ends)) => {
                is_in_doubt(&mut save, &reason);
                // If the step ends with an error, the next start comes to it once more, and finds nothing left to do.
                lost = (ends || self.is_too_doubtful(places.len())).then_some(error);
                save.done &= lost.is_none();
            }
            Some(Sent::Answer(said)) => {
                save.counts.written = places.len() as u64;
                answer = Some(said);
            }
            Some(Sent::Bad(reject)) => {
                is_bad = true;
                save.counts.rejected += 1;
                // In the order of reading.
                let here = chunk.rejects.iter();
                let before = here.take_while(|bad| bad.at < chunk.of[0]).count();
                save.rejects.insert(before, reject);
            }
        }
        let rejects = save.rejects.iter().map(|reject| &reject.position);
        for place in places.iter().chain(rejects) {
            if !self.maybe.is_empty() {
                self.maybe.remove(&json::key(place));
            }
        }
        self.pass(&chunk.places)?;
        if save.done {
            self.leave_the_rest(&mut save);
        }
        save.sending = note(&self.maybe, &[], &self.settled);
        let save = self.next(save);
        // What was sent cannot be taken back, so a wish to stop has to wait.
        let what = match &answer {
            _ if chunk.items.is_empty() => "cannot save how far the step has come".into(),
            Some(_) => format!(
                "the chunk {} was sent, but this cannot be saved",
                self.name(chunk)
            ),
            None => format!(
                "cannot save that the chunk {} is in doubt",
                self.name(chunk)
            ),
        };
        let has_function = self.writes_too && !chunk.items.is_empty() && !is_bad;
        let then = async |tx: &mut Tx| then(tx, &chunk.items, answer.as_ref()).await;
        let saved = self.commit_sent(&save, &what, has_function, &then).await;
        saved.map_err(|e| e.and(&lost))?;
        self.after(&save);
        chunk.done = save.done;
        lost.map_or(Ok(()), Err)
    }

    /// The position moves past these, so nobody has to know any more which of them were settled.
    fn pass<K: Serialize>(&mut self, places: &[K]) -> Result<(), Error> {
        if !self.settled.is_empty() {
            for place in places {
                self.settled.remove(&json::key(&self.json(place)?));
            }
        }
        Ok(())
    }

    /// Notes the items, unless they are noted already, and sends them until something has become of them (R22, R23).
    async fn send_chunk<O, K: Serialize, A>(
        &mut self,
        chunk: &mut Chunk<O, K>,
        places: &[Value],
        doubt: Doubt,
        send: &impl AsyncFn(&[O], bool) -> Result<A>,
    ) -> Result<Sent<A>, Error> {
        let shared = &self.held.shared;
        let mut patience = self.held.patience();
        loop {
            if chunk.again {
                self.held.confirm().await?;
            } else {
                // First, because nothing that can fail may come between the note and the function.
                // The items would be in doubt without having been sent.
                self.held.secure().await?;
                self.save_note(places).await?;
                // But if this took long, another process may be sending them by now.
                self.held.secure().await?;
            }
            let again = chunk.again;
            let sent = {
                let _writes = self.held.tally.measure(Phase::Write);
                shared.guard(send(&chunk.items, again)).await
            };
            let error = match sent {
                Ok(answer) => return Ok(Sent::Answer(answer)),
                Err(error) => error,
            };
            let (is_back, is_over) = (is_back(&error), shared.may_be_stopping());
            let is_to_blame = places.len() == 1 && is_bad(&error) && !is_over;
            let which = format!("the chunk {}", self.name(chunk));
            let what = match is_back {
                true => format!("cannot send {which}"),
                false => may_have_arrived(&which, doubt),
            };
            // Nobody knows whether they have arrived, and they must not go out again. So they are recorded at once (R22).
            if !is_back && doubt == Doubt::Record && !is_to_blame {
                let (reason, ends) = (self.lost_reason(&*error), ends_the_step(&error));
                let error = self.unanswered(what, error);
                return Ok(Sent::Lost(reason, error, ends || is_over));
            }
            if !is_back {
                // From now on they are in doubt (R23).
                chunk.again = true;
            } else if !again {
                self.save_note(&[]).await?;
            }
            if is_to_blame {
                let aside = self.set_sent_aside(chunk, &places[0], again, error);
                return aside.await.map(Sent::Bad);
            }
            if shared.cause(&error) != Cause::Passing {
                return Err(self.failed(what, error));
            }
            let pause = patience.next(self.stayed(what, error))?;
            self.held.rest(pause).await?;
            self.tried_again(1);
        }
    }

    /// Says what is recorded about the only item of a chunk that went out, if there may be one more (R21). The others that the chunk
    /// sets aside were counted when they were found, as if this one was a good one, and other parts can have set some aside since.
    async fn set_sent_aside<O, K: Serialize>(
        &self,
        chunk: &mut Chunk<O, K>,
        place: &Value,
        again: bool,
        error: BoxError,
    ) -> Result<Reject, Error> {
        let limit = self.limit(self.held.shared.asking()).await?;
        chunk.rejects.retain(|bad| bad.counts());
        let sent = chunk.of[0];
        let mut bad = chunk.bad();
        let nth = bad.partition_point(|at| *at < sent);
        bad.insert(nth, sent);
        let text = chunk.text(sent);
        // By the order of reading, this one of them all is the first that is too many.
        let over = limit.first_of(&bad, chunk.places.len(), chunk.done);
        Err(match over {
            None => {
                return Ok(Reject {
                    position: place.clone(),
                    kind: "send",
                    reason: self.reason(again, &error),
                    item: text,
                });
            }
            Some((at, why)) if at == sent => {
                self.too_many(why, place, Some(("send", again, error)))
            }
            Some((at, why)) => self.ends_in_front(chunk, at, why)?,
        })
    }

    /// Notes what became of items that went out, together with what the job writes about them.
    pub(super) async fn commit_sent(
        &self,
        save: &Save,
        what: &str,
        has_function: bool,
        then: &impl AsyncFn(&mut Tx) -> Result<()>,
    ) -> Result<(), Error> {
        // What was sent cannot be taken back, so a wish to stop has to wait. The step can say how long its function is tried, but not
        // for how long the database may be away.
        let shared = &self.held.shared;
        let mut patience = shared.stubborn();
        let settings = self.held.settings;
        let mut own = shared.stubborn().lasting(settings.patience);
        own = own.with_pauses(settings.pauses);
        loop {
            let since = Instant::now();
            // The longer this takes, the more likely the items stay in doubt. So it does not wait for those that work for hours.
            let _room = match has_function {
                true => Some(self.held.room(true, &mut patience).await?),
                false => None,
            };
            own.leave_out(since.elapsed());
            let tried = match self.held.begin().await {
                Err(tried) => tried,
                Ok(mut tx) => {
                    let worked = if has_function {
                        let then = async |tx: &mut Tx| {
                            let _writes = self.held.tally.measure(Phase::Write);
                            shared.guard(then(tx)).await
                        };
                        self.held.work_in(&mut tx, then).await
                    } else {
                        Ok(())
                    };
                    self.held.conclude(tx, worked.map(|()| None), save).await
                }
            };
            match tried {
                Tried::Saved => return Ok(()),
                Tried::Lost => return Err(lost()),
                Tried::Again(e) => {
                    let patience = match shared.cause_in_database(&e) {
                        Cause::Passing => &mut patience,
                        _ => &mut own,
                    };
                    let pause = patience.next(self.stayed(what, e))?;
                    self.held.rest(pause).await?;
                    self.tried_again(1);
                }
                Tried::Data(e) | Tried::Failed(e) => return Err(self.failed(what, e)),
            }
        }
    }
}
