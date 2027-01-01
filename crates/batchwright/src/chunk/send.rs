//! Sends the items of a chunk together (R22 to R24).

use super::fill::Intake;
use super::flow::{DOUBT, Flow, is_back, is_bad, note};
use super::piece::{Bad, Chunk};
use super::{Doubt, Process, Reading};
use crate::error::{BoxError, Error, Result};
use crate::held::{Tried, lost};
use crate::json;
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
        } = self;
        let name = target.name();
        let mut work = target.begin()?;
        sizes.check(P::WORKS, false, work.is_limited(), name)?;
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
                flow.send(&source, &process, doubt, &send, &then).await?;
                Ok(flow.done())
            });
            let worked = worked.await;
            if let Some(done) = work.end(&held, worked).await? {
                return Ok(done.counts);
            }
        }
    }
}

pub(super) async fn nothing<Tx, O>(_: &mut Tx, _: &[O], _: Option<&()>) -> Result<()> {
    Ok(())
}

impl<Tx: Send + 'static> Flow<'_, Tx> {
    async fn send<S, P, A, W, T>(
        &mut self,
        source: &S,
        process: &P,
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
        let mut intake = Intake::new(source, process);
        loop {
            self.may_go_on()?;
            let (mut chunk, failed) = self.collect(&mut intake, doubt).await;
            if let Some(error) = failed {
                if !chunk.places.is_empty() {
                    let sent = self.send_all(&mut chunk, doubt, send, then).await;
                    sent.map_err(|e| e.and([&error]))?;
                }
                return Err(error);
            }
            self.send_all(&mut chunk, doubt, send, then).await?;
            if chunk.done {
                return Ok(());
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
        let left_out = chunk.again && doubt == Doubt::Record;
        let (here, mut is_bad) = (chunk.rejects.iter(), false);
        let before = here.take_while(|bad| chunk.of.first().is_some_and(|at| bad.at < *at));
        let before = before.count();
        let answer = if left_out || places.is_empty() {
            for place in &places {
                save.add_doubt(place.clone(), "it may have been sent");
            }
            None
        } else {
            match self.send_chunk(chunk, &places, doubt, send).await? {
                Ok(answer) => {
                    save.counts.written = places.len() as u64;
                    Some(answer)
                }
                Err(reject) => {
                    is_bad = true;
                    save.counts.rejected += 1;
                    // In the order of reading.
                    save.rejects.insert(before, reject);
                    None
                }
            }
        };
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
                chunk.name()
            ),
            None => format!("cannot save that the chunk {} is in doubt", chunk.name()),
        };
        let has_function = self.writes_too && !chunk.items.is_empty() && !is_bad;
        let then = async |tx: &mut Tx| then(tx, &chunk.items, answer.as_ref()).await;
        self.commit_sent(&save, &what, has_function, &then).await?;
        self.after(&save);
        Ok(())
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

    /// Notes the items, unless they are noted already, and sends them (R22). Not an answer, but what is recorded, if there is only
    /// one and the job says that it is to blame.
    async fn send_chunk<O, K: Serialize, A>(
        &mut self,
        chunk: &mut Chunk<O, K>,
        places: &[Value],
        doubt: Doubt,
        send: &impl AsyncFn(&[O], bool) -> Result<A>,
    ) -> Result<Result<A, Reject>, Error> {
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
            let error = match send(&chunk.items, again).await {
                Ok(answer) => return Ok(Ok(answer)),
                Err(error) => error,
            };
            let mut can_try = shared.cause(&error) == Cause::Passing;
            let is_back = is_back(&error);
            if !is_back {
                // From now on they are in doubt, and not every receiver may get them again (R23).
                chunk.again = true;
                can_try &= doubt == Doubt::Resend;
            } else if !again {
                self.save_note(&[]).await?;
            }
            if places.len() == 1 && is_bad(&error) && !shared.may_be_stopping() {
                let aside = self.set_sent_aside(chunk, &places[0], again, error);
                return aside.await.map(Err);
            }
            let what = format!("cannot send the chunk {}", chunk.name());
            if !can_try {
                return Err(self.failed(what, error));
            }
            patience.wait(|| self.stayed(what, error)).await?;
        }
    }

    /// Says what is recorded about the only item of a chunk that went out, if there may be one more (R21). The others that the chunk
    /// sets aside were counted when they were found, as if this one was a good one, and other parts can have set some aside since.
    async fn set_sent_aside<O, K>(
        &self,
        chunk: &mut Chunk<O, K>,
        place: &Value,
        again: bool,
        error: BoxError,
    ) -> Result<Reject, Error> {
        let limit = self.limit(self.held.shared.asking()).await?;
        chunk.rejects.retain(|bad| bad.reject.kind != DOUBT);
        let sent = chunk.of[0];
        let before = chunk.rejects.iter().filter(|bad| bad.at < sent).count();
        // By the order of reading, this one of them all is the first that is too many.
        let first = usize::try_from(limit.more).unwrap_or(usize::MAX);
        if first > chunk.rejects.len() {
            return Ok(Reject {
                position: place.clone(),
                kind: "send",
                reason: self.reason(again, &error),
                item: None,
            });
        }
        let limit = limit.after(limit.more);
        if first == before {
            return Err(self.one_too_many("send", place, limit, again, error));
        }
        let first = first - usize::from(first > before);
        let Bad { reject, error, .. } = chunk.rejects.swap_remove(first);
        let error = error.unwrap_or_else(|| reject.reason.into());
        Err(self.one_too_many(reject.kind, &reject.position, limit, false, error))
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
        let mut own = shared.stubborn().lasting(self.held.settings.patience);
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
                        let then = async |tx: &mut Tx| then(tx).await;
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
                    patience.wait(|| self.stayed(what, e)).await?;
                }
                Tried::Data(e) | Tried::Failed(e) => return Err(self.failed(what, e)),
            }
        }
    }
}
