//! Writes the items of a chunk in one transaction, and looks for those that the database refuses (R16, R21).

use super::fill::Intake;
use super::flow::{Flow, Limit, is_bad, is_fatal};
use super::piece::{Bad, Chunk, Cut};
use super::{Doubt, Process, Reading};
use crate::error::{BoxError, Error, ErrorKind, Result, has};
use crate::held::{Tried, lost};
use crate::shared::stopped;
use crate::source::Source;
use crate::step::Next;
use crate::store::{Cause, Counts, Reject, Save};
use serde::{Serialize, de::DeserializeOwned};
use std::collections::BTreeMap;

impl<Tx: Send + 'static, S: Source, P> Reading<Tx, S, P> {
    pub(super) async fn write_with<W>(self, write: W) -> Result<Counts, Error>
    where
        P: Process<S::Item>,
        W: AsyncFn(&mut Tx, &[P::Out]) -> Result<Unwritten>,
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
                if held.claim.sending.is_some() {
                    let what = "an earlier start sent its items, and now they are written. Some may have been sent \
                                without a note about it";
                    return Err(flow.error(ErrorKind::Changed, what));
                }
                flow.write(&source, &process, &write).await?;
                Ok(flow.done())
            });
            let worked = worked.await;
            if let Some(done) = work.end(&held, worked).await? {
                return Ok(done.counts);
            }
        }
    }
}

/// The items of a chunk that a function could not write, by their number.
type Unwritten = Vec<(usize, BoxError)>;

impl<Tx: Send + 'static> Flow<'_, Tx> {
    async fn write<S, P, W>(&mut self, source: &S, process: &P, write: &W) -> Result<(), Error>
    where
        S: Source,
        P: Process<S::Item>,
        W: AsyncFn(&mut Tx, &[P::Out]) -> Result<Unwritten>,
    {
        let mut intake = Intake::new(source, process);
        loop {
            self.may_go_on()?;
            let (chunk, failed) = self.collect(&mut intake, Doubt::Record).await;
            // The last one is written next. The others come after it.
            let mut chunks = vec![chunk];
            while let Some(chunk) = chunks.pop() {
                let written = self.write_chunk(chunk, &mut chunks, write).await;
                let known = chunks.iter().filter_map(|next| next.failed.as_ref());
                if written.map_err(|e| e.and(known.chain(&failed)))? {
                    return Ok(());
                }
                // An error that is known already is said, also after the wish to stop.
                if chunks.last().is_some_and(|next| next.failed.is_none()) {
                    self.may_go_on()?;
                }
            }
            if let Some(error) = failed {
                return Err(error);
            }
        }
    }

    /// Writes the items and saves the position, in one transaction (R16). Returns whether this was
    /// the end.
    ///
    /// If the database refuses the data, this writes the first half of them, and the others go to `later`. So whatever
    /// can be written is saved on the way, and in the end a bad item is alone, after everything before it (R21).
    async fn write_chunk<O, K: Serialize + DeserializeOwned>(
        &mut self,
        mut chunk: Chunk<O, K>,
        later: &mut Vec<Chunk<O, K>>,
        write: &impl AsyncFn(&mut Tx, &[O]) -> Result<Unwritten>,
    ) -> Result<bool, Error> {
        if let Some(error) = chunk.failed.take() {
            return Err(error);
        }
        let held = self.held;
        let mut patience = held.patience();
        // Whether the database has refused the only item before.
        let mut refused = false;
        loop {
            // Since these were set aside, others before them were as well.
            if !chunk.rejects.is_empty() {
                let limit = self.limit(held.shared.asking()).await?;
                if let Some(at) = chunk.rejects.get(limit.more as usize).map(|bad| bad.at) {
                    later.push(self.too_many_at(&mut chunk, at, limit));
                }
            }
            if chunk.places.is_empty() && !chunk.done {
                return Ok(false);
            }
            let mut save = self.next(self.save(&chunk)?);
            save.counts.written = chunk.items.len() as u64;
            let tried = if chunk.items.is_empty() {
                match held.begin().await {
                    Err(tried) => tried,
                    Ok(tx) => held.conclude(tx, Ok(None), &save).await,
                }
            } else {
                let _room = held.room(false, &mut patience).await?;
                match held.begin().await {
                    Err(tried) => tried,
                    Ok(mut tx) => {
                        let write = async |tx: &mut Tx| write(tx, &chunk.items).await;
                        // The database can have ended the transaction because of an item, as MongoDB always does. Then the item is
                        // looked for as if the function had not said which one it is.
                        let worked = match held.work_in(&mut tx, write).await {
                            Ok(unwritten) if unwritten.is_empty() => Ok(None),
                            Ok(unwritten) => self.leave_out(&chunk, unwritten, &mut save).await,
                            Err(e) => Err(e),
                        };
                        held.conclude(tx, worked, &save).await
                    }
                }
            };
            let what = || format!("cannot write the chunk {}", chunk.name());
            let error = match tried {
                Tried::Saved => {
                    self.after(&save);
                    return Ok(save.done);
                }
                Tried::Lost => return Err(lost()),
                Tried::Again(e) => {
                    // Something else came between the two, so nobody knows what the database would have said to the item.
                    refused = false;
                    patience.wait(|| self.stayed(what(), e)).await?;
                    continue;
                }
                // A writer that was told to stop can break off with any error (R29).
                Tried::Data(e) if held.shared.may_be_stopping() => {
                    return Err(stopped().because(self.failed(what(), e)));
                }
                Tried::Data(e) if !chunk.items.is_empty() => e,
                Tried::Data(e) | Tried::Failed(e) => {
                    let cut = match e.downcast::<Cut>() {
                        Ok(cut) => *cut,
                        Err(e) => return Err(self.failed(what(), e)),
                    };
                    // What was read before it is saved first.
                    later.push(match cut {
                        Cut::Now(error) => return Err(error),
                        Cut::At(at, error) => {
                            drop(chunk.split(at));
                            Chunk::failed(error)
                        }
                        Cut::TooMany(at, limit) => self.too_many_at(&mut chunk, at, limit),
                    });
                    patience.reset();
                    continue;
                }
            };
            if chunk.items.len() > 1 {
                later.push(chunk.split(chunk.of[chunk.items.len() / 2]));
            } else if !refused {
                // Other processes write as well, and what was in the way can be gone in a moment.
                refused = true;
                continue;
            } else {
                self.set_only_item_aside(&mut chunk, later, error).await?;
                refused = false;
            }
            patience.reset();
        }
    }

    /// Ends a chunk before a record that was set aside and is one too many by now. What comes after the chunk is the error about it.
    fn too_many_at<O, K>(&self, chunk: &mut Chunk<O, K>, at: usize, limit: Limit) -> Chunk<O, K> {
        let Bad { reject, error, .. } = chunk.split(at).rejects.swap_remove(0);
        let error = error.unwrap_or_else(|| reject.reason.into());
        let limit = limit.after(limit.more);
        Chunk::failed(self.one_too_many(reject.kind, &reject.position, limit, false, error))
    }

    /// Records the items that the function could not write, so that the others are saved with them (R21). Returns what the database has
    /// said about the first of them that it has refused.
    async fn leave_out<O, K: Serialize>(
        &self,
        chunk: &Chunk<O, K>,
        unwritten: Unwritten,
        save: &mut Save,
    ) -> Result<Option<BoxError>> {
        let shared = &self.held.shared;
        let errors = unwritten.into_iter();
        let errors = errors.map(|(item, error)| (chunk.of[item], error));
        let mut errors: BTreeMap<usize, BoxError> = errors.collect();
        let failed = |at: usize, error| {
            let place = self.json(&chunk.places[at])?;
            let what = format!("the item at {place} cannot be written");
            Ok::<_, Error>(self.failed(what, error))
        };
        // One that was told to stop can say so of any item (R29).
        if shared.may_be_stopping() {
            let (at, error) = errors.pop_first().expect("there is one");
            return Err(Cut::Now(stopped().because(failed(at, error)?)).into());
        }
        let first = |is_one: &dyn Fn(&BoxError) -> bool| {
            let first = errors.iter().find(|(_, error)| is_one(error));
            first.map(|(at, _)| *at)
        };
        let passes = |error: &BoxError| shared.cause(error) == Cause::Passing;
        let is_refused = |error: &BoxError| shared.cause_in_database(error) == Cause::Data;
        // These say nothing about their items: one of the engine, one with which it is no use to go on, and one of the database that
        // is not about the data, unless the job says that the item is to blame.
        let is_the_end = |error: &BoxError| {
            let is_broken = shared.is_broken(error) && !is_bad(error);
            !passes(error) && (has::<Error>(&**error) || is_fatal(error) || is_broken)
        };
        let (again, refused, ends) = (first(&passes), first(&is_refused), first(&is_the_end));
        // After such an error the database can refuse everything else in the transaction. Then nobody knows more than that.
        let is_over = |at: usize| {
            let mut after = errors.range(at + 1..);
            after.any(|(_, error)| passes(error) || shared.is_broken(error))
        };
        if let Some(at) = refused.filter(|at| is_over(*at)) {
            return Err(errors.remove(&at).expect("it is there"));
        }
        match (again, ends) {
            // What comes before it would have to be tried again first, and that is no use.
            (Some(again), Some(at)) if again < at => {
                let error = errors.remove(&at).expect("it is there");
                return Err(Cut::Now(failed(at, error)?).into());
            }
            (Some(again), None) => return Err(errors.remove(&again).expect("it is there")),
            _ => {}
        }

        // If the database does not say so in time, it has had its time for this chunk.
        let limit = self.limit(shared.asking()).await.map_err(Cut::Now)?;
        let mut all: Vec<_> = chunk.rejects.iter().map(|bad| bad.at).collect();
        all.extend(errors.keys());
        all.sort_unstable();
        let too_many = all.get(limit.more as usize).copied();
        if let Some(at) = too_many.filter(|at| ends.is_none_or(|end| *at < end)) {
            return Err(match errors.remove(&at) {
                None => Cut::TooMany(at, limit).into(),
                Some(error) => {
                    let (place, limit) = (self.json(&chunk.places[at])?, limit.after(limit.more));
                    Cut::At(at, self.one_too_many("write", &place, limit, false, error)).into()
                }
            });
        }
        if let Some(at) = ends {
            let error = errors.remove(&at).expect("it is there");
            return Err(Cut::At(at, failed(at, error)?).into());
        }
        let mut rejects: Vec<_> = chunk
            .rejects
            .iter()
            .map(|bad| (bad.at, bad.reject.clone()))
            .collect();
        for (at, error) in &errors {
            let reject = Reject {
                position: self.json(&chunk.places[*at])?,
                kind: "write",
                reason: self.reason(false, error),
                item: None,
            };
            rejects.push((*at, reject));
        }
        rejects.sort_by_key(|(at, _)| *at);
        save.counts.written -= errors.len() as u64;
        save.counts.rejected = rejects.len() as u64;
        save.rejects = rejects.into_iter().map(|(_, reject)| reject).collect();
        Ok(refused.and_then(|at| errors.remove(&at)))
    }

    /// For a chunk whose only item cannot be written. It is recorded together with what comes after it (R21).
    async fn set_only_item_aside<O, K: Serialize>(
        &self,
        chunk: &mut Chunk<O, K>,
        later: &mut Vec<Chunk<O, K>>,
        error: BoxError,
    ) -> Result<(), Error> {
        let at = chunk.of[0];
        let rest = chunk.split(at + 1);
        let places = chunk.split(at).places;
        let place = self.json(&places[0])?;
        if let Err(error) = self.set_aside(chunk, "write", place, error).await {
            // What was read before it is saved first.
            later.push(Chunk::failed(error));
            return Ok(());
        }
        chunk.places.extend(places);
        chunk.append(rest);
        // But a long row of bad items must not keep the part from saving anything.
        let can_wait = chunk.rejects.len() < 2;
        match later.pop() {
            Some(next) if can_wait && next.failed.is_none() => chunk.append(next),
            Some(next) => later.push(next),
            None => {}
        }
        Ok(())
    }
}
