//! Writes the items of a chunk in one transaction, and looks for those that the database refuses (R16, R21).

use super::fill::Intake;
use super::flow::{Flow, Savepoints, is_bad, is_fatal};
use super::piece::{Chunk, Cut};
use super::{Doubt, Process, Reading, Uses};
use crate::error::{BoxError, Error, ErrorKind, Result, has};
use crate::held::{InRoom, Tried, lost};
use crate::progress::Phase;
use crate::shared::{Patience, stopped};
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
            keep,
        } = self;
        let name = target.name();
        let mut work = target.begin()?;
        let uses = Uses {
            one: P::WORKS,
            each: P::SAYS || S::WORKS,
            sends: None,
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
                if held.claim.sending.is_some() {
                    let what = "an earlier start sent its items, and now they are written. Some may have been sent \
                                without a note about it";
                    return Err(flow.error(ErrorKind::Changed, flow.wrote_a_file().unwrap_or(what)));
                }
                let intake = Intake::new(&flow, &source, &process, keep);
                flow.write(intake, &write).await?;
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

/// How far the search for bad items in a chunk has come.
#[derive(Default)]
struct Search {
    /// Whether something was refused, and there can be more of it.
    is_on: bool,
    /// How many items were written since the last bad one.
    written: usize,
    /// Whether a bad one was found.
    has_found: bool,
    /// So many of the next items were refused, together with others that are written by now.
    suspects: usize,
}

/// How often in a row the database has refused the only item of a chunk.
#[derive(Clone, Copy, PartialEq)]
enum Refused {
    Never,
    /// Once, behind a savepoint.
    Behind,
    /// Once, without one.
    Once,
}

/// A transaction in which nothing is done so far.
struct Open<'a, Tx> {
    tx: Tx,
    /// Whether what a function does in it can be taken back without the end of it.
    has_savepoint: bool,
    _room: InRoom<'a>,
}

impl<'a, Tx: Send + 'static> Flow<'a, Tx> {
    async fn write<S, P, W>(&mut self, mut intake: Intake<'_, S, P>, write: &W) -> Result<(), Error>
    where
        S: Source,
        P: Process<S::Item>,
        W: AsyncFn(&mut Tx, &[P::Out]) -> Result<Unwritten>,
    {
        loop {
            self.may_go_on()?;
            let (chunk, failed) = self.collect(&mut intake, Doubt::Record).await;
            // The last one is written next. The others come after it.
            let (mut chunks, mut search) = (vec![chunk], Search::default());
            while let Some(chunk) = chunks.pop() {
                let mut open = None;
                let written = self.write_chunk(chunk, &mut chunks, &mut search, &mut open, write);
                let written = written.await;
                if let Some(Open { tx, .. }) = open {
                    self.held.undo(tx).await;
                }
                let known = chunks.iter().filter_map(|next| next.failed.as_ref());
                let (last, is_done) = written.map_err(|e| e.and(known.chain(&failed)))?;
                if let Some(last) = last {
                    intake.saved(self, &last, is_done).await;
                }
                if is_done {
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

    /// Writes the items and saves the position, in one transaction (R16). Returns the position, if it is a new one, and whether
    /// this was the end.
    ///
    /// If the database refuses the data, this writes the first half of them, and the others go to `later`. So whatever
    /// can be written is saved on the way, and in the end a bad item is alone, after everything before it (R21). With a savepoint the
    /// refused ones are taken back. Then the transaction is as new, and `open` for the next call.
    async fn write_chunk<O, K: Serialize + DeserializeOwned>(
        &mut self,
        mut chunk: Chunk<O, K>,
        later: &mut Vec<Chunk<O, K>>,
        search: &mut Search,
        open: &mut Option<Open<'a, Tx>>,
        write: &impl AsyncFn(&mut Tx, &[O]) -> Result<Unwritten>,
    ) -> Result<(Option<K>, bool), Error> {
        if let Some(error) = chunk.failed.take() {
            return Err(error);
        }
        let held = self.held;
        let mut patience = held.patience();
        let mut refused = Refused::Never;
        // Whether the next call has to be without a savepoint.
        let mut is_plain = false;
        loop {
            // Since these were set aside, others before them were as well.
            let bad = chunk.bad();
            if !bad.is_empty() || self.sizes.share.is_some() {
                let limit = self.limit(held.shared.asking()).await?;
                let over = limit.first_of(&bad, chunk.places.len(), chunk.done);
                if let Some((at, why)) = over {
                    later.push(Chunk::failed(self.ends_in_front(&mut chunk, at, why)?));
                }
            }
            if chunk.places.is_empty() && !chunk.done {
                return Ok((None, false));
            }
            // One of these has to be bad, so there is no use in trying all of them. But as long as no bad one was found, they may only not go
            // together with the others.
            let len = chunk.items.len();
            if search.has_found && len > 1 && len == search.suspects {
                later.push(chunk.split(chunk.of[len / 2]));
            }
            let mut save = self.next(self.save(&chunk)?);
            save.counts.written = chunk.items.len() as u64;
            let wants_savepoint = search.is_on && self.savepoints != Savepoints::Off && !is_plain;
            let mut has_savepoint = false;
            is_plain = false;
            let tried = if chunk.items.is_empty() {
                let begun = match open.take() {
                    Some(open) => Ok(open.tx),
                    None => held.begin().await,
                };
                match begun {
                    Err(tried) => tried,
                    Ok(tx) => held.conclude(tx, Ok(None), &save).await,
                }
            } else {
                match self.begin(open, wants_savepoint, &mut patience).await? {
                    Err(tried) => tried,
                    Ok(mut now) => {
                        let write = async |tx: &mut Tx| {
                            let _writes = held.tally.measure(Phase::Write);
                            held.shared.guard(write(tx, &chunk.items)).await
                        };
                        // The database can have ended the transaction because of an item, as MongoDB always does. Then the item is
                        // looked for as if the function had not said which one it is.
                        let worked = match held.work_in(&mut now.tx, write).await {
                            Ok(unwritten) if unwritten.is_empty() => Ok(None),
                            Ok(unwritten) => self.leave_out(&chunk, unwritten, &mut save).await,
                            Err(e) => Err(e),
                        };
                        has_savepoint = now.has_savepoint;
                        match worked {
                            Err(e) if has_savepoint && held.shared.cause(&e) == Cause::Data => {
                                let (tried, tx) = held.take_back(now.tx, e).await;
                                *open = tx.map(|tx| Open { tx, ..now });
                                tried
                            }
                            worked => held.conclude(now.tx, worked, &save).await,
                        }
                    }
                }
            };
            let what = || format!("cannot write the chunk {}", self.name(&chunk));
            let error = match tried {
                Tried::Saved => {
                    if has_savepoint && save.counts.written > 0 {
                        self.savepoints = Savepoints::Work;
                    } else if refused == Refused::Behind && self.savepoints == Savepoints::Untried {
                        // The savepoint was in the way, as far as anybody knows.
                        self.savepoints = Savepoints::Off;
                    }
                    self.after(&save);
                    search.written += chunk.items.len();
                    search.suspects = search.suspects.saturating_sub(chunk.items.len());
                    return Ok((chunk.places.pop(), save.done));
                }
                Tried::Lost => return Err(lost()),
                Tried::Again(e) => {
                    // Something else came between the two, so nobody knows what the database would have said to the item.
                    refused = Refused::Never;
                    is_plain = true;
                    let pause = patience.next(self.stayed(what(), e))?;
                    held.rest(pause).await?;
                    self.tried_again(1);
                    continue;
                }
                // A writer that was told to stop can break off with any error (R29).
                Tried::Data(e) if held.shared.may_be_stopping() => {
                    return Err(stopped().because(self.failed(what(), e)));
                }
                Tried::Data(e) if !chunk.items.is_empty() => e,
                // The savepoint can be the reason, such as for a function that chooses the isolation level of its transaction. So what the
                // database says only counts if it says so without one as well.
                Tried::Failed(e)
                    if has_savepoint && held.shared.is_broken(&e) && !has::<Error>(&*e) =>
                {
                    self.savepoints = Savepoints::Off;
                    refused = Refused::Never;
                    continue;
                }
                Tried::Data(e) | Tried::Failed(e) => {
                    let cut = match e.downcast::<Cut>() {
                        Ok(cut) => *cut,
                        Err(e) => return Err(self.failed(what(), e)),
                    };
                    // What was read before it is saved first.
                    later.push(Chunk::failed(match cut {
                        Cut::Now(error) => return Err(error),
                        Cut::At(at, error) => {
                            drop(chunk.split(at));
                            error
                        }
                        Cut::TooMany(at, why) => self.ends_in_front(&mut chunk, at, why)?,
                    }));
                    patience.reset();
                    continue;
                }
            };
            search.is_on = true;
            search.suspects = chunk.items.len();
            if chunk.items.len() > 1 {
                later.push(chunk.split(chunk.of[chunk.items.len() / 2]));
            } else {
                // Other processes write as well, and what was in the way can be gone in a moment. So it takes two refusals in a row, the last
                // one without a savepoint. And the first one does not count if the savepoint can be why.
                let is_to_blame = match refused {
                    Refused::Never => false,
                    Refused::Behind => self.savepoints == Savepoints::Work,
                    Refused::Once => true,
                };
                if !is_to_blame {
                    refused = match has_savepoint {
                        true => Refused::Behind,
                        false => Refused::Once,
                    };
                    is_plain = true;
                    continue;
                }
                self.set_only_item_aside(&mut chunk, later, search, error)
                    .await?;
                refused = Refused::Never;
            }
            patience.reset();
        }
    }

    /// The transaction for the next call of the function.
    async fn begin(
        &self,
        open: &mut Option<Open<'a, Tx>>,
        wants_savepoint: bool,
        patience: &mut Patience<'_>,
    ) -> Result<Result<Open<'a, Tx>, Tried>, Error> {
        match open.take() {
            Some(open) if wants_savepoint => return Ok(Ok(open)),
            Some(open) => self.held.undo(open.tx).await,
            None => {}
        }
        let room = self.held.room(false, patience).await?;
        let begun = match wants_savepoint {
            true => self.held.begin_with_savepoint().await,
            false => self.held.begin().await,
        };
        Ok(begun.map(|tx| Open {
            tx,
            has_savepoint: wants_savepoint,
            _room: room,
        }))
    }

    /// Records the items that the function could not write, so that the others are saved with them (R21). Returns what the
    /// database has said about the first of them that it has refused.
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
            let place = self.shown(&chunk.places[at])?;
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
        let mut bad = chunk.bad();
        bad.extend(errors.keys());
        bad.sort_unstable();
        let over = limit.first_of(&bad, chunk.places.len(), chunk.done);
        if let Some((at, why)) = over.filter(|(at, _)| ends.is_none_or(|end| *at < end)) {
            return Err(match errors.remove(&at) {
                None => Cut::TooMany(at, why).into(),
                Some(error) => {
                    let place = self.json(&chunk.places[at])?;
                    let error = self.too_many(why, &place, Some(("write", false, error)));
                    Cut::At(at, error).into()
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
                item: chunk.text(*at),
            };
            rejects.push((*at, reject));
        }
        rejects.sort_by_key(|(at, _)| *at);
        save.counts.written -= errors.len() as u64;
        save.counts.rejected = rejects.len() as u64;
        save.rejects = rejects.into_iter().map(|(_, reject)| reject).collect();
        self.show(&mut save.rejects);
        Ok(refused.and_then(|at| errors.remove(&at)))
    }

    /// For a chunk whose only item cannot be written. It is recorded together with what comes after it (R21).
    async fn set_only_item_aside<O, K: Serialize>(
        &self,
        chunk: &mut Chunk<O, K>,
        later: &mut Vec<Chunk<O, K>>,
        search: &mut Search,
        error: BoxError,
    ) -> Result<(), Error> {
        let at = chunk.of[0];
        let rest = chunk.split(at + 1);
        let only = chunk.split(at);
        let position = self.json(&only.places[0])?;
        let limit = match self.limit(self.held.shared.asking()).await {
            Ok(limit) => limit,
            Err(error) => {
                later.push(Chunk::failed(error));
                return Ok(());
            }
        };
        if let Some(why) = limit.is_over(at, chunk.bad().len() + 1, true) {
            // What was read before it is saved first.
            let error = self.too_many(why, &position, Some(("write", false, error)));
            later.push(Chunk::failed(error));
            return Ok(());
        }
        let reject = Reject {
            position,
            kind: "write",
            reason: self.reason(false, &error),
            item: only.text(0),
        };
        chunk.record(reject, Some(error));
        chunk.places.extend(only.places);
        chunk.texts.extend(only.texts);
        chunk.append(rest);
        // What was cut off while this one was looked for goes together again, as far as the next bad one seems to be.
        let far = std::mem::take(&mut search.written).max(1);
        (search.has_found, search.suspects) = (true, 0);
        // But a long row of bad items must not keep the part from saving anything.
        let can_wait = chunk.rejects.len() < 2;
        while let Some(next) = later.pop() {
            if !can_wait || next.failed.is_some() || chunk.items.len() >= far {
                later.push(next);
                break;
            }
            chunk.append(next);
        }
        Ok(())
    }
}
