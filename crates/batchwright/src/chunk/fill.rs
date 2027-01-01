//! Reads a chunk, and has the functions of the job work on its items (R19).

use super::flow::{Flow, in_doubt, is_fatal};
use super::piece::{Chunk, Failures, Turned};
use super::{Doubt, Process};
use crate::error::{BoxError, Error, ErrorKind, Result, bad, has};
use crate::json;
use crate::shared::stopped;
use crate::source::{Reader, Record, Source};
use crate::store::Cause;
use futures_util::stream::{self, StreamExt};
use serde_json::Value;
use std::cell::Cell;
use std::fmt;
use std::pin::pin;
use std::time::Duration;

/// Where the items of a part come from.
pub(super) struct Intake<'a, S: Source, P> {
    source: &'a S,
    process: &'a P,
    /// Nothing until it is opened, and again after an error.
    reader: Option<S::Reader>,
    /// A record that was read but belongs to the next chunk, because it is not in doubt as the others are (R22), or to see whether it has
    /// a position of its own (R26).
    early: Option<Record<S::Item, S::Position>>,
}

impl<'a, S: Source, P> Intake<'a, S, P> {
    pub(super) fn new(source: &'a S, process: &'a P) -> Self {
        Intake {
            source,
            process,
            reader: None,
            early: None,
        }
    }
}

/// Why reading ends before the source does.
enum Halt {
    /// Because of a passing error. Reading can begin again after what was read. If it is about an item, this is how often that was
    /// tried.
    Again(Error, Option<u32>),
    /// Because of another error. What was read before it counts.
    End(Error),
    /// Nothing counts that was not saved before, so that every start ends like this: the source is another one now, or it gives a position
    /// twice.
    Nothing(Error),
}

impl From<Error> for Halt {
    fn from(error: Error) -> Self {
        Halt::End(error)
    }
}

/// An item that has had all the tries it may have.
#[derive(Debug)]
struct Tries(u32, BoxError);

impl fmt::Display for Tries {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "it was tried {} times", self.0)
    }
}

impl std::error::Error for Tries {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&*self.1)
    }
}

/// From now on the item is to blame for its error, although that passes.
pub(super) fn tried(times: u32, error: BoxError) -> BoxError {
    match times {
        1 => bad(error),
        _ => bad(Tries(times, error)),
    }
}

impl<Tx: Send + 'static> Flow<'_, Tx> {
    fn halt(&self, what: impl fmt::Display, error: BoxError) -> Halt {
        match self.held.shared.cause(&error) {
            Cause::Passing => Halt::Again(self.stayed(what, error), None),
            _ => Halt::End(self.failed(what, error)),
        }
    }

    /// Asks the source what it is. It must not change while a run reads from it (R28).
    async fn look_at<S: Source>(&mut self, source: &S) -> Result<(), Halt> {
        let now = source.describe().await;
        let now = now.map_err(|e| self.halt("cannot open the source", e))?;
        json::check(&now).map_err(|e| {
            let what = "what the source says about itself cannot be kept as JSON";
            self.error(ErrorKind::Misuse, what).because(e)
        })?;
        match &self.source {
            Some(first) if *first != now => {
                let what = format!(
                    "it began to read from {first}, and now the source is {now}. Give it back what it began with, or \
                     give the run up with `abandon` and begin it anew with `again`. What it wrote stays there"
                );
                return Err(Halt::Nothing(self.error(ErrorKind::Changed, what)));
            }
            Some(_) => {}
            None => self.source = Some(now),
        }
        self.look_at_settings(source.settings())
    }

    /// The same for how it reads that. What only one of the two has said is no reason to stop: a newer version of the source can say more.
    fn look_at_settings(&mut self, now: Value) -> Result<(), Halt> {
        json::check(&now).map_err(|e| {
            let what = "the settings of the source cannot be kept as JSON";
            self.error(ErrorKind::Misuse, what).because(e)
        })?;
        let Some(first) = &self.settings else {
            self.settings = Some(now).filter(|now| !now.is_null());
            return Ok(());
        };
        let is_other = |name: &String| match (first.get(name), now.get(name)) {
            (Some(first), Some(now)) => first != now,
            _ => false,
        };
        let others = now.as_object().into_iter().flat_map(|now| now.keys());
        let others: Vec<_> = others.filter(|name| is_other(name)).collect();
        if others.is_empty() {
            return Ok(());
        }
        let what = others.iter().map(|name| {
            format!(
                "`{name}` was {} and is {} now",
                first[name.as_str()],
                now[name.as_str()]
            )
        });
        let what = format!(
            "its source reads with other settings than when it began: {}. Give it back the first ones, or give the run up with \
             `abandon` and begin it anew with `again`. What it wrote stays there",
            what.collect::<Vec<_>>().join(", ")
        );
        Err(Halt::Nothing(self.error(ErrorKind::Changed, what)))
    }

    /// Begins to read after a position.
    async fn open<S: Source>(
        &mut self,
        source: &S,
        after: Option<Value>,
    ) -> Result<S::Reader, Halt> {
        self.look_at(source).await?;
        let after = after.map(serde_json::from_value).transpose();
        let after = after.map_err(|e| {
            let what = "the saved position does not belong to this source";
            self.error(ErrorKind::Changed, what).because(e)
        })?;
        let reader = source.open(after).await;
        reader.map_err(|e| self.halt("cannot open the source", e))
    }

    /// Reads one chunk, and has the functions of the job work on it. After a passing error
    /// reading begins again, after what the chunk has already (R19).
    ///
    /// Any other error comes back with what was read before it, which is to be saved first (R16).
    pub(super) async fn collect<S, P>(
        &mut self,
        intake: &mut Intake<'_, S, P>,
        doubt: Doubt,
    ) -> (Chunk<P::Out, S::Position>, Option<Error>)
    where
        S: Source,
        P: Process<S::Item>,
    {
        let mut patience = self.held.patience();
        // If the tries of an item are counted, the time is not (R21).
        let mut tries = self.held.patience().lasting(Duration::MAX);
        let mut chunk = Chunk::default();
        loop {
            let before = chunk.known();
            let (error, times) = match self.fill(&mut chunk, intake, doubt).await {
                Ok(()) => return (chunk, None),
                Err(Halt::Nothing(error)) => return (Chunk::default(), Some(error)),
                Err(Halt::End(error)) => return (chunk, Some(error)),
                Err(Halt::Again(error, times)) => (error, times),
            };
            (intake.reader, intake.early) = (None, None);
            if chunk.known() > before {
                patience.reset();
            }
            let waited = match times {
                Some(times) if self.sizes.tries.is_some() => {
                    tries.after(times).wait(|| error).await
                }
                Some(times) => patience.after(times).wait(|| error).await,
                None => patience.wait(|| error).await,
            };
            if let Err(error) = waited {
                return (chunk, Some(error));
            }
        }
    }

    /// The next record, or `None` at the end, if the source is still the same one then (R28).
    async fn next_record<S: Source, P>(
        &mut self,
        intake: &mut Intake<'_, S, P>,
    ) -> Result<Option<Record<S::Item, S::Position>>, Halt> {
        if let Some(record) = intake.early.take() {
            return Ok(Some(record));
        }
        let reader = intake.reader.as_mut().expect("it was opened before");
        let next = reader.next().await;
        let next = next.map_err(|e| self.halt("cannot read", e))?;
        if next.is_none() {
            self.look_at(intake.source).await?;
        }
        Ok(next)
    }

    /// Whoever goes on after a position begins behind the last record that has it. So if two in a row have the same one, a start would
    /// pass over the second of them (R26). `before` is the one that was read before this one, if that is not saved yet.
    fn is_new<S: Source>(
        &self,
        before: Option<&S::Position>,
        now: &S::Position,
    ) -> Result<(), Halt> {
        let is_twin = match (before, &self.position) {
            _ if S::SURE => false,
            (Some(before), _) => before == now,
            (None, Some(saved)) => self.json(now)? == *saved,
            (None, None) => false,
        };
        if !is_twin {
            return Ok(());
        }
        let what = format!(
            "two records in a row have the position {}. Each needs one of its own, such as the number of a page together with \
             that of the row on it. A start that goes on after the first of them would pass over the second",
            self.json(now)?
        );
        Err(Halt::Nothing(self.error(ErrorKind::Misuse, what)))
    }

    /// Reads until the chunk is full. All of its items are in doubt, or none is.
    async fn fill<S, P>(
        &mut self,
        chunk: &mut Chunk<P::Out, S::Position>,
        intake: &mut Intake<'_, S, P>,
        doubt: Doubt,
    ) -> Result<(), Halt>
    where
        S: Source,
        P: Process<S::Item>,
    {
        if intake.reader.is_none() {
            let after = match chunk.places.last() {
                Some(end) => Some(self.json(end)?),
                None => self.position.clone(),
            };
            intake.reader = Some(self.open(intake.source, after).await?);
        }
        let there = chunk.places.len();
        let mut is_first = there == 0;
        let mut ahead = std::mem::take(&mut chunk.ahead);
        let (mut records, mut done, mut halted) = (Vec::new(), false, None);
        loop {
            let is_full = there + records.len() >= self.sizes.chunk;
            // The record behind the chunk is looked at as well, before this one is saved. Not that of a source which sees to it by itself:
            // a query for what is not done yet gives other rows once these are saved.
            if is_full && (S::SURE || intake.early.is_some()) {
                break;
            }
            let record = match self.next_record(intake).await {
                Ok(Some(record)) => record,
                Ok(None) => {
                    done = true;
                    break;
                }
                Err(Halt::Nothing(error)) => return Err(Halt::Nothing(error)),
                // What came before it is worked on first. Otherwise a source that has a passing
                // error now and then could never fill a chunk.
                Err(halt) => {
                    halted = Some(halt);
                    break;
                }
            };
            let before = records
                .last()
                .map(|((_, before), _): &(Record<_, _>, _)| before);
            self.is_new::<S>(before.or(chunk.places.last()), &record.1)?;
            if is_full {
                intake.early = Some(record);
                break;
            }
            // Also one in the middle of a chunk, where an item may have to be set aside.
            let looked = match S::EXACT && self.maybe.is_empty() && self.settled.is_empty() {
                true => Ok((false, false)),
                false => self
                    .kept(&record.1)
                    .map(|place| (self.is_in_doubt(&place), self.is_settled(&place))),
            };
            let (again, is_settled) = match looked {
                Ok(looked) => looked,
                Err(error) => {
                    halted = Some(Halt::End(error));
                    break;
                }
            };
            if is_settled {
                // It goes with any other one.
            } else if is_first {
                (chunk.again, is_first) = (again, false);
            } else if chunk.again != again {
                intake.early = Some(record);
                break;
            }
            // The source gives the same records once more, unless it has changed meanwhile.
            let before = match ahead.front() {
                Some((at, _)) if *at == record.1 => ahead.pop_front().map(|(_, turned)| turned),
                _ if is_settled => Some(Turned::Settled),
                _ => {
                    ahead.clear();
                    None
                }
            };
            records.push((record, before));
        }

        // All of these end before the chunk is written or sent. One that is begun for the next
        // chunk would stand still meanwhile, and could hold what the writer waits for.
        let process = intake.process;
        let (has_failed, shared) = (Cell::new(false), &self.held.shared);
        let turned = stream::iter(records).map(async |((item, position), before)| {
            let mut times = match before {
                Some(Turned::Again(times, _)) => times,
                Some(before) => return (before, position),
                None => Failures::default(),
            };
            // None is called any more after one that failed. But those that are under way come to their end, because
            // somebody may have to pay for them.
            if has_failed.get() {
                return (Turned::Again(times, None), position);
            }
            let (count, outcome) = match item {
                Ok(item) => {
                    let turned = process.turn(item).await;
                    (&mut times.work, turned.map_err(|e| ("work", e)))
                }
                Err(e) => (&mut times.read, Err(("read", e))),
            };
            let turned = match outcome {
                Err((kind, e)) if shared.cause(&e) == Cause::Passing => {
                    *count += 1;
                    let count = *count;
                    match self.sizes.tries.is_some_and(|tries| count >= tries) {
                        true => Turned::Done(Err((kind, tried(count, e)))),
                        false => {
                            has_failed.set(true);
                            Turned::Again(times, Some((count, e)))
                        }
                    }
                }
                outcome => Turned::Done(outcome),
            };
            (turned, position)
        });
        let mut turned = pin!(turned.buffered(self.sizes.at_once));
        let (mut failed, mut most) = (None, 0);
        while let Some((turned, position)) = turned.next().await {
            let outcome = match turned {
                Turned::Again(times, e) => {
                    if let Some((count, e)) = e {
                        let what = format!("the item at {} failed", self.json(&position)?);
                        failed.get_or_insert_with(|| self.stayed(what, e));
                        most = most.max(count);
                    }
                    chunk
                        .ahead
                        .push_back((position, Turned::Again(times, None)));
                    continue;
                }
                turned if !chunk.ahead.is_empty() => match turned {
                    // It is no use to try the one before it again.
                    Turned::Done(Err((_, e))) if is_fatal(&e) => {
                        let what = format!("the item at {} failed", self.json(&position)?);
                        return Err(Halt::End(self.failed(what, e)));
                    }
                    // One before it has to be tried again first.
                    turned => {
                        chunk.ahead.push_back((position, turned));
                        continue;
                    }
                },
                Turned::Settled => {
                    chunk.places.push(position);
                    continue;
                }
                Turned::Done(outcome) => outcome,
            };
            match outcome {
                Ok(Some(item)) => {
                    chunk.items.push(item);
                    chunk.of.push(chunk.places.len());
                }
                Ok(None) if chunk.again => {
                    let why = "it may have been sent, and is left out now";
                    chunk.record(in_doubt(self.json(&position)?, why), None);
                }
                Ok(None) => {}
                Err((kind, e)) => {
                    let place = self.json(&position)?;
                    let what = || format!("the item at {place} failed");
                    // One of the engine's own says nothing about the item. It can come from a step
                    // inside of the function, and then the run cannot end without that one (R4). Nor does one of which
                    // the job says so.
                    if has::<Error>(&*e) || is_fatal(&e) {
                        return Err(Halt::End(self.failed(what(), e)));
                    }
                    // Nor does one that came of the wish to stop, whatever the job made of it (R29).
                    if self.held.shared.may_be_stopping() {
                        return Err(Halt::End(stopped().because(self.failed(what(), e))));
                    }
                    if chunk.again && doubt == Doubt::Record {
                        chunk.record(in_doubt(place, &self.reason(true, &e)), None);
                    } else {
                        self.set_aside(chunk, kind, place, e).await?;
                    }
                }
            }
            chunk.places.push(position);
        }
        // Those behind what was read in this try.
        chunk.ahead.append(&mut ahead);
        if let Some(error) = failed {
            return Err(Halt::Again(error, Some(most)));
        }
        if let Some(halt) = halted {
            return Err(halt);
        }
        chunk.ahead.clear();
        chunk.done = done;
        Ok(())
    }
}
