//! Reads a chunk, and has the functions of the job work on its items (R17, R19).
//!
//! What was read stands in a [`Line`], in the order of reading, until it goes out. The functions come to their end in any order, but a
//! chunk only takes what is ready at the front of the line. So everything is judged in the order of reading.
//!
//! This goes in rounds. In a round reading goes on, and every item that waits for its functions is given to them once. If they
//! fail with an error that passes, the item is gone, because they have taken it. So after a pause another reader reads it once
//! more, and it comes along in the next round. The first reader stays where it is, behind the last record of the line.

use super::flow::{Flow, Foreseen, ends_the_step, in_doubt, is_fatal};
use super::piece::{Chunk, Row, State};
use super::tries::{Again, Failed, Failures, Place, Waiting, tried};
use super::{Doubt, Process, Sizes};
use crate::error::{BoxError, Error, ErrorKind, OfWork, Raw, Result, find, has};
use crate::held::Held;
use crate::json;
use crate::log::warn;
use crate::progress::{Numbers, Phase, Tally};
use crate::shared::{Patience, Pause, short, stopped};
use crate::source::{Reader, Record, SaveFirst, Source};
use crate::store::{Cause, Reject};
use futures_util::stream::{FuturesUnordered, StreamExt};
use serde::Serialize;
use serde_json::Value;
use std::collections::VecDeque;
use std::fmt;
use std::future::pending;
use std::mem;
use std::pin::pin;
use std::time::Duration;
use tokio::time::{Instant, sleep_until, timeout};

/// Where the items of a part come from, and what was read of it and has not gone out yet.
pub(super) struct Intake<'a, S: Source, P: Process<S::Item>> {
    source: &'a S,
    process: &'a P,
    /// Makes the text of an item that is stored if that is set aside.
    keep: Keeps<S>,
    /// Stands behind the last record of the line. Nothing until it is opened, and again after an error of it.
    reader: Option<S::Reader>,
    /// Whether that one gives nothing more until all is saved that it has given out.
    waits: bool,
    /// Whether it has come to the end of the source.
    ended: bool,
    /// The error with which the source has ended instead. What was read before it counts.
    broken: Option<Error>,
    /// An error of the source that passes, if nobody has waited since.
    trouble: Option<Error>,
    line: Line<S, P>,
}

type Keeps<S> = Option<fn(&<S as Source>::Item) -> String>;

/// A record of the source `S` on its way through the functions of `P`.
type RowOf<S, P> = Row<
    <S as Source>::Item,
    <P as Process<<S as Source>::Item>>::One,
    <P as Process<<S as Source>::Item>>::Out,
    <S as Source>::Position,
>;

type ChunkOf<S, P> = Chunk<<P as Process<<S as Source>::Item>>::Out, <S as Source>::Position>;

/// The records that were read and have not gone out yet, in the order of reading.
struct Line<S: Source, P: Process<S::Item>> {
    all: VecDeque<RowOf<S, P>>,
    /// How many of them belong to the chunk that comes about. Behind these can be some of the next one: the record that is
    /// looked at before this one is saved (R26), one that is in doubt if these are not (R22), and those behind one that was not
    /// ready in time.
    rows: usize,
    /// Whether those of the chunk may have been sent before, once there is one with which something is to be done.
    again: Option<bool>,
    /// When the time of the chunk is over, if it has one.
    over: Option<Instant>,
    /// How many records there have to be before anything is done with them.
    least: usize,
}

/// Why reading ends before the source does.
enum Halt {
    /// Because of an error that passes. Reading can begin again behind what was read.
    Again(Error),
    /// Because of another error. What was read before it counts.
    End(Error),
    /// Nothing counts that was not saved before, so that every start ends like this: the source is another one now, it gives a
    /// position twice, or it has fewer records than it should.
    Nothing(Error),
    /// The source gives nothing more until all is saved that it has given out.
    Save,
}

impl From<Error> for Halt {
    fn from(error: Error) -> Self {
        Halt::End(error)
    }
}

impl<'a, S: Source, P: Process<S::Item>> Intake<'a, S, P> {
    pub(super) fn new<Tx: Send + 'static>(
        flow: &Flow<'_, Tx>,
        source: &'a S,
        process: &'a P,
        keep: Keeps<S>,
    ) -> Self {
        // Once something was saved, the part is bound to what it has read, and nobody asks again how much there is. A part that was refused
        // because of its file (R34) has a save as well, but has read nothing.
        let claim = &flow.held.claim;
        let is_new = claim.source.is_none() && claim.position.is_none();
        let least = if is_new { flow.sizes.at_least } else { 0 };
        Intake {
            source,
            process,
            keep,
            reader: None,
            waits: false,
            ended: false,
            broken: None,
            trouble: None,
            line: Line {
                all: VecDeque::new(),
                rows: 0,
                again: None,
                over: None,
                least: usize::try_from(least).unwrap_or(usize::MAX),
            },
        }
    }

    /// Whether another record has to be read before the chunk can go out.
    fn needs_more(&self, chunk: &ChunkOf<S, P>, sizes: &Sizes) -> bool {
        let can_read = !self.ended && !self.waits && self.broken.is_none();
        can_read && self.line.needs_more(chunk.places.len(), sizes)
    }

    /// Tells the reader that everything up to this position is saved. If that fails, it is as if the next record could not be
    /// read, unless there is none any more.
    pub(super) async fn saved<Tx: Send + 'static>(
        &mut self,
        flow: &Flow<'_, Tx>,
        position: &S::Position,
        is_done: bool,
    ) {
        let reader = self.reader.as_mut().filter(|_| self.broken.is_none());
        let Some(reader) = reader else {
            return;
        };
        let held = flow.held;
        let _reads = held.tally.measure(Phase::Read);
        let told = held.shared.guard(reader.saved(position));
        let what = "the source cannot take note of what is saved";
        if !is_done {
            if let Err(e) = told.await {
                match flow.halt(what, e) {
                    Halt::Again(error) => {
                        (self.reader, self.waits, self.trouble) = (None, false, Some(error));
                    }
                    Halt::End(error) | Halt::Nothing(error) => self.broken = Some(error),
                    Halt::Save => {}
                }
            }
            return;
        }
        // The part is done, so nobody waits for this as long as for anything else.
        let limit = held.shared.settings.lease;
        let error = match timeout(limit, told).await {
            Ok(Ok(())) => return,
            Ok(Err(e)) => held.shared.reason(&*e),
            Err(_) => format!("it took longer than {limit:?}"),
        };
        let (step, part) = (&*held.claim.at.step, held.claim.part);
        warn!(step, part, error, "{what}, and everything is done");
    }
}

impl<S: Source, P: Process<S::Item>> Line<S, P> {
    /// A new chunk takes what is there already.
    fn begin(&mut self, sizes: &Sizes) {
        (self.rows, self.again, self.over) = (0, None, None);
        while self.rows < self.all.len() && self.takes_next(0, sizes) {}
    }

    /// Forgets the records from this one on. So many were taken into the chunk before the first one of the line.
    fn cut(&mut self, at: usize, judged: usize) {
        self.all.truncate(at);
        self.rows = self.rows.min(at);
        if judged == 0 {
            let mut rest = self.all.iter().take(self.rows);
            let is_any = |row: &&RowOf<S, P>| !matches!(row.state, State::Settled);
            self.again = rest.find(is_any).map(|row| row.again);
        }
    }

    /// Whether the record behind those of the chunk belongs to it. All of its items may have been sent before, or none (R22).
    fn takes_next(&mut self, judged: usize, sizes: &Sizes) -> bool {
        let row = &self.all[self.rows];
        if judged + self.rows >= sizes.chunk() {
            return false;
        }
        if !matches!(row.state, State::Settled) {
            if self.again.is_some_and(|again| again != row.again) {
                return false;
            }
            self.again = Some(row.again);
        }
        self.rows += 1;
        // Its time begins with its first record, but not before it may begin at all.
        if self.over.is_none() && self.all.len() >= self.least {
            let now = Instant::now;
            self.over = sizes.or_after.and_then(|time| now().checked_add(time));
        }
        true
    }

    /// Whether another record has to be read. Also the one behind the chunk, which could have the same position as the last one
    /// of it. Not of a source that sees to this by itself: a query for what is not done yet gives other rows once these are
    /// saved (R26).
    fn needs_more(&self, judged: usize, sizes: &Sizes) -> bool {
        self.all.len() == self.rows && (judged + self.rows < sizes.chunk() || !S::SURE)
    }

    fn is_over(&self) -> bool {
        self.over.is_some_and(|over| Instant::now() >= over)
    }

    /// The record behind which the reader stands, if it is not saved yet.
    fn last<'l>(&'l self, chunk: &'l ChunkOf<S, P>) -> Option<&'l S::Position> {
        let last = self.all.back().map(|row| &row.place);
        last.or(chunk.places.last())
    }

    /// The records of the chunk that are not in it yet.
    fn rows(&self) -> impl DoubleEndedIterator<Item = &RowOf<S, P>> + ExactSizeIterator {
        self.all.iter().take(self.rows)
    }

    /// The first of them that is not ready in time is waited for, and no other one.
    fn wanted(&self) -> usize {
        if self.is_over() {
            self.rows.min(1)
        } else {
            self.rows
        }
    }
}

impl<'a, Tx: Send + 'static> Flow<'a, Tx> {
    fn halt(&self, what: impl fmt::Display, error: BoxError) -> Halt {
        if has::<SaveFirst>(&*error) {
            return Halt::Save;
        }
        match self.held.shared.cause(&error) {
            Cause::Passing => Halt::Again(self.stayed(what, error)),
            _ => Halt::End(self.failed(what, error)),
        }
    }

    /// Asks the source what it is. It must not change while a run reads from it (R28).
    async fn look_at<S: Source>(&mut self, source: &S) -> Result<(), Halt> {
        let now = self.held.shared.guard(source.describe()).await;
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
        let settings = self.held.shared.guard_now(|| source.settings());
        let settings = settings.map_err(|e| self.halt("cannot open the source", e))?;
        self.look_at_settings(settings)
    }

    /// The same for how it reads that. What only one of the two has said is no reason to stop: a newer version of the source
    /// can say more.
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

    /// Begins to read behind a record, or behind what is saved.
    async fn open<S: Source>(
        &mut self,
        source: &S,
        after: Option<&S::Position>,
    ) -> Result<S::Reader, Halt> {
        let after = match after {
            Some(after) => Some(self.json(after)?),
            None => self.position.clone(),
        };
        self.look_at(source).await?;
        let after = after.map(serde_json::from_value).transpose();
        let after = after.map_err(|e| {
            let what = "the saved position does not belong to this source";
            self.error(ErrorKind::Changed, what).because(e)
        })?;
        let reader = self.held.shared.guard(source.open(after)).await;
        reader.map_err(|e| self.halt("cannot open the source", e))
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
            self.shown(now)?
        );
        Err(Halt::Nothing(self.error(ErrorKind::Misuse, what)))
    }

    /// What was read just now, before anything is done with it.
    fn row<S: Source, P: Process<S::Item>>(
        &self,
        (item, place): Record<S::Item, S::Position>,
        before: Option<&S::Position>,
        keep: Keeps<S>,
    ) -> Result<RowOf<S, P>, Halt> {
        self.is_new::<S>(before, &place)?;
        let (mut again, mut is_settled) = (false, false);
        // Each of them has to be looked at, because any one of a chunk can be set aside and then be the last that is saved.
        if !(S::EXACT && self.maybe.is_empty() && self.settled.is_empty()) {
            let place = self.kept(&place)?;
            (again, is_settled) = (self.is_in_doubt(&place), self.is_settled(&place));
        }
        let mut row = Row {
            place,
            again,
            text: None,
            failures: Failures::default(),
            state: State::Settled,
        };
        if !is_settled {
            self.came::<S, P>(&mut row, item, keep);
        }
        Ok(row)
    }

    /// The source has given the item of a record, or says that it cannot be read.
    fn came<S: Source, P: Process<S::Item>>(
        &self,
        row: &mut RowOf<S, P>,
        item: Result<S::Item>,
        keep: Keeps<S>,
    ) {
        let shared = &self.held.shared;
        row.state = match item {
            Ok(item) => {
                // Now, because the first function takes the item away.
                let text = keep.filter(|_| row.text.is_none());
                let text = text.map(|keep| shared.guard_now(|| short(&keep(&item))));
                match text.transpose() {
                    Ok(text) => {
                        row.text = text.or(row.text.take());
                        State::Waits(item)
                    }
                    Err(e) => State::Bad("work", e),
                }
            }
            Err(e) => {
                if let Some(Raw { text, .. }) = keep.and_then(|_| find(&*e)) {
                    row.text = Some(short(&shared.shown_text(text)));
                }
                let kind = if has::<OfWork>(&*e) { "work" } else { "read" };
                self.failed_once::<S, P>(row, kind, e)
            }
        };
    }

    /// What an error makes of an item. If it passes, the item is tried again, unless it has had all its tries.
    fn failed_once<S: Source, P: Process<S::Item>>(
        &self,
        row: &mut RowOf<S, P>,
        kind: &'static str,
        error: BoxError,
    ) -> State<S::Item, P::One, P::Out> {
        let shared = &self.held.shared;
        if shared.cause(&error) != Cause::Passing {
            return State::Bad(kind, error);
        }
        let place = self.shown(&row.place).unwrap_or_default();
        let what = format!("the item at {place} failed");
        let place = match kind {
            _ if shared.cause_in_database(&error) == Cause::Passing => Place::Database,
            "read" => Place::Read,
            _ => Place::Work,
        };
        match row.failures.add(place, self.sizes.tries) {
            Ok(again) => State::Failed(Some(self.stayed(what, error)), again),
            Err(times) => State::Bad(kind, tried(times, error)),
        }
    }

    /// Reads one chunk, and has the functions of the job work on it. After a passing error reading begins again behind what was
    /// read, and functions that have failed are called once more (R19).
    ///
    /// Any other error comes back with what was read before it, which is to be saved first (R16).
    pub(super) async fn collect<S, P>(
        &mut self,
        intake: &mut Intake<'_, S, P>,
        doubt: Doubt,
    ) -> (ChunkOf<S, P>, Option<Error>)
    where
        S: Source,
        P: Process<S::Item>,
    {
        let mut chunk = Chunk::default();
        match self.gather(&mut chunk, intake, doubt).await {
            Ok(()) => (chunk, None),
            // It goes out with what it has, and the source can go on after that.
            Err(Halt::Save) => (chunk, None),
            Err(Halt::Nothing(error)) => (Chunk::default(), Some(error)),
            Err(Halt::End(error) | Halt::Again(error)) => (chunk, Some(error)),
        }
    }

    async fn gather<S, P>(
        &mut self,
        chunk: &mut ChunkOf<S, P>,
        intake: &mut Intake<'_, S, P>,
        doubt: Doubt,
    ) -> Result<(), Halt>
    where
        S: Source,
        P: Process<S::Item>,
    {
        let (held, sizes) = (self.held, self.sizes);
        self.has_enough(intake).await?;
        intake.line.begin(&sizes);
        // Everything else is saved.
        intake.waits &= !intake.line.all.is_empty();
        let mut reading = held.patience();
        let mut working = Waiting::new(held);
        // How many records were ready after the last round, and how often the function for the whole chunk has failed.
        let (mut ready, mut failed_together) = (0, 0);
        loop {
            let (trouble, line) = (intake.trouble.is_some(), intake.line.all.len());
            if !trouble {
                match self.read_again(chunk, intake).await {
                    Ok(()) => {}
                    Err(Halt::Again(error)) => intake.trouble = Some(error),
                    Err(Halt::End(error)) => {
                        self.finish(chunk, intake, doubt).await?;
                        return Err(Halt::End(error));
                    }
                    Err(halt) => return Err(halt),
                }
            }
            // In front of which of the records that were read the step ends. Nobody needs more of them then.
            let mut end = None;
            match self.round(chunk, intake, doubt).await {
                Ok(at) => end = at,
                // What came before it was worked on. Otherwise a source that fails now and then could never fill a chunk.
                Err(Halt::Again(error)) => {
                    (intake.reader, intake.waits, intake.trouble) = (None, false, Some(error));
                }
                Err(Halt::End(error)) => intake.broken = Some(error),
                Err(halt) => return Err(halt),
            }
            let records = intake.line.all.len();
            if records > line {
                reading.reset();
            }
            // As long as nobody knows whether there are enough of them, nothing is done with any, and nothing is saved (R28).
            if records < intake.line.least {
                if let Some(error) = intake.broken.take() {
                    return Err(Halt::Nothing(error));
                }
                let Some(error) = intake.trouble.take() else {
                    return Err(self.too_few(records, intake.line.least, intake.waits));
                };
                let pause = reading.next(error).map_err(Halt::Nothing)?;
                held.rest(pause).await.map_err(Halt::Nothing)?;
                self.tried_again(1);
                continue;
            }
            intake.line.least = 0;

            let is_over = intake.line.is_over();
            let needs_more = end.is_none() && intake.needs_more(chunk, &sizes);
            let is_whole = intake.trouble.is_none() && !needs_more;
            if P::TOGETHER {
                // No function has begun with what is behind the end.
                let wanted = end.map_or(usize::MAX, |end| end.saturating_sub(chunk.places.len()));
                let is_ready = is_whole && !intake.line.rows().take(wanted).any(Row::is_open);
                let is_fatal =
                    |row: &RowOf<S, P>| matches!(&row.state, State::Bad(_, e) if is_fatal(e));
                if is_ready || is_over || intake.line.rows().any(is_fatal) {
                    self.together(chunk, intake, &mut failed_together).await?;
                }
            }
            self.judge(chunk, intake, doubt).await?;
            if intake.line.rows == 0 && is_whole {
                if let Some(error) = intake.broken.take() {
                    return Err(Halt::End(error));
                }
                // Nothing is there to be saved, so the source is asked again.
                if chunk.places.is_empty() && mem::take(&mut intake.waits) {
                    continue;
                }
                chunk.done = intake.ended && intake.line.all.is_empty();
                return self.may_end(chunk);
            }
            // What is ready behind the first one that is not waits for the next chunk.
            if !chunk.places.is_empty() && (is_over || self.is_over_before(intake, &reading)) {
                return Ok(());
            }

            let now = chunk.places.len() + intake.line.rows().filter(|row| !row.is_open()).count();
            if now > ready {
                working.goes_on();
            }
            ready = now;
            let paused = self.pause(intake, &mut working, &mut reading);
            let paused = match paused {
                Ok(Some(pause)) => held.rest(pause).await,
                Ok(None) => Ok(()),
                Err(error) => Err(error),
            };
            if let Err(error) = paused {
                self.finish(chunk, intake, doubt).await?;
                return Err(Halt::End(error));
            }
        }
    }

    /// Whether the time of the chunk ends in the pause before the next round. Nothing gets ready in there, so the chunk goes
    /// out without it.
    fn is_over_before<S, P>(&self, intake: &Intake<'_, S, P>, reading: &Patience<'_>) -> bool
    where
        S: Source,
        P: Process<S::Item>,
    {
        let Some(over) = intake.line.over else {
            return false;
        };
        let pauses = self.held.settings.pauses;
        let works = intake.line.rows().filter_map(|row| match &row.state {
            State::Failed(_, again) => Some(again.pause(pauses)),
            _ => None,
        });
        let reads = intake.trouble.iter().map(|error| reading.coming(error));
        let longest = works.chain(reads).max();
        longest.is_some_and(|pause| Instant::now() + pause >= over)
    }

    /// How long to wait before the next round, if something has failed. An error if it is not tried again.
    fn pause<S, P>(
        &self,
        intake: &mut Intake<'_, S, P>,
        working: &mut Waiting<'a>,
        reading: &mut Patience<'a>,
    ) -> Result<Option<Pause<'a>>, Error>
    where
        S: Source,
        P: Process<S::Item>,
    {
        let (mut failed, wanted) = (Failed::default(), intake.line.wanted());
        for row in intake.line.all.iter_mut().take(wanted) {
            if let State::Failed(error, again) = &mut row.state {
                if let Some(error) = error.take() {
                    failed.add(error, *again, row.failures.since);
                }
            }
        }
        let pause = working.pause(failed)?;
        let Some(error) = intake.trouble.take() else {
            return Ok(pause);
        };
        let reads = reading.next(error)?;
        self.tried_again(1);
        Ok(Some(reads.or_longer(pause)))
    }

    /// Takes note that something was called again.
    pub(super) fn tried_again(&self, times: usize) {
        let mut tries = Numbers::default();
        tries.times.tries = times as u64;
        self.held.tally.add(tries);
    }

    /// For the end of the step: takes what is ready at the front of the line, which is saved before that.
    async fn finish<S, P>(
        &mut self,
        chunk: &mut ChunkOf<S, P>,
        intake: &mut Intake<'_, S, P>,
        doubt: Doubt,
    ) -> Result<(), Halt>
    where
        S: Source,
        P: Process<S::Item>,
    {
        if P::TOGETHER {
            self.together(chunk, intake, &mut 0).await?;
        }
        self.judge(chunk, intake, doubt).await
    }

    /// Reads as many records as the part has to have, if the first chunk does not show that they are there. Nothing is done
    /// with them, so a file that is too short has no effect at all.
    async fn has_enough<S, P>(&mut self, intake: &mut Intake<'_, S, P>) -> Result<(), Halt>
    where
        S: Source,
        P: Process<S::Item>,
    {
        let (held, least) = (self.held, intake.line.least);
        if least <= self.sizes.chunk() {
            return Ok(());
        }
        let (mut patience, mut records) = (held.patience(), 0);
        let (mut reader, mut last) = (None::<S::Reader>, None);
        while records < least {
            // Nothing was begun, so nobody has to wait for the end of it.
            self.may_go_on()?;
            let reads = held.tally.measure(Phase::Read);
            let next = async {
                let reader = match &mut reader {
                    Some(reader) => reader,
                    closed => closed.insert(self.open(intake.source, last.as_ref()).await?),
                };
                let next = held.shared.guard(reader.next()).await;
                let next = next.map_err(|e| self.halt("cannot read", e))?;
                // One that was replaced meanwhile is no short one.
                if next.is_none() {
                    self.look_at(intake.source).await?;
                }
                Ok(next)
            };
            let next = next.await;
            drop(reads);
            match next {
                Ok(Some((_, place))) => {
                    (last, records) = (Some(place), records + 1);
                    patience.reset();
                }
                Ok(None) => return Err(self.too_few(records, least, false)),
                Err(Halt::Save) => return Err(self.too_few(records, least, true)),
                Err(Halt::Again(error)) => {
                    reader = None;
                    held.rest(patience.next(error)?).await?;
                }
                Err(halt) => return Err(halt),
            }
        }
        intake.line.least = 0;
        Ok(())
    }

    fn too_few(&self, records: usize, least: usize, waits: bool) -> Halt {
        if waits {
            let what = format!(
                "nobody can see whether the source has {least} records (`at_least`), because it gives {records} of them and no other one \
                 until these are saved. This is so if a query does not look at its key, such as one for what is not done yet"
            );
            return Halt::Nothing(self.error(ErrorKind::Misuse, what));
        }
        let what = format!(
            "the source has {records} records, and it has to have {least} at least (`at_least`). Nothing was saved, so the next start \
             reads it from the beginning, also if it is another one by then"
        );
        Halt::Nothing(self.error(ErrorKind::Function, what))
    }

    /// Reads the items once more that are gone because a function has failed with them, if somebody has waited since. This
    /// needs a reader of its own, and the one of the intake stays where it is, with all that it has read ahead.
    async fn read_again<S, P>(
        &mut self,
        chunk: &ChunkOf<S, P>,
        intake: &mut Intake<'_, S, P>,
    ) -> Result<(), Halt>
    where
        S: Source,
        P: Process<S::Item>,
    {
        let Some(first) = intake.line.rows().position(Row::has_waited) else {
            return Ok(());
        };
        let _reads = self.held.tally.measure(Phase::Read);
        match self.read_from(first, chunk, intake).await {
            // It wants what is in front of them to be saved, and that is not ready yet. So it begins with that.
            Err(Halt::Save) if first > 0 && chunk.places.is_empty() => {
                self.read_from(0, chunk, intake).await
            }
            read => read,
        }
    }

    /// The same with a reader that begins with this record of the line.
    async fn read_from<S, P>(
        &mut self,
        first: usize,
        chunk: &ChunkOf<S, P>,
        intake: &mut Intake<'_, S, P>,
    ) -> Result<(), Halt>
    where
        S: Source,
        P: Process<S::Item>,
    {
        let (shared, judged) = (&self.held.shared, chunk.places.len());
        // If the source was read to its end, this one takes the place of the first reader, and looks whether that is still the end.
        let takes_over = intake.ended && !intake.line.is_over();
        let last = match takes_over {
            true => intake.line.all.len() - 1,
            false => {
                let last = intake.line.rows().rposition(Row::has_waited);
                last.unwrap_or(first)
            }
        };
        let before = match first {
            0 => chunk.places.last(),
            _ => Some(&intake.line.all[first - 1].place),
        };
        let mut reader = self.open(intake.source, before).await?;
        for at in first..=last {
            let next = loop {
                let next = shared.guard(reader.next()).await;
                match next.map_err(|e| self.halt("cannot read", e)) {
                    // Nothing is in front of it that is not saved.
                    Err(Halt::Save) if at + judged == 0 => {}
                    // It does not have the others any more, or it has them after what it has given out. So the chunk goes out without them.
                    Err(Halt::Save) if at > first => {
                        intake.line.cut(at, judged);
                        (intake.reader, intake.waits, intake.ended) = (None, true, false);
                        return Ok(());
                    }
                    next => break next?,
                }
            };
            let row = &mut intake.line.all[at];
            match next {
                Some((item, place)) if place == row.place => {
                    if row.has_waited() {
                        self.came::<S, P>(row, item, intake.keep);
                        self.tried_again(1);
                    }
                }
                // The source has changed since then. What is known of the records from here on does not count for others.
                next => {
                    intake.line.cut(at, judged);
                    (intake.reader, intake.waits, intake.ended) = (None, false, false);
                    if let Some(record) = next {
                        let last = intake.line.last(chunk);
                        let row = self.row::<S, P>(record, last, intake.keep)?;
                        intake.line.all.push_back(row);
                        intake.line.takes_next(judged, &self.sizes);
                        intake.reader = Some(reader);
                    }
                    return Ok(());
                }
            }
        }
        if takes_over {
            (intake.reader, intake.waits, intake.ended) = (Some(reader), false, false);
        }
        Ok(())
    }

    /// One round: reads what the chunk still needs, and gives each item that waits to its functions. Comes back when nothing is
    /// left that can be done now. No function is under way then (R17). Returns the record in front of which the step ends, if
    /// it was read, so that no other one is needed.
    async fn round<S, P>(
        &mut self,
        chunk: &ChunkOf<S, P>,
        intake: &mut Intake<'_, S, P>,
        doubt: Doubt,
    ) -> Result<Option<usize>, Halt>
    where
        S: Source,
        P: Process<S::Item>,
    {
        let (held, sizes) = (self.held, self.sizes);
        let (source, process, keep) = (intake.source, intake.process, intake.keep);
        let shared = &held.shared;
        if !P::WORKS {
            // Nothing is done with an item here, so nobody has to wait for it. This is for those that were read once more.
            for row in &mut intake.line.all {
                row.state = match mem::replace(&mut row.state, State::Works) {
                    State::Waits(item) => turned::<S, P>(process.turn(item).await),
                    state => state,
                };
            }
        }
        let call =
            |at: usize, item: S::Item| async move { (at, shared.guard(process.turn(item)).await) };
        let mut round = Round {
            line: &mut intake.line,
            sizes,
            doubt,
            judged: chunk.places.len(),
            ready: chunk.places.len(),
            can_read: intake.trouble.is_none()
                && !intake.ended
                && !intake.waits
                && intake.broken.is_none(),
            end: Foreseen::new(self.known_limit(), &chunk.bad()),
            in_a_row: 0,
            next: 0,
            running: FuturesUnordered::new(),
            call,
        };
        for at in 0..round.line.rows {
            round.look_at(at, held);
        }
        // Why nothing more is read. What was read before is worked on all the same.
        let mut halted = Ok(());
        if intake.reader.is_none() && round.wants_record() {
            let _reads = held.tally.measure(Phase::Read);
            match self.open(source, round.line.last(chunk)).await {
                Ok(reader) => intake.reader = Some(reader),
                Err(halt) => (halted, round.can_read) = (Err(halt), false),
            }
        }
        let (mut watch, mut has_ended) = (Stopwatch::new(&held.tally), false);
        loop {
            round.begin();
            watch.works(!round.running.is_empty());
            let reader = intake.reader.as_mut().filter(|_| round.wants_record());
            let Some(reader) = reader else {
                match round.running.next().await {
                    Some((at, returned)) => self.returned(&mut round, at, returned),
                    None => break,
                }
                continue;
            };
            // What the source says, or nothing if nobody waits for that any more.
            let said = {
                let mut next = pin!(shared.guard(reader.next()));
                // A source can say that it is fine to ask it again. Any other one is waited for.
                let over = round.line.over.filter(|_| S::LETS_GO);
                let mut is_over = pin!(async {
                    match over {
                        Some(over) => sleep_until(over).await,
                        None => pending().await,
                    }
                });
                loop {
                    tokio::select! {
                        biased;
                        Some((at, returned)) = round.running.next(), if !round.running.is_empty() => {
                            self.returned(&mut round, at, returned);
                            round.begin();
                            watch.works(!round.running.is_empty());
                            // It is no use to wait for a record if the step ends, or if the next thing is to try again.
                            if round.is_read() || S::LETS_GO && round.is_away() {
                                break None;
                            }
                        }
                        said = &mut next => break Some(said),
                        () = &mut is_over, if over.is_some() => break None,
                    }
                }
            };
            match said {
                Some(Ok(Some(record))) => {
                    match self.row::<S, P>(record, round.line.last(chunk), keep) {
                        Ok(mut row) => {
                            if !P::WORKS {
                                row.state = match row.state {
                                    State::Waits(item) => turned::<S, P>(process.turn(item).await),
                                    state => state,
                                };
                            }
                            round.put(row, held);
                        }
                        Err(halt) => halted = Err(halt),
                    }
                }
                Some(Ok(None)) => (has_ended, round.can_read) = (true, false),
                Some(Err(e)) => match self.halt("cannot read", e) {
                    Halt::Save => (intake.waits, round.can_read) = (true, false),
                    halt => halted = Err(halt),
                },
                // The step ends, or the time of the chunk is over. Nobody asks a reader again that was cut off.
                None => {
                    round.can_read = false;
                    if !S::LETS_GO {
                        intake.reader = None;
                    }
                }
            }
            round.can_read &= halted.is_ok();
        }
        let end = round.is_read().then(|| round.end.at());
        drop(round);
        // Not before the functions are done, because what the source needs for that could be in use there.
        if has_ended {
            self.look_at(source).await?;
            intake.ended = true;
        }
        halted.map(|()| end)
    }

    /// The functions have come to their end with an item.
    fn returned<S, P, C, F>(
        &self,
        round: &mut Round<'_, S, P, C, F>,
        at: usize,
        returned: Result<Option<P::One>>,
    ) where
        S: Source,
        P: Process<S::Item>,
        C: Fn(usize, S::Item) -> F,
        F: Future,
    {
        let row = &mut round.line.all[at];
        row.state = match returned {
            Ok(one) => {
                round.in_a_row = 0;
                turned::<S, P>(Ok(one))
            }
            Err(e) => {
                let tries = row.failures.work;
                let state = self.failed_once::<S, P>(row, "work", e);
                round.in_a_row = match &state {
                    State::Failed(..) => round.in_a_row + 1,
                    // It was the last try of this item, which says nothing about whether the next one can work.
                    _ if row.failures.work > tries => round.in_a_row,
                    _ => 0,
                };
                state
            }
        };
        round.look_at(at, self.held);
    }

    /// Has the function for the whole chunk work on all items at the front of the line that are ready for it.
    async fn together<S, P>(
        &mut self,
        chunk: &ChunkOf<S, P>,
        intake: &mut Intake<'_, S, P>,
        failed: &mut u32,
    ) -> Result<(), Halt>
    where
        S: Source,
        P: Process<S::Item>,
    {
        let (shared, line) = (&self.held.shared, &mut intake.line);
        let (known, judged) = (self.known_limit(), chunk.places.len());
        let mut aside = chunk.bad().len();
        let (mut at, mut items) = (vec![], vec![]);
        for (n, row) in line.all.iter_mut().take(line.rows).enumerate() {
            if known.is_over(judged + n, aside, false).is_some() {
                break;
            }
            match mem::replace(&mut row.state, State::Works) {
                State::Turned(one) => {
                    at.push(n);
                    items.push(one);
                    continue;
                }
                state => row.state = state,
            }
            // Nothing is done with what is behind one that is not ready, or behind the end of the step.
            if row.is_open() {
                break;
            }
            if let State::Bad(_, e) = &row.state {
                aside += 1;
                if ends_the_step(e) || known.is_over(judged + n, aside, true).is_some() {
                    break;
                }
            }
        }
        let [Some(first), Some(last)] = [at.first(), at.last()] else {
            return Ok(());
        };
        let count = items.len();
        let returned = {
            let _works = self.held.tally.measure(Phase::Work);
            shared.guard(intake.process.together(items)).await
        };
        let error = match returned {
            Ok(results) if results.len() == count => {
                *failed = 0;
                for (at, result) in at.into_iter().zip(results) {
                    let row = &mut line.all[at];
                    row.state = match result {
                        Ok(item) => State::Ready(Some(item)),
                        Err(e) => self.failed_once::<S, P>(row, "work", e),
                    };
                }
                return Ok(());
            }
            Ok(results) => {
                let got = results.len();
                let what =
                    format!("the function for the chunk returned {got} results for {count} items");
                return Err(Halt::End(self.error(ErrorKind::Misuse, what)));
            }
            Err(e) => e,
        };
        let [first, last] = [first, last].map(|at| self.shown(&line.all[*at].place));
        let what = format!("cannot work on the chunk from {} to {}", first?, last?);
        if shared.cause(&error) != Cause::Passing {
            let error = self.failed(what, error);
            return Err(Halt::End(match shared.may_be_stopping() {
                true => stopped().because(error),
                false => error,
            }));
        }
        // No item is to blame, and all of them are gone. So they have as much time as anything else.
        *failed += 1;
        let again = match shared.cause_in_database(&error) {
            Cause::Passing => Again::Soon(*failed),
            _ => Again::Later(*failed),
        };
        let mut error = Some(self.stayed(what, error));
        for at in at {
            let row = &mut line.all[at];
            row.failures.since.get_or_insert_with(Instant::now);
            // All of them wait as long as the first one.
            row.state = State::Failed(error.take(), again);
        }
        Ok(())
    }

    /// Takes what is ready at the front of the line into the chunk, in the order of reading (R17, R21). Says why if the step
    /// ends at one of them, or if it is no use to go on.
    async fn judge<S, P>(
        &self,
        chunk: &mut ChunkOf<S, P>,
        intake: &mut Intake<'_, S, P>,
        doubt: Doubt,
    ) -> Result<(), Halt>
    where
        S: Source,
        P: Process<S::Item>,
    {
        let (keeps, line) = (intake.keep.is_some(), &mut intake.line);
        let (known, mut limit) = (self.known_limit(), None);
        let mut aside = chunk.bad().len();
        chunk.again = line.again.unwrap_or_default();
        while line.rows > 0 {
            let at = chunk.places.len();
            // The step can end in front of a good one, and then nobody has to know whether that is one.
            if let Some(why) = known.is_over(at, aside, false) {
                let error = self.too_many(why, &Value::Null, None);
                return Err(self.ends_here(line, error));
            }
            let is_ready =
                |row: &RowOf<S, P>| !row.is_open() && !matches!(row.state, State::Turned(_));
            if !line.all.front().is_some_and(is_ready) {
                break;
            }
            let Some(Row {
                place,
                again,
                text,
                state,
                ..
            }) = line.all.pop_front()
            else {
                break;
            };
            line.rows -= 1;
            let item = match state {
                State::Bad(kind, e) => {
                    let position = self.json(&place)?;
                    let what =
                        || format!("the item at {} failed", self.held.shared.shown(&position));
                    // One of the engine's own says nothing about the item. It can come from a step inside of the function, and
                    // then the run cannot end without that one (R4). Nor does a panic, or one of which the job says so.
                    if ends_the_step(&e) {
                        return Err(self.ends_here(line, self.failed(what(), e)));
                    }
                    // Nor does one that came of the wish to stop, whatever the job made of it (R29).
                    if self.held.shared.may_be_stopping() {
                        let error = stopped().because(self.failed(what(), e));
                        return Err(self.ends_here(line, error));
                    }
                    if again && doubt == Doubt::Record {
                        let mut reject = in_doubt(position, &self.reason(true, &e));
                        reject.item = text;
                        chunk.record(reject, None);
                    } else {
                        // Other parts can have set some aside as well.
                        let limit = match limit {
                            Some(limit) => limit,
                            None => *limit.insert(self.limit(self.held.shared.asking()).await?),
                        };
                        aside += 1;
                        if let Some(why) = limit.is_over(at, aside, true) {
                            let error = self.too_many(why, &position, Some((kind, again, e)));
                            return Err(self.ends_here(line, error));
                        }
                        let reason = self.reason(again, &e);
                        let reject = Reject {
                            position,
                            kind,
                            reason,
                            item: text,
                        };
                        chunk.record(reject, Some(e));
                    }
                    None
                }
                State::Ready(item) => {
                    if item.is_none() && again {
                        let why = "it may have been sent, and is left out now";
                        let mut reject = in_doubt(self.json(&place)?, why);
                        reject.item.clone_from(&text);
                        chunk.record(reject, None);
                    }
                    item.map(|item| (item, text))
                }
                _ => None,
            };
            let text = item.and_then(|(item, text)| {
                chunk.items.push(item);
                chunk.of.push(at);
                text
            });
            if keeps {
                chunk.texts.push(text);
            }
            chunk.places.push(place);
        }
        match self.no_use(line) {
            Some(error) => Err(Halt::End(error)),
            None => Ok(()),
        }
    }

    /// Whether one of the records of the chunk that are not in it yet has an error with which it is no use to go on, or to wait
    /// for others.
    fn no_use<S: Source, P: Process<S::Item>>(&self, line: &mut Line<S, P>) -> Option<Error> {
        let mut rows = line.all.iter_mut().take(line.rows);
        let row = rows.find(|row| matches!(&row.state, State::Bad(_, e) if is_fatal(e)))?;
        let State::Bad(_, e) = mem::replace(&mut row.state, State::Works) else {
            return None;
        };
        let place = self.shown(&row.place).unwrap_or_default();
        Some(self.failed(format!("the item at {place} failed"), e))
    }

    /// The step ends with this error, and nobody else hears of one behind it that says more.
    fn ends_here<S: Source, P: Process<S::Item>>(
        &self,
        line: &mut Line<S, P>,
        error: Error,
    ) -> Halt {
        let behind = self.no_use(line);
        Halt::End(error.and(&behind))
    }

    /// At the end of the part the share of the records that were set aside is asked for once more (R21).
    fn may_end<O, K: Serialize>(&self, chunk: &mut Chunk<O, K>) -> Result<(), Halt> {
        if !chunk.done {
            return Ok(());
        }
        let limit = self.known_limit();
        match limit.first_of(&chunk.bad(), chunk.places.len(), true) {
            Some((at, why)) => Err(Halt::End(self.ends_in_front(chunk, at, why)?)),
            None => Ok(()),
        }
    }
}

/// What the functions for single items have made of one.
fn turned<S: Source, P: Process<S::Item>>(
    one: Result<Option<P::One>>,
) -> State<S::Item, P::One, P::Out> {
    match one {
        Ok(None) => State::Ready(None),
        Ok(Some(one)) => match P::ready(one) {
            Ok(item) => State::Ready(Some(item)),
            Err(one) => State::Turned(one),
        },
        Err(e) => State::Bad("work", e),
    }
}

/// What a round knows of the chunk, and the functions that are under way.
struct Round<'l, S: Source, P: Process<S::Item>, C, F> {
    line: &'l mut Line<S, P>,
    sizes: Sizes,
    doubt: Doubt,
    /// How many records are in the chunk already, and how many of all are ready.
    judged: usize,
    ready: usize,
    /// Whether there is a reader that can be asked for more.
    can_read: bool,
    end: Foreseen,
    /// How many functions in a row have failed with an error that passes.
    in_a_row: usize,
    /// The first record of the line that no function has had in this round.
    next: usize,
    running: FuturesUnordered<F>,
    call: C,
}

impl<S, P, C, F> Round<'_, S, P, C, F>
where
    S: Source,
    P: Process<S::Item>,
    C: Fn(usize, S::Item) -> F,
    F: Future,
{
    /// Gives items to their functions, as many as may work at the same time.
    fn begin(&mut self) {
        if !P::WORKS || !self.has_enough() {
            return;
        }
        while self.running.len() < self.sizes.at_once && !self.is_away() {
            // Once the time of the chunk is over, only its first item is waited for.
            let last = match self.judged {
                0 => self.line.wanted(),
                _ if self.line.is_over() => 0,
                _ => self.line.rows,
            };
            if self.next >= last || self.end.is_behind(self.judged + self.next) {
                break;
            }
            let (at, row) = (self.next, &mut self.line.all[self.next]);
            self.next += 1;
            match mem::replace(&mut row.state, State::Works) {
                State::Waits(item) => self.running.push((self.call)(at, item)),
                state => row.state = state,
            }
        }
    }

    /// Whether there are as many records as the part has to have.
    fn has_enough(&self) -> bool {
        self.judged + self.line.all.len() >= self.line.least
    }

    /// Once as many in a row have failed as may work at the same time, it is no use to ask for the others now.
    fn is_away(&self) -> bool {
        self.in_a_row >= self.sizes.at_once
    }

    /// Whether everything was read up to the record in front of which the step ends.
    fn is_read(&self) -> bool {
        self.end.is_passed(self.judged + self.line.all.len())
    }

    fn wants_record(&self) -> bool {
        // It is no use to read on if the step ends, or if the next thing is to try again.
        let goes_on = !self.is_read() && !self.is_away() || !self.has_enough();
        let needs_more = self.line.needs_more(self.judged, &self.sizes);
        self.can_read && goes_on && needs_more && !self.line.is_over()
    }

    /// Puts what was read just now behind the others.
    fn put<Tx: Send + 'static>(&mut self, row: RowOf<S, P>, held: &Held<Tx>) {
        self.line.all.push_back(row);
        if self.line.takes_next(self.judged, &self.sizes) {
            self.look_at(self.line.rows - 1, held);
        }
    }

    /// Takes note of what is known about a record now.
    fn look_at<Tx: Send + 'static>(&mut self, at: usize, held: &Held<Tx>) {
        let row = &self.line.all[at];
        if !row.is_open() {
            self.ready += 1;
            held.is_ready(self.ready, self.sizes.chunk());
        }
        let State::Bad(_, e) = &row.state else {
            return;
        };
        let at = self.judged + at;
        if is_fatal(e) {
            self.end.is_at(0);
        } else if ends_the_step(e) || held.shared.may_be_stopping() {
            self.end.is_at(at);
        } else if !(row.again && self.doubt == Doubt::Record) {
            self.end.sets_aside(at);
        }
    }
}

/// How long functions work, and how long the source is all that the step waits for.
struct Stopwatch<'t> {
    tally: &'t Tally,
    works: bool,
    since: Instant,
    /// The time without and with a function at work.
    times: [Duration; 2],
}

impl<'t> Stopwatch<'t> {
    fn new(tally: &'t Tally) -> Self {
        Stopwatch {
            tally,
            works: false,
            since: Instant::now(),
            times: [Duration::ZERO; 2],
        }
    }

    /// Whether a function is at work from now on.
    fn works(&mut self, works: bool) {
        if works != self.works {
            let now = Instant::now();
            self.times[usize::from(self.works)] += now - self.since;
            (self.works, self.since) = (works, now);
        }
    }
}

impl Drop for Stopwatch<'_> {
    fn drop(&mut self) {
        self.works(!self.works);
        let mut sum = Numbers::default();
        [sum.times.read, sum.times.work] = self.times;
        self.tally.add(sum);
    }
}
