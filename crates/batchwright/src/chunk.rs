//! Items on their way from a source, in chunks, to the database or somewhere else.

use crate::error::{BoxError, Error, ErrorKind, NotSent, Result, has};
use crate::held::{Held, Tried, lost};
use crate::json;
use crate::shared::{short, stopped};
use crate::source::{Reader, Record, Source};
use crate::step::{Next, Target};
use crate::store::{Cause, Counts, Done, Reject, Save};
use futures_util::stream::{self, StreamExt};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fmt;
use std::pin::pin;

/// What happens to an item between reading and writing.
pub trait Process<I> {
    /// What it becomes.
    type Out;
    /// Whether it does anything. If not, [`at_once`](Reading::at_once) is refused.
    const WORKS: bool = true;
    /// Turns one item into another, or leaves it out.
    #[allow(async_fn_in_trait)]
    async fn turn(&self, item: I) -> Result<Option<Self::Out>>;
}

/// Leaves items as they are.
#[derive(Debug)]
pub struct Keep;

impl<I> Process<I> for Keep {
    type Out = I;
    const WORKS: bool = false;
    async fn turn(&self, item: I) -> Result<Option<I>> {
        Ok(Some(item))
    }
}

/// Made by [`Reading::map`].
#[derive(Debug)]
pub struct Map<P, F>(P, F);

impl<I, P: Process<I>, O, F: AsyncFn(P::Out) -> Result<O>> Process<I> for Map<P, F> {
    type Out = O;
    async fn turn(&self, item: I) -> Result<Option<O>> {
        match self.0.turn(item).await? {
            Some(item) => self.1(item).await.map(Some),
            None => Ok(None),
        }
    }
}

/// Made by [`Reading::filter_map`].
#[derive(Debug)]
pub struct FilterMap<P, F>(P, F);

impl<I, P: Process<I>, O, F: AsyncFn(P::Out) -> Result<Option<O>>> Process<I> for FilterMap<P, F> {
    type Out = O;
    async fn turn(&self, item: I) -> Result<Option<O>> {
        match self.0.turn(item).await? {
            Some(item) => self.1(item).await,
            None => Ok(None),
        }
    }
}

/// What to do with items that may have been sent or not, because the process that sent them
/// died before it could note the outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Doubt {
    /// Send them again. Right for a receiver that recognizes what it already has. Give it a key for
    /// each item, and not one for the whole call: the same items can go out again in other chunks.
    Resend,
    /// Leave them out, and record them in the table `batchwright_reject`, so that somebody can
    /// look into it.
    Record,
}

/// Items on their way. Made by [`Step::read`](crate::Step::read) and
/// [`Part::read`](crate::Part::read).
#[must_use = "nothing is read until `write` or `send` is called and awaited"]
pub struct Reading<Tx: Send + 'static, S, P> {
    target: Target<Tx>,
    source: S,
    process: P,
    sizes: Sizes,
}

#[derive(Debug, Clone, Copy)]
struct Sizes {
    chunk: usize,
    at_once: usize,
    max_rejects: u64,
}

impl<Tx: Send + 'static, S, P> fmt::Debug for Reading<Tx, S, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Reading")
            .field("sizes", &self.sizes)
            .finish_non_exhaustive()
    }
}

impl<Tx: Send + 'static, S: Source> Reading<Tx, S, Keep> {
    pub(crate) fn new(target: Target<Tx>, source: S) -> Self {
        let sizes = Sizes {
            chunk: 1000,
            at_once: 1,
            max_rejects: 0,
        };
        Reading {
            target,
            source,
            process: Keep,
            sizes,
        }
    }
}

impl<Tx: Send + 'static, S: Source, P> Reading<Tx, S, P> {
    /// How many items are read for one transaction, or for one call of the sending function.
    /// 1000 unless set.
    pub fn chunks(mut self, items: usize) -> Self {
        self.sizes.chunk = items;
        self
    }

    /// How many items of a chunk go through [`map`](Self::map) and
    /// [`filter_map`](Self::filter_map) at the same time, in this process and part. 1 unless
    /// set. They are still written in the order they were read.
    ///
    /// This is for functions that wait, such as for a service. All of them are one task, so they compute one after the
    /// other, on one core. A function that computes for long hands that to another thread:
    ///
    /// ```no_run
    /// # use batchwright::{Cx, Result, csv};
    /// # type Order = (i64, i64);
    /// # fn price(order: Order) -> i64 { order.1 }
    /// # async fn job(cx: Cx<()>) -> Result<()> {
    /// let orders = cx.step("price").read(csv::<Order>("orders.csv"));
    /// let prices = orders.at_once(8).map(async |order| {
    ///     Ok(tokio::task::spawn_blocking(move || price(order)).await?)
    /// });
    /// # prices.write(async |_, _| Ok(())).await?;
    /// # Ok(()) }
    /// ```
    ///
    /// Writing and sending get whole chunks, one after the other. To have several of them on
    /// their way at the same time, split the step into [`parts`](crate::Step::parts).
    pub fn at_once(mut self, items: usize) -> Self {
        self.sizes.at_once = items;
        self
    }

    /// How many bad items of a part are set aside before the step fails. 0 unless set.
    ///
    /// Bad are records that cannot be read, items whose function returns an error, and items
    /// that the database refuses because of their data. They are recorded with the reason in
    /// the table `batchwright_reject`, and the limit counts them over all starts. The run
    /// completes without them, so look at the [`Counts`] of the step.
    ///
    /// An error that is not about an item never counts. The engine knows this of a call that got no answer, if the
    /// error says so (R19), of a step inside of the function, and of the wish to stop. Of others the
    /// function has to say so, with [`passing`](crate::passing). For example, give it all errors of an HTTP
    /// client: `.map_err(passing)`. Otherwise good items are set aside while the service is away.
    pub fn max_rejects(mut self, items: u64) -> Self {
        self.sizes.max_rejects = items;
        self
    }

    /// Turns every item into another one.
    ///
    /// The function is called when the whole chunk was read and everything before it is saved.
    /// It can be called again for the same item, after a crash or a [`passing`](crate::passing)
    /// error.
    pub fn map<O, F>(self, f: F) -> Reading<Tx, S, Map<P, F>>
    where
        P: Process<S::Item>,
        F: AsyncFn(P::Out) -> Result<O>,
    {
        let Reading {
            target,
            source,
            process,
            sizes,
        } = self;
        Reading {
            target,
            source,
            process: Map(process, f),
            sizes,
        }
    }

    /// Turns every item into another one, or leaves it out. For the rest it is like
    /// [`map`](Self::map).
    pub fn filter_map<O, F>(self, f: F) -> Reading<Tx, S, FilterMap<P, F>>
    where
        P: Process<S::Item>,
        F: AsyncFn(P::Out) -> Result<Option<O>>,
    {
        let Reading {
            target,
            source,
            process,
            sizes,
        } = self;
        Reading {
            target,
            source,
            process: FilterMap(process, f),
            sizes,
        }
    }

    /// Writes the items, chunk by chunk. **Exactly once**: the transaction of a chunk also
    /// saves how far the step has come.
    ///
    /// The function has to use the transaction it is given and must not end it: what it commits
    /// itself stays, whatever becomes of the chunk. It is called again with the same items if
    /// the transaction lost against another one, so it must not change anything else. It must not
    /// let the transaction wait for longer than the [`lease`](crate::Job::lease) between two statements.
    ///
    /// If the database refuses the data, the function gets the first half of the items, and then the
    /// others. So a chunk can be saved in several pieces, and an item is only a bad one if the database refuses
    /// it on its own, after everything before it was saved. Two rows that do not go together in one statement, such
    /// as the same key twice in `insert .. on conflict do update`, are both written like this.
    ///
    /// An item can need the ones before it, but none that comes later, such as the row its foreign
    /// key refers to. A chunk can end between the two, and then the item is a bad one.
    ///
    /// Returns the counts of all starts and processes that worked on the step.
    ///
    /// ```no_run
    /// # use batchwright::{Cx, Result, csv};
    /// # struct Tx;
    /// # #[derive(serde::Deserialize)] struct Order { id: i64 }
    /// # async fn insert(tx: &mut Tx, id: i64) -> Result<()> { Ok(()) }
    /// # async fn job(cx: Cx<Tx>) -> Result<()> {
    /// // `async |tx, orders|`, and not `|tx, orders| async move`, which cannot borrow them.
    /// cx.step("load").read(csv::<Order>("orders.csv")).write(async |tx, orders| {
    ///     for order in orders {
    ///         insert(tx, order.id).await?;
    ///     }
    ///     Ok(())
    /// }).await?;
    /// # Ok(()) }
    /// ```
    pub async fn write<W>(self, write: W) -> Result<Counts, Error>
    where
        P: Process<S::Item>,
        W: AsyncFn(&mut Tx, &[P::Out]) -> Result<()>,
    {
        let Reading {
            target,
            source,
            process,
            sizes,
        } = self;
        let name = target.name();
        let mut work = target.begin()?;
        sizes.check(P::WORKS, name)?;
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

    /// Sends the items somewhere else, chunk by chunk: mails, messages, calls.
    ///
    /// No transaction covers this, so a process can die when it has sent a chunk and not
    /// noted it. Then exactly the items of this chunk are in doubt, and `doubt` says what
    /// happens to them. The function is told whether its items may have been sent before.
    ///
    /// If it returns an error, the whole chunk stays in doubt, and the step ends. The next start
    /// goes on after it, or this one, if it comes to the same step once more. If nothing went
    /// out for certain, say so with [`not_sent`](crate::not_sent), and if the same can work the
    /// next time, with [`passing`](crate::passing).
    ///
    /// Everything here is about the chunk. A function that makes one call for each item should
    /// get one item at a time, with [`chunks(1)`](Self::chunks). Otherwise one call without an
    /// answer puts all of them in doubt. To send faster, split the step into
    /// [`parts`](crate::Step::parts).
    pub async fn send<W>(self, doubt: Doubt, send: W) -> Result<Counts, Error>
    where
        P: Process<S::Item>,
        W: AsyncFn(&[P::Out], bool) -> Result<()>,
    {
        self.send_and(doubt, send, nothing::<Tx, P::Out>, false)
            .await
    }

    /// The same as [`send`](Self::send), and writes something about it to the database.
    ///
    /// `then` works in the transaction that notes the chunk as sent. It gets the items and what
    /// `send` returned for them, such as the numbers of the messages. This is `None` if they
    /// were not sent, because they are in doubt and [`Doubt::Record`] leaves them out.
    pub async fn send_then<A, W, T>(self, doubt: Doubt, send: W, then: T) -> Result<Counts, Error>
    where
        P: Process<S::Item>,
        W: AsyncFn(&[P::Out], bool) -> Result<A>,
        T: AsyncFn(&mut Tx, &[P::Out], Option<&A>) -> Result<()>,
    {
        self.send_and(doubt, send, then, true).await
    }

    async fn send_and<A, W, T>(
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
        sizes.check(P::WORKS, name)?;
        loop {
            let held = match work.next().await? {
                Next::Done(done) => return Ok(done.counts),
                Next::Part(held) => held,
            };
            let worked = held.watch(async {
                let _busy = held.shared.busy();
                held.has_no_steps().await?;
                let mut flow = Flow::new(&held, sizes);
                flow.maybe = flow.noted::<S::Position>()?;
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

impl Sizes {
    /// A setting is followed or refused (R30). `works` is whether the items go through a function.
    /// The step has begun before this, so that the job cannot hide that it is not done (R4).
    fn check(self, works: bool, name: String) -> Result<(), Error> {
        let what = match self {
            Sizes { chunk: 0, .. } | Sizes { at_once: 0, .. } => {
                "`chunks(0)` and `at_once(0)` would do nothing"
            }
            Sizes { at_once: 2.., .. } if !works => {
                "`at_once` is about `map` and `filter_map`, and this step has none. A chunk is written or sent as a \
                 whole. To do that with several at the same time, split the step into `parts`"
            }
            _ => return Ok(()),
        };
        Err(Error::new(ErrorKind::Misuse, format!("{name}: {what}")).placed())
    }
}

async fn nothing<Tx, O>(_: &mut Tx, _: &[O], _: Option<&()>) -> Result<()> {
    Ok(())
}

/// How far the items of a part have come.
struct Flow<'a, Tx: Send + 'static> {
    held: &'a Held<Tx>,
    sizes: Sizes,
    seq: i64,
    position: Option<Value>,
    counts: Counts,
    /// What the source said about itself when reading began the first time (R28).
    source: Option<Value>,
    /// The positions of the items that are in doubt, by their text (R22).
    maybe: BTreeMap<String, Value>,
    /// Whether a function of the job writes something about the items that were sent.
    writes_too: bool,
}

/// Why reading ends before the source does.
enum Halt {
    /// Because of a passing error. Reading can begin again after what was read.
    Again(Error),
    /// Because of another error. What was read before it counts.
    End(Error),
    /// The source is another one now, so nothing counts that was not saved before.
    Changed(Error),
}

impl From<Error> for Halt {
    fn from(error: Error) -> Self {
        Halt::End(error)
    }
}

/// Where the items of a part come from.
struct Intake<'a, S: Source, P> {
    source: &'a S,
    process: &'a P,
    /// Nothing until it is opened, and again after an error.
    reader: Option<S::Reader>,
    /// A record that was read but belongs to the next chunk (R22).
    early: Option<Record<S::Item, S::Position>>,
}

/// What is read for one transaction.
struct Chunk<O, K> {
    /// The position of each record.
    places: Vec<K>,
    items: Vec<O>,
    /// Which of the records each item was.
    of: Vec<usize>,
    /// What is recorded instead of being an item, and which of the records it was.
    rejects: Vec<(usize, Reject)>,
    /// Whether the source has no more.
    done: bool,
    /// Whether the items may have been sent before.
    again: bool,
    /// Its first record is one too many, and this is the error about it. It has nothing else.
    failed: Option<Error>,
}

impl<'a, Tx: Send + 'static> Flow<'a, Tx> {
    fn new(held: &'a Held<Tx>, sizes: Sizes) -> Self {
        let claim = &held.claim;
        Flow {
            held,
            sizes,
            seq: claim.seq,
            position: claim.position.clone(),
            counts: claim.counts,
            source: claim.source.clone(),
            maybe: BTreeMap::new(),
            writes_too: false,
        }
    }

    fn done(&self) -> Done {
        Done {
            output: Value::Null,
            counts: self.counts,
        }
    }

    fn error(&self, kind: ErrorKind, what: impl fmt::Display) -> Error {
        Error::new(kind, format!("{}: {what}", self.held.name())).placed()
    }

    /// An error of one of the job's functions.
    fn failed(&self, what: impl fmt::Display, error: BoxError) -> Error {
        Error::from_work(|| format!("{}: {what}", self.held.name()), error)
    }

    /// The same for one that did not pass.
    fn stayed(&self, what: impl fmt::Display, error: BoxError) -> Error {
        self.held
            .shared
            .stayed(format!("{}: {what}", self.held.name()), error)
    }

    fn halt(&self, what: impl fmt::Display, error: BoxError) -> Halt {
        match self.held.shared.cause(&error) {
            Cause::Passing => Halt::Again(self.stayed(what, error)),
            _ => Halt::End(self.failed(what, error)),
        }
    }

    fn json(&self, position: &impl Serialize) -> Result<Value, Error> {
        serde_json::to_value(position).map_err(|e| self.unusable(e))
    }

    /// The same for one that was read just now. With one that JSON cannot bring back nobody could go on
    /// (R26).
    fn kept<K>(&self, position: &K) -> Result<Value, Error>
    where
        K: Serialize + DeserializeOwned + PartialEq,
    {
        json::kept(position).map_err(|e| self.unusable(e))
    }

    fn unusable(&self, error: serde_json::Error) -> Error {
        let what = "a position of the source cannot be kept as JSON";
        self.error(ErrorKind::Misuse, what).because(error)
    }

    /// Between two chunks is the time to stop (R29).
    fn may_go_on(&self) -> Result<(), Error> {
        match self.held.shared.stop.is_set() {
            true => Err(stopped()),
            false => Ok(()),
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
                Err(Halt::Changed(self.error(ErrorKind::Changed, what)))
            }
            Some(_) => Ok(()),
            None => {
                self.source = Some(now);
                Ok(())
            }
        }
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
    async fn collect<S, P>(
        &mut self,
        intake: &mut Intake<'_, S, P>,
        doubt: Doubt,
    ) -> (Chunk<P::Out, S::Position>, Option<Error>)
    where
        S: Source,
        P: Process<S::Item>,
    {
        let mut patience = self.held.shared.patience();
        let mut chunk = Chunk::default();
        loop {
            let before = chunk.places.len();
            let error = match self.fill(&mut chunk, intake, doubt).await {
                Ok(()) => return (chunk, None),
                Err(Halt::Changed(error)) => return (Chunk::default(), Some(error)),
                Err(Halt::End(error)) => return (chunk, Some(error)),
                Err(Halt::Again(error)) => error,
            };
            (intake.reader, intake.early) = (None, None);
            if chunk.places.len() > before {
                patience.reset();
            }
            if let Err(error) = patience.wait(|| error).await {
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
        let (mut records, mut done, mut halted) = (vec![], false, None);
        while there + records.len() < self.sizes.chunk {
            let record = match self.next_record(intake).await {
                Ok(Some(record)) => record,
                Ok(None) => {
                    done = true;
                    break;
                }
                Err(Halt::Changed(error)) => return Err(Halt::Changed(error)),
                // What came before it is worked on first. Otherwise a source that has a passing
                // error now and then could never fill a chunk.
                Err(halt) => {
                    halted = Some(halt);
                    break;
                }
            };
            // Also one in the middle of a chunk, where an item may have to be set aside.
            let again = match S::EXACT && self.maybe.is_empty() {
                true => Ok(false),
                false => self.kept(&record.1).map(|place| self.is_in_doubt(&place)),
            };
            let again = match again {
                Ok(again) => again,
                Err(error) => {
                    halted = Some(Halt::End(error));
                    break;
                }
            };
            if there + records.len() == 0 {
                chunk.again = again;
            } else if chunk.again != again {
                intake.early = Some(record);
                break;
            }
            records.push(record);
        }

        // All of these end before the chunk is written or sent. One that is begun for the next
        // chunk would stand still meanwhile, and could hold what the writer waits for.
        let process = intake.process;
        let turned = stream::iter(records).map(async |(item, position)| {
            let outcome = match item {
                Ok(item) => process.turn(item).await.map_err(|e| ("work", e)),
                Err(e) => Err(("read", e)),
            };
            (outcome, position)
        });
        let mut turned = pin!(turned.buffered(self.sizes.at_once));
        while let Some((outcome, position)) = turned.next().await {
            match outcome {
                Ok(Some(item)) => {
                    chunk.items.push(item);
                    chunk.of.push(chunk.places.len());
                }
                Ok(None) if chunk.again => {
                    let why = "it may have been sent, and is left out now";
                    chunk.record(in_doubt(self.json(&position)?, why));
                }
                Ok(None) => {}
                Err((kind, e)) => {
                    let place = self.json(&position)?;
                    let what = || format!("the item at {place} failed");
                    if self.held.shared.cause(&e) == Cause::Passing {
                        return Err(Halt::Again(self.stayed(what(), e)));
                    }
                    // One of the engine's own says nothing about the item. It can come from a step
                    // inside of the function, and then the run cannot end without that one (R4).
                    if has::<Error>(&*e) {
                        return Err(Halt::End(self.failed(what(), e)));
                    }
                    // Nor does one that came of the wish to stop, whatever the job made of it (R29).
                    if self.held.shared.may_be_stopping() {
                        return Err(Halt::End(stopped().because(self.failed(what(), e))));
                    }
                    if chunk.again && doubt == Doubt::Record {
                        chunk.record(in_doubt(place, &self.reason(true, &e)));
                    } else {
                        self.set_aside(chunk, kind, place, e)?;
                    }
                }
            }
            chunk.places.push(position);
        }
        if let Some(halt) = halted {
            return Err(halt);
        }
        chunk.done = done;
        Ok(())
    }

    /// Records a bad item, if there may be one more (R21). It comes after all that is in the chunk.
    fn set_aside<O, K>(
        &self,
        chunk: &mut Chunk<O, K>,
        kind: &'static str,
        position: Value,
        error: BoxError,
    ) -> Result<(), Error> {
        let here = chunk.rejects.iter().filter(|(_, r)| r.kind != DOUBT);
        let already = self.counts.rejected + here.count() as u64;
        if already >= self.sizes.max_rejects {
            return Err(self.one_too_many(kind, &position, already, chunk.again, error));
        }
        chunk.record(Reject {
            position,
            kind,
            reason: self.reason(chunk.again, &error),
        });
        Ok(())
    }

    /// What is stored about an item that fails.
    fn reason(&self, again: bool, error: &BoxError) -> String {
        let text = self.held.shared.text(&**error);
        match again {
            true => short(&format!("it may have been sent, and fails now: {text}")),
            false => short(&text),
        }
    }

    fn one_too_many(
        &self,
        kind: &str,
        position: &Value,
        already: u64,
        again: bool,
        error: BoxError,
    ) -> Error {
        let action = match kind {
            "read" => "cannot be read",
            "work" => "failed",
            _ => "cannot be written",
        };
        let sent = if again {
            ", and may have been sent before"
        } else {
            ""
        };
        let limit = match already {
            0 => String::new(),
            _ => format!(", and {already} were set aside before, which is the limit"),
        };
        let what = format!("the item at {position} {action}{sent}{limit}");
        self.failed(what, error)
    }

    /// What is saved with a chunk.
    fn save<O, K: Serialize>(&self, chunk: &Chunk<O, K>) -> Result<Save, Error> {
        let rejects: Vec<_> = chunk.rejects.iter().map(|(_, r)| r.clone()).collect();
        let in_doubt = rejects.iter().filter(|r| r.kind == DOUBT).count() as u64;
        let end = chunk.places.last();
        Ok(Save {
            position: end.map(|end| self.json(end)).transpose()?,
            done: chunk.done,
            counts: Counts {
                read: chunk.places.len() as u64,
                rejected: rejects.len() as u64 - in_doubt,
                in_doubt,
                ..Counts::default()
            },
            rejects,
            ..Save::default()
        })
    }

    /// The items that an earlier start may have sent, from its note.
    fn noted<K: Serialize + DeserializeOwned>(&self) -> Result<BTreeMap<String, Value>, Error> {
        let Some(note) = &self.held.claim.sending else {
            return Ok(BTreeMap::new());
        };
        let maybe = note.get("maybe").and_then(Value::as_array);
        let maybe = maybe.ok_or_else(|| {
            let what = format!("unknown note about sent items: {note}");
            self.error(ErrorKind::Tables, what)
        })?;
        let mut all = BTreeMap::new();
        for at in maybe {
            // The reader gives the same item with the same text, or it would be sent as a new one.
            let now = serde_json::from_value::<K>(at.clone()).and_then(serde_json::to_value);
            if now.ok().as_ref() != Some(at) {
                let what = format!(
                    "the item at {at} may have been sent, and the positions of this source have another form \
                     now. Go on with the version of the program that sent it, or give the run up with `abandon`"
                );
                return Err(self.error(ErrorKind::Changed, what));
            }
            all.insert(json::key(at), at.clone());
        }
        Ok(all)
    }

    fn is_in_doubt(&self, position: &Value) -> bool {
        !self.maybe.is_empty() && self.maybe.contains_key(&json::key(position))
    }

    /// The save after the last one. The first one also says what the source is.
    fn next(&self, save: Save) -> Save {
        let is_known =
            self.seq > 0 && self.held.claim.source.is_some() || self.seq > self.held.claim.seq;
        Save {
            seq: self.seq + 1,
            source: if is_known { None } else { self.source.clone() },
            ..save
        }
    }

    fn after(&mut self, save: &Save) {
        self.seq = save.seq;
        self.counts += save.counts;
        if save.position.is_some() {
            self.position.clone_from(&save.position);
        }
    }

    async fn write<S, P, W>(&mut self, source: &S, process: &P, write: &W) -> Result<(), Error>
    where
        S: Source,
        P: Process<S::Item>,
        W: AsyncFn(&mut Tx, &[P::Out]) -> Result<()>,
    {
        let mut intake = Intake::new(source, process);
        loop {
            self.may_go_on()?;
            let (chunk, failed) = self.collect(&mut intake, Doubt::Record).await;
            // The last one is written next. The others come after it.
            let mut chunks = vec![chunk];
            while let Some(chunk) = chunks.pop() {
                if self.write_chunk(chunk, &mut chunks, write).await? {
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
        write: &impl AsyncFn(&mut Tx, &[O]) -> Result<()>,
    ) -> Result<bool, Error> {
        if let Some(error) = chunk.failed.take() {
            return Err(error);
        }
        let held = self.held;
        let mut patience = held.shared.patience();
        // Whether the database has refused the only item before.
        let mut refused = false;
        loop {
            // Since these were set aside, others before them were as well.
            let more = self.sizes.max_rejects.saturating_sub(self.counts.rejected);
            if let Some((at, reject)) = chunk.rejects.get(more as usize) {
                let (at, reason) = (*at, reject.reason.clone().into());
                let already = self.counts.rejected + more;
                let error =
                    self.one_too_many(reject.kind, &reject.position, already, false, reason);
                drop(chunk.split(at));
                later.push(Chunk::failed(error));
            }
            if chunk.places.is_empty() && !chunk.done {
                return Ok(false);
            }
            let mut save = self.next(self.save(&chunk)?);
            save.counts.written = chunk.items.len() as u64;
            let tried = if chunk.items.is_empty() {
                match held.begin().await {
                    Err(tried) => tried,
                    Ok(tx) => held.conclude(tx, Ok(()), &save).await,
                }
            } else {
                let _room = held.room(false, &mut patience).await?;
                match held.begin().await {
                    Err(tried) => tried,
                    Ok(mut tx) => {
                        let write = async |tx: &mut Tx| write(tx, &chunk.items).await;
                        let worked = held.work_in(&mut tx, write).await;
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
                Tried::Data(e) | Tried::Failed(e) => return Err(self.failed(what(), e)),
            };
            if chunk.items.len() > 1 {
                later.push(chunk.split(chunk.of[chunk.items.len() / 2]));
            } else if !refused {
                // Other processes write as well, and what was in the way can be gone in a moment.
                refused = true;
                continue;
            } else {
                self.set_only_item_aside(&mut chunk, later, error)?;
                refused = false;
            }
            patience.reset();
        }
    }

    /// For a chunk whose only item cannot be written. It is recorded together with what comes after it (R21).
    fn set_only_item_aside<O, K: Serialize>(
        &self,
        chunk: &mut Chunk<O, K>,
        later: &mut Vec<Chunk<O, K>>,
        error: BoxError,
    ) -> Result<(), Error> {
        let at = chunk.of[0];
        let rest = chunk.split(at + 1);
        let places = chunk.split(at).places;
        let place = self.json(&places[0])?;
        if let Err(error) = self.set_aside(chunk, "write", place, error) {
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
                    self.send_all(&mut chunk, doubt, send, then).await?;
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
        let answer = if left_out || places.is_empty() {
            for place in &places {
                save.add_doubt(place.clone(), "it may have been sent");
            }
            None
        } else {
            let answer = self.send_chunk(chunk, &places, doubt, send).await?;
            save.counts.written = places.len() as u64;
            Some(answer)
        };
        let rejects = save.rejects.iter().map(|reject| &reject.position);
        for place in places.iter().chain(rejects) {
            if !self.maybe.is_empty() {
                self.maybe.remove(&json::key(place));
            }
        }
        if save.done {
            for place in std::mem::take(&mut self.maybe).into_values() {
                let why = "it may have been sent, and the source does not have it any more";
                save.add_doubt(place, why);
            }
        }
        save.sending = note(&self.maybe, &[]);
        let save = self.next(save);
        let sent = self.commit_sent(chunk, &save, answer.as_ref(), then);
        sent.await?;
        self.after(&save);
        Ok(())
    }

    /// Notes the items, unless they are noted already, and sends them (R22).
    async fn send_chunk<O, K: Serialize, A>(
        &mut self,
        chunk: &mut Chunk<O, K>,
        places: &[Value],
        doubt: Doubt,
        send: &impl AsyncFn(&[O], bool) -> Result<A>,
    ) -> Result<A, Error> {
        let shared = &self.held.shared;
        let mut patience = shared.patience();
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
            let error = match send(&chunk.items, chunk.again).await {
                Ok(answer) => return Ok(answer),
                Err(error) => error,
            };
            let mut can_try = shared.cause(&error) == Cause::Passing;
            if !has::<NotSent>(&*error) {
                // From now on they are in doubt, and not every receiver may get them again (R23).
                chunk.again = true;
                can_try &= doubt == Doubt::Resend;
            } else if !chunk.again {
                self.save_note(&[]).await?;
            }
            let what = format!("cannot send the chunk {}", chunk.name());
            if !can_try {
                return Err(self.failed(what, error));
            }
            patience.wait(|| self.stayed(what, error)).await?;
        }
    }

    /// Saves which items are on their way out, besides those that are in doubt.
    async fn save_note(&mut self, places: &[Value]) -> Result<(), Error> {
        let save = self.next(Save {
            sending: note(&self.maybe, places),
            ..Save::default()
        });
        self.held.save(&save).await?;
        self.after(&save);
        Ok(())
    }

    /// Notes that a chunk was sent, or that it is in doubt for good.
    async fn commit_sent<O, K: Serialize, A>(
        &self,
        chunk: &Chunk<O, K>,
        save: &Save,
        answer: Option<&A>,
        then: &impl AsyncFn(&mut Tx, &[O], Option<&A>) -> Result<()>,
    ) -> Result<(), Error> {
        // What was sent cannot be taken back, so a wish to stop has to wait.
        let mut patience = self.held.shared.stubborn();
        let what = match answer {
            _ if chunk.items.is_empty() => "cannot save how far the step has come".into(),
            Some(_) => format!(
                "the chunk {} was sent, but this cannot be saved",
                chunk.name()
            ),
            None => format!("cannot save that the chunk {} is in doubt", chunk.name()),
        };
        let has_function = self.writes_too && !chunk.items.is_empty();
        loop {
            // The longer this takes, the more likely the items stay in doubt. So it does not wait for those that work for hours.
            let _room = match has_function {
                true => Some(self.held.room(true, &mut patience).await?),
                false => None,
            };
            let tried = match self.held.begin().await {
                Err(tried) => tried,
                Ok(mut tx) => {
                    let worked = if has_function {
                        let then = async |tx: &mut Tx| then(tx, &chunk.items, answer).await;
                        self.held.work_in(&mut tx, then).await
                    } else {
                        Ok(())
                    };
                    self.held.conclude(tx, worked, save).await
                }
            };
            match tried {
                Tried::Saved => return Ok(()),
                Tried::Lost => return Err(lost()),
                Tried::Again(e) => patience.wait(|| self.stayed(&what, e)).await?,
                Tried::Data(e) | Tried::Failed(e) => return Err(self.failed(&what, e)),
            }
        }
    }
}

impl<'a, S: Source, P> Intake<'a, S, P> {
    fn new(source: &'a S, process: &'a P) -> Self {
        Intake {
            source,
            process,
            reader: None,
            early: None,
        }
    }
}

impl<O, K> Default for Chunk<O, K> {
    fn default() -> Self {
        Chunk {
            places: vec![],
            items: vec![],
            of: vec![],
            rejects: vec![],
            done: false,
            again: false,
            failed: None,
        }
    }
}

impl<O, K> Chunk<O, K> {
    fn failed(error: Error) -> Self {
        Chunk {
            failed: Some(error),
            ..Chunk::default()
        }
    }

    /// Records the one that is read next, instead of making it an item.
    fn record(&mut self, reject: Reject) {
        self.rejects.push((self.places.len(), reject));
    }

    /// Puts what was read next behind it.
    fn append(&mut self, next: Self) {
        let before = self.places.len();
        self.places.extend(next.places);
        self.items.extend(next.items);
        self.of.extend(next.of.iter().map(|at| at + before));
        let rejects = next.rejects.into_iter();
        self.rejects
            .extend(rejects.map(|(at, reject)| (at + before, reject)));
        self.done = next.done;
    }

    /// Takes out what was read from this record on.
    fn split(&mut self, from: usize) -> Self {
        let items = self.of.partition_point(|at| *at < from);
        let rejects = self.rejects.partition_point(|(at, _)| *at < from);
        let mut rest = Chunk {
            places: self.places.split_off(from),
            items: self.items.split_off(items),
            of: self.of.split_off(items),
            rejects: self.rejects.split_off(rejects),
            done: std::mem::take(&mut self.done),
            again: self.again,
            failed: None,
        };
        rest.of.iter_mut().for_each(|at| *at -= from);
        rest.rejects.iter_mut().for_each(|(at, _)| *at -= from);
        rest
    }
}

impl<O, K: Serialize> Chunk<O, K> {
    /// Where its items are, for errors.
    fn name(&self) -> String {
        let text = |at: &usize| serde_json::to_string(&self.places[*at]).unwrap_or_default();
        match (self.of.first(), self.of.last()) {
            (Some(first), Some(last)) if first < last => {
                format!("from {} to {}", text(first), text(last))
            }
            (Some(only), _) => format!("at {}", text(only)),
            _ => "without items".into(),
        }
    }
}

/// The kind of an item that may have been sent.
const DOUBT: &str = "doubt";

fn in_doubt(position: Value, reason: &str) -> Reject {
    Reject {
        position,
        kind: DOUBT,
        reason: reason.into(),
    }
}

impl Save {
    fn add_doubt(&mut self, position: Value, reason: &str) {
        self.counts.in_doubt += 1;
        self.rejects.push(in_doubt(position, reason));
    }
}

/// The note about items on their way out.
fn note(old: &BTreeMap<String, Value>, new: &[Value]) -> Option<Value> {
    let maybe: Vec<_> = old.values().chain(new).collect();
    (!maybe.is_empty()).then(|| json!({ "maybe": maybe }))
}
