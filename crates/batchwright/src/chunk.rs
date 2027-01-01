//! Items on their way from a source, in chunks, to the database or somewhere else.

use crate::error::{BoxError, Error, ErrorKind, NotSent, Result, Said, bad, find_own, has};
use crate::held::{Held, Tried, lost};
use crate::json;
use crate::shared::{Patience, stopped};
use crate::source::{Reader, Record, Source, WithPosition};
use crate::step::{Next, Target};
use crate::store::{Cause, Counts, Done, Reject, Save};
use futures_util::stream::{self, StreamExt};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::cell::Cell;
use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::pin::pin;
use std::time::Duration;
use tokio::time::Instant;
use tracing::warn;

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
    /// How often an item is tried, if that is limited.
    tries: Option<u32>,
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
            tries: None,
        };
        Reading {
            target,
            source,
            process: Keep,
            sizes,
        }
    }

    /// Gives the functions each item together with where it was read, as a pair. This is what the table `batchwright_reject`
    /// has for an item that is set aside: the key of a row from [`pages`](crate::pages), and for a file a
    /// position that knows its line.
    ///
    /// It changes nothing about the run, so a program can begin to use it while one is open.
    ///
    /// ```no_run
    /// # use batchwright::{Cx, Result, csv};
    /// # #[derive(serde::Deserialize)] struct Order { id: i64 }
    /// # async fn job(cx: Cx<()>) -> Result<()> {
    /// let orders = cx.step("load").read(csv::<Order>("orders.csv")).with_position();
    /// orders.write(async |tx, orders| {
    ///     for (order, position) in orders {
    ///         println!("order {} is at {position:?}", order.id);
    ///     }
    ///     Ok(())
    /// }).await?;
    /// # Ok(()) }
    /// ```
    pub fn with_position(self) -> Reading<Tx, WithPosition<S>, Keep>
    where
        S::Position: Clone,
    {
        let Reading {
            target,
            source,
            process,
            sizes,
        } = self;
        Reading {
            target,
            source: WithPosition(source),
            process,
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

    /// How often an item is tried whose function returns a [`passing`](crate::passing) error, before it counts as a bad one
    /// like any other. Unless this is set, such an item is tried until the [`patience`](crate::Job::patience) is over, and then
    /// the step fails, because the item is not to blame.
    ///
    /// This is about [`map`](Self::map), [`filter_map`](Self::filter_map) and [`send_each`](Self::send_each), and there has to be
    /// one of them. Then it is also about a record that cannot be read because of such an error. Reading, turning and sending an
    /// item are each counted by themselves.
    ///
    /// The pauses between the tries begin with 10 milliseconds and get twice as long each time, up to 5 seconds. If a service is
    /// away for longer than all of them, good items are set aside, up to [`max_rejects`](Self::max_rejects). An item that may have
    /// been sent, and must not go out again ([`Doubt::Record`]), has no other try.
    pub fn tries(mut self, times: u32) -> Self {
        self.sizes.tries = Some(times);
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
        let all = async |tx: &mut Tx, items: &[P::Out]| {
            write(tx, items).await?;
            Ok(vec![])
        };
        self.write_with(all).await
    }

    /// Writes the items, chunk by chunk, with a function that says of each item whether it was written. **Exactly once**, as with
    /// [`write`](Self::write), and all that is said there holds here.
    ///
    /// This is for input with many bad items. `write` looks for them itself, and writes the good ones several times on the way.
    /// Here the function finds them, and the whole chunk is saved in one transaction. It returns one result for each item,
    /// in the same order. An item with an error is set aside, up to the [limit](Self::max_rejects), and the function has to undo
    /// what it has written for that one. In PostgreSQL this needs a savepoint for each item, because the database takes
    /// nothing more in a transaction after an error:
    ///
    /// ```no_run
    /// # #[cfg(feature = "postgres")] mod example {
    /// # use batchwright::{Cx, Result, csv, postgres::PgTx};
    /// # use sqlx::Connection;
    /// # #[derive(serde::Deserialize)] struct Order { id: i64 }
    /// # async fn job(cx: Cx<PgTx>) -> Result<()> {
    /// let orders = cx.step("load").read(csv::<Order>("orders.csv")).max_rejects(1000);
    /// orders.write_each(async |tx, orders| {
    ///     let mut results = vec![];
    ///     for order in orders {
    ///         let mut savepoint = tx.begin().await?;
    ///         let insert = sqlx::query("insert into orders values ($1)").bind(order.id);
    ///         let written = insert.execute(&mut *savepoint).await;
    ///         match written {
    ///             Ok(_) => savepoint.commit().await?,
    ///             Err(_) => savepoint.rollback().await?,
    ///         }
    ///         results.push(written.map(drop).map_err(Into::into));
    ///     }
    ///     Ok(results)
    /// }).await?;
    /// # Ok(()) }
    /// # }
    /// ```
    ///
    /// If one of the errors is a passing one, such as a deadlock, the function is called again with all of them. If the job says
    /// that one is [`fatal`](crate::fatal), or the database has failed for a reason that is not in the data, the step ends, and
    /// the items before that one are saved. If the function itself returns an error, it is about all of them, as with `write`.
    ///
    /// In MongoDB there are no savepoints. An error of the database ends the transaction there, so the engine looks for the item
    /// as `write` does. This is for bad items that the function finds itself, before it writes them.
    pub async fn write_each<W>(self, write: W) -> Result<Counts, Error>
    where
        P: Process<S::Item>,
        W: AsyncFn(&mut Tx, &[P::Out]) -> Result<Vec<Result<()>>>,
    {
        let name = self.target.name();
        let each = async |tx: &mut Tx, items: &[P::Out]| {
            let results = write(tx, items).await?;
            if results.len() != items.len() {
                let (got, sent) = (results.len(), items.len());
                let what = format!("{name}: the function returned {got} results for {sent} items");
                return Err(Error::new(ErrorKind::Misuse, what).placed().into());
            }
            let failed = results.into_iter().enumerate();
            let failed = failed.filter_map(|(item, result)| Some((item, result.err()?)));
            Ok(failed.collect())
        };
        self.write_with(each).await
    }

    async fn write_with<W>(self, write: W) -> Result<Counts, Error>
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
    ///
    /// Alone in its chunk, an item can also be set aside, up to the [limit](Self::max_rejects): with an error that is
    /// [`bad`](crate::bad).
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

    /// Sends the items, chunk by chunk, with a function that says of each item what became of it.
    ///
    /// This is for a call that takes many items and has an answer for each, such as one for a batch of messages, or for one
    /// call for each item, many of them at the same time:
    ///
    /// ```no_run
    /// # use batchwright::{Cx, Doubt, Result, csv, not_sent, passing};
    /// # use futures_util::future::join_all;
    /// # #[derive(serde::Deserialize)] struct Mail { to: String }
    /// # async fn post(mail: &Mail) -> Result<u16> { Ok(200) }
    /// # async fn job(cx: Cx<()>) -> Result<()> {
    /// async fn send(mail: &Mail) -> Result<()> {
    ///     match post(mail).await.map_err(passing)? {
    ///         200 => Ok(()),
    ///         503 => Err(passing(not_sent("the service is busy"))),
    ///         status => Err(not_sent(format!("status {status}"))), // this one cannot be sent
    ///     }
    /// }
    /// let mails = cx.step("mails").read(csv::<Mail>("mails.csv")).chunks(20).max_rejects(100);
    /// mails.send_each(Doubt::Record, async |mails, _again| Ok(join_all(mails.iter().map(send)).await)).await?;
    /// # Ok(()) }
    /// ```
    ///
    /// The function returns one result for each item, in the same order:
    ///
    /// | Result | What becomes of the item |
    /// |---|---|
    /// | `Ok(..)` | it was sent |
    /// | an error | it is a bad item, and set aside up to the [limit](Self::max_rejects) |
    /// | a [`passing`](crate::passing) error | it goes out again with the others of which this is true, if it was [`not_sent`](crate::not_sent) or may be sent twice ([`Doubt::Resend`]). Otherwise it is in doubt, and the step ends |
    /// | a [`fatal`](crate::fatal) error | the step ends |
    ///
    /// If the step ends, the items that were sent are noted. In doubt are only those with an error that is not one of
    /// `not_sent`, and what happens to these in the next start is up to `doubt`. If the function itself returns an error, it
    /// is about all of them, as with [`send`](Self::send).
    pub async fn send_each<A, W>(self, doubt: Doubt, send: W) -> Result<Counts, Error>
    where
        P: Process<S::Item>,
        W: AsyncFn(&[P::Out], bool) -> Result<Vec<Result<A>>>,
    {
        self.send_each_and(doubt, send, nothing_of_each::<Tx, P::Out, A>, false)
            .await
    }

    /// The same as [`send_each`](Self::send_each), and writes something about the items to the database.
    ///
    /// `then` works in the transaction that notes them as sent. It gets each of them with what `send` returned for it, or with
    /// `None` if it is in doubt and [`Doubt::Record`] leaves it out. Items that were set aside are not among them. If some items
    /// have to go out again, it is called for the others first.
    pub async fn send_each_then<A, W, T>(
        self,
        doubt: Doubt,
        send: W,
        then: T,
    ) -> Result<Counts, Error>
    where
        P: Process<S::Item>,
        W: AsyncFn(&[P::Out], bool) -> Result<Vec<Result<A>>>,
        T: AsyncFn(&mut Tx, &[(P::Out, Option<A>)]) -> Result<()>,
    {
        self.send_each_and(doubt, send, then, true).await
    }

    async fn send_each_and<A, W, T>(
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
        } = self;
        let name = target.name();
        let mut work = target.begin()?;
        sizes.check(P::WORKS, true, work.is_limited(), name)?;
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
                flow.send_each(&source, &process, doubt, &send, &then)
                    .await?;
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
    /// A setting is followed or refused (R30). `works` is whether the items go through a function, `says` whether there is one
    /// that has a result for each of them, and `is_limited` whether all of this is inside of a part whose step has a limit for all
    /// its parts. The step has begun before this, so that the job cannot hide that it is not done (R4).
    fn check(self, works: bool, says: bool, is_limited: bool, name: String) -> Result<(), Error> {
        let what = match self {
            Sizes { chunk: 0, .. } | Sizes { at_once: 0, .. } => {
                "`chunks(0)` and `at_once(0)` would do nothing"
            }
            Sizes { tries: Some(0), .. } => "`tries(0)` would call no function",
            Sizes { tries: Some(_), .. } if !(works || says) => {
                "`tries` is about the functions of `map`, `filter_map` and `send_each`, and this step has none"
            }
            Sizes { at_once: 2.., .. } if !works => {
                "`at_once` is about `map` and `filter_map`, and this step has none. A chunk is written or sent as a \
                 whole. To do that with several at the same time, split the step into `parts`"
            }
            Sizes {
                max_rejects: 1.., ..
            } if is_limited => {
                "the step around it has a `max_rejects` for all its parts, and that one does not count what a step inside \
                 of a part sets aside. Read the items with `Part::read`, or leave out one of the two limits"
            }
            _ => return Ok(()),
        };
        Err(Error::new(ErrorKind::Misuse, format!("{name}: {what}")).placed())
    }
}

async fn nothing<Tx, O>(_: &mut Tx, _: &[O], _: Option<&()>) -> Result<()> {
    Ok(())
}

async fn nothing_of_each<Tx, O, A>(_: &mut Tx, _: &[(O, Option<A>)]) -> Result<()> {
    Ok(())
}

/// The items of a chunk that a function could not write, by their number.
type Unwritten = Vec<(usize, BoxError)>;

/// Why a chunk is not saved although its function has returned.
#[derive(Debug)]
enum Cut {
    /// The step ends with this, and nothing is written any more.
    Now(Error),
    /// The same once everything before this record is written.
    At(usize, Error),
    /// The same with the error of a record that was set aside before. With this limit it is one too many.
    TooMany(usize, Limit),
}

impl fmt::Display for Cut {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the step ends here")
    }
}

// It does not say what caused it, or that would be looked at.
impl std::error::Error for Cut {}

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
    /// The same for items behind the position with which everything was done already.
    settled: BTreeMap<String, Value>,
    /// Whether a function of the job writes something about the items that were sent.
    writes_too: bool,
}

/// Why reading ends before the source does.
enum Halt {
    /// Because of a passing error. Reading can begin again after what was read. If it is about an item, this is how often that was
    /// tried.
    Again(Error, Option<u32>),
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
    /// What is recorded instead of being an item.
    rejects: Vec<Bad>,
    /// Whether the source has no more.
    done: bool,
    /// Whether the items may have been sent before.
    again: bool,
    /// Its first record is one too many, and this is the error about it. It has nothing else.
    failed: Option<Error>,
    /// What became of the records behind these in a try before, in which one had a passing error.
    ahead: VecDeque<(K, Turned<O>)>,
}

/// A record that is recorded instead of being an item.
struct Bad {
    /// Which of the records of its chunk it is.
    at: usize,
    reject: Reject,
    /// What went wrong, as the job has said it. An item in doubt has none.
    error: Option<BoxError>,
}

/// How far a function has come with an item.
enum Turned<O> {
    /// It has returned.
    Done(Result<Option<O>, (&'static str, BoxError)>),
    /// It has failed with an error that passes, so many times by now. That is the last one, unless it was not tried again.
    Again(Times, Option<(u32, BoxError)>),
    /// Nothing is to be done with it any more, see [`Flow::settled`].
    Settled,
}

/// How often an item has failed with an error that passes. It counts by itself whether it cannot be read or its function fails.
#[derive(Clone, Copy, Default)]
struct Times {
    read: u32,
    work: u32,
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
            settled: BTreeMap::new(),
            writes_too: false,
        }
    }

    fn done(&self) -> Done {
        Done {
            counts: self.counts,
            ..Done::default()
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
            Cause::Passing => Halt::Again(self.stayed(what, error), None),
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
        let mut patience = self.held.patience();
        // If the tries of an item are counted, the time is not (R21).
        let mut tries = self.held.patience().lasting(Duration::MAX);
        let mut chunk = Chunk::default();
        loop {
            let before = chunk.known();
            let (error, times) = match self.fill(&mut chunk, intake, doubt).await {
                Ok(()) => return (chunk, None),
                Err(Halt::Changed(error)) => return (Chunk::default(), Some(error)),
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
                None => Times::default(),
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

    /// How many items may still be set aside after those that are saved, by the limit of the part and by that of the step.
    async fn limit(&self, patience: Patience<'_>) -> Result<Limit, Error> {
        let already = self.counts.rejected;
        let part = Limit {
            more: self.sizes.max_rejects.saturating_sub(already),
            already,
            of: "",
        };
        let Some(most) = self.held.most_rejects else {
            return Ok(part);
        };
        let (shared, at) = (&self.held.shared, &self.held.claim.at);
        let count = || shared.store.rejected(at);
        let what = "count the items set aside";
        let already = shared.insist(patience, what, count).await?;
        let step = Limit {
            more: most.saturating_sub(already),
            already,
            of: " in all parts of the step",
        };
        Ok(if step.more < part.more { step } else { part })
    }

    /// Records a bad item, if there may be one more (R21). It comes after all that is in the chunk.
    async fn set_aside<O, K>(
        &self,
        chunk: &mut Chunk<O, K>,
        kind: &'static str,
        position: Value,
        error: BoxError,
    ) -> Result<(), Error> {
        let here = chunk.rejects.iter().filter(|bad| bad.reject.kind != DOUBT);
        let here = here.count() as u64;
        let limit = self.limit(self.held.shared.asking()).await?;
        if here >= limit.more {
            let limit = limit.after(here);
            return Err(self.one_too_many(kind, &position, limit, chunk.again, error));
        }
        let reason = self.reason(chunk.again, &error);
        let reject = Reject {
            position,
            kind,
            reason,
        };
        chunk.record(reject, Some(error));
        Ok(())
    }

    /// What is stored about an item that fails.
    fn reason(&self, again: bool, error: &BoxError) -> String {
        let shared = &self.held.shared;
        let text = shared.text(&**error);
        match again {
            true => shared.stored(&format!("it may have been sent, and fails now: {text}")),
            false => shared.stored(&text),
        }
    }

    fn one_too_many(
        &self,
        kind: &str,
        position: &Value,
        Limit { already, of, .. }: Limit,
        again: bool,
        error: BoxError,
    ) -> Error {
        let action = match kind {
            "read" => "cannot be read",
            "work" => "failed",
            "send" => "cannot be sent",
            _ => "cannot be written",
        };
        let sent = if again {
            ", and may have been sent before"
        } else {
            ""
        };
        let limit = match already {
            0 => String::new(),
            _ => format!(", and {already} were set aside{of} before, which is the limit"),
        };
        let what = format!("the item at {position} {action}{sent}{limit}");
        self.failed(what, error)
    }

    /// What is saved with a chunk.
    fn save<O, K: Serialize>(&self, chunk: &Chunk<O, K>) -> Result<Save, Error> {
        let rejects = chunk.rejects.iter().map(|bad| bad.reject.clone());
        let rejects: Vec<_> = rejects.collect();
        let in_doubt = rejects.iter().filter(|r| r.kind == DOUBT).count() as u64;
        let mut read = chunk.places.len() as u64;
        if !self.settled.is_empty() {
            // Those that were settled are counted already.
            for place in &chunk.places {
                read -= u64::from(self.is_settled(&self.json(place)?));
            }
        }
        let end = chunk.places.last();
        Ok(Save {
            position: end.map(|end| self.json(end)).transpose()?,
            done: chunk.done,
            counts: Counts {
                read,
                rejected: rejects.len() as u64 - in_doubt,
                in_doubt,
                ..Counts::default()
            },
            rejects,
            ..Save::default()
        })
    }

    /// The items that an earlier start may have sent, from its note, and those behind the position with which it was done.
    #[allow(clippy::type_complexity)]
    fn noted<K: Serialize + DeserializeOwned>(
        &self,
    ) -> Result<(BTreeMap<String, Value>, BTreeMap<String, Value>), Error> {
        let Some(note) = &self.held.claim.sending else {
            return Ok(<_>::default());
        };
        let maybe = note.get("maybe").and_then(Value::as_array);
        let maybe = maybe.ok_or_else(|| {
            let what = format!("unknown note about sent items: {note}");
            self.error(ErrorKind::Tables, what)
        })?;
        let settled = note.get("settled").and_then(Value::as_array);
        let settled = settled.map_or(&[][..], Vec::as_slice);
        Ok((self.places::<K>(maybe)?, self.places::<K>(settled)?))
    }

    fn places<K: Serialize + DeserializeOwned>(
        &self,
        noted: &[Value],
    ) -> Result<BTreeMap<String, Value>, Error> {
        let mut all = BTreeMap::new();
        for at in noted {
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

    fn is_settled(&self, position: &Value) -> bool {
        !self.settled.is_empty() && self.settled.contains_key(&json::key(position))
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
        for Reject {
            position,
            kind,
            reason,
        } in &save.rejects
        {
            warn!(%position, kind, reason, "an item is set aside");
        }
        if save.position.is_some() {
            self.position.clone_from(&save.position);
        }
    }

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

    /// Records the items in doubt that the source does not have any more (R25).
    fn leave_the_rest(&mut self, save: &mut Save) {
        for place in std::mem::take(&mut self.maybe).into_values() {
            let why = "it may have been sent, and the source does not have it any more";
            save.add_doubt(place, why);
        }
        self.settled.clear();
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

    /// Saves which items are on their way out, besides those that are in doubt.
    async fn save_note(&mut self, places: &[Value]) -> Result<(), Error> {
        let save = self.next(Save {
            sending: note(&self.maybe, places, &self.settled),
            ..Save::default()
        });
        self.held.save(&save).await?;
        self.after(&save);
        Ok(())
    }

    /// Notes what became of items that went out, together with what the job writes about them.
    async fn commit_sent(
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

    async fn send_each<S, P, A, W, T>(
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
        W: AsyncFn(&[P::Out], bool) -> Result<Vec<Result<A>>>,
        T: AsyncFn(&mut Tx, &[(P::Out, Option<A>)]) -> Result<()>,
    {
        let mut intake = Intake::new(source, process);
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
        let mut patience = self.held.patience();
        // If the tries of an item are counted, the time is not (R21).
        let mut tries = self.held.patience().lasting(Duration::MAX);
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
                patience.goes_on();
            }
            // Without a reason to wait only those are left that go out on their own, because they may have been sent before.
            match round.again {
                Some((error, Some(times))) if self.sizes.tries.is_some() => {
                    tries.after(times).wait(|| error).await?;
                }
                Some((error, Some(times))) => patience.after(times).wait(|| error).await?,
                Some((error, None)) => patience.wait(|| error).await?,
                None => {}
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
        let answers: Vec<_> = match send(&items, again).await {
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
                    true => round.again = Some((self.stayed(what, error), None)),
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
            let times = posting.tries.entry(at).or_default();
            *times += 1;
            if self.sizes.tries.is_none_or(|tries| *times < tries) {
                let most = round.again.as_ref().and_then(|(_, most)| *most);
                let most = most.unwrap_or(0).max(*times);
                let (first, _) = round
                    .again
                    .take()
                    .unwrap_or_else(|| (self.stayed(what(), error), None));
                round.again = Some((first, Some(most)));
                return None;
            }
            error = tried(*times, error);
            again |= !is_back;
        }
        let reject = Reject {
            position: place,
            kind: "send",
            reason: self.reason(again, &error),
        };
        Some(Bad {
            at,
            reject,
            error: Some(error),
        })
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
                    let limit: Limit = match known {
                        Some(limit) => limit,
                        // What was sent has to be noted, also after the wish to stop.
                        None => *known.insert(self.limit(self.held.shared.stubborn()).await?),
                    };
                    if here >= limit.more {
                        *fate = Fate::Open;
                        let limit = limit.after(here);
                        let again = self.is_in_doubt(&reject.position);
                        let error = error.unwrap_or_else(|| reject.reason.into());
                        let error =
                            self.one_too_many(reject.kind, &reject.position, limit, again, error);
                        round.ends(error);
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
                rejected: here,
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
    /// How often an item was tried.
    tries: BTreeMap<usize, u32>,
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
    /// Why some of them have to go out again, and how often one of them was tried. Not how often if this is about all of them.
    again: Option<(Error, Option<u32>)>,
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
            match bad.reject.kind {
                DOUBT => doubts.push(bad.reject),
                _ => {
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
            tries: BTreeMap::new(),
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

/// How many more items may be set aside.
#[derive(Debug, Clone, Copy)]
struct Limit {
    more: u64,
    /// How many there are.
    already: u64,
    /// Where these are, for errors.
    of: &'static str,
}

impl Limit {
    fn after(self, more: u64) -> Self {
        let already = self.already + more;
        Limit { already, ..self }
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
fn tried(times: u32, error: BoxError) -> BoxError {
    match times {
        1 => bad(error),
        _ => bad(Tries(times, error)),
    }
}

/// Whether the job says of an error that it is no use to go on.
fn is_fatal(error: &BoxError) -> bool {
    find_own::<Said>(&**error).is_some_and(|said| said.cause == Cause::Other)
}

/// Whether it says that the item is to blame.
fn is_bad(error: &BoxError) -> bool {
    find_own::<Said>(&**error).is_some_and(|said| said.cause == Cause::Data)
}

/// Whether the function says that nothing went out.
fn is_back(error: &BoxError) -> bool {
    find_own::<NotSent>(&**error).is_some()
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
            ahead: VecDeque::new(),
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

    /// How many records there are with which nothing has to be done again.
    fn known(&self) -> usize {
        let ahead = self.ahead.iter();
        let done = ahead.filter(|(_, turned)| matches!(turned, Turned::Done(_)));
        self.places.len() + done.count()
    }

    /// Records the one that is read next, instead of making it an item.
    fn record(&mut self, reject: Reject, error: Option<BoxError>) {
        let at = self.places.len();
        self.rejects.push(Bad { at, reject, error });
    }

    /// Puts what was read next behind it.
    fn append(&mut self, next: Self) {
        let before = self.places.len();
        self.places.extend(next.places);
        self.items.extend(next.items);
        self.of.extend(next.of.iter().map(|at| at + before));
        let mut rejects = next.rejects;
        rejects.iter_mut().for_each(|bad| bad.at += before);
        self.rejects.append(&mut rejects);
        self.done = next.done;
    }

    /// Takes out what was read from this record on.
    fn split(&mut self, from: usize) -> Self {
        let items = self.of.partition_point(|at| *at < from);
        let rejects = self.rejects.partition_point(|bad| bad.at < from);
        let mut rest = Chunk {
            places: self.places.split_off(from),
            items: self.items.split_off(items),
            of: self.of.split_off(items),
            rejects: self.rejects.split_off(rejects),
            done: std::mem::take(&mut self.done),
            again: self.again,
            failed: None,
            ahead: VecDeque::new(),
        };
        rest.of.iter_mut().for_each(|at| *at -= from);
        rest.rejects.iter_mut().for_each(|bad| bad.at -= from);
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

/// The note about items on their way out, and about those behind the position with which everything was done.
fn note(
    old: &BTreeMap<String, Value>,
    new: &[Value],
    settled: &BTreeMap<String, Value>,
) -> Option<Value> {
    let maybe: Vec<_> = old.values().chain(new).collect();
    if settled.is_empty() {
        return (!maybe.is_empty()).then(|| json!({ "maybe": maybe }));
    }
    let settled: Vec<_> = settled.values().collect();
    Some(json!({ "maybe": maybe, "settled": settled }))
}
