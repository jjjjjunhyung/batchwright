//! Items on their way from a source, in chunks, to the database or somewhere else.

mod fill;
mod flow;
mod piece;
mod send;
mod send_each;
mod write;

use crate::error::{Error, ErrorKind, Result};
use crate::source::{Ahead, Compute, Source, WithPosition};
use crate::step::Target;
use crate::store::Counts;
use send::nothing;
use send_each::nothing_of_each;
use std::fmt;

/// What happens to an item between reading and writing. Only the functions of [`Reading`] make one, such as
/// [`map`](Reading::map). Nobody else can implement it, so that it can get more functions.
pub trait Process<I>: sealed::Sealed {
    /// What it becomes.
    type Out;
    /// Whether it does anything. If not, [`at_once`](Reading::at_once) is refused.
    const WORKS: bool = true;
    /// Turns one item into another, or leaves it out.
    #[allow(async_fn_in_trait)]
    async fn turn(&self, item: I) -> Result<Option<Self::Out>>;
}

mod sealed {
    pub trait Sealed {}
}

/// Leaves items as they are.
#[derive(Debug)]
pub struct Keep;

impl sealed::Sealed for Keep {}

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

impl<P, F> sealed::Sealed for Map<P, F> {}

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

impl<P, F> sealed::Sealed for FilterMap<P, F> {}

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
#[non_exhaustive]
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
        self.with_source(WithPosition)
    }

    /// Reads on while the items before are worked on or saved, in a task of its own. At most this many records are there that nobody
    /// has asked for yet, for each part of a step.
    ///
    /// Without it the source waits until a chunk is saved, and the database waits until the next one is read. So this is for a
    /// source that takes its time, such as the pages of a table or of a service. If reading and writing take equally long, the step
    /// takes half of the time. For a file there is not much to gain, because it is read much faster than a database writes.
    ///
    /// ```no_run
    /// # use batchwright::{Cx, Result, pages};
    /// # #[derive(Clone)] struct Shop;
    /// # impl Shop { async fn orders(&self, after: Option<i64>) -> Result<Vec<(i64, i64)>> { Ok(vec![]) } }
    /// # async fn job(cx: Cx<()>, shop: Shop) -> Result<()> {
    /// // The function owns what it uses, because the task can outlive the one that has called this.
    /// let page = move |after| { let shop = shop.clone(); async move { shop.orders(after).await } };
    /// let orders = cx.step("copy").read(pages("id", page, |order| order.0));
    /// orders.ahead(1000).write(async |tx, orders| Ok(())).await?;
    /// # Ok(()) }
    /// ```
    ///
    /// Only reading goes ahead, and no function of the step, so nothing else changes: an error of the source comes when it is the turn of
    /// the record, after everything before it is saved. What was read ahead is thrown away if the start ends. A source that can only
    /// go on once its records are saved does not go together with this, such as [`pages`](crate::pages) with a query for what is not done
    /// yet. The step ends with an error then.
    pub fn ahead(self, records: usize) -> Reading<Tx, Ahead<S>, Keep>
    where
        S: Source<Item: 'static, Position: Clone + 'static, Reader: 'static>,
    {
        self.with_source(|source| Ahead::new(source, records))
    }

    /// Turns every item into another one, with a function that only computes, on this many threads at the same time. The items keep their
    /// order.
    ///
    /// This is for work that keeps a core busy: prices, hashes, pictures. All functions of [`map`](Self::map) share one task, so they
    /// compute one after the other. The function here is not `async`, and may take as long as it wants without holding up the rest of
    /// the program. It gets the items in small groups, so it pays from some microseconds for each item on.
    ///
    /// ```no_run
    /// # use batchwright::{Cx, Result, csv};
    /// # #[derive(serde::Deserialize)] struct Order { id: i64 }
    /// # fn price(order: &Order) -> Result<i64> { Ok(1) }
    /// # async fn job(cx: Cx<()>) -> Result<()> {
    /// let orders = cx.step("price").read(csv::<Order>("orders.csv"));
    /// let prices = orders.compute(8, |order| Ok((order.id, price(&order)?)));
    /// prices.write(async |tx, prices| Ok(())).await?;
    /// # Ok(()) }
    /// ```
    ///
    /// Its errors are about the item, as those of [`map`](Self::map): a [`passing`](crate::passing) one is tried again, and any
    /// other one sets the item aside, up to the [limit](Self::max_rejects). It can be called again for the same item, after a crash or
    /// such an error.
    ///
    /// The source reads on meanwhile as with [`ahead`](Self::ahead), some hundred records for each thread, and what is said there about
    /// sources holds here. Every part of a step has threads of its own.
    pub fn compute<O, F>(self, threads: usize, f: F) -> Reading<Tx, Compute<S, F>, Keep>
    where
        S: Source<Item: 'static, Position: Clone + 'static, Reader: 'static>,
        O: Send + 'static,
        F: Fn(S::Item) -> Result<O> + Send + Sync + 'static,
    {
        self.with_source(|source| Compute::new(source, threads, f))
    }
}

impl<Tx: Send + 'static, S, P> Reading<Tx, S, P> {
    /// The same with something around its source.
    fn with_source<N>(self, around: impl FnOnce(S) -> N) -> Reading<Tx, N, P> {
        let Reading {
            target,
            source,
            process,
            sizes,
        } = self;
        Reading {
            target,
            source: around(source),
            process,
            sizes,
        }
    }

    /// The same with one more function for the items.
    fn with_process<N>(self, around: impl FnOnce(P) -> N) -> Reading<Tx, S, N> {
        let Reading {
            target,
            source,
            process,
            sizes,
        } = self;
        Reading {
            target,
            source,
            process: around(process),
            sizes,
        }
    }
}

// All functions for users are here, also those whose work is done in one of the files. The documentation would show what is in
// those before the settings.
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
        self.with_process(|process| Map(process, f))
    }

    /// Turns every item into another one, or leaves it out. For the rest it is like
    /// [`map`](Self::map).
    pub fn filter_map<O, F>(self, f: F) -> Reading<Tx, S, FilterMap<P, F>>
    where
        P: Process<S::Item>,
        F: AsyncFn(P::Out) -> Result<Option<O>>,
    {
        self.with_process(|process| FilterMap(process, f))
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
