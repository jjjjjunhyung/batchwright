//! Items on their way from a source, in chunks, to the database or somewhere else.

mod fill;
mod flow;
mod out;
mod piece;
mod send;
mod send_each;
#[cfg(test)]
mod tests;
mod tries;
mod write;

use crate::error::{Error, ErrorKind, Result};
use crate::files::out::OutFile;
use crate::shared::Settings;
use crate::source::{Ahead, Compute, Source, WithPosition};
use crate::step::{Target, Work};
use crate::store::Counts;
use send::nothing;
use send_each::{Each, One, nothing_of_each};
use std::fmt;
use std::time::Duration;

/// What happens to an item between reading and writing. Only the functions of [`Reading`] make one, such as
/// [`map`](Reading::map). Nobody else can implement it, so that it can get more functions.
pub trait Process<I>: sealed::Sealed {
    /// What it becomes.
    type Out;
    /// What the functions for single items make of it. The function for the whole chunk comes after them, if there is one.
    #[doc(hidden)]
    type One;
    /// Whether there is a function for single items. If not, [`at_once`](Reading::at_once) is refused.
    #[doc(hidden)]
    const WORKS: bool = true;
    /// Whether there is one for the whole chunk.
    #[doc(hidden)]
    const TOGETHER: bool = false;
    /// Whether one of them has a result for each item. If not, [`tries`](Reading::tries) is refused.
    #[doc(hidden)]
    const SAYS: bool = true;
    /// Turns one item into another, or leaves it out.
    #[doc(hidden)]
    #[allow(async_fn_in_trait)]
    async fn turn(&self, item: I) -> Result<Option<Self::One>>;
    /// What is made of a single item, if there is no function for the whole chunk.
    #[doc(hidden)]
    fn ready(one: Self::One) -> Result<Self::Out, Self::One>;
    /// Turns all items of a chunk into others. One result for each of them, in the same order.
    #[doc(hidden)]
    #[allow(async_fn_in_trait)]
    async fn together(&self, items: Vec<Self::One>) -> Result<Vec<Result<Self::Out>>>;
}

/// That all functions of a [`Reading`] so far are for single items, so that another one can come. Nobody else can implement it.
///
/// ```compile_fail
/// # use batchwright::{Cx, Result, csv};
/// # async fn job(cx: Cx<()>) -> Result<()> {
/// let rows = cx.step("load").read(csv::<(i64, i64)>("rows.csv"));
/// let sums = rows.map_chunk(async |rows| Ok(rows.iter().map(|(a, b)| Ok(a + b)).collect()));
/// let sums = sums.map(async |sum| Ok(sum * 2)); // after `map_chunk` no other function for items can come
/// # sums.write(async |_, _| Ok(())).await?;
/// # Ok(()) }
/// ```
#[diagnostic::on_unimplemented(
    message = "after `map_chunk` no other function for items can come",
    label = "put it before `map_chunk`, or do its work in there",
    note = "what can come are settings, and the functions that write or send"
)]
pub trait Single: sealed::Sealed {}

mod sealed {
    pub trait Sealed {}
}

/// Leaves items as they are.
#[derive(Debug)]
pub struct Keep;

impl sealed::Sealed for Keep {}

impl Single for Keep {}

impl<I> Process<I> for Keep {
    type Out = I;
    type One = I;
    const WORKS: bool = false;
    const SAYS: bool = false;
    async fn turn(&self, item: I) -> Result<Option<I>> {
        Ok(Some(item))
    }
    fn ready(one: I) -> Result<I, I> {
        Ok(one)
    }
    async fn together(&self, items: Vec<I>) -> Result<Vec<Result<I>>> {
        Ok(as_they_are(items))
    }
}

/// For functions of which none is for the whole chunk.
fn as_they_are<O>(items: Vec<O>) -> Vec<Result<O>> {
    items.into_iter().map(Ok).collect()
}

/// Made by [`Reading::map`].
#[derive(Debug)]
pub struct Map<P, F>(P, F);

impl<P, F> sealed::Sealed for Map<P, F> {}

impl<P, F> Single for Map<P, F> {}

impl<I, P, O, F> Process<I> for Map<P, F>
where
    P: Process<I, One = <P as Process<I>>::Out> + Single,
    F: AsyncFn(P::Out) -> Result<O>,
{
    type Out = O;
    type One = O;
    async fn turn(&self, item: I) -> Result<Option<O>> {
        match self.0.turn(item).await? {
            Some(item) => self.1(item).await.map(Some),
            None => Ok(None),
        }
    }
    fn ready(one: O) -> Result<O, O> {
        Ok(one)
    }
    async fn together(&self, items: Vec<O>) -> Result<Vec<Result<O>>> {
        Ok(as_they_are(items))
    }
}

/// Made by [`Reading::filter_map`].
#[derive(Debug)]
pub struct FilterMap<P, F>(P, F);

impl<P, F> sealed::Sealed for FilterMap<P, F> {}

impl<P, F> Single for FilterMap<P, F> {}

impl<I, P, O, F> Process<I> for FilterMap<P, F>
where
    P: Process<I, One = <P as Process<I>>::Out> + Single,
    F: AsyncFn(P::Out) -> Result<Option<O>>,
{
    type Out = O;
    type One = O;
    async fn turn(&self, item: I) -> Result<Option<O>> {
        match self.0.turn(item).await? {
            Some(item) => self.1(item).await,
            None => Ok(None),
        }
    }
    fn ready(one: O) -> Result<O, O> {
        Ok(one)
    }
    async fn together(&self, items: Vec<O>) -> Result<Vec<Result<O>>> {
        Ok(as_they_are(items))
    }
}

/// Made by [`Reading::map_chunk`].
#[derive(Debug)]
pub struct MapChunk<P, F>(P, F);

impl<P, F> sealed::Sealed for MapChunk<P, F> {}

impl<I, P, O, F> Process<I> for MapChunk<P, F>
where
    P: Process<I, One = <P as Process<I>>::Out> + Single,
    F: AsyncFn(Vec<P::Out>) -> Result<Vec<Result<O>>>,
{
    type Out = O;
    type One = P::Out;
    const WORKS: bool = P::WORKS;
    const TOGETHER: bool = true;
    async fn turn(&self, item: I) -> Result<Option<P::Out>> {
        self.0.turn(item).await
    }
    fn ready(one: P::Out) -> Result<O, P::Out> {
        Err(one)
    }
    async fn together(&self, items: Vec<P::Out>) -> Result<Vec<Result<O>>> {
        self.1(items).await
    }
}

/// What to do with items that may have been sent or not, because the process that sent them
/// died before it could note the outcome.
///
/// [The guide](crate::guide::sending) says when to take which of the two.
#[doc(alias = "delivery_guarantee")]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Doubt {
    /// Send them again, so that each item goes out at least once. Right for a receiver that recognizes what it already has. Give it a key for
    /// each item, and not one for the whole call: the same items can go out again in other chunks.
    #[doc(alias("at_least_once", "idempotent"))]
    Resend,
    /// Leave them out, so that each item goes out at most once, and record them in the table `batchwright_reject`, so that somebody can
    /// look into it.
    #[doc(alias = "at_most_once")]
    Record,
}

/// Items on their way. Made by [`Step::read`](crate::Step::read) and
/// [`Part::read`](crate::Part::read).
///
/// [The guide](crate::guide::settings) goes from what you see or want to the setting.
#[must_use = "nothing is read until `write` or `send` is called and awaited"]
pub struct Reading<Tx: Send + 'static, S: Source, P> {
    target: Target<Tx>,
    source: S,
    process: P,
    sizes: Sizes,
    /// Makes the text of an item that is stored if that is set aside.
    keep: Option<fn(&S::Item) -> String>,
}

#[derive(Debug, Clone, Copy)]
struct Sizes {
    /// How many items a chunk has at most, if that is set.
    chunk: Option<usize>,
    /// After which time it also ends.
    or_after: Option<Duration>,
    at_once: usize,
    /// How many records the part has at least.
    at_least: u64,
    /// How many items may be set aside, if that is set.
    max_rejects: Option<u64>,
    share: Option<Share>,
    /// How many items may stay without an answer, if that is set.
    max_in_doubt: Option<u64>,
    /// How often an item is tried, if that is limited.
    tries: Option<u32>,
    /// Whether something has come between the items and the setting that keeps their texts.
    lost_texts: bool,
}

/// What a step does with its items, for the settings that are only for some of it.
#[derive(Debug, Clone, Copy)]
struct Uses {
    /// Whether a function gets each item by itself.
    one: bool,
    /// Whether a function has a result for each item.
    each: bool,
    /// What becomes of items in doubt, if it sends them.
    sends: Option<Doubt>,
}

/// How large a part of the records may be set aside, and from which record on that is asked.
#[derive(Debug, Clone, Copy)]
struct Share {
    most: f64,
    from: u64,
}

impl<Tx: Send + 'static, S: Source, P> fmt::Debug for Reading<Tx, S, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Reading")
            .field("sizes", &self.sizes)
            .finish_non_exhaustive()
    }
}

impl<Tx: Send + 'static, S: Source> Reading<Tx, S, Keep> {
    pub(crate) fn new(target: Target<Tx>, source: S) -> Self {
        let sizes = Sizes {
            chunk: None,
            or_after: None,
            at_once: 1,
            at_least: 0,
            max_rejects: None,
            share: None,
            max_in_doubt: None,
            tries: None,
            lost_texts: false,
        };
        Reading {
            target,
            source,
            process: Keep,
            sizes,
            keep: None,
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
    #[doc(alias("ItemCountAware", "line_number"))]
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
    #[doc(alias("prefetch", "read_ahead"))]
    pub fn ahead(self, records: usize) -> Reading<Tx, Ahead<S>, Keep>
    where
        S: Source<Item: 'static, Position: Clone + 'static, Reader: 'static>,
    {
        let Reading {
            target,
            source,
            process,
            sizes,
            keep,
        } = self;
        Reading {
            target,
            source: Ahead::new(source, records),
            process,
            sizes,
            keep,
        }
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
    #[doc(alias("parallel", "rayon", "threads"))]
    pub fn compute<O, F>(self, threads: usize, f: F) -> Reading<Tx, Compute<S, F>, Keep>
    where
        S: Source<Item: 'static, Position: Clone + 'static, Reader: 'static>,
        O: Send + 'static,
        F: Fn(S::Item) -> Result<O> + Send + Sync + 'static,
    {
        self.with_source(|source| Compute::new(source, threads, f))
    }

    /// The same with something around its source, which gives other items.
    fn with_source<N: Source>(self, around: impl FnOnce(S) -> N) -> Reading<Tx, N, Keep> {
        let Reading {
            target,
            source,
            process,
            mut sizes,
            keep,
        } = self;
        // The function for the texts does not know these items.
        sizes.lost_texts |= keep.is_some();
        Reading {
            target,
            source: around(source),
            process,
            sizes,
            keep: None,
        }
    }
}

impl<Tx: Send + 'static, S: Source, P> Reading<Tx, S, P> {
    /// The same with one more function for the items.
    fn with_process<N>(self, around: impl FnOnce(P) -> N) -> Reading<Tx, S, N> {
        let Reading {
            target,
            source,
            process,
            sizes,
            keep,
        } = self;
        Reading {
            target,
            source,
            process: around(process),
            sizes,
            keep,
        }
    }
}

// All functions for users are here, also those whose work is done in one of the files. The documentation would show what is in
// those before the settings.
impl<Tx: Send + 'static, S: Source, P> Reading<Tx, S, P> {
    /// How many items are read for one transaction, or for one call of the sending function.
    /// 1000 unless set, and with [`send_one`](Self::send_one) as many as go out at the same time.
    #[doc(alias("batch_size", "checkpoint", "chunk_size", "commit_interval"))]
    pub fn chunks(mut self, items: usize) -> Self {
        self.sizes.chunk = Some(items);
        self
    }

    /// A chunk also ends this long after its first record was read, with what is ready then.
    ///
    /// Otherwise it only ends once it has all of its [`chunks`](Self::chunks) items. If the source or a function is slow,
    /// nothing is saved for a long time, and after a crash all of it is done once more. So set both, the number for the fast
    /// times and this for the slow ones:
    ///
    /// ```no_run
    /// # use batchwright::{Cx, Result, csv};
    /// # use std::time::Duration;
    /// # #[derive(serde::Deserialize)] struct Order { id: i64 }
    /// # async fn price(order: Order) -> Result<i64> { Ok(1) }
    /// # async fn job(cx: Cx<()>) -> Result<()> {
    /// let orders = cx.step("price").read(csv::<Order>("orders.csv"));
    /// let orders = orders.chunks(1000).or_after(Duration::from_secs(10)).at_once(20);
    /// # orders.map(price).write(async |_, _| Ok(())).await?;
    /// # Ok(()) }
    /// ```
    ///
    /// When the time is over, no other record is read for the chunk, and no function begins with one of its items. Those under
    /// way come to their end. The chunk is what is ready then, from its first item on without a gap. That one is waited for,
    /// with all its tries, so a chunk has one item at least. What is ready behind the gap is kept for the next chunk, and is
    /// not worked on again. If all that is missing waits for a try that comes later than this, the chunk ends at once.
    ///
    /// A source that waits for its next record holds the chunk up, unless it is read `ahead`. The time is about the chunk
    /// before it goes out: the answer to something that was sent is always waited for.
    #[doc(alias("CompletionPolicy", "flush_interval", "linger", "max_wait"))]
    pub fn or_after(mut self, time: Duration) -> Self {
        self.sizes.or_after = Some(time);
        self
    }

    /// How many items of a chunk go through [`map`](Self::map) and [`filter_map`](Self::filter_map) at the same time, and how
    /// many calls of [`send_one`](Self::send_one) are under way, in this process and part. 1 unless set. Whichever is done
    /// first makes room for the next one, and they are still written in the order they were read.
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
    /// The other functions get whole chunks, one after the other. To have several of them on
    /// their way at the same time, split the step into [`parts`](crate::Step::parts).
    #[doc(alias("AsyncItemProcessor", "buffered", "concurrency", "throttle_limit"))]
    pub fn at_once(mut self, items: usize) -> Self {
        self.sizes.at_once = items;
        self
    }

    /// How many records the source has to have at least. With fewer of them the step ends with an error before anything is saved.
    ///
    /// An empty file is mostly a mistake of whoever has written it. Without this the step is done then, and the run never reads
    /// the right one:
    ///
    /// ```no_run
    /// # use batchwright::{Cx, Result, csv};
    /// # #[derive(serde::Deserialize)] struct Order { id: i64 }
    /// # async fn job(cx: Cx<()>) -> Result<()> {
    /// let orders = cx.step("load").read(csv::<Order>("orders.csv")).at_least(1);
    /// # orders.write(async |_, _| Ok(())).await?;
    /// # Ok(()) }
    /// ```
    ///
    /// Nothing is bound to the source after this error, so the next start can read another one under the same name, such as the
    /// whole file.
    ///
    /// Nothing is done with any item before so many records are there. If the first chunk does not have them all, they are read
    /// once more than the others, just to count them. Records that cannot be read count as well. This is asked for each part,
    /// as long as nothing was saved for it. A step whose split returns no parts reads nothing, and is not asked.
    #[doc(alias("min_records", "non_empty"))]
    pub fn at_least(mut self, records: u64) -> Self {
        self.sizes.at_least = records;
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
    ///
    /// For a limit that grows with the input there is [`max_reject_share`](Self::max_reject_share), and for one that holds for
    /// all parts of a step together [`Parts::max_rejects`](crate::Parts::max_rejects).
    #[doc(alias("dead_letter", "fault_tolerant", "skip", "skip_limit"))]
    pub fn max_rejects(mut self, items: u64) -> Self {
        self.sizes.max_rejects = Some(items);
        self
    }

    /// Which share of the records of a part may be set aside before the step fails, from 0.0 to 1.0. What is bad says
    /// [`max_rejects`](Self::max_rejects).
    ///
    /// The second number is the record from which on this is asked. Among the first ten records a single bad one would be a
    /// tenth, which says nothing about the input:
    ///
    /// ```no_run
    /// # use batchwright::{Cx, Result, csv};
    /// # #[derive(serde::Deserialize)] struct Order { id: i64 }
    /// # async fn job(cx: Cx<()>) -> Result<()> {
    /// // One in a hundred may be bad. Nobody asks for this before the record number 1000.
    /// let orders = cx.step("load").read(csv::<Order>("orders.csv")).max_reject_share(0.01, 1000);
    /// # orders.write(async |_, _| Ok(())).await?;
    /// # Ok(()) }
    /// ```
    ///
    /// It is asked at that record itself, at every bad one behind it, and at the end of the part, however many records that
    /// has. All records of the part up to there count, over all starts. If too many of them would be set aside, the step ends
    /// in front of this record. What was read before it is saved, so every later start ends at the same one.
    ///
    /// Without `max_rejects` there is no other limit then. If both are set, both hold.
    #[doc(alias("SkipPolicy", "error_rate"))]
    pub fn max_reject_share(mut self, share: f64, from: u64) -> Self {
        self.sizes.share = Some(Share { most: share, from });
        self
    }

    /// Stores the text of an item that is set aside, so that somebody can look at it or repair it. Otherwise the table
    /// `batchwright_reject` only has its position and the reason.
    ///
    /// ```no_run
    /// # use batchwright::{Cx, Result, as_json, csv};
    /// # #[derive(serde::Serialize, serde::Deserialize)] struct Order { id: i64 }
    /// # async fn job(cx: Cx<()>) -> Result<()> {
    /// let orders = cx.step("load").read(csv::<Order>("orders.csv"));
    /// let orders = orders.keep_rejected(as_json).max_rejects(100);
    /// # orders.write(async |_, _| Ok(())).await?;
    /// # Ok(()) }
    /// ```
    ///
    /// The function gets the item as the source has given it, before any other function of the step.
    /// [`as_json`](crate::as_json) makes JSON of all of it. One of your own can leave out what nobody may see there, such as
    /// `|order| format!("order {}", order.id)`. It is called for every item, also for the good ones, because the next function
    /// takes the item away.
    ///
    /// Of a record that cannot be read the text of the record is stored, if the source gives that ([`raw`](crate::raw)). An
    /// item that stays in doubt has its text if the start that records it has read it. A text has at most 4,000 characters.
    ///
    /// This comes behind [`with_position`](Self::with_position), which makes another item of it, and is refused in front of that.
    #[doc(alias("SkipListener", "dead_letter", "quarantine"))]
    pub fn keep_rejected(mut self, text: fn(&S::Item) -> String) -> Self {
        self.keep = Some(text);
        self
    }

    /// How often an item is tried whose function returns a [`passing`](crate::passing) error, before it counts as a bad one
    /// like any other. The first try counts as well, so with `tries(1)` there is no second one. Unless this is set, such an item is tried
    /// until the [`patience`](crate::Job::patience) is over, and then the step fails, because the item is not to blame.
    ///
    /// ```no_run
    /// # use batchwright::{Cx, Result, csv, passing};
    /// # #[derive(serde::Deserialize)] struct Order { id: i64 }
    /// # async fn price(order: &Order) -> Result<i64> { Ok(1) }
    /// # async fn job(cx: Cx<()>) -> Result<()> {
    /// let orders = cx.step("price").read(csv::<Order>("orders.csv"));
    /// // An item that finds the service busy is tried five times in 17 seconds, and then set aside.
    /// let prices = orders.at_once(20).tries(5).max_rejects(100);
    /// let prices = prices.map(async |order| price(&order).await.map_err(passing));
    /// # prices.write(async |_, _| Ok(())).await?;
    /// # Ok(()) }
    /// ```
    ///
    /// This is about functions that have a result for each item: those of [`map`](Self::map), [`filter_map`](Self::filter_map),
    /// [`map_chunk`](Self::map_chunk), [`send_one`](Self::send_one) and [`send_each`](Self::send_each). There has to be one of
    /// them. Then it is also about a record that cannot be read because of such an error. Reading, turning and sending an item
    /// are each counted by themselves.
    ///
    /// The pauses between the tries are 0.2, 0.8, 3.2 and 12.8 seconds, and then 30 seconds, unless
    /// [`pauses`](crate::Job::pauses) says something else. If a service is away for longer than all of them, good items are set
    /// aside, up to [`max_rejects`](Self::max_rejects). All of them have to fit into the
    /// [`stall_limit`](crate::Job::stall_limit), or the step is refused.
    ///
    /// An error of which the database says that it passes, such as a lost connection, says nothing about the item and is none of its
    /// tries. An item that may have been sent, and must not go out again ([`Doubt::Record`]), has no other try.
    #[doc(alias("max_attempts", "max_retries", "retry", "retry_limit"))]
    pub fn tries(mut self, times: u32) -> Self {
        self.sizes.tries = Some(times);
        self
    }

    /// For items that are sent with [`Doubt::Record`]: how many of a part may stay without an answer before the step ends. 0 unless
    /// set.
    ///
    /// Such an item may have arrived or not, and does not go out again. It is recorded at once in the table
    /// `batchwright_reject`, with the error as its reason, so that somebody can look into it. Then the step ends, unless this
    /// allows one more. The next start goes on behind it.
    ///
    /// ```no_run
    /// # use batchwright::{Cx, Doubt, Result, csv, passing};
    /// # #[derive(serde::Deserialize)] struct Mail { to: String }
    /// # async fn post(mail: &Mail) -> Result<()> { Ok(()) }
    /// # async fn job(cx: Cx<()>) -> Result<()> {
    /// let mails = cx.step("mails").read(csv::<Mail>("mails.csv")).at_once(20).max_in_doubt(50);
    /// let sent = mails.send_one(Doubt::Record, async |mail, _| post(mail).await.map_err(passing)).await?;
    /// if sent.in_doubt > 0 {
    ///     println!("{} mails may have arrived or not", sent.in_doubt);
    /// }
    /// # Ok(()) }
    /// ```
    ///
    /// All items of the part that are in doubt count, over all starts, also those that a crash has left. But a crash never ends
    /// the step because of them: this is only asked when an answer is missing. Refused with [`Doubt::Resend`], and in a step
    /// that sends nothing.
    #[doc(alias = "at_most_once")]
    pub fn max_in_doubt(mut self, items: u64) -> Self {
        self.sizes.max_in_doubt = Some(items);
        self
    }

    /// Turns every item into another one.
    ///
    /// The function is called when everything before the chunk is saved, as soon as the item is read and one of the
    /// [`at_once`](Self::at_once) is free. It can be called again for the same item, after a crash or a
    /// [`passing`](crate::passing) error.
    ///
    /// After such an error the others of the chunk are called all the same. Then, after a [pause](crate::Job::pauses), only those that
    /// have failed are called again. If as many calls in a row fail as may work at the same time, the service is away, and no other
    /// item is begun before that pause.
    #[doc(alias("ItemProcessor", "processor", "transform"))]
    pub fn map<O, F>(self, f: F) -> Reading<Tx, S, Map<P, F>>
    where
        P: Process<S::Item> + Single,
        F: AsyncFn(P::Out) -> Result<O>,
    {
        self.with_process(|process| Map(process, f))
    }

    /// Turns every item into another one, or leaves it out. For the rest it is like
    /// [`map`](Self::map).
    #[doc(alias("ItemProcessor", "filter"))]
    pub fn filter_map<O, F>(self, f: F) -> Reading<Tx, S, FilterMap<P, F>>
    where
        P: Process<S::Item> + Single,
        F: AsyncFn(P::Out) -> Result<Option<O>>,
    {
        self.with_process(|process| FilterMap(process, f))
    }

    /// Works on all items of a chunk with one call, and turns each of them into another one. This is for a service or a query
    /// that takes many at once.
    ///
    /// ```no_run
    /// # use batchwright::{Cx, Result, csv, passing};
    /// # #[derive(serde::Deserialize)] struct Order { id: i64 }
    /// # async fn prices(orders: &[Order]) -> Result<Vec<Option<i64>>> { Ok(vec![]) }
    /// # async fn job(cx: Cx<()>) -> Result<()> {
    /// let orders = cx.step("price").read(csv::<Order>("orders.csv")).chunks(100).max_rejects(50);
    /// let prices = orders.map_chunk(async |orders| {
    ///     let prices = prices(&orders).await.map_err(passing)?;
    ///     Ok(prices.into_iter().map(|price| Ok(price.ok_or("it has no price")?)).collect())
    /// });
    /// # prices.write(async |_, _| Ok(())).await?;
    /// # Ok(()) }
    /// ```
    ///
    /// The function returns one result for each item, in the same order. An error there is about this item, as one of
    /// [`map`](Self::map): it is set aside, and after a [`passing`](crate::passing) error it is tried again, together with the
    /// others of which this is true. If the function itself returns an error, no item is to blame. After a passing one it is
    /// called again, for as long as the [`patience`](crate::Job::patience) says, and any other one ends the step.
    ///
    /// Items that were set aside or left out before are not among those that it gets, and the last chunk has fewer of them. It
    /// has taken the items, so for another try they are read again, and the functions in front of it are called again for them.
    ///
    /// It comes behind [`map`](Self::map) and [`filter_map`](Self::filter_map), and no other function for items comes behind
    /// it. There is one call at a time, so [`at_once`](Self::at_once) is only about the functions in front of it.
    #[doc(alias("enrich", "lookup", "map_batch"))]
    pub fn map_chunk<O, F>(self, f: F) -> Reading<Tx, S, MapChunk<P, F>>
    where
        P: Process<S::Item> + Single,
        F: AsyncFn(Vec<P::Out>) -> Result<Vec<Result<O>>>,
    {
        self.with_process(|process| MapChunk(process, f))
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
    /// Each of these calls finds its transaction as new. What a call has done that was refused is taken back, in all databases but MongoDB
    /// with a savepoint: its rows, and in PostgreSQL also its temporary tables, its settings with `set local` and its locks. What a call has
    /// written is saved before the next one. So a function needs to know nothing of the calls before, also if it chooses the isolation
    /// level of its transaction.
    ///
    /// An item can need the ones before it, but none that comes later, such as the row its foreign
    /// key refers to. A chunk can end between the two, and then the item is a bad one.
    ///
    /// Returns the counts of all starts and processes that worked on the step.
    ///
    /// One statement for all items is many times faster than one for each of them.
    /// [The guide](crate::guide::table_to_table#writing-with-one-statement) shows it for each database.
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
    #[doc(alias("ItemWriter", "exactly_once", "sink", "writer"))]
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
    /// what it has written for that one.
    ///
    /// The fastest way is one statement for all rows, if its answer says which of them were written:
    ///
    /// ```no_run
    /// # #[cfg(feature = "postgres")] mod example {
    /// # use batchwright::{Cx, Result, csv, postgres::PgTx};
    /// # use std::collections::HashSet;
    /// # #[derive(serde::Deserialize)] struct Order { id: i64 }
    /// # async fn job(cx: Cx<PgTx>) -> Result<()> {
    /// let orders = cx.step("load").read(csv::<Order>("orders.csv")).max_rejects(1000);
    /// orders.write_each(async |tx, orders| {
    ///     let ids: Vec<_> = orders.iter().map(|order| order.id).collect();
    ///     let insert = "insert into orders select * from unnest($1::bigint[]) on conflict do nothing returning id";
    ///     let new: Vec<i64> = sqlx::query_scalar(insert).bind(&ids).fetch_all(&mut **tx).await?;
    ///     // A key that comes twice in the chunk is there once in the answer, and the second one is the bad one.
    ///     let mut new: HashSet<_> = new.into_iter().collect();
    ///     let results = ids.iter().map(|id| match new.remove(id) {
    ///         true => Ok(()),
    ///         false => Err(format!("there is an order {id} already").into()),
    ///     });
    ///     Ok(results.collect())
    /// }).await?;
    /// # Ok(()) }
    /// # }
    /// ```
    ///
    /// If it is the database that refuses a row, for example because of a `check` or a foreign key, each row needs a statement of its own.
    /// In PostgreSQL it also needs a savepoint then, because the database takes nothing more in a transaction after an error.
    /// `postgres::each` sees to that, with a few of them for the whole chunk:
    ///
    /// ```no_run
    /// # #[cfg(feature = "postgres")] mod example {
    /// # use batchwright::{Cx, Result, csv, postgres::{self, PgTx}};
    /// # #[derive(serde::Deserialize)] struct Order { id: i64, customer: i64 }
    /// # async fn job(cx: Cx<PgTx>) -> Result<()> {
    /// let orders = cx.step("load").read(csv::<Order>("orders.csv")).max_rejects(1000);
    /// orders.write_each(async |tx, orders| {
    ///     postgres::each(tx, orders, async |tx, order| {
    ///         let insert = sqlx::query("insert into orders values ($1, $2)").bind(order.id).bind(order.customer);
    ///         insert.execute(&mut **tx).await?;
    ///         Ok(())
    ///     }).await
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

    /// Writes the items into a file, chunk by chunk, and goes on with that after a crash. **Every item is in there once**, and
    /// nobody sees the file under its name before it is whole.
    ///
    /// The items are bytes, such as a `String` or a `Vec<u8>`, and are written as they are. So [`map`](Self::map) makes the bytes of a
    /// record, with [`csv_line`](crate::csv_line), [`json_line`](crate::json_line) or `format!`:
    ///
    /// ```no_run
    /// # use batchwright::{Cx, OutFile, Result, csv, csv_line};
    /// # #[derive(serde::Serialize, serde::Deserialize)] struct Order { id: i64, amount: i64 }
    /// # async fn job(cx: Cx<()>, day: &str) -> Result<()> {
    /// // `day` is the key of the run, so each run has a file of its own.
    /// let file = OutFile::new(format!("out/orders-{day}.csv")).header("id,amount\n");
    /// let orders = cx.step("export").read(csv::<Order>("orders.csv")).chunks(10_000);
    /// orders.map(async |order| csv_line(&order)).write_to(file).await?;
    /// # Ok(()) }
    /// ```
    ///
    /// A record for which there are no such bytes is a bad one like any other, see [`max_rejects`](Self::max_rejects). A footer, a JSON array
    /// and packed files are settings of [`OutFile`](crate::OutFile), and there is also what you have to know about the disk: in a
    /// container it needs a volume.
    ///
    /// Each save waits until the disk has the bytes, which takes some milliseconds. So let more items go into a chunk than for a database.
    /// Two million rows took 11 seconds on a laptop with 1000 in a chunk, and 2.4 with 10,000.
    ///
    /// To write several files at the same time, split the step into parts. The next step can put them together:
    ///
    /// ```no_run
    /// # use batchwright::{Cx, OutFile, Result, csv, csv_line};
    /// # #[derive(serde::Serialize, serde::Deserialize)] struct Order { id: i64, amount: i64 }
    /// # async fn job(cx: Cx<()>) -> Result<()> {
    /// use std::{fs::{self, File}, io::{self, Write}};
    ///
    /// let shops = ["seoul", "busan", "jeju"];
    /// let parts = cx.step("export").parts(async || Ok(shops.map(String::from).to_vec()));
    /// parts.each(3, async |part, shop| {
    ///     let orders = part.read(csv::<Order>(format!("in/{shop}.csv"))).chunks(10_000);
    ///     let file = OutFile::new(format!("out/orders-{shop}.csv"));
    ///     orders.map(async |order| csv_line(&order)).write_to(file).await?;
    ///     Ok(())
    /// }).await?;
    /// cx.step("put together").run(async |_again| {
    ///     let mut all = File::create("out/orders.csv.new")?;
    ///     all.write_all(b"id,amount\n")?;
    ///     for shop in shops {
    ///         io::copy(&mut File::open(format!("out/orders-{shop}.csv"))?, &mut all)?;
    ///     }
    ///     all.sync_all()?;
    ///     // The process can die in the middle of this as well, so the file gets its name at the end.
    ///     Ok(fs::rename("out/orders.csv.new", "out/orders.csv")?)
    /// }).await?;
    /// # Ok(()) }
    /// ```
    ///
    /// Whoever needs the file finds it once this step is done. So send it away in a step of its own behind it, and do not take it away before:
    ///
    /// ```no_run
    /// # use batchwright::{Cx, Result, passing};
    /// # async fn upload(path: &str) -> Result<()> { Ok(()) }
    /// # async fn job(cx: Cx<()>) -> Result<()> {
    /// cx.step("upload").run(async |_again| upload("out/orders.csv").await.map_err(passing)).await?;
    /// # Ok(()) }
    /// ```
    ///
    /// The settings of the step are those of [`write`](Self::write). No function gets the transaction here. So if something in the database
    /// has to change for each item as well, that is a step of its own.
    #[doc(alias("FlatFileItemWriter", "export"))]
    pub async fn write_to(self, file: OutFile) -> Result<Counts, Error>
    where
        P: Process<S::Item, Out: AsRef<[u8]>>,
    {
        self.write_out(file).await
    }

    /// Sends the items somewhere else, chunk by chunk: mails, messages, calls.
    ///
    /// No transaction covers this, so a process can die when it has sent a chunk and not
    /// noted it. Then exactly the items of this chunk are in doubt, and `doubt` says what
    /// happens to them. The function is told whether its items may have been sent before.
    ///
    /// If it returns an error, nobody knows what has become of the chunk. With [`Doubt::Record`] its items are recorded at once, with
    /// this error as the reason, and the step ends, unless [`max_in_doubt`](Self::max_in_doubt) allows more of them. With
    /// [`Doubt::Resend`] they stay in doubt, and go out again with the next start. If nothing went out for certain, say so with
    /// [`not_sent`](crate::not_sent), and if the same can work the next time, with [`passing`](crate::passing).
    ///
    /// Everything here is about the chunk. For one call for each item there is [`send_one`](Self::send_one), and for a call that
    /// has an answer for each of its items [`send_each`](Self::send_each). To send faster, split the step into
    /// [`parts`](crate::Step::parts).
    ///
    /// Alone in its chunk, an item can also be set aside, up to the [limit](Self::max_rejects): with an error that is
    /// [`bad`](crate::bad).
    #[doc(alias("KafkaItemWriter", "publish"))]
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
    /// This is for a call that takes many items and has an answer for each, such as one for a batch of messages. For one call for each
    /// item see [`send_one`](Self::send_one).
    ///
    /// ```no_run
    /// # use batchwright::{Cx, Doubt, Result, csv, not_sent, passing};
    /// # #[derive(serde::Deserialize)] struct Mail { to: String }
    /// /// What the service says to each mail of a batch.
    /// enum Said { Taken, Busy, Refused(String) }
    /// # async fn post(mails: &[Mail]) -> Result<Vec<Said>> { Ok(vec![]) }
    /// # async fn job(cx: Cx<()>) -> Result<()> {
    /// let send = async |mails: &[Mail], _again| {
    ///     let said = post(mails).await.map_err(passing)?; // without an answer all of them are in doubt
    ///     let results = said.into_iter().map(|said| match said {
    ///         Said::Taken => Ok(()),
    ///         Said::Busy => Err(passing(not_sent("the service is busy"))),
    ///         Said::Refused(why) => Err(not_sent(why)), // this one cannot be sent
    ///     });
    ///     Ok(results.collect())
    /// };
    /// let mails = cx.step("mails").read(csv::<Mail>("mails.csv")).chunks(100).max_rejects(100);
    /// mails.send_each(Doubt::Record, send).await?;
    /// # Ok(()) }
    /// ```
    ///
    /// The function returns one result for each item, in the same order:
    ///
    /// | Result | What becomes of the item |
    /// |---|---|
    /// | `Ok(..)` | it was sent |
    /// | an error | it is a bad item, and set aside up to the [limit](Self::max_rejects) |
    /// | a [`passing`](crate::passing) error that is [`not_sent`](crate::not_sent) | it goes out again, after a [pause](crate::Job::pauses) and with the others of which this is true |
    /// | any other `passing` error, with [`Doubt::Resend`] | the same, and the function is told that it may have been sent before |
    /// | any other `passing` error, with [`Doubt::Record`] | it is recorded as in doubt, and the step ends, unless [`max_in_doubt`](Self::max_in_doubt) allows more |
    /// | a [`fatal`](crate::fatal) error | the step ends |
    ///
    /// If the step ends, the items that were sent are noted, and do not go out again. If the function itself returns an error, it
    /// is about all of them, as with [`send`](Self::send).
    pub async fn send_each<A, W>(self, doubt: Doubt, send: W) -> Result<Counts, Error>
    where
        P: Process<S::Item>,
        W: AsyncFn(&[P::Out], bool) -> Result<Vec<Result<A>>>,
    {
        let then = nothing_of_each::<Tx, P::Out, A>;
        self.send_each_and(doubt, Each(send), then, false).await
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
        self.send_each_and(doubt, Each(send), then, true).await
    }

    /// Sends the items with one call for each of them, [`at_once`](Self::at_once) of these at the same time.
    ///
    /// ```no_run
    /// # use batchwright::{Cx, Doubt, Result, csv, not_sent, passing};
    /// # #[derive(serde::Deserialize)] struct Mail { to: String }
    /// # async fn post(mail: &Mail) -> Result<u16> { Ok(200) }
    /// # async fn job(cx: Cx<()>) -> Result<()> {
    /// let mails = cx.step("mails").read(csv::<Mail>("mails.csv")).at_once(20);
    /// let mails = mails.max_rejects(100).max_in_doubt(10);
    /// mails.send_one(Doubt::Record, async |mail, _again| match post(mail).await.map_err(passing)? {
    ///     200 => Ok(()),
    ///     429 | 503 => Err(passing(not_sent("the service is busy"))), // it goes out again
    ///     status => Err(not_sent(format!("status {status}"))), // this one cannot be sent
    /// }).await?;
    /// # Ok(()) }
    /// ```
    ///
    /// What becomes of an item is the same as with a result of [`send_each`](Self::send_each), and the function is told whether
    /// its item may have been sent before.
    ///
    /// Before the calls of a chunk begin there is a note about all of its items, so after a crash all of them are in doubt,
    /// also those that were not begun. So unless [`chunks`](Self::chunks) is set, a chunk has as many items as go out at the
    /// same time. But then it waits for its slowest call, and the places of the others are free meanwhile. With
    /// `.at_once(20).chunks(200)` they are not, and if some calls take long this is several times faster. After a crash up to
    /// 200 items are in doubt then.
    #[doc(alias("for_each", "webhook"))]
    pub async fn send_one<A, W>(self, doubt: Doubt, send: W) -> Result<Counts, Error>
    where
        P: Process<S::Item>,
        W: AsyncFn(&P::Out, bool) -> Result<A>,
    {
        let then = nothing_of_each::<Tx, P::Out, A>;
        self.send_each_and(doubt, One(send), then, false).await
    }

    /// The same as [`send_one`](Self::send_one), and writes something about the items to the database.
    ///
    /// `then` works in the transaction that notes them as sent. It gets some of them together, each with what `send` returned
    /// for it, or with `None` if it is in doubt and [`Doubt::Record`] leaves it out. Items that were set aside are not among
    /// them.
    ///
    /// ```no_run
    /// # use batchwright::{Cx, Doubt, Result, csv, passing};
    /// # struct Tx;
    /// # #[derive(serde::Deserialize)] struct Order { id: i64 }
    /// # async fn pay(order: &Order) -> Result<String> { Ok(String::new()) }
    /// # async fn insert(tx: &mut Tx, id: i64, receipt: Option<&str>) -> Result<()> { Ok(()) }
    /// # async fn job(cx: Cx<Tx>) -> Result<()> {
    /// let orders = cx.step("pay").read(csv::<Order>("orders.csv")).at_once(20);
    /// orders.send_one_then(
    ///     Doubt::Record,
    ///     async |order, _again| pay(order).await.map_err(passing),
    ///     async |tx, orders| {
    ///         for (order, receipt) in orders {
    ///             insert(tx, order.id, receipt.as_deref()).await?; // without one somebody has to look into it
    ///         }
    ///         Ok(())
    ///     },
    /// ).await?;
    /// # Ok(()) }
    /// ```
    pub async fn send_one_then<A, W, T>(
        self,
        doubt: Doubt,
        send: W,
        then: T,
    ) -> Result<Counts, Error>
    where
        P: Process<S::Item>,
        W: AsyncFn(&P::Out, bool) -> Result<A>,
        T: AsyncFn(&mut Tx, &[(P::Out, Option<A>)]) -> Result<()>,
    {
        self.send_each_and(doubt, One(send), then, true).await
    }
}

impl Sizes {
    /// How many items a chunk has at most.
    fn chunk(&self) -> usize {
        self.chunk.unwrap_or(1000)
    }

    /// A setting is followed or refused (R30). The step has begun before this, so that the job cannot hide that it is not done (R4).
    fn check<Tx: Send + 'static>(
        self,
        uses: Uses,
        work: &Work<Tx>,
        name: String,
    ) -> Result<(), Error> {
        let Settings {
            pauses,
            stall_limit,
            ..
        } = work.settings();
        let what = match self {
            Sizes { chunk: Some(0), .. } | Sizes { at_once: 0, .. } => {
                "`chunks(0)` and `at_once(0)` would do nothing".into()
            }
            Sizes {
                or_after: Some(Duration::ZERO),
                ..
            } => "`or_after(0)` would end a chunk before it has anything".into(),
            Sizes { lost_texts: true, .. } => {
                "`keep_rejected` is about the items of its source, and `with_position` makes other ones of these. Put it behind that".into()
            }
            Sizes {
                share: Some(Share { most, .. }),
                ..
            } if !(0.0..=1.0).contains(&most) => {
                format!("`max_reject_share` takes a share from 0.0 to 1.0, and not {most}")
            }
            Sizes { tries: Some(0), .. } => "`tries(0)` would call no function".into(),
            Sizes { tries: Some(_), .. } if !uses.each => {
                "`tries` is about a function that has a result for each item, such as those of `map`, `map_chunk`, `send_one` \
                 and `send_each`, and this step has none"
                    .into()
            }
            Sizes {
                tries: Some(tries), ..
            } if pauses.between(tries) > stall_limit => {
                let time = pauses.between(tries);
                format!(
                    "`tries({tries})` cannot be followed. The `pauses` between them can take {time:?} together, and after {stall_limit:?} \
                     without a save the step ends, which is its `stall_limit`. Allow fewer tries or shorter pauses, or a longer time"
                )
            }
            Sizes { at_once: 2.., .. } if !uses.one => {
                "`at_once` is about a function that gets one item, which is that of `map`, `filter_map` or `send_one`, and this step has \
                 none. A chunk is written or sent as a whole. To do that with several at the same time, split the step into `parts`"
                    .into()
            }
            Sizes {
                max_in_doubt: Some(_),
                ..
            } if uses.sends != Some(Doubt::Record) => {
                "`max_in_doubt` is about items that are sent with `Doubt::Record`. With `Doubt::Resend` they go out again until there is an \
                 answer, and what is written is never in doubt"
                    .into()
            }
            // Nobody asks for the limit of all parts inside of one of them.
            Sizes {
                max_rejects: Some(1..),
                ..
            }
            | Sizes { share: Some(_), .. }
                if work.is_limited() =>
            {
                "the step around it has a `max_rejects` for all its parts, and that one does not count what a step inside \
                 of a part sets aside. Read the items with `Part::read`, or leave out one of the two limits"
                    .into()
            }
            _ => return Ok(()),
        };
        Err(Error::new(ErrorKind::Misuse, format!("{name}: {what}")).placed())
    }
}
