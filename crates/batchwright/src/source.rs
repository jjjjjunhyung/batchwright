//! Where the items of a step come from.

mod ahead;
mod compute;
mod list;
#[cfg(any(feature = "postgres", feature = "mysql", feature = "mongodb"))]
pub(crate) mod ordered;
#[cfg(any(feature = "postgres", feature = "mysql"))]
pub(crate) mod sql;

use crate::error::{BoxError, Error, ErrorKind, Result};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::cmp::Ordering;
use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;

pub use ahead::{Ahead, AheadReader};
pub use compute::{Compute, ComputeReader};
pub use list::{List, ListReader, list};

/// A record with the position after it. The record can be an error: then it cannot be
/// read, but the one after it can.
pub type Record<T, P> = (Result<T>, P);

/// Something that items are read from, and that can be read from again starting at a
/// position.
///
/// Write one for whatever [`pages`] and [`csv`](fn@crate::csv) do not cover. A source must
/// give the same items in the same order after the same position. Items that were added
/// or removed since the last start are fine.
///
/// Each record needs a position of its own. If a service gives its rows page by page, that is the number of the page together with
/// that of the row on it, and not the page alone: a start that goes on after the first row of a page would pass over the others. If two
/// records in a row have the same position, the step ends with an error, and nothing is saved with which a later start could go on
/// (R26).
///
/// An error of its functions ends the step. If the same can work the next time, such as a call
/// that got no answer, say so with [`passing`](crate::passing). Reading then begins again after
/// the last record.
///
/// An [`io::Error`](std::io::Error) that says that the input ends too early (`UnexpectedEof`) is taken for a lost connection, and the same is
/// tried for two minutes. For a file that was cut off return another one, such as `.map_err(|e| e.to_string())` (R19).
#[diagnostic::on_unimplemented(
    message = "a step cannot read from `{Self}`",
    label = "this is no source",
    note = "`list(name, items)` reads a list that the program has already, `pages(..)` anything with a unique key, and `csv(path)` a file",
    note = "for everything else write a type that is a `Source`"
)]
#[doc(alias("ItemReader", "ItemStream", "input", "reader"))]
pub trait Source: Send + Sync {
    /// What it gives.
    type Item: Send;
    /// Where to go on after an item. It is stored as JSON, and one that JSON cannot bring back as it was ends
    /// the step (R26). It has to keep its form while a run is open, or items that may have been sent could
    /// not be found again (R22).
    type Position: Serialize + DeserializeOwned + PartialEq + Send + Sync;
    /// What reads it.
    type Reader: Reader<Item = Self::Item, Position = Self::Position>;
    /// Whether JSON is sure to bring back every position as it was. If not, the engine tries that with each of them,
    /// which can take longer than all the rest.
    #[doc(hidden)]
    const EXACT: bool = false;
    /// Whether the source sees to it by itself that no two records in a row have the same position. All sources of this crate do. For any
    /// other one the engine reads one record more before it saves a chunk, and looks at that one as well (R26).
    #[doc(hidden)]
    const SURE: bool = false;
    /// Whether nothing gets lost if a call of `next` is cut off while it waits, and the reader can be asked again, as with `ahead` and
    /// `compute`, where a task reads on by itself. Then a chunk can end meanwhile, once its time is over (R17). For any other source the
    /// engine waits until the call comes back.
    #[doc(hidden)]
    const LETS_GO: bool = false;
    /// Whether a function of the job works on each item while it is read, as with `compute`. Its errors are not about reading, and
    /// [`tries`](crate::Reading::tries) is about them as well (R21).
    #[doc(hidden)]
    const WORKS: bool = false;

    /// What this reads from, in words that are other words when the input is another one:
    /// the name of the key, the size of a file. They are compared with those of the first start
    /// whenever reading begins, and once more at the end. The step fails if they differ (R28).
    fn describe(&self) -> impl Future<Output = Result<Value>> + Send;

    /// How it reads the input, as an object: the delimiter of a file, what is left out, what a query asks for. A run that has begun
    /// with other settings is not carried on, because its rows would be a mix of both (R28).
    ///
    /// Only the fields that both sides have are compared. So a new version of a source can say more about itself, and go on with what an
    /// older one has begun. `null`, if there is nothing to say.
    fn settings(&self) -> Value {
        Value::Null
    }

    /// Begins after a position, or at the beginning. It is called again when reading has to
    /// start over.
    fn open(
        &self,
        after: Option<Self::Position>,
    ) -> impl Future<Output = Result<Self::Reader>> + Send;
}

/// Reads the items of a [`Source`] one after another.
#[doc(alias("ItemReader", "cursor", "iterator"))]
pub trait Reader: Send {
    /// What it gives.
    type Item;
    /// Where to go on after an item.
    type Position;

    /// The next record, or `None` at the end. An error out here is about the source. An error
    /// in the record is about this record only (R26).
    ///
    /// It can be called once more before the last records are saved, because the engine also looks at the position of the one behind them.
    /// So a source that waits for something new, such as one for a queue, holds them up meanwhile. Let it end with `None` if nothing
    /// comes for a while.
    fn next(
        &mut self,
    ) -> impl Future<Output = Result<Option<Record<Self::Item, Self::Position>>>> + Send;

    /// Everything up to this position is saved, and is not read again. A source that has to hear of it can let go of the records
    /// now, such as one that confirms messages. Unless it says something else, nothing happens.
    ///
    /// After a crash it can be missing, although everything was saved. An error is handled as one of [`next`](Self::next).
    ///
    /// This alone does not make a source of a queue. When the function of an item has failed with a [`passing`](crate::passing) error, the
    /// source is opened once more behind an item that is not saved yet, and has to give the same items again (R19). A queue has only others
    /// to give. They are worked on in place of the first ones, and those are confirmed and gone. So put the messages into a table first, as
    /// the example [`queue`](https://github.com/jjjjjunhyung/batchwright/tree/main/examples/queue) does.
    #[doc(alias("acknowledge", "commit_offset"))]
    fn saved(&mut self, position: &Self::Position) -> impl Future<Output = Result<()>> + Send {
        let _ = position;
        std::future::ready(Ok(()))
    }
}

/// Gives each item together with its position. Made by [`Reading::with_position`](crate::Reading::with_position).
#[derive(Debug, Clone)]
pub struct WithPosition<S>(pub(crate) S);

impl<S: Source<Position: Clone>> Source for WithPosition<S> {
    type Item = (S::Item, S::Position);
    type Position = S::Position;
    type Reader = WithPosition<S::Reader>;
    const EXACT: bool = S::EXACT;
    const SURE: bool = S::SURE;
    const LETS_GO: bool = S::LETS_GO;
    const WORKS: bool = S::WORKS;

    async fn describe(&self) -> Result<Value> {
        self.0.describe().await
    }

    fn settings(&self) -> Value {
        self.0.settings()
    }

    async fn open(&self, after: Option<S::Position>) -> Result<Self::Reader> {
        Ok(WithPosition(self.0.open(after).await?))
    }
}

impl<R: Reader<Item: Send, Position: Clone + Send>> Reader for WithPosition<R> {
    type Item = (R::Item, R::Position);
    type Position = R::Position;

    async fn next(&mut self) -> Result<Option<Record<Self::Item, R::Position>>> {
        let next = self.0.next().await?;
        Ok(next.map(|(item, position)| (item.map(|item| (item, position.clone())), position)))
    }

    fn saved(&mut self, position: &R::Position) -> impl Future<Output = Result<()>> + Send {
        self.0.saved(position)
    }
}

/// Reads anything that has a unique key, page after page.
///
/// `fetch` gets the key of the last item, or `None` at the beginning, and returns the
/// items after it, sorted by the key. An empty page is the end. `key` takes the key out of
/// an item, and `name` says which one it is, so that a run is not carried on with another.
/// A key of several fields is a tuple. In a struct their order would get lost, and the engine
/// could not tell whether the pages are sorted.
///
/// ```no_run
/// # use batchwright::{Result, pages};
/// # struct User { id: i64 }
/// # async fn users_after(id: i64) -> Result<Vec<User>> { Ok(vec![]) }
/// // select ... from users where id > $1 order by id limit 1000
/// let users = pages("id", |after: Option<i64>| users_after(after.unwrap_or(i64::MIN)), |user| user.id);
/// ```
///
/// **The query needs its `order by`**, also if it looks right without one. A test does not show that it is missing, because the rows
/// of a small table come in their order until one of them is updated. Then rows are passed over. The engine looks at each page before
/// it uses an item of it, and if the keys are not sorted, or if two are the same, every start ends with an error. But a row that comes
/// too late, when the key is further already, is not in the answer of the query, and nobody can see that it is missing.
/// The functions `postgres::rows`, `mysql::rows` and `mongodb::documents` write the order themselves.
///
/// Three more things pass over rows, and nobody notices:
/// - a first key that is not the smallest one, such as 0 if there are negative ones,
/// - rows that `fetch` leaves out after the query. If a page is empty because of that, it counts as the end. Leave them out in the
///   query, or with [`filter_map`](crate::Reading::filter_map),
/// - two rows with the same key, if a page has only one row.
///
/// The last item of a page waits until the next page is there, which is fetched after the one before it. So the pages overlap by one
/// row, and two rows with the same key are found wherever a page ends. At the end there are two more queries than full pages.
///
/// A query for what is not done yet can leave the key out, such as `where not done order by id limit 1000`. What was given out and is
/// not saved comes again with it, so a chunk ends with each page. An item that is done by then must not come once more, also one that
/// was set aside, or the step ends. So mark it as done in the same transaction. Rows that come late are read as well, whatever their
/// key is. Such a query does not go together with [`ahead`](crate::Reading::ahead).
///
/// [The guide](crate::guide::table_to_table#reading-rows) says when to take which of these functions.
#[doc(alias("JdbcPagingItemReader", "cursor", "keyset", "pagination"))]
pub fn pages<T, K, F, R>(name: impl Into<String>, fetch: F, key: fn(&T) -> K) -> Pages<T, K, F>
where
    F: Fn(Option<K>) -> R,
    R: Future<Output = Result<Vec<T>>>,
{
    Pages {
        name: name.into().into(),
        fetch,
        key,
        of: None,
    }
}

/// Made by [`pages`].
#[must_use = "nothing is read until a step gets it with `read`"]
pub struct Pages<T, K, F> {
    name: Arc<str>,
    fetch: F,
    key: fn(&T) -> K,
    /// What the query asks for, in words.
    of: Option<String>,
}

impl<T, K, F> Pages<T, K, F> {
    /// Says in words what the query asks for, such as the values in its `where`.
    ///
    /// Nobody can see what is in `fetch`. So if the query is another one when a run is carried on, the rows are a mix of both, and the
    /// run is completed. With this a start that says something else than the first one is refused, before it reads anything (R28).
    ///
    /// ```no_run
    /// # use batchwright::{Result, pages};
    /// # struct Order { id: i64 }
    /// # async fn orders_of(day: &str, after: i64) -> Result<Vec<Order>> { Ok(vec![]) }
    /// # let day = "2026-12-27";
    /// // select ... from orders where day = $1 and id > $2 order by id limit 1000
    /// let fetch = |after: Option<i64>| orders_of(day, after.unwrap_or(i64::MIN));
    /// let orders = pages("id", fetch, |order| order.id).of(format!("orders of {day}"));
    /// ```
    pub fn of(mut self, what: impl Into<String>) -> Self {
        self.of = Some(what.into());
        self
    }
}

impl<T, K, F: Clone> Clone for Pages<T, K, F> {
    fn clone(&self) -> Self {
        Pages {
            name: Arc::clone(&self.name),
            fetch: self.fetch.clone(),
            key: self.key,
            of: self.of.clone(),
        }
    }
}

impl<T, K, F> fmt::Debug for Pages<T, K, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pages")
            .field("key", &self.name)
            .field("of", &self.of)
            .finish_non_exhaustive()
    }
}

/// Reads [`Pages`].
pub struct PagesReader<T, K, F> {
    pages: Pages<T, K, F>,
    /// The key of the last item that was given out, or of the one that reading goes on after.
    last: Option<K>,
    /// What can be given out.
    ready: std::vec::IntoIter<T>,
    /// The last item of that page. Another one with the same key can be behind the border, so it waits for the next page, which is
    /// fetched after the item before it.
    held: Option<T>,
    /// The next page, if it was fetched already.
    next: Option<Page<T>>,
    /// Whether nothing comes after what is ready.
    is_over: bool,
    /// What shows that the query does not look at the key, such as one for what is not done yet.
    blind: Option<String>,
    /// Whether everything that was given out is saved.
    is_saved: bool,
    /// The keys of the last page, and those of earlier ones that a query without the key can still have behind it.
    given: Vec<Value>,
}

/// What `fetch` has returned.
struct Page<T> {
    items: Vec<T>,
    /// The key of each item as JSON, to compare them.
    keys: Vec<Value>,
}

impl<T> Page<T> {
    /// The first key here that cannot come after this one.
    fn again(&self, last: &Value) -> Option<&Value> {
        self.keys.iter().find(|key| !can_follow(last, key))
    }

    fn place_of(&self, key: &Value) -> Option<usize> {
        self.keys.iter().position(|its| its == key)
    }

    /// The first key here that is one of these.
    fn one_of<'k>(&self, given: impl Iterator<Item = &'k Value>) -> Option<&Value> {
        let given: HashSet<_> = given.collect();
        self.keys.iter().find(|key| given.contains(key))
    }
}

impl<T, K, F> fmt::Debug for PagesReader<T, K, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PagesReader")
            .field("pages", &self.pages)
            .finish_non_exhaustive()
    }
}

impl<T, K, F, R> Source for Pages<T, K, F>
where
    T: Send,
    K: Serialize + DeserializeOwned + PartialEq + Clone + Send + Sync,
    F: Fn(Option<K>) -> R + Clone + Send + Sync,
    R: Future<Output = Result<Vec<T>>> + Send,
{
    type Item = T;
    type Position = K;
    type Reader = PagesReader<T, K, F>;
    const SURE: bool = true;

    async fn describe(&self) -> Result<Value> {
        Ok(json!({ "key": &*self.name }))
    }

    fn settings(&self) -> Value {
        match &self.of {
            Some(what) => json!({ "of": what }),
            None => Value::Null,
        }
    }

    async fn open(&self, after: Option<K>) -> Result<Self::Reader> {
        Ok(PagesReader {
            pages: self.clone(),
            last: after,
            ready: vec![].into_iter(),
            held: None,
            next: None,
            is_over: false,
            blind: None,
            is_saved: false,
            given: vec![],
        })
    }
}

impl<T, K, F, R> Pages<T, K, F>
where
    K: Serialize,
    F: Fn(Option<K>) -> R,
    R: Future<Output = Result<Vec<T>>>,
{
    async fn after(&self, key: Option<K>) -> Result<Page<T>> {
        let items = (self.fetch)(key).await?;
        let keys = items.iter().map(|item| self.key_of(item));
        let keys = keys.collect::<Result<_, _>>()?;
        Ok(Page { items, keys })
    }
}

impl<T, K: Serialize, F> Pages<T, K, F> {
    fn key_of(&self, item: &T) -> serde_json::Result<Value> {
        serde_json::to_value((self.key)(item))
    }

    fn unsorted(&self, next: &Value, last: &Value) -> BoxError {
        let name = &self.name;
        let what = format!(
            "`{name}` {next} came after {last}: it has to be unique, and every page sorted by it, the smallest first"
        );
        Error::new(ErrorKind::Misuse, what).into()
    }

    /// For a query that gives a row again after it was saved.
    fn once_more(&self, key: &Value) -> BoxError {
        let name = &self.name;
        let what = format!(
            "`{name}` {key} came once more after it was saved. The query has to leave out what it has given before. Let it ask for the \
             rows after the last key, and sort them by it, the smallest first. If it asks for what is not done yet instead, mark each \
             row as done in the same transaction, also one that is set aside"
        );
        Error::new(ErrorKind::Misuse, what).into()
    }

    /// Looks at the keys of a page beside each other. Returns whether all of them can be put in order here.
    fn look_at(&self, keys: &[Value]) -> Result<bool> {
        let mut is_known = keys.iter().all(has_order);
        for pair in keys.windows(2) {
            match order(&pair[0], &pair[1]) {
                Some(Ordering::Less) => {}
                Some(_) => return Err(self.unsorted(&pair[1], &pair[0])),
                None => is_known = false,
            }
        }
        if !is_known {
            let mut there = HashSet::with_capacity(keys.len());
            if let Some(twice) = keys.iter().find(|key| !there.insert(*key)) {
                return Err(self.unsorted(twice, twice));
            }
        }
        Ok(is_known)
    }
}

impl<T, K, F, R> PagesReader<T, K, F>
where
    T: Send,
    K: Serialize + Clone + Send + Sync,
    F: Fn(Option<K>) -> R + Send + Sync,
    R: Future<Output = Result<Vec<T>>> + Send,
{
    /// Gets the next items ready (R27). All of a page is looked at before an item of it is given out, and what comes before an error
    /// is saved. So the next start fetches the same page, and ends with the same error.
    async fn turn(&mut self) -> Result<()> {
        if self.blind.is_some() && !self.is_saved {
            return Err(self.save_first());
        }
        let page = match self.next.take() {
            Some(page) => page,
            None => self.pages.after(self.last.clone()).await?,
        };
        let is_known = self.pages.look_at(&page.keys)?;
        if self.blind.is_some() {
            return self.comes_next(page);
        }
        if let Some(last) = &self.last {
            let last = serde_json::to_value(last)?;
            if let Some(again) = page.again(&last) {
                let seen = self.pages.unsorted(again, &last);
                return self.comes_again(&*seen);
            }
        }
        let page = self.with_held(page)?;
        self.is_over = page.items.is_empty();
        if self.is_over {
            self.gives(page);
            return Ok(());
        }
        if is_known && page.items.len() > 1 {
            self.holds_the_last(page);
            return Ok(());
        }
        self.look_ahead(page, is_known).await
    }

    /// What was given out is in the next page as well. That is fine as long as it is not saved: the query does not look at the key then.
    /// So no page has a border behind which something could get lost.
    fn comes_again(&mut self, seen: &(dyn std::error::Error + 'static)) -> Result<()> {
        self.blind = Some(seen.to_string());
        let Some(held) = self.held.take() else {
            return Err(self.save_first());
        };
        (self.ready, self.is_saved) = (vec![held].into_iter(), false);
        Ok(())
    }

    /// The next page of a query that does not look at the key, now that everything is saved that was given out. So none of that is here any
    /// more. But a row that has come since can have any key, also one in front of the others.
    fn comes_next(&mut self, page: Page<T>) -> Result<()> {
        let last = self.last.as_ref().map(serde_json::to_value).transpose()?;
        if let Some(again) = page.one_of(self.given.iter().chain(&last)) {
            return Err(self.pages.once_more(again));
        }
        self.is_over = page.items.is_empty();
        let mut given = std::mem::take(&mut self.given);
        // The rows come in order. So one that is not done would be in this page, unless enough others have come in front of it.
        let end = page.keys.last();
        given.retain(|key| end.is_some_and(|end| order(end, key) == Some(Ordering::Less)));
        self.gives(page);
        self.given.append(&mut given);
        Ok(())
    }

    /// The same page with the item that was held, if it is not there again. Somebody has deleted it meanwhile.
    fn with_held(&mut self, mut page: Page<T>) -> Result<Page<T>> {
        if let Some(held) = self.held.take() {
            let key = self.pages.key_of(&held)?;
            let comes_first = page
                .keys
                .first()
                .is_none_or(|first| can_follow(&key, first));
            if comes_first && page.place_of(&key).is_none() {
                page.items.insert(0, held);
                page.keys.insert(0, key);
            }
        }
        Ok(page)
    }

    /// For a page with one item, and for keys that only the database can put in order. What it gives after a key cannot have that one,
    /// nor any before it, no matter what other processes write meanwhile.
    async fn look_ahead(&mut self, page: Page<T>, is_known: bool) -> Result<()> {
        let (last, before) = (page.items.len() - 1, page.items.len().saturating_sub(2));
        let [asked, end] = [before, last].map(|at| (self.pages.key)(&page.items[at]));
        let wrong = |again: &Value, last: usize| self.pages.unsorted(again, &page.keys[last]);
        let next = self.pages.after(Some(asked)).await?;

        if let Some(at) = next.place_of(&page.keys[before]) {
            // A query with `>=` for `>` begins with the key it was asked for. One that does not look at the key also gives those before it.
            // If there are none, the item is used, and what comes again after it is saved tells the two apart.
            let is_blind = is_known || at > 0 || last == before || {
                let behind = self.pages.after(Some(end)).await?;
                behind.place_of(&page.keys[last]).is_some_and(|at| at > 0)
            };
            let seen = wrong(&page.keys[before], before);
            if !is_blind {
                return Err(seen);
            }
            self.blind = Some(seen.to_string());
            self.gives(page);
            return Ok(());
        }
        if last == before {
            self.is_over = next.items.is_empty();
            self.gives(page);
        } else {
            let mut there: HashSet<_> = page.keys[..last].iter().collect();
            if let Some(again) = next.keys.iter().find(|key| there.contains(key)) {
                let seen = wrong(again, before);
                return self.blind_or(seen, page).await;
            }
            if next.place_of(&page.keys[last]).is_none() {
                // Somebody has deleted it meanwhile, or the order is another one.
                there.insert(&page.keys[last]);
                let behind = self.pages.after(Some(end)).await?;
                if let Some(again) = behind.keys.iter().find(|key| there.contains(key)) {
                    let seen = wrong(again, last);
                    return self.blind_or(seen, page).await;
                }
            }
            self.holds_the_last(page);
        }
        self.next = Some(next);
        Ok(())
    }

    /// Rows of this page come after a key that is behind them, and that key does not come itself. Either the query compares the keys by
    /// other rules than it sorts them. Or it does not look at the key, and rows that were written since have taken its place in the page.
    /// Then it gives the first row again after that one, and no other query does so.
    async fn blind_or(&mut self, seen: BoxError, page: Page<T>) -> Result<()> {
        let first = (self.pages.key)(&page.items[0]);
        let next = self.pages.after(Some(first)).await?;
        if next.place_of(&page.keys[0]).is_none() {
            return Err(seen);
        }
        self.blind = Some(seen.to_string());
        self.gives(page);
        Ok(())
    }

    fn gives(&mut self, page: Page<T>) {
        (self.ready, self.given) = (page.items.into_iter(), page.keys);
        self.is_saved = false;
    }

    /// The last one waits for the page that is fetched after the one before it.
    fn holds_the_last(&mut self, mut page: Page<T>) {
        self.held = page.items.pop();
        self.gives(page);
    }

    fn save_first(&mut self) -> BoxError {
        self.is_saved = true;
        SaveFirst(self.blind.clone().unwrap_or_default()).into()
    }
}

/// What a reader says if it can only go on once everything is saved that it has given out. The engine does that and asks again. For
/// whoever reads by himself it is an error like any other.
#[derive(Debug)]
pub(crate) struct SaveFirst(String);

impl fmt::Display for SaveFirst {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for SaveFirst {}

impl<T, K, F, R> Reader for PagesReader<T, K, F>
where
    T: Send,
    K: Serialize + Clone + Send + Sync,
    F: Fn(Option<K>) -> R + Send + Sync,
    R: Future<Output = Result<Vec<T>>> + Send,
{
    type Item = T;
    type Position = K;

    async fn next(&mut self) -> Result<Option<Record<T, K>>> {
        loop {
            if let Some(item) = self.ready.next() {
                let key = (self.pages.key)(&item);
                self.last = Some(key.clone());
                return Ok(Some((Ok(item), key)));
            }
            if self.is_over {
                return Ok(None);
            }
            self.turn().await?;
        }
    }
}

/// Whether a key can come after another one (R27). Only numbers and the ids of MongoDB are put
/// in order. A database may sort texts differently from Rust, so they only have to differ.
fn can_follow(last: &Value, next: &Value) -> bool {
    matches!(order(last, next), None | Some(Ordering::Less))
}

/// Whether keys like this one are put in order here. A page can be too small to show it.
fn has_order(key: &Value) -> bool {
    match key {
        Value::Number(_) => true,
        Value::Array(fields) => fields.iter().all(has_order),
        other => object_id(other).is_some(),
    }
}

fn order(a: &Value, b: &Value) -> Option<Ordering> {
    let whole = |v: &serde_json::Number| v.as_i64().map(i128::from).or(v.as_u64().map(i128::from));
    match (a, b) {
        (Value::Number(a), Value::Number(b)) => match (whole(a), whole(b)) {
            (Some(a), Some(b)) => Some(a.cmp(&b)),
            _ => a.as_f64()?.partial_cmp(&b.as_f64()?),
        },
        (Value::Array(a), Value::Array(b)) if a.len() == b.len() => {
            for (a, b) in a.iter().zip(b) {
                match order(a, b)? {
                    Ordering::Equal => {}
                    other => return Some(other),
                }
            }
            Some(Ordering::Equal)
        }
        _ => match (object_id(a), object_id(b)) {
            (Some(a), Some(b)) => Some(a.cmp(b)),
            _ => (a == b).then_some(Ordering::Equal),
        },
    }
}

/// The hex digits of an id. They have the order of its bytes.
fn object_id(value: &Value) -> Option<&str> {
    let fields = value.as_object().filter(|fields| fields.len() == 1)?;
    fields.get("$oid")?.as_str()
}

/// Tells inputs apart that differ by accident, for what a source says about itself. It has to be the same in every version, because
/// it is stored.
#[derive(Clone)]
pub(crate) struct Fingerprint(u64);

impl Default for Fingerprint {
    fn default() -> Self {
        Fingerprint(0xcbf2_9ce4_8422_2325)
    }
}

impl Fingerprint {
    /// Every call but the last one gets a multiple of 8 bytes.
    pub fn add(&mut self, bytes: &[u8]) {
        for word in bytes.chunks(8) {
            let mut whole = [0; 8];
            whole[..word.len()].copy_from_slice(word);
            self.0 = (self.0 ^ u64::from_le_bytes(whole)).wrapping_mul(0x9e37_79b9_7f4a_7c15);
            // A product only carries upwards. This brings the upper bits down again.
            self.0 ^= self.0 >> 32;
        }
    }

    /// One of several texts. They can have any length, because that is a part of it.
    pub fn add_piece(&mut self, piece: &[u8]) {
        self.add(&(piece.len() as u64).to_le_bytes());
        self.add(piece);
    }

    /// The way it is stored.
    pub fn text(&self) -> String {
        format!("{:016x}", self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::ahead::tests::impatiently;
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
    use std::time::Duration;
    use tokio::time::sleep;

    #[test]
    fn numbers_have_to_grow_and_texts_to_differ() {
        let grows = [
            (json!(1), json!(2)),
            (json!(-1), json!(0)),
            (json!(u64::MAX - 1), json!(u64::MAX)),
            (json!(1.5), json!(2)),
            (json!([1, 9]), json!([2, 1])),
            (json!([1, "b"]), json!([1, "a"])),
            (json!("b"), json!("a")),
            (json!(["2026-01-01", 7]), json!(["2026-01-01", 8])),
            (json!({"id": 7}), json!({"id": 3})),
            (json!({"$oid": "6a0f"}), json!({"$oid": "6a10"})),
        ];
        for (last, next) in &grows {
            assert!(can_follow(last, next), "{last} then {next}");
        }
        let stays = [
            (json!(2), json!(2)),
            (json!(2), json!(1)),
            (json!([1, 9]), json!([1, 9])),
            (json!([2, 1]), json!([1, 9])),
            (json!("a"), json!("a")),
            (json!(["2026-01-01", 7]), json!(["2026-01-01", 7])),
            (json!({"id": 7}), json!({"id": 7})),
            (json!({"$oid": "6a10"}), json!({"$oid": "6a0f"})),
        ];
        for (last, next) in &stays {
            assert!(!can_follow(last, next), "{last} then {next}");
        }
    }

    /// Keeps what it was told.
    struct Confirms(Vec<i64>);

    impl Reader for Confirms {
        type Item = i64;
        type Position = i64;

        async fn next(&mut self) -> Result<Option<Record<i64, i64>>> {
            Ok(None)
        }

        async fn saved(&mut self, position: &i64) -> Result<()> {
            self.0.push(*position);
            match position {
                13 => Err("it was not taken".into()),
                _ => Ok(()),
            }
        }
    }

    #[tokio::test]
    async fn a_source_with_positions_hands_on_what_is_saved() {
        let mut reader = WithPosition(Confirms(vec![]));
        reader.saved(&7).await.unwrap();
        let error = reader.saved(&13).await.unwrap_err();
        assert_eq!(error.to_string(), "it was not taken");
        assert_eq!(reader.0.0, [7, 13]);
    }

    /// The next call goes on where the one before it was dropped or has failed, whatever it knew of the next page by then.
    #[tokio::test(start_paused = true)]
    async fn r27_no_item_gets_lost_if_nobody_waits_for_its_page() {
        let texts: Vec<_> = (1..=7).map(|n| json!(format!("name {n}"))).collect();
        for all in [(1..=7).map(|n| json!(n)).collect(), texts] {
            for (limit, fails) in (1..=8).flat_map(|limit| [3, 4, 5, 6].map(|fails| (limit, fails)))
            {
                let calls = AtomicUsize::new(0);
                let fetch = |last: Option<Value>| {
                    let place = |last| all.iter().position(|key| *key == last);
                    let rest = all.iter().skip(last.and_then(place).map_or(0, |at| at + 1));
                    let (calls, page) = (&calls, rest.take(limit).cloned().collect());
                    async move {
                        sleep(Duration::from_millis(10)).await;
                        match (calls.fetch_add(1, Relaxed) + 1) % fails {
                            0 => Err("the connection is gone".into()),
                            _ => Ok(page),
                        }
                    }
                };
                let source = pages("id", fetch, Value::clone);
                let mut reader = source.open(None).await.unwrap();
                let read = async || Ok(reader.next().await?.map(|(item, _)| item.unwrap()));
                assert_eq!(impatiently(read).await, all, "{limit}, {fails}");
            }
        }
    }

    #[tokio::test]
    async fn pages_in_the_wrong_order_are_noticed() {
        let names: Vec<_> = (0..10).map(|n| format!("name {n}")).collect();
        let backwards = pages(
            "name",
            |after: Option<String>| {
                let after = after.unwrap_or_default();
                let page = names.iter().rev().filter(move |name| **name > after);
                let page: Vec<_> = page.take(3).cloned().collect();
                async { Ok(page) }
            },
            |name| name.clone(),
        );
        for after in [None, Some("name 6".to_string())] {
            let mut reader = backwards.open(after).await.unwrap();
            let error = reader.next().await.err().unwrap().to_string();
            assert!(error.contains("the smallest first"), "{error}");
        }
    }

    #[test]
    fn the_fingerprint_stays_the_same() {
        let of = |pieces: &[&[u8]]| {
            let mut fingerprint = Fingerprint::default();
            pieces.iter().for_each(|piece| fingerprint.add(piece));
            fingerprint.0
        };
        assert_eq!(of(&[]), 0xcbf2_9ce4_8422_2325);
        assert_eq!(of(&[b"batchwright"]), 0x365d_e113_0daa_26bb);
        assert_eq!(of(&[b"batchwri", b"ght"]), of(&[b"batchwright"]));
        // Changes in the upper bits of two words must not cancel each other.
        let text = *b"AAAAAAAAAAAAAAAAAAAAAAAA";
        let mut seen = std::collections::BTreeSet::from([of(&[&text])]);
        for first in 0..24 {
            for second in first + 1..24 {
                let mut other = text;
                (other[first], other[second]) = (b'a', b'a');
                assert!(seen.insert(of(&[&other])), "{first} and {second}");
            }
        }
    }
}
