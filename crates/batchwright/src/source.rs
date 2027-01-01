//! Where the items of a step come from.

use crate::error::{BoxError, Error, ErrorKind, Result};
use crate::json;
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::cmp::Ordering;
use std::collections::HashSet;
use std::fmt;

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
    /// Whether nothing gets lost if a call of `next` is cut off while it waits, and the reader can be asked again. Then a chunk can end
    /// meanwhile, once its time is over (R17). For any other source the engine waits until the call comes back.
    #[doc(hidden)]
    const LETS_GO: bool = false;
    /// Whether a function of the job works on each item while it is read, as with `compute`. Then `tries` is about that one as well (R21).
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
/// The step fails if the pages are not sorted, because it would pass items over. Only numbers and the ids
/// of MongoDB are compared here. How texts are sorted is up to the database. So if the key is one, the
/// page behind the first is fetched before the first is used, and no key may be in both. The same is
/// done for fewer and fewer pages later.
///
/// ```no_run
/// # use batchwright::{Result, pages};
/// # struct User { id: i64 }
/// # async fn users_after(id: i64) -> Result<Vec<User>> { Ok(vec![]) }
/// // select ... from users where id > $1 order by id limit 1000
/// let users = pages("id", |after: Option<i64>| users_after(after.unwrap_or(0)), |user| user.id);
/// ```
pub fn pages<T, K, F, R>(name: &'static str, fetch: F, key: fn(&T) -> K) -> Pages<T, K, F>
where
    F: Fn(Option<K>) -> R,
    R: Future<Output = Result<Vec<T>>>,
{
    Pages { name, fetch, key }
}

/// Made by [`pages`].
#[derive(Clone)]
pub struct Pages<T, K, F> {
    name: &'static str,
    fetch: F,
    key: fn(&T) -> K,
}

impl<T, K, F> fmt::Debug for Pages<T, K, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pages")
            .field("key", &self.name)
            .finish_non_exhaustive()
    }
}

/// Reads [`Pages`].
pub struct PagesReader<T, K, F> {
    pages: Pages<T, K, F>,
    last: Option<K>,
    page: std::vec::IntoIter<T>,
    /// How many pages were read.
    count: u64,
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
        Ok(json!({ "key": self.name }))
    }

    async fn open(&self, after: Option<K>) -> Result<Self::Reader> {
        let pages = Pages {
            name: self.name,
            fetch: self.fetch.clone(),
            key: self.key,
        };
        Ok(PagesReader {
            pages,
            last: after,
            page: Vec::new().into_iter(),
            count: 0,
        })
    }
}

impl<T, K, F, R> PagesReader<T, K, F>
where
    T: Send,
    K: Serialize + Clone + Send + Sync,
    F: Fn(Option<K>) -> R + Send + Sync,
    R: Future<Output = Result<Vec<T>>> + Send,
{
    /// The page after the last item (R27).
    async fn turn(&mut self) -> Result<Vec<T>> {
        let page = (self.pages.fetch)(self.last.clone()).await?;
        self.count += 1;
        // Fewer and fewer of them, so that it costs next to nothing.
        if !self.count.is_power_of_two() {
            return Ok(page);
        }
        let keys = self.pages.keys(&page)?;
        let is_known = |pair: &[Value]| order(&pair[0], &pair[1]).is_some();
        if !keys.iter().all(has_order) || !keys.windows(2).all(is_known) {
            // Here they cannot be put in order. But what the database gives after the last of them
            // cannot have one of the others, no matter what other processes write meanwhile.
            let behind = (self.pages.fetch)(page.last().map(self.pages.key)).await?;
            let there: HashSet<_> = keys.iter().map(json::key).collect();
            let behind = self.pages.keys(&behind)?;
            if let Some(key) = behind.iter().find(|key| there.contains(&json::key(key))) {
                return Err(self.pages.unsorted(key, &keys[keys.len() - 1]));
            }
        }
        Ok(page)
    }
}

impl<T, K: Serialize, F> Pages<T, K, F> {
    fn keys(&self, page: &[T]) -> Result<Vec<Value>> {
        let keys = page.iter().map(self.key).map(serde_json::to_value);
        Ok(keys.collect::<Result<_, _>>()?)
    }

    fn unsorted(&self, next: &Value, last: &Value) -> BoxError {
        let name = self.name;
        let what = format!(
            "`{name}` {next} came after {last}: it has to be unique, and every page sorted by it, the smallest first"
        );
        Error::new(ErrorKind::Misuse, what).into()
    }
}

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
        if self.page.len() == 0 {
            self.page = self.turn().await?.into_iter();
        }
        let Some(item) = self.page.next() else {
            return Ok(None);
        };
        let key = (self.pages.key)(&item);
        if let Some(last) = &self.last {
            let (last, next) = (serde_json::to_value(last)?, serde_json::to_value(&key)?);
            if !can_follow(&last, &next) {
                return Err(self.pages.unsorted(&next, &last));
            }
        }
        self.last = Some(key.clone());
        Ok(Some((Ok(item), key)))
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
#[cfg_attr(not(feature = "csv"), expect(dead_code))]
pub(crate) struct Fingerprint(u64);

impl Default for Fingerprint {
    fn default() -> Self {
        Fingerprint(0xcbf2_9ce4_8422_2325)
    }
}

#[cfg_attr(not(feature = "csv"), expect(dead_code))]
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

    /// The way it is stored.
    pub fn text(&self) -> String {
        format!("{:016x}", self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
