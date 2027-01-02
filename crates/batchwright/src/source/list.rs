//! A list as a source.

use super::{Fingerprint, Reader, Record, Source};
use crate::error::{Error, ErrorKind, Result};
use crate::json;
use serde::Serialize;
use serde_json::{Value, json};
use std::fmt;
use std::sync::{Arc, OnceLock};

/// Reads a list that the program has already, such as what an earlier step has returned.
///
/// ```no_run
/// # use batchwright::{Cx, Doubt, Result, list};
/// # async fn ask(country: &str) -> Result<()> { Ok(()) }
/// # async fn job(cx: Cx<()>) -> Result<()> {
/// let countries = list("countries", vec!["de", "fr", "kr"]);
/// cx.step("rates").read(countries).chunks(1).send(Doubt::Resend, async |countries, _again| {
///     ask(countries[0]).await
/// }).await?;
/// # Ok(()) }
/// ```
///
/// Every start has to come with the same list, in the same order. The run remembers the name, the number of items and a fingerprint of
/// them, and another list is refused (R28). So if the list can be another one tomorrow, such as the files of a folder, a step has to find
/// it: what [`run`](crate::Step::run) has returned is the same in every start.
///
/// The position of an item is its number, from 0 on. Every item is copied when its turn comes, and the fingerprint is made of the JSON of
/// all of them.
#[doc(alias("ListItemReader", "iter", "vec"))]
pub fn list<T>(name: impl Into<String>, items: Vec<T>) -> List<T>
where
    T: Clone + Serialize + Send + Sync,
{
    List {
        name: name.into(),
        items: items.into(),
        fingerprint: OnceLock::new(),
    }
}

/// Made by [`list`].
#[derive(Clone)]
#[must_use = "nothing is read until a step gets it with `read`"]
pub struct List<T> {
    name: String,
    items: Arc<[T]>,
    fingerprint: OnceLock<String>,
}

impl<T> fmt::Debug for List<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("List")
            .field("name", &self.name)
            .field("items", &self.items.len())
            .finish_non_exhaustive()
    }
}

impl<T: Serialize> List<T> {
    fn fingerprint(&self) -> Result<&str> {
        if let Some(known) = self.fingerprint.get() {
            return Ok(known);
        }
        let mut fingerprint = Fingerprint::default();
        for (at, item) in self.items.iter().enumerate() {
            let item = serde_json::to_value(item).map_err(|e| {
                let name = &self.name;
                let what = format!("the item {at} of the list `{name}` cannot be written as JSON");
                Error::new(ErrorKind::Misuse, what).because(e)
            })?;
            // The fields of a map can have another order in every process.
            fingerprint.add_piece(json::key(&item).as_bytes());
        }
        Ok(self.fingerprint.get_or_init(|| fingerprint.text()))
    }
}

impl<T: Clone + Serialize + Send + Sync> Source for List<T> {
    type Item = T;
    type Position = u64;
    type Reader = ListReader<T>;
    const EXACT: bool = true;
    const SURE: bool = true;

    async fn describe(&self) -> Result<Value> {
        let fingerprint = self.fingerprint()?;
        let (name, items) = (&self.name, self.items.len());
        Ok(json!({ "list": { "name": name, "items": items, "fingerprint": fingerprint } }))
    }

    async fn open(&self, after: Option<u64>) -> Result<ListReader<T>> {
        let next = after.map_or(0, |after| after.saturating_add(1));
        Ok(ListReader {
            items: Arc::clone(&self.items),
            next,
        })
    }
}

/// Reads a [`List`].
pub struct ListReader<T> {
    items: Arc<[T]>,
    next: u64,
}

impl<T> fmt::Debug for ListReader<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ListReader")
            .field("next", &self.next)
            .finish_non_exhaustive()
    }
}

impl<T: Clone + Send + Sync> Reader for ListReader<T> {
    type Item = T;
    type Position = u64;

    async fn next(&mut self) -> Result<Option<Record<T, u64>>> {
        let at = self.next;
        let item = usize::try_from(at).ok().and_then(|at| self.items.get(at));
        let Some(item) = item else {
            return Ok(None);
        };
        self.next += 1;
        Ok(Some((Ok(item.clone()), at)))
    }
}
