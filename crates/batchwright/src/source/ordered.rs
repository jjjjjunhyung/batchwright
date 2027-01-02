//! Pages whose order the engine writes itself (R35): what all databases have in common.

use super::Record;
use crate::error::{Error, ErrorKind, Result};
#[cfg(any(feature = "postgres", feature = "mysql"))]
use serde::{Deserialize, Serialize};

/// A row as the database gives it.
pub(crate) struct Fetched<T> {
    /// An error if the row does not fit the type of the program.
    pub item: Result<T>,
    /// Its keys as texts. Nothing for one without a value.
    pub key: Vec<Option<String>>,
    /// Whether the database says that the row before it has the same key. Two different texts can be the same for it.
    pub is_same: bool,
}

/// A query to which the engine adds the order and where to go on.
pub(crate) trait Query<T>: Send {
    /// What a row is called that has no place in the order.
    const GAP: &'static str;

    /// The rows after this key, or the first ones, sorted by the key. No more than so many.
    fn after(
        &mut self,
        key: Option<&[String]>,
        most: usize,
    ) -> impl Future<Output = Result<Vec<Fetched<T>>>> + Send;

    /// Whether there is a row without a value in one of its keys. No page has to have it.
    fn has_gaps(&mut self) -> impl Future<Output = Result<bool>> + Send;
}

/// Reads the rows of a query, page after page.
pub(crate) struct Ordered<Q, T> {
    query: Q,
    /// What the keys are called, for errors.
    names: String,
    /// How many rows a page has.
    page: usize,
    last: Option<Vec<String>>,
    ready: std::vec::IntoIter<Record<T, Vec<String>>>,
    is_over: bool,
}

impl<T: Send, Q: Query<T>> Ordered<Q, T> {
    pub fn new(query: Q, names: &[String], page: u32, after: Option<Vec<String>>) -> Self {
        Ordered {
            query,
            names: names.join(", "),
            page: page as usize,
            last: after,
            ready: vec![].into_iter(),
            is_over: false,
        }
    }

    pub async fn next(&mut self) -> Result<Option<Record<T, Vec<String>>>> {
        loop {
            if let Some((item, key)) = self.ready.next() {
                self.last = Some(key.clone());
                return Ok(Some((item, key)));
            }
            if self.is_over {
                return Ok(None);
            }
            self.turn().await?;
        }
    }

    /// Fetches the next page, and looks at all of it before a row of it is given out. So every start ends at the same place.
    async fn turn(&mut self) -> Result<()> {
        let is_first = self.last.is_none();
        if is_first && self.query.has_gaps().await? {
            return Err(no_place(Q::GAP, &self.names).into());
        }
        // One row more than a page has. It shows whether there are more, and that the last one has a key of its own. The next page begins
        // with it once more.
        let rows = self.query.after(self.last.as_deref(), self.page + 1);
        let rows = rows.await?;
        let is_over = rows.len() <= self.page;
        // A row can have lost its key since.
        if is_over && !is_first && self.query.has_gaps().await? {
            return Err(no_place(Q::GAP, &self.names).into());
        }
        let mut ready = Vec::with_capacity(rows.len());
        for Fetched { item, key, is_same } in rows {
            let key: Option<Vec<String>> = key.into_iter().collect();
            let key = key.ok_or_else(|| no_place(Q::GAP, &self.names))?;
            if is_same {
                return Err(same_key(&self.names, &key).into());
            }
            ready.push((item, key));
        }
        ready.truncate(self.page);
        // Nothing can fail any more. Before this, a call that has failed or was dropped would look like the end to the next one.
        self.is_over = is_over;
        self.ready = ready.into_iter();
        Ok(())
    }
}

fn same_key(names: &str, key: &[String]) -> Error {
    let key = key.join(", ");
    let what = format!(
        "two rows have the same key `{names}`, which is {key}. One of them could get lost, so name another column as well that makes \
         them different, such as the primary key"
    );
    Error::new(ErrorKind::Misuse, what)
}

/// For rows that would be on no page, because nothing comes after them.
fn no_place(gap: &str, names: &str) -> Error {
    let what = format!(
        "there is {gap} (`{names}`), and nobody can say what comes after that. Leave it out in the query, or take another key"
    );
    Error::new(ErrorKind::Misuse, what)
}

pub(crate) fn no_page() -> Error {
    Error::new(ErrorKind::Misuse, "`page(0)` would read nothing")
}

/// Where reading goes on after a row of `rows`: the values of its keys, as the database writes them. So no digit of a number gets lost.
#[cfg(any(feature = "postgres", feature = "mysql"))]
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RowKey(pub(crate) Vec<String>);

#[cfg(any(feature = "postgres", feature = "mysql"))]
impl RowKey {
    /// The value of each key, in the order in which they were named.
    pub fn values(&self) -> &[String] {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use super::super::ahead::tests::impatiently;
    use super::*;
    use std::time::Duration;
    use tokio::time::sleep;

    /// The numbers from 1 to 7. Every call takes its time, and one of several fails.
    struct Numbers {
        calls: usize,
        fails: usize,
    }

    impl Numbers {
        async fn call(&mut self) -> Result<()> {
            sleep(Duration::from_millis(10)).await;
            self.calls += 1;
            match self.calls % self.fails {
                0 => Err("the connection is gone".into()),
                _ => Ok(()),
            }
        }
    }

    impl Query<i64> for Numbers {
        const GAP: &'static str = "a number without a value";

        async fn after(
            &mut self,
            key: Option<&[String]>,
            most: usize,
        ) -> Result<Vec<Fetched<i64>>> {
            self.call().await?;
            let last = key.map_or(0, |key| key[0].parse().unwrap());
            let rows = (last + 1..=7).take(most).map(|n: i64| Fetched {
                item: Ok(n),
                key: vec![Some(n.to_string())],
                is_same: false,
            });
            Ok(rows.collect())
        }

        async fn has_gaps(&mut self) -> Result<bool> {
            self.call().await?;
            Ok(false)
        }
    }

    /// Wherever a call was dropped or has failed, the next one does not take that for the end.
    #[tokio::test(start_paused = true)]
    async fn r35_no_row_gets_lost_if_nobody_waits_for_its_page() {
        for page in 1..=8 {
            for fails in 3..=6 {
                let query = Numbers { calls: 0, fails };
                let mut rows = Ordered::new(query, &["n".into()], page, None);
                let all = impatiently(async || Ok(rows.next().await?.map(|(n, _)| n.unwrap())));
                let all = all.await;
                assert!(all.iter().copied().eq(1..=7), "{all:?}: {page}, {fails}");
            }
        }
    }
}
