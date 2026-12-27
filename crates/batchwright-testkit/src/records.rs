//! A source of numbers for what [`Process::numbers`](crate::process::Process::numbers) cannot do:
//! some of its records cannot be read, and they can come in any order.

use batchwright::{Reader, Record, Result, Source};
use serde_json::Value;
use std::sync::Arc;

/// Numbers in the order they were written down. Made by [`records`].
///
/// The position of a record is its number. A position that is not there any more is an error,
/// because nobody can say what comes after it.
#[derive(Debug, Clone)]
pub struct Records {
    all: Arc<[i64]>,
    broken: Arc<[i64]>,
}

/// A source of these numbers, in this order.
pub fn records(all: impl IntoIterator<Item = i64>) -> Records {
    Records {
        all: all.into_iter().collect(),
        broken: Arc::default(),
    }
}

impl Records {
    /// The records with these numbers cannot be read.
    pub fn broken(mut self, numbers: impl IntoIterator<Item = i64>) -> Self {
        self.broken = numbers.into_iter().collect();
        self
    }
}

impl Source for Records {
    type Item = i64;
    type Position = i64;
    type Reader = RecordsReader;

    async fn describe(&self) -> Result<Value> {
        Ok("records".into())
    }

    async fn open(&self, after: Option<i64>) -> Result<RecordsReader> {
        let mut rest = self.all.to_vec();
        if let Some(after) = after {
            let last = rest.iter().position(|n| *n == after);
            let last = last.ok_or_else(|| format!("there is no record {after}"))?;
            rest.drain(..=last);
        }
        Ok(RecordsReader {
            rest: rest.into_iter(),
            broken: self.broken.clone(),
        })
    }
}

/// Reads [`Records`].
#[derive(Debug)]
pub struct RecordsReader {
    rest: std::vec::IntoIter<i64>,
    broken: Arc<[i64]>,
}

impl Reader for RecordsReader {
    type Item = i64;
    type Position = i64;

    async fn next(&mut self) -> Result<Option<Record<i64, i64>>> {
        let next = self.rest.next().map(|n| {
            let broken = self.broken.contains(&n);
            let record = (!broken).then_some(n);
            (
                record.ok_or_else(|| format!("the record {n} is broken").into()),
                n,
            )
        });
        Ok(next)
    }
}
