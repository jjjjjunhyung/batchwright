//! What is read for one transaction, and what has become of its records so far.

use super::flow::Limit;
use crate::error::{BoxError, Error, Result};
use crate::store::Reject;
use serde::Serialize;
use std::collections::VecDeque;
use std::fmt;

/// What is read for one transaction.
pub(super) struct Chunk<O, K> {
    /// The position of each record.
    pub(super) places: Vec<K>,
    pub(super) items: Vec<O>,
    /// Which of the records each item was.
    pub(super) of: Vec<usize>,
    /// What is recorded instead of being an item.
    pub(super) rejects: Vec<Bad>,
    /// Whether the source has no more.
    pub(super) done: bool,
    /// Whether the items may have been sent before.
    pub(super) again: bool,
    /// Its first record is one too many, and this is the error about it. It has nothing else.
    pub(super) failed: Option<Error>,
    /// What became of the records behind these in a try before, in which one had a passing error.
    pub(super) ahead: VecDeque<(K, Turned<O>)>,
}

/// A record that is recorded instead of being an item.
pub(super) struct Bad {
    /// Which of the records of its chunk it is.
    pub(super) at: usize,
    pub(super) reject: Reject,
    /// What went wrong, as the job has said it. An item in doubt has none.
    pub(super) error: Option<BoxError>,
}

/// How far a function has come with an item.
pub(super) enum Turned<O> {
    /// It has returned.
    Done(Result<Option<O>, (&'static str, BoxError)>),
    /// It has failed with an error that passes, so many times by now. That is the last one, unless it was not tried again.
    Again(Failures, Option<(u32, BoxError)>),
    /// Nothing is to be done with it any more, see [`Flow::settled`](super::flow::Flow::settled).
    Settled,
}

/// How often an item has failed with an error that passes. It counts by itself whether it cannot be read or its function fails.
#[derive(Clone, Copy, Default)]
pub(super) struct Failures {
    pub(super) read: u32,
    pub(super) work: u32,
}

/// Why a chunk is not saved although its function has returned.
#[derive(Debug)]
pub(super) enum Cut {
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
    pub(super) fn failed(error: Error) -> Self {
        Chunk {
            failed: Some(error),
            ..Chunk::default()
        }
    }

    /// How many records there are with which nothing has to be done again.
    pub(super) fn known(&self) -> usize {
        let ahead = self.ahead.iter();
        let done = ahead.filter(|(_, turned)| matches!(turned, Turned::Done(_)));
        self.places.len() + done.count()
    }

    /// Records the one that is read next, instead of making it an item.
    pub(super) fn record(&mut self, reject: Reject, error: Option<BoxError>) {
        let at = self.places.len();
        self.rejects.push(Bad { at, reject, error });
    }

    /// Puts what was read next behind it.
    pub(super) fn append(&mut self, next: Self) {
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
    pub(super) fn split(&mut self, from: usize) -> Self {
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
    pub(super) fn name(&self) -> String {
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
