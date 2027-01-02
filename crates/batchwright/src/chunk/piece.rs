//! What goes out together, and what has become of the records before that.

use super::flow::TooMany;
use super::tries::{Again, Failures};
use crate::error::{BoxError, Error};
use crate::store::Reject;
use std::fmt;

/// What is read for one transaction, or for one call of the sending function.
pub(super) struct Chunk<O, K> {
    /// The position of each record.
    pub(super) places: Vec<K>,
    /// What is kept of each record if it is set aside. Nothing at all if the step does not keep them.
    pub(super) texts: Vec<Option<String>>,
    pub(super) items: Vec<O>,
    /// Which of the records each item was.
    pub(super) of: Vec<usize>,
    /// What is recorded instead of being an item.
    pub(super) rejects: Vec<Bad>,
    /// Whether the source has no more.
    pub(super) done: bool,
    /// Whether the items may have been sent before.
    pub(super) again: bool,
    /// Whether the database would refuse it. It has done so with all of this and what was in front of it, and that is written by now.
    pub(super) is_refused: bool,
    /// The step ends in front of its first record, and this is the error. It has nothing else.
    pub(super) failed: Option<Error>,
}

/// A record that is recorded instead of being an item.
pub(super) struct Bad {
    /// Which of the records of its chunk it is.
    pub(super) at: usize,
    pub(super) reject: Reject,
    /// What went wrong, as the job has said it. An item in doubt has none.
    pub(super) error: Option<BoxError>,
}

/// A record that was read and has not gone out yet.
pub(super) struct Row<I, T, O, K> {
    pub(super) place: K,
    /// Whether it may have been sent before.
    pub(super) again: bool,
    /// What is kept of it if it is set aside.
    pub(super) text: Option<String>,
    pub(super) failures: Failures,
    pub(super) state: State<I, T, O>,
}

/// How far the functions of the job have come with a record.
pub(super) enum State<I, T, O> {
    /// It waits for them.
    Waits(I),
    /// They work on it.
    Works,
    /// Something has failed with an error that passes, and the item is gone. So it has to be read once more. This is the error, until
    /// somebody has waited because of it.
    Failed(Option<Error>, Again),
    /// Only the function for the whole chunk is left.
    Turned(T),
    /// They are done with it. Without an item it was left out.
    Ready(Option<O>),
    /// They cannot do anything with it, and it is no use to try again. If the item is to blame, this is the kind of its record.
    Bad(&'static str, BoxError),
    /// Nothing is to be done with it any more, see [`Flow::settled`](super::flow::Flow::settled).
    Settled,
}

impl<I, T, O, K> Row<I, T, O, K> {
    /// Whether the functions still have to do something before it can go out.
    pub(super) fn is_open(&self) -> bool {
        use State::{Failed, Waits, Works};
        matches!(self.state, Waits(_) | Works | Failed(..))
    }

    /// Whether it has to be read once more, and somebody has waited since it failed.
    pub(super) fn has_waited(&self) -> bool {
        matches!(self.state, State::Failed(None, _))
    }
}

/// Why a chunk is not saved although its function has returned.
#[derive(Debug)]
pub(super) enum Cut {
    /// The step ends with this, and nothing is written any more.
    Now(Error),
    /// The same once everything before this record is written.
    At(usize, Error),
    /// The same in front of a record that was set aside before and is too many now, or that is a good one.
    TooMany(usize, TooMany),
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
            texts: vec![],
            items: vec![],
            of: vec![],
            rejects: vec![],
            done: false,
            again: false,
            is_refused: false,
            failed: None,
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

    /// Records the one that is read next, instead of making it an item.
    pub(super) fn record(&mut self, reject: Reject, error: Option<BoxError>) {
        let at = self.places.len();
        self.rejects.push(Bad { at, reject, error });
    }

    /// The records that count towards the limit, in the order of reading.
    pub(super) fn bad(&self) -> Vec<usize> {
        let bad = self.rejects.iter().filter(|bad| bad.counts());
        bad.map(|bad| bad.at).collect()
    }

    /// What is kept of a record.
    pub(super) fn text(&self, at: usize) -> Option<String> {
        self.texts.get(at).cloned().flatten()
    }

    /// Puts what was read next behind it.
    pub(super) fn append(&mut self, next: Self) {
        let before = self.places.len();
        self.places.extend(next.places);
        self.texts.extend(next.texts);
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
        let texts = from.min(self.texts.len());
        let mut rest = Chunk {
            places: self.places.split_off(from),
            texts: self.texts.split_off(texts),
            items: self.items.split_off(items),
            of: self.of.split_off(items),
            rejects: self.rejects.split_off(rejects),
            done: std::mem::take(&mut self.done),
            again: self.again,
            is_refused: false,
            failed: None,
        };
        rest.of.iter_mut().for_each(|at| *at -= from);
        rest.rejects.iter_mut().for_each(|bad| bad.at -= from);
        rest
    }
}
