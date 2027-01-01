//! When an item is tried again that has failed, and for how long (R19, R21).

use crate::error::{BoxError, Error, bad};
use crate::held::Held;
use crate::shared::{Patience, Pause, Pauses};
use std::fmt;
use std::time::Duration;
use tokio::time::Instant;

/// An item that has had all the tries it may have.
#[derive(Debug)]
struct Tried(u32, BoxError);

impl fmt::Display for Tried {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "it was tried {} times", self.0)
    }
}

impl std::error::Error for Tried {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&*self.1)
    }
}

/// From now on the item is to blame for its error, although that passes.
pub(super) fn tried(times: u32, error: BoxError) -> BoxError {
    match times {
        1 => bad(error),
        _ => bad(Tried(times, error)),
    }
}

/// How an item is tried again, and how often it was tried by now.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum Again {
    /// After a short pause, because the database says that the error passes, for as long as the step has time.
    Soon(u32),
    /// After one of the other pauses, for as long as the step has time.
    Later(u32),
    /// The same, however long it takes, because the number of tries is limited.
    Counted(u32),
}

impl Again {
    /// How long the pause before that is, at least.
    pub(super) fn pause(self, pauses: Pauses) -> Duration {
        match self {
            Again::Soon(times) => Pauses::quick(times),
            Again::Later(times) | Again::Counted(times) => pauses.after(times),
        }
    }
}

/// How often an item has failed with an error that passes. Each of these counts by itself.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct Failures {
    /// It could not be read.
    pub(super) read: u32,
    /// A function that works on it, or that sends it.
    pub(super) work: u32,
    /// An error of the database, whoever has met it. That says nothing about the item, so it is none of its tries.
    database: u32,
    /// Since when it fails.
    pub(super) since: Option<Instant>,
}

/// Where an item has failed.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum Place {
    Read,
    Work,
    Database,
}

impl Failures {
    /// Takes note of one more. Says how the item is tried again, or how often it was if this was the last of its `tries`.
    pub(super) fn add(&mut self, place: Place, tries: Option<u32>) -> Result<Again, u32> {
        self.since.get_or_insert_with(Instant::now);
        let times = match place {
            Place::Read => &mut self.read,
            Place::Work => &mut self.work,
            Place::Database => &mut self.database,
        };
        *times = times.saturating_add(1);
        match tries {
            _ if place == Place::Database => Ok(Again::Soon(*times)),
            None => Ok(Again::Later(*times)),
            Some(tries) if *times < tries => Ok(Again::Counted(*times)),
            Some(_) => Err(*times),
        }
    }
}

/// What has failed in a round and is tried again. For each way to wait there is the first error, how often one of the items was
/// tried, and since when one of them fails.
#[derive(Default)]
pub(super) struct Failed([Option<(Error, u32, Instant)>; 3]);

impl Failed {
    pub(super) fn add(&mut self, error: Error, again: Again, since: Option<Instant>) {
        let (way, times) = match again {
            Again::Soon(times) => (0, times),
            Again::Later(times) => (1, times),
            Again::Counted(times) => (2, times),
        };
        let since = since.unwrap_or_else(Instant::now);
        match &mut self.0[way] {
            Some((_, most, first)) => (*most, *first) = (times.max(*most), since.min(*first)),
            none => *none = Some((error, times, since)),
        }
    }
}

/// For how long the items of a chunk are tried again.
pub(super) struct Waiting<'a> {
    timed: Patience<'a>,
    /// For those whose tries are counted, and not the time.
    counted: Patience<'a>,
}

impl<'a> Waiting<'a> {
    pub(super) fn new<Tx: Send + 'static>(held: &'a Held<Tx>) -> Self {
        Waiting {
            timed: held.patience(),
            counted: held.patience().lasting(Duration::MAX),
        }
    }

    /// Something got further, so the time begins anew.
    pub(super) fn goes_on(&mut self) {
        self.timed.goes_on();
    }

    /// How long to wait before all of these are tried again. An error if one of them is not.
    pub(super) fn pause(&mut self, failed: Failed) -> Result<Option<Pause<'a>>, Error> {
        let mut longest = None;
        for (way, failed) in failed.0.into_iter().enumerate() {
            let Some((error, times, since)) = failed else {
                continue;
            };
            let patience = match way {
                2 => &mut self.counted,
                _ => &mut self.timed,
            };
            let pause = patience.of(since).after(times).next(error)?;
            longest = Some(pause.or_longer(longest));
        }
        Ok(longest)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reading_an_item_working_on_it_and_the_database_are_counted_by_themselves() {
        let mut failures = Failures::default();
        let mut add = |place, tries| failures.add(place, tries);
        assert_eq!(add(Place::Read, Some(2)), Ok(Again::Counted(1)));
        assert_eq!(add(Place::Work, Some(2)), Ok(Again::Counted(1)));
        for times in 1..=5 {
            assert_eq!(add(Place::Database, Some(2)), Ok(Again::Soon(times)));
        }
        assert_eq!(add(Place::Read, Some(2)), Err(2));
        assert_eq!(add(Place::Work, None), Ok(Again::Later(2)));
        assert_eq!(add(Place::Work, Some(3)), Err(3));
    }
}
