//! What a job does to its store, in words.

use crate::step::INSIDE;
use crate::store::{Claim, Counts, Ending, Save, StepId};
use serde_json::Value;
use std::fmt;
use std::sync::Arc;

/// A call with which the job changes something in its store.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct Act {
    pub what: What,
    /// The step that it is about, or the job.
    pub of: Arc<str>,
    /// Which part of the step, if there are several.
    pub part: Option<i32>,
    /// Which chunk, from 1 on. 0 if it is about none.
    pub chunk: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum What {
    /// The start is noted in its run.
    Begun,
    /// The run knows the step now.
    Added,
    /// The same for one with parts, which a function of the job has made.
    Split,
    /// The process comes to a step. If it gets a part of it, `Took` is next.
    Came,
    /// The same if it has had a part of the step before.
    CameAgain,
    Took,
    /// A chunk was read, and the transaction begins in which it is written.
    Written,
    Saved,
    /// It is noted which items go out now.
    Noted,
    /// It is saved what became of items that went out.
    Sent,
    /// A step or a part is done, and this is no chunk.
    Done,
    /// The same for a part with steps of its own.
    DoneInside,
    /// Anything else that is saved about a part.
    HowFar,
    WentOnWithout,
    GaveBack,
    Completed,
    /// The start has ended in another way.
    Ended,
}

impl Act {
    fn of_job(what: What, job: &str) -> Self {
        Act {
            what,
            of: job.into(),
            part: None,
            chunk: 0,
        }
    }

    pub fn begun(job: &str) -> Self {
        Act::of_job(What::Begun, job)
    }

    pub fn ended(job: &str, ending: &Ending) -> Self {
        let what = match ending {
            Ending::Completed(_) => What::Completed,
            _ => What::Ended,
        };
        Act::of_job(what, job)
    }

    pub fn of_step(what: What, at: &StepId) -> Self {
        Act {
            what,
            of: Arc::clone(&at.step),
            part: None,
            chunk: 0,
        }
    }

    pub fn of_part(what: What, claim: &Claim) -> Self {
        Act {
            part: (claim.parts > 1).then_some(claim.part),
            ..Act::of_step(what, &claim.at)
        }
    }

    /// What is saved with a commit. So many chunks of the part were saved before, and perhaps it was noted that the next one goes out.
    pub fn save(claim: &Claim, save: &Save, (chunks, is_noted): (u64, bool)) -> Self {
        let goes_out = |note: &Value| note["maybe"].as_array().is_some_and(|all| !all.is_empty());
        let what = match &save.position {
            Some(_) if is_noted => What::Sent,
            Some(_) => What::Saved,
            None if save.done && save.inside.is_some() => What::DoneInside,
            None if save.done => What::Done,
            // Of a few items of a chunk it can be known before the others.
            None if save.counts != Counts::default() => What::Sent,
            None if save.sending.as_ref().is_some_and(goes_out) => What::Noted,
            None => What::HowFar,
        };
        let has_chunk = [What::Saved, What::Sent, What::Noted].contains(&what);
        Act {
            chunk: if has_chunk { chunks + 1 } else { 0 },
            ..Act::of_part(what, claim)
        }
    }

    /// Whether a function that has begun with the other one does not work any more: the job does this for the same part, or for a step
    /// inside of it.
    pub fn is_after(&self, other: &Act) -> bool {
        let part = other.part.unwrap_or(0);
        let within = format!("{}[{part}]{INSIDE}", other.of);
        (&self.of, self.part) == (&other.of, other.part) || self.of.starts_with(&within)
    }

    /// The name of the step without the numbers of the parts that it is inside of: `files > load` for `files[3] > load`.
    pub fn without_numbers(&self) -> String {
        let mut names: Vec<_> = self.of.split(INSIDE).collect();
        let around = names.len() - 1;
        for name in &mut names[..around] {
            *name = name.rsplit_once('[').map_or(*name, |(step, _)| step);
        }
        names.join(INSIDE)
    }

    /// The step, the part or the chunk.
    pub fn place(&self) -> String {
        let step = format!("`{}`", self.of);
        let part = match self.part {
            Some(part) => format!("part {part} of {step}"),
            None => step,
        };
        match self.chunk {
            0 => part,
            chunk => format!("the {} chunk of {part}", ordinal(chunk)),
        }
    }

    /// What a function of the job does that has begun with this, as it is said behind "while".
    pub fn goes_on(&self) -> String {
        match self.what {
            What::Noted => format!("{} was going out", self.place()),
            _ => format!("the function of {} was at work", self.place()),
        }
    }
}

/// As it is said behind "right before" and "right after".
impl fmt::Display for Act {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let place = self.place();
        match self.what {
            What::Begun => write!(f, "the run of {place} was begun"),
            What::Added => write!(f, "{place} was added to the run"),
            What::Split => write!(f, "{place} was split into its parts"),
            What::Came | What::Took => write!(f, "{place} was begun"),
            What::CameAgain => write!(f, "another part of {place} was begun"),
            What::Written => write!(f, "{place} was written"),
            What::Saved => write!(f, "{place} was saved"),
            What::Noted => write!(f, "it was noted that {place} goes out"),
            What::Sent => write!(f, "it was saved that {place} went out"),
            What::Done | What::DoneInside => write!(f, "{place} was saved as done"),
            What::HowFar => write!(f, "it was saved how far {place} has come"),
            What::WentOnWithout => write!(f, "it was noted that the job goes on without {place}"),
            What::GaveBack => write!(f, "{place} was given back"),
            What::Completed => write!(f, "the run of {place} was completed"),
            What::Ended => write!(f, "the end of the start was noted"),
        }
    }
}

/// `1st`, `2nd`, `3rd`, `4th`.
pub(super) fn ordinal(number: u64) -> String {
    let end = match (number % 100, number % 10) {
        (11..=13, _) => "th",
        (_, 1) => "st",
        (_, 2) => "nd",
        (_, 3) => "rd",
        _ => "th",
    };
    format!("{number}{end}")
}
