//! What the parent and its processes tell each other.

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::PathBuf;
use std::time::Duration;

/// The name of the job. There is one run of it in each database.
pub const JOB: &str = "upgrade";
/// The key of this run.
pub const KEY: &str = "1";

/// How long a process counts as alive. It is the shortest time there is, because whoever comes after a dead one waits for it.
pub const LEASE: Duration = Duration::from_secs(1);

/// The version of the crate that somebody works with.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum By {
    /// The published one.
    Old,
    /// The one of this repository.
    New,
}

impl By {
    /// The other one.
    pub fn other(self) -> Self {
        match self {
            By::Old => By::New,
            By::New => By::Old,
        }
    }
}

/// A database that is only for one case.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Place {
    /// The address of the server.
    pub server: String,
    /// The name of the database. In MongoDB the connections of the processes are called the same.
    pub database: String,
}

impl Place {
    /// Whether it is one of MongoDB. If not, it is one of PostgreSQL.
    pub fn is_mongodb(&self) -> bool {
        self.server.starts_with("mongodb")
    }
}

/// What the parent tells a process, as its only argument.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Work {
    /// Where the run is.
    pub place: Place,
    /// Which version of the crate does the work.
    pub by: By,
    /// Where the files are.
    pub folder: PathBuf,
    /// The parameter of the run. A start with another one is refused (R3).
    pub day: String,
    /// Whether it brings the tables up to date first, as most programs do.
    pub prepares: bool,
    /// Whether its program is the one in which a step has another name.
    pub is_renamed: bool,
    /// Whether it wants to work alone (R2).
    pub is_alone: bool,
    /// How it works.
    pub manner: Manner,
}

/// What is different in each process, as after a new release. It changes nothing about what is done.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct Manner {
    /// Whether the process has more than one thread.
    pub threads: bool,
    /// How many items there are in a chunk.
    pub chunk: usize,
    /// On how many items it works at the same time.
    pub at_once: usize,
    /// On how many parts it works at the same time.
    pub parts: usize,
    /// How long the functions of the job take, in milliseconds.
    pub pause: u64,
}

/// What a process says while it works, one line for each.
#[derive(Debug, Clone, PartialEq)]
pub enum Said {
    /// It has come to this point.
    At(String),
    /// It has done something outside of a transaction. `again` is what the engine has told it.
    Ran {
        /// What it was.
        what: String,
        /// Whether it may have been done before.
        again: bool,
    },
    /// It has sent these items of a step. Nobody can take that back.
    Sent {
        /// The step.
        step: String,
        /// Whether they may have been sent before.
        again: bool,
        /// Their numbers.
        ids: Vec<i64>,
    },
    /// It has stood still for so long that others may think that it is dead. The machine can have too much to do.
    HeldUp,
    /// It is at its end.
    Told(Told),
}

impl Said {
    /// Reads a line.
    pub fn read(line: &str) -> Option<Said> {
        let (kind, rest) = line.split_once(' ')?;
        let mut words = rest.split(' ');
        let mut word = || words.next();
        Some(match kind {
            "at" => Said::At(rest.into()),
            "ran" => Said::Ran {
                again: word()?.parse().ok()?,
                what: words.collect::<Vec<_>>().join(" "),
            },
            "sent" => Said::Sent {
                again: word()?.parse().ok()?,
                step: word()?.into(),
                ids: words.map(str::parse).collect::<Result<_, _>>().ok()?,
            },
            "held" => Said::HeldUp,
            "told" => Said::Told(serde_json::from_str(rest).ok()?),
            _ => return None,
        })
    }

    /// Writes it down for the parent, which may be waiting for it to kill this process.
    pub fn say(&self) {
        match self {
            Said::At(point) => println!("at {point}"),
            Said::Ran { what, again } => println!("ran {again} {what}"),
            Said::Sent { step, again, ids } => {
                let ids: Vec<_> = ids.iter().map(i64::to_string).collect();
                println!("sent {again} {step} {}", ids.join(" "));
            }
            Said::HeldUp => println!("held up"),
            Said::Told(told) => {
                println!("told {}", serde_json::to_string(told).expect("no odd keys"));
            }
        }
    }
}

/// How a start ended.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Told {
    /// The run is completed.
    Completed {
        /// What the job returned.
        value: Value,
        /// Whether that was before this start.
        already: bool,
    },
    /// It ended with an error.
    Failed {
        /// The kind of the error, if the engine has made it.
        kind: String,
        /// The error with all that caused it.
        error: String,
    },
}

/// What an operator does.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Call {
    /// Makes the tables, or brings them up to date.
    Prepare,
    /// Asks all starts that are at work to stop.
    Stop,
    /// Lets parts that were given up be taken again.
    Unblock,
    /// Gives the run up.
    Abandon,
    /// Begins it anew.
    Again,
    /// Deletes all runs that have ended.
    Delete,
}

/// What an operator sees of the only run.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Look {
    /// `open`, `completed` or `abandoned`.
    pub state: String,
    /// Whether somebody has started it since it was made or begun anew. The first one brings the parameters.
    pub has_begun: bool,
    /// What the job returned.
    pub value: Option<Value>,
    /// The steps with the number of their parts, how many of these are done, and what became of the items: how many were read,
    /// written, set aside, and are in doubt.
    pub steps: Vec<(String, u64, u64, [u64; 4])>,
    /// The items that were set aside: the step, the part, where the item was read, and the kind. Both versions have a type of their own for the
    /// number of a part.
    pub rejects: Vec<(String, i64, Value, String)>,
}
