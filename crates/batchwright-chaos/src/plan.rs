//! What happens in a case. All of it comes from the seed, so that a case can be repeated. Only how
//! the processes overtake each other is different every time.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Numbers that depend on the seed only (splitmix64).
pub struct Dice(u64);

impl Dice {
    pub fn new(seed: u64) -> Self {
        Dice(seed)
    }

    /// One of the numbers from `from` to `to`, both included.
    pub fn roll(&mut self, from: u64, to: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        from + (z ^ (z >> 31)) % (to - from + 1)
    }

    pub fn one_of<T: Copy>(&mut self, all: &[T]) -> T {
        all[self.roll(0, all.len() as u64 - 1) as usize]
    }

    fn percent(&mut self, chance: u64) -> bool {
        self.roll(1, 100) <= chance
    }
}

/// Every table of a job has an id and a number.
pub type Row = (i64, i64);

/// How many rows the table has that all cases read from.
pub const SOURCE_ROWS: i64 = 3000;

/// The number of a row in the source.
pub fn number(id: i64) -> i64 {
    id * 7 % 1000
}

/// The number that the database refuses.
pub const REFUSED: i64 = -1;

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub enum Kind {
    /// Rows of a file or a table are written in chunks. A `.tx` step sums them up.
    Load { file: bool },
    /// Many parts for many processes. Some of them have steps of their own.
    Parts,
    /// Rows are sent to a receiver outside of the transaction.
    Send {
        resend: bool,
        /// The receiver is a table. If not, it is the parent process.
        table: bool,
        then: bool,
    },
    /// Steps that work with what the one before returned.
    Steps,
}

/// Where the rows of [`Kind::Load`] and [`Kind::Parts`] go that are written in chunks.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub enum Into {
    Table,
    /// Each part has a file of its own.
    File,
    /// The same with gzip.
    Packed,
}

/// What a process has to know about its case.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Case {
    /// The key of the run. The names of its tables begin with it.
    pub name: String,
    pub seed: u64,
    pub kind: Kind,
    /// How many rows are read. For [`Kind::Steps`], how many steps there are.
    pub rows: i64,
    pub parts: i64,
    /// Whether the table for the rows refuses an id that is there already.
    pub unique: bool,
    /// In milliseconds.
    pub lease: u64,
    /// Whether the functions that write and send have a result for each row.
    pub each: bool,
    pub into: Into,
}

/// What is different in each process of a case, as after a new release.
pub struct Manner {
    pub threads: bool,
    pub chunk: usize,
    pub at_once: usize,
    pub parts_at_once: usize,
    /// How long the functions of the job take, in milliseconds.
    pub pause: u64,
    /// When sending goes wrong by itself, and how.
    pub trouble: Option<(u32, Trouble)>,
    /// How many records are read ahead, in a task of their own. 0 if they are read when it is their turn.
    pub ahead: usize,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Trouble {
    NotSent,
    NoAnswer,
}

/// How a part of [`Kind::Parts`] is worked on.
pub enum Way {
    /// Its rows are written in chunks.
    Chunks,
    /// It has steps of its own.
    Steps,
    /// Everything is written in one transaction.
    AtOnce,
}

/// What has to become of a row.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Fate {
    /// It is written or sent with this number.
    Goes(i64),
    LeftOut,
    /// It is set aside. The kind is the one in the table of rejects.
    Bad(&'static str),
}

impl Case {
    pub fn fate(&self, id: i64) -> Fate {
        let sends = matches!(self.kind, Kind::Send { .. });
        match id {
            _ if self.kind == (Kind::Load { file: true }) && id % 83 == 2 => Fate::Bad("read"),
            _ if id % 97 == 5 => Fate::Bad("work"),
            // No file refuses a row.
            _ if id % 89 == 3 && self.into != Into::Table => Fate::Bad("work"),
            _ if id % 89 == 3 && !sends => Fate::Bad("write"),
            _ if id % 10 == 0 => Fate::LeftOut,
            _ => Fate::Goes(number(id) * 2),
        }
    }

    /// Then sending fails together with the connection to the database.
    pub fn sends_to_table(&self) -> bool {
        matches!(self.kind, Kind::Send { table: true, .. })
    }

    pub fn table(&self, name: &str) -> String {
        format!("{}_{name}", self.name)
    }

    /// Whether the rows of this part go into a file.
    pub fn has_file(&self, part: i64) -> bool {
        let is_at_once = self.kind == Kind::Parts && matches!(self.way(part), Way::AtOnce);
        self.into != Into::Table && !is_at_once
    }

    /// What the file of a part is called, if its rows go into one.
    pub fn file_of(&self, part: i64) -> String {
        format!("{}-{part}.rows", self.name)
    }

    /// `who` counts the processes in the order they are started.
    pub fn manner(&self, who: usize) -> Manner {
        let dice = &mut Dice::new(self.seed ^ (who as u64 + 1) << 32);
        Manner {
            threads: dice.percent(70),
            chunk: dice.one_of(&[7, 20, 50, 100, 200]),
            at_once: dice.one_of(&[1, 4, 16]),
            parts_at_once: dice.one_of(&[1, 2, 3]),
            pause: dice.roll(0, 4),
            trouble: dice.percent(20).then(|| {
                let trouble = dice.one_of(&[Trouble::NotSent, Trouble::NoAnswer]);
                (dice.roll(1, 6) as u32, trouble)
            }),
            ahead: dice.one_of(&[0, 0, 1, 30, 1000]),
        }
    }

    pub fn way(&self, part: i64) -> Way {
        match part % 4 {
            _ if self.parts == 1 => Way::Steps,
            0 | 1 => Way::Chunks,
            2 => Way::Steps,
            _ => Way::AtOnce,
        }
    }

    /// The rows of each part: after the first number, up to the second one.
    pub fn ranges(&self) -> Vec<(i64, i64)> {
        let cut = |part| self.rows * part / self.parts;
        (0..self.parts)
            .map(|part| (cut(part), cut(part + 1)))
            .collect()
    }
}

/// What the processes of a case suffer from.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Harm {
    /// The processes only have each other.
    Nothing,
    Kill,
    /// There is only one process at a time, and each is killed after it has saved something.
    OneByOne,
    Freeze,
    Cut,
    End,
    Silence,
    Everything,
}

pub struct Plan {
    pub case: Case,
    pub harm: Harm,
    /// How many processes work at the same time.
    pub processes: usize,
    /// What happens to the processes, in the order they are started. Nothing happens to those that
    /// come after the last one here.
    pub lives: Vec<Life>,
}

#[derive(Debug, Clone, Default)]
pub struct Life {
    /// How long to wait before the process is started, in milliseconds.
    pub pause: u64,
    /// They happen one after another.
    pub faults: Vec<Fault>,
    /// What happens to its n-th commit on the way to the database.
    pub cuts: BTreeMap<u32, Cut>,
}

#[derive(Debug, Clone, Copy)]
pub struct Fault {
    pub when: When,
    pub what: What,
}

#[derive(Debug, Clone, Copy)]
pub enum When {
    /// So many milliseconds after the process was started.
    After(u64),
    /// When the process does this for the n-th time, and so many microseconds later. The names are
    /// those in its log.
    At(&'static str, u32, u64),
}

#[derive(Debug, Clone, Copy)]
pub enum What {
    Kill,
    /// The process stands still for so many milliseconds.
    Freeze(u64),
    /// The database ends all connections of the process.
    End,
    /// The database ends the connections of everybody, also those of the other cases.
    EndAll,
    /// Nothing gets through for so many milliseconds. Then everything arrives.
    Silence(u64),
    /// Nothing ever gets through again on the connections that are open now. New ones work.
    Deaf,
    /// As before, but the database still hears the process and does what it asks for.
    Mute,
    /// The connections break, and there are no new ones for so many milliseconds.
    Away(u64),
}

/// What can happen to a commit.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Cut {
    /// The connection is lost, and the commit with it.
    Before,
    /// As before, and a connection that is made after this is accepted but never gets an answer.
    Stall,
    /// The database commits, and then the connection is lost.
    After,
    /// The connection is lost, and the commit arrives so many milliseconds later.
    Late(u64),
    /// The database commits, and nothing ever comes back on this connection.
    Mute,
    /// Nothing gets through any more, beginning with the commit. The connection stays open, so the
    /// database waits for it.
    Deaf,
}

impl Plan {
    /// `tag` keeps the tables apart if the same seed is used again.
    ///
    /// The seed goes through all kinds of jobs and harm in turn: `seed % 4` is the kind of job and
    /// `seed / 4 % 7` the harm.
    pub fn new(seed: u64, tag: &str) -> Self {
        let dice = &mut Dice::new(seed);
        let kind = match seed % 4 {
            0 => Kind::Load {
                file: dice.percent(50),
            },
            1 => Kind::Parts,
            2 => Kind::Send {
                resend: dice.percent(50),
                table: dice.percent(50),
                then: dice.percent(70),
            },
            _ => Kind::Steps,
        };
        let harm = [
            Harm::Nothing,
            Harm::Kill,
            Harm::Freeze,
            Harm::Cut,
            Harm::End,
            Harm::Silence,
            Harm::Everything,
        ][(seed / 4 % 7) as usize];
        let (rows, parts, processes) = match kind {
            Kind::Load { .. } => (dice.roll(500, 2500), 1, dice.roll(2, 3)),
            Kind::Parts => (dice.roll(1000, 3000), dice.roll(6, 16), dice.roll(3, 5)),
            Kind::Send { .. } => (dice.roll(200, 900), dice.roll(1, 5), dice.roll(2, 4)),
            Kind::Steps => (dice.roll(10, 40), 1, dice.roll(2, 3)),
        };
        let case = Case {
            name: format!("c{seed}_{tag}"),
            seed,
            kind,
            rows: rows as i64,
            parts: parts as i64,
            unique: dice.percent(50),
            lease: dice.roll(1000, 2000),
            // With dice of its own, so that the seeds of earlier findings still mean the same.
            each: Dice::new(!seed).percent(50),
            into: into(seed, kind),
        };
        if kind == Kind::Parts && harm == Harm::Kill && dice.percent(40) {
            return Plan::one_by_one(case, dice);
        }
        let together = dice.percent(50);
        let mut lives: Vec<_> = (0..dice.roll(3, 7))
            .map(|_| life(dice, harm, &case))
            .collect();
        if together {
            lives.iter_mut().for_each(|life| life.pause = 0);
        }
        Plan {
            case,
            harm,
            processes: processes as usize,
            lives,
        }
    }

    /// The only part has steps inside, and it loses many owners in a row.
    fn one_by_one(mut case: Case, dice: &mut Dice) -> Self {
        (case.rows, case.parts, case.lease) = (SOURCE_ROWS, 1, 1000);
        let mut life = || {
            let when = When::At("commit", dice.roll(2, 4) as u32, dice.roll(0, 3000));
            let what = What::Kill;
            Life {
                faults: vec![Fault { when, what }],
                ..Life::default()
            }
        };
        Plan {
            lives: (0..12).map(|_| life()).collect(),
            case,
            harm: Harm::OneByOne,
            processes: 1,
        }
    }

    /// Whether the processes reach the database through a relay.
    pub fn relayed(&self) -> bool {
        matches!(self.harm, Harm::Cut | Harm::Silence | Harm::Everything)
    }
}

/// Half of the jobs that could write a file do so. These dice are their own as well.
fn into(seed: u64, kind: Kind) -> Into {
    match (kind, Dice::new(seed.rotate_left(32)).roll(1, 4)) {
        (Kind::Load { .. } | Kind::Parts, 1) => Into::File,
        (Kind::Load { .. } | Kind::Parts, 2) => Into::Packed,
        _ => Into::Table,
    }
}

fn life(dice: &mut Dice, harm: Harm, case: &Case) -> Life {
    let mut life = Life {
        pause: dice.roll(0, 300),
        ..Life::default()
    };
    let harms = match harm {
        Harm::Nothing => return life,
        Harm::Kill | Harm::OneByOne => vec![Harm::Kill],
        Harm::Everything => (0..dice.roll(1, 3))
            .map(|_| {
                dice.one_of(&[
                    Harm::Kill,
                    Harm::Freeze,
                    Harm::Cut,
                    Harm::End,
                    Harm::Silence,
                ])
            })
            .collect(),
        other => {
            let mut all = vec![other; dice.roll(1, 3) as usize];
            all.extend(dice.percent(40).then_some(Harm::Kill));
            all
        }
    };
    for harm in harms {
        // Long enough that the part goes to another process, most of the time.
        let long = dice.roll(case.lease / 2, case.lease * 5 / 2);
        let what = match harm {
            Harm::Freeze => What::Freeze(long),
            Harm::End if dice.percent(10) => What::EndAll,
            Harm::End => What::End,
            Harm::Silence => match dice.roll(1, 6) {
                1 => What::Deaf,
                2 => What::Mute,
                3 | 4 => What::Away(long),
                _ => What::Silence(long),
            },
            Harm::Cut => {
                for _ in 0..dice.roll(1, 3) {
                    let cut = match dice.roll(1, 10) {
                        1 => Cut::Before,
                        2 => Cut::Stall,
                        3 => Cut::Deaf,
                        4..=6 => Cut::After,
                        7..=9 => Cut::Late(dice.roll(0, case.lease * 3 / 2)),
                        _ => Cut::Mute,
                    };
                    life.cuts.insert(dice.roll(1, 12) as u32, cut);
                }
                continue;
            }
            _ => What::Kill,
        };
        let when = when(dice, case.kind);
        life.faults.push(Fault { when, what });
    }
    life
}

fn when(dice: &mut Dice, kind: Kind) -> When {
    if dice.percent(30) {
        return When::After(dice.roll(0, 1500));
    }
    let own: &[_] = match kind {
        Kind::Load { .. } => &["write"],
        Kind::Parts => &["splitting", "write", "write", "run"],
        Kind::Send { .. } => &["splitting", "send", "send", "send"],
        Kind::Steps => &["write", "run"],
    };
    let point = match dice.roll(1, 10) {
        1..=5 => dice.one_of(own),
        6..=8 => "commit",
        _ => dice.one_of(&["open", "take", "split", "begin", "settle", "finish"]),
    };
    let (turn, later) = match point {
        // This takes a while, see `jobs.rs`.
        "splitting" => (1, dice.roll(0, 25_000)),
        "open" | "split" | "settle" | "finish" => (1, dice.roll(0, 3000)),
        "take" => (dice.roll(1, 3) as u32, dice.roll(0, 3000)),
        _ => (dice.roll(1, 10) as u32, dice.roll(0, 3000)),
    };
    When::At(point, turn, later)
}
