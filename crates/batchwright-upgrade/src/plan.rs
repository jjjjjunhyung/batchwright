//! What happens in a case. All of it comes from the seed, so that a case can be repeated. Only how the processes overtake each
//! other is different every time.

use crate::work::{By, Manner};

/// Numbers that depend on the seed only (splitmix64).
pub struct Dice(u64);

impl Dice {
    /// Each seed has numbers of its own.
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

    /// True so many times out of a hundred.
    pub fn percent(&mut self, chance: u64) -> bool {
        self.roll(1, 100) <= chance
    }

    /// One of the two versions.
    pub fn version(&mut self) -> By {
        match self.percent(50) {
            true => By::Old,
            false => By::New,
        }
    }
}

/// How often a process says something in a run that nobody disturbs, about. [`undisturbed`](crate::scene::undisturbed) looks
/// whether that is still so.
pub const EVENTS: u64 = 180;

/// Who works on the run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Kind {
    /// A process with the old version begins, and one with the new version ends.
    OldThenNew,
    /// The other way round.
    NewThenOld,
    /// Both at the same time.
    Beside,
    /// One after the other, again and again.
    InTurns,
}

/// A case.
#[derive(Debug, Clone)]
pub struct Plan {
    /// Where all of this comes from.
    pub seed: u64,
    /// Who works on the run.
    pub kind: Kind,
    /// The version of the first process.
    first: By,
    /// Who has made the tables. If it was the old version, the processes with the new one bring them up to date, perhaps while
    /// others work on the run.
    pub made_by: By,
    /// From which process on the program has the new name of a step. Those before it do not know that name.
    renamed_from: usize,
    /// How many processes work at the same time.
    pub beside: usize,
    /// What happens to the processes, in the order in which they are started. Nothing happens to those that come after the last
    /// one here.
    lives: Vec<Life>,
}

/// What happens to a process.
#[derive(Debug, Clone)]
pub struct Life {
    /// The version it has.
    pub by: By,
    /// Whether it brings the tables up to date first.
    pub prepares: bool,
    /// Whether its program has the new name of a step.
    pub is_renamed: bool,
    /// Whether it wants to work alone.
    pub is_alone: bool,
    /// How it works.
    pub manner: Manner,
    /// How long to wait before it is started, in milliseconds.
    pub pause: u64,
    /// Before it is started, one of this version is, with another parameter. It has to be refused.
    pub stranger: Option<By>,
    /// Before it is started, an operator with this version gives the run up and begins it anew.
    pub anew: Option<By>,
    /// What is done to it.
    pub harm: Option<Harm>,
}

/// Something bad.
#[derive(Debug, Clone, Copy)]
pub struct Harm {
    /// When it happens.
    pub when: When,
    /// So many microseconds after that.
    pub later: u64,
    /// What it is.
    pub what: What,
}

/// When something is done to a process.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum When {
    /// It was started, and has said nothing yet.
    Start,
    /// It has said so many things.
    After(u64),
    /// It has said something that begins like this, so many times. The names are those of the steps, see `src/program/job.rs`.
    At(&'static str, u64),
}

/// What a process says, and how often in a run that nobody disturbs, about. Some of it is rare, and something has to happen there
/// as well.
const POINTS: [(&str, u64); 14] = [
    ("ran", 4),
    ("sent", 30),
    ("at split", 2),
    ("at load", 20),
    ("at prices", 4),
    ("at without", 2),
    ("at files", 24),
    ("at mail", 20),
    ("at sums", 12),
    ("at calls", 16),
    ("at posts", 8),
    ("at pushes", 10),
    ("at offers", 4),
    ("at total", 1),
];

/// What can be done to a process.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum What {
    /// It is killed, and has no time to do anything.
    Kill,
    /// It stands still for so many milliseconds. Others think that it is dead, and then it goes on.
    Freeze(u64),
    /// An operator with this version asks all who work on the run to stop.
    Stop(By),
}

impl Plan {
    /// The seed goes through all kinds in turn: `seed % 4` is the kind, and the tables are those of the old version if
    /// `seed / 4 % 3` is 0.
    pub fn new(seed: u64) -> Self {
        let dice = &mut Dice::new(seed);
        let kinds = [
            Kind::OldThenNew,
            Kind::NewThenOld,
            Kind::Beside,
            Kind::InTurns,
        ];
        let kind = kinds[(seed % 4) as usize];
        let made_by = match seed / 4 % 3 {
            0 => By::Old,
            _ => By::New,
        };
        let beside = match kind {
            Kind::Beside => dice.roll(2, 4),
            _ => 1,
        };
        let harmed = match kind {
            Kind::OldThenNew | Kind::NewThenOld => 1,
            Kind::Beside => beside + dice.roll(0, 4),
            Kind::InTurns => dice.roll(3, 9),
        };
        let renamed_from = match dice.roll(1, 10) {
            1..=4 => 0,
            5..=7 => usize::MAX,
            _ => dice.roll(1, harmed) as usize,
        };
        let first = match kind {
            Kind::OldThenNew => By::Old,
            Kind::NewThenOld => By::New,
            Kind::Beside | Kind::InTurns => dice.version(),
        };
        let mut plan = Plan {
            seed,
            kind,
            first,
            made_by,
            renamed_from,
            beside: beside as usize,
            lives: vec![],
        };
        plan.lives = (0..harmed as usize).map(|who| plan.harmed(who)).collect();
        if kind == Kind::InTurns && dice.percent(4) {
            plan.lose_owners();
        }
        plan
    }

    /// The processes die one after another before they have saved anything for a step, until the engine gives it up (R13).
    /// Each waits twice as long as the one before, so this takes half a minute.
    fn lose_owners(&mut self) {
        self.lives = (0..6).map(|who| self.calm(who)).collect();
        for life in &mut self.lives {
            (life.stranger, life.anew) = (None, None);
            life.harm = Some(Harm {
                when: When::At("at load", 1),
                later: 0,
                what: What::Kill,
            });
        }
    }

    /// What happens to a process. `who` counts them in the order in which they are started.
    pub fn life(&self, who: usize) -> Life {
        self.lives
            .get(who)
            .cloned()
            .unwrap_or_else(|| self.calm(who))
    }

    /// Somebody of this version who comes in between, and to whom nothing happens.
    pub fn visitor(&self, by: By, who: usize) -> Life {
        Life {
            by,
            prepares: by == By::New,
            is_alone: false,
            stranger: None,
            anew: None,
            ..self.calm(who)
        }
    }

    fn dice(&self, who: usize) -> Dice {
        Dice::new(self.seed ^ (who as u64 + 1) << 32)
    }

    /// The version of a process.
    fn version(&self, who: usize) -> By {
        let is_first = match self.kind {
            Kind::OldThenNew | Kind::NewThenOld => who == 0,
            // So that both are there.
            Kind::Beside if who < self.beside => who.is_multiple_of(2),
            Kind::Beside => self.dice(who).percent(50),
            Kind::InTurns => who.is_multiple_of(2),
        };
        match is_first {
            true => self.first,
            false => self.first.other(),
        }
    }

    /// A process to which nothing happens.
    fn calm(&self, who: usize) -> Life {
        let (dice, by) = (&mut self.dice(who), self.version(who));
        // The new version may need something that only it has made.
        let has_to_prepare = by == By::New && self.made_by == By::Old;
        Life {
            by,
            prepares: has_to_prepare || dice.percent(50),
            is_renamed: who >= self.renamed_from,
            is_alone: dice.percent(15),
            manner: Manner {
                threads: dice.percent(70),
                chunk: dice.roll(3, 8) as usize,
                at_once: dice.roll(1, 4) as usize,
                parts: dice.roll(1, 4) as usize,
                pause: dice.roll(0, 2),
            },
            pause: match self.kind {
                Kind::Beside if by == By::New && dice.percent(70) => dice.roll(0, 700),
                _ => dice.roll(0, 30),
            },
            stranger: (who > 0 && dice.percent(10)).then(|| dice.version()),
            // Only if nobody else is at work.
            anew: (who == 1 && self.beside == 1 && dice.percent(15)).then(|| dice.version()),
            harm: None,
        }
    }

    fn harmed(&self, who: usize) -> Life {
        let life = self.calm(who);
        let dice = &mut Dice::new(!self.seed ^ (who as u64 + 1) << 32);
        let most = match self.kind {
            Kind::OldThenNew | Kind::NewThenOld => EVENTS,
            Kind::Beside => EVENTS / 2,
            Kind::InTurns => EVENTS / 3,
        };
        let what = match dice.roll(1, 100) {
            1..=12 => What::Stop(dice.version()),
            13..=30 if self.kind == Kind::Beside => What::Freeze(dice.roll(500, 2500)),
            // Nothing else brings the next one in.
            _ => What::Kill,
        };
        // While it starts it also brings the tables up to date.
        let is_early = dice.percent(if life.prepares { 15 } else { 5 });
        // Whoever comes later may not come to all points.
        let is_named = dice.percent(if self.kind == Kind::InTurns { 30 } else { 60 });
        let (point, times) = POINTS[dice.roll(0, POINTS.len() as u64 - 1) as usize];
        let when = match (is_early, is_named) {
            (true, _) => When::Start,
            (_, true) => When::At(point, dice.roll(1, times)),
            _ => When::After(dice.roll(1, most)),
        };
        let later = match when {
            When::Start => dice.roll(0, 60_000),
            // Often at once, and else the transaction may be just on its way.
            _ => dice.roll(0, 3) * dice.roll(0, 1000),
        };
        let harm = Harm { when, later, what };
        // Some of those that work beside each other stay as they are.
        let is_spared = self.kind == Kind::Beside && dice.percent(15);
        Life {
            harm: (!is_spared).then_some(harm),
            ..life
        }
    }
}
