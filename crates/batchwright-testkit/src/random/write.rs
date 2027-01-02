//! Random steps that write. Every item has the one end that it should have: a row, a record of why it was set aside, or none if
//! its function leaves it out.
//!
//! Items can be in the way of each other: two want the same value for themselves, or one needs the row of another one. So what an item
//! should come to can depend on what has become of those in front of it.

use super::{
    By, Common, Ended, Model, Plan, Random, Script, Seen, Setting, TAKEN, What, Wrong, run_all,
};
use crate::conformance::{Database, Tx, one_by_one};
use batchwright::{Counts, ErrorKind, Keep, Process, Reading, Result, Source, bad, passing};
use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

/// Runs these cases with a single process.
pub async fn write<D: Database>(
    seeds: Range<u64>,
    setting: &Setting,
    database: impl AsyncFn(u64) -> Option<D>,
) {
    run_all::<Writes, D>("write", seeds, setting, database).await;
}

/// What the function that writes is like.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Way {
    /// It writes all of its items, or fails.
    Chunk,
    /// It says of each item whether it was written.
    Each,
    /// The same, with the function that the database has for that.
    OneByOne,
}

/// What the function that writes does about the isolation level of its transaction. Behind a savepoint this fails.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Level {
    /// Nothing.
    Any,
    /// It chooses one.
    Own,
    /// The same, and if that fails it says that one of its items is bad.
    OwnOrBad,
}

/// A step that writes its items.
#[derive(Debug)]
pub(crate) struct Writes {
    case: Common,
    way: Way,
    level: Level,
    /// Whether the database can refuse a row because another one is missing. It says so when it is asked to write the first of these.
    can_miss: AtomicBool,
}

impl Writes {
    /// Has somebody refuse an item, at once or at the end of the transaction.
    async fn refuse<D: Database>(
        &self,
        database: &D,
        tx: &mut Tx<D>,
        item: i64,
        by: By,
    ) -> Result<()> {
        match by {
            By::Writer => Err(bad(format!("the writer does not want {item}"))),
            By::Commit if database.put_late(tx).await? => Ok(()),
            _ => database.put(tx, TAKEN).await,
        }
    }

    /// Writes an item. If the database refuses something of it, that is the first thing.
    async fn put<D: Database>(
        &self,
        database: &D,
        tx: &mut Tx<D>,
        (part, item): (usize, i64),
    ) -> Result<()> {
        let its = self.case.parts[part].of(item);
        let row = self.case.row(part, item, false);
        if its.what == What::BadEnd {
            self.refuse(database, tx, item, its.refused_by).await?;
        }
        if let Some(value) = its.value {
            database.put(tx, self.case.row(part, value, true)).await?;
        }
        if let Some(other) = its.needs {
            let other = self.case.row(part, other, false);
            if database.put_behind(tx, row, other).await? {
                return Ok(());
            }
            self.can_miss.store(false, Relaxed);
        }
        database.put(tx, row).await
    }

    async fn write<D, S, P>(
        &self,
        database: &D,
        items: Reading<Tx<D>, S, P>,
        (part, plan): (usize, &Plan),
    ) -> Result<Counts>
    where
        D: Database,
        S: Source<Item = i64>,
        P: Process<i64, Out = i64>,
    {
        let script: &Script = &self.case.parts[part];
        let begin = async |tx: &mut Tx<D>, items: &[i64]| -> Result<()> {
            script.moment().await;
            self.case.called(plan);
            match self.level {
                Level::Any => {}
                Level::Own => database.isolate(tx).await?,
                Level::OwnOrBad => database.isolate(tx).await.map_err(bad)?,
            }
            match items.iter().find(|item| script.of(**item).mistake.take()) {
                Some(item) => Err(format!("the writer makes a mistake with {item}").into()),
                None => Ok(()),
            }
        };
        if self.way != Way::Chunk {
            let one = async |tx: &mut Tx<D>, item: &i64| match script.of(*item).end.take() {
                true => Err(passing(format!("the writer is busy at {item}"))),
                false => self.put(database, tx, (part, *item)).await,
            };
            let write = async |tx: &mut Tx<D>, items: &[i64]| {
                begin(tx, items).await?;
                match self.way {
                    Way::OneByOne => database.each(tx, items, one).await,
                    _ => one_by_one(tx, items, one).await,
                }
            };
            return Ok(items.write_each(write).await?);
        }
        let write = async |tx: &mut Tx<D>, items: &[i64]| {
            begin(tx, items).await?;
            if let Some(item) = items.iter().find(|item| script.of(**item).end.take()) {
                return Err(passing(format!("the writer is busy at {item}")));
            }
            if let [item] = items
                && script.of(*item).rival.take()
            {
                self.refuse(database, tx, *item, script.of(*item).refused_by)
                    .await?;
            }
            for item in items {
                self.put(database, tx, (part, *item)).await?;
                let other = script
                    .of(*item)
                    .not_with
                    .filter(|other| items.contains(other));
                if let Some(other) = other {
                    return Err(bad(format!("{item} and {other} do not go together")));
                }
            }
            script.moment().await;
            Ok(())
        };
        Ok(items.write(write).await?)
    }

    /// What is the matter with an item, once everything in front of it has its end. Of two that want the same value, the first one that
    /// is written gets it.
    fn what(&self, seen: &Seen, part: usize, item: i64) -> What {
        let script = &self.case.parts[part];
        let is_there = |other: i64| seen.rows.contains(&self.case.row(part, other, false));
        let its = script.of(item);
        let is_taken = its.value.is_some()
            && (0..item).any(|other| script.of(other).value == its.value && is_there(other));
        let misses = its.needs.is_some_and(|other| !is_there(other));
        match its.what {
            What::BadPrice if self.case.has_prices => What::BadPrice,
            What::Fine | What::BadPrice if is_taken => What::BadEnd,
            What::Fine | What::BadPrice if misses && self.can_miss.load(Relaxed) => What::BadEnd,
            what => what,
        }
    }

    /// Whether the item has an end. Not every one is right for each item.
    fn look_at_item(&self, seen: &Seen, part: usize, item: i64) -> Result<bool, Wrong> {
        let row = self.case.row(part, item, false);
        let rows = seen.rows.iter().filter(|other| **other == row).count();
        let (what, kind) = (self.what(seen, part, item), seen.kind(part, item));
        let is_right = match (rows, kind) {
            (0, None) => return Ok(false),
            (1, None) => {
                ![What::BadRead, What::LeftOut, What::BadWork, What::BadEnd].contains(&what)
            }
            (0, Some("read" | "work")) => true,
            (0, Some("write")) => what == What::BadEnd,
            _ => false,
        };
        let has_no_price = self.case.has_prices && what == What::BadPrice && rows > 0;
        match is_right && !has_no_price {
            true => Ok(true),
            false => Err(format!(
                "({part}, {item}) is {what:?} and has {rows} rows and the kind {kind:?}"
            )),
        }
    }

    /// Whether each value is taken if an item with it was written, and not if all that was done for them was undone.
    fn look_at_values(&self, seen: &Seen) -> Result<(), Wrong> {
        for (part, script) in self.case.parts.iter().enumerate() {
            for value in script.items.iter().filter_map(|item| item.value) {
                let is_taken = seen.rows.contains(&self.case.row(part, value, true));
                let has_it = |item: &i64| {
                    let row = self.case.row(part, *item, false);
                    script.of(*item).value == Some(value) && seen.rows.contains(&row)
                };
                let owner = (0..script.items.len() as i64).find(has_it);
                if is_taken != owner.is_some() {
                    return Err(format!(
                        "the value {value} of part {part} is taken: {is_taken}, and the item {owner:?} has it"
                    ));
                }
            }
        }
        Ok(())
    }
}

impl Model for Writes {
    fn new(random: &mut Random, seed: u64, _: &Setting, fatal: bool) -> Self {
        Writes {
            case: Common::new(random, seed, fatal),
            way: random.pick(&[Way::Chunk, Way::Chunk, Way::Each, Way::OneByOne]),
            level: match random.below(12) {
                0 => Level::Own,
                1 => Level::OwnOrBad,
                _ => Level::Any,
            },
            can_miss: AtomicBool::new(true),
        }
    }

    fn common(&self) -> &Common {
        &self.case
    }

    fn tell(&self) -> String {
        format!("{:?}, level {:?}", self.way, self.level)
    }

    async fn part<D: Database, S: Source<Item = i64>>(
        &self,
        database: &D,
        items: Reading<Tx<D>, S, Keep>,
        (part, plan): (usize, &Plan),
    ) -> Result<Counts> {
        let script: &Script = &self.case.parts[part];
        let items = plan.set::<D, S, _>(items, false);
        let items = items.filter_map(async |item| script.work(item).await);
        if self.case.has_prices {
            let items = items.map_chunk(async |items| script.prices(items).await);
            self.write(database, items, (part, plan)).await
        } else {
            self.write(database, items, (part, plan)).await
        }
    }

    /// In each part everything in front of the first item without an end has one, and nothing behind it. The limits were kept.
    /// If the start has failed there is a reason for that.
    fn look_at_start(
        &self,
        plan: &Plan,
        before: &Seen,
        now: &Seen,
        (ended, had_luck): (&Ended, bool),
    ) -> Result<(), Wrong> {
        let what = |part: usize, item: i64| self.what(now, part, item);
        self.case.look_at_rejects(plan, before, now, what)?;
        self.look_at_values(now)?;
        for (part, script) in self.case.parts.iter().enumerate() {
            let count = script.items.len();
            let reached = |seen: &Seen| -> Result<usize, Wrong> {
                let mut reached = 0;
                for item in 0..count {
                    if self.look_at_item(seen, part, item as i64)? {
                        reached = item + 1;
                    }
                }
                Ok(reached)
            };
            let (first, last) = (reached(before)?, reached(now)?);
            let has_end = |item: usize| self.look_at_item(now, part, item as i64);
            let can_leave_out = |item: usize| self.case.can_leave_out(part, item as i64);
            for item in 0..last {
                if !has_end(item)? && !can_leave_out(item) {
                    return Err(format!(
                        "({part}, {item}) has no end, and {} behind it has one",
                        last - 1
                    ));
                }
            }
            // At this record the share is asked whatever that is. An earlier start with another one can have gone past it, if
            // nothing shows that.
            if let Some((_, from)) = plan.share {
                let from = usize::try_from(from).unwrap_or(usize::MAX);
                let is_passed = (from..=last).contains(&from) && from > first;
                if is_passed && (first..from).any(|item| !can_leave_out(item)) {
                    let aside = now.aside(part, from as i64 - 1);
                    if plan.is_too_many(from - 1, aside, false, false) {
                        return Err(format!(
                            "part {part} went past record {from} with {aside} set aside"
                        ));
                    }
                }
            }
            let is_function = matches!(ended, Ended::Failed(e) if e.kind() == ErrorKind::Function);
            let is_clear = !self.case.is_split && had_luck;
            if is_function && is_clear && !self.can_end(plan, before, now, last) {
                return Err(format!("there is no reason to end behind {last} records"));
            }
        }
        Ok(())
    }

    fn look_at_end(&self, seen: &Seen, counts: Counts) -> Result<(), Wrong> {
        let mut read = 0;
        for (part, script) in self.case.parts.iter().enumerate() {
            read += script.items.len() as u64;
            for item in 0..script.items.len() as i64 {
                let its = script.of(item);
                let can_leave_out = its.what == What::LeftOut || its.left_out_later;
                if !self.look_at_item(seen, part, item)? && !can_leave_out {
                    return Err(format!("({part}, {item}) has no end"));
                }
            }
        }
        self.look_at_values(seen)?;
        // Those of the values have odd numbers.
        let written = seen.rows.iter().filter(|row| *row % 2 == 0).count() as u64;
        let rejected = seen.gone.len() as u64;
        let expected = super::counts(read, written, rejected, 0);
        match (counts, seen.counts, &*seen.state) == (expected, expected, "completed") {
            true => Ok(()),
            false => Err(format!(
                "it returned {counts:?}, and it should be {expected:?}, as in {seen}"
            )),
        }
    }
}

impl Writes {
    /// Whether the only part can end like this with an error of a function, if so many of its records have an end.
    fn can_end(&self, plan: &Plan, before: &Seen, now: &Seen, reached: usize) -> bool {
        let (script, busy) = (&self.case.parts[0], &before.busy[0]);
        let count = script.items.len();
        if (count as u64) < plan.at_least && reached == 0 {
            return true;
        }
        let aside = now.aside(0, i64::MAX);
        // Nobody may have known that the last one was the last one, and then it has its end.
        let is_over = reached == count && count > 0;
        if is_over && plan.is_too_many(count - 1, aside, false, true) {
            return true;
        }
        for at in reached..count {
            let is_last = at + 1 == count;
            let kinds = ["read", "work", "write"];
            let what = self.what(now, 0, at as i64);
            let can_be_bad = kinds
                .iter()
                .any(|kind| plan.allows(kind, what, busy[at], self.case.has_prices));
            if can_be_bad && plan.is_too_many(at, aside + 1, true, is_last)
                || plan.is_too_many(at, aside, false, is_last)
            {
                return true;
            }
            // Nobody waits for the items in front of one with which it is no use to go on. And a mistake of the writer ends the step
            // whichever items it has got.
            let chunk = plan.chunks.unwrap_or(1000);
            let mut next = busy[at..count.min(at + chunk)].iter();
            if next.any(|its| its.fatal || its.mistake) {
                return true;
            }
            // Nothing shows whether one that is left out was passed.
            if !self.case.can_leave_out(0, at as i64) {
                return false;
            }
        }
        false
    }
}
