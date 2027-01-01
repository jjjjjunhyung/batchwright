//! Random steps that write. Every item has the one end that it should have: a row, a record of why it was set aside, or none if
//! its function leaves it out.

use super::{
    Common, Ended, Model, Plan, Random, Script, Seen, Setting, TAKEN, What, Wrong, run_all,
};
use crate::conformance::{Database, Tx};
use batchwright::{Counts, ErrorKind, Keep, Process, Reading, Result, Source, bad, passing};
use std::ops::Range;

/// Runs these cases with a single process.
pub async fn write<D: Database>(
    seeds: Range<u64>,
    setting: &Setting,
    database: impl AsyncFn(u64) -> Option<D>,
) {
    run_all::<Writes, D>("write", seeds, setting, database).await;
}

/// A step that writes its items.
#[derive(Debug)]
pub(crate) struct Writes {
    case: Common,
    /// Whether the function says of each item whether it was written.
    each: bool,
    /// Whether the database refuses the bad items, and not the function.
    refuses: bool,
}

impl Writes {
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
        let put = async |tx: &mut Tx<D>, item: i64| match script.of(item).what {
            What::BadEnd if self.refuses => database.put(tx, TAKEN).await,
            What::BadEnd => Err(bad(format!("the writer does not want {item}"))),
            _ => database.put(tx, self.case.row(part, item, false)).await,
        };
        if self.each {
            let write = async |tx: &mut Tx<D>, items: &[i64]| {
                script.moment().await;
                self.case.called(plan);
                let mut results = vec![];
                for item in items {
                    let its = script.of(*item);
                    results.push(match its.end.take() {
                        true => Err(passing(format!("the writer is busy at {item}"))),
                        false => put(tx, *item).await,
                    });
                }
                Ok(results)
            };
            return Ok(items.write_each(write).await?);
        }
        let write = async |tx: &mut Tx<D>, items: &[i64]| {
            script.moment().await;
            self.case.called(plan);
            if let Some(item) = items.iter().find(|item| script.of(**item).end.take()) {
                return Err(passing(format!("the writer is busy at {item}")));
            }
            for item in items {
                put(tx, *item).await?;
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

    /// Whether the item has the end that it has.
    fn look_at_item(&self, seen: &Seen, part: usize, item: i64) -> Result<bool, Wrong> {
        let row = self.case.row(part, item, false);
        let rows = seen.rows.iter().filter(|other| **other == row).count();
        let (its, kind) = (self.case.parts[part].of(item), seen.kind(part, item));
        let is_right = match (rows, kind) {
            (0, None) => return Ok(false),
            (1, None) => {
                ![What::BadRead, What::LeftOut, What::BadWork, What::BadEnd].contains(&its.what)
            }
            (0, Some("read" | "work" | "write")) => true,
            _ => false,
        };
        let has_no_price = self.case.has_prices && its.what == What::BadPrice && rows > 0;
        match is_right && !has_no_price {
            true => Ok(true),
            false => Err(format!(
                "({part}, {item}) is {:?} and has {rows} rows and the kind {kind:?}",
                its.what
            )),
        }
    }
}

impl Model for Writes {
    fn new(random: &mut Random, seed: u64, setting: &Setting, fatal: bool) -> Self {
        Writes {
            case: Common::new(random, seed, setting, fatal),
            each: random.one_in(2),
            refuses: random.one_in(2),
        }
    }

    fn common(&self) -> &Common {
        &self.case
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
        ended: &Ended,
    ) -> Result<(), Wrong> {
        self.case.look_at_rejects(plan, before, now)?;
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
            let is_clear = !self.case.is_split && !self.case.has_faults;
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
        let (written, rejected) = (seen.rows.len() as u64, seen.gone.len() as u64);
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
            let its = &script.items[at];
            let kinds = ["read", "work", "write"];
            let can_be_bad = kinds
                .iter()
                .any(|kind| plan.allows(kind, its, busy[at], self.case.has_prices));
            if can_be_bad && plan.is_too_many(at, aside + 1, true, is_last)
                || plan.is_too_many(at, aside, false, is_last)
            {
                return true;
            }
            // Nobody waits for the items in front of one with which it is no use to go on.
            let chunk = plan.chunks.unwrap_or(1000);
            if busy[at..count.min(at + chunk)].iter().any(|its| its.fatal) {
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
