//! Random steps that send. The receiver remembers what it got, and looks at what the function is told. Every item has the one
//! end that it should have, and that is the one which the receiver knows of.

use super::{
    Common, Ended, Model, Plan, Random, Script, Seen, Setting, Times, What, Wrong, lock, run_all,
};
use crate::conformance::{Database, Tx};
use batchwright::{
    Counts, Doubt, ErrorKind, Keep, Process, Reading, Result, Source, bad, not_sent, passing,
};
use std::collections::BTreeMap;
use std::mem;
use std::ops::Range;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};

/// Runs these cases with a single process.
pub async fn send<D: Database>(
    seeds: Range<u64>,
    setting: &Setting,
    database: impl AsyncFn(u64) -> Option<D>,
) {
    run_all::<Sends, D>("send", seeds, setting, database).await;
}

/// What the receiver knows about an item, and what the sender could know.
#[derive(Debug, Clone, Copy, Default)]
struct Got {
    arrived: u32,
    /// It went out, and there was no answer. Or there was one, and the process was gone before it could note that.
    is_unsure: bool,
}

/// How the items go out.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Way {
    /// With one call and one answer for a chunk.
    Chunk,
    /// With one call for a chunk, and an answer for each item.
    Each,
    /// With a call for each item.
    One,
}

/// A step that sends its items.
#[derive(Debug)]
pub(crate) struct Sends {
    case: Common,
    way: Way,
    doubt: Doubt,
    /// Whether a second function writes what became of the items.
    then: bool,
    /// How often that one fails in this start.
    then_fails: Times,
    got: Mutex<BTreeMap<(usize, i64), Got>>,
    wrong: Mutex<Option<Wrong>>,
    /// Whether a start can have ended between the note about some items and the call that sends them. Then they are in doubt,
    /// and never went out.
    is_cut_off: AtomicBool,
}

/// Items on their way. Until there is an answer nobody knows whether they have arrived, and if the call is cut off this stays so.
struct Call<'a> {
    sends: &'a Sends,
    part: usize,
    items: &'a [i64],
    /// Whether that was so before the call, of each item.
    before: Vec<bool>,
}

impl<'a> Call<'a> {
    fn new(sends: &'a Sends, part: usize, items: &'a [i64]) -> Self {
        let mut got = lock(&sends.got);
        let is_out = |item: &i64| {
            let its = got.entry((part, *item)).or_default();
            mem::replace(&mut its.is_unsure, true)
        };
        let before = items.iter().map(is_out).collect();
        Call {
            sends,
            part,
            items,
            before,
        }
    }

    /// There is an answer about this one.
    fn is_answered(&self, item: i64) {
        let at = self.items.iter().position(|other| *other == item);
        let before = at.is_some_and(|at| self.before[at]);
        let mut got = lock(&self.sends.got);
        got.entry((self.part, item)).or_default().is_unsure = before;
    }

    fn all_are_answered(&self) {
        self.items.iter().for_each(|item| self.is_answered(*item));
    }
}

impl Sends {
    fn is_wrong(&self, what: String) {
        lock(&self.wrong).get_or_insert(what);
    }

    fn arrives(&self, part: usize, item: i64) {
        lock(&self.got).entry((part, item)).or_default().arrived += 1;
    }

    /// Items go out. What the function is told about them has to be true.
    fn goes_out<'a>(&'a self, plan: &Plan, part: usize, items: &'a [i64], again: bool) -> Call<'a> {
        self.case.called(plan);
        for item in items {
            let got = lock(&self.got)
                .get(&(part, *item))
                .copied()
                .unwrap_or_default();
            let what = format!("({part}, {item}) goes out with again = {again}: {got:?}");
            let is_told = match got.is_unsure {
                true => again,
                false => !again || self.is_cut_off.load(Relaxed),
            };
            if !is_told || got.is_unsure && self.doubt == Doubt::Record {
                self.is_wrong(what);
            }
        }
        if items.is_empty() {
            self.is_wrong("nothing goes out".into());
        }
        Call::new(self, part, items)
    }

    /// One call for all of them: the receiver takes all or none.
    async fn chunk(
        &self,
        plan: &Plan,
        part: usize,
        items: &[i64],
        again: bool,
    ) -> Result<Vec<i64>> {
        let script: &Script = &self.case.parts[part];
        let call = self.goes_out(plan, part, items, again);
        script.moment().await;
        let any = |is: fn(&super::Item) -> bool| items.iter().find(|item| is(script.of(**item)));
        if any(|item| item.end.take()).is_some() {
            call.all_are_answered();
            return Err(passing(not_sent("the receiver is busy")));
        }
        if any(|item| item.lost.take()).is_some() {
            if lock(&script.random).one_in(2) {
                items.iter().for_each(|item| self.arrives(part, *item));
            }
            return Err(passing("no answer"));
        }
        if let Some(item) = any(|item| item.what == What::BadEnd) {
            call.all_are_answered();
            let refused = not_sent(format!("the receiver does not want {item}"));
            return Err(if items.len() == 1 {
                bad(refused)
            } else {
                refused
            });
        }
        items.iter().for_each(|item| self.arrives(part, *item));
        script.moment().await;
        call.all_are_answered();
        Ok(items.iter().map(|item| answer(part, *item)).collect())
    }

    /// What the receiver says to one item of a call.
    fn says(&self, call: &Call<'_>, item: i64) -> Result<i64> {
        let script = &self.case.parts[call.part];
        let its = script.of(item);
        if its.lost.take() {
            if lock(&script.random).one_in(2) {
                self.arrives(call.part, item);
            }
            return Err(passing("no answer"));
        }
        call.is_answered(item);
        if its.end.take() {
            return Err(passing(not_sent("the receiver is busy")));
        }
        if its.what == What::BadEnd {
            return Err(not_sent(format!("the receiver does not want {item}")));
        }
        self.arrives(call.part, item);
        Ok(answer(call.part, item))
    }

    async fn each(
        &self,
        plan: &Plan,
        part: usize,
        items: &[i64],
        again: bool,
    ) -> Result<Vec<Result<i64>>> {
        let script = &self.case.parts[part];
        let call = self.goes_out(plan, part, items, again);
        let mut results = vec![];
        for item in items {
            script.moment().await;
            results.push(self.says(&call, *item));
        }
        // The answer to a call that is cut off here never comes.
        Ok(results)
    }

    async fn one(&self, plan: &Plan, part: usize, item: &i64, again: bool) -> Result<i64> {
        let script = &self.case.parts[part];
        let call = self.goes_out(plan, part, std::slice::from_ref(item), again);
        script.moment().await;
        self.says(&call, *item)
    }

    /// The second function writes of each item whether there was an answer.
    async fn write<D: Database>(
        &self,
        database: &D,
        tx: &mut Tx<D>,
        (part, items): (usize, Vec<(i64, Option<i64>)>),
    ) -> Result<()> {
        for (item, answered) in items {
            if answered.is_some_and(|answered| answered != answer(part, item)) {
                self.is_wrong(format!("({part}, {item}) has the answer to another one"));
            }
            let row = self.case.row(part, item, answered.is_some());
            database.put(tx, row).await?;
        }
        if self.then_fails.take() {
            return Err(passing("the second function is busy"));
        }
        self.case.parts[part].moment().await;
        Ok(())
    }

    async fn send<D, S, P>(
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
        let doubt = self.doubt;
        let chunk = async |items: &[i64], again| self.chunk(plan, part, items, again).await;
        let each = async |items: &[i64], again| self.each(plan, part, items, again).await;
        let one = async |item: &i64, again| self.one(plan, part, item, again).await;
        let then = async |tx: &mut Tx<D>, items: &[(i64, Option<i64>)]| {
            self.write(database, tx, (part, items.to_vec())).await
        };
        let sent = match (self.way, self.then) {
            (Way::Chunk, false) => {
                let send = async |items: &[i64], again| chunk(items, again).await.map(drop);
                items.send(doubt, send).await
            }
            (Way::Chunk, true) => {
                let then = async |tx: &mut Tx<D>, items: &[i64], answers: Option<&Vec<i64>>| {
                    let of = |at: usize| answers.map(|answers| answers[at]);
                    let items = items.iter().enumerate().map(|(at, item)| (*item, of(at)));
                    self.write(database, tx, (part, items.collect())).await
                };
                items.send_then(doubt, chunk, then).await
            }
            (Way::Each, false) => items.send_each(doubt, each).await,
            (Way::Each, true) => items.send_each_then(doubt, each, then).await,
            (Way::One, false) => items.send_one(doubt, one).await,
            (Way::One, true) => items.send_one_then(doubt, one, then).await,
        };
        Ok(sent?)
    }

    /// Whether the second function has written of this item what became of it, if there is one.
    fn has_its_row(&self, seen: &Seen, part: usize, item: i64) -> bool {
        if !self.then {
            return true;
        }
        let [lost, answered] = [false, true].map(|is| {
            let row = self.case.row(part, item, is);
            seen.rows.iter().filter(|other| **other == row).count()
        });
        let Some(reject) = seen.gone.get(&(part, item)) else {
            return (lost, answered) == (0, 1);
        };
        // One whose own function fails or leaves it out now does not come so far.
        let reason = &reject.reason;
        let was_lost =
            reason == "it may have been sent" || reason.starts_with("it may have been sent: ");
        (lost, answered) == (usize::from(reject.kind == "doubt" && was_lost), 0)
    }
}

/// What the receiver says to an item that it takes.
fn answer(part: usize, item: i64) -> i64 {
    item * 1000 + part as i64
}

impl Model for Sends {
    fn new(random: &mut Random, seed: u64, setting: &Setting, fatal: bool) -> Self {
        Sends {
            case: Common::new(random, seed, fatal),
            way: random.pick(&[Way::Chunk, Way::Each, Way::One]),
            doubt: random.pick(&[Doubt::Record, Doubt::Resend]),
            then: random.one_in(2),
            then_fails: Times::default(),
            got: Mutex::default(),
            wrong: Mutex::default(),
            is_cut_off: AtomicBool::new(setting.has_faults),
        }
    }

    fn common(&self) -> &Common {
        &self.case
    }

    fn tell(&self) -> String {
        format!("{:?}, {:?}, then {}", self.way, self.doubt, self.then)
    }

    fn change(&self, plan: &mut Plan, random: &mut Random, last: bool) {
        *lock(&self.then_fails.0) = if last {
            0
        } else {
            random.pick(&[0, 0, 0, 1, 2])
        };
        // The receiver takes no chunk with a bad one in it, so this one has to be alone.
        if last && self.way == Way::Chunk {
            plan.chunks = Some(1);
        }
        if plan.polls.is_some() {
            self.is_cut_off.store(true, Relaxed);
        }
    }

    async fn part<D: Database, S: Source<Item = i64>>(
        &self,
        database: &D,
        items: Reading<Tx<D>, S, Keep>,
        (part, plan): (usize, &Plan),
    ) -> Result<Counts> {
        let script: &Script = &self.case.parts[part];
        let items = plan.set::<D, S, _>(items, self.doubt == Doubt::Record);
        let items = items.filter_map(async |item| script.work(item).await);
        if self.case.has_prices {
            let items = items.map_chunk(async |items| script.prices(items).await);
            self.send(database, items, (part, plan)).await
        } else {
            self.send(database, items, (part, plan)).await
        }
    }

    /// What was set aside had a reason. Items that got no answer are recorded at once, and the start ends if these are more
    /// than the plan allows.
    fn look_at_start(
        &self,
        plan: &Plan,
        before: &Seen,
        now: &Seen,
        (ended, _): (&Ended, bool),
    ) -> Result<(), Wrong> {
        let what = |part: usize, item: i64| self.case.parts[part].of(item).what;
        self.case.look_at_rejects(plan, before, now, what)?;
        let text = match ended {
            Ended::Failed(error) if error.kind() == ErrorKind::Function => format!("{error:?}"),
            _ => String::new(),
        };
        for part in 0..self.case.parts.len() {
            let new = now.gone.range((part, 0)..(part + 1, 0));
            let new = new.filter(|(at, _)| !before.gone.contains_key(at));
            let lost =
                new.filter(|(_, reject)| reject.reason.starts_with("it may have been sent: "));
            let (lost, all) = (lost.count(), now.in_doubt(part));
            let is_too_many = all > plan.max_in_doubt.unwrap_or(0);
            let says =
                format!("part {part} has {all} items in doubt, {lost} of them since this start");
            if lost > 0 && self.doubt != Doubt::Record {
                return Err(format!("{says}, and they should go out again"));
            }
            if lost > 0 && is_too_many && matches!(ended, Ended::Completed(_)) {
                return Err(format!("{says}, and it goes on"));
            }
            let ends = text.contains("no answer") && self.doubt == Doubt::Record;
            if ends && !self.case.is_split && !is_too_many {
                return Err(format!("{says}, and it ends because of them"));
            }
        }
        Ok(())
    }

    fn look_at_end(&self, seen: &Seen, counts: Counts) -> Result<(), Wrong> {
        let (mut read, mut written, got) = (0, 0, lock(&self.got).clone());
        for (part, script) in self.case.parts.iter().enumerate() {
            read += script.items.len() as u64;
            for item in 0..script.items.len() as i64 {
                let (its, kind) = (script.of(item), seen.kind(part, item));
                let got = got.get(&(part, item)).copied().unwrap_or_default();
                let reject = seen.gone.get(&(part, item));
                let wrong = |what: &str| {
                    let what = format!("({part}, {item}) {what}: {its}, {got:?}, {reject:?}");
                    Err(what)
                };
                let can_leave_out = its.what == What::LeftOut || its.left_out_later;
                if kind.is_none() && can_leave_out && got.arrived == 0 && !got.is_unsure {
                    continue;
                }
                let may_have =
                    reject.is_some_and(|reject| reject.reason.contains("may have been sent"));
                match kind {
                    None if got.arrived == 0 => {
                        return wrong("counts as sent, and has never arrived");
                    }
                    None => written += 1,
                    Some("doubt") if !got.is_unsure && !self.is_cut_off.load(Relaxed) => {
                        return wrong("is in doubt for no reason");
                    }
                    Some("doubt") if self.doubt == Doubt::Resend && !can_leave_out => {
                        return wrong("is in doubt, and could have gone out again");
                    }
                    Some("read" | "work" | "send") if got.arrived > 0 && !may_have => {
                        return wrong("has arrived, and nobody says so");
                    }
                    _ => {}
                }
                if self.doubt == Doubt::Record && got.arrived > 1 {
                    return wrong("has arrived more than once");
                }
                if !self.has_its_row(seen, part, item) {
                    return wrong("has other rows than it should");
                }
            }
        }
        let in_doubt = (0..self.case.parts.len())
            .map(|part| seen.in_doubt(part))
            .sum::<u64>();
        let rejected = seen.gone.len() as u64 - in_doubt;
        let expected = super::counts(read, written, rejected, in_doubt);
        match (counts, seen.counts, &*seen.state) == (expected, expected, "completed") {
            true => Ok(()),
            false => Err(format!(
                "it returned {counts:?}, and it should be {expected:?}, as in {seen}"
            )),
        }
    }

    fn wrong(&self) -> Option<Wrong> {
        lock(&self.wrong).clone()
    }
}
