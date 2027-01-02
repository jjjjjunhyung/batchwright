//! What a case has to leave behind.

use crate::db::{Db, Kept, counts};
use crate::jobs::{
    HEADER, LEFT, OF_PART, RIGHT, STALL_LIMIT, TOTAL, TROUBLE, Told, footer, is_run, next, text_of,
};
use crate::plan::{Case, Fate, Harm, Kind, Plan, Row, Trouble, Way};
use crate::receiver::is_again;
use crate::scene::{Failed, GIVEN_UP, Story};
use batchwright::Result;
use batchwright::store::{Counts, VANISHED_LIMIT};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::fs;
use std::path::Path;
use std::time::Duration;

/// The part of a step, as in the tables of the engine.
type At = (String, i32);

/// What has to be there.
#[derive(Default)]
struct Want {
    /// The rows that are written to the database or sent.
    out: Vec<Row>,
    /// The files with the others, and what is in them. All numbers of their rows together.
    files: BTreeMap<String, String>,
    in_files: i64,
    once: Vec<Row>,
    /// The calls of `.run` steps.
    runs: Vec<i64>,
    /// For a step that sends, `written` counts all rows that are sent or in doubt.
    parts: BTreeMap<At, Counts>,
    /// Part, kind and id of the rows that are set aside.
    rejects: Vec<(At, String, i64)>,
    value: i64,
}

impl Want {
    fn new(case: &Case) -> Self {
        let mut want = Want::default();
        match case.kind {
            Kind::Load { .. } => {
                want.read(case, ("load".into(), 0), 0, (0, case.rows));
                want.total();
            }
            Kind::Parts => {
                for (part, range) in case.ranges().into_iter().enumerate() {
                    want.part(case, part as i64, range);
                }
                want.total();
            }
            Kind::Send { .. } => {
                for (part, range) in case.ranges().into_iter().enumerate() {
                    want.read(case, ("send".into(), part as i32), part as i64, range);
                }
                want.value = want.out.len() as i64;
                want.once.push((TOTAL, want.value));
                want.nothing("total");
            }
            Kind::Steps => want.steps(case),
        }
        want.out.sort_unstable();
        want.once.sort_unstable();
        want.rejects.sort();
        want
    }

    /// A step without rows.
    fn nothing(&mut self, step: impl Into<String>) {
        self.parts.insert((step.into(), 0), Counts::default());
    }

    /// The last step, which sums up what the others have written.
    fn total(&mut self) {
        self.value = self.out.iter().map(|(_, n)| n).sum::<i64>() + self.in_files;
        self.once.push((TOTAL, self.value));
        self.nothing("total");
    }

    /// `part` is the number of the part at the top, for the name of its file.
    fn read(&mut self, case: &Case, at: At, part: i64, (after, to): (i64, i64)) -> Counts {
        let (mut all, mut text) = (Counts::default(), HEADER.to_owned());
        let has_file = case.has_file(part);
        for id in after + 1..=to {
            all.read += 1;
            match case.fate(id) {
                Fate::Goes(n) if has_file => {
                    all.written += 1;
                    self.in_files += n;
                    text += &format!("{id},{n}\n");
                }
                Fate::Goes(n) => {
                    all.written += 1;
                    self.out.push((id, n));
                }
                Fate::LeftOut => {}
                Fate::Bad(kind) => {
                    all.rejected += 1;
                    self.rejects.push((at.clone(), kind.into(), id));
                }
            }
        }
        if has_file {
            self.files.insert(case.file_of(part), text + &footer(all));
        }
        self.parts.insert(at, all);
        all
    }

    fn part(&mut self, case: &Case, part: i64, (after, to): (i64, i64)) {
        let at = ("parts".to_owned(), part as i32);
        match case.way(part) {
            Way::Chunks => drop(self.read(case, at, part, (after, to))),
            Way::Steps => {
                let inside = |step| format!("parts[{part}] > {step}");
                let all = self.read(case, (inside("load"), 0), part, (after, to));
                self.nothing(inside("end"));
                self.nothing(inside("note"));
                self.parts.insert(at, all);
                self.runs.push(OF_PART + part);
                self.once.push((OF_PART + part, all.written as i64));
            }
            Way::AtOnce => {
                let before = self.out.len();
                let goes = (after + 1..=to).filter_map(|id| match case.fate(id) {
                    Fate::Goes(n) => Some((id, n)),
                    _ => None,
                });
                self.out.extend(goes);
                let written = (self.out.len() - before) as i64;
                self.parts.insert(at, Counts::default());
                self.once.push((OF_PART + part, written));
            }
        }
    }

    fn steps(&mut self, case: &Case) {
        let mut value = 0;
        for i in 0..case.rows {
            value = next(value, i);
            self.nothing(format!("step {i}"));
            match is_run(i) {
                true => self.runs.push(i),
                false => self.once.push((i, value)),
            }
        }
        for step in ["left", "right"] {
            self.nothing(step);
        }
        self.once.push((LEFT, value));
        self.runs.push(RIGHT);
        self.value = 2 * value;
    }
}

/// The files that a case writes, and what each of them has to have.
pub fn files(case: &Case) -> BTreeMap<String, String> {
    Want::new(case).files
}

/// Collects what is wrong.
struct Findings(Vec<String>);

impl Findings {
    fn expect(&mut self, holds: bool, what: impl FnOnce() -> String) {
        if !holds {
            self.0.push(what());
        }
    }

    /// Both are sorted.
    fn same<T: Ord + Debug + Clone>(&mut self, what: &str, want: &[T], found: &[T]) {
        if want == found {
            return;
        }
        let count = |all: &[T]| {
            let mut counted = BTreeMap::<T, i64>::new();
            for one in all {
                *counted.entry(one.clone()).or_default() += 1;
            }
            counted
        };
        let (want, found) = (count(want), count(found));
        let more = |a: &BTreeMap<T, i64>, b: &BTreeMap<T, i64>| {
            let more = |(one, n): (&T, &i64)| {
                let more = n - b.get(one).unwrap_or(&0);
                (more > 0).then(|| (one.clone(), more))
            };
            a.iter().filter_map(more).collect::<Vec<_>>()
        };
        for (which, all) in [
            ("missing", more(&want, &found)),
            ("too many", more(&found, &want)),
        ] {
            if !all.is_empty() {
                let few = &all[..all.len().min(5)];
                self.0
                    .push(format!("{what}: {} {which}, such as {few:?}", all.len()));
            }
        }
    }
}

/// Compares what is there with what has to be there.
pub async fn check<D: Db>(
    db: &D,
    plan: &Plan,
    story: &Story,
    received: &[Row],
    folder: &Path,
) -> Result<Vec<String>> {
    let case = &plan.case;
    let want = Want::new(case);
    let mut findings = Findings(vec![]);
    starts(&mut findings, plan, story);

    let kept = db.kept(&case.name).await?;
    findings.expect(kept.state == "completed", || {
        format!("the run is {}", kept.state)
    });
    let value = Some(want.value.to_string());
    findings.expect(kept.value == value, || {
        format!("the run ended with {:?}, not {value:?}", kept.value)
    });
    findings.expect(kept.leases == 0, || {
        format!("{} leases are left of parts that are done", kept.leases)
    });
    findings.expect(kept.endings.contains(&Some("completed".into())), || {
        format!("no start completed: {:?}", kept.endings)
    });

    let once = db.rows(&case.table("once")).await?;
    findings.same("done once", &want.once, &once);
    let mut calls = db.rows(&case.table("calls")).await?;
    calls.extend(received);
    if let Kind::Send { resend, then, .. } = case.kind {
        let told = db.rows(&case.table("told")).await?;
        sent(&mut findings, &want, &kept, &calls, resend);
        noted(&mut findings, &want, &kept, then.then_some(&told[..]));
        few_in_doubt(&mut findings, case, &kept, story);
    } else {
        let out = db.rows(&case.table("out")).await?;
        findings.same("rows", &want.out, &out);
        written(&mut findings, case, &want, folder)?;
        runs(&mut findings, &want.runs, &calls);
    }
    parts(&mut findings, &want, &kept);
    reports(&mut findings, &want, &story.completed, &kept);
    Ok(findings.0)
}

/// Each file is there, byte for byte, and nothing else is left of it.
fn written(findings: &mut Findings, case: &Case, want: &Want, folder: &Path) -> Result<()> {
    for (name, text) in &want.files {
        let found = text_of(case, &folder.join(name));
        let found = found.unwrap_or_else(|e| format!("cannot be read: {e}"));
        let differ = text.lines().zip(found.lines()).position(|(a, b)| a != b);
        findings.expect(*text == found, || {
            let (wanted, found) = (text.lines().count(), found.lines().count());
            format!(
                "{name} has {found} lines and not {wanted}, and the first other one is {differ:?}"
            )
        });
    }
    let left = fs::read_dir(folder)?.filter_map(|file| file.ok()?.file_name().into_string().ok());
    let left = left.filter(|name| name.starts_with(&format!(".{}-", case.name)));
    let left: Vec<_> = left.collect();
    findings.expect(left.is_empty(), || format!("files are left: {left:?}"));
    Ok(())
}

/// A start may only fail for a reason.
fn starts(findings: &mut Findings, plan: &Plan, story: &Story) {
    let most = story.interrupted.len();
    let may_be_given_up = most >= VANISHED_LIMIT as usize && plan.harm != Harm::OneByOne;
    findings.expect(story.unblocked == 0 || may_be_given_up, || {
        match plan.harm {
            Harm::OneByOne => {
                "a part was given up although all its owners had saved something".into()
            }
            _ => format!("a part was given up after {most} interruptions"),
        }
    });
    for Failed { who, error, .. } in &story.failed {
        let mut parts = parts_that_failed(error);
        let all = parts.len();
        parts.sort_unstable();
        parts.dedup();
        findings.expect(parts.len() == all, || {
            format!("start {who} took a part again after it had failed: {error}")
        });
    }

    let database_was_there = matches!(
        plan.harm,
        Harm::Nothing | Harm::Kill | Harm::OneByOne | Harm::Freeze
    );
    if story.ended_all || !database_was_there {
        return;
    }
    for Failed { who, kind, error } in &story.failed {
        // A process that stood still for so long has not saved anything meanwhile (R15).
        let frozen = story.frozen.get(who).copied().unwrap_or_default();
        let expected = kind == GIVEN_UP
            || TROUBLE.iter().any(|trouble| error.contains(trouble))
            || kind == "Some(Stalled)" && frozen + Duration::from_secs(1) > STALL_LIMIT;
        findings.expect(expected, || {
            format!("a start failed, and the database was there all the time: {kind} {error}")
        });
    }
}

/// The part that each error of a start is about. Those of several parts come one after the other, like this:
/// "step `parts` failed: step `parts`, part 2: nothing was saved; step `parts`, part 5: nothing was saved". The reason of one can name
/// its part once more, and that says nothing.
fn parts_that_failed(error: &str) -> Vec<&str> {
    let parts = error.split("; step `").filter_map(|one| {
        let (_, rest) = one.split_once("`, part ")?;
        rest.split(|c: char| !c.is_ascii_digit()).next()
    });
    parts.collect()
}

/// `.run` steps are done at least once, and only the first time is not called `again` (R9).
fn runs(findings: &mut Findings, want: &[i64], calls: &[Row]) {
    let done: BTreeSet<_> = calls.iter().map(|(what, _)| *what).collect();
    let mut want = want.to_vec();
    want.sort_unstable();
    findings.same("run", &want, &done.into_iter().collect::<Vec<_>>());
    not_told(findings, calls);
}

/// Nothing is done twice without being told so.
fn not_told(findings: &mut Findings, calls: &[Row]) {
    let mut first = BTreeMap::<i64, Vec<i64>>::new();
    for (what, mark) in calls.iter().filter(|(_, mark)| !is_again(*mark)) {
        first.entry(*what).or_default().push(mark / 2);
    }
    first.retain(|_, who| who.len() > 1);
    findings.expect(first.is_empty(), || {
        let few: Vec<_> = first.iter().take(5).collect();
        format!(
            "{} were done more than once as if it was the first time, by processes {few:?}",
            first.len()
        )
    });
}

/// The ids that are recorded as in doubt, in order.
fn in_doubt(kept: &Kept) -> Vec<i64> {
    let in_doubt = kept.rejects.iter().filter(|reject| reject.kind == "doubt");
    let mut ids: Vec<_> = in_doubt
        .map(|reject| reject.position.as_i64().unwrap_or(-1))
        .collect();
    ids.sort_unstable();
    ids
}

fn sent(findings: &mut Findings, want: &Want, kept: &Kept, calls: &[Row], resend: bool) {
    not_told(findings, calls);
    let doubt = in_doubt(kept);
    let mut different = doubt.clone();
    different.dedup();
    findings.same("in doubt", &different, &doubt);

    let mut times = BTreeMap::<i64, usize>::new();
    for (id, _) in calls {
        *times.entry(*id).or_default() += 1;
    }
    let ids: Vec<_> = want.out.iter().map(|(id, _)| *id).collect();
    let wrong: Vec<_> = times.keys().filter(|id| !ids.contains(id)).collect();
    findings.expect(wrong.is_empty(), || {
        format!("sent, but bad or left out: {wrong:?}")
    });
    let lost = |id: &&i64| !times.contains_key(id) && doubt.binary_search(id).is_err();
    let lost: Vec<_> = ids.iter().filter(lost).collect();
    findings.expect(lost.is_empty(), || {
        format!("{} neither sent nor in doubt: {lost:?}", lost.len())
    });
    if resend {
        findings.expect(doubt.is_empty(), || {
            format!("{} in doubt with `Resend`: {doubt:?}", doubt.len())
        });
    } else {
        let twice: Vec<_> = times.iter().filter(|(_, times)| **times > 1).collect();
        findings.expect(twice.is_empty(), || {
            format!(
                "{} sent more than once with `Record`: {twice:?}",
                twice.len()
            )
        });
    }
}

/// `send_then` notes every row once, and whether it was sent or is in doubt (R24).
fn noted(findings: &mut Findings, want: &Want, kept: &Kept, told: Option<&[Row]>) {
    let doubt = in_doubt(kept);
    let sent = |id: i64| i64::from(doubt.binary_search(&id).is_err());
    let all: Vec<_> = want.out.iter().map(|(id, _)| (*id, sent(*id))).collect();
    if let Some(told) = told {
        findings.same("noted by `send_then`", &all, told);
    }
}

/// Each time a process is interrupted, at most one of its chunks is in doubt in each part. The same
/// if a commit is cut, or if the receiver does not say whether it worked, see `jobs.rs`.
fn few_in_doubt(findings: &mut Findings, case: &Case, kept: &Kept, story: &Story) {
    if story.ended_all && case.sends_to_table() {
        // Another case may have interrupted these processes as well, nobody knows how often.
        return;
    }
    let failed = |who| story.failed.iter().any(|failed| failed.who == who);
    let not_answered = (0..story.processes as usize).filter(|who| {
        let trouble = case.manner(*who).trouble;
        // Those that failed are among the interrupted ones.
        matches!(trouble, Some((_, Trouble::NoAnswer))) && !failed(*who)
    });
    let cut_off = story.cuts.iter().map(|(who, _)| *who);
    let interrupted = story.interrupted.iter().copied();
    let all = interrupted.chain(cut_off).chain(not_answered);
    let most: usize = all.map(|who| case.manner(who).chunk).sum();
    let doubt = in_doubt(kept);
    for (part, (after, to)) in case.ranges().into_iter().enumerate() {
        let doubt = doubt.iter().filter(|id| after < **id && **id <= to).count();
        findings.expect(doubt <= most, || {
            format!("part {part} has {doubt} rows in doubt, and only {most} can be")
        });
    }
}

/// The state of each part, and the rows that were set aside.
fn parts(findings: &mut Findings, want: &Want, kept: &Kept) {
    let mut found = BTreeMap::new();
    for part in &kept.parts {
        let (at, mut all) = ((part.step.clone(), part.part), part.counts);
        findings.expect(part.done, || format!("{at:?} is not done"));
        findings.expect(part.sending.is_none(), || {
            format!(
                "{at:?} still has a note about sent rows: {:?}",
                part.sending
            )
        });
        let doubt = kept
            .rejects
            .iter()
            .filter(|reject| reject.kind == "doubt" && (&reject.step, reject.part) == (&at.0, at.1))
            .count();
        findings.expect(all.in_doubt == doubt as u64, || {
            format!(
                "{at:?} counts {} in doubt, and {doubt} are recorded",
                all.in_doubt
            )
        });
        all.written += std::mem::take(&mut all.in_doubt);
        found.insert(at, all);
    }
    let as_text = |parts: &BTreeMap<At, Counts>| {
        let text = |(at, all): (&At, &Counts)| format!("{at:?} {all:?}");
        parts.iter().map(text).collect::<Vec<_>>()
    };
    findings.same("parts", &as_text(&want.parts), &as_text(&found));

    let mut rejects: Vec<_> = kept
        .rejects
        .iter()
        .filter(|reject| reject.kind != "doubt")
        .map(|reject| {
            // The header is the first line of a file.
            let line = || reject.position["line"].as_i64().map(|line| line - 1);
            let id = reject.position.as_i64().or_else(line).unwrap_or(-1);
            ((reject.step.clone(), reject.part), reject.kind.clone(), id)
        })
        .collect();
    rejects.sort();
    findings.same("set aside", &want.rejects, &rejects);
}

/// What the processes said that completed the run.
fn reports(findings: &mut Findings, want: &Want, completed: &[Told], kept: &Kept) {
    for told in completed {
        let Told::Completed { value, steps, .. } = told else {
            continue;
        };
        findings.expect(*value == want.value, || {
            format!("a start returned {value}, not {}", want.value)
        });
        for (step, done, [read, written, rejected, in_doubt]) in steps {
            let mut all = Counts::default();
            for part in kept.parts.iter().filter(|part| part.step == *step) {
                all += part.counts;
            }
            let said = counts(
                *read as i64,
                *written as i64,
                *rejected as i64,
                *in_doubt as i64,
            );
            // A step inside of a part may have been finished by another process.
            let inside = step.contains(" > ");
            findings.expect(*done || inside, || {
                format!("a start completed the run and says that `{step}` is not done")
            });
            findings.expect(!done || said == all, || {
                format!("a start says {said:?} for `{step}`, and the tables {all:?}")
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A part that took too long has the reason for that behind it, which names the part as well.
    #[test]
    fn a_part_counts_once_however_often_its_error_names_it() {
        let stalled = "step `send`, part 2: nothing was saved for 8s, which is the `stall_limit`: step `send`, part 2: the chunk from 333 to \
                       352 was sent, but this cannot be saved: unexpected end of file";
        assert_eq!(parts_that_failed(stalled), ["2"]);
        let both =
            format!("step `send` failed: {stalled}; step `send`, part 14: row 5 is a bad one");
        assert_eq!(parts_that_failed(&both), ["2", "14"]);
        let twice = format!("step `send` failed: {stalled}; {stalled}");
        assert_eq!(parts_that_failed(&twice), ["2", "2"]);
        assert_eq!(parts_that_failed("step `load` failed: no answer"), [""; 0]);
    }
}
