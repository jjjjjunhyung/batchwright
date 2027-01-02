//! Everything about one run: how it stands, why, what somebody can do about it, and how it came to that.

use super::lines::{cut, joined, named, words, wrapped};
use super::text::{Teller, aside, end_of, failure_of};
use crate::shared::list;
use crate::step::INSIDE;
use crate::store::{Counts, RunInfo, StartInfo, StepInfo, WorkInfo, in_vain};
use crate::words::{at, counts, how_long, how_much, many, number, plain};
use serde_json::Value;
use std::cmp::Reverse;
use std::time::{Duration, SystemTime};

/// So many steps are shown. If there are more, those that are not done are more interesting than the others.
const STEPS: usize = 30;

/// A start that was not heard of for longer than this has vanished before its first heartbeat, and nobody knows when.
const HARDLY_ANY: Duration = Duration::from_secs(1);

/// After this time without a save somebody can want to know that.
const QUIET: Duration = Duration::from_secs(10 * 60);

/// A run with its steps and its last starts.
pub(super) struct Whole<'a> {
    pub run: &'a RunInfo,
    pub steps: &'a [StepInfo],
    pub starts: &'a [StartInfo],
}

fn is_refused(start: &StartInfo) -> bool {
    start.ending.as_deref() == Some("refused")
}

/// A process that has vanished was alive when it saved something for the last time, and that can be long after its last heartbeat. So a start
/// counts as heard of then. The tables do not say who has saved something. Of those that had begun by then and had not ended it was the one
/// that was heard of last.
pub(super) fn count_saves_as_heard(
    run: &mut RunInfo,
    steps: &[StepInfo],
    starts: &mut [StartInfo],
) {
    let mut saves: Vec<_> = steps.iter().filter_map(|step| step.saved_at).collect();
    saves.sort();
    for save in saves {
        let has_begun = |start: &&mut StartInfo| !is_refused(start) && start.began_at <= save;
        let were_there = starts.iter_mut().filter(has_begun);
        let were_there =
            were_there.filter(|start| start.ended_at.is_none_or(|ended| ended >= save));
        let Some(start) = were_there.max_by_key(|start| end_of(start)) else {
            continue;
        };
        let has_vanished = start.ending.is_none() && !start.is_alive;
        if has_vanished && start.seen_at < save {
            start.seen_at = save;
        }
    }
    let last = run.last_start.as_mut();
    if let Some(last) = last.filter(|last| !last.is_alive) {
        let same = starts.iter().find(|start| start.start == last.start);
        last.seen_at = same.map_or(last.seen_at, |same| same.seen_at);
    }
}

/// The names in the first column, and a text for each.
fn rows<T>(
    all: impl IntoIterator<Item = T>,
    row: impl Fn(T) -> (String, String),
) -> Vec<(String, String)> {
    all.into_iter().map(row).collect()
}

impl Whole<'_> {
    /// A command about this run.
    fn command(&self, name: &str) -> String {
        format!("`{name} {}`", words(&self.run.job, &self.run.key))
    }

    /// The same for one that cannot be undone.
    fn sure(&self, name: &str) -> String {
        format!("`{name} {} --yes`", words(&self.run.job, &self.run.key))
    }

    fn is_idle(&self) -> bool {
        self.run.state == "open" && self.run.at_work == 0
    }

    /// The start that was refused last, if none has begun since then.
    fn refused(&self) -> Option<&StartInfo> {
        self.starts.first().filter(|start| is_refused(start))
    }

    /// The last start that was not refused.
    fn last(&self) -> Option<&StartInfo> {
        self.starts.iter().find(|start| !is_refused(start))
    }

    /// When something was saved last for any step.
    fn saved_at(&self) -> Option<SystemTime> {
        self.steps.iter().filter_map(|step| step.saved_at).max()
    }

    /// How many of the last starts have come to nothing, among those that are here (R37).
    fn in_vain(&self) -> usize {
        in_vain(self.starts, self.saved_at().max(self.run.unblocked_at)).count()
    }

    /// In which step a start was that has vanished, or what is known about that.
    fn place_of(&self, start: &StartInfo) -> String {
        let names = |names: Vec<&str>| {
            let names = names.into_iter().map(|name| format!("`{}`", plain(name)));
            names.collect::<Vec<_>>().join(" and ")
        };
        let its = start.steps.iter().filter(|step| step.ending.is_none());
        let its: Vec<_> = its.map(|step| &*step.step).collect();
        if !its.is_empty() {
            return format!(" It was in the step {}.", names(its));
        }
        // It writes that down with its heartbeat, and can have died before.
        let open = self
            .steps
            .iter()
            .filter(|step| !step.step.contains(INSIDE) && step.done < step.parts);
        let open: Vec<_> = open.map(|step| &*step.step).collect();
        match open.is_empty() {
            true => String::new(),
            false => format!(" What is not done is the step {}.", names(open)),
        }
    }

    /// Whether the next start would be refused, or a part that it needs was given up.
    fn needs_unblock(&self) -> bool {
        // By the words of `max_starts`, because only the job knows how many it allows.
        let why = self.refused().and_then(|start| start.failure.as_deref());
        why.is_some_and(|why| why.contains("`unblock`"))
            || self.steps.iter().any(|step| !step.given_up.is_empty())
    }
}

impl Teller {
    /// With so many starts.
    pub fn whole(&self, whole: &Whole<'_>, starts: usize) -> String {
        let run = whole.run;
        let mut text = format!("{}: {}\n", words(&run.job, &run.key), self.stands(run));
        for (title, sentences) in [("Why", self.why(whole)), ("What to do", self.what(whole))] {
            if !sentences.is_empty() {
                text += &format!("\n{title}\n");
                sentences
                    .iter()
                    .for_each(|sentence| text += &wrapped("  ", 2, sentence));
            }
        }
        text += &format!("\nRun\n{}", self.facts(run));
        if !whole.steps.is_empty() {
            text += &format!("\nSteps\n{}", self.steps(whole.steps));
        }
        if run.starts > 0 {
            text += &format!(
                "\nStarts, the last one first\n{}",
                self.starts(whole, starts)
            );
        }
        text
    }

    /// Why the run does not go on, or why that may be soon.
    fn why(&self, whole: &Whole<'_>) -> Vec<String> {
        let mut why = vec![];
        if whole.run.state == "abandoned" {
            why.push("Somebody has given it up. Every start of it is refused, and what it has written is still there.".into());
        }
        if whole.is_idle() {
            why.extend(self.why_refused(whole));
        }
        let given_up = whole.steps.iter().filter(|step| !step.given_up.is_empty());
        why.extend(given_up.filter(|_| whole.run.state == "open").map(|step| {
            let (parts, were, them) = match step.given_up.len() {
                1 => ("The part", "was", "it"),
                _ => ("The parts", "were", "each of them"),
            };
            format!(
                "{parts} {} of `{}` {were} given up: the last five processes that have worked on {them} vanished.",
                list(&step.given_up),
                plain(&step.step)
            )
        }));
        if let Some(last) = whole.last().filter(|_| whole.is_idle()) {
            why.push(self.why_ended(whole, last));
            let in_vain = whole.in_vain();
            if in_vain > 1 {
                why.push(format!(
                    "The last {in_vain} starts that have begun came to nothing: nothing was saved since the first of them began."
                ));
            }
        }
        if whole.run.at_work > 0 {
            let began = whole.run.last_start.as_ref().map(|start| start.began_at);
            let quiet = whole.saved_at().max(began).map(|last| self.since(last));
            let quiet = quiet.filter(|quiet| *quiet >= QUIET);
            why.extend(quiet.map(|quiet| format!("Nothing was saved for {}.", how_long(quiet))));
        }
        why
    }

    /// One who starts the run again and again is refused each time.
    fn why_refused(&self, whole: &Whole<'_>) -> Option<String> {
        let refused = whole.refused()?;
        let reason = failure_of(refused).unwrap_or_default();
        // The error of the start before that can be a part of it, and is shown by itself.
        let before = whole.last().and_then(failure_of);
        let alone = before.and_then(|before| reason.strip_suffix(&format!(": {before}")));
        let reason = alone.map_or_else(|| reason.clone(), |alone| format!("{alone}."));
        let ago = self.ago(end_of(refused));
        let times = whole
            .starts
            .iter()
            .take_while(|start| is_refused(start))
            .count();
        Some(match times {
            1 => format!("The last start was refused, {ago}: {reason}"),
            _ => format!("The last {times} starts were refused, {ago} the last time: {reason}"),
        })
    }

    /// Why the last start that has begun did not complete the run.
    fn why_ended(&self, whole: &Whole<'_>, start: &StartInfo) -> String {
        let who = match whole.refused() {
            Some(_) => "the start before that",
            None => "the last start",
        };
        let ago = self.ago(end_of(start));
        let failure = failure_of(start).unwrap_or_default();
        match start.ending.as_deref() {
            Some("stopped") => {
                let asked =
                    format!("Somebody, the program or a signal has asked {who} to stop, {ago}.");
                match failure.is_empty() {
                    true => asked,
                    false => format!("{asked} Something went wrong as well: {failure}"),
                }
            }
            Some("completed") => {
                format!(
                    "The run was completed {ago}, but the database has lost that, probably in a failover."
                )
            }
            Some(_) => format!("Something went wrong in {who}, {ago}: {failure}"),
            None => format!(
                "The process of {who} vanished: it was killed, its computer has stopped, or it has lost its way to the database. It was \
                 last heard of {ago}, on {}.{}",
                plain(&start.host),
                whole.place_of(start)
            ),
        }
    }

    /// What somebody can do now.
    fn what(&self, whole: &Whole<'_>) -> Vec<String> {
        let (run, mut what) = (whole.run, vec![]);
        if run.state == "abandoned" {
            let again = whole.sure("again");
            what.push(format!(
                "If its work is still wanted, {again} begins it anew, as round {}.",
                run.round + 1
            ));
            let left = whole.steps.iter().flat_map(|step| &step.files);
            let left: Vec<_> = left.map(|file| plain(&file.name)).collect();
            if !left.is_empty() {
                what.push(format!(
                    "Nobody needs what it has begun to write. It is still in the folder of the finished file, and can be deleted there: {}.",
                    list(left)
                ));
            }
        }
        if whole.is_idle() {
            let (look, has_reason) = match whole.last().map(|last| last.ending.as_deref()) {
                None | Some(Some("stopped" | "completed")) => ("", false),
                Some(None) => (
                    "Look for the reason where it ran, such as too little memory.",
                    true,
                ),
                Some(Some(_)) => ("", true),
            };
            let unblock = match whole.needs_unblock() {
                true => format!("call {}, and ", whole.command("unblock")),
                false => String::new(),
            };
            let again = match run.starts {
                0 => "start the job with this key",
                _ if whole.refused().is_some() && unblock.is_empty() => {
                    "start the job again with this key, and with the parameters that it was begun with"
                }
                _ => "start the job again with this key",
            };
            let start = match has_reason || !unblock.is_empty() {
                true => format!("Once the reason is gone, {unblock}{again}."),
                false => format!("{}{}.", again[..1].to_uppercase(), &again[1..]),
            };
            let goes_on = match whole.steps.is_empty() {
                true => "",
                false => "It goes on after what was saved.",
            };
            what.push(joined([look, &start, goes_on].map(Into::into), " "));
        } else if run.at_work > 0 && whole.needs_unblock() {
            let unblock = whole.command("unblock");
            what.push(format!("Once the others are done, find out what kills the processes. Then call {unblock}, and start the job again."));
        }
        if !aside(run).is_empty() {
            let rest = match &*run.state {
                "completed" => " The run does not come back to them.",
                _ => "",
            };
            what.push(format!(
                "{} shows the items that were left out: {}.{rest}",
                whole.command("rejects"),
                aside(run)
            ));
        }
        what
    }

    fn facts(&self, run: &RunInfo) -> String {
        let json = |value: &Option<Value>| {
            let value = value.as_ref().filter(|value| !value.is_null());
            value.map_or_else(String::new, |value| cut(&plain(&value.to_string()), 500))
        };
        let when = |time: SystemTime| format!("{} ({})", at(time), self.ago(time));
        let facts = [
            ("number", format!("{}, round {}", run.run, run.round)),
            ("begun", when(run.created_at)),
            ("parameters", json(&run.params)),
            ("returned", json(&run.value)),
            ("unblocked", run.unblocked_at.map_or_else(String::new, when)),
            ("in all", counts(run.counts)),
        ];
        let facts = facts.into_iter().filter(|(_, text)| !text.is_empty());
        named(2, &rows(facts, |(name, text)| (name.into(), text)))
    }

    /// The steps at the top, and those inside of parts with which something is wrong.
    fn steps(&self, steps: &[StepInfo]) -> String {
        let is_wrong = |step: &StepInfo| step.failure.is_some() || !step.given_up.is_empty();
        let is_shown = |step: &&StepInfo| !step.step.contains(INSIDE) || is_wrong(step);
        let mut shown: Vec<_> = steps.iter().filter(is_shown).collect();
        let all = shown.len();
        if all > STEPS {
            shown.retain(|step| step.done < step.parts || is_wrong(step));
            shown.truncate(STEPS);
        }
        let text = named(
            2,
            &rows(&shown, |step| (plain(&step.step), self.step(step))),
        );
        match all - shown.len() {
            0 => text,
            more => text + &format!("  and {} more\n", number(more as u64)),
        }
    }

    fn step(&self, step: &StepInfo) -> String {
        let is_done = step.done >= step.parts;
        let stands = match &step.failure {
            Some(failure) => format!("without a result: {}", plain(failure)),
            None if is_done && step.parts > 1 => format!("done, all {}", many(step.parts, "part")),
            None if is_done => "done".into(),
            None => {
                let parts = match step.parts {
                    1 if step.owned > 0 => "at work".into(),
                    1 => "not done".into(),
                    parts => format!("{} of {} done", number(step.done), many(parts, "part")),
                };
                let owned = match step.owned {
                    owned if owned > 0 && step.parts > 1 => format!("{} at work", number(owned)),
                    _ => String::new(),
                };
                let given_up = match step.given_up.len() {
                    0 => String::new(),
                    _ if step.parts == 1 => "given up".into(),
                    some => format!("{some} given up ({})", list(&step.given_up)),
                };
                joined([parts, owned, given_up], ", ")
            }
        };
        let saved = step.saved_at.filter(|_| !is_done);
        let saved = saved.map_or_else(String::new, |saved| {
            format!("last saved {}", self.ago(saved))
        });
        joined([stands, counts(step.counts), in_files(step), saved], ", ")
    }

    /// So many starts, each with what it has done for its steps. Those that were refused one after the other are shown as one.
    fn starts(&self, whole: &Whole<'_>, shown: usize) -> String {
        let (mut text, mut told) = (String::new(), 0);
        let (mut left, mut before) = (whole.starts, None);
        for _ in 0..shown {
            let Some(start) = left.first() else {
                break;
            };
            let refused = left.iter().take_while(|start| is_refused(start)).count();
            let some = refused.max(1);
            (left, told) = (&left[some..], told + some as u64);
            text += &wrapped("  ", 4, &self.start(start, refused));
            text += &wrapped(
                "      ",
                6,
                &format!("{}, start {}", plain(&start.host), start.start),
            );
            let failure = failure_of(start);
            match &failure {
                Some(failure) if before.as_ref() == Some(failure) => {
                    text += "      for the same reason as the one above\n"
                }
                Some(failure) => text += &wrapped("      ", 6, failure),
                None => {}
            }
            before = failure.or(before);
            text += &named(
                6,
                &rows(&start.steps, |step| {
                    (plain(&step.step), self.work(start, step))
                }),
            );
        }
        match whole.run.starts.saturating_sub(told) {
            0 => text,
            more => text + &format!("  and {} more\n", number(more)),
        }
    }

    /// It can be the last one of so many that were refused.
    fn start(&self, start: &StartInfo, refused: usize) -> String {
        let long =
            |end: SystemTime| how_long(end.duration_since(start.began_at).unwrap_or_default());
        let stands = match &start.ending {
            _ if refused > 1 => {
                format!("refused, like the {} before it", number(refused as u64 - 1))
            }
            _ if refused == 1 => "refused".into(),
            Some(ending) => format!("{} after {}", plain(ending), long(end_of(start))),
            None if start.is_alive => format!("at work for {}", long(self.now)),
            None => match start.seen_at.duration_since(start.began_at) {
                Ok(time) if time >= HARDLY_ANY => format!("vanished after {}", how_long(time)),
                _ => "vanished soon after that".into(),
            },
        };
        format!(
            "{} ({}): {stands}",
            at(start.began_at),
            self.ago(start.began_at)
        )
    }

    fn work(&self, start: &StartInfo, work: &WorkInfo) -> String {
        let long =
            |end: SystemTime| how_long(end.duration_since(work.began_at).unwrap_or_default());
        let stands = match &work.ending {
            Some(ending) => format!(
                "{} after {}",
                plain(ending),
                long(work.ended_at.unwrap_or(work.seen_at))
            ),
            None if start.is_alive => format!("at work for {}", long(self.now)),
            None => format!("left after {}", long(work.seen_at)),
        };
        let parts = match work.parts {
            0 | 1 => String::new(),
            parts => many(parts, "part"),
        };
        let done = joined([stands, parts, counts(work.counts)], ", ");
        joined([done, where_time_went(work)], ". ")
    }
}

/// How much the parts of a step have written into files that do not have their names yet (R34).
fn in_files(step: &StepInfo) -> String {
    let bytes = how_much(step.files.iter().map(|file| file.bytes).sum());
    let whole = step.files.iter().filter(|file| file.whole).count();
    match step.files.len() {
        0 => String::new(),
        1 if whole == 1 => format!("{bytes} in its file, of which only the name is missing"),
        1 => format!("{bytes} in its file"),
        files if whole > 0 => {
            format!("{bytes} in {files} files, and of {whole} only the name is missing")
        }
        files => format!("{bytes} in {files} files"),
    }
}

/// Where the time of a start went in a step, most of it first.
fn where_time_went(work: &WorkInfo) -> String {
    let times = work.times;
    // A step without items has a function of its own, which counts as writing.
    let write = match times.chunks {
        0 if work.counts == Counts::default() => "in its function",
        _ => "writing or sending",
    };
    let mut all = [
        (times.read, "reading"),
        (times.work, "working on items"),
        (times.write, write),
        (times.save, "saving"),
        (times.wait, "waiting"),
    ];
    all.sort_by_key(|(time, _)| Reverse(*time));
    let sum: Duration = all.iter().map(|(time, _)| *time).sum();
    let is_worth_a_word = |time: Duration| !time.is_zero() && time >= sum / 100;
    let all = all.into_iter().filter(|(time, _)| is_worth_a_word(*time));
    let all = all.map(|(time, what)| format!("{} {what}", how_long(time)));
    let tries = match times.tries {
        0 => String::new(),
        1 => "tried again once".into(),
        tries => format!("tried again {} times", number(tries)),
    };
    joined(all.chain([tries]), ", ")
}
