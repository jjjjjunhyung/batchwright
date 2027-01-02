//! The runs, their items and what is not well, in words.

use super::lines::{WIDTH, cut, joined, word, words, wrapped};
use crate::store::{Counts, RejectInfo, RunInfo, StartInfo};
use crate::words::{ago, how_long, many, number, plain, span};
use std::time::{Duration, SystemTime};

/// Says how things stand.
pub(super) struct Teller {
    /// By the clock of the database, because all other times are.
    pub now: SystemTime,
}

/// How a run stands.
pub(super) enum Standing<'a> {
    /// Nobody has started it since `again`.
    New,
    AtWork(&'a StartInfo),
    /// Its last start has ended like this.
    Ended(&'a StartInfo, &'a str),
    /// The process of its last start is gone.
    Vanished(&'a StartInfo),
    /// It is completed or was given up.
    Over,
}

impl<'a> Standing<'a> {
    pub fn of(run: &'a RunInfo) -> Self {
        match &run.last_start {
            _ if run.state != "open" => Standing::Over,
            None => Standing::New,
            Some(last) if last.is_alive => Standing::AtWork(last),
            Some(last) => match &last.ending {
                Some(ending) => Standing::Ended(last, ending),
                None => Standing::Vanished(last),
            },
        }
    }
}

/// When a start has ended, or was heard of last.
pub(super) fn end_of(start: &StartInfo) -> SystemTime {
    start.ended_at.unwrap_or(start.seen_at)
}

/// Why it has ended.
pub(super) fn failure_of(start: &StartInfo) -> Option<String> {
    start.failure.as_deref().map(plain)
}

/// How much was left out in a run, if that is anything.
pub(super) fn aside(run: &RunInfo) -> String {
    let Counts {
        rejected, in_doubt, ..
    } = run.counts;
    let count = |count, what| match count {
        0 => String::new(),
        count => format!("{} {what}", number(count)),
    };
    joined(
        [count(rejected, "set aside"), count(in_doubt, "in doubt")],
        ", ",
    )
}

/// What is wrong with an item, and why. Nothing is said twice if the reason has the same words.
fn what_is_wrong(kind: &str, reason: &str) -> String {
    let what = match kind {
        "read" => "cannot be read",
        "work" => "its function has failed",
        "write" => "the database refuses it",
        "send" => "cannot be sent",
        "doubt" => "may have been sent",
        other => other,
    };
    // With 0.1.0 the reason of an item that did not go out begins like this.
    let reason = reason.strip_prefix("nothing was sent: ").unwrap_or(reason);
    match ["send", "doubt"].contains(&kind) && reason.starts_with("it may have been sent") {
        true => reason.into(),
        false => format!("{what}: {reason}"),
    }
}

/// What a run has come to.
fn became(run: &RunInfo) -> String {
    let written = match run.counts.written {
        0 => String::new(),
        written => format!("{} written", number(written)),
    };
    let left_out = match run.left_out {
        0 => String::new(),
        left_out => many(left_out, "step") + " without a result",
    };
    joined([written, aside(run), left_out], ", ")
}

impl Teller {
    pub fn since(&self, time: SystemTime) -> Duration {
        self.now.duration_since(time).unwrap_or_default()
    }

    pub fn ago(&self, time: SystemTime) -> String {
        ago(self.since(time))
    }

    /// How a run stands, and since when: `failed 5 hours ago`
    pub fn stands(&self, run: &RunInfo) -> String {
        match Standing::of(run) {
            Standing::New => "waits for its first start".into(),
            Standing::AtWork(last) => {
                let since = how_long(self.since(last.began_at));
                match run.at_work {
                    0 | 1 => format!("at work for {since}"),
                    more => format!("at work for {since}, {} processes", number(more)),
                }
            }
            // A failover has taken the end of the run back.
            Standing::Ended(last, "completed") => {
                format!("open, completed {} before", self.ago(end_of(last)))
            }
            Standing::Ended(last, ending) => {
                format!("{} {}", plain(ending), self.ago(end_of(last)))
            }
            Standing::Vanished(last) => format!("vanished {}", self.ago(last.seen_at)),
            Standing::Over => {
                let ended = run.ended_at.map(|ended| self.ago(ended));
                joined([plain(&run.state), ended.unwrap_or_default()], " ")
            }
        }
    }

    /// A line for each run, and below it why the last start has failed.
    pub fn runs(&self, runs: &[RunInfo]) -> String {
        let rows = runs.iter().map(|run| {
            let stands = match run.round {
                1 => self.stands(run),
                round => format!("{}, round {round}", self.stands(run)),
            };
            [word(&run.job), word(&run.key), stands, became(run)]
        });
        let rows: Vec<_> = rows.collect();
        // A long name is no reason to push all others away.
        let [first, second, third] = [0, 1, 2].map(|column: usize| {
            let lengths = rows.iter().map(|row| row[column].chars().count());
            lengths.filter(|length| *length <= 40).max().unwrap_or(0)
        });
        let mut text = String::new();
        for (run, [job, key, stands, became]) in runs.iter().zip(&rows) {
            let line = format!("{job:first$}  {key:second$}  {stands:third$}  {became}");
            text += line.trim_end();
            text.push('\n');
            if let Standing::Ended(
                StartInfo {
                    failure: Some(failure),
                    ..
                },
                _,
            ) = Standing::of(run)
            {
                text += &format!("    {}\n", cut(&plain(failure), WIDTH - 4));
            }
        }
        text
    }

    pub fn reject(&self, reject: &RejectInfo) -> String {
        let RejectInfo {
            step,
            part,
            position,
            kind,
            reason,
            item,
            created_at,
        } = reject;
        let (step, position) = (plain(step), plain(&position.to_string()));
        let ago = self.ago(*created_at);
        let text = format!(
            "{step}[{part}] at {position}, {ago}: {}",
            what_is_wrong(&plain(kind), &plain(reason))
        );
        let item = item.as_deref().map(|item| wrapped("    ", 4, &plain(item)));
        wrapped("", 4, &text) + &item.unwrap_or_default()
    }

    /// Nobody has completed a run of this job for so long. `last` is the last one, if there is any.
    pub fn is_late(&self, job: &str, most: Duration, last: Option<&RunInfo>) -> String {
        let last = match last {
            Some(last) => format!(
                ". The last one is {}, {}",
                word(&last.key),
                self.stands(last)
            ),
            None => ", nor before that".into(),
        };
        format!(
            "late: no run of {} was completed in the last {}{last}\n",
            word(job),
            span(most)
        )
    }

    pub fn is_idle(&self, run: &RunInfo) -> String {
        let failure = run.last_start.as_ref().and_then(failure_of);
        let failure = failure
            .map(|failure| cut(&failure, 200))
            .unwrap_or_default();
        let who = format!(
            "idle: nobody works on {}, {}",
            words(&run.job, &run.key),
            self.stands(run)
        );
        joined([who, failure], ": ") + "\n"
    }

    pub fn is_unclean(&self, run: &RunInfo) -> String {
        format!(
            "unclean: {}, {}: {}\n",
            words(&run.job, &run.key),
            self.stands(run),
            became(run)
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 0.1.0 has written some of these in other words, and a job can change them (`Job::mask`).
    #[test]
    fn r40_a_reason_says_nothing_twice() {
        for (kind, reason, text) in [
            ("send", "status 422", "cannot be sent: status 422"),
            (
                "send",
                "nothing was sent: status 422",
                "cannot be sent: status 422",
            ),
            (
                "send",
                "it may have been sent, and fails now: status 422",
                "it may have been sent, and fails now: status 422",
            ),
            ("doubt", "it may have been sent", "it may have been sent"),
            (
                "doubt",
                "it may have been sent: reset",
                "it may have been sent: reset",
            ),
            ("doubt", "see the log", "may have been sent: see the log"),
            (
                "work",
                "it may have been sent",
                "its function has failed: it may have been sent",
            ),
            ("later", "no idea", "later: no idea"),
        ] {
            assert_eq!(what_is_wrong(kind, reason), text);
        }
    }
}
