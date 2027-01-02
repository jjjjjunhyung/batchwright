//! The commands that only look.

use super::args::{Key, short};
use super::lines::{word, wrapped};
use super::show::{Whole, count_saves_as_heard};
use super::{NOT_WELL, Operator, Trouble, json, refused};
use crate::store::{RunInfo, RunQuery, StartInfo, Store};
use std::time::Duration;

/// How many items are read at once. All of them can be more than there is memory.
const ITEMS: u32 = 1_000;

/// What an operator has to know about the items that may have been sent.
const IN_DOUBT: &str = "Nobody knows whether those that may have been sent have arrived, and no start sends them again. So look whether they are \
                        there. What is missing has to be sent in another way.";

/// How many starts of a run are read at least. Many of them can have been refused, and say little.
const STARTS: u32 = 100;

/// Whether there can be more runs than these.
fn is_full(runs: &[RunInfo], query: &RunQuery) -> bool {
    runs.len() as u64 == u64::from(query.most())
}

impl<S: Store> Operator<'_, S> {
    pub(super) async fn runs(&mut self, query: &RunQuery, json: bool) -> Result<(), Trouble> {
        let runs = self.store.runs(query).await?;
        if json {
            let lines = runs.iter().map(|run| json::line(json::run(run)));
            return self.says(&lines.collect::<String>());
        }
        if runs.is_empty() {
            return self.says("there are none\n");
        }
        let text = self.teller().await?.runs(&runs);
        self.says(&text)?;
        if is_full(&runs, query) {
            self.says("There can be more of them, see `--limit`.\n")?;
        }
        Ok(())
    }

    pub(super) async fn shows(
        &mut self,
        job: String,
        key: Option<String>,
        shown: u32,
        json: bool,
    ) -> Result<(), Trouble> {
        let mut run = match key {
            Some(key) => self.find(&Key { job, key }).await?,
            None => {
                let last = RunQuery::new().job(&*job).limit(1);
                let last = self.store.runs(&last).await?.pop();
                last.ok_or_else(|| refused(format!("there is no run of {}", word(&job))))?
            }
        };
        let steps = self.store.steps(run.run).await?;
        let mut starts = self.last_starts(run.run, shown).await?;
        let shown = shown as usize;
        let text = match json {
            true => json::line(json::whole(
                &run,
                &steps,
                &starts[..shown.min(starts.len())],
            )),
            false => {
                count_saves_as_heard(&mut run, &steps, &mut starts);
                let whole = Whole {
                    run: &run,
                    steps: &steps,
                    starts: &starts,
                };
                self.teller().await?.whole(&whole, shown)
            }
        };
        self.says(&text)
    }

    /// So many at least, and more as long as none among them has begun: somebody can have been refused every minute for days.
    async fn last_starts(&self, run: i64, shown: u32) -> Result<Vec<StartInfo>, Trouble> {
        let mut some = shown.max(STARTS);
        loop {
            let starts = self.store.starts(run, some).await?;
            let has_begun = |start: &StartInfo| start.ending.as_deref() != Some("refused");
            if starts.len() < some as usize || starts.iter().any(has_begun) {
                return Ok(starts);
            }
            some = some.saturating_mul(10);
        }
    }

    pub(super) async fn rejects(
        &mut self,
        run: &Key,
        (mut skip, limit): (u64, Option<u64>),
        json: bool,
    ) -> Result<(), Trouble> {
        let run = self.find(run).await?;
        let teller = self.teller().await?;
        let (mut left, mut are_some) = (limit.unwrap_or(u64::MAX), false);
        let mut are_in_doubt = false;
        loop {
            let some = u32::try_from(left).unwrap_or(u32::MAX).min(ITEMS);
            let items = self.store.rejects(run.run, skip, some).await?;
            are_in_doubt |= items.iter().any(|item| item.kind == "doubt");
            let text = items.iter().map(|item| match json {
                true => json::line(json::reject(item)),
                false => teller.reject(item),
            });
            self.says(&text.collect::<String>())?;
            let count = items.len() as u64;
            (skip, left, are_some) = (skip + count, left - count, are_some || count > 0);
            if left == 0 || count < u64::from(some) {
                break;
            }
        }
        match are_some || json {
            true if are_in_doubt && !json => self.says(&wrapped("", 0, IN_DOUBT)),
            true => Ok(()),
            false => self.says("there are none\n"),
        }
    }

    /// Returns the code to end with. For `unclean` it is how long ago a run can have been completed.
    pub(super) async fn checks(
        &mut self,
        late: &[(String, Duration)],
        idle: Option<Duration>,
        unclean: Option<Duration>,
        json: bool,
    ) -> Result<u8, Trouble> {
        let (teller, mut said) = (self.teller().await?, vec![]);
        for (job, most) in late {
            let completed = |time| RunQuery::new().job(&**job).completed_within(time);
            let in_time = self.store.runs(&completed(*most).limit(1)).await?;
            if !in_time.is_empty() {
                continue;
            }
            // The one that was completed last, which does not have to be the one that began last.
            let before = self.store.runs(&completed(Duration::MAX)).await?;
            let last = before.iter().max_by_key(|run| run.ended_at);
            said.push(match json {
                true => json::line(json::problem("late", job, last)),
                false => teller.is_late(job, *most, last),
            });
        }
        let idle = idle.map(|time| {
            let option = format!("--idle {}", short(time));
            ("idle", RunQuery::new().idle(time), option)
        });
        let unclean = unclean.map(|time| {
            let query = RunQuery::new().unclean().completed_within(time);
            ("unclean", query, "--unclean".into())
        });
        for (problem, query, option) in [idle, unclean].into_iter().flatten() {
            let runs = self.store.runs(&query).await?;
            said.extend(runs.iter().map(|run| match json {
                true => json::line(json::problem(problem, &run.job, Some(run))),
                false if problem == "idle" => teller.is_idle(run),
                false => teller.is_unclean(run),
            }));
            if !json && is_full(&runs, &query) {
                said.push(format!(
                    "{problem}: there can be more of them, see `runs {option} --limit 1000`\n"
                ));
            }
        }
        if said.is_empty() {
            if !json {
                self.says("all is well\n")?;
            }
            return Ok(0);
        }
        match self.says(&said.concat()) {
            // The code says it all the same.
            Ok(()) | Err(Trouble::NobodyReads) => Ok(NOT_WELL),
            Err(trouble) => Err(trouble),
        }
    }
}
