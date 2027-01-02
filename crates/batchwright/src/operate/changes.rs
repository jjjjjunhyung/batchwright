//! The commands that change something.

use super::args::{Key, short};
use super::lines::{word, words};
use super::{Operator, Trouble, refused};
use crate::store::{RunQuery, Store};
use crate::words::{many, number, plain, span};
use std::time::Duration;

/// How many items these are, behind a sentence about them. Steps without items have written something as well, so none is no news.
fn items(written: u64) -> String {
    match written {
        0 => String::new(),
        written => format!(" ({})", many(written, "item")),
    }
}

impl<S: Store> Operator<'_, S> {
    pub(super) async fn stops(&mut self, run: &Key) -> Result<(), Trouble> {
        let asked = self.store.stop(&run.job, &run.key).await?;
        self.says(&match asked {
            0 => "nobody works on it\n".into(),
            1 => "asked one process to stop. It ends after the chunk it is at\n".into(),
            asked => {
                let asked = number(asked);
                format!("asked {asked} processes to stop. They end after the chunk they are at\n")
            }
        })
    }

    pub(super) async fn unblocks(&mut self, run: &Key) -> Result<(), Trouble> {
        let info = self.find(run).await?;
        if info.state != "open" {
            let state = plain(&info.state);
            return Err(refused(format!(
                "the run {run} is {state}, so there is nothing to unblock"
            )));
        }
        let steps = self.store.steps(info.run).await?;
        self.store.unblock(&run.job, &run.key).await?;
        let parts: usize = steps.iter().map(|step| step.given_up.len()).sum();
        let parts = match parts {
            0 => "no part of it was given up".into(),
            1 => "the part that was given up can be taken again".into(),
            parts => format!(
                "the {} that were given up can be taken again",
                many(parts as u64, "part")
            ),
        };
        self.says(&format!(
            "{parts}, and `max_starts` counts from now on. Start the job again with this key\n"
        ))
    }

    /// Says what would be done, unless somebody is sure already. `command` is the one that does it.
    fn is_sure(&mut self, yes: bool, command: &str, what: &str) -> Result<(), Trouble> {
        if yes {
            return Ok(());
        }
        self.says(&format!("{what}\n"))?;
        Err(Trouble::NotSure(format!("{command} --yes")))
    }

    pub(super) async fn abandons(&mut self, run: &Key, yes: bool) -> Result<(), Trouble> {
        let info = self.find(run).await?;
        if info.state == "completed" {
            return Err(refused(format!(
                "the run {run} is completed, so there is nothing to give up"
            )));
        }
        let at_work = match info.at_work {
            0 => "Nobody works on it now".into(),
            1 => "One process works on it now, and cannot save anything after that".into(),
            more => format!(
                "{} processes work on it now, and cannot save anything after that",
                number(more)
            ),
        };
        let what = format!(
            "This gives up the run {run}. What it has written stays where it is{}. {at_work}. Every later start is refused, until `again` \
             begins it anew from the beginning.",
            items(info.counts.written)
        );
        self.is_sure(yes, &format!("abandon {run}"), &what)?;
        self.store.abandon(&run.job, &run.key).await?;
        self.says(&format!("the run {run} is given up\n"))
    }

    pub(super) async fn begins_anew(&mut self, run: &Key, yes: bool) -> Result<(), Trouble> {
        let info = self.find(run).await?;
        if info.state == "open" {
            return Err(refused(format!(
                "the run {run} is open, and its next start goes on with it. To begin it anew all the same, give it up before: abandon {run}"
            )));
        }
        let next = info.round + 1;
        let what = format!(
            "This begins the run {run} anew, as round {next}. The next start does all of its work once more. What round {} has written stays \
             where it is{}.",
            info.round,
            items(info.counts.written)
        );
        self.is_sure(yes, &format!("again {run}"), &what)?;
        self.store.again(&run.job, &run.key).await?;
        self.says(&format!(
            "round {next} of the run {run} can begin. Start the job with this key\n"
        ))
    }

    pub(super) async fn drops_step(
        &mut self,
        run: &Key,
        step: &str,
        yes: bool,
    ) -> Result<(), Trouble> {
        let info = self.find(run).await?;
        let steps = self.store.steps(info.run).await?;
        // If it is not there or the run is not open, the store refuses it.
        if let Some(its) = steps
            .iter()
            .find(|its| its.step == step && info.state == "open")
        {
            let what = format!(
                "This ends the step `{}` of the run {run} without a result, with {} of {} done. What it has written stays where it is{}. \
                 The run can be completed without it then. A program that still has the step gets an error for it.",
                plain(step),
                number(its.done),
                many(its.parts, "part"),
                items(its.counts.written)
            );
            self.is_sure(yes, &format!("drop-step {run} {}", word(step)), &what)?;
        }
        self.store.drop_step(&run.job, &run.key, step).await?;
        self.says(&format!(
            "the step `{}` of the run {run} has ended without a result\n",
            plain(step)
        ))
    }

    pub(super) async fn deletes(&mut self, age: Duration, yes: bool) -> Result<(), Trouble> {
        if !yes {
            let most = 1_000;
            let old = RunQuery::new().ended_before(age).limit(most);
            let old = self.store.runs(&old).await?;
            let Some(one) = old.first() else {
                return self.says(&format!("no run ended longer ago than {}\n", span(age)));
            };
            let count = match old.len() as u64 {
                count if count == u64::from(most) => format!("{} runs or more", number(count)),
                count => many(count, "run"),
            };
            let one = words(&one.job, &one.key);
            let what = format!(
                "This deletes {count} with everything about them, such as {one}. A start with one of their keys does its work once more \
                 after that."
            );
            self.is_sure(yes, &format!("delete {}", short(age)), &what)?;
        }
        let deleted = self.store.delete(age).await?;
        self.says(&format!("deleted {}\n", many(deleted, "run")))
    }
}
