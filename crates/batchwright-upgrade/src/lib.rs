//! Lets processes with the published version of the crate and with the one of this repository work on the same runs, kills them,
//! and looks at what is left. It is the same job for both versions: `src/program` is compiled twice.

mod check;
mod files;
pub mod new;
pub mod old;
mod plan;
pub mod record;
mod scene;
mod server;
mod tools;
pub mod work;

pub use plan::{Kind, Plan};
pub use server::{Mongodb, Postgres, Server};

use batchwright::Result;
use futures_util::stream::{self, StreamExt};
use scene::{Story, play, undisturbed};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::{Duration, Instant};
use tools::Tools;
use work::{By, Said};

/// What became of many cases.
#[derive(Debug, Default)]
pub struct Total {
    cases: u32,
    kinds: BTreeMap<Kind, u32>,
    processes: BTreeMap<By, u32>,
    killed: BTreeMap<String, u32>,
    frozen: u32,
    held_up: u32,
    stopped: u32,
    unblocked: u32,
    refused: u32,
    overloaded: u32,
    anew: u32,
    longest: Duration,
    took: Duration,
    /// The seeds of the cases that went wrong.
    pub wrong: Vec<u64>,
}

/// Plays the cases with these seeds, some of them side by side. Before that both versions do the job alone and undisturbed.
pub async fn play_all<S: Server>(
    address: &str,
    program: PathBuf,
    seeds: impl IntoIterator<Item = u64>,
    side_by_side: usize,
) -> Result<Total> {
    let began = Instant::now();
    let tools = Tools::<S>::new(address, program).await?;
    let reference = undisturbed(&tools, By::Old).await?;
    let other = undisturbed(&tools, By::New).await?;
    let differences = reference.differences(&other);
    if !differences.is_empty() {
        let differences = differences.join("\n");
        return Err(format!("the new version does something else:\n{differences}").into());
    }
    let (tools, reference) = (&tools, &reference);
    let case = |seed| async move {
        let (plan, began) = (Plan::new(seed), Instant::now());
        let story = play(tools, reference, &plan).await;
        (plan, story, began.elapsed())
    };
    let mut played = stream::iter(seeds).map(case).buffer_unordered(side_by_side);
    let mut total = Total::default();
    while let Some((plan, story, took)) = played.next().await {
        let story = story.unwrap_or_else(|e| {
            let mut none = Story::default();
            none.wrong.push(format!("the case cannot be played: {e}"));
            none
        });
        total.add(&plan, story, took);
    }
    drop(played);
    total.took = began.elapsed();
    tools.clean_up(total.wrong.is_empty()).await?;
    Ok(total)
}

impl Total {
    fn add(&mut self, plan: &Plan, story: Story, took: Duration) {
        let is_wrong = !story.wrong.is_empty();
        println!(
            "{} seed {} ({:?}, tables of {:?}): {} processes, {} killed, {:.1} s",
            if is_wrong { "WRONG" } else { "ok   " },
            plan.seed,
            plan.kind,
            plan.made_by,
            story.processes.len(),
            story.killed.len(),
            took.as_secs_f64()
        );
        for wrong in &story.wrong {
            println!("      {wrong}");
        }
        if is_wrong {
            if self.wrong.is_empty() {
                // It may be somewhere where nobody can look at the file any more.
                println!("{}", story.tell());
            }
            self.wrong.push(plan.seed);
        }
        self.cases += 1;
        *self.kinds.entry(plan.kind).or_default() += 1;
        for process in &story.processes {
            *self.processes.entry(process.life.by).or_default() += 1;
            self.held_up += u32::from(process.said.contains(&Said::HeldUp));
        }
        for point in story.killed {
            // Without numbers, so that there are not too many of them.
            let point = point.replace(|c: char| c.is_ascii_digit(), "");
            *self.killed.entry(point.trim().into()).or_default() += 1;
        }
        self.frozen += story.frozen;
        self.stopped += story.stopped;
        self.unblocked += story.unblocked;
        self.refused += story.refused;
        self.overloaded += story.overloaded;
        self.anew += story.anew;
        self.longest = self.longest.max(took);
    }

    /// Says what has happened in all of them.
    pub fn print(&self) {
        let Total {
            cases,
            kinds,
            processes,
            killed,
            frozen,
            held_up,
            stopped,
            unblocked,
            refused,
            overloaded,
            anew,
            longest,
            took,
            wrong,
        } = self;
        let kills: u32 = killed.values().sum();
        println!("\n{cases} cases in {took:.0?}, the longest took {longest:.1?}: {kinds:?}");
        println!(
            "processes: {processes:?}, {kills} killed, {frozen} frozen, {held_up} have stood still for a while, \
             {refused} refused because of another parameter, {overloaded} failed because the server had too much to do"
        );
        println!(
            "runs: asked to stop {stopped} times, unblocked {unblocked} times, begun anew {anew} times"
        );
        println!("killed after they have said: {killed:?}");
        println!("{} WRONG {wrong:?}", wrong.len());
        if let Some(seed) = wrong.first() {
            println!("to play one of them again: batchwright-upgrade <address> {seed} 1");
        }
    }
}
