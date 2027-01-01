//! Looks at the runs in a database, and changes them.
//!
//! ```sh
//! export DATABASE_URL=postgres://localhost/shop
//! alias operate='cargo run -q -p batchwright --features postgres --example operate_postgres --'
//! operate runs                                          # the last ones, or `runs import-orders`
//! operate show import-orders 2026-12-27                 # how far it is, and what was set aside
//! operate stop import-orders 2026-12-27                 # asks the processes that work on it
//! operate abandon import-orders 2026-12-27              # nobody can go on with it
//! operate again import-orders 2026-12-27                # does a completed or abandoned one once more
//! operate unblock import-orders 2026-12-27              # lets the parts be tried again that were given up
//! operate drop-step import-orders 2026-12-27 "old step" # ends one that the program does not have any more
//! operate delete 90                                     # those that ended more than 90 days ago
//! ```

use batchwright::postgres::Pg;
use batchwright::store::{RunInfo, RunQuery, StepInfo};
use batchwright::{Result, store::Store};
use std::time::{Duration, SystemTime};

const USAGE: &str = "usage: operate_postgres runs [job] | show|stop|abandon|again|unblock <job> <key> | \
                     drop-step <job> <key> <step> | delete <days>";

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let args: Vec<_> = args.iter().map(String::as_str).collect();
    let store = Pg::connect(&std::env::var("DATABASE_URL")?).await?;
    match args[..] {
        ["runs"] => show_all(&store, RunQuery::new()).await?,
        ["runs", job] => show_all(&store, RunQuery::new().job(job)).await?,
        ["show", job, key] => show(&store, job, key).await?,
        ["stop", job, key] => {
            let asked = store.stop(job, key).await?;
            println!("asked {asked} processes. They end after the chunk they are at");
        }
        ["abandon", job, key] => store.abandon(job, key).await?,
        ["again", job, key] => store.again(job, key).await?,
        ["unblock", job, key] => store.unblock(job, key).await?,
        ["drop-step", job, key, step] => store.drop_step(job, key, step).await?,
        ["delete", days] => {
            let days = Duration::from_secs(days.parse::<u64>()? * 24 * 60 * 60);
            println!("deleted {} runs", store.delete(days).await?);
        }
        _ => return Err(USAGE)?,
    }
    Ok(())
}

async fn show_all(store: &Pg, query: RunQuery) -> Result<()> {
    for run in store.runs(&query).await? {
        println!("{}", in_words(&run));
    }
    Ok(())
}

async fn show(store: &Pg, job: &str, key: &str) -> Result<()> {
    let runs = store.runs(&RunQuery::new().job(job).limit(10_000)).await?;
    let run = runs.iter().find(|run| run.key == key);
    let run = run.ok_or_else(|| format!("there is no run `{key}` of `{job}`"))?;
    println!("{}", in_words(run));
    for step in store.steps(run.run).await? {
        println!("{}", step_in_words(&step));
    }
    for reject in store.rejects(run.run, 0, 100).await? {
        let (kind, step, position) = (reject.kind, reject.step, reject.position);
        println!(
            "  set aside ({kind}) in `{step}` at {position}: {}",
            reject.reason
        );
    }
    Ok(())
}

/// What an operator wants to know first: whether somebody works on it, and if not, why.
fn in_words(run: &RunInfo) -> String {
    let state = match (&*run.state, &run.last_start) {
        ("open", None) => "waits for its first start".into(),
        ("open", Some(last)) if last.is_alive => format!("is worked on by {}", last.host),
        ("open", Some(last)) => match (&last.ending, &last.failure) {
            (None, _) => format!(
                "was left by {}, which has vanished {}",
                last.host,
                ago(last.seen_at)
            ),
            (Some(how), None) => format!("is open, and its last start {how} {}", ago(last.seen_at)),
            (Some(how), Some(why)) => format!(
                "is open, and its last start {how} {}: {why}",
                ago(last.seen_at)
            ),
        },
        (state, _) => format!("was {state} {}", run.ended_at.map_or(String::new(), ago)),
    };
    format!("{} {} (round {}) {state}", run.job, run.key, run.round)
}

fn step_in_words(step: &StepInfo) -> String {
    let counts = step.counts;
    let state = match &step.failure {
        Some(why) => format!("ended without a result: {why}"),
        None if step.done == step.parts => "done".into(),
        None if !step.given_up.is_empty() => format!("the parts {:?} were given up", step.given_up),
        None => format!(
            "{} of {} parts done, {} at work",
            step.done, step.parts, step.owned
        ),
    };
    format!(
        "  `{}` {state}. {} read, {} written, {} set aside",
        step.step, counts.read, counts.written, counts.rejected
    )
}

fn ago(time: SystemTime) -> String {
    let seconds = time.elapsed().unwrap_or_default().as_secs();
    match seconds {
        0..120 => format!("{seconds} seconds ago"),
        120..7200 => format!("{} minutes ago", seconds / 60),
        7200..172_800 => format!("{} hours ago", seconds / 3600),
        _ => format!("{} days ago", seconds / 86_400),
    }
}
