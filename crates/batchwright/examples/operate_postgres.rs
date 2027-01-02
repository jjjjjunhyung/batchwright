//! A program with a job, and with all commands for somebody who operates it.
//!
//! ```sh
//! export DATABASE_URL=postgres://localhost/shop
//! alias shop='cargo run -q -p batchwright --features postgres --example operate_postgres --'
//! shop batch prepare                             # makes the tables
//! shop import 2026-12-27                         # fails: there is no file `prices.csv`
//! shop batch show import                         # which step has failed, why, and what to do now
//! touch prices.csv && shop import 2026-12-27     # goes on with that step
//! shop batch runs                                # the last runs, and how each one stands
//! shop batch check --late import=26h --idle 1h   # for an alarm: ends with 0 if all is well
//! shop batch help                                # all the others
//! ```
//!
//! Without a program of your own there is `cargo install batchwright --features cli`.

use batchwright::operate::operate;
use batchwright::postgres::{Pg, PgTx};
use batchwright::{Cx, Error, Job, Result, list};
use std::process::ExitCode;

/// In place of a job that does something.
async fn import(cx: Cx<PgTx>) -> Result<()> {
    let orders = cx.step("orders").read(list("orders", (1..=1000).collect()));
    let orders = orders.max_rejects(1).map(async |order: i64| match order {
        17 => Err("it has no customer".into()),
        order => Ok(order),
    });
    orders.write(async |_, _| Ok(())).await?;
    let prices = async |_| match std::path::Path::new("prices.csv").exists() {
        true => Ok(()),
        false => Err("there is no file `prices.csv`".into()),
    };
    cx.step("prices").run(prices).await?;
    Ok(())
}

async fn run() -> Result<ExitCode, Error> {
    let address = std::env::var("DATABASE_URL").expect("DATABASE_URL says where the runs are");
    let store = Pg::connect(&address).await?;
    let mut args = std::env::args().skip(1);
    let command = args.next().unwrap_or_default();
    if command == "batch" {
        return Ok(operate(&store, args).await);
    }
    let Some(day) = args.next().filter(|_| command == "import") else {
        eprintln!("usage: import <day> | batch <command>");
        return Ok(ExitCode::from(64));
    };
    // After five starts that came to nothing somebody has to look at it, and calls `shop batch unblock import 2026-12-27`.
    let job = Job::new("import", day).max_starts(5);
    println!("{}", job.run(&store, import).await?);
    Ok(ExitCode::SUCCESS)
}

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(code) => code,
        Err(e) => {
            eprintln!("{e:?}");
            e.exit_code().into()
        }
    }
}
