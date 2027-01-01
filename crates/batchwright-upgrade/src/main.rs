//! Kills processes of two versions that share their runs, and counts what is left.
//!
//! ```sh
//! batchwright-upgrade <address> <first seed> <cases> [<cases side by side> [<step>]]
//! ```
//!
//! The seed also decides who works on the run and who has made the tables, see `Plan::new`. With a step of 12 both stay the same.
//! So 2 as the first seed and this step is for processes of both versions that work at the same time, while the new one brings
//! the tables of the old one up to date.
//!
//! The address is that of a server on which this can make databases, such as
//! `postgres://postgres:secret@127.0.0.1:5432/postgres` or
//! `mongodb://127.0.0.1:27017/?directConnection=true&replicaSet=rs`. They are removed again, unless a case goes wrong.
//!
//! ```sh
//! batchwright-upgrade record <address> crates/batchwright/tests/run-0.1.0
//! ```
//!
//! This writes down a run of 0.1.0 that was killed in the middle, for the tests of the crate.

use batchwright::Result;
use batchwright_upgrade::work::{By, Work};
use batchwright_upgrade::{Mongodb, Postgres, new, old, play_all, record};
use std::path::Path;
use std::process::ExitCode;

fn main() -> ExitCode {
    let args: Vec<_> = std::env::args().skip(1).collect();
    let args: Vec<_> = args.iter().map(String::as_str).collect();
    // The parent has written what comes after the first word.
    match args[..] {
        ["worker", work] => {
            let work: Work = serde_json::from_str(work).expect("no odd work");
            return match work.by {
                By::Old => old::program::main(work),
                By::New => new::program::main(work),
            };
        }
        ["half", place] => {
            let place = serde_json::from_str(place).expect("no odd place");
            return record::main(&place);
        }
        _ => {}
    }
    let runtime = tokio::runtime::Runtime::new().expect("a runtime");
    match runtime.block_on(parent(&args)) {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(e) => {
            eprintln!("{e}");
            ExitCode::FAILURE
        }
    }
}

/// Returns whether everything was right.
async fn parent(args: &[&str]) -> Result<bool> {
    let program = std::env::current_exe()?;
    if let ["record", address, folder] = *args {
        let path = record::record(address, &program, Path::new(folder)).await?;
        println!("{}", path.display());
        return Ok(true);
    }
    let (Some(address), 3..=5) = (args.first(), args.len()) else {
        Err("batchwright-upgrade <address> <first seed> <cases> [<cases side by side> [<step>]]")?
    };
    let number = |at: usize, unless_given| -> Result<u64> {
        Ok(args.get(at).map_or(Ok(unless_given), |text| text.parse())?)
    };
    let (first, cases) = (number(1, 0)?, number(2, 0)?);
    let (side_by_side, step) = (number(3, 8)? as usize, number(4, 1)?);
    let seeds = (0..cases).map(|n| first + n * step);
    let total = match address.starts_with("mongodb") {
        true => play_all::<Mongodb>(address, program, seeds, side_by_side).await?,
        false => play_all::<Postgres>(address, program, seeds, side_by_side).await?,
    };
    total.print();
    Ok(total.wrong.is_empty())
}
