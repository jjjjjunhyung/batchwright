//! A job that needs no database: it calls a service for each number, ten of them at the same time, and goes on after a bad one.
//!
//! ```sh
//! cargo run -p batchwright --example without_database
//! ```
//!
//! Without a database nobody can carry the job on after a crash. With one, only the line that makes the store is another one, and the
//! type of the transaction.

use batchwright::memory::{Memory, MemoryTx};
use batchwright::{Cx, Doubt, Job, Result, list, not_sent, passing};
use std::process::ExitCode;
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::time::Duration;

async fn job(cx: Cx<MemoryTx>) -> Result<()> {
    let numbers = cx.step("send").read(list("numbers", (1..=50).collect()));
    numbers
        .at_once(10)
        .max_rejects(5)
        .send_one(Doubt::Resend, async |number, _again| call(*number).await)
        .await?;
    Ok(())
}

/// A service that is slow, busy now and then, and does not like 13.
async fn call(number: u32) -> Result<()> {
    static CALLS: AtomicU32 = AtomicU32::new(0);
    tokio::time::sleep(Duration::from_millis(20)).await;
    if number == 13 {
        return Err(not_sent("13 brings bad luck"));
    }
    if CALLS.fetch_add(1, Relaxed) % 7 == 6 {
        return Err(passing(not_sent("the service is busy")));
    }
    println!("sent {number}");
    Ok(())
}

#[tokio::main]
async fn main() -> ExitCode {
    match Job::new("numbers", 1).run(&Memory::new(), job).await {
        Ok(report) => {
            println!("{report}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("{error:?}");
            error.exit_code().into()
        }
    }
}
