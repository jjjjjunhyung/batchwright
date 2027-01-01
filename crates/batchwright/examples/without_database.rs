//! A job that needs no database: it calls a service for each number, some of them at the same time, and goes on after bad ones.
//!
//! ```sh
//! cargo run -p batchwright --example without_database
//! ```
//!
//! Without a database nobody can carry the job on after a crash. With one, only the line that makes the store is another one, and the
//! type of the transaction.

use batchwright::memory::{Memory, MemoryTx};
use batchwright::{Cx, Doubt, Job, Result, not_sent, pages, passing};
use futures_util::future::join_all;
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<()> {
    let report = Job::new("numbers", 1).run(&Memory::new(), job).await?;
    for step in report.steps {
        println!("{step:?}");
    }
    Ok(())
}

async fn job(cx: Cx<MemoryTx>) -> Result<()> {
    let page = async |after: Option<u32>| Ok((after.unwrap_or(0) + 1..=50).take(20).collect());
    let numbers = cx
        .step("send")
        .read(pages("number", page, |number| *number));
    let send = async |numbers: &[u32], _again| Ok(join_all(numbers.iter().map(call)).await);
    numbers
        .chunks(10)
        .max_rejects(5)
        .send_each(Doubt::Resend, send)
        .await?;
    Ok(())
}

/// A service that is slow, busy now and then, and does not like 13.
async fn call(number: &u32) -> Result<()> {
    static CALLS: AtomicU32 = AtomicU32::new(0);
    tokio::time::sleep(Duration::from_millis(20)).await;
    if number == &13 {
        return Err(not_sent("13 brings bad luck"));
    }
    if CALLS.fetch_add(1, Relaxed) % 7 == 6 {
        return Err(passing(not_sent("the service is busy")));
    }
    println!("sent {number}");
    Ok(())
}
