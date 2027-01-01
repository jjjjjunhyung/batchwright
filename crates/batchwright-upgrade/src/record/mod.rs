//! Writes down a run of 0.1.0 that was killed in the middle, as it is in the database then. The tests of the crate go on with it.

mod mongo;
mod postgres;

use crate::old::recorded::{Around, RUN, files, job, params};
use crate::work::{Place, Said};
use batchwright::Result;
use batchwright_old::Job;
use batchwright_old::store::Store;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::{ExitCode, Stdio};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;
use tokio::time::timeout;

/// The process is killed when it has come to all of these points of the job. By then it has parts in every state.
const POINTS: [&str; 6] = ["1006", "2006", "3004", "mails", "calls", "pushes"];

/// Does the first half on a server with this address, and writes what is in the database into a file of this folder.
pub async fn record(address: &str, program: &Path, folder: &Path) -> Result<PathBuf> {
    let place = Place {
        server: address.into(),
        database: format!("upgrade_{:x}_half", std::process::id()),
    };
    let (is_mongodb, name) = match place.is_mongodb() {
        true => (true, "mongodb.json"),
        false => (false, "postgres.sql"),
    };
    let text = loop {
        match is_mongodb {
            true => mongo::make(&place).await?,
            false => postgres::make(&place).await?,
        }
        do_half(&place, program).await?;
        let text = match is_mongodb {
            true => mongo::take(&place).await?,
            false => postgres::take(&place).await?,
        };
        // Nobody should have begun the last part. But two who take one at the same moment can leave one out.
        if !text.contains("files[7]") {
            break text;
        }
    };
    let path = folder.join(name);
    std::fs::write(&path, text)?;
    Ok(path)
}

/// Starts a process that does the first half, and kills it there.
async fn do_half(place: &Place, program: &Path) -> Result<()> {
    let mut child = Command::new(program)
        .arg("half")
        .arg(serde_json::to_string(place)?)
        // It is in the row of the start.
        .env("HOSTNAME", "somewhere")
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut lines = BufReader::new(child.stdout.take().expect("a pipe")).lines();
    let mut left = BTreeSet::from(POINTS);
    while !left.is_empty() {
        let line = timeout(Duration::from_secs(60), lines.next_line()).await??;
        match line.as_deref().and_then(Said::read) {
            Some(Said::At(point)) => drop(left.remove(&*point)),
            other => return Err(format!("the process says {other:?} before {left:?}").into()),
        }
    }
    child.kill().await?;
    Ok(())
}

/// The process that is killed.
pub fn main(place: &Place) -> ExitCode {
    let runtime = tokio::runtime::Runtime::new().expect("a runtime");
    let ended = runtime.block_on(async {
        let folder = std::env::temp_dir().join(&place.database);
        files::write(&folder)?;
        match place.is_mongodb() {
            true => mongo::half(place, folder).await,
            false => postgres::half(place, folder).await,
        }
    });
    eprintln!("nobody has killed this process: {ended:?}");
    ExitCode::FAILURE
}

async fn start<A: Around>(store: &(impl Store<Tx = A::Tx> + Clone), around: &A) -> Result<()> {
    let (name, key) = RUN;
    let start = Job::new(name, key).params(&params());
    let report = start.run(store, async |cx| job(cx, around).await);
    Err(format!("the job has come to its end: {:?}", report.await?.value).into())
}

/// Says that the process has come to a point, and never comes back.
async fn stop_here(point: &str) {
    Said::At(point.into()).say();
    std::future::pending().await
}
