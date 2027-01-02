//! Writes the orders of a day into one packed file, and sends it away. Kill it at any moment and start it again. How that works is in `export.rs`.
//!
//! ```sh
//! docker compose up -d --wait postgres     # in the folder `examples`
//! docker compose exec postgres psql -U postgres -d export -c "insert into orders
//!     select id, '2027-01-01', 'C' || id % 99, id % 1000 from generate_series(1, 1000000) as id"
//! cargo run -p export-file --bin archive -- target/archive     # in another window, in place of whoever gets the file
//! cargo run -p export-file -- 2027-01-01 target
//! gunzip -c target/archive/orders-2027-01-01.csv.gz | head
//! ```
//!
//! The next start goes on with what is in the folder. So that has to outlive the process, and in a container it needs a volume.

mod export;

use batchwright::postgres::Pg;
use batchwright::{Error, Job};
use export::export;
use std::env::var;
use std::path::Path;
use std::process::ExitCode;
use std::time::Duration;

async fn run(day: &str, folder: &Path) -> Result<(), Error> {
    let address = var("DATABASE_URL");
    let address = address.unwrap_or("postgres://postgres:batch@127.0.0.1/export".into());
    let to = var("ARCHIVE").unwrap_or("http://127.0.0.1:8081".into());
    let store = Pg::connect(&address).await?;
    store.prepare().await?;
    let job = Job::new("export-orders", day).stop_on_signals();
    let job = job.stop_within(Duration::from_secs(25));
    let report = job.run(&store, async |cx| {
        export(cx, &store, day, folder, &to).await
    });
    println!("{}", report.await?);
    Ok(())
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt().init();
    let args: Vec<_> = std::env::args().collect();
    let [_, day, folder] = &args[..] else {
        eprintln!("usage: export-file <day> <folder>");
        return ExitCode::from(64);
    };
    match run(day, Path::new(folder)).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error:?}");
            error.exit_code().into()
        }
    }
}
