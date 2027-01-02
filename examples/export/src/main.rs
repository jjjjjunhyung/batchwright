//! Writes the orders of a day into one packed file, and sends it away. Kill it at any moment and start it again.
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
//! One step writes the pieces of the file, several at the same time, and the next one puts them together. They are packed already, and nobody
//! has to unpack them for that: some files of gzip one behind the other are one such file again.
//!
//! The next start goes on with what is in the folder. So that has to outlive the process, and in a container it needs a volume.

use batchwright::postgres::{Pg, PgTx, rows};
use batchwright::{Cx, Error, Job, OutFile, Result, csv_line, passing};
use flate2::{Compression, write::GzEncoder};
use std::env::var;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::Path;
use std::process::ExitCode;
use std::time::Duration;

#[derive(serde::Serialize, sqlx::FromRow)]
struct Order {
    id: i64,
    customer: String,
    amount: i64,
}

async fn export(cx: Cx<PgTx>, store: &Pg, day: &str, folder: &Path, to: &str) -> Result<()> {
    // A step of its own, because every start has to know how many pieces there are.
    let split = cx.step("split").tx(async |tx| split(tx, day).await);
    let ranges: Vec<(i64, i64)> = split.await?;
    let piece = |number: usize| folder.join(format!("orders-{day}.{number}.csv.gz"));

    let pieces = cx.step("write").parts(async || Ok(ranges.clone()));
    let write = pieces.each(4, async |part, (first, last)| {
        let sql =
            "select id, customer, amount from orders where day = $1::date and id between $2 and $3";
        let orders = rows::<Order>(store, sql).bind(day).bind(first).bind(last);
        let orders = part.read(orders.key("id")).chunks(10_000);
        let file = OutFile::new(piece(part.number())).pack(gzip);
        orders
            .map(async |order| csv_line(&order))
            .write_to(file)
            .await?;
        Ok(())
    });
    write.await?;

    let whole = folder.join(format!("orders-{day}.csv.gz"));
    let put_together = cx.step("put together").run(async |_again| {
        // Under another name first, so that nobody finds half of it.
        let draft = whole.with_extension("new");
        let mut file = File::create(&draft)?;
        file.write_all(&gzip(b"id,customer,amount\n")?)?;
        for number in 0..ranges.len() {
            io::copy(&mut File::open(piece(number))?, &mut file)?;
        }
        file.sync_all()?;
        fs::rename(draft, &whole)?;
        // The disk has the name as well before this step is done. Nobody puts the file together once more after that.
        Ok(File::open(folder)?.sync_all()?)
    });
    put_together.await?;

    let send = cx.step("send");
    send.run(async |again| send_to(to, &whole, again).await)
        .await?;

    // Not in the step that needs them: if the process dies at the end of that one, the next start does it again.
    let tidy_up = cx.step("tidy up").run(async |_again| {
        for number in 0..ranges.len() {
            match fs::remove_file(piece(number)) {
                Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error.into()),
                _ => {}
            }
        }
        Ok(())
    });
    tidy_up.await?;
    Ok(())
}

/// Ranges of ids with about as many orders in each. The day is over, so none comes in between any more.
async fn split(tx: &mut PgTx, day: &str) -> Result<Vec<(i64, i64)>> {
    let sql = "select min(id), max(id)
               from (select id, ntile(16) over (order by id) as piece from orders where day = $1::date) as orders
               group by piece order by piece";
    Ok(sqlx::query_as(sql).bind(day).fetch_all(&mut **tx).await?)
}

fn gzip(bytes: &[u8]) -> Result<Vec<u8>> {
    let mut packed = GzEncoder::new(vec![], Compression::default());
    packed.write_all(bytes)?;
    Ok(packed.finish()?)
}

/// Puts the file there unless there is one with its name. S3 and other stores know this header as well.
///
/// The process can die when the file has arrived and nobody has heard of it, and an answer can get lost. Then this is called once more, and the
/// other side has the file already. Only `again` says whether that can be this one.
async fn send_to(address: &str, path: &Path, again: bool) -> Result<()> {
    let name = path.file_name().and_then(|name| name.to_str());
    let address = format!("{address}/{}", name.ok_or("the file has no name")?);
    let file = tokio::fs::File::open(path).await?;
    let put = reqwest::Client::new()
        .put(address)
        .header("If-None-Match", "*")
        .header("Content-Length", file.metadata().await?.len())
        // For all of it. The engine itself would wait for an hour.
        .timeout(Duration::from_secs(600))
        .body(file);
    let answer = put.send().await.map_err(passing)?;
    match answer.status().as_u16() {
        200..=299 => Ok(()),
        412 if again => Ok(()),
        412 => Err("there is a file with this name already, and it is not from here".into()),
        status @ (408 | 409 | 429 | 500..) => Err(passing(format!("the other side says {status}"))),
        status => Err(format!("the other side says {status}").into()),
    }
}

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
