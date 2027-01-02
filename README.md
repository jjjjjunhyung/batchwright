# batchwright

[![crates.io](https://img.shields.io/crates/v/batchwright.svg)](https://crates.io/crates/batchwright)
[![docs.rs](https://docs.rs/batchwright/badge.svg)](https://docs.rs/batchwright)
[![CI](https://github.com/jjjjjunhyung/batchwright/actions/workflows/ci.yml/badge.svg)](https://github.com/jjjjjunhyung/batchwright/actions/workflows/ci.yml)

Restartable batch processing for async Rust: batch jobs for imports, exports, nightly runs and ETL, with chunks, skip,
retry, partitioning and more than one process. It is for Rust what Spring Batch is for Java, without beans, builders and
XML.

A job is an ordinary `async fn` made of steps. What a step has done is saved in your own database, in the same
transaction as the rows that it writes. Kill the process at any moment and start it again: it goes on after the last
chunk that was committed, and every row is there once.

![You start the job import-orders for the key 2026-12-27. It reads orders.csv in chunks of 1,000 rows, and each chunk is
one transaction with its rows and the position in the file. Chunks 1 and 2 are saved. You kill the process in the middle
of chunk 3, and nothing of that chunk is saved. You start it again with the same name and the same key: it goes on after
chunk 2 and saves chunks 3 and 4. In your database, which can be PostgreSQL, MySQL, MariaDB or MongoDB, every row is
there once.][overview]

```rust,no_run
use batchwright::postgres::{Pg, PgTx};
use batchwright::{Cx, Error, Job, Result, csv};
use std::process::ExitCode;

#[derive(serde::Deserialize)]
struct Order {
    id: i64,
    amount: i64,
}

async fn import(cx: Cx<PgTx>, file: &str) -> Result<()> {
    // 1000 rows in one transaction. Up to 10 bad ones are set aside, each with its reason.
    cx.step("load").read(csv::<Order>(file)).chunks(1000).max_rejects(10).write(save).await?;

    // Once, however often the job is started.
    cx.step("total").tx(async |tx| {
        let sql = "insert into totals select sum(amount) from orders";
        sqlx::query(sql).execute(&mut **tx).await?;
        Ok(())
    }).await?;
    Ok(())
}

async fn save(tx: &mut PgTx, orders: &[Order]) -> Result<()> {
    let (ids, amounts): (Vec<_>, Vec<_>) = orders.iter().map(|o| (o.id, o.amount)).unzip();
    let sql = "insert into orders (id, amount) select * from unnest($1::bigint[], $2::bigint[])";
    sqlx::query(sql).bind(ids).bind(amounts).execute(&mut **tx).await?;
    Ok(())
}

async fn run() -> Result<(), Error> {
    let store = Pg::connect("postgres://localhost/shop").await?;
    store.prepare().await?; // makes the tables of batchwright, if they are not there

    // The name of the job, and the key of the run. The same two again go on with the same run.
    let job = Job::new("import-orders", "2026-12-27").stop_on_signals();
    let report = job.run(&store, async |cx| import(cx, "orders.csv").await).await?;

    println!("{report}"); // how much was read, written and set aside, for each step
    if !report.is_clean() {
        eprintln!("some rows were set aside, and somebody has to look at them");
    }
    Ok(())
}

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error:?}");
            error.exit_code().into() // 75: start it again later. 78: look at it first. 1: nobody can tell
        }
    }
}
```

It writes to two tables of your own:

```sql
create table orders (id bigint primary key, amount bigint not null);
create table totals (amount bigint);
```

This goes into `Cargo.toml`:

```toml
[dependencies]
batchwright = { version = "0.1.0", features = ["postgres"] } # or `mysql`, or `mongodb`
serde = { version = "1", features = ["derive"] }
sqlx = { version = "0.9", features = ["postgres", "runtime-tokio"] } # and `tls-rustls` if the database wants it
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

After Ctrl-C or SIGTERM the job finishes its chunk, and the next start goes on at once. After a kill the next start
waits for up to 30 seconds first, because the other process could still be at work. `Job::lease` sets this time.

The [guide] begins with an empty folder and a job like this one. Its other chapters are about reading and writing
tables, sending things outside, choosing the settings, running it, and coming from Spring Batch.

## What it promises, and how that is checked

- **Exactly once** holds for what goes into the database that also keeps the history, and for a file that a step writes.
  Wherever the process dies, no row is missing and none is there twice.
- **Nothing is lost in silence.** Nobody can promise "exactly once" for a mail or a call to another service. There each
  crash leaves at most one chunk of a part in doubt. You say beforehand whether these items go out again, or are left
  out and recorded.
- **Completed means done.** A run is only completed once everything that it has begun is done. What was left out on the
  way is in a table with its reason.

[docs/rules.md][rules] says in 40 rules what the engine does, and what it cannot see. The tests are written from the
rules, and not from the code:

- Small jobs are run with a fault at every single call to the database, and with pairs of faults: the process dies,
  freezes, loses the answer or loses its connection, or the database loses its last commits.
- Real processes are killed, frozen and cut off in the middle of a COMMIT, on real databases. [Every night][nightly] a
  job loads more than 400,000 rows of real data like this, and the tables are compared with the files, row for row.
- Processes with this version and with 0.1.0 share a run and are killed again and again, because a run that is open has
  to survive an update.
- [A list of more than 1,400 changes][sabotage] breaks the rules in the code, one after the other. Each time a test has
  to notice.

## When to take it, and when not

Take it for batch processing that has to go on after a crash or a deployment: jobs that work on many rows or files, and
of which somebody has to know in the morning what was left out. One process can do the work, or several on different
computers.

Something else is the better choice

- for what one statement can do, such as `insert .. select`. The database does that in one transaction, and there is
  nothing to carry on.
- for many small tasks that come in all day long. That is the work of a queue for background jobs. Here each run has a
  name, a key and its rows in the history.
- for events that never end. That is the work of a stream processor. Here a step reads until its input is at its end.
- for sums and joins over large files. A query engine or a library for data frames works on whole columns, and here each
  row goes through a function of yours.
- for starting programs at a certain time. That is the work of a scheduler, such as cron or a CronJob of Kubernetes. The
  two go together well: the scheduler starts the job, and the job does the rest.
- for work that waits for days until a person or another company has answered. That is the work of a workflow engine.
- if the rows have to go into another database than those below. A step can read from there with a source of yours, and
  can write a file for its loader, but "exactly once" only holds where the history is.

## What a step can do

| | | How often |
|---|---|---|
| `.read(..).write(..)` | writes items into the database, in chunks | exactly once |
| `.tx(..)` | does something in one transaction | exactly once |
| `.read(..).write_to(..)` | writes items into a file, which gets its name when it is whole | exactly once |
| `.read(..).send_one(..)` | sends items somewhere else, with a call for each. `.send_each(..)` and `.send(..)` take many at once | once. After a crash those in doubt go out again or are recorded, whichever you have chosen |
| `.run(..)` | anything else | at least once |
| `.parts(..).each(..)` | any of these for the parts of a step, which others call partitions. Many at the same time | as above |

Between reading and writing, `.map(..)` and `.filter_map(..)` change items or leave some out, `.at_once(20)` of them at
the same time. `.map_chunk(..)` asks a service for a whole chunk, and `.compute(8, ..)` works on 8 threads.

To use more processes, start the same job with the same key more than once. Each part belongs to one of them at a time,
and if one dies, the others take over. A job that must not run twice at the same time says so with `Job::alone`. A
server starts a job beside its other work with `Job::spawn`.

## Skip and retry

To skip an item is called to set it aside here, because a table keeps its position and the reason, and the item itself
if you want that. A database that is away, a deadlock and a lost connection are tried again without asking. Every other
error of a function for one item is about this item, unless the function says something else:

| The function returns | What happens |
|---|---|
| `Err(error)` in `.map(..)`, or the database refuses an item | the item is a bad one. It is set aside, up to `.max_rejects(10)` of them, and then the step ends |
| `Err(passing(error))` | the same is tried again, with longer and longer pauses, for 2 minutes unless set |
| `Err(bad(error))` | the item is a bad one, whatever the error looks like |
| `Err(fatal(error))` | the step ends at once, and no item is to blame |

What was sent without an answer is only sent again if you have said that it may go out twice.

A step that has ended with an error leaves the run open, and the next start goes on there. If the job can do without the
step, `cx.go_on_without(error)` says so, and all later starts take the same way.

## What it reads and writes

| | |
|---|---|
| Files | CSV and other delimited files, columns of a fixed width, JSON Lines, a JSON array, lines of text. Also compressed ones with a crate such as `flate2` or `zstd`, several files as one input, and one large file in pieces that are read at the same time |
| Databases | `postgres::rows`, `mysql::rows` and `mongodb::documents` read page after page, and write the order themselves. `pages` also reads like this, with a query of your own or from anything else that has a unique key |
| Output | your own SQL or calls of the driver in the transaction of the chunk, files of the same formats, and every service that you can call |

For Kafka, XML and Avro there are [examples] with a source to copy, and one for the messages of a queue, which go
through a table first. A file has to be on a disk. What is in an object store or behind an address is fetched before, in
a step of its own.

## Databases

| Feature | Database |
|---|---|
| `postgres` | PostgreSQL 13 to 19, through [sqlx](https://crates.io/crates/sqlx) 0.9. Needs Rust 1.94 |
| `mysql` | MySQL 8.4 and 9.7, and MariaDB 11.8 and 12.3, also through sqlx 0.9. Needs Rust 1.94 |
| `mongodb` | MongoDB 6.0 to 9.0 with transactions, so a replica set or a sharded cluster, through the [official driver](https://crates.io/crates/mongodb) 3. Needs Rust 1.94.1 |
| none | the memory of the program, with `batchwright::memory`. For tests, and for jobs that nobody has to carry on after a crash. Needs Rust 1.85 |

The engine opens connections of its own beside those of your pool, so that a job that uses up the pool cannot stop its
heartbeat. In PostgreSQL, MySQL and MariaDB these are up to four, and one for each transaction in which a function works
at the same time. `max_transactions` limits them.

## Watching and operating

Every start says through [tracing](https://crates.io/crates/tracing) what it does, how far it is every 30 seconds, what
was set aside and why it tries something again. `Job::watch` gives the numbers to your metrics, and there is an example
for Prometheus and one for OpenTelemetry.

The database keeps the same for later. `operate(&store, args)` gives your program the commands to ask for it, with one
line, and `cargo install batchwright --features cli` installs them as a program:

```text
$ batchwright show import-orders
import-orders 2026-12-27: failed 5 hours ago

Why
  Something went wrong in the last start, 5 hours ago: step `total` failed: relation "totals" does
  not exist

What to do
  Once the reason is gone, start the job again with this key. It goes on after what was saved.
  `rejects import-orders 2026-12-27` shows the items that were left out: 2 set aside.
```

`check` is for an alarm: a job that was not completed in time, a run that nobody goes on with, one that was completed
without some of its items. `stop`, `unblock`, `abandon`, `again`, `drop-step` and `delete` are for whoever has to step
in.

## Testing your job

The engine cannot see everything that your functions do. A job that empties a table outside of a step, or sends a mail
in the middle of a transaction, looks right until the first real crash. So with the feature `testing` there is
`at_every_crash`. It runs a test of yours again and again, and each time the job dies at another moment and is started
once more. With `batchwright::memory` this needs no database.

## What stays the same

[docs/stability.md][stability] says what holds for all versions 1.x. In short: a run that one version has begun goes on
with every later one, programs with different versions can share their tables, and what your program uses does not go
away.

## More

- [Examples][examples]: a nightly job in Kubernetes, Kafka, a queue, XML, Avro, metrics
- [In production][production]: rights, poolers such as PgBouncer, TLS, connections, backups, a failover, updates
- [The tables, what to ask them, and which rights a role needs][tables]
- [Spring Batch and this crate, word by word][spring-batch]
- [A benchmark][bench] that measures what a job costs beside a loop that was written by hand
- [The changelog][changelog], and [how to help][contributing]

## License

Licensed under either of [Apache License, Version 2.0][apache] or [MIT license][mit] at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in the work by you, as
defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.

[overview]: https://raw.githubusercontent.com/jjjjjunhyung/batchwright/main/assets/overview.svg
[guide]: https://docs.rs/batchwright/latest/batchwright/guide/
[rules]: https://github.com/jjjjjunhyung/batchwright/blob/main/docs/rules.md
[nightly]: https://github.com/jjjjjunhyung/batchwright/blob/main/tools/nightly.py
[sabotage]: https://github.com/jjjjjunhyung/batchwright/blob/main/tools/sabotage.py
[production]: https://github.com/jjjjjunhyung/batchwright/blob/main/docs/production.md
[tables]: https://github.com/jjjjjunhyung/batchwright/blob/main/docs/tables.md
[stability]: https://github.com/jjjjjunhyung/batchwright/blob/main/docs/stability.md
[spring-batch]: https://github.com/jjjjjunhyung/batchwright/blob/main/docs/spring-batch.md
[examples]: https://github.com/jjjjjunhyung/batchwright/tree/main/examples
[bench]: https://github.com/jjjjjunhyung/batchwright/tree/main/crates/batchwright-bench
[contributing]: https://github.com/jjjjjunhyung/batchwright/blob/main/CONTRIBUTING.md
[changelog]: https://github.com/jjjjjunhyung/batchwright/blob/main/CHANGELOG.md
[apache]: https://github.com/jjjjjunhyung/batchwright/blob/main/LICENSE-APACHE
[mit]: https://github.com/jjjjjunhyung/batchwright/blob/main/LICENSE-MIT
