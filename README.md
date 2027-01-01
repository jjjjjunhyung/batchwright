# batchwright

[![crates.io](https://img.shields.io/crates/v/batchwright.svg)](https://crates.io/crates/batchwright)
[![docs.rs](https://docs.rs/batchwright/badge.svg)](https://docs.rs/batchwright)
[![CI](https://github.com/jjjjjunhyung/batchwright/actions/workflows/ci.yml/badge.svg)](https://github.com/jjjjjunhyung/batchwright/actions/workflows/ci.yml)

Batch jobs in Rust that carry on where they were killed.

This is for the batch processing that Java programs do with Spring Batch: imports, exports, nightly runs and ETL, with
chunks, restart, bad items that are set aside, parallel parts and more than one process. It has no beans, no builders and
no XML.

A job is an ordinary `async fn` made of steps. What a step has done is saved in your own database, in the
same transaction as the rows it writes. Kill the process at any moment and start it again: it goes on
after the last chunk that was committed, and every row is there once.

After a kill the next start waits for up to 30 seconds before it goes on, because the other process could still be at
work. `Job::lease` sets this time. If the same part kills one process after another, it is longer each time, and after
the fifth the part has to be released by hand, with `unblock`. A process that is told to stop, for example
with Ctrl-C, finishes its chunk first, and then the next start goes on at once.

![You start the job import-orders for the key 2026-12-27. It reads orders.csv in chunks of 1,000 rows, and
each chunk is one transaction with its rows and the position in the file. Chunks 1 and 2 are saved. You kill
the process in the middle of chunk 3, and nothing of that chunk is saved. You start it again with the same
name and the same key: it goes on after chunk 2 and saves chunks 3 and 4. In your database, PostgreSQL or
MongoDB, every row is there once.][overview]

```rust,no_run
use batchwright::{Cx, Job, Result, csv};
use batchwright::postgres::{Pg, PgTx};

#[derive(serde::Deserialize)]
struct Order {
    id: i64,
    amount: i64,
}

async fn import(cx: Cx<PgTx>, file: &str) -> Result<()> {
    // 1000 rows in one transaction. Up to 10 broken rows are set aside, into `batchwright_reject`.
    cx.step("load").read(csv::<Order>(file)).max_rejects(10).write(save).await?;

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

#[tokio::main]
async fn main() -> Result<()> {
    let store = Pg::connect("postgres://localhost/shop").await?;
    store.prepare().await?; // creates the tables of batchwright, if they are not there

    // The name of the job, and what this run is for. The same two again carry the run on.
    let report = Job::new("import-orders", "2026-12-27")
        .stop_on(async { drop(tokio::signal::ctrl_c().await) })
        .run(&store, async |cx| import(cx, "orders.csv").await)
        .await?;
    if report.already_completed {
        println!("run {} was done before", report.run);
    }
    for step in report.steps {
        println!("{step:?}"); // how much was read, written and set aside
    }
    Ok(())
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
batchwright = { version = "0.1.0", features = ["postgres"] }
serde = { version = "1", features = ["derive"] }
sqlx = { version = "0.9", features = ["postgres", "runtime-tokio"] } # and `tls-rustls` if the database wants it
tokio = { version = "1", features = ["macros", "rt-multi-thread", "signal"] }
```

## What a step can do

| | Where the work goes | How often |
|---|---|---|
| `.read(..).write(..)` | items, into the database, in chunks | exactly once |
| `.tx(..)` | one transaction | exactly once |
| `.read(..).send(..)` | items, to somewhere else, in chunks | once. Each crash leaves at most one chunk per part in doubt, and you say beforehand whether it is sent again or left out and recorded |
| `.write_each(..)`, `.send_each(..)` | the same, with a function that has a result for each item | as above. Only the items without an answer are in doubt |
| `.run(..)` | anything | at least once |
| `.parts(..).each(..)` | any of these, for many parts at the same time | as above |

To use more processes, start the same job with the same key more than once. Each part belongs to one of
them at a time, and if one dies, the others take over. A job that must not run twice at the same time says so with
`Job::alone`.

A server starts a job beside its other work with `Job::spawn`.

## When something goes wrong

A database that is away, a deadlock and a call without an answer are tried again without asking. Every other error of a
function is about the item it was called for, unless the function says something else:

| The function returns | What happens |
|---|---|
| `Err(error)` in `.map(..)`, or an item that the database refuses | the item is a bad one. It is set aside in a table with its position and the reason, up to `.max_rejects(10)`, and then the step ends |
| `Err(passing(error))` | the same is tried again, with longer and longer pauses, for 2 minutes unless set |
| `Err(bad(error))` | the item is a bad one, whatever the error looks like |
| `Err(fatal(error))` | the step ends at once, and no item is to blame |

A step that has ended with an error leaves the run open, and the next start goes on there. If the job can do without the
step, `cx.go_on_without(error)` says so, and all later starts take the same way.

## Watching it

Every start says through [tracing](https://crates.io/crates/tracing) when it begins and ends, what each step has done,
which items were set aside, what it waits for and why it tries something again. One line in `main` shows it on the terminal,
with the crate `tracing-subscriber`: `tracing_subscriber::fmt().init();`. The report of a job has the counts and the time of
each step.

The database has the same for later. `store.find(job, key)` and `store.runs(..)` say how runs are, `store.starts(run, ..)` what each
start has done and where its time went, `store.steps(run)` how far the steps are, and `store.rejects(run, ..)` what was set
aside. `stop`, `abandon`, `again`, `unblock`, `drop_step` and `delete` are for whoever has to step in. An
[example][operate] makes a small command line program of them.

## What it does not do

- **Exactly once** only holds for the database that also keeps the history. Nothing can promise it for a
  mail or a call to another service, so `.send` does not either.
- It does not start jobs at a certain time. Use cron, a Kubernetes CronJob or your own code.
- It has no language for flows and no registry. `if`, `match` and `tokio::join!` do that.

## Databases

| Feature | Database |
|---|---|
| `postgres` | PostgreSQL 13 to 19, through [sqlx](https://crates.io/crates/sqlx). Needs Rust 1.94 |
| `mongodb` | MongoDB 6 to 9 with transactions, so a replica set or a sharded cluster, through the [official driver](https://crates.io/crates/mongodb). Needs Rust 1.94.1 |
| none | the memory of the program, with `batchwright::memory`. For tests, and for jobs that nobody has to carry on after a crash |

The engine opens connections of its own beside those of your pool, so that a job that uses up the pool cannot stop its
heartbeat. In PostgreSQL these are up to four and one for each transaction in which a function works at the same time.
`Pg::max_transactions` limits them.

## Why you can rely on it

[docs/rules.md][rules] says in 33 rules what the engine does, and what it cannot do. The tests are
written from the rules, not from the code:

- Small jobs are run with a fault at every single call to the database, and with pairs of faults: the
  process dies, freezes, loses the answer or loses its connection, or the database loses its last commits.
- Real processes are killed, frozen and cut off in the middle of a COMMIT, on real databases.
- [tools/sabotage.py][sabotage] breaks each rule in the code and checks that a test notices.

## More

- [The tables, what to ask them, and what to do when a run is stuck][tables]
- [Coming from Spring Batch][spring-batch]

## Versions

- **The tables** only get additions, with `prepare` or with the statements in `ADDITIONS`. Programs with 0.1.0 and with every
  later version can work with the same tables at the same time, also on the same run. So you can replace them one after the other
  while jobs are at work.
- **The functions** only change in a way that breaks a program with a new second number, such as 0.2.
- **The drivers** are part of the functions, because yours get a transaction of sqlx 0.9 or a session of the MongoDB driver 3. A new
  major version of one of them, or a newer Rust than now, comes with a new second number as well.

[The changelog][changelog] says what changes for a program with each version.

## License

Licensed under either of [Apache License, Version 2.0][apache] or [MIT license][mit] at
your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in the work
by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional
terms or conditions.

[overview]: https://raw.githubusercontent.com/jjjjjunhyung/batchwright/main/assets/overview.svg
[rules]: https://github.com/jjjjjunhyung/batchwright/blob/main/docs/rules.md
[sabotage]: https://github.com/jjjjjunhyung/batchwright/blob/main/tools/sabotage.py
[tables]: https://github.com/jjjjjunhyung/batchwright/blob/main/docs/tables.md
[spring-batch]: https://github.com/jjjjjunhyung/batchwright/blob/main/docs/spring-batch.md
[operate]: https://github.com/jjjjjunhyung/batchwright/blob/main/crates/batchwright/examples/operate_postgres.rs
[changelog]: https://github.com/jjjjjunhyung/batchwright/blob/main/CHANGELOG.md
[apache]: https://github.com/jjjjjunhyung/batchwright/blob/main/LICENSE-APACHE
[mit]: https://github.com/jjjjjunhyung/batchwright/blob/main/LICENSE-MIT
