This chapter begins with an empty folder. At its end there is a program that loads two million orders from a CSV file into PostgreSQL. You
kill it in the middle and start it again, and every order is there once. Then a test kills it at every other moment as well.

# What you need

You need Rust 1.94 or newer, and PostgreSQL 13 or newer. If you have Docker, this starts one with an empty database `shop`:

```sh
docker run -d --name shop -e POSTGRES_PASSWORD=secret -e POSTGRES_DB=shop -p 127.0.0.1:5432:5432 postgres:18
```

The job writes into two tables of yours. Make them with any client, such as `docker exec -it shop psql -U postgres shop`:

```sql
create table orders (id bigint primary key, customer text not null, amount bigint not null);
create table totals (amount bigint not null);
```

Then make an empty program:

```sh
cargo new import-orders
cd import-orders
```

The program needs a file to load. This one has two million orders, so that there is time to kill the program. One of them is broken: the
amount of order 1700 is not a number.

```sh
awk 'BEGIN {
    print "id,customer,amount"
    for (id = 1; id <= 2000000; id++)
        print id ",customer " id % 1000 "," (id == 1700 ? "a lot" : id % 500)
}' > orders-2026-12-27.csv
```

# The program

These are the dependencies in `Cargo.toml`:

```toml
[dependencies]
batchwright = { version = "1", features = ["postgres"] }
serde = { version = "1", features = ["derive"] }
sqlx = { version = "0.9", features = ["postgres", "runtime-tokio"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
tracing-subscriber = "0.3"
```

Take sqlx 0.9 and no other version, because the transactions that you get from batchwright are those of sqlx 0.9.

This is all of `src/main.rs`:

```rust,no_run
use batchwright::postgres::{Pg, PgTx};
use batchwright::{Cx, Error, Job, Result, csv};
use std::process::ExitCode;

#[derive(Clone, serde::Deserialize)]
struct Order {
    id: i64,
    customer: String,
    amount: i64,
}

/// The job.
async fn import(cx: Cx<PgTx>, file: &str) -> Result<i64> {
    let orders = cx.step("load").read(csv::<Order>(file));
    orders.chunks(1000).max_rejects(10).write(save).await?;

    Ok(cx.step("total").tx(sum_up).await?)
}

/// Writes a thousand orders with one statement.
async fn save(tx: &mut PgTx, orders: &[Order]) -> Result<()> {
    let ids: Vec<_> = orders.iter().map(|order| order.id).collect();
    let customers: Vec<_> = orders.iter().map(|order| &*order.customer).collect();
    let amounts: Vec<_> = orders.iter().map(|order| order.amount).collect();
    let sql = "insert into orders (id, customer, amount)
               select * from unnest($1::bigint[], $2::text[], $3::bigint[])";
    let insert = sqlx::query(sql).bind(ids).bind(customers).bind(amounts);
    insert.execute(&mut **tx).await?;
    Ok(())
}

async fn sum_up(tx: &mut PgTx) -> Result<i64> {
    let sql = "insert into totals select sum(amount) from orders returning amount";
    Ok(sqlx::query_scalar(sql).fetch_one(&mut **tx).await?)
}

async fn run() -> Result<(), Error> {
    let day = std::env::args().nth(1).expect("usage: import-orders <day>");
    let store = Pg::connect("postgres://postgres:secret@localhost/shop").await?;
    store.prepare().await?;

    let file = format!("orders-{day}.csv");
    let job = Job::new("import-orders", &day);
    let report = job.run(&store, async |cx| import(cx, &file).await).await?;
    println!("{report}");
    println!("total: {}", report.value);
    Ok(())
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt().init();
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error:?}");
            error.exit_code().into()
        }
    }
}
```

`import` is the **job**. It is an ordinary `async fn`. It has two **steps**, and does one after the other:

- `load` reads the rows of the file, and hands them to `save`, 1000 at a time. These 1000 rows are a **chunk**. Each chunk is one
  transaction. The rows that `save` writes are in it, and also the place in the file up to which they go. The database keeps both of them or
  none. `save` does not commit, because the engine does that after it.
- `total` is a single transaction. What `sum_up` returns is stored in the same transaction.

`max_rejects(10)` allows ten bad rows. A bad row is skipped. Here this is called **set aside**, because the row is recorded in a table, with
its place in the file and the reason. Without this setting the step ends with an error at the first bad row.

`run` connects to the database. `prepare` makes the tables in which batchwright writes down how far each job is, if they are not there yet.
Their names begin with `batchwright_`. They have to be in the same database as your own tables, because a transaction cannot reach into two
databases.

`main` shows the log, and ends the program with a code that says what to do next. The code is 0 if all is well.

# Kill it

Start the program for a day:

```sh
cargo run --release -- 2026-12-27
```

Wait until it has worked for some seconds, and press Ctrl-C. The program does not listen to that. So it is gone at once, in the middle of
its work. Now look at what it has left:

```sql
select count(*), max(id) from orders;
```

```text
  count  |   max
---------+---------
 1119999 | 1120000
```

Your numbers are others, but they belong together in the same way. Here 1120 chunks were committed, with all of their rows except the broken
one. The program had already begun with the next chunk. Nothing of that is there, because it was not committed.

Start the program again, in the same way. This is its log, without the time and the name of the job that are in front of each line:

```text
INFO the start begins run=1 start=5430286359908443968
INFO waits for another process. If that is dead, this takes 30s, or longer if it was not the first one step="load" lease_ms=30000
INFO a step begins step="load"
INFO goes on with a part that was begun before step="load" part=0 position={"line":1120001,"next":{"byte":26519317,"line":1120002,"record":1120001}}
INFO the step is done step="load" read=2000000 written=1999999 rejected=1 in_doubt=0 elapsed_ms=37841
INFO a step begins step="total"
INFO the step is done step="total" read=0 written=0 rejected=0 in_doubt=0 elapsed_ms=83
INFO the run is completed run=1 start=5430286359908443968 elapsed_ms=37958
```

It waits first. It cannot know that the old process is dead, because that one could also be slow, or cut off from the network for a moment.
So every process tells the database every ten seconds that it is alive. If nothing was heard of it for 30 seconds, another process can take
its place. This time is called the **lease**. [`Job::lease`](crate::Job::lease) changes it.

Then it goes on behind line 1,120,001 of the file, which has the last row that was saved. A line `at work` says every 30 seconds how far it
is, if a step takes longer than that. At the end the program prints its report:

```text
run 1 is completed, in 37.9 s: 2,000,000 read, 1,999,999 written, 1 set aside
  load: 2,000,000 read, 1,999,999 written, 1 set aside, in 37.8 s
  total: in 83 ms
total: 498999800
```

`select count(*), count(distinct id) from orders` says 1999999 twice. So every order is there once, except for the broken one.

Start the program a third time. It says `the run was completed before` and does nothing. But it still knows the total, because that was
stored.

# Run, key and start

`import-orders` is the name of the job. `2026-12-27` is the **key**. It says what the work is for. The name and the key together are a
**run**, and the database knows how far each run is. Each process that works on a run is a **start** of it:

```text
the run import-orders 2026-12-27
  1st start   load: the chunks 1 to 1120. Then it was killed
  2nd start   load: the chunks 1121 to 2000. Then total
  3rd start   nothing was left to do
```

With another key it is another run, which begins at the beginning. So think about the key before you write a job:

- The key says what the work is for: a day, a file, a shop.
- It comes from outside, and not from the clock. Otherwise a start after midnight asks for another day. Then it begins another run, and
  nobody finishes the first one.
- The same key always means the same work. If something else changes the result as well, such as a price list, hand it to
  [`Job::params`](crate::Job::params). The run remembers it, and a start with other parameters is refused.

The job function is called in every start, unless the run is completed already. A step that is done is not done again. It returns what it
has returned the first time. But code outside of the steps runs in every start. So put everything that changes something into a step.

# See what has happened

The log says it while the program works, and the report says it at the end. The database still knows it when the program is gone. With a few
more lines your program can ask the database. Add `use batchwright::operate::operate;` at the top, and replace `run` and `main`:

```rust,no_run
# use batchwright::postgres::{Pg, PgTx};
# use batchwright::{Cx, Error, Job, Result, csv};
# use std::process::ExitCode;
# use batchwright::operate::operate;
# #[derive(Clone, serde::Deserialize)]
# struct Order { id: i64, customer: String, amount: i64 }
# async fn import(cx: Cx<PgTx>, file: &str) -> Result<i64> {
#     let orders = cx.step("load").read(csv::<Order>(file));
#     orders.chunks(1000).max_rejects(10).write(save).await?;
#     Ok(cx.step("total").tx(sum_up).await?)
# }
# async fn save(tx: &mut PgTx, orders: &[Order]) -> Result<()> {
#     let ids: Vec<_> = orders.iter().map(|order| order.id).collect();
#     let customers: Vec<_> = orders.iter().map(|order| &*order.customer).collect();
#     let amounts: Vec<_> = orders.iter().map(|order| order.amount).collect();
#     let sql = "insert into orders (id, customer, amount)
#                select * from unnest($1::bigint[], $2::text[], $3::bigint[])";
#     sqlx::query(sql).bind(ids).bind(customers).bind(amounts).execute(&mut **tx).await?;
#     Ok(())
# }
# async fn sum_up(tx: &mut PgTx) -> Result<i64> {
#     let sql = "insert into totals select sum(amount) from orders returning amount";
#     Ok(sqlx::query_scalar(sql).fetch_one(&mut **tx).await?)
# }
async fn run() -> Result<ExitCode, Error> {
    let store = Pg::connect("postgres://postgres:secret@localhost/shop").await?;
    let mut args = std::env::args().skip(1);
    let day = args.next().expect("usage: import-orders <day>, or import-orders batch <command>");
    if day == "batch" {
        return Ok(operate(&store, args).await);
    }
    store.prepare().await?;

    let file = format!("orders-{day}.csv");
    let job = Job::new("import-orders", &day).stop_on_signals();
    let report = job.run(&store, async |cx| import(cx, &file).await).await?;
    println!("{report}");
    println!("total: {}", report.value);
    Ok(ExitCode::SUCCESS)
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt().init();
    match run().await {
        Ok(code) => code,
        Err(error) => {
            eprintln!("{error:?}");
            error.exit_code().into()
        }
    }
}
```

Now `cargo run --release -- batch show import-orders` says how the last run of this job stands, and how it came to that:

```text
import-orders 2026-12-27: completed just now

What to do
  `rejects import-orders 2026-12-27` shows the items that were left out: 1 set aside. The run does
  not come back to them.

Run
  number    1, round 1
  begun     2026-12-28 04:04:20 UTC (49 seconds ago)
  returned  498999800
  in all    2,000,000 read, 1,999,999 written, 1 set aside

Steps
  load   done, 2,000,000 read, 1,999,999 written, 1 set aside
  total  done

Starts, the last one first
  2026-12-28 04:04:32 UTC (37 seconds ago): completed after 37.9 s
      process 45960, start 5430286359908443968
      load   completed after 37.8 s, 880,000 read, 880,000 written. 29.3 s waiting, 8.3 s writing or
             sending
      total  completed after 83 ms. 82 ms in its function
  2026-12-28 04:04:20 UTC (49 seconds ago): vanished after 10.0 s
      process 45877, start 4545960780020585517
      load  left after 10.0 s, 973,000 read, 972,999 written, 1 set aside. 9.7 s writing or sending,
            181 ms reading
```

`batch rejects import-orders 2026-12-27` shows the broken row, its line in the file, and what is wrong with it:

```text
load[0] at {"line":1701,"next":{"byte":35658,"line":1702,"record":1701}}, 49 seconds ago: cannot be
    read: column `amount`: CSV deserialize error: record 1700 (line: 1701, byte: 35634): field 2:
    invalid digit found in string
```

The page of [`operate`](crate::operate) has all commands, and [the chapter about running a job](crate::guide::running) says when to use
them.

# Stop it without a wait

The new `run` has one more setting, [`stop_on_signals`](crate::Job::stop_on_signals). With it the first Ctrl-C does not kill the program any
more. The job finishes its chunk, tells the database that it has stopped, and ends:

```text
INFO a signal has asked this start to stop signal="SIGINT"
INFO the start was stopped run=2 start=6490838366261488940 elapsed_ms=1223
the start was asked to stop
```

The next start does not wait for the lease then, and goes on at once. Kubernetes, systemd and `docker stop` also send a signal before they
kill a program, and the job stops in the same way. `echo $?` shows the code with which the program has ended. It is 75, which means: start
it again later, and it goes on.

# A test that kills it

Only `save` and `sum_up` need a database, because they have SQL in them. The rest of the job does not. So let the job get these two
functions from outside. Then a test can bring others, and needs no database. Replace `import` with this one, which works with any kind of
transaction (`Tx`):

```rust
# use batchwright::{Cx, Result, csv};
# #[derive(Clone, serde::Deserialize)] struct Order { id: i64, customer: String, amount: i64 }
/// The job. Whoever calls it brings the two functions that write.
async fn import<Tx: Send + 'static>(
    cx: Cx<Tx>,
    file: &str,
    save: impl AsyncFn(&mut Tx, &[Order]) -> Result<()>,
    sum_up: impl AsyncFn(&mut Tx) -> Result<i64>,
) -> Result<i64> {
    let orders = cx.step("load").read(csv::<Order>(file));
    orders.chunks(1000).max_rejects(10).write(save).await?;

    Ok(cx.step("total").tx(sum_up).await?)
}
# fn main() {}
```

In `run` the call is `import(cx, &file, save, sum_up).await` now.

The functions of the test write into lists: a [`Fake`] stands for a table. The test also takes another store.
[`Memory`](crate::memory::Memory) keeps the runs in the memory of the program, and everything else is as with a database. Add this to
`Cargo.toml`:

```toml
[dev-dependencies]
batchwright = { version = "1", features = ["testing"] }
tokio = { version = "1", features = ["macros", "rt", "test-util"] }
```

Put this at the end of `src/main.rs`:

```rust
# use batchwright::{Cx, Job, Result, csv};
# #[derive(Clone, serde::Deserialize)] struct Order { id: i64, customer: String, amount: i64 }
# async fn import<Tx: Send + 'static>(
#     cx: Cx<Tx>, file: &str, save: impl AsyncFn(&mut Tx, &[Order]) -> Result<()>, sum_up: impl AsyncFn(&mut Tx) -> Result<i64>,
# ) -> Result<i64> {
#     let orders = cx.step("load").read(csv::<Order>(file));
#     orders.chunks(1000).max_rejects(10).write(save).await?;
#     Ok(cx.step("total").tx(sum_up).await?)
# }
# /*
#[cfg(test)]
# */
mod tests {
    use super::*;
    use batchwright::memory::{Memory, MemoryTx};
    use batchwright::testing::{Fake, at_every_crash};

# /*
    #[tokio::test(start_paused = true)]
# */
#   pub
    async fn every_order_is_there_once() {
        let file = std::env::temp_dir().join("orders-of-the-test.csv");
        std::fs::write(&file, "id,customer,amount\n1,kim,500\n2,lee,a lot\n3,park,700\n").unwrap();
        let file = file.to_str().unwrap();

#       let crashes =
        at_every_crash(async |crash| {
            // Everything is new each time.
            let (store, orders, totals) = (Memory::new(), Fake::new(), Fake::new());
            let save = async |tx: &mut MemoryTx, some: &[Order]| orders.write(tx, some).await;
            let sum_up = async |tx: &mut MemoryTx| {
                let total = orders.all().iter().map(|order: &Order| order.amount).sum();
                totals.write(tx, &[total]).await?;
                Ok(total)
            };
            let start = async || {
                let job = Job::new("import-orders", "2026-12-27");
                job.run(&store, async |cx| import(cx, file, &save, &sum_up).await).await
            };
            // Starts the job, and starts it again until it is completed.
            let report = crash.run(start).await?;

            let ids: Vec<_> = orders.all().iter().map(|order| order.id).collect();
            assert_eq!(ids, [1, 3]);
            assert_eq!(totals.all(), [1200]);
            assert_eq!(report.counts.rejected, 1);
            Ok(())
        })
        .await;
#       assert_eq!(crashes, 21, "the guide says another number");
    }
}
# #[tokio::main(flavor = "current_thread", start_paused = true)]
# async fn main() { tests::every_order_is_there_once().await }
```

`cargo test` runs this job 21 times, which takes less than a second. Each time the process dies at another moment: right before a chunk is
saved, right after it, before the run is completed, and so on. Then [`at_every_crash`] starts the job again, and the test looks at what is
there. Nobody waits for a lease, and with `start_paused` no other pause takes any time either.

The engine makes sure that this test passes, as long as your functions do what they should. Try what happens if one of them does not. Let
`save` of the test call `orders.send(some).await` in place of `orders.write(tx, some).await`. This is what a function does that writes over
another connection than the one of its transaction. The test fails, and says when that does harm:

```text
assertion `left == right` failed
  left: [1, 3, 1, 3]
 right: [1, 3]

This was crash 7 of 21: the process died right before the 1st chunk of `load` was saved.
  1st start: the run of `import-orders` was begun, `load` was added to the run, `load` was begun
  2nd start: the run of `import-orders` was begun, `load` was begun, the 1st chunk of `load` was saved, ..
`at_crash(7, ..)` in place of `at_every_crash(..)` runs this one alone.
```

The module [`testing`] has a list of such mistakes. It also shows the same test with a real database, which looks at your SQL as well.

# With MySQL or MongoDB

The job itself stays the same. These things are others:

| | PostgreSQL | MySQL, MariaDB | MongoDB |
|---|---|---|---|
| Feature | `postgres` | `mysql` | `mongodb` |
| Store | [`Pg`] | [`Mysql`] | [`Mongo`] |
| Address for `connect` | `postgres://user:password@host/shop` | `mysql://user:password@host/shop` | `mongodb://host/?replicaSet=rs`, and the name of the database as a second argument |
| Transaction | [`PgTx`] | [`MysqlTx`] | [`MongoTx`] |

And the functions that write are others. MySQL has no arrays, so a statement has a list of values for each row:

```rust,no_run
# struct Order { id: i64, customer: String, amount: i64 }
use batchwright::{Result, mysql::MysqlTx};
use sqlx::QueryBuilder;

async fn save(tx: &mut MysqlTx, orders: &[Order]) -> Result<()> {
    let mut insert = QueryBuilder::new("insert into orders (id, customer, amount) ");
    insert.push_values(orders, |mut row, order| {
        row.push_bind(order.id).push_bind(&order.customer).push_bind(order.amount);
    });
    insert.build().execute(&mut **tx).await?;
    Ok(())
}
# fn main() {}
```

MySQL also has no `returning`, so `sum_up` needs two statements there. In `Cargo.toml` take `sqlx = { version = "0.9", features = ["mysql",
"mysql-rsa", "runtime-tokio"] }`. MySQL wants to get the password in a way that nobody else can read. `mysql-rsa` is one way, and TLS is the
other one (`tls-rustls`).

MongoDB has to be a replica set, because only that has transactions. One member is enough. The functions get the collection from outside:

```rust,no_run
# use batchwright::{Cx, csv};
use batchwright::{Result, mongodb::MongoTx};
use mongodb::Collection;

#[derive(serde::Serialize, serde::Deserialize)]
struct Order {
    #[serde(rename(serialize = "_id"))]
    id: i64,
    customer: String,
    amount: i64,
}

async fn save(tx: &mut MongoTx, collection: &Collection<Order>, orders: &[Order]) -> Result<()> {
    collection.insert_many(orders).session(&mut **tx).await?;
    Ok(())
}
# async fn import(cx: Cx<MongoTx>, file: &str, collection: &Collection<Order>) -> Result<()> {
#     let orders = cx.step("load").read(csv::<Order>(file));
// In the job:
orders.write(async |tx, orders| save(tx, collection, orders).await).await?;
#     Ok(()) }
# fn main() {}
```

The repository has the whole job for each database: [`import_postgres.rs`], [`import_mysql.rs`] and [`import_mongodb.rs`].

[`import_postgres.rs`]: https://github.com/jjjjjunhyung/batchwright/blob/main/crates/batchwright/examples/import_postgres.rs
[`import_mysql.rs`]: https://github.com/jjjjjunhyung/batchwright/blob/main/crates/batchwright/examples/import_mysql.rs
[`import_mongodb.rs`]: https://github.com/jjjjjunhyung/batchwright/blob/main/crates/batchwright/examples/import_mongodb.rs

# Where to go on

The next chapter reads [from a table](crate::guide::table_to_table) instead of a file. If your job sends mails or calls other services, read
[the chapter about that](crate::guide::sending) before you write it.
