Begin with `chunks` and `max_rejects` only. Every other setting has a value that is right for most jobs. Change one when you have seen a
reason for it. This chapter goes from what you see, or what you want, to the setting.

The place of a setting says what it is for. A setting of the [`Job`](crate::Job) is for the whole start. A setting of a
[`Step`](crate::Step) is for this step, and comes before `read`. All others come behind `read`. If the step has parts, those are for each
part:

```rust,no_run
# use batchwright::{Cx, Error, Job, Result, csv, passing, postgres::{Pg, PgTx}};
# #[derive(serde::Deserialize)] struct Order { id: i64 }
# struct Price;
# async fn price(order: Order) -> Result<Price> { Ok(Price) }
# async fn save(tx: &mut PgTx, prices: &[Price]) -> Result<()> { Ok(()) }
use std::time::Duration;

const SECOND: Duration = Duration::from_secs(1);

async fn prices(cx: Cx<PgTx>, file: &str) -> Result<()> {
    let step = cx.step("prices").patience(600 * SECOND);
    let orders = step.read(csv::<Order>(file)).chunks(200).or_after(10 * SECOND);
    let orders = orders.at_once(20).tries(5).max_rejects(100);
    let prices = orders.map(async |order| price(order).await.map_err(passing));
    prices.write(save).await?;
    Ok(())
}

async fn start(store: &Pg, day: &str, file: &str) -> Result<(), Error> {
    let job = Job::new("prices", day).max_starts(5).stop_on_signals().stop_within(25 * SECOND);
    println!("{}", job.run(store, async |cx| prices(cx, file).await).await?);
    Ok(())
}
# fn main() {}
```

# From what you see to the setting

`batch show` says for each step where the time of a start went. In this example reading and writing take turns, and both take long:

```text
      copy  completed after 1.1 s, 10,000 read, 10,000 written. 665 ms reading, 516 ms writing or
            sending
```

If a job is too slow, begin with what takes the most time. That is what the first rows of this table are about. Here `SECOND` is the
constant from above:

| You see or want | What to do |
|---|---|
| **The job is too slow, and most of the time is** | |
| `writing or sending`, to the database | Write the whole chunk [with one statement](crate::guide::table_to_table#writing-with-one-statement). Then split the step into [`parts`](crate::Step::parts), and work on some of them at the same time, such as `each(4, ..)` |
| the same, and the input is one large file | [`pieces(8)`](crate::Csv::pieces) makes the parts, and `each(4, ..)` works on them |
| `writing or sending`, to a service | `at_once(20)` with [`send_one`](crate::Reading::send_one). With `send` and `send_each` split the step into `parts` |
| `reading` | Look whether the key has an index. If writing takes long as well, [`ahead(2000)`](crate::Reading::ahead) does both at the same time |
| `working on items`, and the function waits for an answer | [`at_once(20)`](crate::Reading::at_once), or one call for the whole chunk with [`map_chunk`](crate::Reading::map_chunk) |
| `working on items`, and the function computes | [`compute(8, ..)`](crate::Reading::compute) instead of `map`, with about as many threads as the computer has cores |
| `saving` | Larger chunks, such as [`chunks(5000)`](crate::Reading::chunks). Each chunk costs one commit, however many rows it has |
| `waiting` | The log says for what: for another process, for the next try (`tries again`), or for [a connection](#how-many-connections) |
| `in its function` | This is your function for `tx` or `run`. The engine cannot see what it does |
| **The job stops, but should go on** | |
| A few bad rows do not stop it | [`max_rejects(10)`](crate::Reading::max_rejects). A limit for all parts together is [`parts(..).max_rejects(100)`](crate::Parts::max_rejects) |
| The same for a file that is small on one day and large on another | [`max_reject_share(0.01, 1000)`](crate::Reading::max_reject_share). One row in a hundred may be bad. This is asked from row 1000 on, because one bad row among the first ten says nothing |
| The bad rows themselves are stored, and not only their place | [`keep_rejected(as_json)`](crate::Reading::keep_rejected) |
| A service or the database may be away for ten minutes | `patience(600 * SECOND)`, for a [step](crate::Step::patience) or for the whole [job](crate::Job::patience). If the database is away, only the one of the job counts |
| One item for which the service is always busy does not stop it | [`tries(5)`](crate::Reading::tries) together with `max_rejects`. Five tries take 17 seconds |
| A service that has too much to do gets longer pauses between the tries | [`pauses(2 * SECOND..=120 * SECOND)`](crate::Job::pauses) |
| A single lost answer does not stop a step that sends | [`max_in_doubt(50)`](crate::Reading::max_in_doubt) |
| **The job goes on, but should stop** | |
| An empty file does not count as done | [`at_least(1)`](crate::Reading::at_least), or as many rows as you expect at least |
| A call that hangs is noticed soon | A time limit in your client. Without that the engine waits for an hour, which is the [`stall_limit`](crate::Job::stall_limit) |
| A job that fails again and again is not started for weeks | [`max_starts(5)`](crate::Job::max_starts) |
| Two processes never work on it at the same time | [`alone()`](crate::Job::alone) |
| The program has ended before somebody kills it | [`stop_within(25 * SECOND)`](crate::Job::stop_within), if Kubernetes waits for 30 seconds |
| **After a crash** | |
| Less work is done again | Smaller chunks, or [`or_after(10 * SECOND)`](crate::Reading::or_after) beside `chunks`. Then a chunk also ends after this time, with the items that are ready |
| The next start does not wait, because the last one was asked to stop | [`stop_on_signals()`](crate::Job::stop_on_signals) |
| The next start waits for less than 30 seconds, although the last one was killed | A shorter [`lease`](crate::Job::lease), such as `lease(10 * SECOND)` |
| **The database** | |
| The server says that there are too many clients | [`max_transactions(4)`][`max_transactions`] and a smaller pool, see [below](#how-many-connections) |

If parts are worked on at the same time, their times are added up. So with `each(4, ..)` they can be four times as long as the step.

The report has the same times, in [`StepReport::times`](crate::StepReport::times). The log has a line `at work` every 30 seconds, with the
number of records that were read in each second.

# What the settings are unless you set them

| Setting | Unless set | Why |
|---|---|---|
| `chunks` | 1000. With `send_one` as many as `at_once` | With so many rows the commit does not matter much, and it is no great loss to do them again after a crash |
| `or_after` | no limit | |
| `at_once` | 1 | Nobody calls your service more often at the same time than you have said |
| `max_rejects`, `max_in_doubt` | 0 | Nothing is left out unless you allow it |
| `patience` | 2 minutes | Most databases are back by then after a restart, or after another server has taken over |
| `pauses` | 0.2, 0.8, 3.2 and 12.8 seconds, and then 30 | Most trouble is over soon. If it is not, there is no use in asking often |
| `lease` | 30 seconds | A process can stand still for some seconds without losing its parts |
| `stall_limit` | 1 hour | A single statement may take long, but a job that hangs must end some time |
| `stop_within` | no limit | A chunk that was begun is finished |
| `max_starts` | no limit | |
| connections of the pool | 10, if you use `connect` | This is what sqlx and the driver of MongoDB take |

`pauses` is for the errors that your functions mark with [`passing`](crate::passing()). If the database itself says that an error passes,
such as a deadlock, the same is tried again after 10 milliseconds, and after 5 seconds at most.

# What belongs together

**`chunks` and `or_after`.** The number is for the fast times, and the time is for the slow ones. If the step uses a service or a slow
source, set both: `.chunks(1000).or_after(10 * SECOND)`.

**`at_once` and `chunks`.** Each chunk waits for its slowest item. If a chunk has only as many items as are worked on at the same time, all
others wait as well. So a chunk should have many more items, as in `.at_once(20).chunks(200)`. The program [at the end](#try-it) shows the
difference.

**`tries` and `patience`.** Without `tries` an item is tried again until the patience is over. Then the step ends, because the service seems
to be away, and no item is to blame. With `tries(5)` the item is set aside after five tries, and the step goes on. So `tries` needs
`max_rejects` as well. But if the service is away for longer than the five tries take, good items are set aside, up to this limit.

**`patience` and `stall_limit`.** Nothing is saved while something is tried again. So if the `patience` is longer than the `stall_limit`,
the `stall_limit` ends the step first. `tries` that need more time than the `stall_limit` are refused.

**`each(4, ..)` and the connections.** Every part that writes needs a connection, see [below](#how-many-connections).

**`each(4, ..)` and `compute(8, ..)`.** Every part has threads of its own. So these two together make 32 threads.

**`stop_within` and the system that kills the program.** `stop_within` has to be the shorter time. Without it a start finishes its chunks
first. If several steps run at the same time, they wait for each other for up to half a `lease`.

**`max_starts` and the scheduler.** Each process is a start, and so is each new try of the scheduler. If that starts a failed job again four
times, one bad night has five starts. So `max_starts(5)` is for one night then, and `max_starts(20)` for four.

# Too small and too large

| Setting | If it is too small | If it is too large |
|---|---|---|
| `chunks` | Most of the time goes to `saving` | All items of a chunk are in memory at once, and a crash costs more. The log says `nothing was saved for a while` |
| `at_once` | Most of the time goes to `working on items` | The service refuses calls. `batch show` says how often something was `tried again` |
| `each(4, ..)` | The database has little to do | Functions wait for a connection, or for the locks of each other. `waiting` grows, and nothing gets faster |
| `compute` | Some cores have nothing to do | The threads take turns on the cores |
| `ahead` | `reading` stays large | More rows are in memory. They are read again if the start ends before their turn |
| the number of parts | Some processes have nothing to do while others are still at work | The statements for each part take longer than its rows |
| `max_rejects` | One bad row stops the job in the night | A file in which everything is wrong is set aside row by row |
| `tries` | Good items are set aside while the service is busy | An item that never works holds up its chunk |
| `patience` | A restart of the database ends the job | It takes long until somebody hears that a service is away |
| `stall_limit` | A statement that takes long is cut off. The error says `nothing was saved for ..` | A function that hangs is cut off late. The warning in the log comes after a sixth of this time |
| `lease` | A process that stands still for a moment loses its parts. The log says `another process has the part now`. The database also ends a transaction that has no statement for this long | After a crash the next start waits for long |
| `stop_within` | There is no time to finish the chunk, so it is done again | The program is killed before it has ended, so the next start waits for the lease |

# How many connections

With `connect`, one process has up to 24 connections to PostgreSQL, MySQL or MariaDB:

| | Up to | Set with |
|---|---|---|
| the pool. Your own queries and `rows` use it | 10 | `max_connections` of the pool |
| one for each transaction in which a function of yours works | as many as the pool has, so 10 | [`max_transactions`] |
| the engine, for its heartbeat and for saving | 4 | |

It only opens the connections that it needs. Add up those of all processes, and compare the sum with what the server allows. PostgreSQL
allows 100 in all, and MySQL and MariaDB allow 151, unless `max_connections` of the server says something else. This store is for a job that
works on four parts at the same time. It has 13 connections at most:

```rust,no_run
use batchwright::postgres::{Pg, pool_options};
use sqlx::postgres::PgConnectOptions;

fn connect(address: &str) -> Result<Pg, sqlx::Error> {
    let options: PgConnectOptions = address.parse()?;
    let pool = pool_options().max_connections(5).connect_lazy_with(options);
    Ok(Pg::new(pool).max_transactions(4))
}
# fn main() {}
```

If more functions want a transaction than there can be, they wait until one is free. They keep their parts meanwhile, although another
process could work on them. So do not work on more parts at the same time than there can be transactions. Here this is `each(4, ..)`. If a
step has waited for connections for 5 seconds in all, the log says `waits for a connection`, once for each step.

The client of MongoDB has 10 connections, or as many as `maxPoolSize` in its address says. Two of them are for the engine, so eight
functions can work in a transaction at the same time. The heartbeat has a client of its own, with up to 10 more.

# Try it

This program needs no database. Its function waits like one that asks a service, and every twentieth answer takes ten times as long as the
others. Change the numbers, and see what happens:

```rust
use batchwright::memory::{Memory, MemoryTx};
use batchwright::{Cx, Error, Job, Result, list};
use std::process::ExitCode;
use std::time::Duration;

async fn prices(cx: Cx<MemoryTx>, at_once: usize, chunks: usize) -> Result<()> {
    let orders = cx.step("prices").read(list("orders", (1..=200).collect::<Vec<u64>>()));
    let prices = orders.at_once(at_once).chunks(chunks).map(async |order| {
        let wait = if order % 20 == 0 { 50 } else { 5 };
        tokio::time::sleep(Duration::from_millis(wait)).await;
        Ok(order)
    });
    prices.write(async |_tx, _prices| Ok(())).await?;
    Ok(())
}

async fn run() -> Result<(), Error> {
    let store = Memory::new();
    for (at_once, chunks) in [(1, 1000), (20, 20), (20, 200), (100, 1000)] {
        let job = Job::new("prices", format!("{at_once} at once, {chunks} in a chunk"));
        let report = job.run(&store, async |cx| prices(cx, at_once, chunks).await).await?;
        let times = report.steps[0].times;
        let millis = times.work.as_millis();
        println!("{at_once:4} at once, {chunks:5} in a chunk: {millis:5} ms in {} chunks", times.chunks);
    }
    Ok(())
}

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error:?}");
            error.exit_code().into()
        }
    }
}
```

It prints something like this. The third line is the setting of the example above:

```text
   1 at once,  1000 in a chunk:  1790 ms in 1 chunks
  20 at once,    20 in a chunk:   523 ms in 10 chunks
  20 at once,   200 in a chunk:   131 ms in 1 chunks
 100 at once,  1000 in a chunk:    64 ms in 1 chunks
```
