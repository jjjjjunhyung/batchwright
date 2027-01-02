A job that works on your computer also has to work at two o'clock in the night, when nobody looks. This chapter is about everything around
it: how it is started and stopped, how you hear that something is wrong, and what you do then.

# A program for every night

This program does the work of the last seven days. On most nights that is only one day, because the runs of the other six are completed
already, and a start of such a run ends at once. But if a night has failed, or nobody has started the program, the next night makes up for
it:

```rust,no_run
use batchwright::operate::operate;
use batchwright::postgres::{Pg, PgTx};
use batchwright::{Cx, Error, ErrorKind, Job, Result};
use std::process::ExitCode;
use std::time::Duration;

/// In place of the job. `day` is the key of its run.
async fn import(cx: Cx<PgTx>, day: &str) -> Result<()> {
    cx.step("total").tx(async |tx| {
        let sql = "insert into total select $1::date, count(*) from orders where day = $1::date";
        sqlx::query(sql).bind(day).execute(&mut **tx).await?;
        Ok(())
    }).await?;
    Ok(())
}

/// The last seven days, the oldest first. The clock of the database is the same wherever this program runs.
async fn last_days(store: &Pg) -> Result<Vec<String>> {
    let sql = "select (current_date - n)::text from generate_series(1, 7) as n order by n desc";
    Ok(sqlx::query_scalar(sql).fetch_all(store.pool()).await?)
}

async fn start(store: &Pg, day: &str) -> Result<(), Error> {
    let job = Job::new("import-orders", day)
        .stop_on_signals()
        .stop_within(Duration::from_secs(25))
        .max_starts(20);
    let report = job.run(store, async |cx| import(cx, day).await).await?;
    if !report.is_clean() {
        eprintln!("{day} is completed, but not with everything: {report}");
    }
    Ok(())
}

async fn run() -> Result<ExitCode, Error> {
    let address = std::env::var("DATABASE_URL").expect("DATABASE_URL says where the database is");
    let store = Pg::connect(&address).await?;
    let mut args = std::env::args().skip(1);
    let days = match args.next() {
        Some(word) if word == "batch" => return Ok(operate(&store, args).await),
        Some(day) => vec![day],
        None => {
            // The code is 75 then, so the program is started again.
            let error = Error::new(ErrorKind::Unavailable, "cannot ask the database for the days");
            last_days(&store).await.map_err(|e| error.because(e))?
        }
    };
    let mut first = None;
    for day in &days {
        if let Err(error) = start(&store, day).await {
            eprintln!("{day}: {error:?}");
            first.get_or_insert(error);
        }
    }
    first.map_or(Ok(ExitCode::SUCCESS), Err)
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

`current_date` is the day in UTC, because sqlx sets the time zone of its connections to that. If a day fails, the program goes on with the
next one. At the end it returns the error of the first day that has failed.

This program does not call `prepare`. Somebody runs `import-orders batch prepare` once for each new version. Then the program itself needs
no right to make tables. [`docs/tables.md`] has the statements for such a role.

# Exit codes

Whatever starts your program only sees the number with which it ends. [`Error::exit_code`](crate::Error::exit_code) makes this number from
the error:

| Code | What it means | What to do |
|---|---|---|
| 0 | The run is completed, now or before | |
| 75 | The start was stopped, another process is at work, or the database is away | Start it again later, and it goes on |
| 78 | The parameters, the source or the steps are others than before, or the run was given up, or the tables do not fit, or the program uses the engine in a wrong way | Look at it first. It would end like this again |
| 1 | A function of the job has failed, for example because a service was away for longer than the `patience`. Or something else went wrong that may pass or not | Start it again a few times. Then look at it |
| 101 | A function of the job has panicked. Rust ends such a program with this number | The same as for 1 |

# Signals

Kubernetes, systemd and `docker stop` ask a program to end before they kill it. First they send the signal SIGTERM. Then they wait for some
time, and then they send SIGKILL, which no program can hear.

With [`stop_on_signals`](crate::Job::stop_on_signals) the job finishes its chunk after the first signal, gives back its parts, and ends with
the code 75. The next start goes on at once. A second signal ends the program without waiting for anything.

[`stop_within`](crate::Job::stop_within) is for a chunk that takes too long for that. What is still at work when this time is nearly over is
cut off. Its transaction is undone, and the next start does this chunk again. Set it to some seconds less than the time after which the
program is killed. Unless set, Kubernetes waits for 30 seconds, and `docker stop` for 10.

In a container your program is usually the first process. Such a process does not even get SIGTERM, unless it listens to it. So without
`stop_on_signals` it works on until it is killed, and the next start waits for the lease.

A server does something else when it is asked to end. So it starts its jobs with [`spawn`](crate::Job::spawn), and stops them itself.

# A CronJob

This is for Kubernetes:

```yaml
apiVersion: batch/v1
kind: CronJob
metadata:
  name: import-orders
spec:
  schedule: "15 2 * * *"
  timeZone: Etc/UTC
  concurrencyPolicy: Forbid         # no second one while the last one is at work
  jobTemplate:
    spec:
      backoffLimit: 4               # so often it is started again after a failure
      activeDeadlineSeconds: 21600  # after six hours it is stopped
      podFailurePolicy:
        rules:
          - action: FailJob         # it is no use to start it again before somebody has looked
            onExitCodes:
              operator: In
              values: [78]
          - action: Ignore          # its computer is taken out of service, which is no failure
            onPodConditions:
              - type: DisruptionTarget
                status: "True"
      template:
        spec:
          restartPolicy: Never      # `podFailurePolicy` needs this
          terminationGracePeriodSeconds: 30
          containers:
            - name: import-orders
              image: registry.example.org/import-orders:1.4.0
              env:
                - name: DATABASE_URL
                  valueFrom:
                    secretKeyRef:
                      name: shop-database
                      key: url
```

Here a night has up to five starts: the first one, and four more if it fails. So `max_starts(20)` in the program is for four nights in a
row. If nothing was saved in any of them, every start of this day is refused until somebody calls `unblock`.

With `parallelism: 3` beside `backoffLimit`, three pods start at once, and share the parts of the job. See [the second
chapter](crate::guide::table_to_table#more-processes).

If a pod is killed, the next one can start before the lease of the first one is over. It waits for that, and then goes on by itself.

# The commands

The line with [`operate`](crate::operate::operate()) gives your program commands that look at the runs and change them, such as
`import-orders batch show import-orders`. If your program is not on the computer where you are, take the program `batchwright`. It has the
same commands, for every database. If the database is on another computer, the address has to say something about TLS:

```sh
cargo install batchwright --features cli
export DATABASE_URL='postgres://operator@db.example.org/shop?sslmode=verify-full'
batchwright show import-orders
```

| Command | What it does |
|---|---|
| `runs`, `runs --open` | shows how the last runs stand, or only the open ones |
| `show import-orders 2026-12-27` | says why a run does not go on, and what to do |
| `rejects import-orders 2026-12-27` | shows what was set aside or is in doubt |
| `check` | says whether all is well, for [an alarm](#alarms) |
| `stop import-orders 2026-12-27` | asks all processes of a run to end after their chunk |
| `unblock` | lets a run go on that the engine has given up |
| `abandon`, `again` | gives a run up, and begins a run anew |
| `drop-step`, `delete`, `prepare` | see [changing a job](#changing-a-job-while-a-run-is-open) and [old runs](#old-runs) |

A command that cannot be undone only says what it would do. It does it if you add `--yes`. No command starts a job, because only your
program knows how.

# The morning after

Call `show` first. Its first line says how the run stands. Below that are the reason, and what you can do:

```text
import-orders 2026-12-27: failed 5 hours ago

Why
  Something went wrong in the last start, 5 hours ago: step `load`: the item at
  {"line":4401,"next":{"byte":41809,"line":4402,"record":4401}} cannot be read, and 10 were set
  aside before, which is the limit: column `amount`: CSV deserialize error: record 4400 (line: 4401,
  byte: 41798): field 1: invalid digit found in string

What to do
  Once the reason is gone, start the job again with this key. It goes on after what was saved.
  `rejects import-orders 2026-12-27` shows the items that were left out: 10 set aside.
```

| The first line | What has happened | What you do |
|---|---|---|
| `completed` | All is done. `rejects` has what was left out | |
| `at work` | A process works on it, as far as its heartbeat tells. `last saved` says whether it gets further | Wait, or ask it to `stop` |
| `stopped` | The job was asked to stop, by a signal or by somebody | Start it again |
| `failed` | A function has returned an error, or something else went wrong | Remove the reason, and start it again |
| `vanished` | The process is gone, and has not said why. It was killed, or its computer is gone | Look there for the reason, such as too little memory. Then start it again |
| `refused` | The start had other parameters than the first one, or there were too many starts (`max_starts`) | Start it with the first parameters. If there were too many starts, remove the reason, and call `unblock` |
| `abandoned` | Somebody has given the run up | Call `again`, if the work is still needed |
| `waits for its first start` | Somebody has called `again` | Start it |

To start it again always means: with the same key. Then it goes on behind the last chunk that was saved.

These reasons are the most usual ones:

- **Too many bad rows.** Allow more with `max_rejects`, and start the job again. Do not correct the file. The run has begun with the other
  file, and a start with a new one fails. You can load the corrected rows later, from a file of their own and with a key of its own.
- **The whole file was wrong.** Then the run has to begin anew. Call `abandon`, put the right file there, call `again`, and start the job.
  But the rows that the first round has written are still in your tables. So the first step of such a job should delete them, for example
  with `delete from orders where day = $1::date`. In the first round there is nothing to delete.
- **One part kills its processes.** After five processes the engine gives the part up, and the error says so. Usually the program needs more
  memory than it has. Take smaller chunks or give it more memory, and call `unblock`.
- **Nothing was saved for an hour.** Then the step ends with an error that says how far its chunk was. [The chapter about
  settings](crate::guide::settings#too-small-and-too-large) has what helps.

# Alarms

A job that fails says so in its log. A job that nobody has started says nothing. So something has to look from outside. `check` does this,
and ends with 2 if something is not well:

```sh
import-orders batch check --late import-orders=26h --idle 1h --unclean --since 1d
```

| Option | What it finds |
|---|---|
| `--late import-orders=26h` | No run of this job was completed in the last 26 hours, whatever the reason is. This is the most important one |
| `--idle 1h` | A run is open, and nobody has worked on it for an hour. This also finds one bad day among good ones |
| `--unclean --since 1d` | A run was completed in the last day, but items were set aside or are in doubt, or a step has no result |

Run it every ten minutes, with cron, a CronJob of its own or your monitoring system. Call somebody if it ends with anything but 0. It ends
with 1 if the database does not answer. With `--json` it prints one JSON object in each line, for other programs.

An alarm can also go by the log. The lines `the start has failed` and `a part has failed` are warnings. The four lines that say how a start
has ended keep their words and fields in all versions 1.x, see R32 in [`docs/rules.md`].

# What to measure

Numbers show how a job changes over weeks. [`watch`](crate::Job::watch) calls a function of yours after each save, at the end of each step,
and at the end of the start. It gets what is new since the last call:

```rust
use batchwright::memory::{Memory, MemoryTx};
use batchwright::{Cx, Error, Job, Progress, Result, list};
use std::process::ExitCode;

async fn copy(cx: Cx<MemoryTx>) -> Result<()> {
    let numbers = cx.step("copy").read(list("numbers", (1..=2500).collect::<Vec<i64>>()));
    numbers.write(async |_tx, _numbers| Ok(())).await?;
    Ok(())
}

/// In place of your metrics.
fn tell(new: &Progress) {
    let step = new.step.as_deref().unwrap_or("the start");
    if new.counts.written > 0 {
        println!("{step}: {} more are written", new.counts.written);
    }
    if let Some(ending) = new.ending {
        println!("{step} has {ending} after {:?}", new.elapsed);
    }
}

async fn run() -> Result<(), Error> {
    let job = Job::new("copy", "2026-12-27").watch(tell);
    println!("{}", job.run(&Memory::new(), copy).await?);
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

Four things are enough for most jobs:

- the items, by what has become of them: `read`, `written`, `rejected` and `in_doubt`
- the seconds, by where they went: `read`, `work`, `write`, `save` and `wait`
- how often something was tried again: `tries`
- when a run of the job was completed last

Use the name of the job and the name of the step as labels. Never use the key of the run, because each day has another one.

A monitoring system asks a program for its numbers now and then. A job is often gone by that time, so it has to hand its numbers over before
it ends. The repository has an example for [Prometheus] and one for [OpenTelemetry].

# Completed, but not with everything

A run can be completed although ten rows were set aside, because the job allows that. [`Report::is_clean`](crate::Report::is_clean) says
whether nothing was left out. Then no item was set aside or is in doubt, and every step has a result. This is about the whole run, and not
only about the last start. The program above prints it. `check --unclean` finds such a run later.

# Old runs

Each run leaves some rows in the tables of batchwright, and a run with thousands of parts leaves thousands. This deletes all runs that ended
more than 90 days ago:

```sh
import-orders batch delete 90d          # says what it would delete
import-orders batch delete 90d --yes
```

A run that is deleted is forgotten. If somebody starts the job with its key again, all of the work is done again. So keep the runs for
longer than that can happen. For the program above these are seven days. Runs that are open are not deleted, however old they are. `check
--idle 30d` finds them, and `abandon` ends them.

# Personal data

An error often has a value in it, such as an address that the database has refused. Errors are in the log and in the tables. The same goes
for the places of bad items. This is what can be where:

| Where | What can be in there | What changes it |
|---|---|---|
| errors, in the log and in the tables | values of a row | [`Job::mask`](crate::Job::mask) |
| the position of a bad item, in the log, in errors and in `batchwright_reject` | the key of a row | [`Job::mask_data`](crate::Job::mask_data) |
| the key of the run, in the log and in errors | a customer, if that is the key | `mask_data` |
| the text of a bad item, in `batchwright_reject` | what you store there with [`keep_rejected`](crate::Reading::keep_rejected), and nothing without it | your function for it. The text of a row that cannot be read goes through `mask_data` |
| the key, the parameters, the positions, the inputs of parts and what steps return, in `batchwright_run` and `batchwright_part` | whatever you put there | nothing. The next start needs them as they are |

So do not use a name or an address as the key of a run, if you can use a number. This job does not show the address of a customer to others:

```rust,no_run
# use batchwright::Job;
# fn job(address: &str) -> Job {
Job::new("export-account", address)
    .mask(|_error| "see the log of the service".into())
    .mask_data(|data| match data.split_once('@') {
        Some((_, host)) => format!("***@{host}"),
        None => data.into(),
    })
# }
# fn main() {}
```

`mask` does not change the error that `run` returns, and the `main` of the programs in this guide prints that error with `{error:?}`. So print
[`error.masked()`](crate::Error::masked) there. This is the text that the log and the tables have as well.

# Several services with one database

The name of the job and the key are all that makes a run. If two services both have a job `nightly` with the date as its key, they share one
run. The first service does its steps. The second one hears that the run was completed before, and does nothing. So put the name of the
service into the name of the job, such as `billing/nightly`. Or give each service tables of its own. In PostgreSQL they can be in a schema:

```rust,no_run
# use batchwright::{Error, postgres::Pg};
# async fn connect(address: &str) -> Result<Pg, Error> {
let store = Pg::connect(address).await?.schema("billing");
# Ok(store) }
# fn main() {}
```

In MySQL, MariaDB and MongoDB they can be in a database of their own. The functions of a job can still write into other databases of the same
server.

# Changing a job while a run is open

A run that has begun goes on with the next version of your program. Most changes do no harm. For some you have to do something:

| You change | What happens to an open run | What you do |
|---|---|---|
| a setting, such as `chunks`, `at_once` or `max_rejects` | The next start uses the new value | |
| You add a step behind all others | It is done when the run comes to it | |
| You add a step in front of one that was begun and is not done | It waits for 10 seconds, and then the start fails. The new step could be the old one with another name | [`.before("load")`](crate::Step::before) at the new step |
| the name of a step | If the step is not done, the same happens. If it is done, its work is done again | [`.formerly("load")`](crate::Step::formerly) at the new name |
| You remove a step that was begun and is not done | The run cannot be completed, and the error names the step | The command `drop-step` |
| the query, the file or its delimiter | A step that has begun with the old one fails | Give it back what it was, or begin the run anew with `abandon` and `again` |
| the parameters | The start is refused | The same |
| the type that a step returns | The stored value has to fit the new type, or the step fails | Give new fields a `#[serde(default)]` |
| a step that was begun gets parts, or loses them | The step fails | Let the old version of the program finish the run, or begin the run anew |

`batch runs --open` shows whether there is an open run at all. The simplest way is to wait until there is none.

A **new version of batchwright** goes on with the runs of an older one, from 0.1.0 on. Programs with both versions can use the same tables
at the same time. Call `prepare` with the new version first. Then replace the programs, one after the other.

# For whoever looks after the database

[`docs/production.md`] is about everything around the program: the user of the job and its rights, poolers such as PgBouncer, TLS,
connections, backups, and what happens in a failover. [`docs/tables.md`] has all tables and columns, queries for a client of the database,
and the rights that each call needs.

[`docs/production.md`]: https://github.com/jjjjjunhyung/batchwright/blob/main/docs/production.md
[`docs/rules.md`]: https://github.com/jjjjjunhyung/batchwright/blob/main/docs/rules.md
[`docs/tables.md`]: https://github.com/jjjjjunhyung/batchwright/blob/main/docs/tables.md
[OpenTelemetry]: https://github.com/jjjjjunhyung/batchwright/tree/main/examples/opentelemetry
[Prometheus]: https://github.com/jjjjjunhyung/batchwright/tree/main/examples/prometheus
