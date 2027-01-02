//! Commands for somebody who operates jobs: what has failed in the night, why, and what to do about it.
//!
//! A program hands the rest of its arguments on, and has all of them with one line:
//!
//! ```no_run
//! # use batchwright::{Cx, Job, Result, store::Store};
//! use batchwright::operate::operate;
//! use std::process::ExitCode;
//!
//! # async fn connect() -> Result<batchwright::memory::Memory> { Ok(batchwright::memory::Memory::new()) }
//! # async fn import<Tx: Send>(cx: Cx<Tx>) -> Result<()> { Ok(()) }
//! # async fn run() -> Result<ExitCode> {
//! let store = connect().await?; // a `Pg`, a `Mysql`, a `Mongo` or any other store
//! match std::env::args().nth(1).as_deref() {
//!     // program batch show import-orders 2026-12-27
//!     Some("batch") => Ok(operate(&store, std::env::args().skip(2)).await),
//!     _ => {
//!         let report = Job::new("import-orders", "2026-12-27").run(&store, import).await?;
//!         println!("{report}");
//!         Ok(ExitCode::SUCCESS)
//!     }
//! }
//! # }
//! ```
//!
//! This way the commands have the address, the schema and the rights of the program, and always fit its tables. In Kubernetes nothing has to be
//! installed: `kubectl exec deploy/shop -- shop batch runs --open`.
//!
//! # Without a program of your own
//!
//! The crate has a program that does the same for any database that it knows. It is called `batchwright`:
//!
//! ```text
//! cargo install batchwright --features cli
//! export DATABASE_URL='postgres://operator@db.example.org/shop?sslmode=verify-full'
//! batchwright show import-orders 2026-12-27
//! ```
//!
//! | | |
//! |---|---|
//! | `--database <address>` | begins with `postgres://`, `mysql://`, `mariadb://` or `mongodb://`. Everybody on the computer can see the arguments of a program, so an address with a password is better off in `DATABASE_URL` |
//! | `--schema <name>` | where the tables are, if the program says so with `Pg::schema` |
//!
//! It connects to PostgreSQL over TLS if the address says so (`sslmode=require`, or `verify-full` to know that it is the right server), and
//! refuses an address of another computer that says nothing about it. For MySQL and MariaDB it is the same with `ssl-mode=REQUIRED` and
//! `VERIFY_IDENTITY`. The name of the database of MongoDB is in the address: `mongodb://db.example.org/shop`.
//!
//! Its version has to fit the tables. Within 1.x it can be older than the programs that run the jobs. If it is newer, it can say that something is
//! missing in the tables. Then call `batchwright prepare`, with a role that may add to them, or use an older one. The programs go on either
//! way.
//!
//! # The commands
//!
//! `help` shows all of them with their options.
//!
//! | | |
//! |---|---|
//! | `runs [job]` | the last runs: how each one stands, and why it has failed |
//! | `show <job> [key]` | everything about one run: which step has failed and why, what was set aside, how far each step is, what each start has done and where its time went, and what to do now |
//! | `rejects <job> <key>` | the items that were set aside, and why |
//! | `check` | whether all is well, for an [alarm](#for-an-alarm) |
//! | `stop`, `unblock`, `abandon`, `again`, `drop-step` | what [`Store`] has under these names |
//! | `delete 90d` | deletes the runs that ended longer ago than that |
//! | `prepare` | makes the tables, or adds what is missing in them |
//!
//! What cannot be undone (`abandon`, `again`, `drop-step`, `delete`) only says what it would do, unless there is a `--yes`. There is no command
//! that starts a job, because only your program knows how.
//!
//! [The guide](crate::guide::running#the-morning-after) says what to do for each state of a run.
//!
//! A time that is shown in full is in UTC, and says so. How long ago something was goes by the clock of the database. Keys and errors can come
//! from outside, so a character that a terminal would obey is shown as a number, such as `\u{1b}`.
//!
//! # For an alarm
//!
//! `check` ends with 0 if all is well, and with 2 if something is not. Then it says what it is, in one line for each run:
//!
//! ```text
//! program batch check --late import-orders=26h --idle 1h --unclean --since 1d
//! ```
//!
//! | | |
//! |---|---|
//! | `--late <job>=26h` | no run of this job was completed in the last 26 hours. This notices everything that can keep a job from its end, also that nobody has started it |
//! | `--idle 1h` | a run is open, and nobody has worked on it for an hour |
//! | `--unclean` | a run was completed although items were set aside or are in doubt, or without a result of one of its steps. Such a run stays like that, so `--since 1d` only looks at those of the last day |
//!
//! Of the last two it names 100 runs at most. Every other code is a reason for an alarm as well: 1 if the database did not answer, 64 if the
//! arguments are wrong.
//!
//! # For programs
//!
//! With `--json` the commands that look print one JSON object for each line, and nothing else. Its fields stay the same in all versions 1.x, and
//! only new ones come. The words without `--json` can be others in each version.
//!
//! | | Fields |
//! |---|---|
//! | `runs` | `run`, `job`, `key`, `round`, `state`, `created_at`, `ended_at`, `unblocked_at`, `at_work`, `starts`, `read`, `written`, `rejected`, `in_doubt`, `left_out`, `params`, `value` and `last_start` with `start`, `host`, `began_at`, `seen_at`, `ended_at`, `is_alive`, `ending`, `failure` |
//! | `show` | the same for one run, and with it `steps`, each with `step`, `parts`, `done`, `owned`, `given_up`, `read`, `written`, `rejected`, `in_doubt`, `failure`, `created_at`, `saved_at`, `files`, each with `part`, `name`, `bytes`, `whole`, and `history`, the last starts. They have the fields of `last_start` and `steps`, each with `step`, `began_at`, `seen_at`, `ended_at`, `ending`, `failure`, `parts`, `read`, `written`, `rejected`, `in_doubt`, `chunks`, `tries`, `read_ms`, `work_ms`, `write_ms`, `save_ms`, `wait_ms` |
//! | `rejects` | `step`, `part`, `position`, `kind`, `reason`, `item`, `created_at` |
//! | `check` | `problem`, which is `late`, `idle` or `unclean`, and the fields of the run as in `runs`. If a job was never completed there are only `problem` and `job` |
//!
//! They mean what [`RunInfo`], [`StartInfo`](crate::store::StartInfo), [`StepInfo`](crate::store::StepInfo),
//! [`FileInfo`](crate::store::FileInfo), [`WorkInfo`](crate::store::WorkInfo) and [`RejectInfo`](crate::store::RejectInfo) say. A time is a
//! text like `2026-12-27T03:12:05.123456Z`.
//! What there is none of is `null`. The numbers of runs and starts are texts, because many programs cannot read a number that is so large without
//! changing it. For example, the keys of all runs whose process vanished:
//!
//! ```text
//! program batch runs --idle 0s --json | jq -r 'select(.last_start != null and .last_start.ending == null) | .key'
//! ```

mod args;
mod changes;
mod json;
mod lines;
mod looks;
mod show;
mod text;

use crate::error::{Error, ErrorKind, chain};
use crate::store::{RunInfo, Store};
use crate::words::plain;
use args::{Command, Key, parse, usage_of};
use std::io::{self, ErrorKind as IoErrorKind, Write};
use std::process::ExitCode;
use std::time::Duration;
use text::Teller;

/// Does what the arguments say, and returns what the program should end with. They are those behind the word with which the program
/// has told that somebody wants to operate its jobs. See the [module](self) for all commands.
///
/// ```
/// # use batchwright::{Result, memory::Memory};
/// use batchwright::operate::operate;
/// use std::process::ExitCode;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> ExitCode {
/// # let store = Memory::new();
/// // Prints all open runs of a job. In a program the arguments are `std::env::args().skip(2)`.
/// operate(&store, ["runs", "import-orders", "--open"]).await
/// # }
/// ```
///
/// | Code | |
/// |---|---|
/// | 0 | it is done, and with `check` all is well |
/// | 1 | it could not be done: the database has not answered or refuses it, or there is no such run |
/// | 2 | only with `check`: something is not well |
/// | 64 | the arguments are wrong, or `--yes` is missing. Nothing was done |
///
/// It writes to the standard output, and errors to the standard error. If nobody reads the output any more, as with `| head`, it ends, and
/// that is no error.
#[doc(alias("CommandLineJobOperator", "cli", "command_line", "job_operator"))]
pub async fn operate<S: Store>(
    store: &S,
    args: impl IntoIterator<Item = impl Into<String>>,
) -> ExitCode {
    let args: Vec<String> = args.into_iter().map(Into::into).collect();
    let code = operate_into(store, args, &mut io::stdout(), &mut io::stderr()).await;
    code.into()
}

/// The same with other places for the output and for errors.
#[doc(hidden)]
pub async fn operate_into<S: Store>(
    store: &S,
    args: Vec<String>,
    out: &mut (dyn Write + Send),
    errors: &mut (dyn Write + Send),
) -> u8 {
    let ended = match parse(&args) {
        Ok(command) => Operator { store, out }.does(command).await,
        Err(what) => Err(Trouble::Wrong(what)),
    };
    // Nobody can be told that this does not work.
    let _ = match &ended {
        Err(Trouble::Wrong(what)) => {
            let command = args.first().map_or("", |first| first);
            write!(errors, "{}\n\n{}", plain(what), usage_of(command))
        }
        Err(Trouble::NotSure(how)) => writeln!(errors, "Nothing was done. This does it: {how}"),
        Err(Trouble::Error(error)) => writeln!(errors, "{}", in_words(store, error)),
        Err(Trouble::Output(error)) => writeln!(errors, "the output cannot be written: {error}"),
        Err(Trouble::NobodyReads) | Ok(_) => Ok(()),
    };
    match ended {
        Ok(code) => code,
        Err(Trouble::NobodyReads) => 0,
        Err(Trouble::Error(_) | Trouble::Output(_)) => 1,
        Err(Trouble::Wrong(_) | Trouble::NotSure(_)) => WRONG,
    }
}

/// What programs end with whose arguments are wrong, by `sysexits.h`.
const WRONG: u8 = 64;
/// What `check` ends with if something is not well.
const NOT_WELL: u8 = 2;

// For the program `batchwright`.

/// How to call the commands.
#[doc(hidden)]
pub fn usage() -> String {
    args::usage()
}

/// Whether the arguments ask for something that is in a database. If not, they are wrong or ask for help, and any store will do.
#[doc(hidden)]
pub fn asks_a_database(args: &[String]) -> bool {
    parse(args).is_ok_and(|command| command != Command::Help)
}

/// A text in one line, in which a terminal finds nothing to obey.
#[doc(hidden)]
pub fn in_one_line(text: &str) -> String {
    plain(text)
}

/// Why a command was not done to its end.
enum Trouble {
    /// The arguments are wrong, and how.
    Wrong(String),
    /// It cannot be undone, and nobody has said that it shall be done all the same. This is how to say it.
    NotSure(String),
    Error(Error),
    Output(io::Error),
    /// Whoever has read the output has enough, as `head` does.
    NobodyReads,
}

impl From<Error> for Trouble {
    fn from(error: Error) -> Self {
        Trouble::Error(error)
    }
}

impl From<io::Error> for Trouble {
    fn from(error: io::Error) -> Self {
        match error.kind() {
            IoErrorKind::BrokenPipe => Trouble::NobodyReads,
            _ => Trouble::Output(error),
        }
    }
}

/// For a run that is not like the command needs it.
fn refused(what: String) -> Trouble {
    Error::new(ErrorKind::Misuse, what).into()
}

/// The error with everything that caused it, in the words of the store where it has better ones.
fn in_words(store: &impl Store, error: &Error) -> String {
    let text = plain(&chain(error, |error| store.words(error)));
    match error.kind() {
        ErrorKind::Tables if text.contains("prepare`") => {
            format!("{text}. Here this is the command `prepare`")
        }
        _ => text,
    }
}

/// Does what the commands say, one of them.
struct Operator<'a, S> {
    store: &'a S,
    out: &'a mut (dyn Write + Send),
}

impl<S: Store> Operator<'_, S> {
    /// Prints this.
    fn says(&mut self, text: &str) -> Result<(), Trouble> {
        self.out.write_all(text.as_bytes())?;
        // Otherwise nobody hears of an error at the very end.
        Ok(self.out.flush()?)
    }

    async fn teller(&self) -> Result<Teller, Trouble> {
        let now = self.store.now().await?;
        Ok(Teller { now })
    }

    async fn find(&self, run: &Key) -> Result<RunInfo, Trouble> {
        let found = self.store.find(&run.job, &run.key).await?;
        found.ok_or_else(|| refused(format!("there is no run {run}")))
    }

    async fn does(mut self, command: Command) -> Result<u8, Trouble> {
        match command {
            Command::Help => self.says(&usage())?,
            Command::Runs { query, json } => self.runs(&query, json).await?,
            Command::Show {
                job,
                key,
                starts,
                json,
            } => self.shows(job, key, starts, json).await?,
            Command::Rejects {
                run,
                skip,
                limit,
                json,
            } => self.rejects(&run, (skip, limit), json).await?,
            Command::Check {
                late,
                idle,
                unclean,
                since,
                json,
            } => {
                let unclean = unclean.then_some(since.unwrap_or(Duration::MAX));
                return self.checks(&late, idle, unclean, json).await;
            }
            Command::Stop(run) => self.stops(&run).await?,
            Command::Unblock(run) => self.unblocks(&run).await?,
            Command::Abandon { run, yes } => self.abandons(&run, yes).await?,
            Command::Again { run, yes } => self.begins_anew(&run, yes).await?,
            Command::DropStep { run, step, yes } => self.drops_step(&run, &step, yes).await?,
            Command::Delete { age, yes } => self.deletes(age, yes).await?,
            Command::Prepare => {
                self.store.prepare().await?;
                self.says("the tables have all that this version needs\n")?;
            }
        }
        Ok(0)
    }
}
