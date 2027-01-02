//! What all cases use: this program, files, signals, and databases in which operators with both versions are at work.

use crate::server::{Server, State};
use crate::work::{By, Call, Look, Place};
use crate::{files, new, old};
use batchwright::Result;
use std::io::{self, BufRead, Write};
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::Duration;
use tokio::time::sleep;

/// What all cases use.
pub struct Tools<S> {
    /// What the names of the folder and of the databases begin with.
    tag: String,
    /// This program.
    pub program: PathBuf,
    /// For files and logs.
    pub folder: PathBuf,
    /// To hold processes and let them go on.
    pub signals: Signals,
    /// Where the databases are.
    server: S,
    /// Databases that are empty, and have been brought up to date by the new version.
    free: Mutex<Vec<Home>>,
    /// How many databases were made.
    made: AtomicUsize,
}

/// Sends signals through one shell, because a new process for each of them would take too long.
pub struct Signals(Mutex<Shell>);

type Shell = (
    std::process::ChildStdin,
    io::BufReader<std::process::ChildStdout>,
);

impl Signals {
    fn new() -> io::Result<Self> {
        let mut shell = std::process::Command::new("/bin/sh")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?;
        let pipes = shell.stdin.take().zip(shell.stdout.take());
        let (ask, answer) = pipes.expect("both are pipes");
        Ok(Signals(Mutex::new((ask, io::BufReader::new(answer)))))
    }

    /// Comes back when the signal was sent, so that the number cannot belong to another process.
    pub fn send(&self, signal: &str, process: u32) {
        let (ask, answer) = &mut *self.0.lock().unwrap();
        let sent = writeln!(ask, "kill -{signal} {process} 2>/dev/null; echo");
        sent.and_then(|()| answer.read_line(&mut String::new()))
            .expect("the shell is there");
    }
}

impl<S: Server> Tools<S> {
    /// What a process says about its work.
    pub fn log(&self, seed: u64, number: usize) -> PathBuf {
        self.folder.join(format!("{seed}-{number}.log"))
    }

    /// `program` is this one, which plays the processes as well.
    pub async fn new(address: &str, program: PathBuf) -> Result<Self> {
        // The tests for both databases are one process.
        static COUNT: AtomicUsize = AtomicUsize::new(0);
        let number = COUNT.fetch_add(1, Relaxed);
        let tag = format!("upgrade_{:x}_{number}", std::process::id());
        let folder = std::env::temp_dir().join(&tag);
        std::fs::create_dir_all(&folder)?;
        files::write(&folder)?;
        Ok(Tools {
            tag,
            program,
            folder,
            server: S::connect(address).await?,
            free: Mutex::default(),
            made: AtomicUsize::new(0),
            signals: Signals::new()?,
        })
    }

    /// A database with the tables of this version.
    pub async fn home(&self, made_by: By) -> Result<Home> {
        let free = match made_by {
            By::Old => None,
            By::New => self.free.lock().unwrap().pop(),
        };
        if let Some(home) = free {
            return Ok(home);
        }
        let number = self.made.fetch_add(1, Relaxed);
        let name = format!("{}_{number}", self.tag);
        let place = self.server.make(&name).await?;
        let home = Home {
            old: old::program::Operator::connect(&place).await?,
            new: new::program::Operator::connect(&place).await?,
            eyes: new::Eyes::connect(&place).await?,
            place,
        };
        home.call(made_by, Call::Prepare).await?;
        Ok(home)
    }

    /// Takes away what the job has written there.
    pub async fn empty(&self, home: &Home) -> Result<()> {
        insist(async || self.server.empty(&home.place).await).await
    }

    /// What is there.
    pub async fn state(&self, home: &Home) -> Result<State> {
        insist(async || self.server.state(&home.place).await).await
    }

    /// Somebody else can have the database, or it goes away. An operator with the version `by` deletes the run. The published one does not
    /// know the history of the starts, and then the new one finds it.
    pub async fn leave(&self, home: Home, made_by: By, by: By) -> Result<()> {
        insist(async || self.server.end_all(&home.place).await).await?;
        if made_by == By::Old {
            return insist(async || self.server.remove(&home.place).await).await;
        }
        home.call(by, Call::Delete).await?;
        self.empty(&home).await?;
        let left = self.state(&home).await?;
        if left != State::default() {
            return Err(format!("{by:?} has deleted the run, and this is left: {left:?}").into());
        }
        home.call(By::New, Call::Delete).await?;
        let works = insist(async || self.server.works(&home.place).await).await?;
        if works != 0 {
            return Err(format!("{works} rows of the history are left of a deleted run").into());
        }
        self.free.lock().unwrap().push(home);
        Ok(())
    }

    /// Removes the databases and files that nobody needs any more. Those of cases that went wrong stay.
    pub async fn clean_up(&self, all_went_well: bool) -> Result<()> {
        let free = std::mem::take(&mut *self.free.lock().unwrap());
        for home in free {
            self.server.remove(&home.place).await?;
        }
        if all_went_well {
            std::fs::remove_dir_all(&self.folder)?;
        }
        Ok(())
    }
}

/// A database, and one who operates its jobs with each of the versions.
pub struct Home {
    /// Where it is.
    pub place: Place,
    old: old::program::Operator,
    new: new::program::Operator,
    eyes: new::Eyes,
}

impl Home {
    /// An operator with this version does this.
    pub async fn call(&self, by: By, call: Call) -> Result<()> {
        let called = insist(async || match by {
            By::Old => self.old.call(call).await,
            By::New => self.new.call(call).await,
        });
        let called = called.await;
        called.map_err(|e| format!("{by:?} cannot {call:?}: {e:?}").into())
    }

    /// An operator with this version looks at the run, if it is there.
    pub async fn look(&self, by: By) -> Result<Option<Look>> {
        let seen = insist(async || match by {
            By::Old => self.old.look().await,
            By::New => self.new.look().await,
        });
        let seen = seen.await;
        seen.map_err(|e| format!("{by:?} cannot look at the run: {e:?}").into())
    }

    /// What is wrong with the numbers of the run that only the new version shows.
    pub async fn look_closer(&self) -> Result<Vec<String>> {
        insist(async || self.eyes.look().await).await
    }
}

/// Whether an error only says that the server has too much to do: it closes connections, or does not answer in time.
pub fn is_overloaded(error: &str) -> bool {
    let words = [
        "SystemOverloadedError",
        "I/O error",
        "error communicating with database",
        "no answer in",
    ];
    words.iter().any(|words| error.contains(words))
}

/// The engine tries again after such an error. An operator has to do that as well.
async fn insist<T>(ask: impl AsyncFn() -> Result<T>) -> Result<T> {
    for _ in 0..20 {
        match ask().await {
            Err(e) if is_overloaded(&format!("{e:?}")) => sleep(Duration::from_millis(250)).await,
            answer => return answer,
        }
    }
    ask().await
}
