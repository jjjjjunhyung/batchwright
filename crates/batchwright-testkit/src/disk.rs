//! The disk of a computer, for jobs that write files.
//!
//! A [`Disk`] is a folder of its own. A process comes to a point before each thing that is done there to a file of
//! [`Disk::file`], so a [`Fault`](crate::process::Fault) can happen at each of them. The name of such a point is what an error about it says
//! behind "cannot": `create`, `write`, `wait until the disk has`, `give the file its name` and so on.
//!
//! ```
//! use batchwright::Job;
//! use batchwright_testkit::{disk::Disk, process::Fault, sim::Sim};
//!
//! # #[tokio::main(flavor = "current_thread", start_paused = true)]
//! # async fn main() {
//! let (sim, disk) = (Sim::new(1), Disk::new());
//! let program = async |p: batchwright_testkit::process::Process| {
//!     p.job(Job::new("job", 1), async |cx| {
//!         let lines = cx.step("export").read(p.numbers(1..=3)).map(async |n| Ok(format!("{n}\n")));
//!         Ok(lines.write_to(disk.file(&p, "numbers.txt")).await?)
//!     }).await
//! };
//! // Everything is written, and the process dies before the file has its name.
//! let first = sim.process("a").on("give the file its name", 1, Fault::DieBefore);
//! assert!(first.start(program).await.died());
//! assert_eq!(disk.text("numbers.txt"), None);
//! sim.process("b").start(program).await.completed();
//! assert_eq!(disk.text("numbers.txt").as_deref(), Some("1\n2\n3\n"));
//! # }
//! ```
//!
//! If the power fails, only that is left for which somebody has waited, see [`Disk::power_fails`].

use crate::process::Process;
use batchwright::{OutFile, Result};
use std::collections::{BTreeMap, HashMap};
use std::ffi::OsString;
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// A folder for the files of a test. It goes away with the last clone of it.
#[derive(Clone)]
pub struct Disk(Arc<Inner>);

struct Inner {
    folder: PathBuf,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    /// What each file had when somebody has waited for it last, by the number of the file, which it keeps with another name.
    bytes: HashMap<u64, Vec<u8>>,
    /// The names that the folder had when somebody has waited for these last.
    names: BTreeMap<OsString, u64>,
    /// What others have seen under the names that jobs have given to files, without what they have seen before.
    seen: BTreeMap<String, Vec<Vec<u8>>>,
    /// Whether a program of [`Disk::on`] has begun and has not come to its end.
    is_at_work: bool,
}

/// What happens to names for which nobody has waited, if the power fails.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Names {
    /// The folder is as it was when somebody has waited for it last.
    Lost,
    /// It has all of them, also those of files whose bytes are lost.
    Kept,
}

impl Drop for Inner {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.folder);
    }
}

impl Default for Disk {
    fn default() -> Self {
        Self::new()
    }
}

impl Disk {
    /// An empty one that nobody else has.
    pub fn new() -> Self {
        static DISKS: AtomicU32 = AtomicU32::new(0);
        let (process, number) = (std::process::id(), DISKS.fetch_add(1, Relaxed));
        let folder = std::env::temp_dir().join(format!("batchwright-disk-{process}-{number}"));
        // One of an earlier test with the same number can have been killed.
        let _ = fs::remove_dir_all(&folder);
        fs::create_dir_all(&folder).expect("there is a folder for temporary files");
        Disk(Arc::new(Inner {
            folder,
            state: Mutex::default(),
        }))
    }

    fn state(&self) -> MutexGuard<'_, State> {
        let state = self.0.state.lock();
        state.unwrap_or_else(PoisonError::into_inner)
    }

    /// Where it is.
    pub fn folder(&self) -> &Path {
        &self.0.folder
    }

    /// A file that this process writes, with a point before everything that is done for it.
    pub fn file(&self, process: &Process, name: &str) -> OutFile {
        self.state().seen.entry(name.into()).or_default();
        let (disk, process) = (self.clone(), process.clone());
        OutFile::new(self.0.folder.join(name)).asks(move |what, path| {
            let (disk, process, path) = (disk.clone(), process.clone(), path.to_owned());
            Box::pin(async move {
                process.point(what).await?;
                disk.is_asked(what, &path)
            })
        })
    }

    /// Somebody is about to do this.
    fn is_asked(&self, what: &str, path: &Path) -> Result<()> {
        self.look();
        match what {
            "wait until the disk has" => {
                // It can have lost its name.
                if let Ok(about) = fs::metadata(path) {
                    let bytes = fs::read(path)?;
                    self.state().bytes.insert(about.ino(), bytes);
                }
            }
            "wait until the disk has the names in" => self.state().names = self.numbers(),
            _ => {}
        }
        Ok(())
    }

    /// Takes note of what anybody could see now.
    fn look(&self) {
        for (name, seen) in &mut self.state().seen {
            let now = fs::read(self.0.folder.join(name)).ok();
            seen.extend(now.filter(|now| seen.last() != Some(now)));
        }
    }

    /// What each of its files is called, and its number.
    fn numbers(&self) -> BTreeMap<OsString, u64> {
        let files = fs::read_dir(&self.0.folder).expect("the folder is there");
        let files = files.map(|file| {
            let file = file.expect("nobody else takes it away");
            (file.file_name(), file.metadata().map(|about| about.ino()))
        });
        files
            .filter_map(|(name, number)| Some((name, number.ok()?)))
            .collect()
    }

    /// Puts a file there, as somebody else would do it.
    pub fn put(&self, name: &str, bytes: impl AsRef<[u8]>) {
        fs::write(self.0.folder.join(name), bytes).expect("the folder is there");
        self.keep_all();
    }

    /// The disk has everything that is there.
    fn keep_all(&self) {
        let names = self.numbers();
        let bytes = names.iter().map(|(name, number)| {
            let bytes = fs::read(self.0.folder.join(name));
            (*number, bytes.expect("it is there"))
        });
        let bytes = bytes.collect();
        let mut state = self.state();
        (state.bytes, state.names) = (bytes, names);
    }

    /// Everything goes away, for the next case.
    pub fn clear(&self) {
        for name in self.numbers().keys() {
            fs::remove_file(self.0.folder.join(name)).expect("it is there");
        }
        *self.state() = State::default();
    }

    /// Runs a program of the computer to which the disk belongs. If the last one has died, the power has failed since.
    pub async fn on<T>(&self, names: Names, program: impl Future<Output = T>) -> T {
        if std::mem::replace(&mut self.state().is_at_work, true) {
            self.power_fails(names);
        }
        let ended = program.await;
        self.state().is_at_work = false;
        ended
    }

    /// The computer stands still, and begins anew. Whatever nobody has waited for is lost.
    pub fn power_fails(&self, names: Names) {
        self.look();
        let (now, mut state) = (self.numbers(), self.state());
        let (bytes, kept) = (
            std::mem::take(&mut state.bytes),
            std::mem::take(&mut state.names),
        );
        drop(state);
        for name in now.keys() {
            fs::remove_file(self.0.folder.join(name)).expect("it is there");
        }
        let left = match names {
            Names::Lost => kept,
            Names::Kept => now,
        };
        for (name, number) in left {
            let bytes = bytes.get(&number).map_or(&[][..], Vec::as_slice);
            fs::write(self.0.folder.join(name), bytes).expect("the folder is there");
        }
        self.keep_all();
    }

    /// What a file has, if it is there.
    pub fn bytes(&self, name: &str) -> Option<Vec<u8>> {
        fs::read(self.0.folder.join(name)).ok()
    }

    /// The same as a text.
    pub fn text(&self, name: &str) -> Option<String> {
        let bytes = self.bytes(name)?;
        Some(String::from_utf8_lossy(&bytes).into_owned())
    }

    /// The names of all files, in order.
    pub fn names(&self) -> Vec<String> {
        let names = self.numbers().into_keys();
        names
            .map(|name| name.to_string_lossy().into_owned())
            .collect()
    }

    /// Everything that somebody could have seen under this name, one after the other, as far as the points of the processes show it.
    pub fn seen(&self, name: &str) -> Vec<String> {
        self.look();
        let state = self.state();
        let seen = state.seen.get(name).into_iter().flatten();
        seen.map(|bytes| String::from_utf8_lossy(bytes).into_owned())
            .collect()
    }
}
