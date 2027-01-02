//! A file that a step writes (R34).
//!
//! Each owner of a part writes into a file of its own, beside the one that the job wants. What the owners do with these files is in
//! `chunk/out.rs`. Here is how: everything that touches the disk goes through a [`Folder`], on a thread of its own, because a disk can take
//! its time, and the leases have to be renewed meanwhile.

use super::PIECE;
use crate::error::{Error, ErrorKind, Result};
use crate::log::debug;
use crate::shared::random;
use crate::source::Fingerprint;
use crate::store::{Claim, Counts, Fut};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::ffi::{OsStr, OsString};
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::panic::resume_unwind;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::task::spawn_blocking;
use tokio::time::timeout;

/// A file that a step writes, for [`Reading::write_to`](crate::Reading::write_to).
///
/// It gets its name when it is whole. Until then nobody sees anything of it there, and a file that had the name before stays as it is.
///
/// The bytes of the items are written as they are, and whoever makes them also makes the ends of the lines. Everything else is said here:
///
/// ```
/// use batchwright::{OutFile, Result};
///
/// // CSV, with items from `csv_line`. The last line has the number of the rows.
/// let orders = OutFile::new("out/orders.csv")
///     .header("id,amount\n")
///     .footer(|counts| format!("TOTAL,{}\n", counts.written));
///
/// // A JSON array, with items from `json_line`.
/// let orders = OutFile::new("out/orders.json").header("[\n").between(",").footer(|_| "]\n");
///
/// // Items without a line end, such as those of `lines`.
/// let names = OutFile::new("out/names.txt").between("\n").footer(|_| "\n");
///
/// // Columns of a fixed width. `format!` cuts nothing off, and counts letters and not bytes. So look whether all of it fits.
/// let orders = OutFile::new("out/orders.txt").header(format!("{:<29}\n", "ORDERS"));
/// fn fixed(id: i64, name: &str, amount: i64) -> Result<String> {
///     let line = format!("{id:>8}{name:<12}{amount:>9}\n");
///     match line.len() {
///         30 => Ok(line),
///         _ => Err(format!("order {id} does not fit into its columns").into()),
///     }
/// }
/// # drop((orders, names, fixed(1, "kim", 2).unwrap()));
/// # fixed(1, "a name that is too long", 2).unwrap_err();
/// ```
///
/// # The disk
///
/// The next start goes on with what this one has written. So **the disk has to outlive the process**. In a container that needs a volume, and if
/// processes on several computers work on the run, one that all of them share. If the half written file is gone, every start ends with
/// an error of the kind [`Changed`](ErrorKind::Changed), until somebody gives the run up with [`abandon`](crate::store::Store::abandon). Mount
/// the folder and not the file alone, because nothing can take the place of a file that is mounted.
///
/// While the step is at work, the rows are in a file beside this one, such as `.orders.csv.17-5f2b9c0d1e3a4b5c-0-3c1d00a2b4c6d8e0`. The 17
/// is the number of the run. Each process that takes the part has one of its own, and first copies what is there. So there has to be room for
/// the file twice. At the end only the finished one is left. But what a run has written that was given up stays there, so delete the files
/// with its number.
///
/// # The name
///
/// - Each part of a step and each run needs a file of its own. So put the [number](crate::Part::number) of the part into the name, and
///   something of the key of the run. A name from the data alone, such as that of a shop, can be there twice. Two parts with the same file are
///   refused if one process works on both of them. Otherwise nobody notices it, and only the rows of the last one are left. So it is with two
///   runs.
/// - It has to be the same one in every start of the run. A date comes from the key, and not from the clock: after midnight the next start would
///   ask for another file, which is refused.
/// - A relative path begins in the folder in which the program is when [`new`](Self::new) is called. A start by hand from another folder does not
///   find what the one before has written. So better take the whole path, or a setting.
/// - The folder has to be there. The file has the rights of a new one, and not those of the file that it replaces. If the name was a link, it
///   takes the place of the link.
/// - Windows does not replace a file that another program has open, unless that one allows it. Then the step ends with an error, and the next
///   start only has to give the file its name.
#[doc(alias("FlatFileItemWriter", "JsonFileItemWriter", "export"))]
#[derive(Clone)]
#[must_use = "nothing is written until a step gets it with `write_to`"]
pub struct OutFile {
    path: PathBuf,
    header: Vec<u8>,
    between: Vec<u8>,
    footer: Option<Arc<Footer>>,
    pack: Option<Arc<Pack>>,
    ask: Option<Arc<Ask>>,
}

type Footer = dyn Fn(Counts) -> Vec<u8> + Send + Sync;
type Pack = dyn Fn(&[u8]) -> Result<Vec<u8>> + Send + Sync;

/// A test hears of everything that is about to be done to a file. It can end the process there, or let it fail.
type Ask = dyn Fn(&'static str, &Path) -> Fut<'static, Result<()>> + Send + Sync;

impl fmt::Debug for OutFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OutFile")
            .field("path", &self.path)
            .field("header", &self.header.escape_ascii().to_string())
            .field("between", &self.between.escape_ascii().to_string())
            .field("footer", &self.footer.is_some())
            .field("pack", &self.pack.is_some())
            .finish_non_exhaustive()
    }
}

impl OutFile {
    /// A file with this path. Nothing is done with it before the step begins.
    pub fn new(path: impl AsRef<Path>) -> Self {
        let path = path.as_ref();
        OutFile {
            // Now, because the program can go to another folder until then.
            path: std::path::absolute(path).unwrap_or_else(|_| path.into()),
            header: vec![],
            between: vec![],
            footer: None,
            pack: None,
            ask: None,
        }
    }

    /// What the file begins with, such as the names of the columns. It is there without any item as well.
    pub fn header(mut self, text: impl Into<Vec<u8>>) -> Self {
        self.header = text.into();
        self
    }

    /// What is between two items, and not in front of the first or behind the last one: a comma in a JSON array, or a line end for items
    /// that have none.
    pub fn between(mut self, text: impl Into<Vec<u8>>) -> Self {
        self.between = text.into();
        self
    }

    /// What the file ends with. The function gets the [`Counts`] of the part over all starts, and is called when all items are there, also
    /// if there was none.
    ///
    /// Nothing else is known over all starts. If a function of the step adds up the amounts in a variable, the sum is wrong as soon as
    /// there is a second start, because that one only sees the rest of the items. So find the sum in a step of its own:
    ///
    /// ```no_run
    /// # use batchwright::{Cx, OutFile, Result, csv, csv_line};
    /// # #[derive(serde::Serialize, serde::Deserialize)] struct Order { id: i64, amount: i64 }
    /// # struct Tx;
    /// # async fn sum_of_orders(tx: &mut Tx) -> Result<i64> { Ok(0) }
    /// # async fn job(cx: Cx<Tx>) -> Result<()> {
    /// let sum = cx.step("sum").tx(async |tx| sum_of_orders(tx).await).await?;
    /// let file = OutFile::new("out/orders.csv").footer(move |counts| format!("TOTAL,{},{sum}\n", counts.written));
    /// let orders = cx.step("export").read(csv::<Order>("orders.csv"));
    /// orders.map(async |order| csv_line(&order)).write_to(file).await?;
    /// # Ok(()) }
    /// ```
    #[doc(alias = "trailer")]
    pub fn footer<B: Into<Vec<u8>>>(
        mut self,
        text: impl Fn(Counts) -> B + Send + Sync + 'static,
    ) -> Self {
        self.footer = Some(Arc::new(move |counts| text(counts).into()));
        self
    }

    /// Packs the file. What packs it is a crate of your choice, such as `flate2` or `zstd`:
    ///
    /// ```
    /// use batchwright::OutFile;
    /// use flate2::{Compression, write::GzEncoder};
    /// use std::io::Write;
    ///
    /// let file = OutFile::new("out/orders.csv.gz").pack(|bytes| {
    ///     let mut packed = GzEncoder::new(vec![], Compression::default());
    ///     packed.write_all(bytes)?;
    ///     Ok(packed.finish()?)
    /// });
    /// // The same with `zstd`.
    /// # mod zstd { pub fn encode_all(bytes: &[u8], _: i32) -> std::io::Result<Vec<u8>> { Ok(bytes.into()) } }
    /// let file = OutFile::new("out/orders.csv.zst").pack(|bytes| Ok(zstd::encode_all(bytes, 0)?));
    /// ```
    ///
    /// The function gets the bytes of one save, with the header or the footer if these belong to it. What it returns has to be a packed file,
    /// and two of these one behind the other have to be one as well. This is so for gzip and zstd, and not for a zip file. So the file has as
    /// many of them (members, or frames) as there were saves, and each is packed by itself. With larger [`chunks`](crate::Reading::chunks)
    /// the file gets smaller: 10,000 rows are mostly enough.
    ///
    /// `gzip`, `zstd` and most other programs read such a file like any other. In Rust the `MultiGzDecoder` of `flate2` does, and its
    /// `GzDecoder` only reads the first member. For the sources of this crate see [`unpack`](crate::Csv::unpack).
    ///
    /// The function works on a thread of its own, and the parts of a step pack at the same time. A run that has begun to write a file without
    /// it does not go on with it, or the other way round, because nobody could read a file that is only packed in one half.
    #[doc(alias("compress", "gzip", "zstd"))]
    pub fn pack(mut self, pack: impl Fn(&[u8]) -> Result<Vec<u8>> + Send + Sync + 'static) -> Self {
        self.pack = Some(Arc::new(pack));
        self
    }

    /// For the tests of the crate. Nobody waits for the disk any more with this, because that is what they look at.
    #[doc(hidden)]
    pub fn asks(
        mut self,
        ask: impl Fn(&'static str, &Path) -> Fut<'static, Result<()>> + Send + Sync + 'static,
    ) -> Self {
        self.ask = Some(Arc::new(ask));
        self
    }

    /// The bytes of one save. `written` items come before these, and the footer comes behind them if the counts for it are there.
    pub(crate) fn bytes<T: AsRef<[u8]>>(
        &self,
        items: &[T],
        is_first: bool,
        written: u64,
        end: Option<Counts>,
    ) -> Vec<u8> {
        let mut bytes = if is_first {
            self.header.clone()
        } else {
            vec![]
        };
        for (number, item) in (written..).zip(items) {
            if number > 0 {
                bytes.extend(&self.between);
            }
            bytes.extend(item.as_ref());
        }
        if let (Some(footer), Some(counts)) = (&self.footer, end) {
            bytes.extend(footer(counts));
        }
        bytes
    }

    /// The same as it goes into the file. Without a byte there is nothing to pack, unless the file would have none at all: that is no packed
    /// file.
    pub(crate) async fn packed(
        &self,
        bytes: &Arc<Vec<u8>>,
        is_needed: bool,
    ) -> Result<Arc<Vec<u8>>> {
        let bytes = Arc::clone(bytes);
        match &self.pack {
            Some(pack) if is_needed || !bytes.is_empty() => {
                let pack = Arc::clone(pack);
                aside(move || pack(&bytes)).await.map(Arc::new)
            }
            _ => Ok(bytes),
        }
    }

    pub(crate) fn is_packed(&self) -> bool {
        self.pack.is_some()
    }

    /// The folder, and the name that the file gets in there. `None` if the path has no name at its end.
    pub(crate) fn place(&self) -> Option<(Folder, OsString)> {
        let folder = Folder {
            path: self.path.parent()?.into(),
            ask: self.ask.clone(),
            turn: Arc::default(),
        };
        Some((folder, self.path.file_name()?.into()))
    }
}

/// How the files of the owners of a part are called.
#[derive(Debug)]
pub(crate) struct Names {
    /// What all of them begin with.
    prefix: String,
    /// The one of this owner.
    pub own: String,
}

impl Names {
    /// Most programs that look for new files pass over one whose name begins with a dot. The name of the file can have no more than 255
    /// bytes in most places, and a step has 200 alone. So that and all of a long name are only in the fingerprint.
    pub fn new(name: &OsStr, claim: &Claim) -> Self {
        let (name, mut print) = (name.to_string_lossy(), Fingerprint::default());
        print.add_piece(name.as_bytes());
        print.add_piece(claim.at.step.as_bytes());
        let mut end = name.len().min(100);
        while !name.is_char_boundary(end) {
            end -= 1;
        }
        let (run, print, part) = (claim.at.run, print.text(), claim.part);
        let prefix = format!(".{}.{run}-{print}-{part}-", &name[..end]);
        let own = format!("{prefix}{:016x}", claim.owner);
        Names { prefix, own }
    }

    /// Whether this is the name of an owner of the same part, while it wrote the same file.
    pub fn is_ours(&self, name: &str) -> bool {
        name.starts_with(&self.prefix)
    }

    /// The name of the file for which an owner wrote this one, or how that begins.
    pub fn of(own: &str) -> &str {
        let name = own.rsplit_once('.').map_or(own, |(name, _)| name);
        name.strip_prefix('.').unwrap_or(name)
    }
}

/// What is noted about the file of a part (R34). Every version of the program has to know it, because it is stored.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct Written {
    /// The one that has it. It belongs to the owner who has saved this.
    pub name: String,
    /// How much of it counts. What comes behind that was never saved.
    pub bytes: u64,
    /// What these bytes are.
    pub fingerprint: String,
    /// Whether they are packed.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub packed: bool,
    /// Whether nothing comes after them any more.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub whole: bool,
    /// Who writes the same file, so that this part cannot.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub same_as: Option<String>,
}

impl Written {
    pub fn note(&self) -> Value {
        json!({ "file": self })
    }
}

/// The fingerprint of a file that grows. What is added can have any length.
#[derive(Clone, Default)]
pub(crate) struct Print {
    whole: Fingerprint,
    /// What is behind the last eight bytes that are in there.
    rest: Vec<u8>,
}

impl Print {
    pub fn add(&mut self, bytes: &[u8]) {
        let missing = (8 - self.rest.len()).min(bytes.len());
        let (first, bytes) = bytes.split_at(missing);
        self.rest.extend(first);
        if self.rest.len() == 8 {
            self.whole.add(&self.rest);
            let (whole, rest) = bytes.split_at(bytes.len() / 8 * 8);
            self.whole.add(whole);
            self.rest = rest.into();
        }
    }

    pub fn text(&self) -> String {
        let mut all = self.whole.clone();
        all.add(&self.rest);
        all.text()
    }
}

/// The folder in which a file is written.
#[derive(Clone)]
pub(crate) struct Folder {
    path: PathBuf,
    ask: Option<Arc<Ask>>,
    /// One thing is done after the other, also if nobody waits for the first one any more.
    turn: Arc<Mutex<()>>,
}

/// Does something on a thread of its own.
async fn aside<T, E>(work: impl FnOnce() -> Result<T, E> + Send + 'static) -> Result<T, E>
where
    T: Send + 'static,
    E: From<io::Error> + Send + 'static,
{
    match spawn_blocking(work).await {
        Ok(done) => done,
        Err(e) => match e.try_into_panic() {
            Ok(panic) => resume_unwind(panic),
            Err(_) => Err(io::Error::other("the runtime ended meanwhile").into()),
        },
    }
}

/// For something that need not be there.
fn if_there<T>(done: io::Result<T>) -> io::Result<Option<T>> {
    match done {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        done => done.map(Some),
    }
}

impl Folder {
    /// Does this to a file. `what` are the words for it behind "cannot".
    async fn act<T: Send + 'static>(
        &self,
        what: &'static str,
        name: impl AsRef<Path>,
        work: impl FnOnce(&Path) -> io::Result<T> + Send + 'static,
    ) -> Result<T> {
        let path = self.path.join(name);
        let shown = path.display().to_string();
        let done = async {
            if let Some(ask) = &self.ask {
                ask(what, &path).await?;
            }
            let turn = Arc::clone(&self.turn).lock_owned().await;
            let done = aside(move || {
                let _turn = turn;
                work(&path)
            });
            Ok(done.await?)
        };
        let done: Result<T> = done.await;
        done.map_err(|e| {
            let error = Error::new(ErrorKind::Function, format!("cannot {what} {shown}"));
            error.because(e).into()
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The same path for the same file, however somebody has written it down. If the disk does not say so in time, it is the one that was
    /// written down.
    pub async fn whole_path(&self, name: &OsStr, limit: Duration) -> PathBuf {
        let folder = self.path.clone();
        let found = timeout(limit, aside(move || fs::canonicalize(folder))).await;
        let found = found.ok().and_then(io::Result::ok);
        found.as_ref().unwrap_or(&self.path).join(name)
    }

    /// Refuses a name that no file can get. Otherwise nobody would hear of it before everything is written.
    pub async fn look_at(&self, name: &OsStr) -> Result<()> {
        let look = |path: &Path| {
            if if_there(fs::metadata(path))?.is_some_and(|about| !about.is_file()) {
                return Err(io::Error::other("it is there already, and it is no file"));
            }
            // Some file systems only have names that are UTF-8, and say so when a file gets another one.
            if path.to_str().is_none() {
                let mut other = path.as_os_str().to_owned();
                other.push(format!(".{:x}", random()));
                File::create_new(&other)?;
                fs::remove_file(&other)?;
            }
            Ok(())
        };
        self.act("make", name, look).await
    }

    /// The files of the owners that a part had before this one. Nothing if nobody may see what is in the folder, or if that is gone.
    pub async fn files_of(&self, names: &Names) -> Result<Vec<String>> {
        let prefix = names.prefix.clone();
        let list = move |path: &Path| {
            let files = match fs::read_dir(path) {
                Err(e) if CLOSED.contains(&e.kind()) => return Ok(vec![]),
                files => files?,
            };
            let mut all = vec![];
            for file in files {
                let name = file?.file_name().into_string();
                all.extend(name.ok().filter(|name| name.starts_with(&prefix)));
            }
            Ok(all)
        };
        self.act("read the folder", "", list).await
    }

    pub async fn create(&self, name: &str) -> Result<Arc<File>> {
        let create = |path: &Path| {
            let mut options = OpenOptions::new();
            // It can be there from a try before this one.
            options.read(true).write(true).create(true).truncate(true);
            let created = options.open(path);
            created.map(Arc::new).map_err(|e| match e.kind() {
                io::ErrorKind::NotFound => {
                    io::Error::new(e.kind(), "there is no folder for it. Make that first")
                }
                _ => e,
            })
        };
        self.act("create", name, create).await
    }

    /// Opens a file to read it, if it is there.
    pub async fn open(&self, name: impl AsRef<Path>) -> Result<Option<Arc<File>>> {
        let open = |path: &Path| Ok(if_there(File::open(path))?.map(Arc::new));
        self.act("open", name, open).await
    }

    /// How many bytes it has, if it is there.
    pub async fn size(&self, name: impl AsRef<Path>) -> Result<Option<u64>> {
        let size = |path: &Path| Ok(if_there(fs::metadata(path))?.map(|about| about.len()));
        self.act("look at", name, size).await
    }

    /// The fingerprint of the first bytes of a file, or nothing if it has fewer. `goes_on` is asked now and then.
    pub async fn print_of(
        &self,
        name: impl AsRef<Path>,
        file: &Arc<File>,
        bytes: u64,
        goes_on: impl Fn() -> Result<(), Error>,
    ) -> Result<Option<Print>> {
        self.pass(("read", name.as_ref()), file, None, bytes, goes_on)
            .await
    }

    /// The same, and writes them into another file. Waits until the disk has them there.
    pub async fn copy(
        &self,
        from: &Arc<File>,
        (name, into): (&str, &Arc<File>),
        bytes: u64,
        goes_on: impl Fn() -> Result<(), Error>,
    ) -> Result<Option<Print>> {
        let what = ("copy what was saved to", name.as_ref());
        let print = self.pass(what, from, Some(into), bytes, goes_on).await?;
        self.sync(name, into).await?;
        Ok(print)
    }

    async fn pass(
        &self,
        (what, name): (&'static str, &Path),
        from: &Arc<File>,
        into: Option<&Arc<File>>,
        bytes: u64,
        goes_on: impl Fn() -> Result<(), Error>,
    ) -> Result<Option<Print>> {
        let (mut print, mut piece, mut passed) = (Print::default(), vec![], 0);
        while passed < bytes {
            goes_on()?;
            let (from, into) = (Arc::clone(from), into.map(Arc::clone));
            let size = (bytes - passed).min(PIECE as u64);
            let pass = move |_: &Path| {
                piece.clear();
                (&*from).seek(SeekFrom::Start(passed))?;
                (&*from).take(size).read_to_end(&mut piece)?;
                print.add(&piece);
                if let Some(into) = into {
                    (&*into).seek(SeekFrom::Start(passed))?;
                    (&*into).write_all(&piece)?;
                }
                Ok((print, piece))
            };
            (print, piece) = self.act(what, name, pass).await?;
            if piece.is_empty() {
                return Ok(None);
            }
            passed += piece.len() as u64;
        }
        Ok(Some(print))
    }

    /// Writes these bytes at this place of a file, and nowhere else.
    pub async fn write(
        &self,
        name: &str,
        file: &Arc<File>,
        at: u64,
        bytes: &Arc<Vec<u8>>,
    ) -> Result<()> {
        let (file, bytes) = (Arc::clone(file), Arc::clone(bytes));
        let write = move |_: &Path| {
            (&*file).seek(SeekFrom::Start(at))?;
            (&*file).write_all(&bytes)
        };
        self.act("write", name, write).await
    }

    /// Waits until the bytes of a file are on the disk.
    pub async fn sync(&self, name: &str, file: &Arc<File>) -> Result<()> {
        let (file, is_tried) = (Arc::clone(file), self.ask.is_some());
        let sync = move |_: &Path| if is_tried { Ok(()) } else { file.sync_data() };
        self.act("wait until the disk has", name, sync).await
    }

    /// The same for the names of the files in the folder.
    pub async fn sync_names(&self) -> Result<()> {
        let is_tried = self.ask.is_some();
        let sync = move |path: &Path| {
            // Windows opens no folder like a file.
            if is_tried || cfg!(windows) {
                return Ok(());
            }
            match File::open(path).and_then(|folder| folder.sync_all()) {
                // Not every file system can do this, and not everybody who may write into a folder may read it. Nobody can do more then.
                Err(e) if CANNOT.contains(&e.kind()) => Ok(()),
                synced => synced,
            }
        };
        self.act("wait until the disk has the names in", "", sync)
            .await
    }

    /// Gives a file another name, in place of whatever had that one. False if there is no such file.
    pub async fn rename(&self, from: &str, to: &OsStr) -> Result<bool> {
        let from = self.path.join(from);
        let rename = move |to: &Path| Ok(if_there(fs::rename(from, to))?.is_some());
        self.act("give the file its name", to, rename).await
    }

    /// Nobody needs this one any more. Returns whether it is gone. If not, nothing is wrong with the others.
    pub async fn delete(&self, name: &str) -> bool {
        let delete = |path: &Path| if_there(fs::remove_file(path)).map(drop);
        let deleted = self.act("delete", name, delete).await;
        if let Err(error) = &deleted {
            debug!(?error, "a file is left that nobody needs");
        }
        deleted.is_ok()
    }
}

const CLOSED: [io::ErrorKind; 2] = [io::ErrorKind::NotFound, io::ErrorKind::PermissionDenied];
const CANNOT: [io::ErrorKind; 3] = [
    io::ErrorKind::InvalidInput,
    io::ErrorKind::PermissionDenied,
    io::ErrorKind::Unsupported,
];

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::StepId;

    fn names(name: &str, (run, step, part): (i64, &str, i32), owner: i64) -> Names {
        let step = step.into();
        let claim = Claim::new(StepId { run, step }, part, owner);
        Names::new(OsStr::new(name), &claim)
    }

    /// An owner deletes what the others of its part have left, and nothing else. The names are stored, so a later version has to make the
    /// same ones.
    #[test]
    fn r34_the_files_of_a_part_are_known_by_their_names() {
        let part = (17, "export", 1);
        let first = names("orders.csv", part, 7);
        assert_eq!(
            first.own,
            ".orders.csv.17-7480ff5fd9dfa8b7-1-0000000000000007"
        );
        assert_eq!(Names::of(&first.own), "orders.csv");
        let ours = names("orders.csv", part, i64::MAX);
        assert_ne!(ours.own, first.own);
        assert!(ours.is_ours(&first.own) && first.is_ours(&ours.own));
        for (name, of) in [
            ("orders.cs", part),
            ("orders.csv.gz", part),
            ("Orders.csv", part),
            ("orders.csv", (1, "export", 1)),
            ("orders.csv", (17, "export 2", 1)),
            ("orders.csv", (17, "export", 11)),
            ("orders.csv", (17, "export", 0)),
            ("orders.csv", (17, "days[1] > export", 1)),
        ] {
            let other = names(name, of, 7);
            assert!(!first.is_ours(&other.own), "{name} {of:?}");
            assert!(!other.is_ours(&first.own), "{name} {of:?}");
        }
        assert!(!first.is_ours("orders.csv"));
    }

    /// No name has more than 255 bytes in most places, and both the file and the step can have a long one.
    #[test]
    fn r34_a_long_name_leaves_room_for_the_rest() {
        let step = "주문 내보내기".repeat(20);
        let long = "주문".repeat(40);
        let part = (i64::MAX, &*step, i32::MAX);
        let own = names(&format!("{long}1.csv"), part, i64::MAX).own;
        assert!(own.len() <= 166, "{}", own.len());
        assert!(long.starts_with(Names::of(&own)), "{own}");
        let other = names(&format!("{long}2.csv"), part, i64::MAX);
        assert!(!other.is_ours(&own));
        assert_eq!(names("a.b", part, 1).own.split('.').count(), 4);
    }

    #[test]
    fn r34_the_fingerprint_of_a_file_does_not_depend_on_how_it_was_written() {
        let all: Vec<_> = (0..100_u8).collect();
        for end in [0, 1, 7, 8, 9, 16, 99, 100] {
            let mut whole = Fingerprint::default();
            whole.add(&all[..end]);
            for size in [1, 3, 7, 8, 9, 50] {
                let mut print = Print::default();
                all[..end].chunks(size).for_each(|some| print.add(some));
                assert_eq!(print.text(), whole.text(), "{end} in pieces of {size}");
                print.add(&[]);
                assert_eq!(print.text(), whole.text(), "{end} and nothing more");
            }
        }
    }

    #[test]
    fn r34_the_header_comes_once_and_something_between_any_two_items() {
        let file = OutFile::new("a").header("[").between(", ");
        let file = file.footer(|counts| format!("] {}", counts.written));
        let counts = |written| Counts {
            written,
            ..Counts::default()
        };
        let text = |items: &[&str], is_first, written, end| {
            String::from_utf8(file.bytes(items, is_first, written, end)).unwrap()
        };
        assert_eq!(text(&["1", "2"], true, 0, None), "[1, 2");
        assert_eq!(text(&["3"], false, 2, None), ", 3");
        assert_eq!(text(&[], false, 3, None), "");
        assert_eq!(text(&["4"], false, 3, Some(counts(4))), ", 4] 4");
        // The first items can have been set aside.
        assert_eq!(text(&["1"], false, 0, None), "1");
        assert_eq!(text(&[], true, 0, Some(counts(0))), "[] 0");
        let bare = OutFile::new("a");
        assert_eq!(bare.bytes(&["1", "2"], true, 0, Some(counts(2))), b"12");
    }

    /// The program can go to another folder before the step begins, and every error names the whole path.
    #[test]
    fn r34_a_relative_path_begins_where_the_program_is_now() {
        let here = std::env::current_dir().unwrap();
        for (path, folder, name) in [
            ("out/a.csv", here.join("out"), Some("a.csv")),
            ("a.csv", here.clone(), Some("a.csv")),
            ("./out/./a b.csv", here.join("out"), Some("a b.csv")),
            ("/out/a.csv", "/out".into(), Some("a.csv")),
            ("out/", here, Some("out")),
            ("", "".into(), None),
            ("/", "".into(), None),
            ("out/..", "".into(), None),
        ] {
            let place = OutFile::new(path).place();
            let place = place.map(|(folder, name)| (folder.path, name));
            let expected = name.map(|name| (folder, name.into()));
            assert_eq!(place, expected, "{path}");
        }
    }

    /// The work on a part can be cut off while the disk is still busy. What comes after that, such as deleting the file that was made there,
    /// waits for its end.
    #[tokio::test]
    async fn r34_what_was_left_behind_is_done_before_the_rest() {
        let name = format!("batchwright-out-{}", std::process::id());
        let path = std::env::temp_dir().join(&name);
        let (folder, _) = OutFile::new(&path).place().unwrap();
        let slow = folder.act("create", &name, |path| {
            std::thread::sleep(Duration::from_millis(100));
            File::create(path).map(drop)
        });
        let cut_off = timeout(Duration::from_millis(20), slow).await;
        assert!(cut_off.is_err());
        assert!(folder.delete(&name).await);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!path.exists());
    }
}
