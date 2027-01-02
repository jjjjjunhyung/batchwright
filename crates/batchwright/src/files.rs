//! What all files have in common that items are read from: how one is opened, what it says about itself, and how a reader notices that it
//! is another one by now (R26, R28).
//!
//! Each format is a module of its own in here. Its source has a [`SourceFile`] beside its settings, and asks that for the
//! description. Its reader reads from the [`OpenFile`] that it gets from there, and asks [`Opened`] before anybody hears of what it has
//! found.

#[cfg(feature = "csv")]
pub(crate) mod csv;
mod exact;
#[cfg(feature = "csv")]
pub(crate) mod fixed_width;
mod json;
pub(crate) mod json_array;
pub(crate) mod json_lines;
pub(crate) mod lines;
pub(crate) mod many;
pub(crate) mod out;
pub(crate) mod packed;
pub(crate) mod pieces;

use crate::error::{BoxError, Error, ErrorKind, Result, Said, bad, has, raw};
use crate::shared::lock;
use crate::source::Fingerprint;
use packed::{PackedFile, Unpacked};
use pieces::Piece;
use serde_json::{Value, json};
use std::fmt;
use std::fs::File;
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, SystemTime};

/// Makes a text of the bytes of a file that is not UTF-8.
type Decode = fn(&[u8]) -> Result<String>;

/// Makes the text of a packed file, while it is read.
type Unpack = Arc<dyn Fn(PackedFile) -> Result<Box<dyn Read + Send>> + Send + Sync>;

/// A file that a source reads from, with the settings that every format has. Whatever one of its clones finds out about it, the others
/// know as well.
#[derive(Clone)]
struct SourceFile {
    path: PathBuf,
    /// The name under which it says what it is.
    format: &'static str,
    decode: Option<Decode>,
    unpack: Option<Unpack>,
    /// Whether it is known by its size and its time, and not by its content.
    by_time: bool,
    /// The piece of it that is read, if that is not all of it.
    piece: Option<Arc<Piece>>,
    known: Arc<Mutex<Known>>,
    /// Whoever has it may read the file to find out what it is.
    turn: Arc<tokio::sync::Mutex<()>>,
}

/// What this process has found out about the file.
#[derive(Default)]
struct Known {
    /// Its description, and how many bytes were read for it.
    read: Option<(u64, Value)>,
    /// Its size and its time then, unless it can still change without getting another time.
    stamp: Option<Stamp>,
    /// How many bytes a reader has got, if they were fewer or more than that.
    other: Option<u64>,
    /// The text of a packed file, as far as it is kept, and as long as somebody reads it.
    unpacked: Weak<Mutex<Unpacked>>,
    /// Whether somebody was told which columns and fields do not go together.
    #[cfg(feature = "csv")]
    has_told: bool,
}

type Stamp = (u64, SystemTime);

const NO_FILE: &str = "it is no file, or one that can be read only once, such as standard input or a pipe. A step that \
                       goes on has to read once more from the middle, so write the input to a file first";

/// A row that is longer than this most likely has an end that is missing, such as a quote that is never closed. It must not fill
/// the memory.
const LONGEST: u64 = 64 << 20;

/// What a file can begin with to say that it is UTF-8, its byte order mark. It is no part of the first line.
const MARK: &[u8] = b"\xef\xbb\xbf";

/// How much is read at once for the fingerprint.
const PIECE: usize = 1 << 20;

/// How much is read at once for the records.
const SOME: usize = 1 << 16;

/// No more than 4,000 letters are stored of a record that cannot be read, and none has more than four bytes.
const SHOWN: usize = 16_000;

/// Some file systems keep the time of a file in steps of two seconds.
const FRESH: Duration = Duration::from_secs(3);

/// The functions that a source has in every format. `$file` is an example of a packed file.
macro_rules! every_format {
    ($name:ident$(<$of:ident>)?, $function:literal, $file:literal) => {
        impl$(<$of>)? $name$(<$of>)? {
            /// Knows the file by its size and its time, so that a start does not read all of a very large one first. A copy is
            /// another file then, and one that was changed without getting another size or time counts as the same.
            ///
            /// ```
            #[doc = concat!("# use batchwright::", $function, ";")]
            /// # #[derive(serde::Deserialize)] struct Order { id: i64 }
            #[doc = concat!("let file = ", $file, ".by_time();")]
            /// ```
            #[doc(alias = "mtime")]
            pub fn by_time(mut self) -> Self {
                self.settings.file.by_time = true;
                self
            }

            /// Reads a packed file. The function gets the opened file, and returns something that reads the unpacked text. What unpacks
            /// it is a crate of your choice, such as `flate2` or `zstd`:
            ///
            /// ```no_run
            #[doc = concat!("use batchwright::", $function, ";")]
            /// use flate2::read::MultiGzDecoder;
            ///
            /// # #[derive(serde::Deserialize)] struct Order { id: i64 }
            #[doc = concat!("let file = ", $file, ".unpack(|file| Ok(MultiGzDecoder::new(file)));")]
            /// ```
            ///
            /// - It has to read all of the file. The `GzDecoder` of `flate2` stops after the first member of a file that has
            ///   several, such as one of `bgzip`, or of two that were put together with `cat`. The step ends with an error then, and
            ///   the rest is not lost without a word.
            /// - The file is known by what is packed in there, and not by its text. The positions of its records are places in the text.
            /// - Nobody can jump to a place in there. So a start that goes on unpacks everything before its place once more, without
            ///   looking at it, which takes about a second for 500 MB of text. Within one start the text since the last
            ///   save is kept in memory, up to 64 MiB, so that another try after a [`passing`](crate::passing) error does not begin
            ///   at the top.
            /// - It cannot be read in pieces.
            #[doc(alias("decompress", "gzip", "zstd"))]
            pub fn unpack<R>(
                mut self,
                unpack: impl Fn($crate::PackedFile) -> $crate::Result<R> + Send + Sync + 'static,
            ) -> Self
            where
                R: std::io::Read + Send + 'static,
            {
                let unpack = move |file| Ok(Box::new(unpack(file)?) as Box<dyn std::io::Read + Send>);
                self.settings.file.unpack = Some(std::sync::Arc::new(unpack));
                self
            }
        }
    };
}
use every_format;

impl fmt::Debug for SourceFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SourceFile")
            .field("path", &self.path)
            .field("decode", &self.decode)
            .field("unpack", &self.unpack.is_some())
            .field("by_time", &self.by_time)
            .field("piece", &self.piece)
            .finish_non_exhaustive()
    }
}

impl SourceFile {
    fn new(path: &Path, format: &'static str) -> Self {
        SourceFile {
            path: path.into(),
            format,
            decode: None,
            unpack: None,
            by_time: false,
            piece: None,
            known: Arc::default(),
            turn: Arc::default(),
        }
    }

    /// One that names the file.
    fn error(&self, what: &str, error: impl Into<BoxError>) -> Error {
        // If a reader has seen that the file is another one, this is most likely the reason.
        let kind = match lock(&self.known).other {
            Some(_) => ErrorKind::Changed,
            None => ErrorKind::Function,
        };
        Error::new(kind, format!("cannot {what} {}", self.path.display())).because(error)
    }

    /// Opens the file. Whatever can be read only once is refused, and so nothing is opened that would wait for
    /// somebody to write.
    fn file(&self) -> Result<File> {
        let path = &self.path;
        let about = std::fs::metadata(path).map_err(|e| self.error("open", e))?;
        if !about.is_file() {
            return Err(self.error("read", NO_FILE).into());
        }
        let open = || File::open(path).map_err(|e| self.error("open", e));
        let (file, mut other) = (open()?, open()?);
        // On macOS `/dev/stdin` can look like a file, but whoever opens it goes on where the last one stopped.
        let moved = other.seek(SeekFrom::Start(1));
        let place = moved.and_then(|_| (&file).stream_position());
        match place.map_err(|e| self.error("read", e))? {
            0 => Ok(file),
            _ => Err(self.error("read", NO_FILE).into()),
        }
    }

    /// The same for a reader, which begins at the top of the text. Once the file was described, it has to end where it did then.
    fn open(&self) -> Result<OpenFile> {
        let file = self.file()?;
        let whole = lock(&self.known).read.as_ref().map(|(bytes, _)| *bytes);
        let file = DiskFile {
            file,
            place: 0,
            whole,
            known: Arc::clone(&self.known),
        };
        let Some(unpack) = &self.unpack else {
            return Ok(OpenFile::Plain(file));
        };
        let text = Unpacked::new(file, unpack).map_err(|e| self.error("unpack", e))?;
        Ok(OpenFile::Packed {
            text: Arc::new(Mutex::new(text)),
            place: 0,
            source: self.clone(),
        })
    }

    /// Gets ready for a reader that goes to this place next. In a packed file everything before it has to be unpacked for that, unless
    /// another reader of this source has done so: after an error that passes there are two of them (R19).
    async fn reach(&self, file: &mut OpenFile, place: u64) -> Result<()> {
        let OpenFile::Packed { text, .. } = file else {
            return Ok(());
        };
        let kept = lock(&self.known).unpacked.upgrade();
        match kept.filter(|kept| !lock(kept).has_failed()) {
            Some(kept) if lock(&kept).can_go_to(place) => *text = kept,
            // That reader is further on than anybody has to go back, unless the records are very long.
            Some(_) => {}
            None => lock(&self.known).unpacked = Arc::downgrade(text),
        }
        while !lock(text)
            .comes_to(place)
            .map_err(|e| self.error("go on in", e))?
        {
            // This takes a while, and the leases have to be renewed.
            tokio::task::yield_now().await;
        }
        Ok(())
    }

    /// The size of the file and a fingerprint of all of it, or its time. This goes under the name of the format, because the positions of
    /// another one would mean something else.
    async fn describe(&self) -> Result<Value> {
        let (format, failed) = (self.format, |e| self.error("read", e));
        // A reader has seen that it is another one. Its size and its time may not tell.
        if let Some(bytes) = lock(&self.known).other {
            return Ok(json!({ format: { "bytes read": bytes } }));
        }
        let mut file = self.file()?;
        let about = file.metadata().map_err(failed)?;
        if self.by_time {
            let time = about.modified().map_err(failed)?;
            let (sign, since) = match time.duration_since(SystemTime::UNIX_EPOCH) {
                Ok(since) => ("", since),
                Err(before) => ("-", before.duration()),
            };
            let time = format!("{sign}{}.{:09}", since.as_secs(), since.subsec_nanos());
            let what = json!({ format: { "bytes": about.len(), "time": time } });
            lock(&self.known).read = Some((about.len(), what.clone()));
            return Ok(what);
        }
        // The parts that read its pieces can all ask at the same moment, and one of them reads it for the others.
        let _turn = self.turn.lock().await;
        let stamp = about.modified().ok().map(|time| (about.len(), time));
        if let Known {
            read: Some((_, what)),
            stamp: Some(then),
            ..
        } = &*lock(&self.known)
        {
            if stamp == Some(*then) {
                return Ok(what.clone());
            }
        }
        // One that was written just now can be written again without getting another time.
        let stamp = stamp.filter(|(_, time)| time.elapsed().is_ok_and(|age| age > FRESH));
        let (mut size, mut fingerprint) = (0, Fingerprint::default());
        let mut piece = Vec::with_capacity(PIECE);
        loop {
            piece.clear();
            let mut read = Read::by_ref(&mut file).take(PIECE as u64);
            read.read_to_end(&mut piece).map_err(failed)?;
            if piece.is_empty() {
                break;
            }
            size += piece.len() as u64;
            fingerprint.add(&piece);
            // A large file takes a while, and the leases have to be renewed.
            tokio::task::yield_now().await;
        }
        let fingerprint = fingerprint.text();
        let what = json!({ format: { "bytes": size, "fingerprint": fingerprint } });
        let mut known = lock(&self.known);
        (known.read, known.stamp) = (Some((size, what.clone())), stamp);
        Ok(what)
    }

    /// How the file is read, for [`Source::settings`](crate::Source::settings). `of_format` is an object with what only this format has.
    fn settings(&self, mut of_format: Value) -> Value {
        of_format["decode"] = self.decode.is_some().into();
        of_format["unpack"] = self.unpack.is_some().into();
        of_format
    }

    /// Whether nobody was told yet which columns and fields do not go together.
    #[cfg(feature = "csv")]
    fn has_to_tell(&self) -> bool {
        !std::mem::replace(&mut lock(&self.known).has_told, true)
    }

    /// Its size and its time at this moment.
    fn stamp(&self) -> Option<Stamp> {
        let about = std::fs::metadata(&self.path).ok()?;
        Some((about.len(), about.modified().ok()?))
    }

    /// Leaves out so many lines and a byte order mark, and goes on behind them. Returns how many bytes they have.
    fn skip_lines(&self, file: &mut OpenFile, lines: u64) -> Result<u64> {
        let failed = |e| self.error("read", e);
        if lines == 0 {
            let (mut mark, mut first) = (0, vec![]);
            let most = MARK.len() as u64;
            file.beside(0)
                .take(most)
                .read_to_end(&mut first)
                .map_err(failed)?;
            if first == MARK {
                mark = most;
            }
            return Ok(file.seek(SeekFrom::Start(mark)).map_err(failed)?);
        }
        let (mut bytes, mut rest, mut part) = (0, BufReader::new(&mut *file), vec![]);
        let mut gap = Gap::new(None, 1, 0);
        for line in 0..lines {
            let before = bytes;
            gap.at = At::Comment(false);
            // It can be longer than the memory.
            while matches!(gap.at, At::Comment(_)) {
                part.clear();
                let mut some = Read::by_ref(&mut rest).take(PIECE as u64);
                bytes += some.read_until(b'\n', &mut part).map_err(failed)? as u64;
                gap.pass(&part).map_err(failed)?;
                if part.is_empty() {
                    break;
                }
            }
            if bytes == before {
                let what = format!("it has {line} lines, and {lines} are to be skipped");
                return Err(self.error("read", what).into());
            }
            if let At::Comment(true) = gap.at {
                return Err(self.error("read", can_hide_rows(gap.line)).into());
            }
        }
        file.seek(SeekFrom::Start(bytes)).map_err(failed)?;
        Ok(bytes)
    }

    /// What the function for `decode` makes of these bytes. `place` says where they are. `None` if there is no such function, and the
    /// bytes are the text.
    fn decoded(&self, bytes: &[u8], place: impl FnOnce() -> String) -> Result<Option<String>> {
        let Some(decode) = self.decode else {
            return Ok(None);
        };
        let text = decode(bytes).map_err(|error| Placed {
            place: place(),
            // It gets nothing but these bytes. So they are to blame, unless it says something else.
            error: if has::<Said>(&*error) {
                error
            } else {
                bad(error)
            },
        })?;
        Ok(Some(text))
    }

    /// The same for a whole record, which has to be UTF-8 without that function.
    fn text(&self, bytes: &[u8], place: impl Fn() -> String) -> Result<String> {
        if let Some(text) = self.decoded(bytes, &place)? {
            return Ok(text);
        }
        match std::str::from_utf8(bytes) {
            Ok(text) => Ok(text.into()),
            Err(e) => Err(Placed::new(place(), e).into()),
        }
    }

    /// How many bytes of a record are enough to show it.
    fn shown(&self) -> usize {
        match self.decode {
            // It may not like one half of a letter.
            Some(_) => LONGEST as usize,
            None => SHOWN,
        }
    }

    /// An error about a record, together with its text as it is in the file.
    fn bad_record(&self, bytes: &[u8], error: BoxError) -> BoxError {
        let bytes = &bytes[..bytes.len().min(self.shown())];
        let text = self.decode.and_then(|decode| decode(bytes).ok());
        let text = text.unwrap_or_else(|| String::from_utf8_lossy(bytes).into_owned());
        raw(text, error)
    }
}

/// A file that a reader has opened, and what it was then. It must not become another one while it is read (R28).
#[derive(Debug)]
struct Opened {
    file: SourceFile,
    /// Nothing if nobody has asked for it.
    what: Option<Value>,
    stamp: Option<Stamp>,
    /// How much was read when somebody has looked at the stamp last.
    seen: u64,
    has_failed: bool,
}

impl Opened {
    fn new(file: &SourceFile) -> Self {
        let what = lock(&file.known)
            .read
            .as_ref()
            .map(|(_, what)| what.clone());
        Opened {
            stamp: file.stamp(),
            file: file.clone(),
            what,
            seen: 0,
            has_failed: false,
        }
    }

    /// After an error nobody knows to where the reader has come. So it never says that there is no more, and gives nothing else. Whoever
    /// wants to go on opens the source once more.
    fn goes_on(&self) -> Result<()> {
        match self.has_failed {
            true => Err(self
                .file
                .error("read", "it could not be read before")
                .into()),
            false => Ok(()),
        }
    }

    /// Whether the file can be another one now that the reader has found this. `seen` comes from [`OpenFile::seen`]. An error that is not
    /// about a record can come of it: the file ends somewhere else, or a bracket is missing where two files meet.
    fn can_differ<T>(&mut self, next: &Result<Option<T>>, seen: u64) -> bool {
        self.has_failed = next.is_err();
        match next {
            Err(_) => true,
            Ok(Some(_)) if seen != self.seen => {
                self.seen = seen;
                let before = std::mem::replace(&mut self.stamp, self.file.stamp());
                before != self.stamp
            }
            // At the end the engine asks by itself.
            Ok(_) => false,
        }
    }

    /// Whether it is another one. Its reader says that there is no more then, whatever it has found. The engine asks what the file is, and
    /// hears it from [`describe`](SourceFile::describe). It does not save what it has read since the last chunk, as it would after an
    /// error.
    async fn differs(&self) -> bool {
        let Some(first) = &self.what else {
            return false;
        };
        let now = self.file.describe().await;
        now.is_ok_and(|now| now != *first)
    }
}

/// An error, and where in the file it was.
#[derive(Debug)]
struct Placed {
    place: String,
    error: BoxError,
}

impl Placed {
    fn new(place: String, error: impl Into<BoxError>) -> Self {
        let error = error.into();
        Placed { place, error }
    }
}

impl fmt::Display for Placed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.place, self.error)
    }
}

impl std::error::Error for Placed {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&*self.error)
    }
}

/// A file as it is on the disk. Reading fails if it ends somewhere else than it did when it was described.
struct DiskFile {
    file: File,
    /// How many bytes come before what is read next. It can be one more than the file has: behind the last row reading goes on after the
    /// line end that this did not have.
    place: u64,
    /// How many bytes it had when it was described.
    whole: Option<u64>,
    /// Where it says so if it has fewer or more.
    known: Arc<Mutex<Known>>,
}

impl Read for DiskFile {
    fn read(&mut self, into: &mut [u8]) -> std::io::Result<usize> {
        // Nothing would come then either, and that is not the end.
        if into.is_empty() {
            return Ok(0);
        }
        let size = loop {
            match self.file.read(into) {
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                read => break read?,
            }
        };
        // A row at an end that is somewhere else can be half of one.
        let now = self.place + size as u64;
        let is_other = |whole: u64| match size {
            0 => now < whole,
            _ => now > whole,
        };
        if self.whole.is_some_and(is_other) {
            lock(&self.known).other = Some(now);
            let what = "it does not end where it did when it was read before";
            return Err(std::io::Error::other(what));
        }
        self.place = now;
        Ok(size)
    }
}

impl Seek for DiskFile {
    fn seek(&mut self, to: SeekFrom) -> std::io::Result<u64> {
        self.place = self.file.seek(to)?;
        Ok(self.place)
    }
}

/// The text of a file as a reader gets it.
enum OpenFile {
    Plain(DiskFile),
    Packed {
        /// Other readers of the same source can have the same one.
        text: Arc<Mutex<Unpacked>>,
        place: u64,
        source: SourceFile,
    },
}

impl OpenFile {
    /// Some of the text at another place. Whoever reads the file goes on where it was.
    fn beside(&mut self, place: u64) -> Beside<'_> {
        Beside { file: self, place }
    }

    /// What is left of a line at this place, with its `\n`, or a piece of it if that is long.
    #[cfg(feature = "csv")]
    fn line_at(&mut self, place: u64) -> std::io::Result<Vec<u8>> {
        let mut line = vec![];
        let mut rest = BufReader::new(self.beside(place)).take(PIECE as u64);
        rest.read_until(b'\n', &mut line)?;
        Ok(line)
    }

    /// Another number whenever some more of the file was read from the disk. Of a plain file it has to be a little more, because asking for
    /// the time takes time as well. If a packed file changes, even the next few bytes can make a text that nobody has written.
    fn seen(&self) -> u64 {
        match self {
            OpenFile::Plain(file) => file.place / SOME as u64,
            OpenFile::Packed { text, .. } => lock(text).seen(),
        }
    }

    /// Everything before this place is saved, and nobody comes back to it.
    fn saved(&self, place: u64) {
        if let OpenFile::Packed { text, .. } = self {
            lock(text).forget(place);
        }
    }
}

impl Read for OpenFile {
    fn read(&mut self, into: &mut [u8]) -> std::io::Result<usize> {
        let (text, place, source) = match self {
            OpenFile::Plain(file) => return file.read(into),
            OpenFile::Packed {
                text,
                place,
                source,
            } => (text, place, source),
        };
        loop {
            let read = lock(text).read_at(*place, into)?;
            if let Some(size) = read {
                *place += size as u64;
                return Ok(size);
            }
            // Another reader of the source is so far ahead that the text was let go of.
            let again = source.open().map_err(std::io::Error::other)?;
            if let OpenFile::Packed { text: own, .. } = again {
                *text = own;
            }
        }
    }
}

impl Seek for OpenFile {
    fn seek(&mut self, to: SeekFrom) -> std::io::Result<u64> {
        match (self, to) {
            (OpenFile::Plain(file), to) => file.seek(to),
            (OpenFile::Packed { place, .. }, SeekFrom::Start(to)) => {
                *place = to;
                Ok(to)
            }
            _ => Err(std::io::ErrorKind::Unsupported.into()),
        }
    }
}

/// Reads at another place than the one to which a reader has come.
struct Beside<'a> {
    file: &'a mut OpenFile,
    place: u64,
}

impl Read for Beside<'_> {
    fn read(&mut self, into: &mut [u8]) -> std::io::Result<usize> {
        let size = match &mut *self.file {
            OpenFile::Plain(file) => {
                file.file.seek(SeekFrom::Start(self.place))?;
                let read = file.file.read(into);
                file.file.seek(SeekFrom::Start(file.place))?;
                read?
            }
            // If it is not there any more, nobody can have it.
            OpenFile::Packed { text, .. } => lock(text).read_at(self.place, into)?.unwrap_or(0),
        };
        self.place += size as u64;
        Ok(size)
    }
}

/// What was read from a file and is not used yet, for a format that looks for the ends of its records itself.
struct Buffer {
    file: OpenFile,
    bytes: Vec<u8>,
    /// Which of these were read, and are not used yet.
    rest: Range<usize>,
    /// Where the first one of them is in the file.
    place: u64,
    /// Whether nothing comes after them.
    is_over: bool,
}

impl Buffer {
    /// Begins at this place.
    async fn new(source: &SourceFile, mut file: OpenFile, place: u64) -> Result<Self> {
        source.reach(&mut file, place).await?;
        let there = file.seek(SeekFrom::Start(place));
        there.map_err(|e| source.error("go on in", e))?;
        Ok(Buffer {
            file,
            bytes: vec![0; SOME],
            rest: 0..0,
            place,
            is_over: false,
        })
    }

    fn rest(&self) -> &[u8] {
        &self.bytes[self.rest.clone()]
    }

    /// Reads on.
    fn fill(&mut self) -> std::io::Result<()> {
        self.bytes.copy_within(self.rest.clone(), 0);
        self.rest = 0..self.rest.len();
        if self.rest.end == self.bytes.len() {
            let mut larger = vec![0; 2 * self.bytes.len()];
            larger[..self.rest.end].copy_from_slice(&self.bytes);
            self.bytes = larger;
        }
        let size = self.file.read(&mut self.bytes[self.rest.end..])?;
        self.rest.end += size;
        self.is_over = size == 0;
        Ok(())
    }

    /// So many more bytes are used.
    fn pass(&mut self, bytes: usize) {
        self.rest.start += bytes;
        self.place += bytes as u64;
    }
}

/// A line that is left out goes on to its `\n`. On this one there is a `\r` before that, and a row can come after it.
fn can_hide_rows(line: u64) -> std::io::Error {
    std::io::Error::other(format!(
        "its lines end with `\\r` alone, or at least line {line} does, and `skip_lines` and `comment` go by `\\n`. \
         Rows could be left out with that line, so give the file such line ends first"
    ))
}

/// What comes before a row: empty lines and comments. The `csv` crate leaves them out without a word. This goes the same way,
/// to know the line on which the row begins, and to find a comment that can have rows in it.
struct Gap {
    /// What a comment begins with.
    comment: Option<u8>,
    /// The line to which this has come.
    line: u64,
    at: At,
    /// The byte to which it has come. Once the row was found, it is the first one of that.
    place: u64,
}

/// Where a [`Gap`] is on its line.
enum At {
    Begin,
    /// Inside of a line that is left out, and whether a `\r` was there.
    Comment(bool),
    /// The row begins on this line.
    Row,
}

impl Gap {
    fn new(comment: Option<u8>, line: u64, place: u64) -> Self {
        Gap {
            comment,
            line,
            at: At::Begin,
            place,
        }
    }

    /// Goes on in the next bytes, up to the row.
    fn pass(&mut self, mut bytes: &[u8]) -> std::io::Result<()> {
        let all = bytes.len();
        while let [first, rest @ ..] = bytes {
            match (&self.at, first) {
                (At::Row, _) => break,
                (_, b'\n') => (self.line, self.at, bytes) = (self.line + 1, At::Begin, rest),
                (At::Begin, b'\r') => bytes = rest,
                (At::Begin, _) if Some(*first) == self.comment => self.at = At::Comment(false),
                (At::Begin, _) => self.at = At::Row,
                (At::Comment(false), b'\r') => (self.at, bytes) = (At::Comment(true), rest),
                // `\r\r\n` can be one line end or two. That matters only for whoever counts them.
                (At::Comment(true), b'\r') if self.comment.is_some() => bytes = rest,
                (At::Comment(true), _) => return Err(can_hide_rows(self.line)),
                (At::Comment(false), _) => {
                    let line = &bytes[..before(bytes, b'\n')?];
                    bytes = &bytes[before(line, b'\r')?..];
                }
            }
        }
        self.place += (all - bytes.len()) as u64;
        Ok(())
    }
}

/// How many bytes come before the first one like this, or how many there are. A comment can be long, and nothing else in the
/// standard library finds the end of it as fast.
fn before(bytes: &[u8], byte: u8) -> std::io::Result<usize> {
    let size = { bytes }.skip_until(byte)?;
    Ok(size - usize::from(bytes[..size].ends_with(&[byte])))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering::Relaxed};

    /// Deletes its file at the end of the test.
    pub(super) struct Temporary(PathBuf);

    impl Drop for Temporary {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    impl AsRef<Path> for Temporary {
        fn as_ref(&self) -> &Path {
            &self.0
        }
    }

    /// Writes a file that no other test has.
    pub(super) fn file(name: &str, text: impl AsRef<[u8]>) -> Temporary {
        static FILES: AtomicU32 = AtomicU32::new(0);
        let (process, number) = (std::process::id(), FILES.fetch_add(1, Relaxed));
        let name = format!("batchwright-{process}-{number}-{name}");
        let path = std::env::temp_dir().join(name);
        std::fs::write(&path, text).unwrap();
        Temporary(path)
    }

    /// A reader can look at another place, ask for no bytes, and begin one byte behind the end. Nothing of this says that the file is
    /// another one. But it is one if it has more bytes than it had, or fewer, and then it says so from there on.
    #[tokio::test]
    async fn r28_a_file_has_to_end_where_it_did_when_it_was_described() {
        for (now, is_other) in [("one\ntwo", false), ("one\ntwo\n3", true), ("one\n", true)] {
            let path = file("end", "one\ntwo");
            let source = SourceFile::new(path.as_ref(), "words");
            let first = source.describe().await.unwrap();
            let (mut open, mut opened) = (source.open().unwrap(), Opened::new(&source));
            assert_eq!(open.read(&mut [0; 4]).unwrap(), 4);
            let mut beside = [0; 3];
            open.beside(0).read_exact(&mut beside).unwrap();
            assert_eq!(&beside, b"one");
            assert_eq!(open.read(&mut []).unwrap(), 0);
            std::fs::write(&path, now).unwrap();
            let mut rest = String::new();
            let read = open.read_to_string(&mut rest);
            assert_eq!(read.is_err(), is_other, "{now:?}");
            let read = read.map(Some).map_err(Into::into);
            assert_eq!(opened.can_differ(&read, 0), is_other, "{now:?}");
            assert_eq!(opened.differs().await, is_other, "{now:?}");
            let known = source.clone().describe().await.unwrap();
            assert_eq!(known != first, is_other, "{known}");
            if !is_other {
                assert_eq!(rest, "two");
                open.seek(SeekFrom::Start(8)).unwrap();
                assert_eq!(open.read(&mut [0; 4]).unwrap(), 0);
            }
        }
    }

    #[test]
    fn r26_reading_goes_on_behind_the_lines_that_are_skipped() {
        let long = "x".repeat(PIECE + 1);
        let path = file("skip", format!("one\r\n{long}\nthree\nfour"));
        let source = SourceFile::new(path.as_ref(), "file");
        for (lines, line) in [(0, "one"), (1, &*long), (2, "three"), (3, "four")] {
            let mut open = source.open().unwrap();
            let bytes = source.skip_lines(&mut open, lines).unwrap();
            let mut rest = String::new();
            open.read_to_string(&mut rest).unwrap();
            assert!(
                rest.starts_with(line),
                "after {lines} lines and {bytes} bytes"
            );
            assert_eq!(
                std::fs::read_to_string(&path).unwrap()[bytes as usize..],
                rest
            );
        }
        let mut open = source.open().unwrap();
        let error = source.skip_lines(&mut open, 5).unwrap_err();
        let error = format!("{error:?}");
        assert!(
            error.contains("it has 4 lines, and 5 are to be skipped"),
            "{error}"
        );
    }

    /// The engine does not try this with every record of a file. The one of `csv` has a test of its own.
    #[test]
    fn every_position_comes_back_from_json() {
        for n in [0, 1, u64::from(u32::MAX), (1 << 53) + 1, u64::MAX] {
            let line = json!({ "line": n, "next": { "byte": n, "line": n } });
            let element = json!({ "element": n, "next": n });
            let of_many = json!({ "file": n, "at": element });
            let line: lines::LinePosition = serde_json::from_value(line).unwrap();
            let element: json_array::JsonArrayPosition = serde_json::from_value(element).unwrap();
            crate::json::kept(&line).unwrap();
            crate::json::kept(&element).unwrap();
            type OfMany = many::FilesPosition<json_array::JsonArrayPosition>;
            crate::json::kept(&serde_json::from_value::<OfMany>(of_many).unwrap()).unwrap();
        }
    }

    /// Its error says where the bytes are, and is marked as the function has marked its own.
    #[test]
    fn r21_whatever_cannot_be_decoded_is_to_blame_unless_the_function_says_something_else() {
        let mut source = SourceFile::new(Path::new("orders.txt"), "file");
        let place = || "line 7".to_string();
        assert!(source.decoded(b"one", place).unwrap().is_none());
        source.decode = Some(|bytes| match bytes {
            b"one" => Ok("eins".into()),
            b"two" => Err("no such word".into()),
            _ => Err(crate::fatal("the dictionary is missing")),
        });
        let text = source.decoded(b"one", place).unwrap();
        assert_eq!(text.as_deref(), Some("eins"));
        let cause = |bytes: &[u8]| {
            let error = source.decoded(bytes, place).unwrap_err();
            let cause = crate::error::find::<Said>(&*error).map(|said| said.cause);
            (cause, error.to_string())
        };
        use crate::store::Cause;
        let expected = (Some(Cause::Data), "line 7: no such word".into());
        assert_eq!(cause(b"two"), expected);
        let expected = (
            Some(Cause::Other),
            "line 7: the dictionary is missing".into(),
        );
        assert_eq!(cause(b"three"), expected);
    }
}
