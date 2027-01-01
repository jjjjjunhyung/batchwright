//! What all files have in common that items are read from: how one is opened, what it says about itself, and how a reader notices that it
//! is another one by now (R26, R28).
//!
//! Each format is a module of its own in here. Its source has a [`SourceFile`] beside its settings, and asks that for the
//! description. Its reader reads from the [`OpenFile`] that it gets from there. Once it has come to an end or an error, it first asks
//! [`SourceFile::has_other_end`], and returns `None` if that is so.

pub(crate) mod csv;

use crate::error::{BoxError, Error, ErrorKind, Result, Said, bad, has};
use crate::shared::lock;
use serde_json::{Value, json};
use std::fmt;
use std::fs::File;
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

/// Makes a text of the bytes of a file that is not UTF-8.
type Decode = fn(&[u8]) -> Result<String>;

/// A file that a source reads from, with the settings that every format has. Whatever one of its clones finds out about it, the others
/// know as well.
#[derive(Clone)]
struct SourceFile {
    path: PathBuf,
    decode: Option<Decode>,
    /// Whether it is known by its size and its time, and not by its content.
    by_time: bool,
    known: Arc<Mutex<Known>>,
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
}

type Stamp = (u64, SystemTime);

const NO_FILE: &str = "it is no file, or one that can be read only once, such as standard input or a pipe. A step that \
                       goes on has to read once more from the middle, so write the input to a file first";

/// A row that is longer than this most likely has an end that is missing, such as a quote that is never closed. It must not fill
/// the memory.
const LONGEST: u64 = 64 << 20;

/// How much is read at once for the fingerprint.
const PIECE: usize = 1 << 20;

/// Some file systems keep the time of a file in steps of two seconds.
const FRESH: Duration = Duration::from_secs(3);

impl fmt::Debug for SourceFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SourceFile")
            .field("path", &self.path)
            .field("decode", &self.decode)
            .field("by_time", &self.by_time)
            .finish_non_exhaustive()
    }
}

impl SourceFile {
    fn new(path: &Path) -> Self {
        SourceFile {
            path: path.into(),
            decode: None,
            by_time: false,
            known: Arc::default(),
        }
    }

    /// One that names the file.
    fn error(&self, what: &str, error: impl Into<BoxError>) -> Error {
        Error::new(
            ErrorKind::Function,
            format!("cannot {what} {}", self.path.display()),
        )
        .because(error)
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

    /// The same for a reader. Once it was described, the file has to end where it did then.
    fn open(&self) -> Result<OpenFile> {
        let file = self.file()?;
        let whole = lock(&self.known).read.as_ref().map(|(bytes, _)| *bytes);
        Ok(OpenFile {
            file,
            place: 0,
            whole,
            other: None,
        })
    }

    /// The size of the file and a fingerprint of all of it, or its time. This goes under the name of the format, because the positions of
    /// another one would mean something else.
    async fn describe(&self, format: &str) -> Result<Value> {
        let failed = |e| self.error("read", e);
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
        let fingerprint = format!("{:016x}", fingerprint.0);
        let what = json!({ format: { "bytes": size, "fingerprint": fingerprint } });
        let mut known = lock(&self.known);
        (known.read, known.stamp) = (Some((size, what.clone())), stamp);
        Ok(what)
    }

    /// Whether the file ends somewhere else than it did for its description. Its reader says that there is no more then, and returns no
    /// error. The engine asks what the file is now, and hears it from [`describe`](Self::describe). It does not save what it has read
    /// since the last chunk then, as it would after an error.
    fn has_other_end(&self, file: &OpenFile) -> bool {
        let Some(bytes) = file.other else {
            return false;
        };
        lock(&self.known).other = Some(bytes);
        true
    }

    /// Leaves out so many lines, and goes on behind them. Returns how many bytes they have.
    fn skip_lines(&self, file: &mut OpenFile, lines: u64) -> Result<u64> {
        let failed = |e| self.error("read", e);
        let (mut bytes, mut rest, mut part) = (0, BufReader::new(&file.file), vec![]);
        let mut gap = Gap {
            comment: None,
            line: 1,
            at: At::Begin,
        };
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

    /// What the function for `decode` makes of a field, counting from 0, or of a whole line. `None` if there is no such function, and the
    /// bytes are the text.
    fn decoded(&self, bytes: &[u8], line: u64, field: Option<usize>) -> Result<Option<String>> {
        let Some(decode) = self.decode else {
            return Ok(None);
        };
        let text = decode(bytes).map_err(|error| NotDecoded {
            line,
            field,
            // It gets nothing but these bytes. So they are to blame, unless it says something else.
            error: if has::<Said>(&*error) {
                error
            } else {
                bad(error)
            },
        })?;
        Ok(Some(text))
    }
}

/// Some bytes that the function for `decode` could not read. The error it returned is the cause of this one, with its mark.
#[derive(Debug)]
struct NotDecoded {
    line: u64,
    field: Option<usize>,
    error: BoxError,
}

impl fmt::Display for NotDecoded {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let NotDecoded { line, field, error } = self;
        match field {
            Some(field) => write!(f, "line {line}, field {field}: {error}"),
            None => write!(f, "line {line}: {error}"),
        }
    }
}

impl std::error::Error for NotDecoded {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&*self.error)
    }
}

/// A file as a reader gets it. Reading fails if it ends somewhere else than it did when it was described.
struct OpenFile {
    file: File,
    /// How many bytes come before what is read next. It can be one more than the file has: behind the last row reading goes on after the
    /// line end that this did not have.
    place: u64,
    /// How many bytes it had when it was described.
    whole: Option<u64>,
    /// How many it gave, if they were fewer or more.
    other: Option<u64>,
}

impl OpenFile {
    /// What is left of a line at this place, with its `\n`, or a piece of it if that is long. Whoever reads the file goes on where it was.
    fn line_at(&mut self, place: u64) -> std::io::Result<Vec<u8>> {
        let mut line = vec![];
        self.file.seek(SeekFrom::Start(place))?;
        let mut rest = BufReader::new(&self.file).take(PIECE as u64);
        rest.read_until(b'\n', &mut line)?;
        self.file.seek(SeekFrom::Start(self.place))?;
        Ok(line)
    }
}

impl Read for OpenFile {
    fn read(&mut self, into: &mut [u8]) -> std::io::Result<usize> {
        // Nothing would come then either, and that is not the end.
        if into.is_empty() {
            return Ok(0);
        }
        let size = self.file.read(into)?;
        // A row at an end that is somewhere else can be half of one.
        let now = self.place + size as u64;
        let is_other = |whole: u64| match size {
            0 => now < whole,
            _ => now > whole,
        };
        if self.whole.is_some_and(is_other) {
            self.other = Some(now);
            let what = "it does not end where it did when it was read before";
            return Err(std::io::Error::other(what));
        }
        self.place = now;
        Ok(size)
    }
}

impl Seek for OpenFile {
    fn seek(&mut self, to: SeekFrom) -> std::io::Result<u64> {
        self.place = self.file.seek(to)?;
        Ok(self.place)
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
    /// Goes on in the next bytes, up to the row.
    fn pass(&mut self, mut bytes: &[u8]) -> std::io::Result<()> {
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
        Ok(())
    }
}

/// How many bytes come before the first one like this, or how many there are. A comment can be long, and nothing else in the
/// standard library finds the end of it as fast.
fn before(bytes: &[u8], byte: u8) -> std::io::Result<usize> {
    let size = { bytes }.skip_until(byte)?;
    Ok(size - usize::from(bytes[..size].ends_with(&[byte])))
}

/// Tells files apart that differ by accident. It has to be the same in every version, because it is
/// stored.
struct Fingerprint(u64);

impl Default for Fingerprint {
    fn default() -> Self {
        Fingerprint(0xcbf2_9ce4_8422_2325)
    }
}

impl Fingerprint {
    /// Every call but the last one gets a multiple of 8 bytes.
    fn add(&mut self, bytes: &[u8]) {
        for word in bytes.chunks(8) {
            let mut whole = [0; 8];
            whole[..word.len()].copy_from_slice(word);
            self.0 = (self.0 ^ u64::from_le_bytes(whole)).wrapping_mul(0x9e37_79b9_7f4a_7c15);
            // A product only carries upwards. This brings the upper bits down again.
            self.0 ^= self.0 >> 32;
        }
    }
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
            let source = SourceFile::new(path.as_ref());
            let first = source.describe("words").await.unwrap();
            let mut open = source.open().unwrap();
            assert_eq!(open.read(&mut [0; 4]).unwrap(), 4);
            assert_eq!(open.line_at(0).unwrap(), b"one\n");
            assert_eq!(open.read(&mut []).unwrap(), 0);
            std::fs::write(&path, now).unwrap();
            let mut rest = String::new();
            let read = open.read_to_string(&mut rest);
            assert_eq!(read.is_err(), is_other, "{now:?}");
            assert_eq!(source.has_other_end(&open), is_other, "{now:?}");
            let known = source.clone().describe("words").await.unwrap();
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
        let source = SourceFile::new(path.as_ref());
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

    /// Its error says where the bytes are, and is marked as the function has marked its own.
    #[test]
    fn r21_whatever_cannot_be_decoded_is_to_blame_unless_the_function_says_something_else() {
        let mut source = SourceFile::new(Path::new("orders.txt"));
        assert!(source.decoded(b"one", 7, None).unwrap().is_none());
        source.decode = Some(|bytes| match bytes {
            b"one" => Ok("eins".into()),
            b"two" => Err("no such word".into()),
            _ => Err(crate::fatal("the dictionary is missing")),
        });
        let text = source.decoded(b"one", 7, None).unwrap();
        assert_eq!(text.as_deref(), Some("eins"));
        let cause = |bytes: &[u8], field| {
            let error = source.decoded(bytes, 7, field).unwrap_err();
            let cause = crate::error::find::<Said>(&*error).map(|said| said.cause);
            (cause, error.to_string())
        };
        use crate::store::Cause;
        let expected = (Some(Cause::Data), "line 7: no such word".into());
        assert_eq!(cause(b"two", None), expected);
        let expected = (Some(Cause::Data), "line 7, field 2: no such word".into());
        assert_eq!(cause(b"two", Some(2)), expected);
        let expected = (
            Some(Cause::Other),
            "line 7: the dictionary is missing".into(),
        );
        assert_eq!(cause(b"three", None), expected);
    }

    #[test]
    fn the_fingerprint_stays_the_same() {
        let of = |pieces: &[&[u8]]| {
            let mut fingerprint = Fingerprint::default();
            pieces.iter().for_each(|piece| fingerprint.add(piece));
            fingerprint.0
        };
        assert_eq!(of(&[]), 0xcbf2_9ce4_8422_2325);
        assert_eq!(of(&[b"batchwright"]), 0x365d_e113_0daa_26bb);
        assert_eq!(of(&[b"batchwri", b"ght"]), of(&[b"batchwright"]));
        // Changes in the upper bits of two words must not cancel each other.
        let text = *b"AAAAAAAAAAAAAAAAAAAAAAAA";
        let mut seen = std::collections::BTreeSet::from([of(&[&text])]);
        for first in 0..24 {
            for second in first + 1..24 {
                let mut other = text;
                (other[first], other[second]) = (b'a', b'a');
                assert!(seen.insert(of(&[&other])), "{first} and {second}");
            }
        }
    }
}
