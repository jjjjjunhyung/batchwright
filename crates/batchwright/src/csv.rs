//! Delimited files.

use crate::error::{Error, ErrorKind, Result};
use crate::shared::lock;
use crate::source::{Reader, Record, Source};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::fmt;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::marker::PhantomData;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, SystemTime};

/// Reads the rows of a delimited file with a header.
///
/// A row that is not valid counts as an item to blame, see
/// [`max_rejects`](crate::Reading::max_rejects). A quote that is never closed ends the step,
/// because the rest of the file is inside of it.
///
/// The file has to be whole when the step begins, and stay as it is. A start reads all of it once
/// before the first row, because a step does not go on in a file with other content. The path does
/// not matter, a copy is the same file. After the last row, and whenever reading begins again, the
/// size and the time of the file tell whether it was changed, and if so it is read once more. All
/// this happens on the thread of the job, a small piece at a time.
///
/// ```no_run
/// # use batchwright::csv;
/// #[derive(serde::Deserialize)]
/// struct Order { id: i64, amount: i64 }
///
/// let orders = csv::<Order>("orders.csv").delimiter(b';');
/// ```
pub fn csv<T>(path: impl AsRef<Path>) -> Csv<T> {
    let settings = Settings {
        path: path.as_ref().into(),
        delimiter: b',',
        header: true,
        quotes: true,
    };
    Csv {
        settings,
        known: Mutex::default(),
        row: PhantomData,
    }
}

/// Made by [`csv()`].
pub struct Csv<T> {
    settings: Settings,
    /// The size and the time of the file when it was read last, and its description.
    known: Mutex<Option<(Stamp, Value)>>,
    row: PhantomData<fn() -> T>,
}

type Stamp = (u64, SystemTime);

#[derive(Debug, Clone)]
struct Settings {
    path: PathBuf,
    delimiter: u8,
    header: bool,
    quotes: bool,
}

impl<T> Csv<T> {
    /// What separates the fields. A comma unless set.
    pub fn delimiter(mut self, delimiter: u8) -> Self {
        self.settings.delimiter = delimiter;
        self
    }

    /// Whether the first row has the names of the fields. It does unless set.
    pub fn header(mut self, header: bool) -> Self {
        self.settings.header = header;
        self
    }

    /// Whether a field can be in quotes. It can unless set. In a file that was written without,
    /// such as one from `COPY`, a field that begins with a quote would swallow the rows after it.
    pub fn quotes(mut self, quotes: bool) -> Self {
        self.settings.quotes = quotes;
        self
    }
}

impl<T> fmt::Debug for Csv<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.settings.fmt(f)
    }
}

/// The line a row begins on, and where the next row is. Lines are counted by their `\n`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CsvPosition {
    line: u64,
    next: Place,
}

/// The way the `csv` crate counts: bytes and records from 0, lines from 1.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct Place {
    byte: u64,
    line: u64,
    record: u64,
}

/// Reads a [`Csv`].
pub struct CsvReader<T> {
    settings: Settings,
    rows: ::csv::Reader<Pieces>,
    header: Option<::csv::ByteRecord>,
    row: ::csv::ByteRecord,
    item: PhantomData<fn() -> T>,
}

/// What comes after the last byte of a file. It is a row of its own, unless a quote is still open.
const LAST: &[u8] = b"\nend";

/// A row that is longer than this most likely has a quote that is never closed. It must not fill
/// the memory.
const LONGEST: u64 = 64 << 20;

/// A file with a row behind it. It remembers the last piece that was read from it.
struct Pieces {
    file: File,
    /// What is left of [`LAST`].
    last: &'static [u8],
    /// Whether all of it was read.
    is_over: bool,
    /// The byte where the row begins that is read now, and a line before it.
    row: (u64, u64),
    piece: Vec<u8>,
    /// Where the piece ends.
    end: u64,
    /// The byte before the piece.
    before: Option<u8>,
}

impl Pieces {
    fn new(file: File) -> Self {
        Pieces {
            file,
            last: LAST,
            is_over: false,
            row: (0, 0),
            piece: vec![],
            end: 0,
            before: None,
        }
    }

    /// Whether this row, the one read last, has a quote that is still open where the file ends. If
    /// not, it is [`LAST`], which the delimiter may have cut into fields.
    fn is_open(&self, row: &::csv::ByteRecord, delimiter: u8) -> bool {
        let last = LAST[1..].iter().filter(|byte| **byte != delimiter);
        self.is_over && !row.as_slice().iter().eq(last)
    }

    /// The byte before this place, if it was read lately.
    fn before(&self, place: u64) -> Option<u8> {
        let back = usize::try_from(self.end.checked_sub(place)?).ok()?;
        match self.piece.len().checked_sub(back)? {
            0 => self.before,
            at => Some(self.piece[at - 1]),
        }
    }
}

impl Read for Pieces {
    fn read(&mut self, into: &mut [u8]) -> std::io::Result<usize> {
        let (begin, line) = self.row;
        if self.end.saturating_sub(begin) > LONGEST {
            let mib = LONGEST >> 20;
            return Err(std::io::Error::other(format!(
                "a row after line {line} has more than {mib} MiB. Is a quote not closed?"
            )));
        }
        // After every seek the parser leaves out a byte order mark. That is right at the beginning
        // of the file only. The parser does not see the mark if the first piece is a single byte.
        let is_first = self.piece.is_empty() && self.end > 0;
        let most = if is_first { 1 } else { into.len() };
        let mut size = self.file.read(&mut into[..most])?;
        if size == 0 {
            size = self.last.read(into)?;
            self.is_over = size == 0;
        }
        if size > 0 {
            self.before = self.piece.last().copied();
            self.piece.clear();
            self.piece.extend_from_slice(&into[..size]);
            self.end += size as u64;
        }
        Ok(size)
    }
}

impl Seek for Pieces {
    fn seek(&mut self, to: SeekFrom) -> std::io::Result<u64> {
        self.end = self.file.seek(to)?;
        (self.last, self.is_over) = (LAST, false);
        (self.before, self.piece) = (None, vec![]);
        Ok(self.end)
    }
}

impl<T> fmt::Debug for CsvReader<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CsvReader")
            .field("position", self.rows.position())
            .finish_non_exhaustive()
    }
}

impl Settings {
    fn error(&self, what: &str, error: impl Into<crate::BoxError>) -> Error {
        Error::new(
            ErrorKind::Function,
            format!("cannot {what} {}", self.path.display()),
        )
        .because(error)
    }

    /// The `csv` crate does not say that its error was caused by one of the file.
    fn broken(&self, what: &str, error: ::csv::Error) -> Error {
        match error.into_kind() {
            ::csv::ErrorKind::Io(error) => self.error(what, error),
            other => self.error(what, format!("{other:?}")),
        }
    }
}

impl<T: DeserializeOwned + Send> Source for Csv<T> {
    type Item = T;
    type Position = CsvPosition;
    type Reader = CsvReader<T>;
    // It has nothing but whole numbers.
    const EXACT: bool = true;

    /// The size of the file and a fingerprint of all of it.
    async fn describe(&self) -> Result<Value> {
        let failed = |e| self.settings.error("read", e);
        let mut file =
            File::open(&self.settings.path).map_err(|e| self.settings.error("open", e))?;
        let about = file.metadata().map_err(failed)?;
        let stamp = about.modified().ok().map(|time| (about.len(), time));
        if let Some((then, what)) = &*lock(&self.known) {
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
        let what = json!({ "csv": { "bytes": size, "fingerprint": fingerprint } });
        *lock(&self.known) = stamp.map(|stamp| (stamp, what.clone()));
        Ok(what)
    }

    async fn open(&self, after: Option<CsvPosition>) -> Result<CsvReader<T>> {
        let file = File::open(&self.settings.path).map_err(|e| self.settings.error("open", e))?;
        let mut rows = ::csv::ReaderBuilder::new()
            .delimiter(self.settings.delimiter)
            .has_headers(self.settings.header)
            .quoting(self.settings.quotes)
            .from_reader(Pieces::new(file));
        // Also if there is no header: every row must have as many fields as the first one, and
        // reading may go on somewhere else.
        let first = rows
            .byte_headers()
            .map_err(|e| self.settings.broken("read the first row of", e))?
            .clone();
        if rows.get_ref().is_open(&first, self.settings.delimiter) {
            let what = "a quote in it is never closed";
            return Err(self.settings.error("read the first row of", what).into());
        }
        if let Some(after) = after {
            let mut position = ::csv::Position::new();
            position
                .set_byte(after.next.byte)
                .set_line(after.next.line)
                .set_record(after.next.record);
            rows.seek(position)
                .map_err(|e| self.settings.broken("go on in", e))?;
        }
        Ok(CsvReader {
            settings: self.settings.clone(),
            rows,
            header: self.settings.header.then_some(first),
            row: ::csv::ByteRecord::new(),
            item: PhantomData,
        })
    }
}

impl<T: DeserializeOwned + Send> Reader for CsvReader<T> {
    type Item = T;
    type Position = CsvPosition;

    async fn next(&mut self) -> Result<Option<Record<T, CsvPosition>>> {
        let at = self.rows.position().clone();
        self.rows.get_mut().row = (at.byte(), at.line().saturating_sub(1));
        let read = self.rows.read_byte_record(&mut self.row);
        if let Ok(false) = read {
            return Ok(None);
        }
        let next = self.rows.position();
        let next = Place {
            byte: next.byte(),
            line: next.line(),
            record: next.record(),
        };
        // The position the `csv` crate gives a row can be before the end of the line before it,
        // and before empty lines. So the line is counted back from the end of the row.
        let is_newline = |byte: &&u8| **byte == b'\n';
        let inside = self.row.as_slice().iter().filter(is_newline).count() as u64;
        let ended = u64::from(self.rows.get_ref().before(next.byte) == Some(b'\n'));
        let line = next.line.saturating_sub(inside + ended).max(1);
        if let Some(mut position) = self.row.position().cloned() {
            position.set_line(line);
            self.row.set_position(Some(position));
        }
        let delimiter = self.settings.delimiter;
        if self.rows.get_ref().is_open(&self.row, delimiter) {
            let what = format!("a quote in the row on line {line} is never closed");
            return Err(self.settings.error("read", what).into());
        }
        if self.rows.get_ref().is_over {
            return Ok(None);
        }
        let item = match read {
            Ok(_) => self
                .row
                .deserialize(self.header.as_ref())
                .map_err(Into::into),
            Err(e) => match e.kind() {
                ::csv::ErrorKind::UnequalLengths {
                    expected_len, len, ..
                } => Err(
                    format!("the row has {len} fields, and the first one {expected_len}").into(),
                ),
                _ => return Err(self.settings.broken("read", e).into()),
            },
        };
        Ok(Some((item, CsvPosition { line, next })))
    }
}

/// How much is read at once for the fingerprint.
const PIECE: usize = 1 << 20;

/// Some file systems keep the time of a file in steps of two seconds.
const FRESH: Duration = Duration::from_secs(3);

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

    #[derive(Debug, Deserialize, PartialEq)]
    struct Order {
        id: i64,
        note: String,
    }

    /// Deletes its file at the end of the test.
    struct Temporary(PathBuf);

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

    /// The engine does not try this with every row of a file.
    #[test]
    fn every_position_comes_back_from_json() {
        for n in [0, 1, u64::from(u32::MAX), (1 << 53) + 1, u64::MAX] {
            let next = Place {
                byte: n,
                line: n,
                record: n,
            };
            crate::json::kept(&CsvPosition { line: n, next }).unwrap();
        }
    }

    fn file(name: &str, text: impl AsRef<[u8]>) -> Temporary {
        let name = format!("batchwright-{}-{name}.csv", std::process::id());
        let path = std::env::temp_dir().join(name);
        std::fs::write(&path, text).unwrap();
        Temporary(path)
    }

    async fn rest(
        source: &Csv<Order>,
        after: Option<CsvPosition>,
    ) -> Vec<(Option<Order>, CsvPosition)> {
        let mut reader = source.open(after).await.unwrap();
        let mut all = vec![];
        while let Some((item, at)) = reader.next().await.unwrap() {
            all.push((item.ok(), at));
        }
        all
    }

    #[tokio::test]
    async fn goes_on_after_every_row_and_past_broken_ones() {
        let text = "id,note\n1,one\n2,\"two\nlines\"\nx,broken\n4\n5,\u{fc}\n6,six";
        let file = file("rows", text);
        let source = csv::<Order>(&file);
        let all = rest(&source, None).await;
        let ids: Vec<_> = all.iter().map(|(o, _)| o.as_ref().map(|o| o.id)).collect();
        assert_eq!(ids, [Some(1), Some(2), None, None, Some(5), Some(6)]);
        assert_eq!(all[1].0.as_ref().unwrap().note, "two\nlines");
        let lines: Vec<_> = all.iter().map(|(_, at)| at.line).collect();
        assert_eq!(lines, [2, 3, 5, 6, 7, 8]);
        for i in 0..all.len() {
            let after = rest(&source, Some(all[i].1.clone())).await;
            let left: Vec<_> = after
                .iter()
                .map(|(o, _)| o.as_ref().map(|o| o.id))
                .collect();
            assert_eq!(left, ids[i + 1..], "after row {i}");
        }
    }

    #[tokio::test]
    async fn a_row_is_on_the_line_it_begins_on() {
        for end in ["\n", "\r\n"] {
            let lines = [
                "id,note", "1,one", "", "2,\"two", "lines\"", "x,broken", "4", "", "", "5,five",
            ];
            for text in [lines.join(end), lines.join(end) + end] {
                let file = file("lines", text);
                let source = csv::<Order>(&file);
                let all = rest(&source, None).await;
                let lines: Vec<_> = all.iter().map(|(_, at)| at.line).collect();
                assert_eq!(lines, [2, 4, 6, 7, 10], "{end:?}");
                for i in 0..all.len() {
                    let after = rest(&source, Some(all[i].1.clone())).await;
                    let left: Vec<_> = after.iter().map(|(_, at)| at.line).collect();
                    assert_eq!(left, lines[i + 1..], "{end:?}, after row {i}");
                }
            }
        }
    }

    #[tokio::test]
    async fn a_row_is_on_its_line_wherever_a_piece_ends() {
        for width in 1..40 {
            for end in ["\n", "\r\n"] {
                let row = format!("1,{}{end}", "x".repeat(width));
                let count = 20_000 / row.len();
                let file = file("pieces", format!("id,note{end}{}", row.repeat(count)));
                let source = csv::<Order>(&file);
                let all = rest(&source, None).await;
                let lines: Vec<_> = all.iter().map(|(_, at)| at.line).collect();
                assert!(lines.into_iter().eq(2..count as u64 + 2), "{width} {end:?}");
            }
        }
    }

    #[tokio::test]
    async fn without_a_header_the_first_row_still_says_how_many_fields_there_are() {
        let file = file("bare", "1,one\n2\n3,three\n");
        let source = csv::<Order>(&file).header(false);
        let all = rest(&source, None).await;
        let ids = |rows: &[(Option<Order>, CsvPosition)]| -> Vec<_> {
            rows.iter().map(|(o, _)| o.as_ref().map(|o| o.id)).collect()
        };
        assert_eq!(ids(&all), [Some(1), None, Some(3)]);
        let after = rest(&source, Some(all[0].1.clone())).await;
        assert_eq!(ids(&after), [None, Some(3)]);
    }

    #[tokio::test]
    async fn describes_the_content_and_not_the_name() {
        let long = |middle: &str, last: &str| {
            let rows = "1,one\n".repeat(200_000);
            format!("id,note\n{rows}5,{middle}\n{rows}9,{last}\n")
        };
        let mut all = vec![];
        for (name, text) in [
            ("a", long("five", "end")),
            ("copy", long("five", "end")),
            ("other-middle", long("fine", "end")),
            ("other-end", long("five", "eno")),
            ("longer", long("five", "end") + "\n"),
        ] {
            let file = file(name, text);
            all.push(csv::<Order>(&file).describe().await.unwrap());
        }
        assert_eq!(all[0], all[1]);
        for other in &all[2..] {
            assert_ne!(&all[0], other);
        }
        let error = csv::<Order>("/no/such/file").describe().await.unwrap_err();
        assert!(error.to_string().contains("/no/such/file"));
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
