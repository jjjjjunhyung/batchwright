//! Delimited files.

use crate::error::{BoxError, Error, ErrorKind, Result, Said, bad, has};
use crate::shared::lock;
use crate::source::{Reader, Record, Source};
use serde::de::{
    self, DeserializeOwned, DeserializeSeed, Deserializer, MapAccess, SeqAccess, Visitor,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::fmt;
use std::fs::File;
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom};
use std::marker::PhantomData;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

/// Reads the rows of a delimited file with a header.
///
/// ```no_run
/// # use batchwright::csv;
/// #[derive(serde::Deserialize)]
/// #[serde(deny_unknown_fields)]
/// struct Order { id: i64, amount: i64 }
///
/// let orders = csv::<Order>("orders.csv").delimiter(b';');
/// ```
///
/// - It has to be a file. Standard input and a pipe can be read only once, and a step that goes on reads once more from
///   the middle. So they are refused, and have to be written to a file first.
/// - The file has to be whole when the step begins, and stay as it is. If somebody corrects it between two starts, the
///   step fails, because it does not go on in a file with other content. To get past bad rows, raise
///   [`max_rejects`](crate::Reading::max_rejects) and leave the file as it is. The corrected rows can be loaded from
///   another file under another key.
/// - Empty lines are no rows. So a file with one column loses its empty values, unless they are written as `""`. An empty
///   value is `None` for an `Option`, with quotes or without.
/// - A row can have up to 64 MiB. A longer one ends the step, and so does a quote that is never closed, because the
///   rest of the file is inside of it. Any other row that is not valid counts as an item to blame.
/// - If the quote at the end of a field is forgotten, the first one of a later field closes it. Nobody notices that, and the
///   rows between the two are a part of one field. So if no value of your file can have a line end in it, let the function
///   of the item refuse those that do.
/// - `#[serde(deny_unknown_fields)]` tells you if a column has another name than its field. Without it, a field that is
///   an `Option` would just stay empty.
/// - Columns that the type does not want are left out without a word: for a struct those without a field, and for a tuple
///   those behind its last one, as for a struct without a header. If two columns have the same name, a map keeps the
///   last one, and a struct with that field makes an error of every row.
/// - A type that asks for any value, such as `rust_decimal::Decimal`, gets a number only if that is worth exactly what
///   the file says, and else the text. So every amount that a `Decimal` can hold is the same, but `1.10` becomes 1.1.
///   With `#[serde(with = "rust_decimal::serde::str")]`, from its feature `serde-with-str`, it keeps the last zero.
/// - What is behind `#[serde(flatten)]` asks for any value, too. So a row is bad if a number there is written as `007`
///   or `+5`, or is an `f64` with a fraction and has more digits than that can hold. Only a whole number above 2^53 becomes
///   the nearest `f64`, as with `as f64`.
/// - `bigdecimal::BigDecimal` makes 0.1000000000000000055 and so on of the number 0.1. Read such a field as a `String`,
///   and make the amount from that.
///
/// A start reads all of the file once before the first row, to know its content. The path does not matter, a copy is
/// the same file. After the last row, and whenever reading begins again, the size and the time of the file tell whether
/// it was changed, and if so it is read once more. All this happens on the thread of the job, a small piece at a time.
pub fn csv<T>(path: impl AsRef<Path>) -> Csv<T> {
    let settings = Settings {
        path: path.as_ref().into(),
        delimiter: b',',
        header: true,
        quotes: true,
        quote: None,
        escape: None,
        comment: None,
        skip: 0,
        trim: false,
        flexible: false,
        decode: None,
        by_time: false,
    };
    Csv {
        settings,
        known: Arc::default(),
        row: PhantomData,
    }
}

/// Made by [`csv()`].
pub struct Csv<T> {
    settings: Settings,
    known: Arc<Mutex<Known>>,
    row: PhantomData<fn() -> T>,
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

type Decode = fn(&[u8]) -> Result<String>;

#[derive(Debug, Clone)]
struct Settings {
    path: PathBuf,
    delimiter: u8,
    header: bool,
    quotes: bool,
    quote: Option<u8>,
    escape: Option<u8>,
    comment: Option<u8>,
    skip: u64,
    trim: bool,
    flexible: bool,
    decode: Option<Decode>,
    by_time: bool,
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

    /// What a field is put in if it has a delimiter or a line end. `"` unless set. Two of them inside of a field stand
    /// for one.
    pub fn quote(mut self, quote: u8) -> Self {
        self.settings.quote = Some(quote);
        self
    }

    /// Inside of quotes, whatever comes after this byte is taken as it is, such as a quote after a backslash. There is
    /// none unless set.
    pub fn escape(mut self, escape: u8) -> Self {
        self.settings.escape = Some(escape);
        self
    }

    /// Leaves out every row that begins with this byte. It has to be the first one of its line. In a field in quotes it
    /// is part of the text. All comments between two rows, and the row behind them, can have up to 64 MiB together.
    ///
    /// The names of the fields are left out as well if they come after such a byte, as in `#id,name`. Say `header(false)`
    /// then, or the first row counts as the names.
    ///
    /// A comment ends with a `\n`. If a `\r` is in the middle of one, a row could begin behind it. Such a comment ends the
    /// step, and a file whose lines all end with `\r` alone is refused at once.
    pub fn comment(mut self, comment: u8) -> Self {
        self.settings.comment = Some(comment);
        self
    }

    /// Leaves out so many lines above the header, which are not part of the table. They still count for the numbers of
    /// the lines below. A line ends with a `\n`. A file that does not have as many is refused, and so is one with a `\r` in
    /// these lines that has no `\n` right behind it, because that could be the end of a line as well.
    pub fn skip_lines(mut self, lines: u64) -> Self {
        self.settings.skip = lines;
        self
    }

    /// Leaves out the spaces and tabs around the names and the fields, also inside of quotes. A quote is only one if it
    /// comes right after the delimiter, with or without this.
    pub fn trim(mut self) -> Self {
        self.settings.trim = true;
        self
    }

    /// A row may have fewer or more fields than the first one. In a struct, one that is missing is `None` for an
    /// `Option`, and an error for any other without `#[serde(default)]`. With `header(false)`, an `Option` needs that
    /// as well. Those behind the last name are left out.
    pub fn flexible(mut self) -> Self {
        self.settings.flexible = true;
        self
    }

    /// How the bytes of a name or a field become text, for a file that is not UTF-8. After an error the row is a bad item,
    /// whatever the error looks like, unless it is marked: [`fatal`](crate::fatal) ends the step, and after
    /// [`passing`](crate::passing) the row is read once more. An error in the header ends the step, or is tried again.
    ///
    /// The file is taken apart before that. So this is for encodings in which the delimiter, the quote and the line end
    /// are the same single bytes as in ASCII, such as EUC-KR, CP949, Shift JIS, GBK and Latin-1. UTF-16 is none of
    /// them. In Shift JIS and GBK, the second half of a letter can be any byte from `@` to `~`, such as `|` or `\`, so
    /// none of these can be the delimiter, the quote or the escape.
    ///
    /// ```ignore
    /// // With `encoding_rs`. Its `decode` changes the encoding if a field begins like a byte order mark.
    /// let orders = csv::<Order>("orders.csv").decode(|bytes| {
    ///     let (text, is_broken) = encoding_rs::EUC_KR.decode_without_bom_handling(bytes);
    ///     if is_broken {
    ///         return Err("this is not EUC-KR".into());
    ///     }
    ///     Ok(text.into_owned())
    /// });
    /// ```
    pub fn decode(mut self, decode: fn(&[u8]) -> Result<String>) -> Self {
        self.settings.decode = Some(decode);
        self
    }

    /// Knows the file by its size and its time, so that a start does not read all of a very large one first. A copy is
    /// another file then, and one that was changed without getting another size or time counts as the same.
    pub fn by_time(mut self) -> Self {
        self.settings.by_time = true;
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

impl CsvPosition {
    /// The line of the file on which the row begins. The first one is 1.
    pub fn line(&self) -> u64 {
        self.line
    }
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
    known: Arc<Mutex<Known>>,
    rows: ::csv::Reader<Pieces>,
    header: Option<::csv::ByteRecord>,
    row: ::csv::ByteRecord,
    item: PhantomData<fn() -> T>,
}

/// One of them comes after the last byte of a file. It is a row of its own, unless a quote is still open. The
/// delimiter, the quote, the escape and the comment can be four of these letters, so there are five.
const LAST: [&[u8]; 5] = [b"\ne", b"\nn", b"\nd", b"\no", b"\nf"];

/// A row that is longer than this most likely has a quote that is never closed. It must not fill
/// the memory.
const LONGEST: u64 = 64 << 20;

const NO_FILE: &str = "it is no file, or one that can be read only once, such as standard input or a pipe. A step that \
                       goes on has to read once more from the middle, so write the input to a file first";

/// A line that is left out goes on to its `\n`. On this one there is a `\r` before that, and a row can come after it.
fn can_hide_rows(line: u64) -> std::io::Error {
    std::io::Error::other(format!(
        "its lines end with `\\r` alone, or at least line {line} does, and `skip_lines` and `comment` go by `\\n`. \
         Rows could be left out with that line, so give the file such line ends first"
    ))
}

/// What comes before a row: empty lines and comments. The parser leaves them out without a word. This goes the same way,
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

/// A file with a row behind it. It remembers the last piece that was read from it.
struct Pieces {
    file: File,
    /// How many bytes it had when it was described.
    whole: Option<u64>,
    /// How many it gave, if they were fewer or more.
    other: Option<u64>,
    /// The one of [`LAST`] that comes after this file.
    last: &'static [u8],
    /// What is left of it.
    left: &'static [u8],
    /// Whether all of it was read.
    is_over: bool,
    /// The byte where the row begins that is read now, and a line before it.
    row: (u64, u64),
    /// What is left out before that row.
    gap: Gap,
    piece: Vec<u8>,
    /// Where the piece ends.
    end: u64,
}

impl Pieces {
    fn new(file: File, whole: Option<u64>, settings: &Settings, begin: &::csv::Position) -> Self {
        let last = settings.last();
        Pieces {
            file,
            whole,
            other: None,
            last,
            left: last,
            is_over: false,
            row: (begin.byte(), settings.skip),
            gap: Gap {
                comment: settings.comment,
                line: begin.line(),
                at: At::Begin,
            },
            piece: vec![],
            end: 0,
        }
    }

    /// Gets ready for the next row. The parser has come to this place, and has the rest of the piece already.
    fn go_on(&mut self, at: &::csv::Position) -> std::io::Result<()> {
        self.row = (at.byte(), at.line().saturating_sub(1));
        (self.gap.line, self.gap.at) = (at.line(), At::Begin);
        let rest = (self.end - at.byte()) as usize;
        self.gap.pass(&self.piece[self.piece.len() - rest..])
    }

    /// Whether there is a `\n` after this place, and not far from it, or nothing at all.
    fn has_newline(&mut self, place: u64) -> std::io::Result<bool> {
        let mut next = vec![];
        self.file.seek(SeekFrom::Start(place))?;
        let mut rest = BufReader::new(&self.file).take(PIECE as u64);
        rest.read_until(b'\n', &mut next)?;
        self.file.seek(SeekFrom::Start(self.end))?;
        Ok(next.is_empty() || next.ends_with(b"\n"))
    }

    /// Whether this row, the one read last, has a quote that is still open where the file ends. If not, it is what
    /// comes after the file.
    fn is_open(&self, row: &::csv::ByteRecord) -> bool {
        self.is_over && row.as_slice() != &self.last[1..]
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
        // A row at an end that is somewhere else can be half of one. Behind the last row reading goes on after the
        // line end that it did not have, so there it begins one byte further.
        let now = self.end + size as u64;
        let is_other = |whole: u64| match size {
            0 => now < whole.max(begin),
            _ => now > whole.max(begin),
        };
        if self.whole.is_some_and(is_other) {
            self.other = Some(now);
            let what = "it does not end where it did when it was read before";
            return Err(std::io::Error::other(what));
        }
        if size == 0 {
            size = self.left.read(into)?;
            self.is_over = size == 0;
        }
        if size > 0 {
            let mut piece = &into[..size];
            self.piece.clear();
            self.piece.extend_from_slice(piece);
            if self.end == 0 {
                // The mark is no part of the first line.
                piece = piece.strip_prefix(b"\xef\xbb\xbf").unwrap_or(piece);
            }
            self.end += size as u64;
            self.gap.pass(piece)?;
        }
        Ok(size)
    }
}

impl Seek for Pieces {
    fn seek(&mut self, to: SeekFrom) -> std::io::Result<u64> {
        self.end = self.file.seek(to)?;
        (self.left, self.is_over) = (self.last, false);
        self.piece = vec![];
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
    fn error(&self, what: &str, error: impl Into<BoxError>) -> Error {
        Error::new(
            ErrorKind::Function,
            format!("cannot {what} {}", self.path.display()),
        )
        .because(error)
    }

    /// A setting that could not be followed is refused (R30).
    fn check(&self) -> Result<()> {
        let refuse = |what: String| Err(Error::new(ErrorKind::Misuse, what).into());
        if !self.quotes && (self.quote.is_some() || self.escape.is_some()) {
            return refuse("`quote` and `escape` do nothing with `quotes(false)`".into());
        }
        let quote = (self.quotes && self.quote.is_none()).then_some(b'"');
        let mut taken = vec![Some(b'\n'), Some(b'\r'), quote];
        for (name, byte) in [
            ("delimiter", Some(self.delimiter)),
            ("quote", self.quote),
            ("escape", self.escape),
            ("comment", self.comment),
        ] {
            if let (Some(is), true) = (byte, taken.contains(&byte)) {
                let is = is.escape_ascii();
                return refuse(format!(
                    "`{name}(b'{is}')`: this byte means something else already"
                ));
            }
            taken.push(byte);
        }
        Ok(())
    }

    /// What comes after the last byte of the file.
    fn last(&self) -> &'static [u8] {
        let taken = [Some(self.delimiter), self.quote, self.escape, self.comment];
        let is_free = |last: &&[u8]| !taken.contains(&Some(last[1]));
        let last = LAST.into_iter().find(is_free);
        last.expect("four bytes cannot be five letters")
    }

    /// Where the header is, or the first row if there is none.
    fn begin(&self, file: &File) -> Result<::csv::Position> {
        let failed = |e| self.error("read", e);
        let (mut bytes, mut file, mut part) = (0, BufReader::new(file), vec![]);
        let mut gap = Gap {
            comment: None,
            line: 1,
            at: At::Begin,
        };
        for line in 0..self.skip {
            let before = bytes;
            gap.at = At::Comment(false);
            // It can be longer than the memory.
            while matches!(gap.at, At::Comment(_)) {
                part.clear();
                let mut some = Read::by_ref(&mut file).take(PIECE as u64);
                bytes += some.read_until(b'\n', &mut part).map_err(failed)? as u64;
                gap.pass(&part).map_err(failed)?;
                if part.is_empty() {
                    break;
                }
            }
            if bytes == before {
                let what = format!("it has {line} lines, and {} are to be skipped", self.skip);
                return Err(self.error("read", what).into());
            }
            if let At::Comment(true) = gap.at {
                return Err(self.error("read", can_hide_rows(gap.line)).into());
            }
        }
        let mut begin = ::csv::Position::new();
        begin.set_byte(bytes).set_line(self.skip + 1);
        Ok(begin)
    }

    /// A row that begins on this line, with its fields trimmed and decoded.
    fn clean(&self, row: &::csv::ByteRecord, line: u64) -> Result<::csv::ByteRecord> {
        let mut clean = ::csv::ByteRecord::with_capacity(row.as_slice().len(), row.len());
        for (n, mut field) in row.iter().enumerate() {
            if self.trim {
                while let [b' ' | b'\t', rest @ ..] | [rest @ .., b' ' | b'\t'] = field {
                    field = rest;
                }
            }
            match self.decode {
                Some(decode) => {
                    let text = decode(field).map_err(|error| NotDecoded {
                        line,
                        field: n,
                        // It gets nothing but these bytes. So they are to blame, unless it says something else.
                        error: if has::<Said>(&*error) {
                            error
                        } else {
                            bad(error)
                        },
                    })?;
                    clean.push_field(text.as_bytes());
                }
                None => clean.push_field(field),
            }
        }
        clean.set_position(row.position().cloned());
        Ok(clean)
    }

    /// Opens the file. Whatever can be read only once is refused, and so nothing is opened that would wait for
    /// somebody to write.
    fn file(&self) -> Result<File> {
        self.check()?;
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

    /// The `csv` crate does not say that its error was caused by one of the file.
    fn broken(&self, what: &str, error: ::csv::Error) -> Error {
        match error.into_kind() {
            ::csv::ErrorKind::Io(error) => self.error(what, error),
            other => self.error(what, format!("{other:?}")),
        }
    }
}

/// A field that [`decode`](Csv::decode) could not read. The error it returned is the cause of this one, with its mark.
#[derive(Debug)]
struct NotDecoded {
    line: u64,
    field: usize,
    error: BoxError,
}

impl fmt::Display for NotDecoded {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let NotDecoded { line, field, error } = self;
        write!(f, "line {line}, field {field}: {error}")
    }
}

impl std::error::Error for NotDecoded {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&*self.error)
    }
}

impl<T: DeserializeOwned + Send> Source for Csv<T> {
    type Item = T;
    type Position = CsvPosition;
    type Reader = CsvReader<T>;
    // It has nothing but whole numbers.
    const EXACT: bool = true;

    /// The size of the file and a fingerprint of all of it, or its time.
    async fn describe(&self) -> Result<Value> {
        let failed = |e| self.settings.error("read", e);
        // A reader has seen that it is another one. Its size and its time may not tell.
        if let Some(bytes) = lock(&self.known).other {
            return Ok(json!({ "csv": { "bytes read": bytes } }));
        }
        let mut file = self.settings.file()?;
        let about = file.metadata().map_err(failed)?;
        if self.settings.by_time {
            let time = about.modified().map_err(failed)?;
            let (sign, since) = match time.duration_since(SystemTime::UNIX_EPOCH) {
                Ok(since) => ("", since),
                Err(before) => ("-", before.duration()),
            };
            let time = format!("{sign}{}.{:09}", since.as_secs(), since.subsec_nanos());
            let what = json!({ "csv": { "bytes": about.len(), "time": time } });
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
        let what = json!({ "csv": { "bytes": size, "fingerprint": fingerprint } });
        let mut known = lock(&self.known);
        (known.read, known.stamp) = (Some((size, what.clone())), stamp);
        Ok(what)
    }

    async fn open(&self, after: Option<CsvPosition>) -> Result<CsvReader<T>> {
        let file = self.settings.file()?;
        let whole = lock(&self.known).read.as_ref().map(|(bytes, _)| *bytes);
        let begin = self.settings.begin(&file)?;
        let mut rows = ::csv::ReaderBuilder::new()
            .delimiter(self.settings.delimiter)
            .quoting(self.settings.quotes)
            .quote(self.settings.quote.unwrap_or(b'"'))
            .escape(self.settings.escape)
            .comment(self.settings.comment)
            .flexible(self.settings.flexible)
            .from_reader(Pieces::new(file, whole, &self.settings, &begin));
        // The first row is read here, wherever it is. A seek would look for it at the top of the file, unless it is
        // told that it has it already.
        rows.set_byte_headers(::csv::ByteRecord::new());
        rows.seek(begin.clone())
            .map_err(|e| self.settings.broken("skip lines in", e))?;
        // Also if there is no header: every row must have as many fields as the first one, and
        // reading may go on somewhere else.
        let mut first = ::csv::ByteRecord::new();
        rows.read_byte_record(&mut first)
            .map_err(|e| self.settings.broken("read the first row of", e))?;
        if rows.get_ref().is_open(&first) {
            let what = "a quote in it is never closed";
            return Err(self.settings.error("read the first row of", what).into());
        }
        // In a file without any `\n` the first comment goes on to the end, and the rows before it would be written
        // already.
        let end = rows.position().clone();
        if self.settings.comment.is_some() && end.line() == 1 {
            let failed = |e| self.settings.error("read", e);
            if !rows.get_mut().has_newline(end.byte()).map_err(failed)? {
                return Err(failed(can_hide_rows(1)).into());
            }
        }
        let header = match self.settings.header {
            // The file has no row, and this one comes after its end.
            true if rows.get_ref().is_over => Some(::csv::ByteRecord::new()),
            true => {
                let names = self.settings.clean(&first, rows.get_ref().gap.line);
                Some(names.map_err(|e| self.settings.error("read the first row of", e))?)
            }
            false => None,
        };
        let go_on = match after {
            Some(CsvPosition { next, .. }) => {
                let mut position = ::csv::Position::new();
                position
                    .set_byte(next.byte)
                    .set_line(next.line)
                    .set_record(next.record);
                Some(position)
            }
            // The first row is an item then.
            None => header.is_none().then_some(begin),
        };
        if let Some(position) = go_on {
            rows.seek(position)
                .map_err(|e| self.settings.broken("go on in", e))?;
        }
        Ok(CsvReader {
            settings: self.settings.clone(),
            known: self.known.clone(),
            rows,
            header,
            row: ::csv::ByteRecord::new(),
            item: PhantomData,
        })
    }
}

impl<T: DeserializeOwned> CsvReader<T> {
    /// What the job gets for the row that was read.
    fn item(&self) -> Result<T> {
        let names = self.header.as_ref();
        let is_short = names.is_some_and(|names| names.len() > self.row.len());
        let Exact(item) = if is_short || self.settings.trim || self.settings.decode.is_some() {
            // The names of fields that are not there would be an error, also of columns that nobody wants.
            let short = names.filter(|_| is_short).cloned().map(|mut names| {
                names.truncate(self.row.len());
                names
            });
            let row = self
                .settings
                .clean(&self.row, self.rows.get_ref().gap.line)?;
            row.deserialize(short.as_ref().or(names))?
        } else {
            self.row.deserialize(names)?
        };
        Ok(item)
    }
}

impl<T: DeserializeOwned + Send> Reader for CsvReader<T> {
    type Item = T;
    type Position = CsvPosition;

    async fn next(&mut self) -> Result<Option<Record<T, CsvPosition>>> {
        let at = self.rows.position().clone();
        let ready = self.rows.get_mut().go_on(&at);
        ready.map_err(|e| self.settings.error("read", e))?;
        let read = self.rows.read_byte_record(&mut self.row);
        // The engine asks what the file is now, and hears it from `describe`. It does not save what it has read since
        // the last chunk then, as it would after an error.
        if let Some(bytes) = self.rows.get_ref().other {
            lock(&self.known).other = Some(bytes);
            return Ok(None);
        }
        if let Ok(false) = read {
            return Ok(None);
        }
        let next = self.rows.position();
        let next = Place {
            byte: next.byte(),
            line: next.line(),
            record: next.record(),
        };
        // The position the `csv` crate gives a row can be before the end of the line before it, and before empty lines.
        let line = self.rows.get_ref().gap.line;
        if let Some(mut position) = self.row.position().cloned() {
            position.set_line(line);
            self.row.set_position(Some(position));
        }
        if self.rows.get_ref().is_open(&self.row) {
            let what = format!("a quote in the row on line {line} is never closed");
            return Err(self.settings.error("read", what).into());
        }
        if self.rows.get_ref().is_over {
            return Ok(None);
        }
        let item = match read {
            Ok(_) => self.item(),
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

/// Around whatever reads a row, so that no value changes silently. If a type asks for any value, such as the `Decimal`
/// of `rust_decimal`, the `csv` crate gives it an `f64` for all that looks like a number, and an amount can be another
/// one then. All else is left to that crate.
struct Exact<T>(T);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Exact<T> {
    fn deserialize<D: Deserializer<'de>>(from: D) -> Result<Self, D::Error> {
        T::deserialize(Exact(from)).map(Exact)
    }
}

/// Hands these on. The visitor is only wrapped if it goes on to read other fields.
macro_rules! hand_on {
    ($wrap:expr; $($method:ident($($name:ident: $type:ty),*))*) => {$(
        fn $method<V: Visitor<'de>>(self $(, $name: $type)*, visitor: V) -> Result<V::Value, D::Error> {
            self.0.$method($($name,)* $wrap(visitor))
        }
    )*};
}

impl<'de, D: Deserializer<'de>> Deserializer<'de> for Exact<D> {
    type Error = D::Error;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, D::Error> {
        self.0.deserialize_bytes(Field(visitor))
    }

    hand_on! { std::convert::identity;
        deserialize_bool() deserialize_char() deserialize_f32() deserialize_f64()
        deserialize_i8() deserialize_i16() deserialize_i32() deserialize_i64() deserialize_i128()
        deserialize_u8() deserialize_u16() deserialize_u32() deserialize_u64() deserialize_u128()
        deserialize_str() deserialize_string() deserialize_bytes() deserialize_byte_buf()
        deserialize_unit() deserialize_unit_struct(name: &'static str)
        deserialize_enum(name: &'static str, variants: &'static [&'static str])
        deserialize_identifier() deserialize_ignored_any()
    }

    hand_on! { Exact;
        deserialize_option() deserialize_newtype_struct(name: &'static str)
        deserialize_seq() deserialize_tuple(len: usize)
        deserialize_tuple_struct(name: &'static str, len: usize)
        deserialize_map() deserialize_struct(name: &'static str, fields: &'static [&'static str])
    }
}

impl<'de, V: Visitor<'de>> Visitor<'de> for Exact<V> {
    type Value = V::Value;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.expecting(f)
    }

    fn visit_none<E: de::Error>(self) -> Result<V::Value, E> {
        self.0.visit_none()
    }

    fn visit_some<D: Deserializer<'de>>(self, from: D) -> Result<V::Value, D::Error> {
        self.0.visit_some(Exact(from))
    }

    fn visit_newtype_struct<D: Deserializer<'de>>(self, from: D) -> Result<V::Value, D::Error> {
        self.0.visit_newtype_struct(Exact(from))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, fields: A) -> Result<V::Value, A::Error> {
        self.0.visit_seq(Fields { fields, read: 0 })
    }

    fn visit_map<A: MapAccess<'de>>(self, fields: A) -> Result<V::Value, A::Error> {
        self.0.visit_map(Exact(fields))
    }
}

impl<'de, S: DeserializeSeed<'de>> DeserializeSeed<'de> for Exact<S> {
    type Value = S::Value;

    fn deserialize<D: Deserializer<'de>>(self, from: D) -> Result<S::Value, D::Error> {
        self.0.deserialize(Exact(from))
    }
}

/// The fields of a row, one after the other.
struct Fields<A> {
    fields: A,
    read: u64,
}

impl<'de, A: SeqAccess<'de>> SeqAccess<'de> for Fields<A> {
    type Error = A::Error;

    fn next_element_seed<S>(&mut self, seed: S) -> Result<Option<S::Value>, A::Error>
    where
        S: DeserializeSeed<'de>,
    {
        let next = self.fields.next_element_seed(Exact(seed))?;
        // The `csv` crate goes on for as long as there is a field, and a type such as `()` takes none. A row has no more
        // fields than bytes, with its end.
        self.read += u64::from(next.is_some());
        if self.read > LONGEST {
            let what = "a list of values that take no field of the row would never end";
            return Err(de::Error::custom(what));
        }
        Ok(next)
    }
}

impl<'de, A: MapAccess<'de>> MapAccess<'de> for Exact<A> {
    type Error = A::Error;

    fn next_key_seed<S>(&mut self, seed: S) -> Result<Option<S::Value>, A::Error>
    where
        S: DeserializeSeed<'de>,
    {
        self.0.next_key_seed(seed)
    }

    fn next_value_seed<S: DeserializeSeed<'de>>(&mut self, seed: S) -> Result<S::Value, A::Error> {
        self.0.next_value_seed(Exact(seed))
    }
}

/// Gives a type that asks for any value a number only if it is worth exactly what the field says.
struct Field<V>(V);

impl<'de, V: Visitor<'de>> Visitor<'de> for Field<V> {
    type Value = V::Value;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.expecting(f)
    }

    fn visit_bytes<E: de::Error>(self, field: &[u8]) -> Result<V::Value, E> {
        let Ok(text) = std::str::from_utf8(field) else {
            return self.0.visit_bytes(field);
        };
        match text {
            "true" => return self.0.visit_bool(true),
            "false" => return self.0.visit_bool(false),
            _ => {}
        }
        // `007` and `+49` are no numbers but codes, and would come back without their first letter.
        let digits = text.strip_prefix(['+', '-']).unwrap_or(text);
        let is_whole = digits.bytes().all(|byte| byte.is_ascii_digit());
        let is_code = text.starts_with('+') || digits.len() > 1 && digits.starts_with('0');
        if is_whole && is_code {
            return self.0.visit_str(text);
        }
        // An `i64` has no `-0`.
        if text != "-0" {
            if let Ok(number) = text.parse() {
                return self.0.visit_u64(number);
            }
            if let Ok(number) = text.parse() {
                return self.0.visit_i64(number);
            }
        }
        match exact(text) {
            Some(number) => self.0.visit_f64(number),
            None => self.0.visit_str(text),
        }
    }
}

/// The number in a text, if an `f64` can hold it: its shortest digits are worth the same as the text. Infinity and
/// `NaN` are no numbers. They could be a name, and JSON makes `null` of them.
fn exact(text: &str) -> Option<f64> {
    let number: f64 = text.parse().ok()?;
    // Two texts can be as short and as near to it, such as the ones with .12 and .13 behind 99999999999999. Then the
    // standard library writes one of them, and JSON the other.
    let texts = [format!("{number:e}"), json!(number).to_string()];
    let is_exact = number.is_finite() && texts.iter().all(|other| worth(other) == worth(text));
    is_exact.then_some(number)
}

/// Whether a number is negative, its digits without the zeros around them, and the power of ten they are multiplied by.
/// `None` is one with an exponent that no `f64` has.
fn worth(text: &str) -> Option<(bool, String, i64)> {
    let digits = text.strip_prefix(['+', '-']).unwrap_or(text);
    let (digits, power) = match digits.split_once(['e', 'E']) {
        Some((digits, power)) => (digits, power.parse::<i32>().ok()?),
        None => (digits, 0),
    };
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    let all = [whole, fraction].concat();
    let digits = all.trim_end_matches('0');
    let power = i64::from(power) + (whole.len() as i64) - (digits.len() as i64);
    let digits = digits.trim_start_matches('0').to_string();
    let power = if digits.is_empty() { 0 } else { power };
    Some((text.starts_with('-'), digits, power))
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

    /// The `csv` crate reads the same rows out of a random mix, with every mix of settings. Whoever goes on after any
    /// of them gets the ones behind it, on the same lines.
    #[tokio::test]
    async fn r26_a_file_with_any_settings_has_the_rows_that_the_csv_crate_finds() {
        let mut state = 1_u64;
        let mut random = |limit: usize| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            (state >> 33) as usize % limit
        };
        let all = async |source: &Csv<Vec<String>>, after: Option<CsvPosition>| {
            let mut reader = source.open(after).await?;
            let mut all = vec![];
            while let Some((row, at)) = reader.next().await? {
                all.push((row.map_err(|_| "broken"), at));
            }
            Ok::<_, crate::BoxError>(all)
        };
        let mut found = 0;
        for _ in 0..2_000 {
            // Some of the letters can come after a file.
            let mut special = b",;'\"\\#ednof".to_vec();
            let [delimiter, quote, escape, comment] =
                [0; 4].map(|_| special.swap_remove(random(special.len())));
            let [has_escape, has_comment, has_header, is_flexible] = [0; 4].map(|_| random(2) == 0);
            let skip = random(3);
            let mut text = vec![];
            for _ in 0..random(30) {
                let pieces: [&[u8]; 9] = [
                    b"a",
                    b"\n",
                    b"\r\n",
                    b"\r",
                    b" ",
                    &[delimiter],
                    &[quote],
                    &[escape],
                    &[comment],
                ];
                text.extend_from_slice(pieces[random(pieces.len())]);
            }
            let whole = [b"\n".repeat(skip), text.clone()].concat();
            let file = file("settings", &whole);
            let mut source = csv::<Vec<String>>(&file).delimiter(delimiter).quote(quote);
            let mut bare = ::csv::ReaderBuilder::new();
            bare.delimiter(delimiter)
                .quote(quote)
                .has_headers(has_header)
                .flexible(is_flexible);
            source = source.header(has_header).skip_lines(skip as u64);
            if has_escape {
                source = source.escape(escape);
                bare.escape(Some(escape));
            }
            if has_comment {
                source = source.comment(comment);
                bare.comment(Some(comment));
            }
            if is_flexible {
                source = source.flexible();
            }
            // One that is never closed is an error here, and the rest of the file is one field there. A comment that goes on
            // after a `\r` is an error, too.
            let Ok(rows) = all(&source, None).await else {
                continue;
            };
            // Without a line end after it, a comment at the end is a row there.
            text.push(b'\n');
            let bare = bare.from_reader(&*text);
            let bare = bare.into_deserialize::<Vec<String>>();
            let bare: Vec<_> = bare.map(|row| row.map_err(|_| "broken")).collect();
            let what = format!("{:?} in {source:?}", String::from_utf8_lossy(&text));
            let begins_on = |line| {
                let mut from = csv::<Vec<String>>(&file);
                from.settings = source.settings.clone();
                from.header(false).flexible().skip_lines(line - 1)
            };
            // With a `\r` alone, two rows can be on one line.
            let is_mac = whole
                .iter()
                .enumerate()
                .any(|(n, byte)| *byte == b'\r' && whole.get(n + 1) != Some(&b'\n'));
            let read: Vec<_> = rows.iter().map(|(row, _)| row.clone()).collect();
            assert_eq!(read, bare, "{what}");
            for (n, (row, at)) in rows.iter().enumerate() {
                let left = all(&source, Some(at.clone())).await.unwrap();
                assert_eq!(left, rows[n + 1..], "after row {n} of {what}");
                // The row is the first one for whoever begins on its line, and this is not one that is left out.
                if !is_mac {
                    let begins = begins_on(at.line());
                    let rows = all(&begins, None).await.unwrap();
                    assert!(
                        row.is_err() || rows[0].0 == *row,
                        "line {} of {what}",
                        at.line()
                    );
                    let line = whole
                        .split(|byte| *byte == b'\n')
                        .nth(at.line() as usize - 1);
                    let first = line.unwrap().first();
                    assert!(first.is_some_and(|byte| *byte != b'\r'), "{what}");
                    assert!(!has_comment || first != Some(&comment), "{what}");
                }
                found += 1;
            }
        }
        assert!(found > 1_000, "{found}");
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

    /// What the `csv` crate makes of a row, and what comes out here.
    fn both<T: DeserializeOwned + fmt::Debug>(
        header: Option<&[&str]>,
        row: &[&[u8]],
    ) -> [String; 2] {
        let header = header.map(|names| ::csv::ByteRecord::from(names.to_vec()));
        let row = ::csv::ByteRecord::from(row.to_vec());
        let bare = row.deserialize::<T>(header.as_ref());
        let here = row.deserialize::<Exact<T>>(header.as_ref());
        [
            format!("{:?}", bare.map_err(|e| e.to_string())),
            format!(
                "{:?}",
                here.map(|Exact(row)| row).map_err(|e| e.to_string())
            ),
        ]
    }

    /// Whatever looks like a number or nearly so, and some more, with a `|` in between.
    const TEXTS: &[u8] = b"| |0|-0|1|-5|+5|007|-007|00| 7|0x1f|255|256|18446744073709551615|18446744073709551616\
        |-9223372036854775809|123456789012345678901234567|1.5|1.10|-0.0|01.5|.5|5.|+1.5|99999999999999.99\
        |0.1234567890123456789|1e3|1E-2|1e400|0e9999999999|1e|nan|-inf|true|false|True|Card|a|caf\xc3\xa9|\xff\
        |a b,\"c\"\n";

    fn texts() -> impl Iterator<Item = &'static [u8]> {
        TEXTS.split(|byte| *byte == b'|')
    }

    /// Every type that says what it wants gets the same as from the `csv` crate, and the same errors.
    #[test]
    fn r26_a_type_that_says_what_it_wants_gets_what_the_csv_crate_gives_it() {
        fn same<T: DeserializeOwned + fmt::Debug>() {
            let names: [&[&str]; 3] = [&["a", "b", "c"], &["b", "a", "c"], &["a", "x"]];
            for text in texts() {
                let rows: [&[&[u8]]; 4] = [&[], &[text], &[b"1", text], &[b"1", text, b"2"]];
                for row in rows {
                    for header in [None, Some(names[0]), Some(names[1]), Some(names[2])] {
                        let [bare, here] = both::<T>(header, row);
                        assert_eq!(here, bare, "{header:?} {row:?}");
                    }
                }
            }
        }
        #[derive(Debug, Deserialize)]
        struct Has<T> {
            #[allow(dead_code)]
            b: T,
        }
        #[derive(Debug, Deserialize)]
        #[allow(dead_code)]
        #[serde(deny_unknown_fields)]
        struct Strict<T> {
            a: Option<u8>,
            #[serde(rename = "b")]
            other: Option<T>,
        }
        #[derive(Debug, Deserialize)]
        #[allow(dead_code)]
        struct Around<T> {
            a: i64,
            inside: Has<T>,
        }
        #[derive(Debug, Deserialize)]
        #[allow(dead_code)]
        struct New<T>(T);
        #[derive(Debug, Deserialize)]
        #[allow(dead_code)]
        struct Pair<T>(i64, T);
        #[derive(Debug, Deserialize)]
        struct Unit;
        #[derive(Debug, Deserialize)]
        #[allow(dead_code)]
        enum Kind {
            Card,
            #[serde(rename = "a")]
            New(i64),
            #[serde(rename = "1")]
            Two(i64, i64),
            #[serde(rename = "true")]
            Named {
                a: i64,
            },
        }
        fn everywhere<T: DeserializeOwned + fmt::Debug>() {
            same::<T>();
            same::<Option<T>>();
            same::<New<T>>();
            same::<Has<T>>();
            same::<Has<Option<New<T>>>>();
            same::<Strict<T>>();
            same::<Around<T>>();
            same::<(i64, T)>();
            same::<(i64, T, Option<T>, Option<T>)>();
            same::<(i64, (T, T))>();
            same::<Pair<T>>();
            same::<[T; 2]>();
            same::<Vec<T>>();
            same::<(u8, Vec<Option<T>>)>();
            same::<std::collections::BTreeMap<String, T>>();
            same::<Has<std::collections::BTreeMap<String, T>>>();
        }
        everywhere::<bool>();
        everywhere::<char>();
        everywhere::<(i8, i16)>();
        everywhere::<i32>();
        everywhere::<i64>();
        everywhere::<i128>();
        everywhere::<u8>();
        everywhere::<(u16, u32)>();
        everywhere::<u64>();
        everywhere::<u128>();
        everywhere::<f32>();
        everywhere::<f64>();
        everywhere::<String>();
        everywhere::<Box<str>>();
        everywhere::<std::ffi::CString>();
        everywhere::<PathBuf>();
        // These take no field, see the next test for a list of them.
        same::<Has<()>>();
        same::<(i64, Unit, i64)>();
        everywhere::<Kind>();
        everywhere::<de::IgnoredAny>();
        everywhere::<std::num::NonZeroI64>();
        everywhere::<std::net::IpAddr>();
    }

    /// The `csv` crate goes on with a list for as long as there is a field, and these leave it where it is. With one of
    /// them the program would never come back from the row.
    #[test]
    fn r26_a_list_of_values_that_take_no_field_is_an_error() {
        let row = ::csv::ByteRecord::from(vec!["1", "2"]);
        let read = row.deserialize::<Exact<(i64, Vec<()>)>>(None);
        let error = read.map(|Exact(row)| row.1.len()).unwrap_err();
        assert!(error.to_string().contains("would never end"), "{error}");
    }

    /// The longest row has nothing but delimiters and its end, so it has as many fields as bytes.
    #[test]
    fn r26_a_list_has_as_many_values_as_the_longest_row_has_fields() {
        for (read, is_good) in [(LONGEST - 2, true), (LONGEST - 1, false)] {
            let fields = de::value::SeqDeserializer::<_, de::value::Error>::new([1, 2].into_iter());
            let list = Vec::<i64>::deserialize(OnlyLists(Fields { fields, read }));
            assert_eq!(list.is_ok(), is_good, "{read} and two more: {list:?}");
        }
    }

    /// Gives what it has to a type that asks for a list.
    struct OnlyLists<A>(A);

    impl<'de, A: SeqAccess<'de>> Deserializer<'de> for OnlyLists<A> {
        type Error = A::Error;
        fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, A::Error> {
            visitor.visit_seq(self.0)
        }
        serde::forward_to_deserialize_any! {
            bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string bytes byte_buf option unit
            unit_struct newtype_struct seq tuple tuple_struct map struct enum identifier ignored_any
        }
    }

    /// A type that asks for any value gets another one than from the `csv` crate only if that one is not worth what the
    /// text says, or the text is a code. It is told so by what it gets, which this one writes down.
    #[test]
    fn r26_a_type_that_asks_for_any_value_gets_a_number_only_if_it_is_worth_the_same() {
        #[derive(Debug)]
        #[allow(dead_code)]
        struct Any(String);
        #[derive(Debug, Deserialize)]
        #[allow(dead_code)]
        struct Has {
            b: Any,
        }
        impl<'de> Deserialize<'de> for Any {
            fn deserialize<D: Deserializer<'de>>(from: D) -> Result<Self, D::Error> {
                from.deserialize_any(Seen)
            }
        }
        struct Seen;
        macro_rules! see {
            ($($method:ident($type:ty) $what:literal)*) => {$(
                fn $method<E: de::Error>(self, value: $type) -> Result<Any, E> {
                    Ok(Any(format!("{} {value:?}", $what)))
                }
            )*};
        }
        impl Visitor<'_> for Seen {
            type Value = Any;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("anything")
            }
            see! {
                visit_bool(bool) "bool" visit_u64(u64) "u64" visit_i64(i64) "i64" visit_u128(u128) "u128"
                visit_i128(i128) "i128" visit_f64(f64) "f64" visit_str(&str) "text" visit_bytes(&[u8]) "bytes"
            }
        }
        let as_text: [&[u8]; 13] = [
            b"+5",
            b"007",
            b"-007",
            b"00",
            b"-9223372036854775809",
            b"18446744073709551616",
            b"123456789012345678901234567",
            b"99999999999999.99",
            b"0.1234567890123456789",
            b"1e400",
            b"0e9999999999",
            b"nan",
            b"-inf",
        ];
        for text in texts() {
            let [bare, here] = both::<Has>(Some(&["b"]), &[text]);
            let expected = match std::str::from_utf8(text) {
                Ok("-0") => "f64 -0.0".to_string(),
                Ok(text) if as_text.contains(&text.as_bytes()) => format!("text {text:?}"),
                _ => {
                    assert_eq!(here, bare);
                    continue;
                }
            };
            assert_eq!(here, format!("{:?}", Ok::<_, ()>(Has { b: Any(expected) })));
        }
        // It is the same wherever a field can be, and an error has the same words.
        #[derive(Debug, Deserialize)]
        #[allow(dead_code)]
        struct New(Any);
        type Fields = (Any, Option<Any>, New, (Any, [Any; 1]), Vec<Any>);
        let [_, here] = both::<Fields>(None, &[b"007".as_slice(); 6]);
        assert_eq!(here.matches(r#"text \"007\""#).count(), 6, "{here}");
        type Named = std::collections::BTreeMap<String, Any>;
        let [_, here] = both::<Named>(Some(&["a", "b"]), &[b"007".as_slice(); 2]);
        assert_eq!(here.matches(r#"text \"007\""#).count(), 2, "{here}");
        let [bare, here] = both::<(Any, Any)>(None, &[b"1"]);
        assert_eq!(here, bare);
    }

    /// `rust_decimal` asks for any value, and so do the fields behind `flatten`.
    #[tokio::test]
    async fn r26_an_amount_is_the_one_in_the_file() {
        #[derive(Debug, Deserialize)]
        struct Rate {
            rate: f64,
        }
        #[derive(Debug, Deserialize)]
        struct Pay {
            amount: rust_decimal::Decimal,
            #[serde(flatten)]
            rate: Rate,
            #[serde(flatten)]
            rest: std::collections::BTreeMap<String, Value>,
        }
        for (amount, read) in [
            ("99999999999999.99", "99999999999999.99"),
            ("12345678901234567.89", "12345678901234567.89"),
            ("-0.1234567890123456789", "-0.1234567890123456789"),
            ("12345678901234567890123456", "12345678901234567890123456"),
            ("1.10", "1.1"),
            ("1e3", "1000"),
            ("1.2345678901234567891e5", "123456.78901234567891"),
        ] {
            let text = format!("amount,rate,zip,n\n{amount},1.10,01234,7\n");
            let file = file("amounts", text);
            let mut reader = csv::<Pay>(&file).open(None).await.unwrap();
            let pay = reader.next().await.unwrap().unwrap().0.unwrap();
            assert_eq!(pay.amount.to_string(), read);
            assert_eq!(pay.rate.rate, 1.1);
            assert_eq!(json!(pay.rest), json!({ "zip": "01234", "n": 7 }));
        }
    }

    /// The number between .12 and .13 has two texts that are as near to it, and none of them must become the other.
    #[test]
    fn r26_an_amount_between_two_numbers_is_the_one_in_the_file() {
        type Both = (rust_decimal::Decimal, Value);
        for whole in ["99999999999999", "80000000102947", "906612799941999"] {
            for cents in 0..100 {
                let text = format!("{whole}.{cents:02}");
                let row = ::csv::ByteRecord::from(vec![&text; 2]);
                let Exact((amount, value)) = row.deserialize::<Exact<Both>>(None).unwrap();
                let read = value.as_str().map_or(value.to_string(), String::from);
                for read in [read, amount.to_string()] {
                    assert_eq!(worth(&read), worth(&text), "{text} became {read}");
                }
            }
        }
    }

    /// Such a type cannot take the text, and must not get another number instead.
    #[test]
    fn r26_a_number_behind_flatten_is_the_one_in_the_file_or_the_row_is_bad() {
        #[derive(Debug, Deserialize)]
        struct Inside {
            count: i64,
            rate: f64,
        }
        #[derive(Debug, Deserialize)]
        struct Outside {
            #[serde(flatten)]
            inside: Inside,
        }
        let names = ::csv::ByteRecord::from(vec!["count", "rate"]);
        for (count, rate, expected) in [
            ("5", "1.10", Some(1.1)),
            ("007", "1.10", None),
            ("+5", "1.10", None),
            ("5", "12345678901234567.89", None),
            // It cannot tell a whole number from one that is meant for an `i64`, and serde makes an `f64` of that.
            ("5", "9007199254740993", Some(9_007_199_254_740_992.0)),
        ] {
            let row = ::csv::ByteRecord::from(vec![count, rate]);
            match row.deserialize::<Exact<Outside>>(Some(&names)) {
                Ok(Exact(Outside { inside })) => {
                    assert_eq!((inside.count, Some(inside.rate)), (5, expected));
                }
                Err(error) => assert_eq!(expected, None, "{error}"),
            }
        }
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
