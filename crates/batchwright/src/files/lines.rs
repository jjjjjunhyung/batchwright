//! Text files with one record on each line.

use super::pieces::{Cut, Cutting, Piece, in_pieces};
use super::{Buffer, LONGEST, Opened, SourceFile, before, every_format};
use crate::error::Result;
use crate::source::{Reader, Record, Source};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::fmt;
use std::ops::Range;
use std::path::Path;

/// The functions of a source that has one record on each line. `$file` is an example of one.
macro_rules! skips_lines {
    ($name:ident$(<$of:ident>)?, $function:literal, $file:literal) => {
        impl$(<$of>)? $name$(<$of>)? {
            /// Leaves out so many lines at the top of the file, such as a title. They still count for the numbers of the lines below.
            /// Here a line ends with a `\n`. A file that does not have as many is refused, and so is one with a `\r` in these lines
            /// that has no `\n` right behind it, because that could be the end of a line as well.
            ///
            /// ```
            #[doc = concat!("# use batchwright::", $function, ";")]
            /// # #[derive(serde::Deserialize)] struct Order { id: i64 }
            /// // The first line says when the file was made, and the second one is empty.
            #[doc = concat!("let file = ", $file, ".skip_lines(2);")]
            /// ```
            pub fn skip_lines(mut self, lines: u64) -> Self {
                self.settings.skip = lines;
                self
            }
        }
    };
}
pub(super) use skips_lines;

/// Reads the lines of a text file, each as a `String`.
///
/// ```no_run
/// # use batchwright::{Cx, Result, lines};
/// # async fn job(cx: Cx<()>) -> Result<()> {
/// let words = cx.step("words").read(lines("access.log")).map(async |line| {
///     let words: Vec<String> = line.split_whitespace().map(String::from).collect();
///     match words.len() {
///         4 => Ok(words),
///         _ => Err("this is no line of the log".into()), // it is set aside, up to `max_rejects`
///     }
/// });
/// # words.write(async |_, _| Ok(())).await?;
/// # Ok(()) }
/// ```
///
/// - For records that are written as JSON there is [`json_lines`](crate::json_lines), for columns with a delimiter
///   [`csv`](fn@crate::csv), and for columns of a fixed width `fixed_width`.
/// - A line ends with `\n`, `\r\n` or `\r`, and its end is not part of the text. The last one does not need an end. An empty line
///   is a line like any other, and its text is empty.
/// - It has to be UTF-8, unless [`decode`](Lines::decode) says something else. A line that is not is a bad item. A byte order mark at
///   the beginning of the file is left out.
/// - A line can have up to 64 MiB. A longer one ends the step.
/// - It has to be a file, and no standard input or pipe. It has to be whole when the step begins, and stay as it is. If it is
///   another one when a later start goes on, the step fails.
///
/// A start reads all of the file once before the first line, to know its content, unless it goes [`by_time`](Lines::by_time). The
/// path does not matter, a copy is the same file.
#[doc(alias("FlatFileItemReader", "text"))]
pub fn lines(path: impl AsRef<Path>) -> Lines {
    let settings = Settings::new(path.as_ref());
    Lines { settings }
}

/// Made by [`lines`].
#[derive(Clone)]
#[must_use = "nothing is read until a step gets it with `read`"]
pub struct Lines {
    settings: Settings,
}

impl fmt::Debug for Lines {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.settings.fmt(f)
    }
}

impl Lines {
    /// How the bytes of a line become text, for a file that is not UTF-8. After an error the line is a bad item, whatever the
    /// error looks like, unless it is marked: [`fatal`](crate::fatal) ends the step, and after [`passing`](crate::passing) the line
    /// is read once more.
    ///
    /// The lines are found before that. So this is for encodings in which a line end is the same single byte as in ASCII, such as
    /// EUC-KR, CP949, Shift JIS, GBK and Latin-1. UTF-16 is none of them.
    ///
    /// ```
    /// # use batchwright::lines;
    /// // In Latin-1 each byte is the letter with this number.
    /// let lines = lines("access.log").decode(|bytes| Ok(bytes.iter().map(|byte| char::from(*byte)).collect()));
    /// ```
    pub fn decode(mut self, decode: fn(&[u8]) -> Result<String>) -> Self {
        self.settings.file.decode = Some(decode);
        self
    }

    fn described(&self) -> Value {
        self.settings.described(json!({ "format": "lines" }))
    }

    async fn cut(&self, pieces: usize) -> Result<Vec<Piece>> {
        // Each line is a record.
        self.settings.cut(pieces, self.described(), |_| true).await
    }
}

every_format!(Lines, "lines", "lines(\"access.log.gz\")");
in_pieces!(Lines, "lines", "lines(\"access.log\")");
skips_lines!(Lines, "lines", "lines(\"access.log\")");

/// What the formats with one record on each line have in common.
#[derive(Debug, Clone)]
pub(super) struct Settings {
    pub(super) file: SourceFile,
    pub(super) skip: u64,
}

impl Settings {
    pub(super) fn new(path: &Path) -> Self {
        let file = SourceFile::new(path, "file");
        Settings { file, skip: 0 }
    }

    /// How the file is read. `of_format` is an object with the name of the format, and with what only that has.
    pub(super) fn described(&self, mut of_format: Value) -> Value {
        of_format["skip_lines"] = self.skip.into();
        self.file.settings(of_format)
    }

    /// Cuts the file into pieces. `is_record` says whether a line is a record, or is left out.
    pub(super) async fn cut(
        &self,
        pieces: usize,
        described: Value,
        is_record: fn(&[u8]) -> bool,
    ) -> Result<Vec<Piece>> {
        let mut cutting = Cutting::new(&self.file, pieces).await?;
        let mut lines = TextLines::open(self, &described, None).await?;
        while cutting.goes_on().await {
            let Some((at, line)) = lines.next().await? else {
                break;
            };
            if is_record(line) {
                cutting.add(at.next.into());
            }
        }
        cutting.end(described).await
    }
}

/// The number of a line, and where the next one begins. This is the position in a file that has one record on each line.
///
/// ```no_run
/// # use batchwright::{Cx, Result, lines};
/// # async fn job(cx: Cx<()>) -> Result<()> {
/// let names = cx.step("names").read(lines("names.txt")).with_position();
/// names.map(async |(name, at)| Ok((at.line(), name))).write(async |tx, names| {
///     // insert into names (line, name) ...
///     # let _ = (tx, names);
///     Ok(())
/// }).await?;
/// # Ok(()) }
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct LinePosition {
    line: u64,
    next: Place,
}

impl LinePosition {
    /// The number of the line in the file. The first one is 1.
    pub fn line(&self) -> u64 {
        self.line
    }
}

/// Bytes are counted from 0, and lines from 1.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub(super) struct Place {
    byte: u64,
    line: u64,
}

impl From<Place> for Cut {
    fn from(Place { byte, line }: Place) -> Self {
        let record = None;
        Cut { byte, line, record }
    }
}

/// Reads a file line by line.
pub(super) struct TextLines {
    opened: Opened,
    text: Buffer,
    /// The line that comes next.
    line: u64,
    newline: Next,
    other: Next,
    /// Where the piece ends that is read.
    until: Option<u64>,
}

impl fmt::Debug for TextLines {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TextLines")
            .field("line", &self.line)
            .field("byte", &self.text.place)
            .finish_non_exhaustive()
    }
}

impl TextLines {
    pub(super) async fn open(
        settings: &Settings,
        described: &Value,
        after: Option<LinePosition>,
    ) -> Result<Self> {
        settings.file.check_piece(described).await?;
        let (opened, mut file) = (Opened::new(&settings.file), settings.file.open()?);
        let piece = settings.file.piece.as_deref();
        let begin = match (after, piece.and_then(|piece| piece.from)) {
            (Some(after), _) => after.next,
            (None, Some(Cut { byte, line, .. })) => Place { byte, line },
            (None, None) => Place {
                byte: settings.file.skip_lines(&mut file, settings.skip)?,
                line: settings.skip + 1,
            },
        };
        Ok(TextLines {
            opened,
            text: Buffer::new(&settings.file, file, begin.byte).await?,
            line: begin.line,
            newline: Next::new(b'\n'),
            other: Next::new(b'\r'),
            until: piece.and_then(|piece| piece.to).map(|to| to.byte),
        })
    }

    /// The next line without its end, and its position.
    pub(super) async fn next(&mut self) -> Result<Option<(LinePosition, &[u8])>> {
        self.opened.goes_on()?;
        let (next, seen) = (self.find(), self.text.file.seen());
        if self.opened.can_differ(&next, seen) && self.opened.differs().await {
            return Ok(None);
        }
        Ok(next?.map(|(at, line)| (at, &self.text.bytes[line])))
    }

    /// Where its text is in the buffer.
    fn find(&mut self) -> Result<Option<(LinePosition, Range<usize>)>> {
        let line = self.line;
        if self.until.is_some_and(|until| self.text.place >= until) {
            return Ok(None);
        }
        let (size, end) = loop {
            if let Some(ends) = self.ends()? {
                break ends;
            }
            if self.text.is_over {
                return Ok(None);
            }
            if self.text.rest().len() as u64 > LONGEST {
                let what = format!("line {line} has more than {} MiB", LONGEST >> 20);
                return Err(self.opened.file.error("read", what).into());
            }
            let read = self.text.fill();
            read.map_err(|e| self.opened.file.error("read", e))?;
        };
        let begin = self.text.rest.start;
        self.text.pass(size + end);
        self.newline.pass(size + end);
        self.other.pass(size + end);
        self.line += 1;
        let next = Place {
            byte: self.text.place,
            line: self.line,
        };
        Ok(Some((LinePosition { line, next }, begin..begin + size)))
    }

    /// How many bytes the next line has, and how many its end. `None` if nobody can tell before more was read.
    fn ends(&mut self) -> std::io::Result<Option<(usize, usize)>> {
        let rest = self.text.rest();
        let newline = self.newline.find(rest)?;
        let line = &rest[..newline.unwrap_or(rest.len())];
        Ok(match (self.other.find(line)?, newline) {
            (Some(at), Some(newline)) if at + 1 == newline => Some((at, 2)),
            (Some(at), _) if at + 1 < rest.len() || self.text.is_over => Some((at, 1)),
            // A `\n` can come behind it.
            (Some(_), _) => None,
            (None, Some(newline)) => Some((newline, 1)),
            (None, None) => (self.text.is_over && !rest.is_empty()).then_some((rest.len(), 0)),
        })
    }

    pub(super) fn saved(&self, position: &LinePosition) {
        self.text.file.saved(position.next.byte);
    }
}

/// Finds the next byte of this kind in what was read and is not used yet. Looks at nothing twice.
struct Next {
    byte: u8,
    /// Where it is, or how much was looked at.
    at: usize,
    is_there: bool,
}

impl Next {
    fn new(byte: u8) -> Self {
        let (at, is_there) = (0, false);
        Next { byte, at, is_there }
    }

    fn find(&mut self, rest: &[u8]) -> std::io::Result<Option<usize>> {
        if !self.is_there {
            self.at += before(&rest[self.at..], self.byte)?;
            self.is_there = self.at < rest.len();
        }
        Ok(self.is_there.then_some(self.at))
    }

    /// So many more bytes are used.
    fn pass(&mut self, bytes: usize) {
        match self.at.checked_sub(bytes) {
            Some(at) => self.at = at,
            None => (self.at, self.is_there) = (0, false),
        }
    }
}

/// Reads [`Lines`].
#[derive(Debug)]
pub struct LinesReader {
    file: SourceFile,
    lines: TextLines,
}

impl Source for Lines {
    type Item = String;
    type Position = LinePosition;
    type Reader = LinesReader;
    // It has nothing but whole numbers, and each line ends behind the one before it.
    const EXACT: bool = true;
    const SURE: bool = true;

    async fn describe(&self) -> Result<Value> {
        self.settings.file.describe().await
    }

    fn settings(&self) -> Value {
        self.described()
    }

    async fn open(&self, after: Option<LinePosition>) -> Result<LinesReader> {
        let lines = TextLines::open(&self.settings, &self.described(), after).await?;
        let file = self.settings.file.clone();
        Ok(LinesReader { file, lines })
    }
}

impl Reader for LinesReader {
    type Item = String;
    type Position = LinePosition;

    async fn next(&mut self) -> Result<Option<Record<String, LinePosition>>> {
        let Some((at, line)) = self.lines.next().await? else {
            return Ok(None);
        };
        let text = self.file.text(line, || format!("line {}", at.line));
        Ok(Some((text.map_err(|e| self.file.bad_record(line, e)), at)))
    }

    async fn saved(&mut self, position: &LinePosition) -> Result<()> {
        self.lines.saved(position);
        Ok(())
    }
}
