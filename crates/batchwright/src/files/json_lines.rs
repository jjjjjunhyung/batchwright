//! Files with one JSON value on each line.

use super::json::{parse, what_is_wrong};
use super::lines::{LinePosition, Settings, TextLines, skips_lines};
use super::pieces::{Piece, in_pieces};
use super::{SourceFile, every_format};
use crate::error::Result;
use crate::json::check;
use crate::source::{Reader, Record, Source};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::fmt;
use std::marker::PhantomData;
use std::path::Path;

/// Reads a file with one JSON value on each line, as it is known under the names JSON Lines and NDJSON.
///
/// ```no_run
/// # use batchwright::{Cx, Result, json_lines};
/// #[derive(serde::Deserialize)]
/// struct Order { id: i64, amount: i64 }
///
/// # async fn job(cx: Cx<()>) -> Result<()> {
/// // {"id": 1, "amount": 100}
/// // {"id": 2, "amount": 250}
/// let orders = cx.step("load").read(json_lines::<Order>("orders.jsonl"));
/// # orders.write(async |_, _| Ok(())).await?;
/// # Ok(()) }
/// ```
///
/// - Each value is on a line of its own, and has no line end in it. For a file with one large list see
///   [`json_array`](crate::json_array). A line ends with `\n`, `\r\n` or `\r`, and the last one does not need an end. Lines
///   without anything in them are left out.
/// - A line that is no JSON, or does not fit the type, is a bad item. If the file was cut off in the middle of its last
///   line, that one is bad as well.
/// - A field that the type does not know is left out without a word, and one that is missing is `None` for an `Option`. With
///   `#[serde(deny_unknown_fields)]` such a line is a bad item.
/// - A type that asks for any value, such as `rust_decimal::Decimal` and what is behind `#[serde(flatten)]`, gets a number only if
///   an `f64` is worth exactly what the file says, and else the text of it. So every amount that a `Decimal` can hold is the same. In
///   a `serde_json::Value` such a number is a text.
/// - A line can have up to 64 MiB. A longer one ends the step.
/// - It has to be a file, and no standard input or pipe. It has to be whole when the step begins, and stay as it is. If it is
///   another one when a later start goes on, the step fails.
///
/// A start reads all of the file once before the first line, to know its content, unless it goes [`by_time`](JsonLines::by_time).
/// The path does not matter, a copy is the same file.
#[doc(alias("jsonl", "ndjson"))]
pub fn json_lines<T>(path: impl AsRef<Path>) -> JsonLines<T> {
    JsonLines {
        settings: Settings::new(path.as_ref()),
        item: PhantomData,
    }
}

/// Made by [`json_lines`].
#[must_use = "nothing is read until a step gets it with `read`"]
pub struct JsonLines<T> {
    settings: Settings,
    item: PhantomData<fn() -> T>,
}

impl<T> fmt::Debug for JsonLines<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.settings.fmt(f)
    }
}

impl<T> Clone for JsonLines<T> {
    fn clone(&self) -> Self {
        JsonLines {
            settings: self.settings.clone(),
            item: PhantomData,
        }
    }
}

impl<T> JsonLines<T> {
    /// How the bytes of a line become text, for a file that is not UTF-8. After an error the line is a bad item, whatever the
    /// error looks like, unless it is marked: [`fatal`](crate::fatal) ends the step, and after [`passing`](crate::passing) the line
    /// is read once more.
    ///
    /// The lines are found before that. So this is for encodings in which a line end is the same single byte as in ASCII, such as
    /// EUC-KR, CP949, Shift JIS, GBK and Latin-1. UTF-16 is none of them.
    ///
    /// ```
    /// # use batchwright::json_lines;
    /// # #[derive(serde::Deserialize)] struct Order { id: i64 }
    /// // In Latin-1 each byte is the letter with this number.
    /// let orders = json_lines::<Order>("orders.jsonl")
    ///     .decode(|bytes| Ok(bytes.iter().map(|byte| char::from(*byte)).collect()));
    /// ```
    pub fn decode(mut self, decode: fn(&[u8]) -> Result<String>) -> Self {
        self.settings.file.decode = Some(decode);
        self
    }

    fn described(&self) -> Value {
        self.settings.described(json!({ "format": "json_lines" }))
    }

    async fn cut(&self, pieces: usize) -> Result<Vec<Piece>> {
        let cut = self
            .settings
            .cut(pieces, self.described(), |line| !is_blank(line));
        cut.await
    }
}

every_format!(
    JsonLines<T>,
    "json_lines",
    "json_lines::<Order>(\"orders.jsonl.gz\")"
);
in_pieces!(
    JsonLines<T>,
    "json_lines",
    "json_lines::<Order>(\"orders.jsonl\")"
);
skips_lines!(
    JsonLines<T>,
    "json_lines",
    "json_lines::<Order>(\"orders.jsonl\")"
);

/// Whether nothing is on this line. A line end cannot be there.
fn is_blank(line: &[u8]) -> bool {
    line.iter().all(|byte| matches!(byte, b' ' | b'\t'))
}

/// Reads [`JsonLines`].
pub struct JsonLinesReader<T> {
    file: SourceFile,
    lines: TextLines,
    item: PhantomData<fn() -> T>,
}

impl<T> fmt::Debug for JsonLinesReader<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JsonLinesReader")
            .field("lines", &self.lines)
            .finish_non_exhaustive()
    }
}

impl<T: DeserializeOwned + Send> Source for JsonLines<T> {
    type Item = T;
    type Position = LinePosition;
    type Reader = JsonLinesReader<T>;
    // It has nothing but whole numbers, and each line ends behind the one before it.
    const EXACT: bool = true;
    const SURE: bool = true;

    async fn describe(&self) -> Result<Value> {
        self.settings.file.describe().await
    }

    fn settings(&self) -> Value {
        self.described()
    }

    async fn open(&self, after: Option<LinePosition>) -> Result<JsonLinesReader<T>> {
        let lines = TextLines::open(&self.settings, &self.described(), after).await?;
        Ok(JsonLinesReader {
            file: self.settings.file.clone(),
            lines,
            item: PhantomData,
        })
    }
}

impl<T: DeserializeOwned + Send> Reader for JsonLinesReader<T> {
    type Item = T;
    type Position = LinePosition;

    async fn next(&mut self) -> Result<Option<Record<T, LinePosition>>> {
        let (at, line) = loop {
            match self.lines.next().await? {
                Some((_, line)) if is_blank(line) => {}
                Some(next) => break next,
                None => return Ok(None),
            }
        };
        let place = || format!("line {}", at.line());
        let item = match self.file.decoded(line, place) {
            Ok(Some(text)) => read(text.as_bytes(), place),
            Ok(None) => read(line, place),
            Err(e) => Err(e),
        };
        Ok(Some((item.map_err(|e| self.file.bad_record(line, e)), at)))
    }

    async fn saved(&mut self, position: &LinePosition) -> Result<()> {
        self.lines.saved(position);
        Ok(())
    }
}

/// The value on a line. An error says where on the line it is, and not on which line of the value.
fn read<T: DeserializeOwned>(line: &[u8], place: impl Fn() -> String) -> Result<T> {
    parse(line).map_err(|e| {
        let column = match e.column() {
            0 => String::new(),
            column => format!(", column {column}"),
        };
        format!("{}{column}: {}", place(), what_is_wrong(&e)).into()
    })
}

/// The bytes of one record for a file that [`json_lines`] reads, with its line end.
///
/// ```
/// # use batchwright::json_line;
/// #[derive(serde::Serialize)]
/// struct Order { id: i64, name: String }
///
/// let order = Order { id: 7, name: "the \"big\" one".into() };
/// assert_eq!(json_line(&order)?, b"{\"id\":7,\"name\":\"the \\\"big\\\" one\"}\n");
/// # Ok::<_, batchwright::BoxError>(())
/// ```
///
/// What it writes, `json_lines` reads back as the same value. So it is an error if JSON has no way to write the value: a
/// number that is infinite or none, or more than 100 levels of lists and objects.
#[doc(alias("JsonLineAggregator", "jsonl", "ndjson", "serialize"))]
pub fn json_line<T: Serialize>(record: &T) -> Result<Vec<u8>> {
    check(record)?;
    let mut line = serde_json::to_vec(record)?;
    line.push(b'\n');
    Ok(line)
}
