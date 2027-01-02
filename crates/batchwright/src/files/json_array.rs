//! Files that are one large JSON array.

use super::json::{parse, what_is_wrong};
use super::{Buffer, LONGEST, Opened, SourceFile, every_format};
use crate::error::Result;
use crate::source::{Reader, Record, Source};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::fmt;
use std::marker::PhantomData;
use std::path::Path;

/// Reads the elements of a file that is one JSON array, one after the other. So the file can be larger than the memory.
///
/// ```no_run
/// # use batchwright::{Cx, Result, json_array};
/// #[derive(serde::Deserialize)]
/// struct Order { id: i64, amount: i64 }
///
/// # async fn job(cx: Cx<()>) -> Result<()> {
/// // [{"id": 1, "amount": 100},
/// //  {"id": 2, "amount": 250}]
/// let orders = cx.step("load").read(json_array::<Order>("orders.json"));
/// # orders.write(async |_, _| Ok(())).await?;
/// # Ok(()) }
/// ```
///
/// - The file begins with the `[` of the array and ends with its `]`. Anything else around it ends the step, and so does a file
///   without the `]`, because it was most likely cut off. An empty file is no array. One without elements is `[]`.
/// - An element can be any value, also a list or an object with others in it, on one line or on many. One that is no JSON, or
///   does not fit the type, is a bad item, and goes on to the next comma that is in no brackets and no quotes.
/// - If a bracket is closed by one of another kind, or a quote is never closed, nobody can tell where the next element begins. So
///   that ends the step.
/// - A field that the type does not know is left out without a word, and one that is missing is `None` for an `Option`. With
///   `#[serde(deny_unknown_fields)]` such an element is a bad item.
/// - A type that asks for any value, such as `rust_decimal::Decimal` and what is behind `#[serde(flatten)]`, gets a number only if
///   an `f64` is worth exactly what the file says, and else the text of it. So every amount that a `Decimal` can hold is the same. In
///   a `serde_json::Value` such a number is a text.
/// - An element can have up to 64 MiB. A longer one ends the step.
/// - A start that goes on does not read what comes before its place, however large the file is. But it cannot be read in
///   pieces. If you can choose the format, [`json_lines`](crate::json_lines) can.
/// - It has to be a file, and no standard input or pipe. It has to be whole when the step begins, and stay as it is. If it is
///   another one when a later start goes on, the step fails.
///
/// A start reads all of the file once before the first element, to know its content, unless it goes
/// [`by_time`](JsonArray::by_time). The path does not matter, a copy is the same file.
#[doc(alias = "JsonItemReader")]
pub fn json_array<T>(path: impl AsRef<Path>) -> JsonArray<T> {
    let file = SourceFile::new(path.as_ref(), "file");
    JsonArray {
        settings: Settings { file },
        item: PhantomData,
    }
}

/// Made by [`json_array`].
#[must_use = "nothing is read until a step gets it with `read`"]
pub struct JsonArray<T> {
    settings: Settings,
    item: PhantomData<fn() -> T>,
}

#[derive(Debug, Clone)]
struct Settings {
    file: SourceFile,
}

impl<T> fmt::Debug for JsonArray<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.settings.fmt(f)
    }
}

impl<T> Clone for JsonArray<T> {
    fn clone(&self) -> Self {
        JsonArray {
            settings: self.settings.clone(),
            item: PhantomData,
        }
    }
}

impl<T> JsonArray<T> {
    /// How the bytes of an element become text, for a file that is not UTF-8. After an error the element is a bad item, whatever
    /// the error looks like, unless it is marked: [`fatal`](crate::fatal) ends the step, and after [`passing`](crate::passing) the
    /// element is read once more.
    ///
    /// The file is taken apart before that. So this is for encodings in which brackets, quotes, commas and the backslash are the same
    /// single bytes as in ASCII, such as EUC-KR, CP949 and Latin-1. UTF-16 is none of them. In Shift JIS and GBK the second half of a
    /// letter can look like a bracket or a backslash, so they do not work here. They do with [`json_lines`](crate::json_lines).
    ///
    /// ```
    /// # use batchwright::json_array;
    /// # #[derive(serde::Deserialize)] struct Order { id: i64 }
    /// // In Latin-1 each byte is the letter with this number.
    /// let orders = json_array::<Order>("orders.json")
    ///     .decode(|bytes| Ok(bytes.iter().map(|byte| char::from(*byte)).collect()));
    /// ```
    pub fn decode(mut self, decode: fn(&[u8]) -> Result<String>) -> Self {
        self.settings.file.decode = Some(decode);
        self
    }
}

every_format!(
    JsonArray<T>,
    "json_array",
    "json_array::<Order>(\"orders.json.gz\")"
);

/// The number of an element, and where it ends. This is the position in a JSON array.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct JsonArrayPosition {
    element: u64,
    next: u64,
}

impl JsonArrayPosition {
    /// The number of the element in the array. The first one is 0, as in `jq '.[0]' orders.json`.
    pub fn element(&self) -> u64 {
        self.element
    }
}

/// Reads a [`JsonArray`].
pub struct JsonArrayReader<T> {
    opened: Opened,
    text: Buffer,
    /// The element that comes next.
    element: u64,
    at: At,
    item: PhantomData<fn() -> T>,
}

/// To where a reader has come.
#[derive(Debug, Clone, Copy, PartialEq)]
enum At {
    /// The array begins here.
    Begin,
    /// An element has ended, and a comma or the end of the array comes next.
    Behind,
    /// The array was closed.
    End,
}

impl<T> fmt::Debug for JsonArrayReader<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JsonArrayReader")
            .field("element", &self.element)
            .field("byte", &self.text.place)
            .finish_non_exhaustive()
    }
}

impl<T: DeserializeOwned + Send> Source for JsonArray<T> {
    type Item = T;
    type Position = JsonArrayPosition;
    type Reader = JsonArrayReader<T>;
    // It has nothing but whole numbers, and each element ends behind the one before it.
    const EXACT: bool = true;
    const SURE: bool = true;

    async fn describe(&self) -> Result<Value> {
        self.settings.file.describe().await
    }

    fn settings(&self) -> Value {
        self.settings
            .file
            .settings(json!({ "format": "json_array" }))
    }

    async fn open(&self, after: Option<JsonArrayPosition>) -> Result<JsonArrayReader<T>> {
        let file = &self.settings.file;
        let (opened, mut text) = (Opened::new(file), file.open()?);
        let (element, place, at) = match after {
            Some(JsonArrayPosition { element, next }) => (element + 1, next, At::Behind),
            None => (0, file.skip_lines(&mut text, 0)?, At::Begin),
        };
        Ok(JsonArrayReader {
            opened,
            text: Buffer::new(file, text, place).await?,
            element,
            at,
            item: PhantomData,
        })
    }
}

/// Why no element comes.
enum Stop {
    /// Because the array is over.
    End,
    /// Because of an error in the file, after which nobody can go on.
    Because(String),
    Io(std::io::Error),
}

impl From<std::io::Error> for Stop {
    fn from(error: std::io::Error) -> Self {
        Stop::Io(error)
    }
}

const NOT_CLOSED: &str = "the array is not closed with `]` where the file ends. Was it cut off?";

impl<T> JsonArrayReader<T> {
    /// The next byte that is no space, if there is one. Everything before it is used then.
    fn token(&mut self) -> Result<Option<u8>, Stop> {
        loop {
            let rest = self.text.rest();
            let spaces = rest.iter().take_while(|byte| is_space(**byte)).count();
            let token = rest.get(spaces).copied();
            self.text.pass(spaces);
            if token.is_some() || self.text.is_over {
                return Ok(token);
            }
            self.text.fill()?;
        }
    }

    /// Goes to the beginning of the next element.
    fn go_on(&mut self) -> Result<(), Stop> {
        match self.at {
            At::End => return Err(Stop::End),
            At::Begin => {
                self.begin()?;
                if self.token()? == Some(b']') {
                    return self.end();
                }
            }
            At::Behind => match self.token()? {
                Some(b',') => self.text.pass(1),
                Some(b']') => return self.end(),
                Some(_) => {
                    return Err(Stop::Because(format!(
                        "an element has ended in front of byte {}, and no comma comes after it",
                        self.text.place
                    )));
                }
                None => {}
            },
        }
        match self.token()? {
            Some(_) => Ok(()),
            None => Err(Stop::Because(NOT_CLOSED.into())),
        }
    }

    /// Goes behind the bracket with which the array begins.
    fn begin(&mut self) -> Result<(), Stop> {
        match self.token()? {
            Some(b'[') => {
                self.text.pass(1);
                Ok(())
            }
            Some(other) => Err(Stop::Because(format!(
                "it is no JSON array, because it does not begin with `[` but with `{}`",
                other.escape_ascii()
            ))),
            None => {
                let what = "it is empty, and no JSON array. One without elements is `[]`";
                Err(Stop::Because(what.into()))
            }
        }
    }

    /// The array is closed here, and nothing but spaces can come after that.
    fn end(&mut self) -> Result<(), Stop> {
        self.text.pass(1);
        if self.token()?.is_some() {
            return Err(Stop::Because(format!(
                "something comes behind the end of the array, at byte {}",
                self.text.place
            )));
        }
        self.at = At::End;
        Err(Stop::End)
    }

    /// How many bytes the element has that begins here. It goes on to the next comma or to the end of the array, and both can also be
    /// inside of its brackets and quotes.
    fn size(&mut self) -> Result<usize, Stop> {
        // What closes the brackets that are still open.
        let mut open = vec![];
        let mut is_quoted = false;
        // How many bytes were looked at, and how many there are without the spaces at the end.
        let (mut seen, mut size) = (0, 0);
        loop {
            let rest = self.text.rest();
            while let Some(byte) = rest.get(seen) {
                seen += 1;
                match byte {
                    b'"' => is_quoted = !is_quoted,
                    // Whatever comes behind it is a part of the string.
                    b'\\' if is_quoted => seen += 1,
                    _ if is_quoted => {}
                    b'[' => open.push(b']'),
                    b'{' => open.push(b'}'),
                    b',' | b']' if open.is_empty() => return Ok(size),
                    b']' | b'}' => {
                        if open.pop().is_some_and(|end| end != *byte) {
                            let place = self.text.place + seen as u64 - 1;
                            return Err(self.lost(&format!(
                                "has a bracket that is closed by one of another kind, at byte {place}"
                            )));
                        }
                    }
                    byte if is_space(*byte) => continue,
                    _ => {}
                }
                size = seen;
            }
            if self.text.is_over {
                return Err(match is_quoted || !open.is_empty() {
                    true => self.lost("has a quote or a bracket that is not closed where the file ends. Was it cut off?"),
                    false => Stop::Because(NOT_CLOSED.into()),
                });
            }
            if seen as u64 > LONGEST {
                let mib = LONGEST >> 20;
                return Err(self.lost(&format!(
                    "has more than {mib} MiB. Is a quote or a bracket not closed?"
                )));
            }
            self.text.fill()?;
        }
    }

    /// An error in the element that begins here. Nobody can tell where the next one begins.
    fn lost(&self, what: &str) -> Stop {
        let (element, place) = (self.element, self.text.place);
        Stop::Because(format!(
            "the element {element}, which begins at byte {place}, {what}"
        ))
    }
}

/// What JSON takes for a space.
fn is_space(byte: u8) -> bool {
    matches!(byte, b' ' | b'\t' | b'\n' | b'\r')
}

impl<T: DeserializeOwned + Send> Reader for JsonArrayReader<T> {
    type Item = T;
    type Position = JsonArrayPosition;

    async fn next(&mut self) -> Result<Option<Record<T, JsonArrayPosition>>> {
        self.opened.goes_on()?;
        let size = match self.go_on().and_then(|()| self.size()) {
            Ok(size) => Ok(Some(size)),
            Err(Stop::End) => Ok(None),
            Err(Stop::Because(what)) => Err(self.opened.file.error("read", what).into()),
            Err(Stop::Io(e)) => Err(self.opened.file.error("read", e).into()),
        };
        let seen = self.text.file.seen();
        if self.opened.can_differ(&size, seen) && self.opened.differs().await {
            return Ok(None);
        }
        let Some(size) = size? else {
            return Ok(None);
        };
        let file = &self.opened.file;
        let (element, text) = (self.element, &self.text.rest()[..size]);
        let place = || format!("element {element}");
        let item = match file.decoded(text, place) {
            Ok(Some(text)) => read(text.as_bytes(), element),
            Ok(None) => read(text, element),
            Err(e) => Err(e),
        };
        let item = item.map_err(|e| file.bad_record(text, e));
        self.text.pass(size);
        (self.element, self.at) = (element + 1, At::Behind);
        let next = self.text.place;
        Ok(Some((item, JsonArrayPosition { element, next })))
    }

    async fn saved(&mut self, position: &JsonArrayPosition) -> Result<()> {
        self.text.file.saved(position.next);
        Ok(())
    }
}

/// The value of an element. An error says where in the element it is, because nobody has counted the lines of the file.
fn read<T: DeserializeOwned>(text: &[u8], element: u64) -> Result<T> {
    parse(text).map_err(|e| {
        let place = match (e.line(), e.column()) {
            (0, _) => String::new(),
            (1, column) => format!(", column {column}"),
            (line, column) => format!(", line {line} and column {column} of it"),
        };
        format!("element {element}{place}: {}", what_is_wrong(&e)).into()
    })
}
