//! Text files whose columns have a fixed width.

use super::csv::{Exact, Fields, compare, fields_of};
use super::lines::{LinePosition, Settings, TextLines, skips_lines};
use super::pieces::{Piece, in_pieces};
use super::{SourceFile, every_format};
use crate::error::{Error, ErrorKind, Result};
use crate::log::info;
use crate::source::{Reader, Record, Source};
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use std::fmt;
use std::marker::PhantomData;
use std::path::Path;
use std::sync::Arc;

/// Reads a file whose lines have columns of a fixed width, such as those of banks.
///
/// ```no_run
/// # use batchwright::{Cx, Result, fixed_width};
/// #[derive(serde::Deserialize)]
/// struct Payment { id: i64, name: String, amount: i64 }
///
/// # async fn job(cx: Cx<()>) -> Result<()> {
/// // 00000001Smith             100
/// // 00000002Jones             250
/// let columns = [("id", 8), ("name", 12), ("amount", 9)];
/// let payments = cx.step("load").read(fixed_width::<Payment>("payments.txt", columns));
/// # payments.write(async |_, _| Ok(())).await?;
/// # Ok(()) }
/// ```
///
/// - The columns are given in their order, each with its name and its width. A struct gets them by their names, and a tuple by their
///   order. Name a column that nobody wants as well, because its width counts.
/// - **A width is a number of bytes in the file**, before [`decode`](FixedWidth::decode). In UTF-8 a letter can have up to four.
/// - Spaces around a value are left out. If nothing else is in the column, the value is empty, and `None` for an `Option`.
/// - A number can begin with zeros or a sign. A type that asks for any value, such as `rust_decimal::Decimal`, gets the text of such
///   a number, as with [`csv`](fn@crate::csv), and no amount changes silently.
/// - A line with more or fewer bytes than all columns together is a bad item. Some programs take away the spaces at the end of a
///   line, and then such a line is too short. Empty lines are left out.
/// - A line ends with `\n`, `\r\n` or `\r`, and the last one does not need an end. A file without any line ends is one line.
/// - It has to be a file, and no standard input or pipe. It has to be whole when the step begins, and stay as it is. If it is
///   another one when a later start goes on, the step fails.
///
/// A start reads all of the file once before the first line, to know its content, unless it goes [`by_time`](FixedWidth::by_time).
/// The path does not matter, a copy is the same file.
#[doc(alias("FixedLengthTokenizer", "fixed_length"))]
pub fn fixed_width<T>(
    path: impl AsRef<Path>,
    columns: impl IntoIterator<Item = impl Into<Column>>,
) -> FixedWidth<T> {
    FixedWidth {
        settings: Settings::new(path.as_ref()),
        columns: columns.into_iter().map(Into::into).collect(),
        item: PhantomData,
    }
}

/// A column of a file that [`fixed_width`] reads. A pair of a name and a width, such as `("id", 8)`, becomes one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Column {
    name: String,
    width: usize,
}

impl Column {
    /// A column with this name, and so many bytes wide.
    ///
    /// ```
    /// # use batchwright::{Column, fixed_width};
    /// # #[derive(serde::Deserialize)] struct Payment { id: i64, name: String }
    /// let columns = vec![Column::new("id", 8), Column::new("name", 12)];
    /// let payments = fixed_width::<Payment>("payments.txt", columns);
    /// ```
    pub fn new(name: impl Into<String>, width: usize) -> Self {
        let name = name.into();
        Column { name, width }
    }
}

impl<N: Into<String>> From<(N, usize)> for Column {
    fn from((name, width): (N, usize)) -> Self {
        Column::new(name, width)
    }
}

/// Made by [`fixed_width`].
#[must_use = "nothing is read until a step gets it with `read`"]
pub struct FixedWidth<T> {
    settings: Settings,
    columns: Arc<[Column]>,
    item: PhantomData<fn() -> T>,
}

impl<T> Clone for FixedWidth<T> {
    fn clone(&self) -> Self {
        FixedWidth {
            settings: self.settings.clone(),
            columns: Arc::clone(&self.columns),
            item: PhantomData,
        }
    }
}

impl<T> fmt::Debug for FixedWidth<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FixedWidth")
            .field("settings", &self.settings)
            .field("columns", &self.columns)
            .finish_non_exhaustive()
    }
}

impl<T> FixedWidth<T> {
    /// How the bytes of a column become text, for a file that is not UTF-8. It does not get the spaces around them. After an error
    /// the line is a bad item, whatever the error looks like, unless it is marked: [`fatal`](crate::fatal) ends the step, and after
    /// [`passing`](crate::passing) the line is read once more.
    ///
    /// The lines and columns are found before that. So this is for encodings in which a line end and a space are the same single
    /// bytes as in ASCII, such as EUC-KR, CP949, Shift JIS, GBK and Latin-1. UTF-16 is none of them.
    ///
    /// ```
    /// # use batchwright::fixed_width;
    /// # #[derive(serde::Deserialize)] struct Payment { id: i64, name: String }
    /// // In Latin-1 each byte is the letter with this number.
    /// let payments = fixed_width::<Payment>("payments.txt", [("id", 8), ("name", 12)])
    ///     .decode(|bytes| Ok(bytes.iter().map(|byte| char::from(*byte)).collect()));
    /// ```
    pub fn decode(mut self, decode: fn(&[u8]) -> Result<String>) -> Self {
        self.settings.file.decode = Some(decode);
        self
    }

    /// A setting that could not be followed is refused (R30).
    fn check(&self) -> Result<()> {
        let what = match self.columns.iter().find(|column| column.width == 0) {
            Some(Column { name, .. }) => format!("the column `{name}` is 0 bytes wide"),
            None if self.columns.is_empty() => "`fixed_width` has no columns".into(),
            None => return Ok(()),
        };
        Err(Error::new(ErrorKind::Misuse, what).into())
    }

    fn described(&self) -> Value {
        let columns = self
            .columns
            .iter()
            .map(|Column { name, width }| json!([name, width]));
        let columns: Value = columns.collect();
        self.settings
            .described(json!({ "format": "fixed_width", "columns": columns }))
    }
}

every_format!(
    FixedWidth<T>,
    "fixed_width",
    "fixed_width::<Order>(\"orders.txt.gz\", [(\"id\", 8)])"
);
in_pieces!(
    FixedWidth<T>,
    "fixed_width",
    "fixed_width::<Order>(\"orders.txt\", [(\"id\", 8)])"
);
skips_lines!(
    FixedWidth<T>,
    "fixed_width",
    "fixed_width::<Order>(\"orders.txt\", [(\"id\", 8)])"
);

impl<T: DeserializeOwned> FixedWidth<T> {
    async fn cut(&self, pieces: usize) -> Result<Vec<Piece>> {
        self.check()?;
        let cut = self
            .settings
            .cut(pieces, self.described(), |line| !line.is_empty());
        cut.await
    }
}

/// Reads a [`FixedWidth`].
pub struct FixedWidthReader<T> {
    file: SourceFile,
    lines: TextLines,
    columns: Arc<[Column]>,
    names: ::csv::ByteRecord,
    item: PhantomData<fn() -> T>,
}

impl<T> fmt::Debug for FixedWidthReader<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FixedWidthReader")
            .field("lines", &self.lines)
            .finish_non_exhaustive()
    }
}

impl<T: DeserializeOwned + Send> Source for FixedWidth<T> {
    type Item = T;
    type Position = LinePosition;
    type Reader = FixedWidthReader<T>;
    // It has nothing but whole numbers, and each line ends behind the one before it.
    const EXACT: bool = true;
    const SURE: bool = true;

    async fn describe(&self) -> Result<Value> {
        self.check()?;
        self.settings.file.describe().await
    }

    fn settings(&self) -> Value {
        self.described()
    }

    async fn open(&self, after: Option<LinePosition>) -> Result<FixedWidthReader<T>> {
        self.check()?;
        let lines = TextLines::open(&self.settings, &self.described(), after).await?;
        let names: Vec<_> = self.columns.iter().map(|column| &*column.name).collect();
        self.tell(&names, fields_of::<T>());
        Ok(FixedWidthReader {
            file: self.settings.file.clone(),
            lines,
            columns: Arc::clone(&self.columns),
            names: names.into(),
            item: PhantomData,
        })
    }
}

impl<T> FixedWidth<T> {
    /// Says which fields have no column. That a column has no field is usual here, because each of them has to be named.
    fn tell(&self, names: &[&str], fields: Fields) {
        let (columns, missing) = compare(names, fields.unwrap_or_default());
        if let (Some(fields), true) = (missing, self.settings.file.has_to_tell()) {
            let file = self.settings.file.path.display();
            info!(%file, columns, fields, "there is no column for some fields");
        }
    }
}

impl<T: DeserializeOwned> FixedWidthReader<T> {
    /// What the job gets for a line.
    fn item(
        file: &SourceFile,
        columns: &[Column],
        names: &::csv::ByteRecord,
        line: &[u8],
        number: u64,
    ) -> Result<T> {
        let all: usize = columns.iter().map(|column| column.width).sum();
        if line.len() != all {
            let size = line.len();
            return Err(format!(
                "line {number} has {size} bytes, and the columns have {all} together"
            )
            .into());
        }
        let mut row = ::csv::ByteRecord::with_capacity(all, columns.len());
        let mut rest = line;
        for Column { name, width } in columns {
            let (mut value, behind) = rest.split_at(*width);
            rest = behind;
            while let [b' ', inside @ ..] | [inside @ .., b' '] = value {
                value = inside;
            }
            match file.decoded(value, || format!("line {number}, column `{name}`"))? {
                Some(text) => row.push_field(text.as_bytes()),
                None => row.push_field(value),
            }
        }
        match row.deserialize(Some(names)) {
            Ok(Exact(item)) => Ok(item),
            Err(e) => Err(match e.kind() {
                ::csv::ErrorKind::Deserialize { err, .. } => {
                    let column = err.field().and_then(|n| columns.get(n as usize));
                    let column = column.map_or(String::new(), |Column { name, .. }| {
                        format!(", column `{name}`")
                    });
                    format!("line {number}{column}: {}", err.kind()).into()
                }
                _ => e.into(),
            }),
        }
    }
}

impl<T: DeserializeOwned + Send> Reader for FixedWidthReader<T> {
    type Item = T;
    type Position = LinePosition;

    async fn next(&mut self) -> Result<Option<Record<T, LinePosition>>> {
        let (at, line) = loop {
            match self.lines.next().await? {
                Some((_, [])) => {}
                Some(next) => break next,
                None => return Ok(None),
            }
        };
        let item = Self::item(&self.file, &self.columns, &self.names, line, at.line());
        Ok(Some((item.map_err(|e| self.file.bad_record(line, e)), at)))
    }

    async fn saved(&mut self, position: &LinePosition) -> Result<()> {
        self.lines.saved(position);
        Ok(())
    }
}
