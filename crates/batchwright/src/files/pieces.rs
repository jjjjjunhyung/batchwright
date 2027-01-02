//! Pieces of one file that are read as parts of a step.

use super::{PIECE, SourceFile, lock};
use crate::error::{Error, ErrorKind, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// A piece of a file, for a part of a step. Made by the function `pieces` of a source for files, such as
/// [`Lines::pieces`](crate::Lines::pieces), and read with its function `piece`.
///
/// It says out of which file it was cut, and with which settings. It is stored as the input of the part. So a part that is read long
/// after the split still notices if the file has become another one.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
// What a later version adds could change what belongs to the piece.
#[serde(deny_unknown_fields)]
pub struct Piece {
    /// What the file has said about itself, and how it was read (R28).
    source: Value,
    settings: Value,
    /// The place behind the last record that comes before it. The first piece has none.
    pub(super) from: Option<Cut>,
    /// The place behind its own last record. The last piece has none, and goes on to the end of the file.
    pub(super) to: Option<Cut>,
}

/// A place between two records. Lines are counted from 1, and everything else from 0.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Cut {
    pub(super) byte: u64,
    pub(super) line: u64,
    /// Only the rows of `csv` are counted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) record: Option<u64>,
}

const NOT_IN_PIECES: &str =
    "a file with `unpack` cannot be read in `pieces`, because nobody can jump to a place in there";

/// The functions of a source whose file can be cut into pieces. `$file` is an example of such a source.
macro_rules! in_pieces {
    ($name:ident$(<$of:ident>)?, $function:literal, $file:literal) => {
        impl$(<$of: serde::de::DeserializeOwned>)? $name$(<$of>)? {
            /// Cuts the file into so many pieces, so that the parts of a step can read it at the same time. That helps if writing takes
            /// longer than reading, which is so with a database.
            ///
            /// ```no_run
            #[doc = concat!("# use batchwright::{Cx, Result, ", $function, "};")]
            /// # #[derive(serde::Deserialize)] struct Order { id: i64 }
            /// # async fn job(cx: Cx<()>) -> Result<()> {
            #[doc = concat!("let file = ", $file, ";")]
            /// let parts = cx.step("load").parts(async || file.pieces(8).await);
            /// parts.each(8, async |part, piece| {
            ///     part.read(file.piece(&piece)).write(async |tx, rows| {
            ///         // insert into ...
            ///         # let _ = (tx, rows);
            ///         Ok(())
            ///     }).await?;
            ///     Ok(())
            /// }).await?;
            /// # Ok(()) }
            /// ```
            ///
            /// - **The order only holds inside of a piece.** If a later record changes what an earlier one has written, such as two states
            ///   of the same order, do not use this. The older one can be written last.
            /// - Each record is in one of them, and all of them together are the same as the whole file. To know where a record begins,
            ///   this reads the file once from its beginning, without making items of it. That takes about a second for 1 GB.
            /// - They have about the same size. There are fewer if the file has fewer records, but always one.
            /// - The split is stored (R10), and each piece knows out of which file it was cut. If the file is another one later, its part
            ///   ends with an error of the kind `Changed`, before it reads anything.
            /// - Each part sets aside as many bad records as it may by itself. For a limit for all of them see
            ///   [`Parts::max_rejects`](crate::Parts::max_rejects).
            /// - Make the source once and use it in all parts, as above. Each new one reads all of the file to know its content.
            /// - Refused are `pieces(0)`, and a file with [`unpack`](Self::unpack), because nobody can jump to a place in there.
            #[doc(alias("byte_range", "split"))]
            pub async fn pieces(&self, pieces: usize) -> $crate::Result<Vec<$crate::Piece>> {
                self.cut(pieces).await
            }

            /// Reads only this piece of the file, which was made by [`pieces`](Self::pieces) with the same settings.
            pub fn piece(&self, piece: &$crate::Piece) -> Self {
                let mut source = self.clone();
                source.settings.file.piece = Some(std::sync::Arc::new(piece.clone()));
                source
            }
        }
    };
}
pub(super) use in_pieces;

/// Finds the places at which a file is cut. Whoever reads the file tells it of each record.
pub(super) struct Cutting<'a> {
    file: &'a SourceFile,
    source: Value,
    /// How many bytes the file has.
    size: u64,
    pieces: u64,
    cuts: Vec<Cut>,
    /// The next one, if a record comes behind it.
    next: Option<Cut>,
    /// The bytes of the file up to here were read when something else could work last.
    rested: u64,
    read: u64,
}

impl<'a> Cutting<'a> {
    pub(super) async fn new(file: &'a SourceFile, pieces: usize) -> Result<Self> {
        let refuse = |what| Err(Error::new(ErrorKind::Misuse, what).into());
        if pieces == 0 {
            return refuse("`pieces(0)` would read nothing");
        }
        if file.piece.is_some() {
            return refuse("a piece of a file cannot be cut into `pieces` again");
        }
        if file.unpack.is_some() {
            return refuse(NOT_IN_PIECES);
        }
        let source = file.describe().await?;
        let size = lock(&file.known).read.as_ref().map_or(0, |read| read.0);
        Ok(Cutting {
            file,
            source,
            size,
            pieces: pieces as u64,
            cuts: vec![],
            next: None,
            rested: 0,
            read: 0,
        })
    }

    /// Whether another record has to be read.
    pub(super) async fn goes_on(&mut self) -> bool {
        if self.read - self.rested > PIECE as u64 {
            self.rested = self.read;
            // A large file takes a while, and the leases have to be renewed.
            tokio::task::yield_now().await;
        }
        (self.cuts.len() as u64) + 1 < self.pieces
    }

    /// There is a record that ends at this place.
    pub(super) fn add(&mut self, end: Cut) {
        // So no piece is without a record.
        self.cuts.extend(self.next.take());
        self.read = end.byte;
        // What is left has to be enough for the others.
        let begin = self.cuts.last().map_or(0, |cut| cut.byte);
        let size = self.size.saturating_sub(begin) / (self.pieces - self.cuts.len() as u64);
        if end.byte - begin >= size {
            self.next = Some(end);
        }
    }

    pub(super) async fn end(self, settings: Value) -> Result<Vec<Piece>> {
        let now = self.file.describe().await?;
        if now != self.source {
            // It is not split yet. So the next start can do that with the new one.
            let (path, first) = (self.file.path.display(), &self.source);
            let what = format!(
                "{path} has changed while it was cut into pieces: it was {first}, and now it is {now}"
            );
            return Err(Error::new(ErrorKind::Changed, what).into());
        }
        let from = std::iter::once(None).chain(self.cuts.iter().copied().map(Some));
        let to = self.cuts.iter().copied().map(Some).chain([None]);
        let piece = |(from, to)| Piece {
            source: self.source.clone(),
            settings: settings.clone(),
            from,
            to,
        };
        Ok(from.zip(to).map(piece).collect())
    }
}

impl SourceFile {
    /// Asks whether the file is still the one out of which the piece was cut, and is read in the same way. The engine only asks this once
    /// something of the piece is saved (R28).
    pub(super) async fn check_piece(&self, settings: &Value) -> Result<()> {
        let Some(piece) = &self.piece else {
            return Ok(());
        };
        if self.unpack.is_some() {
            return Err(Error::new(ErrorKind::Misuse, NOT_IN_PIECES).into());
        }
        let known = lock(&self.known).read.as_ref().map(|read| read.1.clone());
        let now = match known {
            Some(known) => known,
            None => self.describe().await?,
        };
        let path = self.path.display();
        let way_out = "or give the run up with `abandon` and begin it anew with `again`. What it wrote stays there";
        if now != piece.source {
            let first = &piece.source;
            let what = format!(
                "{path} was cut into pieces when it was {first}, and now it is {now}. Give it back what it was, {way_out}"
            );
            return Err(Error::new(ErrorKind::Changed, what).into());
        }
        let first = piece.settings.as_object().into_iter().flatten();
        // What only one of the two has said is no reason to stop.
        let other = first.filter_map(|(name, first)| Some((name, first, settings.get(name)?)));
        let other = other.filter(|(_, first, now)| first != now);
        let other: Vec<_> = other
            .map(|(name, first, now)| format!("`{name}` was {first} and is {now} now"))
            .collect();
        if other.is_empty() {
            return Ok(());
        }
        let other = other.join(", ");
        let what = format!(
            "{path} was cut into pieces with other settings: {other}. Give it back the first ones, {way_out}"
        );
        Err(Error::new(ErrorKind::Changed, what).into())
    }
}
