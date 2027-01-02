//! Several files that are read one after the other.

use super::Placed;
use crate::error::{BoxError, Error, Result};
use crate::shared::lock;
use crate::source::{Reader, Record, Source};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::fmt;
use std::path::Path;
use std::sync::{Arc, Mutex};

/// Reads several files one after the other, in the order in which they are given. `open` says how each of them is read.
///
/// ```no_run
/// # use batchwright::{Cx, Result, csv, files};
/// # #[derive(serde::Deserialize)] struct Order { id: i64 }
/// # async fn job(cx: Cx<()>) -> Result<()> {
/// let mut days: Vec<_> = std::fs::read_dir("orders")?
///     .map(|file| file.map(|file| file.path()))
///     .collect::<Result<_, _>>()?;
/// days.sort(); // a folder has no order of its own
///
/// let orders = files(days, |path| csv::<Order>(path).delimiter(b';'));
/// cx.step("load").read(orders).write(async |tx, orders| {
///     // insert into ...
///     # let _ = (tx, orders);
///     Ok(())
/// }).await?;
/// # Ok(()) }
/// ```
///
/// - It is for files that belong together, or whose records have to be written in their order. To load many files at the same
///   time, make a part of each: `cx.step("load").parts(async || Ok(paths)).each(8, ..)`.
/// - It is one input. A later start that finds one more file, or the same ones in another order, is refused. So look for the files
///   in a step before, and go on with the list that it has returned.
/// - Each file is read as if it were alone: its first row has the names of the columns, and nothing goes on in the next file.
/// - A start reads all of them once before the first record, to know their content, unless each goes `by_time`. The paths
///   do not matter, a copy is the same file.
/// - Without any path there is nothing to read, and the step is done. If that is a mistake, look at the list before.
/// - Each of them can also be any other [`Source`](crate::Source) that is made of a path.
#[doc(alias("MultiResourceItemReader", "directory", "glob"))]
pub fn files<S, P>(paths: impl IntoIterator<Item = P>, open: impl Fn(&Path) -> S) -> Files<S>
where
    S: Source,
    P: AsRef<Path>,
{
    let of = |path: P| {
        let path = path.as_ref();
        (path.display().to_string(), open(path))
    };
    let all = All {
        files: paths.into_iter().map(of).collect(),
        seen: Mutex::default(),
    };
    Files(Arc::new(all))
}

/// Made by [`files`].
#[must_use = "nothing is read until a step gets it with `read`"]
pub struct Files<S>(Arc<All<S>>);

struct All<S> {
    /// Each with its path, for errors.
    files: Vec<(String, S)>,
    /// What each of them has said about itself last.
    seen: Mutex<Vec<Value>>,
}

impl<S> Clone for Files<S> {
    fn clone(&self) -> Self {
        Files(Arc::clone(&self.0))
    }
}

impl<S> fmt::Debug for Files<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let paths = self.0.files.iter().map(|(path, _)| path);
        f.debug_tuple("Files")
            .field(&paths.collect::<Vec<_>>())
            .finish()
    }
}

/// The number of a file, and the position in it.
///
/// ```no_run
/// # use batchwright::{Cx, Result, files, lines};
/// # async fn job(cx: Cx<()>) -> Result<()> {
/// let paths = ["monday.log", "tuesday.log"];
/// let log = cx.step("load").read(files(paths, |path| lines(path))).with_position();
/// log.map(async |(text, at)| Ok((paths[at.file()], at.at().line(), text))).write(async |tx, log| {
///     // insert into log (path, line, text) ...
///     # let _ = (tx, log);
///     Ok(())
/// }).await?;
/// # Ok(()) }
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct FilesPosition<P> {
    file: u64,
    at: P,
}

impl<P> FilesPosition<P> {
    /// The number of the file in the list. The first one is 0.
    pub fn file(&self) -> usize {
        self.file as usize
    }

    /// The position in this file.
    pub fn at(&self) -> &P {
        &self.at
    }
}

/// Reads [`Files`].
pub struct FilesReader<S: Source> {
    all: Arc<All<S>>,
    file: usize,
    /// None before the file is opened.
    reader: Option<S::Reader>,
}

impl<S: Source> fmt::Debug for FilesReader<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FilesReader")
            .field("file", &self.file)
            .finish_non_exhaustive()
    }
}

impl<S: Source> Source for Files<S> {
    type Item = S::Item;
    type Position = FilesPosition<S::Position>;
    type Reader = FilesReader<S>;
    const EXACT: bool = S::EXACT;
    const SURE: bool = S::SURE;

    async fn describe(&self) -> Result<Value> {
        let mut all = vec![];
        for (path, file) in &self.0.files {
            all.push(file.describe().await.map_err(|e| of_file(path, e))?);
        }
        lock(&self.0.seen).clone_from(&all);
        Ok(json!({ "files": all }))
    }

    /// Those of the files. If they differ, each setting has a list of what it is for each file.
    fn settings(&self) -> Value {
        let all: Vec<_> = self
            .0
            .files
            .iter()
            .map(|(_, file)| file.settings())
            .collect();
        let Some(first) = all.first() else {
            return Value::Null;
        };
        if all.iter().all(|settings| settings == first) {
            return first.clone();
        }
        let names = all.iter().filter_map(Value::as_object).flat_map(Map::keys);
        let names = names.map(|name| {
            let mut of_each = all.iter().map(|settings| &settings[name]);
            let value = match of_each.all(|value| *value == first[name]) {
                true => first[name].clone(),
                false => all.iter().map(|settings| settings[name].clone()).collect(),
            };
            (name.clone(), value)
        });
        Value::Object(names.collect())
    }

    async fn open(&self, after: Option<Self::Position>) -> Result<FilesReader<S>> {
        let mut reader = FilesReader {
            all: Arc::clone(&self.0),
            file: 0,
            reader: None,
        };
        if let Some(FilesPosition { file, at }) = after {
            reader.file = file as usize;
            reader.open(Some(at)).await?;
        }
        Ok(reader)
    }
}

impl<S: Source> FilesReader<S> {
    /// Opens the file to which this has come. Returns whether there is one.
    async fn open(&mut self, after: Option<S::Position>) -> Result<bool> {
        let Some((path, file)) = self.all.files.get(self.file) else {
            return Ok(false);
        };
        let reader = file.open(after).await;
        self.reader = Some(reader.map_err(|e| of_file(path, e))?);
        Ok(true)
    }
}

impl<S: Source> Reader for FilesReader<S> {
    type Item = S::Item;
    type Position = FilesPosition<S::Position>;

    async fn next(&mut self) -> Result<Option<Record<S::Item, Self::Position>>> {
        loop {
            if self.reader.is_none() && !self.open(None).await? {
                return Ok(None);
            }
            let (path, file) = &self.all.files[self.file];
            let reader = self.reader.as_mut().expect("it was opened just now");
            let next = reader.next().await.map_err(|e| of_file(path, e))?;
            if let Some((item, at)) = next {
                let file = self.file as u64;
                let item = item.map_err(|e| of_file(path, e));
                return Ok(Some((item, FilesPosition { file, at })));
            }
            // A file that has become another one says that it has no more. Nothing of the next one may be read then.
            let now = file.describe().await.map_err(|e| of_file(path, e))?;
            let first = lock(&self.all.seen).get(self.file).cloned();
            if first.is_some_and(|first| first != now) {
                return Ok(None);
            }
            (self.file, self.reader) = (self.file + 1, None);
        }
    }

    async fn saved(&mut self, position: &Self::Position) -> Result<()> {
        // The readers of the files before this one are gone, and need not hear of it.
        match &mut self.reader {
            Some(reader) if position.file() == self.file => reader.saved(&position.at).await,
            _ => Ok(()),
        }
    }
}

/// An error in this file. What is said about a record only has its place, and what is said about the file names that already.
fn of_file(path: &str, error: BoxError) -> BoxError {
    match error.is::<Error>() {
        true => error,
        false => Placed::new(path.into(), error).into(),
    }
}
