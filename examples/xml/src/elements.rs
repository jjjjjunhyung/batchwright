//! The elements of a large XML file as a source: every child of its root is a record.
//!
//! - The file is read as a stream, with one record at a time in the memory. A start that goes on jumps to its place.
//! - A record that does not fit the type is a bad one, and its text is kept with the error. If the XML itself is broken, nobody can tell
//!   where the next record begins, so the step ends.
//! - The file ends with the end of its root. If that is missing the file was cut off, and if something comes behind it somebody has put
//!   two files together. Both end the step.
//! - A field that the type does not know is left out without a word, unless it has `#[serde(deny_unknown_fields)]`.

#[cfg(test)]
mod tests;

use batchwright::{BoxError, Error, ErrorKind, Lines, Reader, Record, Result, Source, lines, raw};
use quick_xml::events::Event;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::fs::File;
use std::io::{BufReader, Read, Seek, SeekFrom, Take};
use std::marker::PhantomData;
use std::path::PathBuf;

/// A longer record most likely has an end that is missing. It must not fill the memory.
const LONGEST: u64 = 64 << 20;

type Xml = quick_xml::Reader<Take<BufReader<File>>>;

/// The records of a file, which has to be UTF-8.
pub fn elements<T>(path: impl Into<PathBuf>) -> Elements<T> {
    let path = path.into();
    Elements {
        file: lines(&path),
        path,
        record: PhantomData,
    }
}

/// Made by [`elements`].
pub struct Elements<T> {
    path: PathBuf,
    /// Not to read it line by line. This knows the size of the file and a fingerprint of all of it, asks for both only if the file can have
    /// changed, and refuses a pipe. With `.by_time()` it does not read a very large file for that.
    file: Lines,
    record: PhantomData<fn() -> T>,
}

/// The number of an element, and the byte behind it. The first one is 1.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Place {
    element: u64,
    next: u64,
}

impl<T: DeserializeOwned + Send> Source for Elements<T> {
    type Item = T;
    type Position = Place;
    type Reader = ElementsReader<T>;

    /// The engine asks for this whenever it begins to read and once more at the end. So another file under the same name is noticed.
    async fn describe(&self) -> Result<Value> {
        Ok(json!({ "xml": self.file.describe().await? }))
    }

    async fn open(&self, after: Option<Place>) -> Result<ElementsReader<T>> {
        // The parser leaves out a byte order mark, and does not count it either.
        let mut first = vec![];
        File::open(&self.path)?.take(3).read_to_end(&mut first)?;
        let begin = if first == b"\xef\xbb\xbf" { 3 } else { 0 };
        let mut head = self.at(begin)?;
        let root = loop {
            match head.read_event_into(&mut vec![])? {
                Event::Start(root) => break Some(root.name().as_ref().to_string()),
                Event::Empty(_) => break None,
                Event::Decl(about) => match about.encoding().transpose()? {
                    Some(name) if !name.eq_ignore_ascii_case("utf-8") => {
                        return Err(format!("the file is {name}, and this only reads UTF-8").into());
                    }
                    _ => {}
                },
                Event::Eof => return Err("the file has no root".into()),
                _ => {}
            }
        };
        let place = after.unwrap_or(Place {
            element: 0,
            next: begin + head.buffer_position(),
        });
        Ok(ElementsReader {
            xml: self.at(place.next)?,
            from: place.next,
            element: place.element,
            root,
            record: PhantomData,
        })
    }
}

impl<T> Elements<T> {
    fn at(&self, byte: u64) -> Result<Xml> {
        let mut file = File::open(&self.path)?;
        file.seek(SeekFrom::Start(byte))?;
        let mut xml = Xml::from_reader(BufReader::new(file).take(LONGEST));
        // Whoever begins in the middle has not seen the root, and comes to its end.
        xml.config_mut().allow_unmatched_ends = true;
        Ok(xml)
    }
}

/// Reads [`Elements`].
pub struct ElementsReader<T> {
    xml: Xml,
    /// The byte at which it has begun.
    from: u64,
    /// How many elements come before the next one.
    element: u64,
    /// The name of the root. Nothing once its end was read.
    root: Option<String>,
    record: PhantomData<fn() -> T>,
}

impl<T: DeserializeOwned + Send> Reader for ElementsReader<T> {
    type Item = T;
    type Position = Place;

    async fn next(&mut self) -> Result<Option<Record<T, Place>>> {
        let (mut tag, mut content) = (vec![], vec![]);
        loop {
            tag.clear();
            self.xml.get_mut().set_limit(LONGEST);
            let at = self.from + self.xml.buffer_position();
            let broken = |error: BoxError| {
                let what = format!(
                    "cannot read on at byte {at} of the file, where a record of up to 64 MiB should begin"
                );
                Error::new(ErrorKind::Function, what).because(error)
            };
            let text = match self
                .xml
                .read_event_into(&mut tag)
                .map_err(|e| broken(e.into()))?
            {
                Event::Start(start) if self.root.is_some() => {
                    let name = start.to_end();
                    let content = self.xml.read_text_into(name.name(), &mut content);
                    format!(
                        "<{}>{}</{}>",
                        &*start,
                        &*content.map_err(|e| broken(e.into()))?,
                        &*name
                    )
                }
                Event::Empty(only) if self.root.is_some() => format!("<{}/>", &*only),
                Event::End(end) if self.root.as_deref() == Some(end.name().as_ref()) => {
                    self.root = None;
                    continue;
                }
                Event::Comment(_) | Event::PI(_) => continue,
                Event::Text(text) if text.trim().is_empty() => continue,
                Event::Eof if self.root.is_none() => return Ok(None),
                Event::Eof => return Err(broken("it was most likely cut off".into()).into()),
                _ => return Err(broken("here is no element of the root".into()).into()),
            };
            self.element += 1;
            let place = Place {
                element: self.element,
                next: self.from + self.xml.buffer_position(),
            };
            let record = quick_xml::de::from_str(&text).map_err(|e| raw(text, e));
            return Ok(Some((record, place)));
        }
    }
}
