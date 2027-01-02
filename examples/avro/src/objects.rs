//! The records of an Avro object container file as a source.
//!
//! - Such a file is made of blocks, and each of them can be read without those before it. So the position is the place of the block
//!   together with the number of the record in there, and a start that goes on jumps to this block.
//! - A record that does not fit the type is a bad one, and is kept as JSON with the error. If a block is broken, the step ends.
//! - A file that was cut off inside of a block ends the step. But if it was cut off exactly between two blocks it looks like a whole
//!   one, because nothing in there says how many there should be. So let whoever writes the file give it its name when it is complete.

#[cfg(test)]
mod tests;

use apache_avro::{from_value, types::Value as Avro};
use batchwright::{BoxError, Lines, Reader, Record, Result, Source, lines, raw};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::fs::File;
use std::io::{Seek, SeekFrom};
use std::marker::PhantomData;
use std::path::PathBuf;

/// The records of a file.
pub fn objects<T>(path: impl Into<PathBuf>) -> Objects<T> {
    let path = path.into();
    Objects {
        file: lines(&path),
        path,
        record: PhantomData,
    }
}

/// Made by [`objects`].
pub struct Objects<T> {
    path: PathBuf,
    /// Not to read it line by line. This knows the size of the file and a fingerprint of all of it, asks for both only if the file can have
    /// changed, and refuses a pipe. With `.by_time()` it does not read a very large file for that.
    file: Lines,
    record: PhantomData<fn() -> T>,
}

/// The byte at which a block begins, and the number of a record in there. The first one is 0.
#[derive(Debug, Clone, Copy, Default, PartialEq, Serialize, Deserialize)]
pub struct Place {
    block: u64,
    record: u64,
}

impl<T: DeserializeOwned + Send> Source for Objects<T> {
    type Item = T;
    type Position = Place;
    type Reader = ObjectsReader<T>;

    /// The engine asks for this whenever it begins to read and once more at the end. So another file under the same name is noticed.
    async fn describe(&self) -> Result<Value> {
        Ok(json!({ "avro": self.file.describe().await? }))
    }

    async fn open(&self, after: Option<Place>) -> Result<ObjectsReader<T>> {
        // Both of these have the same place in the file. So the second one always stands where the first one is, and can move it.
        let file = File::open(&self.path)?;
        let objects = apache_avro::Reader::new(file.try_clone()?).map_err(broken)?;
        let mut reader = ObjectsReader {
            objects,
            file,
            place: Place::default(),
            record: PhantomData,
        };
        // What stands in front of the blocks was read already, such as the schema.
        if let Some(after) = after {
            reader.file.seek(SeekFrom::Start(after.block))?;
            for _ in 0..=after.record {
                reader.object()?;
            }
        }
        Ok(reader)
    }
}

/// An error about the file. As a text, because the engine takes an input that ends too early for a lost connection, and would try again
/// for two minutes.
fn broken(error: apache_avro::Error) -> BoxError {
    error.to_string().into()
}

/// Reads [`Objects`].
pub struct ObjectsReader<T> {
    objects: apache_avro::Reader<'static, File>,
    file: File,
    /// Where the last record was.
    place: Place,
    record: PhantomData<fn() -> T>,
}

impl<T> ObjectsReader<T> {
    /// The next record as the schema of the file describes it.
    fn object(&mut self) -> Result<Option<Avro>> {
        let before = self.file.stream_position()?;
        let object = self.objects.next().transpose().map_err(broken)?;
        let after = self.file.stream_position()?;
        if object.is_none() && before < self.file.metadata()?.len() {
            return Err(format!("there is no whole block at byte {before}").into());
        }
        // A block is read as a whole with its first record.
        self.place = match before == after {
            true => Place {
                record: self.place.record + 1,
                ..self.place
            },
            false => Place {
                block: before,
                record: 0,
            },
        };
        Ok(object)
    }
}

impl<T: DeserializeOwned + Send> Reader for ObjectsReader<T> {
    type Item = T;
    type Position = Place;

    async fn next(&mut self) -> Result<Option<Record<T, Place>>> {
        let Some(object) = self.object()? else {
            return Ok(None);
        };
        let record = from_value(&object).map_err(|error| {
            let text = Value::try_from(object).map(|json| json.to_string());
            raw(text.unwrap_or_default(), error)
        });
        Ok(Some((record, self.place)))
    }
}
