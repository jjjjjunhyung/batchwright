//! Packed files. Nobody can jump to a place in the text of one, so what was unpacked last is kept for the next reader.

use super::{DiskFile, LONGEST, PIECE, SOME, Unpack};
use crate::error::Result;
use std::collections::VecDeque;
use std::fmt;
use std::io::{Error, ErrorKind, Read};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

/// How much of the text is kept if nobody says that it is saved. All of a chunk fits, unless its rows are very long.
const KEPT: usize = LONGEST as usize;

/// A packed file, as the function for [`unpack`](crate::Lines::unpack) gets it. It can be read, and nothing else.
pub struct PackedFile {
    file: DiskFile,
    size: u64,
    seen: Arc<AtomicU64>,
}

impl fmt::Debug for PackedFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PackedFile")
            .field("size", &self.size)
            .field("place", &self.file.place)
            .finish_non_exhaustive()
    }
}

impl Read for PackedFile {
    fn read(&mut self, into: &mut [u8]) -> std::io::Result<usize> {
        // The last byte comes alone. So whoever stops in front of the end has not got it, however much it reads at once.
        let left = self.size.saturating_sub(self.file.place).saturating_sub(1);
        let most = match usize::try_from(left) {
            Ok(0) | Err(_) => into.len(),
            Ok(left) => into.len().min(left),
        };
        let size = self.file.read(&mut into[..most])?;
        self.seen.store(self.file.place, Relaxed);
        Ok(size)
    }
}

/// The text of a packed file, as far as it was unpacked and is still kept.
pub(super) struct Unpacked {
    from: Box<dyn Read + Send>,
    /// How many bytes the packed file has, and how many of them the unpacking has asked for.
    size: u64,
    seen: Arc<AtomicU64>,
    text: VecDeque<u8>,
    /// How much was let go of before that.
    begin: u64,
    /// Whether nothing comes after it.
    is_over: bool,
    /// Whether unpacking has failed. Nobody can go on with it then.
    has_failed: bool,
    some: Vec<u8>,
}

impl Unpacked {
    pub(super) fn new(file: DiskFile, unpack: &Unpack) -> Result<Self> {
        let size = match file.whole {
            Some(whole) => whole,
            None => file.file.metadata()?.len(),
        };
        let seen = Arc::default();
        let file = PackedFile {
            file,
            size,
            seen: Arc::clone(&seen),
        };
        Ok(Unpacked {
            from: unpack(file)?,
            size,
            seen,
            text: VecDeque::new(),
            begin: 0,
            is_over: false,
            has_failed: false,
            some: vec![0; SOME],
        })
    }

    /// Unpacks some more of it.
    fn go_on(&mut self) -> std::io::Result<()> {
        if self.has_failed {
            return Err(Error::other("it could not be unpacked before"));
        }
        // Unless it comes back from there. It is a function of the job, and can panic as well.
        self.has_failed = true;
        let size = loop {
            match self.from.read(&mut self.some) {
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                read => break read,
            }
        };
        let size = size.and_then(|size| match self.seen() {
            seen if size == 0 && seen < self.size => Err(Error::other(format!(
                "the function for `unpack` has stopped behind {seen} of {} bytes. A packed file can have several members or frames, \
                 and it has to read all of them, as `MultiGzDecoder` of `flate2` does",
                self.size
            ))),
            _ => Ok(size),
        });
        let size = size.map_err(|e| match e.kind() {
            // This looks like a connection that was lost, and it would be tried again.
            ErrorKind::UnexpectedEof => {
                Error::other(format!("it ends in the middle ({e}). Was it cut off?"))
            }
            _ => e,
        })?;
        self.has_failed = false;
        self.is_over = size == 0;
        self.let_go((self.text.len() + size).saturating_sub(KEPT));
        self.text.extend(&self.some[..size]);
        Ok(())
    }

    fn let_go(&mut self, bytes: usize) {
        self.text.drain(..bytes);
        self.begin += bytes as u64;
    }

    /// Nobody comes back to what is in front of this place.
    pub(super) fn forget(&mut self, place: u64) {
        let bytes = usize::try_from(place.saturating_sub(self.begin));
        self.let_go(self.text.len().min(bytes.unwrap_or(usize::MAX)));
    }

    /// How many bytes of the packed file were asked for.
    pub(super) fn seen(&self) -> u64 {
        self.seen.load(Relaxed)
    }

    /// Whether nobody can go on with it.
    pub(super) fn has_failed(&self) -> bool {
        self.has_failed
    }

    /// Whether a reader can begin at this place, without unpacking anything again.
    pub(super) fn can_go_to(&self, place: u64) -> bool {
        place >= self.begin
    }

    /// Unpacks a piece more, unless it has come to this place. Returns whether it has.
    pub(super) fn comes_to(&mut self, place: u64) -> std::io::Result<bool> {
        let mut pieces = PIECE / SOME;
        loop {
            let end = self.begin + self.text.len() as u64;
            if place <= end {
                return Ok(true);
            }
            if self.is_over {
                // Behind the last row reading goes on after a line end that it may not have.
                return match place == end + 1 {
                    true => Ok(true),
                    false => Err(Error::other(format!(
                        "its text has {end} bytes, and reading goes on after {place}"
                    ))),
                };
            }
            if pieces == 0 {
                return Ok(false);
            }
            self.go_on()?;
            pieces -= 1;
        }
    }

    /// Some bytes from this place on, or none at the end. `None` if they were let go of.
    pub(super) fn read_at(
        &mut self,
        place: u64,
        into: &mut [u8],
    ) -> std::io::Result<Option<usize>> {
        loop {
            let Some(from) = place.checked_sub(self.begin) else {
                return Ok(None);
            };
            let from = usize::try_from(from).unwrap_or(usize::MAX);
            let (front, back) = self.text.as_slices();
            let there = match from.checked_sub(front.len()) {
                None => &front[from..],
                Some(from) => back.get(from..).unwrap_or_default(),
            };
            if !there.is_empty() {
                let size = there.len().min(into.len());
                into[..size].copy_from_slice(&there[..size]);
                return Ok(Some(size));
            }
            if self.is_over || into.is_empty() {
                return Ok(Some(0));
            }
            self.go_on()?;
        }
    }
}
