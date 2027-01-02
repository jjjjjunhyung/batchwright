//! Writes the items of a part into a file, and saves with each chunk how much of that counts (R34).
//!
//! Every owner of the part writes into a file of its own. First the disk has the bytes of a chunk, and then the position moves past its
//! items, together with the length of the file. What is behind this length was never saved. The next owner copies what comes before it. So
//! it does not matter if the process of the last one was only frozen: nobody else reads what it writes when it wakes up.
//!
//! At the end three things come one after the other: it is saved that nothing is missing, the file gets its name, and the part is done.
//! Whoever comes after the first of them does the other two, and the files say how far the last one has come.

use super::fill::Intake;
use super::flow::Flow;
use super::piece::Chunk;
use super::{Doubt, Process, Reading, Uses};
use crate::error::{Error, ErrorKind, Result};
use crate::files::out::{Folder, Names, OutFile, Print, Written};
use crate::held::Held;
use crate::progress::Phase;
use crate::shared::{Shared, stopped};
use crate::source::Source;
use crate::step::Next;
use crate::store::{Counts, Save, check_note};
use serde::{Serialize, de::DeserializeOwned};
use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::mem;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use tokio::runtime::Handle;
use tokio::time::timeout;

impl<Tx: Send + 'static, S: Source, P> Reading<Tx, S, P> {
    pub(super) async fn write_out(self, file: OutFile) -> Result<Counts, Error>
    where
        P: Process<S::Item, Out: AsRef<[u8]>>,
    {
        let Reading {
            target,
            source,
            process,
            sizes,
            keep,
        } = self;
        let name = target.name();
        let mut work = target.begin()?;
        let uses = Uses {
            one: P::WORKS,
            each: P::SAYS || S::WORKS,
            sends: None,
        };
        sizes.check(uses, &work, name.clone())?;
        // Also if the step is done, so that another one that wants the same file hears of it in every start.
        let (place, other) = place(work.shared(), &file, &name).await?;
        loop {
            let held = match work.next().await? {
                Next::Done(done) => return Ok(done.counts),
                Next::Part(held) => held,
            };
            let unsaved = Unsaved::new(&place, &held);
            let worked = held.watch(async {
                let _busy = held.shared.busy();
                held.has_no_steps().await?;
                let mut flow = Flow::new(&held, sizes);
                let files = flow.files(&file, &unsaved, &place, other.as_deref());
                let mut files = files.await?;
                let intake = Intake::new(&flow, &source, &process, keep);
                flow.write_file(intake, &mut files).await?;
                Ok(flow.done())
            });
            let worked = worked.await;
            unsaved.delete(&held).await;
            if let Some(done) = work.end(&held, worked).await? {
                return Ok(done.counts);
            }
        }
    }
}

/// Where a file is written: its folder, and the name that it gets there.
type Place = (Folder, OsString);

/// Where this file is written, and who else writes it in this start.
async fn place<Tx: Send + 'static>(
    shared: &Shared<Tx>,
    file: &OutFile,
    who: &str,
) -> Result<(Place, Option<String>), Error> {
    let Some((folder, name)) = file.place() else {
        let what = "the path of an `OutFile` needs the name of a file at its end";
        return Err(shared.misuse(format!("{who}: {what}")));
    };
    let path = folder.whole_path(&name, shared.settings.lease).await;
    let other = shared.writes(path, who);
    Ok(((folder, name), other))
}

/// The file of this owner, until a save can have its name. Nobody can need it before that. So it goes away when the work on the part ends,
/// also if that is cut off.
struct Unsaved {
    folder: Folder,
    name: String,
    is_there: AtomicBool,
}

impl Unsaved {
    fn new<Tx: Send + 'static>((folder, name): &Place, held: &Held<Tx>) -> Self {
        Unsaved {
            folder: folder.clone(),
            name: Names::new(name, &held.claim).own,
            is_there: AtomicBool::new(false),
        }
    }

    async fn delete<Tx: Send + 'static>(&self, held: &Held<Tx>) {
        if self.is_there.swap(false, Relaxed) {
            delete(&self.folder, vec![self.name.clone()], held).await;
        }
    }
}

impl Drop for Unsaved {
    fn drop(&mut self) {
        let runtime = Handle::try_current();
        if let (true, Ok(runtime)) = (*self.is_there.get_mut(), runtime) {
            let (folder, name) = (self.folder.clone(), mem::take(&mut self.name));
            runtime.spawn(async move { folder.delete(&name).await });
        }
    }
}

/// The files of a part, for the one who owns it now.
struct Files<'a, Tx: Send + 'static> {
    held: &'a Held<Tx>,
    of: &'a OutFile,
    unsaved: &'a Unsaved,
    folder: Folder,
    /// The name that the file gets when it is whole.
    name: OsString,
    names: Names,
    /// What counts, and who has it.
    saved: Option<Written>,
    /// The one of this owner. Nothing if only the name is missing, because then there is nothing to write.
    own: Option<Own>,
    /// Those of the owners before this one.
    left: Vec<String>,
    /// Whether the file has its name.
    has_name: bool,
}

struct Own {
    file: Arc<File>,
    /// The fingerprint of what was saved, once that is in there.
    print: Option<Print>,
    /// The same with what is on the disk behind it, and is not saved yet.
    next: Print,
    /// Whether the disk has the name of this file as well.
    is_on_disk: bool,
}

impl<'a, Tx: Send + 'static> Files<'a, Tx> {
    /// Looks at what is there. Whatever can be known to go wrong does so here, before a function of the job is called for an item.
    async fn begin(
        held: &'a Held<Tx>,
        of: &'a OutFile,
        unsaved: &'a Unsaved,
        (folder, name): Place,
        saved: Option<Written>,
    ) -> Result<Self> {
        let claim = &held.claim;
        let names = Names::new(&name, claim);
        folder.look_at(&name).await?;
        let mut left = match claim.again {
            true => folder.files_of(&names).await?,
            false => vec![],
        };
        // The own one is there already if this was tried before, and the noted one is missing if nobody may see what is in the folder.
        let noted = saved.as_ref().map(|saved| &saved.name);
        left.retain(|name| *name != names.own && Some(name) != noted);
        left.extend(noted.cloned());
        let mut files = Files {
            held,
            of,
            unsaved,
            folder,
            name,
            names,
            saved,
            own: None,
            left,
            has_name: false,
        };
        if files.is_whole() {
            return Ok(files);
        }
        unsaved.is_there.store(true, Relaxed);
        files.own = Some(Own {
            file: files.folder.create(&files.names.own).await?,
            print: files.saved.is_none().then(Print::default),
            next: Print::default(),
            is_on_disk: false,
        });
        files.can_go_on().await?;
        Ok(files)
    }

    /// Whether everything is written, and only the name is missing.
    fn is_whole(&self) -> bool {
        self.saved.as_ref().is_some_and(|saved| saved.whole)
    }

    /// Looks whether the last owner has left what was saved. It is only copied once there is something to write, because the source can be
    /// away or another one. If it is not there, this looks at once who else has it.
    async fn can_go_on(&mut self) -> Result<()> {
        let Some(Written { name, bytes, .. }) = &self.saved else {
            return Ok(());
        };
        let size = self.folder.size(name).await?;
        match size.is_some_and(|size| size >= *bytes) {
            true => Ok(()),
            false => self.fill().await,
        }
    }

    /// Nobody may begin with a file that is not the one that was saved. Somebody has to say that all of the run begins anew.
    fn is_gone(&self) -> Error {
        let Written { name, bytes, .. } = self.saved.clone().unwrap_or_default();
        let path = self.folder.path().join(name);
        let what = format!(
            "the file that was begun is gone: there is no {} with the {bytes} bytes that were saved. Every start goes on with what the one \
             before has written. So the file has to be on a disk that stays and that all processes share, and a relative path has to begin \
             in the same folder each time. If it is lost, give the run up with `abandon` and begin it anew with `again`",
            path.display()
        );
        Error::new(ErrorKind::Changed, what)
    }

    /// Before each piece that is copied or compared. This can take long, and nothing is lost if it ends in the middle.
    fn goes_on(&self) -> Result<(), Error> {
        self.held.got_further();
        match self.held.shared.stop.is_set() {
            true => Err(stopped()),
            false => Ok(()),
        }
    }

    /// Puts what was saved into the own file, if it is not there yet.
    ///
    /// The last owner has it. But if the database has lost its last commits, a later one can have deleted that file. Then that one has a copy
    /// itself, or the finished file has one.
    async fn fill(&mut self) -> Result<()> {
        let saved = self.saved.as_ref();
        let missing = self.own.as_ref().filter(|own| own.print.is_none());
        let (Some(saved), Some(own)) = (saved, missing) else {
            return Ok(());
        };
        let others = self.left.iter().filter(|name| **name != saved.name);
        let all = [&saved.name].into_iter().chain(others).map(OsString::from);
        for name in all.chain([self.name.clone()]) {
            let Some(from) = self.folder.open(&name).await? else {
                continue;
            };
            let into = (&*self.names.own, &own.file);
            let copied = self
                .folder
                .copy(&from, into, saved.bytes, || self.goes_on());
            let print = copied.await?;
            if let Some(print) = print.filter(|print| print.text() == saved.fingerprint) {
                self.own.as_mut().expect("it was there just now").print = Some(print);
                return Ok(());
            }
        }
        Err(self.is_gone().into())
    }

    /// Puts these bytes behind what was saved, and waits until the disk has them. This can be done again after an error.
    async fn put(&mut self, bytes: &Arc<Vec<u8>>) -> Result<Written> {
        self.fill().await?;
        let begin = self.saved.as_ref().map_or(0, |saved| saved.bytes);
        let end = begin + bytes.len() as u64;
        let (folder, name) = (&self.folder, &*self.names.own);
        let own = self.own.as_mut().expect("there is something to write");
        loop {
            folder.write(name, &own.file, begin, bytes).await?;
            folder.sync(name, &own.file).await?;
            if !own.is_on_disk {
                folder.sync_names().await?;
                own.is_on_disk = true;
            }
            match folder.size(name).await? {
                Some(size) if size == end => break,
                Some(size) => {
                    let path = folder.path().join(name);
                    let what = format!(
                        "{} has {size} bytes after everything was written, and it should have {end}. Somebody else writes to it, or \
                         the disk has lost something",
                        path.display()
                    );
                    return Err(what.into());
                }
                None => {
                    // The next owner deletes it, and then this one has nothing to write any more. So may anybody who tidies up.
                    self.held.confirm().await?;
                    let file = folder.create(name).await?;
                    let goes_on = || {
                        self.held.got_further();
                        Ok(())
                    };
                    folder
                        .copy(&own.file, (name, &file), begin, goes_on)
                        .await?;
                    (own.file, own.is_on_disk) = (file, false);
                }
            }
        }
        own.next = own.print.clone().unwrap_or_default();
        own.next.add(bytes);
        Ok(Written {
            name: name.into(),
            bytes: end,
            fingerprint: own.next.text(),
            packed: self.of.is_packed(),
            ..Written::default()
        })
    }

    /// This counts now, and it is in the own file. So nobody needs the others any more.
    async fn saved(&mut self, written: Written) {
        self.saved = Some(written);
        if let Some(own) = &mut self.own {
            own.print = Some(own.next.clone());
        }
        self.tidy_up().await;
    }

    /// What cannot be deleted now is tried again the next time.
    async fn tidy_up(&mut self) {
        let left = mem::take(&mut self.left);
        self.left = delete(&self.folder, left, self.held).await;
    }

    /// Whether this file has all that was saved, and nothing else.
    async fn is_whole_in(&self, name: impl AsRef<OsStr>) -> Result<bool> {
        let (name, saved) = (
            name.as_ref(),
            self.saved.as_ref().expect("it says what is whole"),
        );
        if self.folder.size(name).await? != Some(saved.bytes) {
            return Ok(false);
        }
        let Some(file) = self.folder.open(name).await? else {
            return Ok(false);
        };
        let print = self
            .folder
            .print_of(name, &file, saved.bytes, || self.goes_on());
        let print = print.await?;
        Ok(print.is_some_and(|print| print.text() == saved.fingerprint))
    }

    /// Gives the whole file its name. Somebody can have done this before: the last owner, or the next one while this process stood still.
    async fn finish(&mut self) -> Result<()> {
        self.own = None;
        if !self.has_name {
            let name = self.saved.clone().unwrap_or_default().name;
            // Who has written it himself knows what is in there.
            let is_there = name == self.names.own || self.is_whole_in(&name).await?;
            let is_renamed = is_there && self.folder.rename(&name, &self.name).await?;
            if !is_renamed && !self.is_whole_in(&self.name).await? {
                // If the part belongs to somebody else, the file can have been replaced since then.
                self.held.confirm().await?;
                return Err(self.is_gone().into());
            }
            self.has_name = true;
        }
        self.folder.sync_names().await?;
        self.tidy_up().await;
        Ok(())
    }
}

/// Deletes files that nobody needs any more, and returns those that are still there. Nothing depends on this, so nobody waits for it for
/// long (R15).
async fn delete<Tx: Send + 'static>(
    folder: &Folder,
    all: Vec<String>,
    held: &Held<Tx>,
) -> Vec<String> {
    let delete = async {
        let mut left = vec![];
        for name in &all {
            if !folder.delete(name).await {
                left.push(name.clone());
            }
        }
        left
    };
    let left = timeout(held.shared.settings.lease, delete).await;
    left.unwrap_or(all)
}

impl<'a, Tx: Send + 'static> Flow<'a, Tx> {
    /// What this part has written so far. `other` is who writes the same file in this start.
    async fn files(
        &mut self,
        of: &'a OutFile,
        unsaved: &'a Unsaved,
        place: &Place,
        other: Option<&str>,
    ) -> Result<Files<'a, Tx>, Error> {
        let (held, (folder, name)) = (self.held, place);
        let names = Names::new(name, &held.claim);
        let saved = self.written(of, &names, name, other).await?;
        let other = saved.as_ref().and_then(|saved| saved.same_as.clone());
        if let Some(other) = other {
            let what = format!(
                "{}: {} is the file of {other} as well, and the last one of them would take the place of the others. Give each part a file \
                 of its own, such as one with `part.number()` in its name",
                held.name(),
                folder.path().join(name).display()
            );
            return Err(held.shared.misuse(what));
        }
        let begin = async || {
            let (place, saved) = (place.clone(), saved.clone());
            Files::begin(held, of, unsaved, place, saved).await
        };
        self.with_file(begin).await
    }

    /// Does something to the file of the part, again and again for as long as its error passes.
    async fn with_file<T>(&self, work: impl AsyncFnMut() -> Result<T>) -> Result<T, Error> {
        let held = self.held;
        let what = || format!("{}: cannot write its file", held.name());
        let writes = (&*held.tally, Phase::Write);
        held.shared
            .persist(writes, held.patience(), what, work)
            .await
    }

    /// What an earlier owner has noted about the file. Refuses a part that has done something else so far, or has begun another file.
    async fn written(
        &mut self,
        of: &OutFile,
        names: &Names,
        name: &OsStr,
        other: Option<&str>,
    ) -> Result<Option<Written>, Error> {
        let claim = &self.held.claim;
        let mut noted = None;
        if let Some(note) = &claim.sending {
            check_note(note).map_err(|e| self.error(e.kind(), e.to_string()))?;
            let file = note.get("file").cloned().map(serde_json::from_value);
            noted = file.transpose().map_err(|e| {
                let what = "the note about its file cannot be read";
                self.error(ErrorKind::Tables, what).because(e)
            })?;
        }
        if noted.is_none() && claim.seq > 0 {
            let what = "an earlier start wrote its items to the database or sent them, and now they go into a file";
            return Err(self.error(ErrorKind::Changed, what));
        }
        if let Some(first) = noted.take_if(|noted: &mut Written| !names.is_ours(&noted.name)) {
            // It was refused before it has done anything, and now it has a file of its own.
            let is_new = first.same_as.is_some() && claim.position.is_none();
            if !is_new {
                let what = format!(
                    "it began to write a file called {}, and now that is called {}. Give it back the first name, or give the run up with \
                     `abandon` and begin it anew with `again`",
                    Names::of(&first.name),
                    name.to_string_lossy()
                );
                return Err(self.error(ErrorKind::Changed, what));
            }
        }
        let half = noted
            .as_ref()
            .filter(|noted| noted.bytes > 0 && !noted.whole);
        if let Some(half) = half.filter(|half| half.packed != of.is_packed()) {
            let (first, now) = match half.packed {
                true => ("with", "without"),
                false => ("without", "with"),
            };
            let what = format!(
                "it began to write its file {first} `pack`, and now that goes on {now} it. Nobody can read a file that is only packed in one \
                 half. Go on as it began, or give the run up with `abandon` and begin it anew with `again`"
            );
            return Err(self.error(ErrorKind::Changed, what));
        }
        let is_known = noted.as_ref().is_some_and(|noted| noted.same_as.is_some());
        if let Some(other) = other.filter(|_| !is_known) {
            // Every later start has to hear of it as well. By then the other one can be done, and nobody asks for its file any more.
            let noted = noted.get_or_insert_with(|| Written {
                name: names.own.clone(),
                ..Written::default()
            });
            noted.same_as = Some(other.into());
            let save = self.next(Save {
                sending: Some(noted.note()),
                ..Save::default()
            });
            self.held.save(&save).await?;
            self.after(&save);
        }
        Ok(noted)
    }

    async fn write_file<S, P>(
        &mut self,
        mut intake: Intake<'_, S, P>,
        files: &mut Files<'a, Tx>,
    ) -> Result<(), Error>
    where
        S: Source,
        P: Process<S::Item, Out: AsRef<[u8]>>,
    {
        let mut last = None;
        while !files.is_whole() {
            self.may_go_on()?;
            let (mut chunk, failed) = self.collect(&mut intake, Doubt::Record).await;
            if chunk.done || !chunk.places.is_empty() {
                let written = self.write_some(files, &chunk).await;
                written.map_err(|e| e.and(&failed))?;
                last = chunk.places.pop();
                if let Some(last) = last.as_ref().filter(|_| !chunk.done) {
                    intake.saved(self, last, false).await;
                }
            }
            if let Some(error) = failed {
                return Err(error);
            }
        }
        // Nobody can take the name back, so this is asked as late as it can be.
        self.held.secure().await?;
        self.with_file(async || files.finish().await).await?;
        let save = self.next(Save {
            done: true,
            ..Save::default()
        });
        self.held.save(&save).await?;
        self.after(&save);
        if let Some(last) = last {
            intake.saved(self, &last, true).await;
        }
        Ok(())
    }

    /// Writes the items of a chunk, and saves the position when the disk has them.
    async fn write_some<O, K>(
        &mut self,
        files: &mut Files<'a, Tx>,
        chunk: &Chunk<O, K>,
    ) -> Result<(), Error>
    where
        O: AsRef<[u8]>,
        K: Serialize + DeserializeOwned,
    {
        let (held, of) = (self.held, files.of);
        let Counts { written, .. } = self.done().counts;
        let mut save = self.save(chunk)?;
        save.counts.written = chunk.items.len() as u64;
        // Not before the file has its name.
        save.done = false;
        let mut all = self.done().counts;
        all += save.counts;
        let (is_first, end) = (files.saved.is_none(), chunk.done.then_some(all));
        let make = || of.bytes(&chunk.items, is_first, written, end);
        let bytes = held.shared.guard_now(make);
        let bytes = Arc::new(bytes.map_err(|e| self.failed("cannot write its file", e))?);
        let is_empty = files.saved.as_ref().is_none_or(|saved| saved.bytes == 0);
        let put = async || {
            let bytes = of.packed(&bytes, chunk.done && is_empty).await?;
            files.put(&bytes).await
        };
        let mut written = self.with_file(put).await?;
        written.whole = chunk.done;
        // If this process stood still meanwhile, another one can have the part, and nobody would look after a file that is noted now.
        held.secure().await?;
        save.sending = Some(written.note());
        let save = self.next(save);
        files.unsaved.is_there.store(false, Relaxed);
        held.save(&save).await?;
        self.after(&save);
        files.saved(written).await;
        Ok(())
    }
}
