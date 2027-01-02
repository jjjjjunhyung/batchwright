//! How far the items of a part have come, and what is saved about them.

use super::piece::{Bad, Chunk};
use super::{Doubt, Share, Sizes};
use crate::error::{BoxError, Error, ErrorKind, NotSent, Panicked, Result, Said, find_own, has};
use crate::held::Held;
use crate::json;
use crate::log::warn;
use crate::shared::{Patience, stopped};
use crate::store::{Cause, Counts, Done, Reject, Save, check_note};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fmt;

/// How far the items of a part have come.
pub(super) struct Flow<'a, Tx: Send + 'static> {
    pub(super) held: &'a Held<Tx>,
    pub(super) sizes: Sizes,
    seq: i64,
    pub(super) position: Option<Value>,
    counts: Counts,
    /// What the source said about itself when reading began the first time (R28).
    pub(super) source: Option<Value>,
    /// How it reads that, if it says so.
    pub(super) settings: Option<Value>,
    /// The positions of the items that are in doubt, by their text (R22).
    pub(super) maybe: BTreeMap<String, Value>,
    /// The same for items behind the position with which everything was done already.
    pub(super) settled: BTreeMap<String, Value>,
    /// Whether a function of the job writes something about the items that were sent.
    pub(super) writes_too: bool,
    pub(super) savepoints: Savepoints,
}

/// Whether the writer is called behind a savepoint while the engine looks for a bad item (R21).
#[derive(Clone, Copy, PartialEq)]
pub(super) enum Savepoints {
    /// The database has none, or the function has said something behind one that it does not say without.
    Off,
    /// The function has written nothing behind one so far. If it fails there, the savepoint can be why.
    Untried,
    Work,
}

impl<'a, Tx: Send + 'static> Flow<'a, Tx> {
    pub(super) fn new(held: &'a Held<Tx>, sizes: Sizes) -> Self {
        let claim = &held.claim;
        Flow {
            held,
            sizes,
            seq: claim.seq,
            position: claim.position.clone(),
            counts: claim.counts,
            source: claim.source.clone(),
            settings: claim.settings.clone(),
            maybe: BTreeMap::new(),
            settled: BTreeMap::new(),
            writes_too: false,
            savepoints: match held.shared.store.has_savepoints() {
                true => Savepoints::Untried,
                false => Savepoints::Off,
            },
        }
    }

    pub(super) fn done(&self) -> Done {
        Done {
            counts: self.counts,
            ..Done::default()
        }
    }

    pub(super) fn error(&self, kind: ErrorKind, what: impl fmt::Display) -> Error {
        Error::new(kind, format!("{}: {what}", self.held.name())).placed()
    }

    /// An error of one of the job's functions.
    pub(super) fn failed(&self, what: impl fmt::Display, error: BoxError) -> Error {
        Error::from_work(|| format!("{}: {what}", self.held.name()), error)
    }

    /// The same for one that did not pass.
    pub(super) fn stayed(&self, what: impl fmt::Display, error: BoxError) -> Error {
        self.held
            .shared
            .stayed(format!("{}: {what}", self.held.name()), error)
    }

    pub(super) fn json(&self, position: &impl Serialize) -> Result<Value, Error> {
        serde_json::to_value(position).map_err(|e| self.unusable(e))
    }

    /// A position as others may see it, for a sentence about it.
    pub(super) fn shown(&self, position: &impl Serialize) -> Result<Value, Error> {
        Ok(self.held.shared.shown(&self.json(position)?))
    }

    /// Where the items of a chunk are, for errors.
    pub(super) fn name<O, K: Serialize>(&self, chunk: &Chunk<O, K>) -> String {
        let text = |at: &usize| {
            let place = self.shown(&chunk.places[*at]);
            place.map(|place| place.to_string()).unwrap_or_default()
        };
        match (chunk.of.first(), chunk.of.last()) {
            (Some(first), Some(last)) if first < last => {
                format!("from {} to {}", text(first), text(last))
            }
            (Some(only), _) => format!("at {}", text(only)),
            _ => "without items".into(),
        }
    }

    /// The same for one that was read just now. With one that JSON cannot bring back nobody could go on
    /// (R26).
    pub(super) fn kept<K>(&self, position: &K) -> Result<Value, Error>
    where
        K: Serialize + DeserializeOwned + PartialEq,
    {
        json::kept(position).map_err(|e| self.unusable(e))
    }

    fn unusable(&self, error: serde_json::Error) -> Error {
        let what = "a position of the source cannot be kept as JSON";
        self.error(ErrorKind::Misuse, what).because(error)
    }

    /// Between two chunks is the time to stop (R29).
    pub(super) fn may_go_on(&self) -> Result<(), Error> {
        match self.held.shared.stop.is_set() {
            true => Err(stopped()),
            false => Ok(()),
        }
    }

    /// How many items may still be set aside, as far as this part knows. Others may have set some aside as well.
    pub(super) fn known_limit(&self) -> Limit {
        let Counts { read, rejected, .. } = self.counts;
        let Sizes {
            max_rejects, share, ..
        } = self.sizes;
        let most = match (max_rejects, self.held.most_rejects) {
            (Some(most), _) => most,
            // The one of the step is enough, and so is a share (R21).
            (None, Some(_)) => u64::MAX,
            (None, None) if share.is_some() => u64::MAX,
            (None, None) => 0,
        };
        let part = Limit {
            more: most.saturating_sub(rejected),
            already: rejected,
            of: "",
            // Those that were settled are behind the position, and counted already.
            passed: read.saturating_sub(self.settled.len() as u64),
            rejected,
            share,
        };
        match self.held.most_rejects {
            Some(most) => part.or_of_the_step(most, rejected),
            None => part,
        }
    }

    /// How many items may still be set aside after those that are saved, by the limit of the part, by that of the step and by
    /// the share.
    pub(super) async fn limit(&self, patience: Patience<'_>) -> Result<Limit, Error> {
        let known = self.known_limit();
        let Some(most) = self.held.most_rejects else {
            return Ok(known);
        };
        let (shared, at) = (&self.held.shared, &self.held.claim.at);
        let count = || shared.store.rejected(at);
        let what = "count the items set aside";
        let already = shared.insist(patience, what, count).await?;
        Ok(known.or_of_the_step(most, already))
    }

    /// How many items of the part are in doubt by what is saved.
    pub(super) fn in_doubt(&self) -> u64 {
        self.counts.in_doubt
    }

    /// Whether more items than allowed are in doubt, with so many that are not saved yet (R23).
    pub(super) fn is_too_doubtful(&self, more: usize) -> bool {
        self.counts.in_doubt + more as u64 > self.sizes.max_in_doubt.unwrap_or(0)
    }

    /// What is stored about an item that fails.
    pub(super) fn reason(&self, again: bool, error: &BoxError) -> String {
        let shared = &self.held.shared;
        let text = shared.text(&**error);
        match again {
            true => shared.stored(&format!("it may have been sent, and fails now: {text}")),
            false => shared.stored(&text),
        }
    }

    /// The same for one that went out and has got no answer.
    pub(super) fn lost_reason(&self, error: &(dyn std::error::Error + 'static)) -> String {
        let shared = &self.held.shared;
        shared.stored(&format!("it may have been sent: {}", shared.text(error)))
    }

    /// The end of the step in front of a record, because too many are set aside by then. `bad` is what was wrong with this one,
    /// if it is one of them.
    pub(super) fn too_many(
        &self,
        why: TooMany,
        place: &Value,
        bad: Option<(&str, bool, BoxError)>,
    ) -> Error {
        let Some((kind, again, error)) = bad else {
            return self.error(ErrorKind::Function, why.sentence());
        };
        let action = match kind {
            "read" => "cannot be read",
            "work" => "failed",
            "send" => "cannot be sent",
            _ => "cannot be written",
        };
        let sent = if again {
            ", and may have been sent before"
        } else {
            ""
        };
        let place = self.held.shared.shown(place);
        let what = format!("the item at {place} {action}{sent}{}", why.clause());
        self.failed(what, error)
    }

    /// The same for the first record of a chunk in front of which the step has to end. What is behind it is not needed any more.
    pub(super) fn ends_in_front<O, K: Serialize>(
        &self,
        chunk: &mut Chunk<O, K>,
        at: usize,
        why: TooMany,
    ) -> Result<Error, Error> {
        let rest = chunk.split(at);
        let place = match rest.places.first() {
            Some(place) => self.json(place)?,
            None => Value::Null,
        };
        let bad = rest.rejects.into_iter().find(|bad| bad.at == 0);
        let bad = bad.filter(Bad::counts).map(|Bad { reject, error, .. }| {
            let error = error.unwrap_or_else(|| reject.reason.into());
            (reject.kind, false, error)
        });
        Ok(self.too_many(why, &place, bad))
    }

    /// What is saved with a chunk.
    pub(super) fn save<O, K: Serialize>(&self, chunk: &Chunk<O, K>) -> Result<Save, Error> {
        let rejects = chunk.rejects.iter().map(|bad| bad.reject.clone());
        let rejects: Vec<_> = rejects.collect();
        let in_doubt = rejects.iter().filter(|r| r.kind == DOUBT).count() as u64;
        let mut read = chunk.places.len() as u64;
        if !self.settled.is_empty() {
            // Those that were settled are counted already.
            for place in &chunk.places {
                read -= u64::from(self.is_settled(&self.json(place)?));
            }
        }
        let end = chunk.places.last();
        Ok(Save {
            position: end.map(|end| self.json(end)).transpose()?,
            done: chunk.done,
            counts: Counts {
                read,
                rejected: rejects.len() as u64 - in_doubt,
                in_doubt,
                ..Counts::default()
            },
            rejects,
            ..Save::default()
        })
    }

    /// Why this part cannot do anything else with its items, if it has begun a file (R34).
    pub(super) fn wrote_a_file(&self) -> Option<&'static str> {
        let note = self.held.claim.sending.as_ref()?;
        note.get("file")?;
        Some(
            "an earlier start began to write its items into a file, and now they go somewhere else",
        )
    }

    /// The items that an earlier start may have sent, from its note, and those behind the position with which it was done.
    #[allow(clippy::type_complexity)]
    pub(super) fn noted<K: Serialize + DeserializeOwned>(
        &self,
    ) -> Result<(BTreeMap<String, Value>, BTreeMap<String, Value>), Error> {
        let Some(note) = &self.held.claim.sending else {
            return Ok(<_>::default());
        };
        check_note(note).map_err(|e| self.error(e.kind(), e.to_string()))?;
        if let Some(what) = self.wrote_a_file() {
            return Err(self.error(ErrorKind::Changed, what));
        }
        let places = |name| {
            let noted = note.get(name).and_then(Value::as_array);
            self.places::<K>(noted.map_or(&[][..], Vec::as_slice))
        };
        Ok((places("maybe")?, places("settled")?))
    }

    fn places<K: Serialize + DeserializeOwned>(
        &self,
        noted: &[Value],
    ) -> Result<BTreeMap<String, Value>, Error> {
        let mut all = BTreeMap::new();
        for at in noted {
            // The reader gives the same item with the same text, or it would be sent as a new one.
            let now = serde_json::from_value::<K>(at.clone()).and_then(serde_json::to_value);
            if now.ok().as_ref() != Some(at) {
                let at = self.held.shared.shown(at);
                let what = format!(
                    "the item at {at} may have been sent, and the positions of this source have another form \
                     now. Go on with the version of the program that sent it, or give the run up with `abandon`"
                );
                return Err(self.error(ErrorKind::Changed, what));
            }
            all.insert(json::key(at), at.clone());
        }
        Ok(all)
    }

    pub(super) fn is_in_doubt(&self, position: &Value) -> bool {
        !self.maybe.is_empty() && self.maybe.contains_key(&json::key(position))
    }

    pub(super) fn is_settled(&self, position: &Value) -> bool {
        !self.settled.is_empty() && self.settled.contains_key(&json::key(position))
    }

    /// The save after the last one. The first one also says what the source is.
    pub(super) fn next(&self, save: Save) -> Save {
        let (claim, has_saved) = (&self.held.claim, self.seq > self.held.claim.seq);
        let is_known = self.seq > 0 && claim.source.is_some() || has_saved;
        // A part that an older version has begun can have a source without settings.
        let has_settings = claim.settings.is_some() || has_saved;
        let new = |is_known, what: &Option<Value>| if is_known { None } else { what.clone() };
        let mut save = Save {
            seq: self.seq + 1,
            source: new(is_known, &self.source),
            settings: new(has_settings, &self.settings),
            ..save
        };
        self.show(&mut save.rejects);
        save
    }

    /// Makes of these positions what others may see. Whoever goes on needs the real ones, which are in the position and in the note.
    pub(super) fn show(&self, rejects: &mut [Reject]) {
        for reject in rejects {
            reject.position = self.held.shared.shown(&reject.position);
        }
    }

    pub(super) fn after(&mut self, save: &Save) {
        self.seq = save.seq;
        self.counts += save.counts;
        for Reject {
            position,
            kind,
            reason,
            ..
        } in &save.rejects
        {
            warn!(%position, kind, reason, "an item is set aside");
        }
        if save.position.is_some() {
            self.position.clone_from(&save.position);
        }
    }

    /// Records the items in doubt that the source does not have any more (R25).
    pub(super) fn leave_the_rest(&mut self, save: &mut Save) {
        for place in std::mem::take(&mut self.maybe).into_values() {
            let why = "it may have been sent, and the source does not have it any more";
            save.add_doubt(place, why, None);
        }
        self.settled.clear();
    }

    /// Saves which items are on their way out, besides those that are in doubt.
    pub(super) async fn save_note(&mut self, places: &[Value]) -> Result<(), Error> {
        let save = self.next(Save {
            sending: note(&self.maybe, places, &self.settled),
            ..Save::default()
        });
        self.held.save(&save).await?;
        self.after(&save);
        Ok(())
    }
}

/// How many more items may be set aside after those that are saved (R21).
#[derive(Debug, Clone, Copy)]
pub(super) struct Limit {
    more: u64,
    /// How many there are.
    already: u64,
    /// Where these are, for errors.
    of: &'static str,
    /// How many records of the part are in front of the chunk, and how many of them were set aside.
    passed: u64,
    rejected: u64,
    share: Option<Share>,
}

/// Why no more items can be set aside.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum TooMany {
    /// There are so many of them.
    Number(u64, &'static str),
    /// So many of so many records, and only this share of them may be.
    Share(u64, u64, f64),
}

impl Limit {
    /// The one of all parts together, if that leaves less.
    fn or_of_the_step(self, most: u64, already: u64) -> Self {
        let more = most.saturating_sub(already);
        match more < self.more {
            true => Limit {
                more,
                already,
                of: " in all parts of the step",
                ..self
            },
            false => self,
        }
    }

    /// Whether the step has to end in front of this record of the chunk, if so many of its records up to there are set aside.
    /// Others are only looked at if it `is_bad` itself, or the one with which the share begins to count.
    pub(super) fn is_over(&self, at: usize, aside: usize, is_bad: bool) -> Option<TooMany> {
        let (number, aside) = (self.passed + at as u64 + 1, aside as u64);
        if is_bad && aside > self.more {
            return Some(TooMany::Number(self.already + aside - 1, self.of));
        }
        let Share { most, from } = self.share?;
        let is_asked = number == from || is_bad && number > from;
        is_asked.then(|| self.share_of(number, aside, most))?
    }

    fn share_of(&self, number: u64, aside: u64, most: f64) -> Option<TooMany> {
        let aside = self.rejected + aside;
        // And not the product, which makes some shares a little smaller than they are.
        (aside as f64 / number as f64 > most).then_some(TooMany::Share(aside, number, most))
    }

    /// The same at the end of the part, where the chunk has so many records.
    pub(super) fn is_over_at_the_end(&self, records: usize, aside: usize) -> Option<TooMany> {
        let Share { most, .. } = self.share?;
        let number = self.passed + records as u64;
        self.share_of(number, aside as u64, most)
    }

    /// The first record of a chunk in front of which the step has to end. `bad` are those that would be set aside, in the order
    /// of reading, and the first ones of them were looked at before.
    pub(super) fn first_over(&self, bad: &[usize], known: usize) -> Option<(usize, TooMany)> {
        let over = (known..bad.len()).find_map(|nth| {
            let at = bad[nth];
            self.is_over(at, nth + 1, true).map(|why| (at, why))
        });
        // The one with which the share begins to count can be a good one.
        let first = self.share.and_then(|share| {
            let at = share.from.checked_sub(self.passed + 1)?;
            let at = usize::try_from(at).ok()?;
            let aside = bad.partition_point(|bad| *bad <= at);
            self.is_over(at, aside, false).map(|why| (at, why))
        });
        match (over, first) {
            (Some(over), Some(first)) if first.0 < over.0 => Some(first),
            (over, first) => over.or(first),
        }
    }

    /// The same for a whole chunk of so many records, which can be the last one.
    pub(super) fn first_of(
        &self,
        bad: &[usize],
        records: usize,
        is_last: bool,
    ) -> Option<(usize, TooMany)> {
        let over = self.first_over(bad, 0).filter(|(at, _)| *at < records);
        over.or_else(|| {
            let is_any = self.passed + records as u64 > 0;
            let why = self.is_over_at_the_end(records, bad.len());
            let why = why.filter(|_| is_last && is_any);
            why.map(|why| (records.saturating_sub(1), why))
        })
    }
}

/// Where the step ends, as far as this is known before everything in front of it is done. Nothing is begun with a record there,
/// or behind it.
pub(super) struct Foreseen {
    limit: Limit,
    /// The records of the chunk that are to blame, in the order of reading.
    bad: Vec<usize>,
    /// The record in front of which it ends. This can be one that was not read yet, because there the share begins to count.
    at: usize,
}

impl Foreseen {
    /// `bad` are records of the chunk that are known to be to blame.
    pub(super) fn new(limit: Limit, bad: &[usize]) -> Self {
        let at = limit.first_over(&[], 0).map_or(usize::MAX, |(at, _)| at);
        let mut end = Foreseen {
            limit,
            bad: vec![],
            at,
        };
        for at in bad {
            end.sets_aside(*at);
        }
        end
    }

    pub(super) fn at(&self) -> usize {
        self.at
    }

    /// Whether the step ends in front of this record of the chunk.
    pub(super) fn is_behind(&self, at: usize) -> bool {
        at >= self.at
    }

    /// Whether nobody needs this record any more, because the one in front of which the step ends was read before it.
    pub(super) fn is_passed(&self, next: usize) -> bool {
        next > self.at
    }

    pub(super) fn is_at(&mut self, at: usize) {
        self.at = self.at.min(at);
    }

    /// This record is to blame. That makes one more of all behind it, and those before it stay what they are.
    pub(super) fn sets_aside(&mut self, at: usize) {
        let nth = self.bad.partition_point(|bad| *bad < at);
        self.bad.insert(nth, at);
        if let Some((over, _)) = self.limit.first_over(&self.bad, nth) {
            self.is_at(over);
        }
    }
}

impl TooMany {
    /// What is said about a record that is one of them.
    fn clause(self) -> String {
        match self {
            TooMany::Number(0, _) => String::new(),
            TooMany::Number(already, of) => {
                format!(", and {already} were set aside{of} before, which is the limit")
            }
            TooMany::Share(aside, of, most) => format!(
                ", and {aside} of {of} records would be set aside with it, which is more than the share of {most} that may be"
            ),
        }
    }

    /// The same if the record itself is a good one.
    fn sentence(self) -> String {
        match self {
            TooMany::Number(already, of) => {
                format!("{already} items were set aside{of}, which is the limit")
            }
            TooMany::Share(aside, of, most) => {
                format!(
                    "{aside} of {of} records were set aside, which is more than the share of {most} that may be"
                )
            }
        }
    }
}

impl Bad {
    /// Whether it counts towards the limit. One that is in doubt does not (R22).
    pub(super) fn counts(&self) -> bool {
        self.reject.kind != DOUBT
    }
}

/// Whether the step ends with an error, whoever is to blame: it is one of the engine, no use to go on, or the function has panicked.
pub(super) fn ends_the_step(error: &BoxError) -> bool {
    has::<Error>(&**error) || is_fatal(error) || has::<Panicked>(&**error)
}

/// Whether the job says of an error that it is no use to go on.
pub(super) fn is_fatal(error: &BoxError) -> bool {
    find_own::<Said>(&**error).is_some_and(|said| said.cause == Cause::Other)
}

/// Whether it says that the item is to blame.
pub(super) fn is_bad(error: &BoxError) -> bool {
    find_own::<Said>(&**error).is_some_and(|said| said.cause == Cause::Data)
}

/// Whether the function says that nothing went out.
pub(super) fn is_back(error: &BoxError) -> bool {
    find_own::<NotSent>(&**error).is_some()
}

/// What is said about something that went out and has got no answer, and what becomes of it (R23). `which` is a single item or a chunk.
pub(super) fn may_have_arrived(which: &str, doubt: Doubt) -> String {
    let next = match doubt {
        Doubt::Resend => ", and goes out again",
        Doubt::Record => ". It is recorded as in doubt, and the next start goes on behind it",
    };
    format!("{which} may have been sent{next}. The function has failed")
}

/// The kind of an item that may have been sent.
pub(super) const DOUBT: &str = "doubt";

pub(super) fn in_doubt(position: Value, reason: &str) -> Reject {
    Reject {
        position,
        kind: DOUBT,
        reason: reason.into(),
        item: None,
    }
}

impl Save {
    pub(super) fn add_doubt(&mut self, position: Value, reason: &str, item: Option<String>) {
        self.counts.in_doubt += 1;
        let reject = in_doubt(position, reason);
        self.rejects.push(Reject { item, ..reject });
    }
}

/// The note about items on their way out, and about those behind the position with which everything was done.
pub(super) fn note(
    old: &BTreeMap<String, Value>,
    new: &[Value],
    settled: &BTreeMap<String, Value>,
) -> Option<Value> {
    let maybe: Vec<_> = old.values().chain(new).collect();
    if settled.is_empty() {
        return (!maybe.is_empty()).then(|| json!({ "maybe": maybe }));
    }
    let settled: Vec<_> = settled.values().collect();
    Some(json!({ "maybe": maybe, "settled": settled }))
}
