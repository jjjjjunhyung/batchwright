//! How far the items of a part have come, and what is saved about them.

use super::Sizes;
use super::piece::Chunk;
use crate::error::{BoxError, Error, ErrorKind, NotSent, Result, Said, find_own};
use crate::held::Held;
use crate::json;
use crate::shared::{Patience, stopped};
use crate::store::{Cause, Counts, Done, Reject, Save};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fmt;
use tracing::warn;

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

    /// How many items may still be set aside after those that are saved, by the limit of the part and by that of the step.
    pub(super) async fn limit(&self, patience: Patience<'_>) -> Result<Limit, Error> {
        let already = self.counts.rejected;
        let part = Limit {
            more: self.sizes.max_rejects.saturating_sub(already),
            already,
            of: "",
        };
        let Some(most) = self.held.most_rejects else {
            return Ok(part);
        };
        let (shared, at) = (&self.held.shared, &self.held.claim.at);
        let count = || shared.store.rejected(at);
        let what = "count the items set aside";
        let already = shared.insist(patience, what, count).await?;
        let step = Limit {
            more: most.saturating_sub(already),
            already,
            of: " in all parts of the step",
        };
        Ok(if step.more < part.more { step } else { part })
    }

    /// Records a bad item, if there may be one more (R21). It comes after all that is in the chunk.
    pub(super) async fn set_aside<O, K>(
        &self,
        chunk: &mut Chunk<O, K>,
        kind: &'static str,
        position: Value,
        error: BoxError,
    ) -> Result<(), Error> {
        let here = chunk.rejects.iter().filter(|bad| bad.reject.kind != DOUBT);
        let here = here.count() as u64;
        let limit = self.limit(self.held.shared.asking()).await?;
        if here >= limit.more {
            let limit = limit.after(here);
            return Err(self.one_too_many(kind, &position, limit, chunk.again, error));
        }
        let reason = self.reason(chunk.again, &error);
        let reject = Reject {
            position,
            kind,
            reason,
            item: None,
        };
        chunk.record(reject, Some(error));
        Ok(())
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

    pub(super) fn one_too_many(
        &self,
        kind: &str,
        position: &Value,
        Limit { already, of, .. }: Limit,
        again: bool,
        error: BoxError,
    ) -> Error {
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
        let limit = match already {
            0 => String::new(),
            _ => format!(", and {already} were set aside{of} before, which is the limit"),
        };
        let what = format!("the item at {position} {action}{sent}{limit}");
        self.failed(what, error)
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

    /// The items that an earlier start may have sent, from its note, and those behind the position with which it was done.
    #[allow(clippy::type_complexity)]
    pub(super) fn noted<K: Serialize + DeserializeOwned>(
        &self,
    ) -> Result<(BTreeMap<String, Value>, BTreeMap<String, Value>), Error> {
        let Some(note) = &self.held.claim.sending else {
            return Ok(<_>::default());
        };
        let maybe = note.get("maybe").and_then(Value::as_array);
        let maybe = maybe.ok_or_else(|| {
            let what = format!("unknown note about sent items: {note}");
            self.error(ErrorKind::Tables, what)
        })?;
        let settled = note.get("settled").and_then(Value::as_array);
        let settled = settled.map_or(&[][..], Vec::as_slice);
        Ok((self.places::<K>(maybe)?, self.places::<K>(settled)?))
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
        Save {
            seq: self.seq + 1,
            source: new(is_known, &self.source),
            settings: new(has_settings, &self.settings),
            ..save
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
            save.add_doubt(place, why);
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

/// How many more items may be set aside.
#[derive(Debug, Clone, Copy)]
pub(super) struct Limit {
    pub(super) more: u64,
    /// How many there are.
    already: u64,
    /// Where these are, for errors.
    of: &'static str,
}

impl Limit {
    pub(super) fn after(self, more: u64) -> Self {
        let already = self.already + more;
        Limit { already, ..self }
    }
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
    pub(super) fn add_doubt(&mut self, position: Value, reason: &str) {
        self.counts.in_doubt += 1;
        self.rejects.push(in_doubt(position, reason));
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
