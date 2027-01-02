//! Finds a part that is free, and takes it (R11, R13).

use super::answers::{counts, int, is_true, json, small, words};
use super::connections::{COMMIT, Lent, ask, end_session};
use super::statements::{self, BEGIN, Free, Message, lock_of, text};
use super::{Known, Mysql, TOGETHER, is_at_work, state_of};
use crate::Result;
use crate::store::{Claim, StepId, Take, VANISHED_LIMIT};
use sqlx::MySqlConnection;
use sqlx::mysql::MySqlRow;
use std::time::Duration;

/// What is known about the lease of a part that somebody has had, see [`statements::used`].
pub(super) struct Used {
    pub step: String,
    pub part: i32,
    /// The owner that it has, or 0.
    owner: i64,
    /// Whether the caller could have it.
    pub is_free: bool,
    vanished: i32,
    /// How often something was saved for the part and inside of it when it was taken last.
    seq: i64,
    /// How often something was saved for the part itself, and with the steps inside of it as far as somebody has asked.
    own_saves: i64,
    saves: i64,
    /// The last one who has had the part, and whether his session is still there.
    last: i64,
    is_left_open: bool,
}

impl Used {
    pub(super) fn of(row: &MySqlRow) -> Result<Self> {
        let saves = int(row, 6)?;
        Ok(Used {
            step: words(row, 0)?,
            part: small(row, 1)?,
            owner: int(row, 2)?,
            is_free: is_true(row, 3)?,
            vanished: small(row, 4)?,
            seq: int(row, 5)?,
            own_saves: saves,
            saves,
            last: int(row, 7)?,
            is_left_open: is_true(row, 8)?,
        })
    }

    /// How many owners in a row have vanished without having saved anything, if `owner` takes the part now (R13).
    pub(super) fn vanished_for(&self, owner: i64) -> i32 {
        match self.owner {
            _ if self.saves > self.seq => 0,
            last if last == 0 || last == owner => self.vanished,
            _ => self.vanished + 1,
        }
    }

    /// Adds what was saved inside of these parts, where it makes a difference.
    pub(super) async fn add_what_is_inside(
        known: &Known,
        connection: &mut MySqlConnection,
        (run, owner): (i64, i64),
        used: &mut [Used],
    ) -> Result<()> {
        let of_matter = used.iter().enumerate().filter(|(_, one)| {
            let is_later = one.vanished > 0 || ![0, owner].contains(&one.owner);
            one.is_free && one.saves <= one.seq && is_later
        });
        let questions: Vec<_> = of_matter
            .map(|(number, one)| statements::inside(number, run, &one.step, one.part))
            .collect();
        for some in questions.chunks(200) {
            let answers = ask(connection, known.sql(&some.join(" union all "))).await?;
            for row in &answers[0].rows {
                used[usize::try_from(int(row, 0)?)?].saves += int(row, 1)?;
            }
        }
        Ok(())
    }
}

impl Mysql {
    /// Nothing if somebody else was faster. Begins and ends its transaction itself, because that goes together with its first and its last
    /// question.
    ///
    /// Each statement sees what was committed by then. So a part that somebody takes between two of them can be missing in both answers, and
    /// what is left has to come out of one statement.
    pub(super) async fn try_to_take(
        &self,
        known: &Known,
        at: &StepId,
        (start, owner, lease): (i64, i64, Duration),
        (except, seen): (&[i32], &[String]),
    ) -> Result<Option<Take>> {
        let (run, step) = (at.run, &*at.step);
        let mut message = Message::new(&BEGIN);
        // The run comes first, as everywhere, so that this never waits for `abandon` or `finish` with something in its hands.
        let state = message.add(state_of(run, TOGETHER));
        let works = message.add(is_at_work(run, start));
        let used = message.add(statements::used(
            run,
            &format!("l.step = {}", text(step)),
            owner,
        ));
        let fresh = message.add(statements::fresh(run, step, except));
        let before = (!seen.is_empty()).then(|| message.add(statements::steps_of(run, seen)));
        let (mut tx, answers) = self.connections.lend(&known.sql(&message.text())).await?;
        let looked = async {
            let (Some(state), Some(_)) = (answers[state].rows.first(), answers[works].rows.first())
            else {
                return Ok(Err(Some(Take::Closed)));
            };
            let is_open = words(state, 0)? == "open";
            let used = answers[used].rows.iter().map(Used::of);
            let mut used = used.collect::<Result<Vec<_>>>()?;
            let lost = match before {
                Some(before) => Self::lost(seen, &answers[before].rows)?,
                None => vec![],
            };
            if is_open {
                Used::add_what_is_inside(known, &mut tx, (run, owner), &mut used).await?;
                let free = Way::all(&used, &answers[fresh].rows, owner, except)?;
                // Before anything else, because a part that is there can need what an earlier step has done.
                if !free.is_empty() {
                    return Ok(match lost.is_empty() {
                        true => Ok(free),
                        false => Err(Some(Take::Undone(lost))),
                    });
                }
            }
            // Most calls find a part, and do not have to ask for this. What was seen before can be over by now.
            let sql = format!(
                "select parts from batchwright_step where run = {run} and step = {}; {}",
                text(step),
                statements::left(run, step, owner, except)
            );
            let answers = ask(&mut tx, known.sql(&sql)).await?;
            let is_there = !answers[0].rows.is_empty();
            let left = answers[1].rows.iter().map(Used::of);
            let mut left = left.collect::<Result<Vec<_>>>()?;
            Ok(Err(if is_there && left.is_empty() {
                let done = Self::done_on(known, &mut tx, at).await?;
                let done = done.map(Take::Done);
                done.or((!is_open).then_some(Take::Closed))
            } else if !is_open {
                Some(Take::Closed)
            } else if !is_there {
                Some(Take::NotSplit)
            } else if left.iter().any(|one| !one.is_free) {
                // One of the others could be there in a moment, if only this call has not seen it.
                Some(match lost.is_empty() {
                    true => Take::Wait,
                    false => Take::Undone(lost),
                })
            } else {
                left.retain(|one| !except.contains(&one.part));
                Used::add_what_is_inside(known, &mut tx, (run, owner), &mut left).await?;
                // One of them could be taken by now.
                let is_given_up = |one: &Used| one.vanished_for(owner) >= VANISHED_LIMIT;
                let is_all = left.iter().all(is_given_up);
                let mut given_up: Vec<_> = left.iter().map(|one| one.part).collect();
                given_up.sort_unstable();
                is_all.then_some(Take::Left(given_up))
            }))
        };
        let looked: Result<Result<Vec<Way>, Option<Take>>> = looked.await;
        let free = match looked {
            Ok(Ok(free)) => free,
            other => {
                tx.rollback().await;
                return other.map(|take| take.err().flatten());
            }
        };
        let taken = Self::take_one(known, &mut tx, at, (start, owner, lease), &free).await;
        match taken {
            Ok(taken) => {
                tx.back();
                Ok(taken.map(Take::Part))
            }
            Err(e) => {
                tx.rollback().await;
                Err(e)
            }
        }
    }

    /// Takes the first of these parts and commits, unless somebody else has it by now.
    async fn take_one(
        known: &Known,
        tx: &mut Lent,
        at: &StepId,
        (start, owner, lease): (i64, i64, Duration),
        free: &[Way],
    ) -> Result<Option<Claim>> {
        let (run, step, first) = (at.run, &*at.step, &free[0]);
        // If nobody has had it yet, each of those behind it is as good if somebody else is just taking it.
        let parts = free.iter().take_while(|way| way.is_new && first.is_new);
        let parts: Vec<_> = parts.map(|way| way.part).collect();
        let mut saves = first.own_saves;
        if !first.is_new {
            if first.is_left_open {
                // What the last owner has left open ends with his session. He cannot save anything any more once this has the part.
                let _ = ask(tx, end_session(&known.sql(&lock_of(first.last_owner)))).await;
            }
            let inside = statements::inside(0, run, step, first.part);
            saves += int(&ask(tx, known.sql(&inside)).await?[0].rows[0], 1)?;
        }
        let lease = lease.saturating_mul(1 << first.vanished[1]);
        let free = Free {
            parts: if first.is_new { &parts } else { &[first.part] },
            last: first.owner,
            vanished: first.vanished,
            seq: (!first.is_new).then_some(first.own_saves),
            saves,
        };
        let mut message = statements::take(run, step, start, owner, &free, lease);
        let taken = message.add(statements::taken(run, step));
        message.add(COMMIT);
        message.add(&*tx.made.restore);
        let answers = ask(tx, known.sql(&message.text())).await?;
        let Some(row) = answers[taken].rows.first() else {
            return Ok(None);
        };
        let mut claim = Claim::new(at.clone(), small(row, 0)?, owner);
        claim.seq = int(row, 1)?;
        claim.input = json(row, 2)?.unwrap_or_default();
        claim.source = json(row, 3)?;
        claim.position = json(row, 4)?;
        claim.sending = json(row, 5)?;
        claim.counts = counts(row, 6)?;
        claim.settings = json(row, 10)?;
        claim.again = is_true(row, 11)?;
        claim.parts = small(row, 12)?;
        (claim.lease, claim.saves) = (lease, saves);
        Ok(Some(claim))
    }
}

/// A part that the caller can take, and how.
struct Way {
    part: i32,
    /// Whether nobody has had it yet.
    is_new: bool,
    /// The owner that the lease has, or 0.
    owner: i64,
    /// What the lease has, and what it gets.
    vanished: [i32; 2],
    own_saves: i64,
    last_owner: i64,
    is_left_open: bool,
}

impl Way {
    /// All of them, in the order in which they are to be taken: the one that the caller has already, because the answer to an earlier call was
    /// lost, then those that lost the fewest owners, and of these the one with the lowest number (R13).
    fn all(used: &[Used], fresh: &[MySqlRow], owner: i64, except: &[i32]) -> Result<Vec<Self>> {
        let of_used = used
            .iter()
            .filter(|one| one.is_free && !except.contains(&one.part));
        let of_used = of_used.map(|one| Way {
            part: one.part,
            is_new: false,
            owner: one.owner,
            vanished: [one.vanished, one.vanished_for(owner)],
            own_saves: one.own_saves,
            last_owner: one.last,
            is_left_open: one.is_left_open,
        });
        let mut all: Vec<_> = of_used
            .filter(|way| way.vanished[1] < VANISHED_LIMIT)
            .collect();
        for row in fresh {
            let last_owner = int(row, 1)?;
            all.push(Way {
                part: small(row, 0)?,
                is_new: last_owner == 0,
                owner: 0,
                vanished: [0, 0],
                own_saves: int(row, 2)?,
                last_owner,
                is_left_open: is_true(row, 3)?,
            });
        }
        all.sort_by_key(|way| (way.owner != owner, way.vanished[1], way.part));
        Ok(all)
    }
}
