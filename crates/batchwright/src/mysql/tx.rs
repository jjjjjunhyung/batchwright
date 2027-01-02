//! The transactions in which the functions of a job work, and what became of them.

use super::answers::{int, is_true};
use super::calls::record;
use super::connections::{Answers, Lent, ROLLBACK, ask, ask_all, end_session};
use super::errors::{number, of_the_engine};
use super::statements::{self, BEGUN, COMMITTED, SAVE, SAVEPOINT, UNDONE, lock_of, text};
use super::{Known, Mysql};
use crate::shared::{lock, random};
use crate::store::{Claim, CommitError, Save, Settled};
use crate::{BoxError, Result};
use serde_json::Value;
use sqlx::mysql::MySqlRow;
use sqlx::{MySqlConnection, Row};
use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::{sleep, timeout};
use tracing::warn;

/// A transaction of MySQL or MariaDB. `&mut **tx` is the connection that sqlx wants.
///
/// Three things are not as in other databases:
///
/// - **After an error the transaction goes on.** Only the statement that has failed is undone. So a function that passes over an error, as
///   with `let _ = ..`, saves everything else, and the step counts all of its items as written. The engine notices most of these, and the log
///   has a warning then. Hand the error on with `?`, or return it for its item ([`write_each`](crate::Reading::write_each)), which
///   needs no savepoint if the item is one statement.
/// - **Some statements end the transaction**: `create table`, `alter table`, `truncate`, `lock tables` and all others that change more than
///   rows. What was done before them is committed then. The engine notices that and refuses the chunk. `delete from` can take the place
///   of `truncate`, and `create temporary table` changes nothing.
/// - **A table without transactions**, such as one of MyISAM, keeps what was written although the transaction is undone. Use InnoDB.
///
/// Between two statements it can wait for no longer than the [`lease`](crate::Job::lease), in whole seconds.
/// After that the server ends it, so that a process that was frozen holds nobody up. A function that
/// needs more time in between can say so first: `set session wait_timeout = 600`.
///
/// The session is in strict mode: a value that does not fit is an error, and is not cut off. The isolation level is the one that the
/// session had from the beginning, which is `repeatable read` unless the server says something else. It cannot be changed in the
/// function, because the transaction has begun by then. If several parts write to the same tables, `read committed` has fewer
/// deadlocks. They pass, so the engine writes the chunk again, but it takes time. Say it for all connections:
///
/// ```no_run
/// # use batchwright::{Result, mysql::{Mysql, pool_options}};
/// # async fn example() -> Result<()> {
/// let pool = pool_options().after_connect(|connection, _| Box::pin(async move {
///     let set = sqlx::query("set session transaction isolation level read committed");
///     set.execute(connection).await.map(drop)
/// }));
/// let store = Mysql::new(pool.connect("mysql://localhost/shop").await?);
/// # Ok(()) }
/// ```
///
/// Another function gets the same connection later. The usual settings are looked at: if one of them was changed, the connection is not
/// used again. But a temporary table, a user variable and a lock of `get_lock` stay there, so take them away at the end.
#[derive(Debug)]
pub struct MysqlTx {
    connection: Lent,
    /// No other transaction has the same.
    mark: i64,
    owner: i64,
    lease: Duration,
    /// Whether others can find the session by its lock.
    has_lock: bool,
    /// How often it had rolled back a transaction when this one began, with what the engine has rolled back since.
    rollbacks: i64,
    /// The same for what has failed in it.
    failed: Failed,
    /// Whether the session is not to be used again.
    is_spoiled: bool,
}

/// How often a session has undone a statement that has failed, and gone back to a savepoint.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Failed {
    statements: i64,
    savepoints: i64,
}

/// What a session says about all it has undone.
struct Undone {
    rollbacks: i64,
    failed: Failed,
}

impl Undone {
    fn of(rows: &[MySqlRow]) -> Result<Self, sqlx::Error> {
        let mut undone = Undone {
            rollbacks: 0,
            failed: Failed {
                statements: 0,
                savepoints: 0,
            },
        };
        for row in rows {
            let (name, count): (String, String) = (row.try_get(0)?, row.try_get(1)?);
            let count = count.parse().unwrap_or(0);
            match &*name.to_ascii_lowercase() {
                "com_rollback" => undone.rollbacks = count,
                "com_rollback_to_savepoint" => undone.failed.savepoints = count,
                _ => undone.failed.statements = count,
            }
        }
        Ok(undone)
    }
}

impl Deref for MysqlTx {
    type Target = MySqlConnection;
    fn deref(&self) -> &MySqlConnection {
        &self.connection
    }
}

impl DerefMut for MysqlTx {
    fn deref_mut(&mut self) -> &mut MySqlConnection {
        &mut self.connection
    }
}

/// How long the engine looks for the reason if a connection was lost. Without an answer it goes on with what it knows.
const LOOK: Duration = Duration::from_secs(5);

/// The server has undone the transaction, and the function has not said so. The same can work the next time.
fn undone_by_the_server() -> BoxError {
    let what = "the server has undone the transaction, for example after a deadlock. The function has passed over the error";
    sqlx::Error::Protocol(what.into()).into()
}

impl MysqlTx {
    /// Ends it without anything of it. The session goes back to the others, unless the function has done something in it that
    /// nobody knows.
    pub(super) async fn undo(mut self) {
        if self.is_spoiled {
            return;
        }
        let restore = Arc::clone(&self.connection.made.restore);
        let sql = format!(
            "{ROLLBACK}; do release_lock({}); {restore}",
            lock_of(self.owner)
        );
        if ask(&mut self, sql).await.is_ok() {
            self.connection.back();
        }
    }

    /// Marks a place to go back to. If the function has ended the transaction, whoever goes back there hears of it.
    pub(super) async fn mark_place(&mut self) -> Result<(), CommitError> {
        let marked = ask(self, SAVEPOINT.into()).await;
        marked
            .map(drop)
            .map_err(|e| CommitError::Refused(of_the_engine(e.into())))
    }
}

impl Mysql {
    pub(super) async fn begin_for(&self, claim: &Claim) -> Result<MysqlTx> {
        let known = self.known().await?;
        let (owner, lease, mark) = (claim.owner, claim.lease, random());
        let message = statements::begin(owner, lease, mark, claim.at.run);
        let first = known.sql(&message.text());
        let (mut connection, answers) = self.connections.lend(&first).await?;
        let Undone { rollbacks, failed } = Undone::of(&answers[BEGUN].rows)?;
        let lock = lock_of(owner);
        let mut has_lock = is_true(&answers[BEGUN + 1].rows[0], 0)?;
        if !has_lock {
            // The last transaction of the same owner was cut off, and the server still works on a statement of it.
            let _ = ask(&mut connection, end_session(&lock)).await;
            let again = ask(&mut connection, format!("select get_lock({lock}, 10)")).await?;
            has_lock = is_true(&again[0].rows[0], 0)?;
        }
        connection.lock = has_lock.then_some(lock);
        Ok(MysqlTx {
            connection,
            mark,
            owner,
            lease,
            has_lock,
            rollbacks,
            failed,
            is_spoiled: false,
        })
    }

    /// Comes back once the server does not know the session any more (R15).
    pub(super) fn until_gone(
        &self,
        tx: &MysqlTx,
    ) -> impl Future<Output = BoxError> + Send + use<'_> {
        let (owner, pause, has_lock) = (tx.owner, tx.lease / 3, tx.has_lock);
        async move {
            loop {
                sleep(pause).await;
                if let (true, Ok(Ok(false))) = (has_lock, timeout(pause, self.has(owner)).await) {
                    let what = "the server has ended the transaction, or another server has taken its place. A function can \
                                wait for no longer than the `lease` between two statements";
                    return what.into();
                }
            }
        }
    }

    /// Undoes what was done since the last mark. What has failed until then does not count any more.
    pub(super) async fn back_to_place(
        &self,
        tx: &mut MysqlTx,
        claim: &Claim,
    ) -> Result<(), CommitError> {
        let known = self.known().await.map_err(CommitError::Unknown)?;
        let (at, part) = (&claim.at, claim.part);
        let message = statements::back_to_savepoint(at.run, &at.step, part, claim.owner);
        let answers = match ask(tx, known.sql(&message.text())).await {
            Ok(answers) => answers,
            // The transaction is not there any more, or cannot say anything.
            Err(_) => return Err(self.why(known, tx, claim).await),
        };
        let undone = Undone::of(&answers[2].rows);
        tx.failed = undone.map_err(|e| CommitError::Unknown(e.into()))?.failed;
        match answers[1].rows.first().map(|row| is_true(row, 0)) {
            Some(Ok(true)) => Ok(()),
            Some(Ok(false)) => Err(CommitError::NotOwner),
            Some(Err(e)) => Err(CommitError::Unknown(e)),
            None => Err(CommitError::Unknown(busy())),
        }
    }

    pub(super) async fn save_and_commit(
        &self,
        mut tx: MysqlTx,
        claim: &Claim,
        save: &Save,
    ) -> Result<(), CommitError> {
        let known = self.known().await.map_err(CommitError::Refused)?;
        let mut saved = self.save_in(known, &mut tx, claim, save).await;
        if let Err(CommitError::NotOwner | CommitError::Refused(_)) = saved {
            saved = match (self.look_at(known, &mut tx, claim).await, saved) {
                (Ok(()), saved) => saved,
                // Nothing was committed, whatever the reason is.
                (Err(CommitError::Unknown(_)), Err(CommitError::Refused(e))) => {
                    Err(CommitError::Refused(e))
                }
                (Err(CommitError::Unknown(e)), _) => Err(CommitError::Refused(e)),
                (why, _) => why,
            };
        }
        if let Err(e) = saved {
            // What the function has done must not get lost because the step is cut off while this waits (R20).
            // The connection is closed instead.
            if !matches!(e, CommitError::Ended) {
                tx.undo().await;
            }
            return Err(e);
        }
        self.end_of(known, tx, claim, save).await
    }

    /// In a transaction that waits.
    pub(super) async fn settle_in(
        known: &Known,
        tx: &mut MySqlConnection,
        claim: &Claim,
        seq: i64,
    ) -> Result<Settled> {
        let sql = format!(
            "select owner, seq from batchwright_part where run = {} and step = {} and part = {} for update",
            claim.at.run,
            text(&claim.at.step),
            claim.part
        );
        let sql = known.sql(&sql);
        let mut found = ask(tx, format!("{sql} skip locked")).await?;
        if found[0].rows.is_empty() {
            // The lock is there as long as the lost transaction is. That ends with its session. If it is just being committed, it
            // comes to its end.
            let _ = ask(tx, end_session(&lock_of(claim.owner))).await;
            found = ask(tx, sql).await?;
        }
        Ok(match found[0].rows.first() {
            Some(row) if int(row, 0)? == claim.owner => match int(row, 1)? >= seq {
                true => Settled::Saved,
                false => Settled::NotSaved,
            },
            _ => Settled::NotOwner,
        })
    }

    /// Puts the save into the transaction.
    async fn save_in(
        &self,
        known: &Known,
        tx: &mut MysqlTx,
        claim: &Claim,
        save: &Save,
    ) -> Result<(), CommitError> {
        let refused = |e: sqlx::Error| CommitError::Refused(of_the_engine(e.into()));
        let number = |n: u64| i64::try_from(n).map_err(|e| CommitError::Refused(e.into()));
        let text = |value: &Option<Value>| value.as_ref().map(Value::to_string);
        let (at, counts) = (&claim.at, save.counts);
        let query = known.query(SAVE).bind(save.seq).bind(text(&save.position));
        let query = query.bind(text(&save.source)).bind(text(&save.settings));
        let query = query.bind(text(&save.sending));
        let query = query
            .bind(number(counts.read)?)
            .bind(number(counts.written)?);
        let query = query
            .bind(number(counts.rejected)?)
            .bind(number(counts.in_doubt)?);
        let query = query.bind(text(&save.output)).bind(save.done);
        let query = query.bind(at.run).bind(&*at.step).bind(claim.part);
        let query = query.bind(claim.owner).bind(save.seq - 1);
        let saved = query.execute(&mut **tx).await.map_err(refused)?;
        if saved.rows_affected() != 1 {
            return Err(CommitError::NotOwner);
        }
        let rejects = save.rejects.iter().cloned();
        let rejects = rejects.map(|reject| (at.clone(), claim.part, reject));
        let most_bytes = tx.connection.made.most_bytes;
        record(known, tx, most_bytes, rejects)
            .await
            .map_err(refused)?;
        // After the save, because from there on nobody can split a step inside of this part.
        if let Some(inside) = &save.inside {
            let within = (at.run, &*inside.within);
            let undone = Self::not_done(known, tx, within, &inside.begun, false).await;
            let undone = undone.map_err(CommitError::Refused)?;
            if !undone.is_empty() {
                let undone = undone.into_iter().map(|step| step.step);
                return Err(CommitError::Undone(undone.collect()));
            }
        }
        Ok(())
    }

    /// Commits a transaction in which everything was saved.
    async fn end_of(
        &self,
        known: &Known,
        mut tx: MysqlTx,
        claim: &Claim,
        save: &Save,
    ) -> Result<(), CommitError> {
        let (at, restore) = (&claim.at, Arc::clone(&tx.connection.made.restore));
        let lease = save.done.then(|| {
            let step = text(&at.step);
            format!(
                "run = {} and step = {step} and part = {} and owner = {}",
                at.run, claim.part, claim.owner
            )
        });
        let message = statements::commit(tx.mark, &lock_of(tx.owner), &restore, lease);
        let (answers, error) = ask_all(&mut tx, known.sql(&message.text())).await;
        if answers.len() > COMMITTED {
            // What comes after that does not matter.
            self.tell_what_has_failed(&tx, claim, save, &answers);
            if error.is_none() {
                tx.connection.back();
            }
            return Ok(());
        }
        let error = error.expect("there is one, or all statements would have an answer");
        if number(&error).is_none() {
            // All of them were on their way together, and nobody knows how far the server has come. But a function that has ended the
            // transaction before is not to be called again (R20).
            return Err(match self.why_lost(known, &tx, claim).await {
                Some(CommitError::Ended) => CommitError::Ended,
                _ => CommitError::Unknown(error.into()),
            });
        }
        if answers.len() == COMMITTED {
            return Err(CommitError::Unknown(error.into()));
        }
        match self.look_at(known, &mut tx, claim).await {
            Err(CommitError::Unknown(_)) | Ok(()) => {
                Err(CommitError::Refused(of_the_engine(error.into())))
            }
            why => why,
        }
    }

    /// An error does not end a transaction here. So a function can pass over one, and everything else is saved, although the step counts all of
    /// its items. Somebody should hear of that, once for each step. It is all right if the function has gone back to a savepoint after the
    /// error, or has returned it for its item.
    fn tell_what_has_failed(&self, tx: &MysqlTx, claim: &Claim, save: &Save, answers: &Answers) {
        let Some(Ok(Undone { failed, .. })) = answers.get(2).map(|status| Undone::of(&status.rows))
        else {
            return;
        };
        let has_said = save.rejects.iter().any(|reject| reject.kind == "write");
        let has_failed =
            failed.statements > tx.failed.statements && failed.savepoints == tx.failed.savepoints;
        if !has_failed || has_said || !lock(&self.told).insert(claim.at.clone()) {
            return;
        }
        warn!(
            step = &*claim.at.step,
            part = claim.part,
            failed = failed.statements - tx.failed.statements,
            "a statement has failed, and the function has gone on. What its other statements have written is saved"
        );
    }

    /// Whether a transaction that will be undone is still the one that the engine has begun, and the part still belongs to the same owner.
    pub(super) async fn look_at(
        &self,
        known: &Known,
        tx: &mut MysqlTx,
        claim: &Claim,
    ) -> Result<(), CommitError> {
        let (at, part) = (&claim.at, claim.part);
        let message = statements::still(at.run, &at.step, part, claim.owner);
        let is_there = match ask(tx, known.sql(&message.text())).await {
            Ok(answers) => match answers[2].rows.first().map(|row| is_true(row, 0)) {
                Some(Ok(true)) => return Ok(()),
                // Somebody else has the part, or is just changing its row.
                _ => true,
            },
            Err(_) => false,
        };
        match self.why(known, tx, claim).await {
            // Nobody has ended it but this call.
            CommitError::Refused(_) if is_there => Ok(()),
            why => Err(why),
        }
    }

    /// Why a transaction is not there any more, or cannot go on: the function has ended it, the part has another owner by now, or the server
    /// has undone it, for example after a deadlock. Undoes what is there now.
    async fn why(&self, known: &Known, tx: &mut MysqlTx, claim: &Claim) -> CommitError {
        let (at, part) = (&claim.at, claim.part);
        let what = statements::what_became(at.run, &at.step, part, claim.owner, tx.mark);
        // A function can have locked tables, and then no other one can be asked.
        let sql = format!("{ROLLBACK}; unlock tables; {what}; {UNDONE}");
        let answers = match ask(tx, known.sql(&sql)).await {
            Ok(answers) => answers,
            Err(e) => {
                tx.is_spoiled = true;
                let why = self.why_lost(known, tx, claim).await;
                return why.unwrap_or(CommitError::Unknown(e.into()));
            }
        };
        tx.rollbacks += 1;
        let found = async {
            let row = &answers[2].rows[0];
            let undone = Undone::of(&answers[3].rows)?;
            Ok((is_true(row, 0)?, is_true(row, 1)?, undone.rollbacks))
        };
        match found.await {
            Ok((was_committed, _, rollbacks)) if was_committed || rollbacks > tx.rollbacks => {
                tx.is_spoiled = true;
                CommitError::Ended
            }
            Ok((_, false, _)) => CommitError::NotOwner,
            Ok(_) => CommitError::Refused(undone_by_the_server()),
            Err(e) => CommitError::Unknown(e),
        }
    }

    /// The same for one whose connection is lost, as far as the database can tell. Whoever takes a part ends the session of its last owner,
    /// and the server ends one that is silent for too long, also after the function has ended the transaction itself.
    async fn why_lost(&self, known: &Known, tx: &MysqlTx, claim: &Claim) -> Option<CommitError> {
        let (at, part) = (&claim.at, claim.part);
        let what = statements::what_became(at.run, &at.step, part, claim.owner, tx.mark);
        let asked = async {
            // None of those that others could wait for while they have one themselves.
            let mut own = self.connections.own(&self.connections.questions).await?;
            let answers = ask(&mut own, known.sql(&what)).await?;
            own.back();
            let row = &answers[0].rows[0];
            Ok::<_, BoxError>((is_true(row, 0)?, is_true(row, 1)?))
        };
        match timeout(LOOK, asked).await {
            Ok(Ok((true, _))) => Some(CommitError::Ended),
            Ok(Ok((_, false))) => Some(CommitError::NotOwner),
            _ => None,
        }
    }

    /// Whether the session for this owner is still there. A server that only reads cannot tell, because the transactions of the
    /// engine are on another one.
    async fn has(&self, owner: i64) -> Result<bool> {
        let mut own = self.connections.own(&self.connections.questions).await?;
        let sql = format!(
            "select is_used_lock({}) is not null or cast(@@global.read_only as char) not in ('0', 'OFF')",
            lock_of(owner)
        );
        let answers = ask(&mut own, sql).await?;
        own.back();
        is_true(&answers[0].rows[0], 0)
    }
}

/// Somebody else is just changing the row of the part.
fn busy() -> BoxError {
    sqlx::Error::Protocol("the row of the part is locked by somebody else".into()).into()
}
