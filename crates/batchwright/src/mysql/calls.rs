//! The work of the calls.

use super::answers::{count, counts, int, is_true, json, small, words, words_if_any};
use super::connections::{COMMIT, ask};
use super::errors::{TWICE, number};
use super::statements::{self, Message, RENEWED_AT_ONCE, from_now, its, micros, text};
use super::{ALONE, Known, Mysql, TOGETHER, is_at_work, is_not_open, misuse, state_of};
use crate::store::{
    Beat, Claim, Done, Ending, Finished, Opened, Other, Reject, RunState, StepId, TAKEN_OUT,
    Totals, Unfinished, Work, host, left_in_doubt, unknown_state,
};
use crate::{Error, ErrorKind, Result};
use serde_json::Value;
use sqlx::mysql::MySqlRow;
use sqlx::{AssertSqlSafe, MySqlConnection};
use std::collections::{BTreeSet, HashSet};
use std::time::Duration;
use tokio::time::sleep;

/// The highest round of a run. Nobody can take or split anything in it until the end of the transaction that has found it.
pub(super) struct Locked {
    pub run: i64,
    pub round: i64,
    pub state: String,
}

impl Locked {
    pub(super) async fn find(
        known: &Known,
        tx: &mut MySqlConnection,
        (job, key): (&str, &str),
    ) -> Result<Self> {
        let highest =
            "from batchwright_run where job = ? and `key` = ? order by round desc limit 1";
        loop {
            let query = known.query(&format!("select run, round, state {highest} for update"));
            let found = query.bind(job).bind(key).fetch_optional(&mut *tx).await?;
            let Some(row) = found else {
                return Err(misuse(format!("there is no run `{key}` of `{job}`")));
            };
            let (run, round, state) = (int(&row, 0)?, int(&row, 1)?, words(&row, 2)?);
            // Somebody can have begun the run anew while this has waited for the last round.
            let query = known.query(&format!("select round {highest}"));
            let row = query.bind(job).bind(key).fetch_one(&mut *tx).await?;
            if int(&row, 0)? != round {
                continue;
            }
            return match state.as_str() {
                "open" | "completed" | "abandoned" => Ok(Locked { run, round, state }),
                other => Err(unknown_state(other).into()),
            };
        }
    }
}

/// Refuses texts that the server does not take. It would close the connection while they are on their way, which looks like any lost one.
pub(super) fn can_be_sent(bytes: usize, most_bytes: usize) -> Result<()> {
    // The rest of the statement has its place as well.
    if bytes + 20_000 <= most_bytes {
        return Ok(());
    }
    Err(misuse(format!(
        "what is to be stored has {bytes} bytes together, and the database takes {most_bytes} at once (`max_allowed_packet`)"
    )))
}

/// Writes rows with data in them, in as many statements as it takes. What one may have is limited by the server.
struct Rows {
    /// Everything up to the word `values`.
    head: String,
    /// What one message can have.
    most_bytes: usize,
    rows: Vec<(String, Vec<Option<String>>)>,
    bytes: usize,
}

impl Rows {
    /// A statement can have 65,535 values. With fewer rows the next one is not much slower.
    const MOST: usize = 10_000;

    fn new(head: String, most_bytes: usize) -> Self {
        Rows {
            head,
            most_bytes,
            rows: vec![],
            bytes: 0,
        }
    }

    /// `row` has a `?` for each of the values.
    async fn add(
        &mut self,
        connection: &mut MySqlConnection,
        row: String,
        values: Vec<Option<String>>,
    ) -> Result<()> {
        let bytes = row.len() + values.iter().flatten().map(String::len).sum::<usize>();
        can_be_sent(bytes, self.most_bytes)?;
        let bound: usize = self.rows.iter().map(|(_, values)| values.len()).sum();
        // The statement has more in it than the values.
        let is_full = self.rows.len() >= Self::MOST
            || self.bytes + bytes > self.most_bytes / 2
            || bound + values.len() > usize::from(u16::MAX);
        if is_full && !self.rows.is_empty() {
            self.write(connection).await?;
        }
        self.bytes += bytes;
        self.rows.push((row, values));
        Ok(())
    }

    async fn write(&mut self, connection: &mut MySqlConnection) -> Result<()> {
        let rows = std::mem::take(&mut self.rows);
        self.bytes = 0;
        if rows.is_empty() {
            return Ok(());
        }
        let (texts, values): (Vec<_>, Vec<_>) = rows.into_iter().unzip();
        let sql = format!("{} values {}", self.head, texts.join(", "));
        // It is another statement each time, so it is no use to keep it.
        let mut query = sqlx::query(AssertSqlSafe(sql)).persistent(texts.len() == 1);
        for value in values.into_iter().flatten() {
            query = query.bind(value);
        }
        query.execute(connection).await?;
        Ok(())
    }
}

/// How many characters the name of a step can have, with those of everything around it. An index does not take more.
const LONGEST: usize = 750;

/// Refuses a step whose name cannot be stored.
fn fits(step: &str) -> Result<()> {
    let length = step.chars().count();
    if length <= LONGEST {
        return Ok(());
    }
    let begin: String = step.chars().take(50).collect();
    Err(misuse(format!(
        "the name of a step has {length} characters together with the names of the steps around it, and the database can store {LONGEST}. \
         It begins with `{begin}`"
    )))
}

/// Records items that were set aside.
pub(super) async fn record(
    known: &Known,
    connection: &mut MySqlConnection,
    most_bytes: usize,
    rejects: impl Iterator<Item = (StepId, i32, Reject)>,
) -> Result<()> {
    let head = "insert into batchwright_reject (run, step, part, position, kind, reason, created_at, item)";
    let mut rows = Rows::new(known.sql(head), most_bytes);
    for (at, part, reject) in rejects {
        let row = format!(
            "({}, {}, {part}, ?, '{}', ?, utc_timestamp(6), ?)",
            at.run,
            text(&at.step),
            reject.kind
        );
        let values = vec![
            Some(reject.position.to_string()),
            Some(reject.reason),
            reject.item,
        ];
        rows.add(connection, row, values).await?;
    }
    rows.write(connection).await
}

/// The statements that several calls have in common. All of them on a connection that the caller has.
impl Mysql {
    /// Of these steps those that are not done, or not there (R12).
    pub(super) fn lost(seen: &[String], rows: &[MySqlRow]) -> Result<Vec<String>> {
        let mut done = HashSet::new();
        for row in rows {
            if !is_true(row, 1)? {
                done.insert(words(row, 0)?);
            }
        }
        let lost = seen.iter().filter(|step| !done.contains(*step));
        Ok(lost.cloned().collect())
    }

    /// The steps that are not done from `within` on, and after them those of `begun` that are not there.
    pub(super) async fn not_done(
        known: &Known,
        connection: &mut MySqlConnection,
        (run, within): (i64, &str),
        begun: &[String],
        only_here: bool,
    ) -> Result<Vec<Unfinished>> {
        let mut message = Message::new(&[]);
        message.add(statements::unfinished(run, within, only_here));
        if !begun.is_empty() {
            message.add(statements::steps_of(run, begun));
        }
        let answers = ask(connection, known.sql(&message.text())).await?;
        let steps = answers[0].rows.iter().map(|row| {
            Ok(Unfinished {
                step: words(row, 0)?,
                owned: is_true(row, 1)?,
            })
        });
        let mut steps = steps.collect::<Result<Vec<_>>>()?;
        if let Some(there) = answers.get(1) {
            let there = there.rows.iter().map(|row| words(row, 0));
            let there = there.collect::<Result<HashSet<_>>>()?;
            let missing: BTreeSet<_> = begun.iter().filter(|step| !there.contains(*step)).collect();
            steps.extend(missing.into_iter().map(|step| Unfinished {
                step: step.clone(),
                owned: false,
            }));
        }
        Ok(steps)
    }

    /// Locks the run, and returns its state if it knows the start and that has not ended. `lock` says whether others can do so as well.
    async fn at_work(
        known: &Known,
        tx: &mut MySqlConnection,
        (run, start): (i64, i64),
        lock: &str,
    ) -> Result<Option<String>> {
        // Two statements, because the second one has to see what was done while the first one has waited.
        let sql = format!("{}; {}", state_of(run, lock), is_at_work(run, start));
        let answers = ask(tx, known.sql(&sql)).await?;
        match (answers[0].rows.first(), answers[1].rows.first()) {
            (Some(row), Some(_)) => Ok(Some(words(row, 0)?)),
            _ => Ok(None),
        }
    }

    /// Lets nobody save anything for this step or inside of it any more until the transaction ends.
    async fn hold(known: &Known, tx: &mut MySqlConnection, run: i64, step: &str) -> Result<()> {
        let its = its(run, step);
        let sql =
            format!("select count(*) from batchwright_part where {its} and done = 0 for update");
        ask(tx, known.sql(&sql)).await?;
        Ok(())
    }

    /// Whether a step is there, whether it is done, and whether somebody works on it or inside of it.
    async fn state_of_step(
        known: &Known,
        connection: &mut MySqlConnection,
        run: i64,
        step: &str,
    ) -> Result<(bool, bool, bool)> {
        let sql = format!(
            "{}; select exists (
                select 1 from batchwright_lease where {} and owner <> 0 and until >= utc_timestamp(6)
            )",
            statements::steps_of(run, &[step.to_owned()]),
            its(run, step)
        );
        let answers = ask(connection, known.sql(&sql)).await?;
        let is_owned = is_true(&answers[1].rows[0], 0)?;
        match answers[0].rows.first() {
            Some(row) => Ok((true, !is_true(row, 1)?, is_owned)),
            None => Ok((false, false, is_owned)),
        }
    }

    /// Ends a step that is not done without a result, with what is inside of it. Nobody saves anything for it, see
    /// [`hold`](Self::hold).
    async fn end_step(
        known: &Known,
        tx: &mut MySqlConnection,
        (run, step, failure): (i64, &str, &str),
        most_bytes: usize,
    ) -> Result<()> {
        let its = its(run, step);
        // Those that have a part which is not done, as long as that can be seen.
        let query = known.query(&format!(
            "update batchwright_step s set s.failure = ? where {its} and exists (
                select 1 from batchwright_part p where p.run = s.run and p.step = s.step and p.done = 0
            )"
        ));
        query.bind(failure).execute(&mut *tx).await?;
        let sql = format!(
            "select step, part, sending from batchwright_part where {its} and done = 0 and sending is not null order by step, part"
        );
        let answers = ask(tx, known.sql(&sql)).await?;
        let (mut rejects, mut changes) = (vec![], vec![]);
        for row in &answers[0].rows {
            let (step, part) = (words(row, 0)?, small(row, 1)?);
            let left = left_in_doubt(&json(row, 2)?.unwrap_or_default())?;
            changes.push(format!(
                "update batchwright_part set in_doubt = in_doubt + {} where run = {run} and step = {} and part = {part}",
                left.len(),
                text(&step)
            ));
            let at = StepId {
                run,
                step: step.into(),
            };
            rejects.extend(left.into_iter().map(|reject| (at.clone(), part, reject)));
        }
        record(known, tx, most_bytes, rejects.into_iter()).await?;
        for some in changes.chunks(200) {
            ask(tx, known.sql(&some.join("; "))).await?;
        }
        // Its owners find that the parts are not their own any more.
        let sql = format!(
            "update batchwright_part set owner = 0, done = 1, sending = null where {its} and done = 0;
            delete from batchwright_lease where {its}"
        );
        ask(tx, known.sql(&sql)).await?;
        Ok(())
    }

    /// Whether nobody has begun the step under one of its older names. Nobody can do it after this, if the transaction is
    /// committed (R8). The run has to be locked before, so that only one does this at a time.
    async fn takes_names(
        known: &Known,
        tx: &mut MySqlConnection,
        at: &StepId,
        start: i64,
        formerly: &[String],
    ) -> Result<bool> {
        let (run, step) = (at.run, text(&at.step));
        if formerly.is_empty() {
            return Ok(true);
        }
        let there = statements::steps_of(run, &[at.step.to_string()]);
        if !ask(tx, known.sql(&there)).await?[0].rows.is_empty() {
            return Ok(true);
        }
        // One that is too long cannot be there.
        let older = formerly.iter().filter(|name| fits(name).is_ok());
        let older: BTreeSet<_> = older.collect();
        if older.is_empty() {
            return Ok(true);
        }
        let rows = older.iter().map(|name| {
            let name = text(name);
            format!("({run}, {name}, 0, {start}, utc_timestamp(6), {step})")
        });
        // A row that is there stays as it is. Another one of these names can have become another name for one of them: then it is that
        // one that counts.
        let sql = format!(
            "insert into batchwright_step (run, step, parts, start, created_at, renamed_to) values {} on duplicate key update run = run;
            select renamed_to from batchwright_step where run = {run} and step in ({})",
            statements::list(rows, ""),
            statements::names(formerly)
        );
        for row in &ask(tx, known.sql(&sql)).await?[1].rows {
            match words_if_any(row, 0)? {
                Some(name) if name == *at.step || formerly.contains(&name) => {}
                _ => return Ok(false),
            }
        }
        Ok(true)
    }

    /// What a step came to, if all its parts are done.
    pub(super) async fn done_on(
        known: &Known,
        connection: &mut MySqlConnection,
        at: &StepId,
    ) -> Result<Option<Done>> {
        let sql = known.sql(&statements::done(at.run, &at.step));
        let answers = ask(connection, sql).await?;
        let Some(row) = answers[0].rows.first() else {
            return Ok(None);
        };
        if int(row, 0)? != int(row, 2)? {
            return Ok(None);
        }
        // With several parts nobody could tell whose it is.
        let output = match int(row, 1)? {
            1 => json(row, 3)?,
            _ => None,
        };
        Ok(Some(Done {
            output: output.unwrap_or_default(),
            counts: counts(row, 4)?,
            failure: words_if_any(row, 8)?,
            renamed_to: words_if_any(row, 9)?,
        }))
    }
}

/// The work of the calls. Each of these is for a transaction that the caller has begun and ends, unless it says something else.
impl Mysql {
    /// Nothing if somebody has changed the run meanwhile. Then all of it has to be done anew.
    pub(super) async fn open_in(
        known: &Known,
        tx: &mut MySqlConnection,
        (job, key): (&str, &str),
        params: &Value,
        (start, lease, alone): (i64, Duration, bool),
    ) -> Result<Option<Opened>> {
        let highest = known.sql(
            "select run, params is null from batchwright_run where job = ? and `key` = ? order by round desc limit 1",
        );
        let highest = async |tx: &mut MySqlConnection| {
            let query = sqlx::query(AssertSqlSafe(highest.clone()));
            query.bind(job).bind(key).fetch_optional(tx).await
        };
        let run = match highest(tx).await? {
            Some(row) => {
                let run = int(&row, 0)?;
                // `again` leaves the parameters to the next start. This comes before the lock that several can have, because two of them
                // would wait for each other.
                if is_true(&row, 1)? {
                    let query = known.query(
                        "update batchwright_run set params = ? where run = ? and params is null",
                    );
                    query
                        .bind(params.to_string())
                        .bind(run)
                        .execute(&mut *tx)
                        .await?;
                }
                run
            }
            None => {
                let query = known.query(
                    "insert into batchwright_run (job, `key`, params, created_at) values (?, ?, ?, utc_timestamp(6))",
                );
                let made = query.bind(job).bind(key).bind(params.to_string());
                let run = match made.execute(&mut *tx).await {
                    Ok(made) => i64::try_from(made.last_insert_id())?,
                    Err(e) if number(&e) == Some(TWICE) => return Ok(None),
                    Err(e) => return Err(e.into()),
                };
                // This process can have stood still since it has looked. If others have begun the run anew and have deleted its first round
                // in that time, there would be two that are open.
                match highest(tx).await? {
                    Some(row) if int(&row, 0)? == run => run,
                    _ => return Ok(None),
                }
            }
        };
        // Of two starts that want to be alone, the second one waits here until the first one is written down.
        let lock = if alone { ALONE } else { TOGETHER };
        let sql =
            format!("select state, params, value from batchwright_run where run = {run} {lock}");
        let answers = ask(tx, known.sql(&sql)).await?;
        let Some(row) = answers[0].rows.first() else {
            return Ok(None);
        };
        let Some(first) = json(row, 1)? else {
            return Ok(None);
        };
        let (mut other, mut totals) = (None, Totals::default());
        let state = match &*words(row, 0)? {
            "completed" => {
                totals = Self::totals(known, tx, run).await?;
                RunState::Completed(json(row, 2)?.unwrap_or_default())
            }
            "abandoned" => RunState::Abandoned,
            "open" => {
                if alone {
                    other = Self::in_the_way(known, tx, run, start).await?;
                }
                if other.is_none() {
                    ask(
                        tx,
                        known.sql(&statements::start(run, start, &host(), lease)),
                    )
                    .await?;
                }
                RunState::Open
            }
            other => return Err(unknown_state(other).into()),
        };
        Ok(Some(Opened {
            run,
            state,
            params: first,
            other,
            totals,
        }))
    }

    /// What was done in the run. It is locked, so it is there.
    async fn totals(known: &Known, tx: &mut MySqlConnection, run: i64) -> Result<Totals> {
        let answers = ask(tx, known.sql(&statements::totals(run))).await?;
        let row = answers[0].rows.first().ok_or("the run is gone")?;
        Ok(Totals {
            counts: counts(row, 0)?,
            left_out: count(row, 4)?,
        })
    }

    /// Another start that is at work on the run, unless this one is written down already. Then nobody is in its way, unless its lease is
    /// over: others can have begun since then (R2).
    async fn in_the_way(
        known: &Known,
        tx: &mut MySqlConnection,
        run: i64,
        start: i64,
    ) -> Result<Option<Other>> {
        let answers = ask(tx, known.sql(&statements::others(run, start))).await?;
        let (Some(row), None) = (answers[0].rows.first(), answers[1].rows.first()) else {
            return Ok(None);
        };
        Ok(Some(Other {
            host: words(row, 0)?,
            heard: int(row, 1)?,
            left: Duration::from_micros(int(row, 2)?.try_into().unwrap_or(0)),
        }))
    }

    pub(super) async fn finish_in(
        known: &Known,
        tx: &mut MySqlConnection,
        (run, start): (i64, i64),
        ending: &Ending,
        begun: &[String],
        most_bytes: usize,
    ) -> Result<Finished> {
        // From here on nobody can split a step, so what is done stays all there is.
        let sql = format!(
            "{}; select 1 from batchwright_start where start = {start} and run = {run}",
            state_of(run, ALONE)
        );
        let answers = ask(tx, known.sql(&sql)).await?;
        let state = match (answers[0].rows.first(), answers[1].rows.first()) {
            (Some(row), Some(_)) => Some(words(row, 0)?),
            _ => None,
        };
        let is_completed = matches!(ending, Ending::Completed(_));
        let (ending, failure) = match (ending, state.as_deref()) {
            (Ending::Completed(_), None) => {
                let what = "the database does not know this start any more, so it has lost its last commits, probably in a \
                            failover";
                return Err(Error::new(ErrorKind::Database, what).into());
            }
            (_, None) => return Ok(Finished::Ended),
            (Ending::Completed(_), Some("abandoned")) => {
                return Err(Error::new(ErrorKind::Abandoned, "the run was given up").into());
            }
            (Ending::Completed(_), Some(other)) if !["open", "completed"].contains(&other) => {
                return Err(unknown_state(other).into());
            }
            (Ending::Completed(value), Some(state)) => {
                if state == "open" {
                    let undone = Self::not_done(known, tx, (run, ""), begun, false).await?;
                    if !undone.is_empty() {
                        let undone = undone.into_iter().map(|step| step.step);
                        return Ok(Finished::Undone(undone.collect()));
                    }
                    let value = value.to_string();
                    can_be_sent(value.len(), most_bytes)?;
                    let query = known.query(&statements::complete(run)).persistent(false);
                    query.bind(value).execute(&mut *tx).await?;
                    // One can be left of a part whose process has died, or lost its connection, right after the last save.
                    let left = format!("delete from batchwright_lease where run = {run}");
                    ask(tx, known.sql(&left)).await?;
                }
                ("completed", None)
            }
            (Ending::AlreadyCompleted, _) => ("completed", None),
            (Ending::Stopped(why), _) => ("stopped", why.as_ref()),
            (Ending::Failed(failure), _) => ("failed", Some(failure)),
            (Ending::Refused(why), _) => ("refused", Some(why)),
        };
        let free = format!(
            "update batchwright_lease set owner = 0 where run = {run} and start = {start} and owner <> 0"
        );
        ask(tx, known.sql(&free)).await?;
        let ended = "update batchwright_start set ended_at = utc_timestamp(6), ending = ?, failure = ? where start = ?";
        let ended = known.query(ended).bind(ending).bind(failure).bind(start);
        ended.execute(&mut *tx).await?;
        match is_completed {
            true => Ok(Finished::Completed(Self::totals(known, tx, run).await?)),
            false => Ok(Finished::Ended),
        }
    }

    /// Returns the steps that are not done any more, and whether anything was stored.
    pub(super) async fn split_in(
        known: &Known,
        tx: &mut MySqlConnection,
        (at, start, inputs): (&StepId, i64, &[Value]),
        around: Option<&Claim>,
        (seen, formerly): (&[String], &[String]),
        most_bytes: usize,
    ) -> Result<(Vec<String>, bool)> {
        fits(&at.step)?;
        let (run, step) = (at.run, text(&at.step));
        // Nobody else looks at the names of steps while this one takes some.
        let lock = if formerly.is_empty() { TOGETHER } else { ALONE };
        let state = Self::at_work(known, tx, (run, start), lock).await?;
        if state.as_deref() != Some("open")
            || !Self::takes_names(known, tx, at, start, formerly).await?
        {
            return Ok((vec![], false));
        }
        if !seen.is_empty() {
            let answers = ask(tx, known.sql(&statements::steps_of(run, seen))).await?;
            let lost = Self::lost(seen, &answers[0].rows)?;
            if !lost.is_empty() {
                return Ok((lost, false));
            }
        }
        if let Some(around) = around {
            // Nobody can take the part while its row is locked, so what is split belongs to the one who has it. The heartbeat changes the
            // other row, so nobody waits for that one.
            let sql = format!(
                "select 1 from batchwright_part where run = {} and step = {} and part = {} and owner = {owner} and exists (
                    select 1 from batchwright_lease where holder = {owner}
                ) lock in share mode",
                around.at.run,
                text(&around.at.step),
                around.part,
                owner = around.owner
            );
            if ask(tx, known.sql(&sql)).await?[0].rows.is_empty() {
                return Ok((vec![], false));
            }
        }
        let sql = format!(
            "insert into batchwright_step (run, step, parts, start, created_at) values ({run}, {step}, {}, {start}, utc_timestamp(6))",
            inputs.len()
        );
        match ask(tx, known.sql(&sql)).await {
            Err(e) if number(&e) == Some(TWICE) => return Ok((vec![], false)),
            made => made?,
        };
        let head = known.sql("insert into batchwright_part (run, step, part, input)");
        let mut parts = Rows::new(head, most_bytes);
        for (part, input) in inputs.iter().enumerate() {
            let row = format!("({run}, {step}, {part}, ?)");
            parts.add(tx, row, vec![Some(input.to_string())]).await?;
        }
        parts.write(tx).await?;
        let leases = format!(
            "insert into batchwright_lease (run, step, part)
            select run, step, part from batchwright_part where run = {run} and step = {step}"
        );
        ask(tx, known.sql(&leases)).await?;
        Ok((vec![], true))
    }

    /// If this returns `false`, nothing of it is to stay.
    pub(super) async fn fail_in(
        known: &Known,
        tx: &mut MySqlConnection,
        at: &StepId,
        start: i64,
        (failure, formerly): (&str, &[String]),
        most_bytes: usize,
    ) -> Result<bool> {
        fits(&at.step)?;
        let (run, step) = (at.run, &*at.step);
        let state = Self::at_work(known, tx, (run, start), ALONE).await?;
        if state.as_deref() != Some("open") {
            return Ok(false);
        }
        // Somebody may be saving the last part. Nobody must see the step done before this and failed after it.
        Self::hold(known, tx, run, step).await?;
        match Self::state_of_step(known, tx, run, step).await? {
            (false, ..) => {
                if !Self::takes_names(known, tx, at, start, formerly).await? {
                    return Ok(false);
                }
                // Nothing happens if this is only another name of a step.
                let sql = format!(
                    "insert into batchwright_step (run, step, parts, start, created_at, failure)
                    values ({run}, {}, 0, {start}, utc_timestamp(6), ?) on duplicate key update run = run",
                    text(step)
                );
                let query = known.query(&sql).persistent(false).bind(failure);
                query.execute(tx).await?;
            }
            (_, true, _) => {}
            _ => Self::end_step(known, tx, (run, step, failure), most_bytes).await?,
        }
        Ok(true)
    }

    pub(super) async fn drop_step_in(
        known: &Known,
        tx: &mut MySqlConnection,
        (job, key): (&str, &str),
        step: &str,
        most_bytes: usize,
    ) -> Result<()> {
        let its = Locked::find(known, tx, (job, key)).await?;
        if its.state != "open" {
            return Err(is_not_open((job, key)));
        }
        // An owner can still save after its lease has run out.
        Self::hold(known, tx, its.run, step).await?;
        let why = match Self::state_of_step(known, tx, its.run, step).await? {
            (false, ..) => "is not one of them",
            (_, true, _) => "is done",
            (.., true) => "has a part on which somebody works",
            _ => return Self::end_step(known, tx, (its.run, step, TAKEN_OUT), most_bytes).await,
        };
        let what = format!(
            "of the steps of the run `{key}` of `{job}`, `{step}` cannot be taken out: it {why}"
        );
        Err(misuse(what))
    }

    /// On a connection without a transaction. Each of these is one message, so that a process that is frozen keeps nothing locked.
    pub(super) async fn beat_on(
        known: &Known,
        connection: &mut MySqlConnection,
        (start, lease): (i64, Duration),
        owners: &[(i64, Duration)],
    ) -> Result<Beat> {
        let mut message = Message::new(&[]);
        message.add(format!(
            "update batchwright_start set seen_at = utc_timestamp(6), until = {} where start = {start}",
            from_now(lease)
        ));
        message.add(format!(
            "select stop from batchwright_start where start = {start}"
        ));
        let answers = ask(connection, known.sql(&message.text())).await?;
        let (mut left, mut beat) = (owners.to_vec(), Beat::default());
        beat.stop = answers[1]
            .rows
            .first()
            .map(|row| is_true(row, 0))
            .transpose()?
            == Some(true);
        // A lease can be locked because another process is just taking the part. That is over in a moment.
        for wait in [0, 5, 15, 30] {
            if left.is_empty() {
                break;
            }
            sleep(Duration::from_millis(wait)).await;
            let (mut there, mut renewed) = (HashSet::new(), 0);
            for some in left.chunks(RENEWED_AT_ONCE) {
                let mut message = statements::renew(some);
                let who = message.add(statements::owners(some));
                let answers = ask(connection, known.sql(&message.text())).await?;
                renewed += answers[..who].iter().map(|one| one.changed).sum::<u64>();
                for row in &answers[who].rows {
                    there.insert(int(row, 0)?);
                }
            }
            let is_lost = |(owner, _): &&(i64, Duration)| !there.contains(owner);
            beat.lost
                .extend(left.iter().filter(is_lost).map(|(owner, _)| *owner));
            left.retain(|(owner, _)| there.contains(owner));
            if renewed >= left.len() as u64 {
                break;
            }
        }
        Ok(beat)
    }

    pub(super) async fn note_on(
        known: &Known,
        connection: &mut MySqlConnection,
        run: i64,
        start: i64,
        work: &[Work],
    ) -> Result<()> {
        let number = |number: u64| i64::try_from(number).unwrap_or(i64::MAX);
        let micros = |time: Duration| i64::try_from(micros(time)).unwrap_or(i64::MAX);
        let millis = |time: Duration| i64::try_from(time.as_millis()).unwrap_or(i64::MAX);
        // So that the server writes them down once, and not one after the other.
        ask(connection, "start transaction".into()).await?;
        for work in work {
            let (counts, times) = (work.counts, work.times);
            let query = known.query(statements::NOTE).bind(&*work.step);
            let query = query.bind(micros(work.began)).bind(work.ended.map(micros));
            let query = query.bind(work.ending).bind(work.failure.as_deref());
            let mut query = query.bind(i32::try_from(work.parts).unwrap_or(i32::MAX));
            for count in [
                counts.read,
                counts.written,
                counts.rejected,
                counts.in_doubt,
                times.chunks,
                times.tries,
            ] {
                query = query.bind(number(count));
            }
            for time in [times.read, times.work, times.write, times.save, times.wait] {
                query = query.bind(millis(time));
            }
            query
                .bind(start)
                .bind(run)
                .execute(&mut *connection)
                .await?;
        }
        ask(connection, COMMIT.into()).await?;
        Ok(())
    }

    pub(super) async fn delete_some(
        known: &Known,
        tx: &mut MySqlConnection,
        ended: Duration,
    ) -> Result<u64> {
        let answers = ask(tx, known.sql(&statements::old(ended))).await?;
        let (mut runs, mut parts) = (vec![], 0);
        for row in &answers[0].rows {
            if parts < 10_000 {
                runs.push(int(row, 0)?);
                parts += int(row, 1)?;
            }
        }
        if runs.is_empty() {
            return Ok(0);
        }
        // Somebody can just begin one of them anew. So they are locked first, and then looked at once more.
        let answers = ask(tx, known.sql(&statements::still_old(&runs, ended))).await?;
        let runs = answers[0].rows.iter().map(|row| int(row, 0));
        let runs = runs.collect::<Result<Vec<_>>>()?;
        if !runs.is_empty() {
            ask(tx, known.sql(&statements::delete(&runs))).await?;
        }
        Ok(runs.len() as u64)
    }
}
