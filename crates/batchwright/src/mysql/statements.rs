//! The statements. `batchwright_` stands for what the names of the tables begin with, and is replaced by that together with their database.
//! `'batchwright.` stands for what the names of locks begin with, which are those of this database.
//!
//! Several statements go out as one message where that is possible. Such a message is a text, which the driver shows in its log. So it has
//! numbers in it, and names of steps, which the log of the engine has as well. Everything else is bound to a statement of its own.
//!
//! Every statement says by which index it goes. The server would choose by what it knows about the tables, and it knows nothing of a step
//! that was split a moment ago.
//!
//! No statement lets the server put a long text aside, as with a list that is sorted after a join, or in a `select` inside of another one.
//! MariaDB makes a table on its disk for that. This takes ten times as long. And MariaDB 11.8 ends if it finds the file of such a table gone,
//! as happens when a second server starts that has the same folder for temporary files.

use super::connections::COMMIT;
use crate::store::{HUNDRED_YEARS, RunQuery};
use std::fmt::{Display, Write};
use std::time::Duration;

/// Several statements that go out together. Each of them has one answer, in the same order.
pub(crate) struct Message(Vec<String>);

impl Message {
    pub fn new(first: &[&str]) -> Self {
        Message(first.iter().map(|sql| (*sql).to_owned()).collect())
    }

    /// Returns which answer belongs to this statement.
    pub fn add(&mut self, statement: impl Into<String>) -> usize {
        self.0.push(statement.into());
        self.0.len() - 1
    }

    pub fn text(&self) -> String {
        self.0.join(";\n")
    }
}

/// Begins the transactions of our own. Each statement sees what was committed before it, whatever the server is set to. If this process goes
/// silent in the middle, the server ends its session after two seconds, and the others do not have to wait for the row of the run for longer
/// than this (R15).
pub(crate) const BEGIN: [&str; 3] = [
    "set session wait_timeout = 2, session innodb_lock_wait_timeout = 10, session lock_wait_timeout = 10",
    "set session transaction isolation level read committed",
    "start transaction",
];

/// The same for a call that has to wait until a transaction of a chunk has ended (R5, R18). It ends at the latest when its lease is over.
pub(crate) const BEGIN_TO_WAIT: [&str; 3] = [
    "set session wait_timeout = 2, session innodb_lock_wait_timeout = 1000000, session lock_wait_timeout = 1000000",
    BEGIN[1],
    BEGIN[2],
];

/// How often the session has rolled back a transaction, and a statement that has failed on a table. And how many tables it has made and taken
/// away, which are temporary ones as long as its transaction is there. MariaDB counts those by themselves.
pub(crate) const UNDONE: &str = "show session status where variable_name in ('Com_rollback', 'Com_rollback_to_savepoint', 'Handler_rollback',
    'Com_create_table', 'Com_drop_table', 'Com_create_temporary_table', 'Com_drop_temporary_table')";

/// How many parts are looked at to take one. Others can be taking the first ones at the same moment.
const SOME: usize = 50;

/// The leases of parts that are not done, by an index of theirs. A part that is done can have one for a while, and it means nothing.
fn open(index: &str) -> String {
    format!(
        "batchwright_lease l force index ({index}) straight_join batchwright_part p force index (primary)
            on p.run = l.run and p.step = l.step and p.part = l.part and p.done = 0"
    )
}

/// Whether a start is at work, as far as anybody knows.
pub(crate) const IS_ALIVE: &str = "(ended_at is null and until >= utc_timestamp(6))";

/// A text in a statement. In numbers, because what a quote or a backslash means is up to the `sql_mode`.
pub(crate) fn text(text: &str) -> String {
    let mut sql = String::with_capacity(12 + text.len() * 2);
    sql.push_str("_utf8mb4 x'");
    for byte in text.bytes() {
        let _ = write!(sql, "{byte:02x}");
    }
    sql.push('\'');
    sql
}

/// For `in (..)`. With nothing in it, it has something that is never there.
pub(crate) fn list(all: impl IntoIterator<Item = impl Display>, none: &str) -> String {
    let all: Vec<_> = all.into_iter().map(|one| one.to_string()).collect();
    match all.is_empty() {
        true => none.into(),
        false => all.join(", "),
    }
}

pub(crate) fn names(all: &[String]) -> String {
    list(all.iter().map(|name| text(name)), "null")
}

/// So long from now on.
pub(crate) fn from_now(time: Duration) -> String {
    format!("utc_timestamp(6) + interval {} microsecond", micros(time))
}

/// So long ago.
fn ago(time: Duration) -> String {
    format!("utc_timestamp(6) - interval {} microsecond", micros(time))
}

pub(crate) fn micros(time: Duration) -> u128 {
    time.min(HUNDRED_YEARS).as_micros()
}

/// A time in microseconds, which every client can read.
fn since_1970(time: &str) -> String {
    format!("timestampdiff(microsecond, '1970-01-01', {time})")
}

/// The name of the lock that a session has as long as it works in a transaction for this owner.
pub(crate) fn lock_of(owner: i64) -> String {
    format!("'batchwright.{owner}'")
}

/// Writes a start down. If it is written down already, because an answer was lost, it counts as alive again. It can be there from an earlier
/// round, in which it has done nothing. Nobody has asked it to stop in this one.
pub(crate) fn start(run: i64, start: i64, host: &str, lease: Duration) -> String {
    let until = from_now(lease);
    format!(
        "insert into batchwright_start (start, run, host, began_at, seen_at, until)
        values ({start}, {run}, {}, utc_timestamp(6), utc_timestamp(6), {until})
        on duplicate key update stop = stop and run = {run}, run = {run}, seen_at = utc_timestamp(6), until = {until}",
        text(host)
    )
}

/// The other start that is at work on the run and was heard of last: how it is called, when that was, and for how long it still counts as
/// alive. Then whether this start is written down already.
pub(crate) fn others(run: i64, start: i64) -> String {
    let seen = since_1970("seen_at");
    format!(
        "select host, {seen}, timestampdiff(microsecond, utc_timestamp(6), until) from batchwright_start
        where run = {run} and start <> {start} and {IS_ALIVE} order by seen_at desc limit 1;
        select 1 from batchwright_start where start = {start} and run = {run} and until >= utc_timestamp(6)"
    )
}

/// The steps whose names begin with `within`, which ends with a space. All of them if it is empty.
fn range(column: &str, within: &str) -> String {
    match within.strip_suffix(' ') {
        Some(start) => {
            let end = text(&format!("{start}!"));
            format!("{column} >= {} and {column} < {end}", text(within))
        }
        None => "true".into(),
    }
}

/// How many characters come before the rest of a name that begins like this, and one more.
fn rest_of(begin: &str) -> usize {
    begin.chars().count() + 1
}

/// The step of this run and the steps inside of its parts, such as `step[3] > load`. The range is for the index, and the backslash is the
/// character after the bracket. Others can be in it as well, such as a step `step[old]` at the top.
pub(crate) fn its(run: i64, step: &str) -> String {
    let (from, to) = (text(&format!("{step}[")), text(&format!("{step}\\")));
    let (rest, pattern) = (rest_of(step), text(r"^\[[0-9]+\] > "));
    format!(
        "run = {run} and (step = {} or step >= {from} and step < {to} and substr(step, {rest}) regexp {pattern})",
        text(step)
    )
}

/// How often something was saved for the steps inside of this part, and which one of several questions this answers.
pub(crate) fn inside(number: usize, run: i64, step: &str, part: i32) -> String {
    let within = range("step", &format!("{step}[{part}] > "));
    format!(
        "select {number}, cast(coalesce(sum(seq), 0) as signed) from batchwright_part force index (primary) where run = {run} and {within}"
    )
}

/// The leases of parts that are not done and that somebody has had, unless they were given back and have lost nobody. `these` are their
/// steps. For one that `owner` could take it also says whether the session of the last owner is still there.
///
/// These are two questions, because the server goes by the index for each of them, but not for both together.
pub(crate) fn used(run: i64, these: &str, owner: i64) -> String {
    let open = open("free");
    let is_free = format!("(l.owner in (0, {owner}) or l.until < utc_timestamp(6))");
    let some = |has_owner: &str| {
        format!(
            "select l.step, l.part, l.owner, {is_free}, l.vanished, l.seq, p.seq, p.owner,
                if(p.owner not in (0, {owner}) and {is_free}, is_used_lock(concat('batchwright.', p.owner)) is not null, 0)
            from {open} where l.run = {run} and {these} and {has_owner}"
        )
    };
    format!(
        "{} union all {}",
        some("l.owner <> 0"),
        some("l.owner = 0 and l.vanished > 0")
    )
}

/// The first parts that nobody has and that have lost nobody: the last owner of each, or 0, how often something was saved for it, and
/// whether the session of that owner is still there.
pub(crate) fn fresh(run: i64, step: &str, except: &[i32]) -> String {
    let except = match except.is_empty() {
        true => String::new(),
        false => format!("and l.part not in ({})", list(except, "null")),
    };
    format!(
        "select l.part, p.owner, p.seq, if(p.owner = 0, 0, is_used_lock(concat('batchwright.', p.owner)) is not null) from {}
        where l.run = {run} and l.step = {} and l.owner = 0 and l.vanished = 0 {except} order by l.part limit {SOME}",
        open("free"),
        text(step)
    )
}

/// All that is left of a step, as it is at one moment: what [`used`] says, and one part that nobody has had and that has lost nobody, if there
/// is one that the caller wants, and one that he does not want. Nothing if each part is done, or if there is none.
///
/// This has to be one statement. Between two of them somebody can split the step, take its part and be done with it.
pub(crate) fn left(run: i64, step: &str, owner: i64, except: &[i32]) -> String {
    let these = format!("l.step = {}", text(step));
    let (open, except) = (open("free"), list(except, "-1"));
    let new = |which: &str| {
        format!(
            "(select l.step, l.part, 0, 1, 0, l.seq, p.seq, p.owner, 0 from {open}
            where l.run = {run} and {these} and l.owner = 0 and l.vanished = 0 and l.part {which} ({except}) limit 1)"
        )
    };
    format!(
        "{} union all {} union all {}",
        used(run, &these, owner),
        new("not in"),
        new("in")
    )
}

/// Of these steps those that are there and not only another name, and whether one of their parts is not done.
pub(crate) fn steps_of(run: i64, steps: &[String]) -> String {
    format!(
        "select s.step, {} from batchwright_step s where s.run = {run} and s.renamed_to is null and s.step in ({})",
        has_open(),
        names(steps)
    )
}

/// Whether a part of the step `s` is not done.
fn has_open() -> String {
    format!(
        "exists (select 1 from {} where l.run = s.run and l.step = s.step)",
        open("primary")
    )
}

/// The steps from `within` on that are not done, in the order in which they were begun, and whether somebody works on them (R8).
/// `only_here` leaves out those inside of their parts.
pub(crate) fn unfinished(run: i64, within: &str, only_here: bool) -> String {
    let (range, is_open, open) = (range("s.step", within), has_open(), open("free"));
    let here = match only_here {
        true => format!("and locate(' > ', s.step, {}) = 0", rest_of(within)),
        false => String::new(),
    };
    format!(
        "select s.step, exists (
                select 1 from {open} where l.run = s.run and l.step = s.step and l.owner <> 0 and l.until >= utc_timestamp(6)
            ), {is_open} as is_open
        from batchwright_step s where s.run = {run} and {range} {here} having is_open order by s.created_at, s.step"
    )
}

/// The first steps from `within` on, but not those inside of their parts (R28).
pub(crate) fn begun(run: i64, within: &str) -> String {
    format!(
        "select step from batchwright_step where run = {run} and {} and locate(' > ', step, {}) = 0 order by step limit 10",
        range("step", within),
        rest_of(within)
    )
}

/// One of the ways to take a part: from whom, after how many vanished owners, and what was saved for it.
pub(crate) struct Free<'a> {
    pub parts: &'a [i32],
    /// The owner that the lease still has, or 0.
    pub last: i64,
    /// What the lease has, and what it gets.
    pub vanished: [i32; 2],
    /// How often something was saved for the part itself. Nobody else has to know that if nobody has worked on it.
    pub seq: Option<i64>,
    /// What the lease gets: the same with the steps inside of it.
    pub saves: i64,
}

/// Takes the first of these parts that nobody else is just taking, and only if it is as it was seen. The lease comes first, then the part:
/// an old owner that is about to commit still has that row, and then the part is not free yet.
pub(crate) fn take(
    run: i64,
    step: &str,
    start: i64,
    owner: i64,
    free: &Free<'_>,
    lease: Duration,
) -> Message {
    let (at, until) = (
        format!("run = {run} and step = {}", text(step)),
        from_now(lease),
    );
    let Free {
        parts,
        last,
        vanished: [vanished, next],
        seq,
        saves,
    } = free;
    let parts = list(*parts, "null");
    let seq = seq.map_or(String::new(), |seq| format!("and seq = {seq}"));
    let mut message = Message::new(&[]);
    // One variable for each of them. A server does not go by the key if the statement also changes the variable.
    message.add(format!(
        "set @batchwright.lease = (
            select part from batchwright_lease force index (primary) where {at} and part in ({parts}) and owner = {last} and vanished = {vanished}
                and (owner in (0, {owner}) or until < utc_timestamp(6)) order by part limit 1 for update skip locked
        )"
    ));
    message.add(format!(
        "set @batchwright.part = (
            select part from batchwright_part force index (primary) where {at} and part = @batchwright.lease and done = 0 {seq}
            for update skip locked
        )"
    ));
    let mine = format!("{at} and part = @batchwright.part");
    message.add(format!(
        "update batchwright_part set owner = {owner} where {mine}"
    ));
    message.add(format!(
        "update batchwright_lease set taken = taken + if(owner = {owner}, 0, 1), owner = {owner}, start = {start}, vanished = {next},
            seq = {saves}, until = {until} where {mine}"
    ));
    message
}

/// The part that was taken, if there is one.
pub(crate) fn taken(run: i64, step: &str) -> String {
    let at = format!("run = {run} and step = {}", text(step));
    let mine = format!("{at} and part = @batchwright.part");
    format!(
        "select part, seq, input, source, position, sending, `read`, written, rejected, in_doubt, settings,
            (select taken > 1 from batchwright_lease where {mine}), (select parts from batchwright_step where {at})
        from batchwright_part where {mine}"
    )
}

/// Keeps the key of the lease that this owner has, for the statement after it. Nothing if he has none, or if `lock` passes over it.
///
/// One statement for both would be shorter. But a server puts the keys aside for an update of a table that it has found by another one, and
/// MariaDB has to do that on its disk, because a step can have a long name.
fn find_lease(owner: i64, lock: &str) -> String {
    let its = ["run", "step", "part"].map(|column| {
        format!(
            "@batchwright.{column} = (select {column} from batchwright_lease force index (held) where holder = {owner} {lock})"
        )
    });
    format!("set {}", its.join(", "))
}

/// Changes the lease that was found, if this owner still has it. Goes to the row by its key, as everybody else does, so that two of them do
/// not wait for each other.
fn change_lease(owner: i64, set: &str) -> String {
    format!(
        "update batchwright_lease force index (primary) set {set}
        where run = @batchwright.run and step = @batchwright.step and part = @batchwright.part and owner = {owner}"
    )
}

/// How many leases are renewed in one transaction. Others have to wait for all of them until it has ended.
pub(crate) const RENEWED_AT_ONCE: usize = 100;

/// Renews the leases of these owners, each for its own time. Passes over those that somebody has locked, because the heartbeat must not wait:
/// it looks for them first, and has the locks of all it changes by then. One message, so that a process that is frozen keeps nothing locked.
pub(crate) fn renew(owners: &[(i64, Duration)]) -> Message {
    let mut message = Message::new(&["start transaction"]);
    for (owner, lease) in owners {
        message.add(find_lease(*owner, "for update skip locked"));
        message.add(change_lease(
            *owner,
            &format!("until = {}", from_now(*lease)),
        ));
    }
    message.add(COMMIT);
    message
}

/// The owners of these that still have a part, and whether their lease was not renewed since the last answer.
pub(crate) fn owners(owners: &[(i64, Duration)]) -> String {
    let all = list(owners.iter().map(|(owner, _)| owner), "null");
    format!("select owner from batchwright_lease force index (held) where holder in ({all})")
}

/// Gives a part back.
pub(crate) fn release(owner: i64) -> Message {
    Message::new(&[&find_lease(owner, ""), &change_lease(owner, "owner = 0")])
}

/// The first things in the transaction of a function: a savepoint that is gone if the transaction has ended, and a row that is there after
/// that only if it was committed (R20). Then the lock by which others find this session, which is no part of the transaction.
///
/// Without `autocommit` a function that passes over a deadlock writes into a new transaction, and not for good.
pub(crate) fn begin(owner: i64, lease: Duration, mark: i64, run: i64) -> Message {
    // The server counts whole seconds here.
    let idle = lease.as_millis().div_ceil(1000).clamp(1, 31_536_000);
    let mut message = Message::new(&[]);
    message.add(format!(
        "set session autocommit = 0, session wait_timeout = {idle}"
    ));
    message.add("start transaction");
    message.add(THIS);
    message.add(format!(
        "insert into batchwright_mark (tx, run) values ({mark}, {run})"
    ));
    message.add(UNDONE);
    message.add(format!("select get_lock({}, 0)", lock_of(owner)));
    message
}

/// The place of the answer to [`UNDONE`] in there. The one about the lock comes after it.
pub(crate) const BEGUN: usize = 4;

/// The savepoint that is there as long as the transaction is the one that the engine has begun.
const THIS: &str = "savepoint batchwright";

/// Fails if the transaction is another one. The savepoint is there again after this. And whether the part still has this owner: no row if
/// somebody else is just changing that. It locks the row, because then it sees what others have committed, whatever the isolation level is.
pub(crate) fn still(run: i64, step: &str, part: i32, owner: i64) -> Message {
    let mut message = Message::new(&["release savepoint batchwright", THIS]);
    message.add(owns(run, step, part, owner));
    message
}

fn owns(run: i64, step: &str, part: i32, owner: i64) -> String {
    format!(
        "select owner = {owner} from batchwright_part force index (primary) where run = {run} and step = {} and part = {part}
        for update skip locked",
        text(step)
    )
}

/// Whether the transaction with this mark was committed by its function.
pub(crate) fn was_committed(mark: i64) -> String {
    format!("select exists (select 1 from batchwright_mark where tx = {mark})")
}

/// Whether the part has this owner, for a transaction that sees what others have committed.
pub(crate) fn is_owned(run: i64, step: &str, part: i32, owner: i64) -> String {
    format!(
        "select exists (
            select 1 from batchwright_part force index (primary) where run = {run} and step = {} and part = {part} and owner = {owner}
        )",
        text(step)
    )
}

/// Marks a place in the middle of the transaction. One with the same name takes the place of the last one.
pub(crate) const SAVEPOINT: &str = "savepoint `batchwright.place`";

pub(crate) fn back_to_savepoint(run: i64, step: &str, part: i32, owner: i64) -> Message {
    let mut message = Message::new(&["rollback to savepoint `batchwright.place`"]);
    message.add(owns(run, step, part, owner));
    message.add(UNDONE);
    message
}

/// The last statement with data in it. Changes nothing if the part has another owner, or if this is not the next save.
pub(crate) const SAVE: &str = "
update batchwright_part
set seq = ?, position = coalesce(?, position), source = coalesce(?, source), settings = coalesce(?, settings), sending = ?,
    `read` = `read` + ?, written = written + ?, rejected = rejected + ?, in_doubt = in_doubt + ?, output = coalesce(?, output),
    done = ?, saved_at = utc_timestamp(6)
where run = ? and step = ? and part = ? and owner = ? and seq = ?";

/// Ends the transaction of a function. Fails at the first statement if it is not the one that was begun (R20).
///
/// The lease of a part that is done goes away after the transaction. In MariaDB a transaction of a higher level must not touch a row that has
/// changed since it began, and the heartbeat changes that one every few seconds.
pub(crate) fn commit(mark: i64, owner: i64, restore: &str, done: Option<String>) -> Message {
    let mut message = Message::new(&["release savepoint batchwright"]);
    message.add(format!("delete from batchwright_mark where tx = {mark}"));
    message.add(UNDONE);
    message.add(COMMIT);
    message.add(format!("do release_lock({})", lock_of(owner)));
    message.add(restore);
    if let Some(at) = done {
        message.add(format!("delete from batchwright_lease where {at}"));
    }
    message
}

/// The place of the answer to `COMMIT` in there.
pub(crate) const COMMITTED: usize = 3;

/// What was done in the run, and what was left out in it. An item that a step inside of a part has read counts for the step at the top as
/// well, so only those at the top are added up. But what was set aside in there is not among their counts if the job goes on without the step
/// around it. So these are counted one by one.
const TOTALS: [(&str, &str); 5] = [
    (
        "`read`",
        "(select cast(coalesce(sum(p.`read`), 0) as signed) from batchwright_part p where p.run = {run} and locate(' > ', p.step) = 0)",
    ),
    (
        "written",
        "(select cast(coalesce(sum(p.written), 0) as signed) from batchwright_part p where p.run = {run} and locate(' > ', p.step) = 0)",
    ),
    (
        "rejected",
        "(select count(*) from batchwright_reject x where x.run = {run} and x.kind <> 'doubt')",
    ),
    (
        "in_doubt",
        "(select count(*) from batchwright_reject x where x.run = {run} and x.kind = 'doubt')",
    ),
    (
        "left_out",
        "(select count(*) from batchwright_step f where f.run = {run} and f.failure is not null)",
    ),
];

/// The same for a run `r`. One that is completed has its numbers in its own row, and nothing is added up then.
fn totals_of_r() -> String {
    let totals = TOTALS
        .iter()
        .map(|(name, sum)| format!("coalesce(r.{name}, {})", sum.replace("{run}", "r.run")));
    list(totals, "")
}

/// What was done in the run, and what was left out in it.
pub(crate) fn totals(run: i64) -> String {
    let totals = totals_of_r();
    format!("select {totals} from batchwright_run r where r.run = {run}")
}

/// Marks the run as completed. Its value is bound.
pub(crate) fn complete(run: i64) -> String {
    let totals = TOTALS
        .iter()
        .map(|(name, sum)| format!("{name} = {}", sum.replace("{run}", &run.to_string())));
    format!(
        "update batchwright_run set state = 'completed', value = ?, ended_at = utc_timestamp(6), {} where run = {run}",
        list(totals, "")
    )
}

/// The runs that are like this. The job and the key are bound, if the query has them.
pub(crate) fn runs(query: &RunQuery) -> String {
    // It is as old as its last sign of life, and one that nobody has started is as old as the run. A start that was refused has not worked.
    let idle = query.idle_for().map(|time| {
        let then = ago(time);
        format!(
            "created_at <= {then} and not exists (
                select 1 from batchwright_start b where b.run = r.run and (b.ending is null or b.ending <> 'refused')
                    and ({IS_ALIVE} or b.seen_at > {then} or b.ended_at > {then})
            )"
        )
    });
    let unclean = "state = 'completed' and (
        coalesce(rejected + in_doubt > 0, exists (select 1 from batchwright_reject x where x.run = r.run))
        or coalesce(left_out > 0, exists (select 1 from batchwright_step f where f.run = r.run and f.failure is not null))
    )";
    let these = [
        query.of_job().map(|_| "job = ?".into()),
        query.of_key().map(|_| "`key` = ?".into()),
        query.is_open().then(|| "state = 'open'".into()),
        idle,
        query.is_unclean().then(|| unclean.into()),
        query
            .completed_for()
            .map(|time| format!("state = 'completed' and ended_at >= {}", ago(time))),
        query
            .ended_for()
            .map(|time| format!("ended_at < {}", ago(time))),
    ];
    let these: Vec<String> = these.into_iter().flatten().chain(["true".into()]).collect();
    with_details(&these.join(" and "), "run desc", query.most())
}

/// The last round of a run, whose job and key are bound, like an answer to [`runs`].
pub(crate) fn find() -> String {
    with_details("job = ? and `key` = ?", "round desc", 1)
}

/// The first of these runs, with their starts and what was done in them. They are found and sorted by their numbers alone.
fn with_details(these: &str, order: &str, most: u32) -> String {
    let times = [
        "r.created_at",
        "r.ended_at",
        "s.began_at",
        "s.seen_at",
        "s.ended_at",
        "r.unblocked_at",
    ];
    let [
        created,
        ended,
        start_began,
        start_seen,
        start_ended,
        unblocked,
    ] = times.map(since_1970);
    let totals = totals_of_r();
    let is_alive = IS_ALIVE
        .replace("ended_at", "s.ended_at")
        .replace("until", "s.until");
    format!(
        "select r.run, r.job, r.`key`, r.round, r.state, r.params, r.value, {created}, {ended}, {totals},
            (select count(*) from batchwright_start b where b.run = r.run and {IS_ALIVE}),
            (select count(*) from batchwright_start b where b.run = r.run),
            s.start, s.host, {start_began}, {start_seen}, {start_ended}, {is_alive}, s.ending, s.failure, {unblocked}
        from (select run from batchwright_run r where {these} order by {order} limit {most}) as found
        straight_join batchwright_run r on r.run = found.run
        left join batchwright_start s on s.start = (
            select b.start from batchwright_start b where b.run = r.run
            order by {IS_ALIVE} desc, if({IS_ALIVE}, seen_at, null) desc, began_at desc, start desc limit 1
        )
        order by found.run desc"
    )
}

/// What time it is for the server.
pub(crate) fn now() -> String {
    format!("select {}", since_1970("utc_timestamp(6)"))
}

/// The starts of the run, the last one first.
pub(crate) fn starts(run: i64, most: u32) -> String {
    let [began, seen, ended] = ["began_at", "seen_at", "ended_at"].map(since_1970);
    format!(
        "select start, host, {began}, {seen}, {ended}, {IS_ALIVE}, ending, failure from batchwright_start where run = {run}
        order by began_at desc, start desc limit {most}"
    )
}

/// What these starts have done for their steps.
pub(crate) fn works(starts: &[i64]) -> String {
    let [began, seen, ended] = ["began_at", "seen_at", "ended_at"].map(since_1970);
    format!(
        "select start, step, {began}, {seen}, {ended}, ending, failure, parts, `read`, written, rejected, in_doubt, chunks, tries,
            read_ms, work_ms, write_ms, save_ms, wait_ms
        from batchwright_work where start in ({}) order by began_at, step",
        list(starts, "null")
    )
}

/// Writes down what a start has done for a step, unless it has ended or the run does not know it. A row that is there gets the new numbers,
/// but the start has come to the step when it did so the first time.
pub(crate) const NOTE: &str = "
insert into batchwright_work (
    step, began_at, ended_at, ending, failure, parts, `read`, written, rejected, in_doubt, chunks, tries, read_ms, work_ms, write_ms, save_ms,
    wait_ms, run, start, seen_at
)
select ?, utc_timestamp(6) - interval ? microsecond, utc_timestamp(6) - interval ? microsecond, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
    run, start, utc_timestamp(6)
from batchwright_start where start = ? and run = ? and ended_at is null
on duplicate key update seen_at = values(seen_at), ended_at = values(ended_at), ending = values(ending), failure = values(failure),
    parts = values(parts), `read` = values(`read`), written = values(written), rejected = values(rejected), in_doubt = values(in_doubt),
    chunks = values(chunks), tries = values(tries), read_ms = values(read_ms), work_ms = values(work_ms), write_ms = values(write_ms),
    save_ms = values(save_ms), wait_ms = values(wait_ms)";

/// What a step came to, and how many of its parts are done. No row if it is not there.
pub(crate) fn done(run: i64, step: &str) -> String {
    let step = text(step);
    format!(
        "select s.parts, p.parts, p.done,
            if(s.parts = 1, (select output from batchwright_part where run = {run} and step = {step} and part = 0), null),
            {SUMMED}, s.failure, s.renamed_to
        from batchwright_step s left join (
            select count(*) as parts, cast(coalesce(sum(done), 0) as signed) as done, {SUMS}
            from batchwright_part where run = {run} and step = {step}
        ) p on true
        where s.run = {run} and s.step = {step}"
    )
}

/// The counts of several parts, and the names that they get here.
const SUMS: &str = "cast(coalesce(sum(`read`), 0) as signed) as `read`, cast(coalesce(sum(written), 0) as signed) as written,
    cast(coalesce(sum(rejected), 0) as signed) as rejected, cast(coalesce(sum(in_doubt), 0) as signed) as in_doubt";
const SUMMED: &str = "p.`read`, p.written, p.rejected, p.in_doubt";

/// The steps of the run in any order, without what is known about their leases. The parts are added up by themselves, because with some modes
/// of the session a server takes no column beside a sum. The last column says whether there is something to ask with [`files`].
pub(crate) fn steps(run: i64) -> String {
    let [created, saved] = ["s.created_at", "max(saved_at)"].map(since_1970);
    format!(
        "select s.step, s.parts, s.failure, {created}, p.done, {SUMMED}, p.saved, p.files
        from batchwright_step s left join (
            select step, cast(sum(done) as signed) as done, {SUMS}, {saved} as saved, max({HAS_FILE}) as files
            from batchwright_part where run = {run} group by step
        ) p on p.step = s.step
        where s.run = {run} and s.renamed_to is null"
    )
}

/// Whether a part that is not done has begun to write a file. Its note is a text here, and has nothing else in it then.
const HAS_FILE: &str = "not done and coalesce(sending like '{\"file\":%', false)";

/// The notes about the files that the parts of this step have begun.
pub(crate) fn files(run: i64, step: &str) -> String {
    let step = text(step);
    format!(
        "select part, sending from batchwright_part where run = {run} and step = {step} and {HAS_FILE} order by part"
    )
}

/// The items of the run that were set aside.
pub(crate) fn rejects(run: i64, skip: u64, most: u32) -> String {
    let created = since_1970("created_at");
    format!(
        "select step, part, position, kind, reason, {created}, item from batchwright_reject where run = {run}
        order by id limit {most} offset {skip}"
    )
}

/// Some of the runs that ended so long ago, and how many parts they have. Not too many at once, because all that they have goes with them,
/// and nobody waits for that without an end.
pub(crate) fn old(ended: Duration) -> String {
    format!(
        "select r.run, (select cast(coalesce(sum(s.parts), 0) as signed) from batchwright_step s where s.run = r.run)
        from batchwright_run r where r.ended_at < {} order by r.run limit 100",
        ago(ended)
    )
}

/// Locks those of them that are still there.
pub(crate) fn still_old(runs: &[i64], ended: Duration) -> String {
    format!(
        "select run from batchwright_run where run in ({}) and ended_at < {} for update",
        list(runs, "null"),
        ago(ended)
    )
}

/// Takes the runs away, with everything about them. The run is the last one, so that nobody makes another one with its name before.
pub(crate) fn delete(runs: &[i64]) -> String {
    let runs = list(runs, "null");
    let tables = [
        "start", "step", "part", "lease", "reject", "work", "mark", "run",
    ];
    tables
        .map(|table| format!("delete from batchwright_{table} where run in ({runs})"))
        .join("; ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_text_is_the_same_whatever_quotes_mean() {
        assert_eq!(text("a'\\"), "_utf8mb4 x'61275c'");
        assert_eq!(text(""), "_utf8mb4 x''");
        assert_eq!(names(&[]), "null");
    }

    #[test]
    fn a_name_has_as_many_characters_as_the_server_counts() {
        assert_eq!(rest_of("한글[3] > "), 9);
        assert_eq!(range("step", ""), "true");
    }
}
