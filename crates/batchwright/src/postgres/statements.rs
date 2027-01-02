//! The statements. `batchwright_` stands for what the names of the tables begin with, and is
//! replaced by that together with their schema.

use crate::store::RunQuery;

/// What there is to know about the tables. Also works if nothing was added to them yet: the number is empty then.
pub(crate) const VERSION: &str = "select version, (to_jsonb(v) ->> 'additions')::int";

/// Begins the transactions of our own. Each statement sees what was committed before it, whatever
/// the database is set to. If this process goes silent in the middle, the others do not have to
/// wait for the row of the run for longer than this (R15).
pub(crate) const BEGIN: &str = "begin isolation level read committed;
    set local idle_in_transaction_session_timeout = '2s'; set local lock_timeout = '10s'";

/// The same for a call that has to wait until a transaction of a chunk has ended (R5, R18). It ends
/// at the latest when its lease is over.
pub(crate) const BEGIN_TO_WAIT: &str = "begin isolation level read committed;
    set local idle_in_transaction_session_timeout = '2s'; set local lock_timeout = 0; set local statement_timeout = 0";

/// The first thing a connection is asked when it is used again. Says which process of the server works for it, when that server
/// was started, in microseconds, and the settings that a function of a job may have changed for the whole session.
pub(crate) const ABOUT: &str = "select pg_backend_pid(), (extract(epoch from pg_postmaster_start_time()) * 1000000)::bigint,
    concat_ws('|', session_user, current_setting('role'), current_setting('search_path'), current_setting('row_security'),
        current_setting('session_replication_role'), current_setting('default_transaction_isolation'),
        current_setting('default_transaction_read_only'), current_setting('statement_timeout'), current_setting('lock_timeout'),
        current_setting('idle_in_transaction_session_timeout'), current_setting('timezone'), current_setting('datestyle'),
        current_setting('check_function_bodies'))";

/// Whether the server that was started at $1 still has the process $2 (R15). True as well if nobody can tell.
pub(crate) const HAS: &str = "select pg_is_in_recovery() or (
    (extract(epoch from pg_postmaster_start_time()) * 1000000)::bigint = $1
    and exists (select from pg_stat_activity where pid = $2)
)";

/// How often something was saved for the steps inside of the part `l`.
const INSIDE: &str = "(
    select coalesce(sum(i.seq), 0)::bigint from batchwright_part i
    where i.run = l.run and i.step >= l.step || '[' || l.part || '] > ' and i.step < l.step || '[' || l.part || '] >!'
)";

/// How many owners in a row vanished without having saved anything, for the part or inside of it.
/// $4 is the new owner number. The sum is asked for only where it matters.
const VANISHED: &str = "case
    when p.seq > l.seq or (l.vanished = 0 and l.owner in (0, $4)) then 0
    when p.seq + {inside} > l.seq then 0
    when l.owner in (0, $4) then l.vanished
    else l.vanished + 1
end";

/// The leases of parts that are not done. A part that is done can have one for a while, see [`FORGET`], and it means nothing.
///
/// The server can know nothing of a step that was split a moment ago, and then it takes every way to its rows for the same. One of
/// them compares every lease with every part. So none of these statements leaves it the choice: each lease comes first, and its part
/// is looked up by the whole key. `offset 0` keeps the two apart.
const OPEN: &str = "batchwright_lease l cross join lateral (
    select p.seq from batchwright_part p where not p.done and (p.run, p.step, p.part) = (l.run, l.step, l.part) offset 0
) p";

/// True if a part of the step `{step}` of the run `{run}` is not done, and else empty.
///
/// The server likes to read a whole table if it believes that it soon comes to such a lease. Mostly there is none. So it is told to
/// go by the key, in which they are in this order already.
const HAS_OPEN: &str = "(
    select true from (select * from batchwright_lease where run = {run} and step = {step} order by part offset 0) as l
    where (select not p.done from batchwright_part p where (p.run, p.step, p.part) = (l.run, l.step, l.part)) limit 1
)";

/// Those of the steps {seen} that are not done, or not there (R12).
const LOST: &str = "
    select name from unnest({seen}::text[]) as seen (name)
    where not exists (select from batchwright_step s where s.run = $1 and s.step = seen.name and s.renamed_to is null offset 0)
        or {has_open}";

/// Locks the lease and the part of the row `{row}`, unless somebody else has one of them. Empty then, or if they are not any more as
/// they were read. Else how often something was saved for the part, which can be newer than what was read.
///
/// An old owner that is about to commit still has the row of the part, and then the part is not free yet.
const LOCKED: &str = "case when (
    select true from batchwright_lease l where (l.run, l.step, l.part) = ({row}.run, {row}.step, {row}.part)
        and (l.owner, l.vanished, l.until) = ({row}.owner, {row}.vanished, {row}.until) for update skip locked
) then (
    select p.seq from batchwright_part p where not p.done and (p.run, p.step, p.part) = ({row}.run, {row}.step, {row}.part)
    for update skip locked
) end";

/// Takes the row of the part as well as that of the lease. The run comes first, as everywhere, so that this never waits for
/// `abandon` or `finish` with something in its hands. A start that has ended gets nothing, not even if this call was on its way for
/// so long.
///
/// There can be 100,000 parts, and this must not look at all of them each time. Most were not taken by anybody yet, so the others
/// are looked for on their own, with an index. The first ones that nobody had are found in the order of the key, one after the
/// other. For that the innermost `select` has nothing but the key and the order: the less the database believes to find, the more it
/// likes to read all of it and to sort that.
///
/// An owner can have saved something since this began to look. Then it has not vanished for nothing.
///
/// Takes nothing if one of the steps $8 is not done.
const TAKE: &str = "
with start as (
    select from batchwright_run r join batchwright_start b using (run)
    where r.run = $1 and b.start = $3 and r.state = 'open' and b.ended_at is null for share of r, b
), used as (
    select run, step, part, taken, case when seq > saved then 0 else vanished end as vanished, own, seq from (
        select u.run, u.step, u.part, u.taken + case when u.own then 0 else 1 end as taken, u.gone as vanished, u.own, u.saved,
            {locked_used} as seq
        from (
            select l.*, p.seq as saved, l.owner = $4 as own, {vanished} as gone from {open}
            where l.run = $1 and l.step = $2 and (l.owner <> 0 or l.vanished > 0) and l.part <> all($6)
                and (l.owner in (0, $4) or l.until < clock_timestamp()) and {vanished} < $7 and exists (select from start)
            order by own desc, gone, l.part offset 0
        ) as u offset 0
    ) as used where seq is not null limit 1
), fresh as (
    select run, step, part, taken, 0 as vanished, false as own, seq from (
        select f.run, f.step, f.part, f.taken + 1 as taken, {locked_fresh} as seq
        from (select * from batchwright_lease where run = $1 and step = $2 order by part offset 0) as f
        where f.owner = 0 and f.vanished = 0 and f.part <> all($6) and exists (select from start) offset 0
    ) as fresh where seq is not null limit 1
), free as (
    select * from (select * from used union all select * from fresh) as found
    order by own desc, vanished, part
    limit 1
), lost as ({lost}
), mine as (
    select part, taken, vanished, seq + {inside} as saves from free l where not exists (select from lost)
), part as (
    update batchwright_part set owner = $4 where run = $1 and step = $2 and part = (select part from mine) returning *
), lease as (
    update batchwright_lease
    set owner = $4, start = $3, (taken, vanished, seq, until) = (
        select taken, vanished, saves, clock_timestamp() + make_interval(secs => $5 * 2 ^ vanished) from mine
    ) where run = $1 and step = $2 and part = (select part from mine)
)
select part.part, part.seq, part.input::text, part.source::text, part.position::text, part.sending::text,
    part.read, part.written, part.rejected, part.in_doubt, mine.taken > 1, mine.vanished, mine.saves,
    (select parts from batchwright_step where run = $1 and step = $2), part.settings::text
from part, mine";

/// What there is if nothing could be taken: whether the run is open, whether the step was split, whether any part is not done, whether
/// others work on one or could, and the parts that were given up. No row if the run does not know the start, or the start has ended.
/// $4 is no owner number here.
const LEFT: &str = "
with used as (
    select l.part, l.owner <> 0 and l.until >= clock_timestamp() as owned, l.part = any($3) as unwanted,
        {vanished} >= $5 as given_up
    from {open}
    where l.run = $1 and l.step = $2 and (l.owner <> 0 or l.vanished > 0)
), fresh as (
    select l.part = any($3) as unwanted from {open}
    where l.run = $1 and l.step = $2 and l.owner = 0 and l.vanished = 0
)
select r.state = 'open', s.step is not null, exists (select from used) or exists (select from fresh),
    exists (select from used where owned or not (unwanted or given_up)) or exists (select from fresh where not unwanted),
    (select coalesce(array_agg(part order by part), '{}') from used where given_up and not (owned or unwanted))
from batchwright_run r join batchwright_start b using (run) left join batchwright_step s on s.run = r.run and s.step = $2
where r.run = $1 and b.start = $6 and b.ended_at is null";

pub(crate) fn take() -> String {
    TAKE.replace("{vanished}", VANISHED)
        .replace("{inside}", INSIDE)
        .replace("{lost}", &lost("$8"))
        .replace("{open}", OPEN)
        .replace("{locked_used}", &LOCKED.replace("{row}", "u"))
        .replace("{locked_fresh}", &LOCKED.replace("{row}", "f"))
}

pub(crate) fn left() -> String {
    LEFT.replace("{vanished}", VANISHED)
        .replace("{inside}", INSIDE)
        .replace("{open}", OPEN)
}

pub(crate) fn split() -> String {
    SPLIT.replace("{lost}", &lost("$5"))
}

fn has_open(run: &str, step: &str) -> String {
    HAS_OPEN.replace("{run}", run).replace("{step}", step)
}

pub(crate) fn lost(seen: &str) -> String {
    LOST.replace("{seen}", seen)
        .replace("{has_open}", &has_open("$1", "seen.name"))
}

/// What a step came to whose parts are all done.
pub(crate) const DONE: &str = "
select case when count(*) = 1 then (array_agg(output::text))[1] end, coalesce(sum(read), 0)::bigint,
    coalesce(sum(written), 0)::bigint, coalesce(sum(rejected), 0)::bigint, coalesce(sum(in_doubt), 0)::bigint,
    (select failure from batchwright_step where run = $1 and step = $2),
    (select renamed_to from batchwright_step where run = $1 and step = $2)
from batchwright_part where run = $1 and step = $2";

/// The same, but no row if one of them is not.
pub(crate) fn done_only() -> String {
    let all = "(select parts from batchwright_step where run = $1 and step = $2)";
    format!("{DONE} having count(*) filter (where done) = {all}")
}

/// Makes the older names $4 of the step $2 into other names for it, unless it is there already (R8). True for each that nobody has
/// begun. Another one of them can have become another name for one of these: then it is that one that counts.
///
/// A row that is there already is changed into itself, because this waits for whoever has just made it, and then sees it. All of
/// it is undone if the step does not begin, so that every other name is one for a step that is there.
pub(crate) const NAMES: &str = "
insert into batchwright_step as s (run, step, parts, start, renamed_to)
select $1, name, 0, $3, $2 from (select distinct unnest($4::text[]) as name) as x
where not exists (select from batchwright_step where run = $1 and step = $2) order by name
on conflict (run, step) do update set renamed_to = s.renamed_to
returning coalesce(renamed_to = $2 or renamed_to = any ($4), false)";

/// $5 are steps that have to be done, and $6 is the owner of the part around, or 0. Nobody can take
/// that part while its lease is locked here, so what is split belongs to the one who has it.
const SPLIT: &str = "
with lost as ({lost}
), around as (
    select from batchwright_lease where owner = $6 and owner <> 0 for key share
), run as (
    select r.run from batchwright_run r join batchwright_start b using (run)
    where r.run = $1 and b.start = $3 and r.state = 'open' and b.ended_at is null for share of r
), step as (
    insert into batchwright_step (run, step, parts, start) select run, $2, cardinality($4), $3 from run
    where not exists (select from lost) and ($6 = 0 or exists (select from around))
    on conflict do nothing returning run
), part as (
    insert into batchwright_part (run, step, part, input)
    select step.run, $2, n - 1, input::json from step, unnest($4) with ordinality as x (input, n)
), lease as (
    insert into batchwright_lease (run, step, part)
    select step.run, $2, n from step, generate_series(0, cardinality($4) - 1) as n
)
select (select array_agg(name) from lost), exists (select from step)";

/// With fewer parts than this it does not matter how the database finds one.
pub(crate) const MANY: usize = 1000;

/// Makes the server forget its plans, for this connection.
pub(crate) const PLAN_ANEW: &str = "discard plans";

/// The steps from $2 to $3 that are not done, but not those inside of their parts, and whether somebody
/// works on them (R8). After them those of $4 that are not there (R28).
pub(crate) fn unfinished() -> String {
    UNFINISHED
        .replace("{open}", OPEN)
        .replace("{has_open}", &has_open("s.run", "s.step"))
}

const UNFINISHED: &str = "
select step, owned from (
    select s.step, s.created_at, exists (
        select from {open}
        where l.run = s.run and l.step = s.step and l.owner <> 0 and l.until >= clock_timestamp()
    ) as owned
    from batchwright_step s
    where s.run = $1 and s.step >= $2 and ($3 = '' or s.step < $3)
        and strpos(substr(s.step, length($2) + 1), ' > ') = 0
        and {has_open}
    union all
    select begun.step, null, false from unnest($4::text[]) as begun (step)
    where not exists (select from batchwright_step s where s.run = $1 and s.step = begun.step and s.renamed_to is null)
) as unfinished order by created_at, step";

/// The first steps from $2 to $3, but not those inside of their parts (R28).
pub(crate) const BEGUN: &str = "
select step from batchwright_step
where run = $1 and step >= $2 and ($3 = '' or step < $3) and strpos(substr(step, length($2) + 1), ' > ') = 0
order by step limit 10";

/// The steps from $2 to $3 that are not done, and those of $4 that are not there (R4).
pub(crate) fn undone() -> String {
    UNDONE.replace("{has_open}", &has_open("s.run", "s.step"))
}

const UNDONE: &str = "
select step from (
    select s.step, s.created_at from batchwright_step s
    where s.run = $1 and s.step >= $2 and ($3 = '' or s.step < $3)
        and {has_open}
    union all
    select begun.step, null from unnest($4::text[]) as begun (step)
    where not exists (select from batchwright_step s where s.run = $1 and s.step = begun.step and s.renamed_to is null)
) as undone order by created_at, step";

/// The owners whose lease was not renewed: those who still seemed to have it, and the others. Passes over
/// those that somebody has locked, because it can be their owner who is about to end the part, and
/// the heartbeat must not wait for that. `owner <> 0` is there for the index.
///
/// Also says whether somebody has asked the start to stop.
pub(crate) const BEAT: &str = "
with start as (
    update batchwright_start set seen_at = clock_timestamp(), until = clock_timestamp() + make_interval(secs => $4)
    where start = $1 returning stop
), mine as (
    select l.run, l.step, l.part, beat.lease
    from batchwright_lease l join unnest($2, $3) as beat (owner, lease) using (owner)
    where l.owner <> 0 for no key update of l skip locked
), renewed as (
    update batchwright_lease l set until = clock_timestamp() + make_interval(secs => mine.lease)
    from mine where (l.run, l.step, l.part) = (mine.run, mine.step, mine.part)
    returning l.owner
), others as (
    select owner, exists (select from batchwright_lease l where l.owner = beat.owner and l.owner <> 0) as is_there
    from unnest($2) as beat (owner) where owner not in (select owner from renewed)
)
select coalesce((select stop from start), false),
    (select coalesce(array_agg(owner), '{}') from others where is_there),
    (select coalesce(array_agg(owner), '{}') from others where not is_there)";

/// The last statement of every transaction. The setting is gone if the transaction is another one
/// than it was at the beginning (R20).
///
/// The lease goes away with the last save. But a function can choose an isolation level in which a transaction must not touch a
/// row that has changed since it began, and the heartbeat changes that one every few seconds. Then it stays, which the third
/// value says.
pub(crate) const SAVE: &str = "
with level as (
    select current_setting('transaction_isolation') in ('read committed', 'read uncommitted') as is_low
), part as (
    update batchwright_part
    set seq = $5, position = coalesce($6::json, position), source = coalesce($7::json, source), sending = $8::json,
        read = read + $9, written = written + $10, rejected = rejected + $11, in_doubt = in_doubt + $12,
        output = coalesce($13::json, output), done = $14, saved_at = clock_timestamp(), settings = coalesce($18::json, settings)
    where run = $1 and step = $2 and part = $3 and owner = $4 and seq = $5 - 1
        and current_setting('batchwright.tx', true) = 'open'
    returning run, step, part
), lease as (
    delete from batchwright_lease l using part, level
    where $14 and is_low and (l.run, l.step, l.part) = (part.run, part.step, part.part)
), reject as (
    insert into batchwright_reject (run, step, part, position, kind, reason, item)
    select part.*, x.position::json, x.kind, x.reason, x.item from part, unnest($15, $16, $17, $19) as x (position, kind, reason, item)
)
select exists (select from part), current_setting('batchwright.tx', true) is not distinct from 'open', $14 and not is_low
from level";

/// Takes the lease of a part away after its last save, if that could not do it. It does not matter whether this works,
/// because nobody looks at the lease of a part that is done.
pub(crate) const FORGET: &str =
    "delete from batchwright_lease where run = $1 and step = $2 and part = $3 and owner = $4";

/// Until when a start counts as alive. A process of version 0.0.1 can still be at work after the tables were brought up to date. It
/// only says when it was heard of, and most have the usual lease.
macro_rules! alive_until {
    () => {
        "case when until > seen_at then until else seen_at + interval '30 seconds' end"
    };
}

/// Whether a start is at work, as far as anybody knows.
macro_rules! is_alive {
    () => {
        concat!(
            "ended_at is null and ",
            $crate::postgres::statements::alive_until!(),
            " >= clock_timestamp()"
        )
    };
}
pub(crate) use {alive_until, is_alive};

/// If a start is written down already, because an answer was lost, it counts as alive again. It can be there from an earlier round, in
/// which it has done nothing. Nobody has asked it to stop in this one.
macro_rules! or_again {
    () => {
        "
on conflict (start) do update set run = excluded.run, seen_at = clock_timestamp(), until = excluded.until,
    stop = batchwright_start.stop and batchwright_start.run = excluded.run"
    };
}

/// Writes a start down.
pub(crate) const START: &str = concat!(
    "
insert into batchwright_start (start, run, host, until)
values ($1, $2, $3, clock_timestamp() + make_interval(secs => $4))",
    or_again!()
);

/// Writes a start down that wants to be alone, unless another one is at work on the run. Then says how that is called, when it was
/// heard of last and for how many seconds it still counts as alive (R2). The run has to be locked before, in a statement
/// before this one, so that this sees what the last one with the same wish has written. If an answer was lost, the start is known.
/// Then nobody is in its way, unless its lease is over: others can have begun since then.
pub(crate) const ALONE: &str = concat!(
    "
with other as (
    select host, seen_at, ",
    alive_until!(),
    " as until from batchwright_start
    where run = $2 and start <> $1 and ",
    is_alive!(),
    "
        and not exists (select from batchwright_start where start = $1 and run = $2 and until >= clock_timestamp())
    order by seen_at desc limit 1
), mine as (
    insert into batchwright_start (start, run, host, until)
    select $1, $2, $3, clock_timestamp() + make_interval(secs => $4) where not exists (select from other)",
    or_again!(),
    "
)
select host, (extract(epoch from seen_at) * 1000000)::bigint, extract(epoch from until - clock_timestamp())::float8 from other"
);

/// Whether a run is open and knows this start, which has not ended. From here on nobody takes or splits anything.
pub(crate) const AT_WORK: &str = "
select from batchwright_run r join batchwright_start b using (run)
where r.run = $1 and b.start = $2 and r.state = 'open' and b.ended_at is null for no key update of r";

/// The same for a split. Several can do that at the same time.
pub(crate) const WORKS: &str = "
select from batchwright_run r join batchwright_start b using (run)
where r.run = $1 and b.start = $2 and r.state = 'open' and b.ended_at is null for share of r";

/// The step $2 of the run $1 and the steps inside of its parts, such as `$2[3] > load`. The range is for the index, and the
/// backslash is the character after the bracket. Others can be in it as well, such as a step `$2[old]` at the top.
const ITS: &str = r"run = $1 and (step = $2 or step >= $2 || '[' and step < $2 || E'\\'
    and substr(step, length($2) + 1) ~ '^[[][0-9]+[]] > ')";

/// Whether a step is there under this name, whether it is done, and whether somebody works on it or inside of it.
pub(crate) fn state_of_step() -> String {
    STATE_OF_STEP
        .replace("{its}", ITS)
        .replace("{has_open}", &has_open("$1", "$2"))
}

const STATE_OF_STEP: &str = "
select exists (select from batchwright_step where run = $1 and step = $2 and renamed_to is null),
    {has_open} is null,
    exists (select from batchwright_lease where {its} and owner <> 0 and until >= clock_timestamp())";

/// Waits for the owners of the parts of a step that are about to commit, and lets none of them do it after this.
pub(crate) fn hold() -> String {
    format!(
        "select count(*) from (select from batchwright_part where {ITS} and not done for no key update) as held"
    )
}

/// Notes why a step has failed that was never split (R4). Nothing happens if this is only another name of a step.
pub(crate) const FAIL: &str =
    "insert into batchwright_step (run, step, parts, start, failure) values ($1, $2, 0, $3, $4)
    on conflict do nothing";

/// Notes why a step has no result, and those inside of it that are not done either (R4).
pub(crate) fn fail_all() -> String {
    let undone = has_open("s.run", "s.step");
    format!("update batchwright_step s set failure = $3 where {ITS} and {undone}")
}

/// The notes about items on their way out, for the parts that are left of that step.
pub(crate) fn notes() -> String {
    format!(
        "select step, part, sending::text from batchwright_part where {ITS} and not done and sending is not null
        order by step, part"
    )
}

/// Records these items as set aside and in doubt (R22).
pub(crate) const DOUBT: &str = "
with doubt as (
    select * from unnest($2, $3, $4, $5, $6) with ordinality as x (step, part, position, kind, reason, n)
), counted as (
    update batchwright_part p set in_doubt = in_doubt + x.items
    from (select step, part, count(*) as items from doubt group by step, part) as x
    where p.run = $1 and (p.step, p.part) = (x.step, x.part)
)
insert into batchwright_reject (run, step, part, position, kind, reason)
select $1, step, part, position::json, kind, reason from doubt order by n";

/// Ends what is left of that step. Its owners find that the parts are not their own any more.
pub(crate) fn close() -> [String; 2] {
    [
        "update batchwright_part set owner = 0, done = true, sending = null where {its} and not done",
        "delete from batchwright_lease where {its}",
    ]
    .map(|sql| sql.replace("{its}", ITS))
}

/// A time in microseconds, which every client can read.
fn micros(time: &str) -> String {
    format!("(extract(epoch from {time}) * 1000000)::bigint")
}

/// What was done in the run `{run}`, and what was left out in it. An item that a step inside of a part has read counts for the step at the
/// top as well, so only those at the top are added up. But what was set aside in there is not among their counts if the job goes on
/// without the step around it. So these are counted one by one.
///
/// A run that is completed has all of this in its own row, and then `{unknown}` is false. Nothing is read in that case.
const TOTALS: &str = "(
    select coalesce(sum(read), 0)::bigint as read, coalesce(sum(written), 0)::bigint as written
    from batchwright_part where run = {run} and strpos(step, ' > ') = 0 and {unknown}
) as done cross join lateral (
    select count(*) filter (where kind <> 'doubt') as rejected, count(*) filter (where kind = 'doubt') as in_doubt
    from batchwright_reject where run = {run} and {unknown}
) as aside cross join lateral (
    select count(*)::int as left_out from batchwright_step where run = {run} and failure is not null and {unknown}
) as ended";

/// The numbers of the run `r`, from its own row or from [`TOTALS`].
const ITS_TOTALS: &str = "coalesce(r.read, done.read), coalesce(r.written, done.written), coalesce(r.rejected, aside.rejected),
    coalesce(r.in_doubt, aside.in_doubt), coalesce(r.left_out, ended.left_out)::bigint";

/// For the run `r`. One that is completed has its numbers, unless an older version has done that.
fn totals_of_r() -> String {
    TOTALS
        .replace("{run}", "r.run")
        .replace("{unknown}", "r.rejected is null")
}

/// What was done in the run $1, and what was left out in it.
pub(crate) fn totals() -> String {
    let totals = totals_of_r();
    format!(
        "select {ITS_TOTALS} from batchwright_run r cross join lateral {totals} where r.run = $1"
    )
}

/// Marks the run $1 as completed, with the value $2.
pub(crate) fn complete() -> String {
    let totals = TOTALS.replace("{run}", "$1").replace("{unknown}", "true");
    format!(
        "update batchwright_run set state = 'completed', value = $2::json, ended_at = clock_timestamp(), read = done.read,
            written = done.written, rejected = aside.rejected, in_doubt = aside.in_doubt, left_out = ended.left_out
        from {totals} where run = $1"
    )
}

/// The runs that are like this. What is asked for is in the text, because one statement for all questions would be as slow as the
/// slowest of them. $1 is the job, $2 the key, $3 for how many seconds nobody may have worked on it, $4 how many seconds ago it has to
/// have ended, $5 how many there are at most, and $6 how many seconds ago it can have been completed at most.
pub(crate) fn runs(query: &RunQuery) -> String {
    let (is_alive, state) = (is_alive!(), query.is_open().then_some("state = 'open'"));
    // It is as old as its last sign of life, and one that nobody has started is as old as the run. A start that was refused has not worked.
    let idle = query.idle_for().map(|_| {
        concat!(
            "created_at <= clock_timestamp() - make_interval(secs => $3) and not exists (
                select from batchwright_start b where b.run = r.run and b.ending is distinct from 'refused'
                    and (",
            is_alive!(),
            " or greatest(b.seen_at, b.ended_at) > clock_timestamp() - make_interval(secs => $3))
            )"
        )
    });
    // An older version has completed it without its numbers.
    let unclean = "state = 'completed' and (
        coalesce(rejected + in_doubt > 0, exists (select from batchwright_reject x where x.run = r.run))
        or coalesce(left_out > 0, exists (select from batchwright_step s where s.run = r.run and s.failure is not null))
    )";
    let these = [
        query.of_job().map(|_| "job = $1"),
        query.of_key().map(|_| "key = $2"),
        state,
        idle,
        query.is_unclean().then_some(unclean),
        query.completed_for().map(
            |_| "state = 'completed' and ended_at >= clock_timestamp() - make_interval(secs => $6)",
        ),
        query
            .ended_for()
            .map(|_| "ended_at < clock_timestamp() - make_interval(secs => $4)"),
    ];
    let these: Vec<_> = these.into_iter().flatten().chain(["true"]).collect();
    with_details(&these.join(" and "), "run desc", is_alive)
}

/// The last round of the run with the job $1 and the key $2, like an answer to [`runs`].
pub(crate) fn find() -> String {
    with_details("job = $1 and key = $2", "round desc", is_alive!())
}

/// The first $5 of these runs, with their starts and what was done in them.
fn with_details(these: &str, order: &str, is_alive: &str) -> String {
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
    ] = times.map(micros);
    let totals = totals_of_r();
    format!(
        "select r.run, r.job, r.key, r.round, r.state, r.params::text, r.value::text, {created}, {ended}, {ITS_TOTALS}, a.at_work, a.starts,
            s.start, s.host, {start_began}, {start_seen}, {start_ended}, s.is_alive, s.ending, s.failure, {unblocked}
        from (select * from batchwright_run r where {these} order by {order} limit $5) as r
        cross join lateral (
            select count(*) as starts, count(*) filter (where {is_alive}) as at_work from batchwright_start b where b.run = r.run
        ) as a left join lateral (
            select *, {is_alive} as is_alive from batchwright_start b where b.run = r.run
            order by is_alive desc, case when {is_alive} then seen_at end desc, began_at desc, start desc limit 1
        ) as s on true cross join lateral {totals}
        order by r.{order}"
    )
}

/// The starts of the run $1, the last one first, and $2 at most.
pub(crate) fn starts() -> String {
    let [began, seen, ended] = ["began_at", "seen_at", "ended_at"].map(micros);
    let is_alive = is_alive!();
    format!(
        "select start, host, {began}, {seen}, {ended}, {is_alive}, ending, failure from batchwright_start b where run = $1
        order by b.began_at desc, start desc limit $2"
    )
}

/// What the starts $1 have done for their steps.
pub(crate) fn works() -> String {
    let [began, seen, ended] = ["began_at", "seen_at", "ended_at"].map(micros);
    format!(
        "select start, step, {began}, {seen}, {ended}, ending, failure, parts::bigint, read, written, rejected, in_doubt, chunks, tries,
            read_ms, work_ms, write_ms, save_ms, wait_ms
        from batchwright_work w where start = any($1) order by w.began_at, step"
    )
}

/// Writes down what the start $2 of the run $1 has done for the steps $3, unless it has ended or the run does not know it. A row that is
/// there gets the new numbers, but the start has come to the step when it did so the first time.
pub(crate) const NOTE: &str = "
insert into batchwright_work (
    run, start, step, began_at, seen_at, ended_at, ending, failure, parts, read, written, rejected, in_doubt, chunks, tries,
    read_ms, work_ms, write_ms, save_ms, wait_ms
)
select b.run, b.start, x.step, clock_timestamp() - make_interval(secs => x.began), clock_timestamp(),
    clock_timestamp() - make_interval(secs => x.ended), x.ending, x.failure, x.parts, x.read, x.written, x.rejected, x.in_doubt,
    x.chunks, x.tries, x.read_ms, x.work_ms, x.write_ms, x.save_ms, x.wait_ms
from batchwright_start b, unnest(
    $3, $4::float8[], $5::float8[], $6::text[], $7::text[], $8::int[], $9::bigint[], $10::bigint[], $11::bigint[], $12::bigint[],
    $13::bigint[], $14::bigint[], $15::bigint[], $16::bigint[], $17::bigint[], $18::bigint[], $19::bigint[]
) as x (
    step, began, ended, ending, failure, parts, read, written, rejected, in_doubt, chunks, tries, read_ms, work_ms, write_ms, save_ms,
    wait_ms
)
where b.start = $2 and b.run = $1 and b.ended_at is null
order by x.step
on conflict (start, step) do update set seen_at = excluded.seen_at, ended_at = excluded.ended_at, ending = excluded.ending,
    failure = excluded.failure, parts = excluded.parts, read = excluded.read, written = excluded.written, rejected = excluded.rejected,
    in_doubt = excluded.in_doubt, chunks = excluded.chunks, tries = excluded.tries, read_ms = excluded.read_ms,
    work_ms = excluded.work_ms, write_ms = excluded.write_ms, save_ms = excluded.save_ms, wait_ms = excluded.wait_ms";

/// What time it is for the server.
pub(crate) fn now() -> String {
    format!("select {}", micros("clock_timestamp()"))
}

/// The steps of the run $1. A part is given up if its owners vanished $2 times.
pub(crate) fn steps() -> String {
    let [created, saved] = ["s.created_at", "p.saved_at"].map(micros);
    let vanished = VANISHED.replace("{inside}", INSIDE).replace("$4", "0");
    format!(
        "select s.step, s.parts::bigint, s.failure, {created}, p.done, p.read, p.written, p.rejected, p.in_doubt, {saved},
            l.owned, l.given_up, p.files::text
        from batchwright_step s cross join lateral (
            select count(*) filter (where done) as done, coalesce(sum(read), 0)::bigint as read,
                coalesce(sum(written), 0)::bigint as written, coalesce(sum(rejected), 0)::bigint as rejected,
                coalesce(sum(in_doubt), 0)::bigint as in_doubt, max(saved_at) as saved_at,
                json_agg(json_build_array(part, sending) order by part) filter (
                    where not done and sending -> 'file' is not null
                ) as files
            from batchwright_part where run = s.run and step = s.step
        ) as p cross join lateral (
            select count(*) filter (where is_owned) as owned,
                coalesce(array_agg(part order by part) filter (where not is_owned and vanished >= $2), '{{}}') as given_up
            from (
                select l.part, l.owner <> 0 and l.until >= clock_timestamp() as is_owned, {vanished} as vanished
                from {OPEN} where l.run = s.run and l.step = s.step and (l.owner <> 0 or l.vanished > 0)
            ) as l
        ) as l
        where s.run = $1 and s.renamed_to is null order by s.created_at, s.step"
    )
}

/// The items of the run $1 that were set aside, without the first $2, and $3 at most.
pub(crate) fn rejects() -> String {
    let created = micros("created_at");
    format!(
        "select step, part, position::text, kind, reason, {created}, item from batchwright_reject
        where run = $1 order by id offset $2 limit $3"
    )
}

/// Deletes some of the runs that ended more than $1 seconds ago. Not too many at once, because all that they have goes with them,
/// and nobody waits for that without an end.
pub(crate) const DELETE: &str = "
with old as (
    select r.run, (select coalesce(sum(parts), 0) from batchwright_step s where s.run = r.run) as parts
    from batchwright_run r where ended_at < clock_timestamp() - make_interval(secs => $1)
    order by r.run limit 100
), few as (
    select run, sum(parts) over (order by run) - parts as before from old
)
delete from batchwright_run where run in (select run from few where before < 10000)";
