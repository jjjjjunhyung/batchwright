//! The statements. `batchwright_` stands for what the names of the tables begin with, and is
//! replaced by that together with their schema.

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
const OPEN: &str = "batchwright_lease l join batchwright_part p on not p.done and (p.run, p.step, p.part) = (l.run, l.step, l.part)";

/// Those of the steps {seen} that are not done, or not there (R12).
const LOST: &str = "
    select name from unnest({seen}::text[]) as seen (name)
    where not exists (select from batchwright_step s where s.run = $1 and s.step = seen.name)
        or exists (select from {open} where l.run = $1 and l.step = seen.name)";

/// Takes the row of the part as well as that of the lease. An old owner that is about to commit
/// still has the first one, and then the part is not free yet. The run comes first, as everywhere,
/// so that this never waits for `abandon` or `finish` with something in its hands. A start that has
/// ended gets nothing, not even if this call was on its way for so long.
///
/// There can be 100,000 parts, and this must not look at all of them each time. Most were not taken
/// by anybody yet, so the others are looked for on their own, with an index. A step also leaves its
/// parts behind when they are done, but not their leases. `any (array[..])` is an `=` that keeps the
/// database from reading them all as the beginning of a merge.
///
/// Takes nothing if one of the steps $8 is not done.
const TAKE: &str = "
with start as (
    select from batchwright_run r join batchwright_start b using (run)
    where r.run = $1 and b.start = $3 and r.state = 'open' and b.ended_at is null for share of r, b
), used as (
    select l.part, l.taken + case when l.owner = $4 then 0 else 1 end as taken, {vanished} as vanished,
        l.run, l.step, p.seq, l.owner = $4 as own
    from {open}
    where l.run = $1 and l.step = $2 and (l.owner <> 0 or l.vanished > 0) and l.part <> all($6)
        and (l.owner in (0, $4) or l.until < clock_timestamp()) and {vanished} < $7 and exists (select from start)
    order by own desc, 3, l.part
    limit 1
    for update of l, p skip locked
), fresh as (
    select l.part, l.taken + 1 as taken, 0 as vanished, l.run, l.step, p.seq
    from batchwright_lease l
        join batchwright_part p on not p.done and p.run = l.run and p.step = l.step and p.part = any (array[l.part])
    where l.run = $1 and l.step = $2 and l.owner = 0 and l.vanished = 0 and l.part <> all($6)
        and exists (select from start)
    order by l.part
    limit 1
    for update of l, p skip locked
), free as (
    select * from (select * from used union all select *, false from fresh) as found
    order by own desc, vanished, part
    limit 1
), lost as ({lost}
), mine as (
    select part, taken, vanished, seq + {inside} as saves from free l where not exists (select from lost)
), part as (
    update batchwright_part p set owner = $4 from mine where p.run = $1 and p.step = $2 and p.part = mine.part
    returning p.*
), lease as (
    update batchwright_lease l
    set owner = $4, start = $3, taken = mine.taken, vanished = mine.vanished, seq = mine.saves,
        until = clock_timestamp() + make_interval(secs => $5 * 2 ^ mine.vanished)
    from mine where l.run = $1 and l.step = $2 and l.part = mine.part
)
select part.part, part.seq, part.input::text, part.source::text, part.position::text, part.sending::text,
    part.read, part.written, part.rejected, part.in_doubt, mine.taken > 1, mine.vanished, mine.saves,
    (select parts from batchwright_step where run = $1 and step = $2)
from part, mine";

/// What there is if nothing could be taken. No row if the run does not know the start, or the start
/// has ended. $4 is no owner number here.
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
select r.state = 'open', s.step is not null,
    (select count(*) from used) + (select count(*) from fresh),
    (select count(*) from used where owned or not (unwanted or given_up)) + (select count(*) from fresh where not unwanted),
    (select coalesce(array_agg(part order by part), '{}') from used where given_up and not (owned or unwanted))
from batchwright_run r join batchwright_start b using (run) left join batchwright_step s on s.run = r.run and s.step = $2
where r.run = $1 and b.start = $6 and b.ended_at is null";

pub(crate) fn take() -> String {
    TAKE.replace("{vanished}", VANISHED)
        .replace("{inside}", INSIDE)
        .replace("{lost}", &lost("$8"))
        .replace("{open}", OPEN)
}

pub(crate) fn left() -> String {
    LEFT.replace("{vanished}", VANISHED)
        .replace("{inside}", INSIDE)
        .replace("{open}", OPEN)
}

pub(crate) fn split() -> String {
    SPLIT.replace("{lost}", &lost("$5"))
}

pub(crate) fn lost(seen: &str) -> String {
    LOST.replace("{seen}", seen).replace("{open}", OPEN)
}

/// What a step came to whose parts are all done.
pub(crate) const DONE: &str = "
select case when count(*) = 1 then (array_agg(output::text))[1] end, coalesce(sum(read), 0)::bigint,
    coalesce(sum(written), 0)::bigint, coalesce(sum(rejected), 0)::bigint, coalesce(sum(in_doubt), 0)::bigint
from batchwright_part where run = $1 and step = $2";

/// The same, but no row if one of them is not.
pub(crate) fn done_only() -> String {
    let all = "(select parts from batchwright_step where run = $1 and step = $2)";
    format!("{DONE} having count(*) filter (where done) = {all}")
}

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

/// The statistics do not know a run that has just been split, and then the database compares every
/// lease with every part.
pub(crate) const ANALYZE: &str = "analyze (skip_locked) batchwright_part, batchwright_lease";
/// With fewer parts than this it does not matter.
pub(crate) const MANY: usize = 1000;

/// The steps from $2 to $3 that are not done, but not those inside of their parts, and whether somebody
/// works on them (R8). After them those of $4 that are not there (R28).
pub(crate) fn unfinished() -> String {
    UNFINISHED.replace("{open}", OPEN)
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
        and exists (select from {open} where l.run = s.run and l.step = s.step)
    union all
    select begun.step, null, false from unnest($4::text[]) as begun (step)
    where not exists (select from batchwright_step s where s.run = $1 and s.step = begun.step)
) as unfinished order by created_at, step";

/// The first steps from $2 to $3, but not those inside of their parts (R28).
pub(crate) const BEGUN: &str = "
select step from batchwright_step
where run = $1 and step >= $2 and ($3 = '' or step < $3) and strpos(substr(step, length($2) + 1), ' > ') = 0
order by step limit 10";

/// The steps from $2 to $3 that are not done, and those of $4 that are not there (R4).
pub(crate) fn undone() -> String {
    UNDONE.replace("{open}", OPEN)
}

const UNDONE: &str = "
select step from (
    select s.step, s.created_at from batchwright_step s
    where s.run = $1 and s.step >= $2 and ($3 = '' or s.step < $3)
        and exists (select from {open} where l.run = s.run and l.step = s.step)
    union all
    select begun.step, null from unnest($4::text[]) as begun (step)
    where not exists (select from batchwright_step s where s.run = $1 and s.step = begun.step)
) as undone order by created_at, step";

/// The owners whose lease was not renewed, and whether they still seemed to have it. Passes over
/// those that somebody has locked, because it can be their owner who is about to end the part, and
/// the heartbeat must not wait for that. `owner <> 0` is there for the index.
pub(crate) const BEAT: &str = "
with start as (
    update batchwright_start set seen_at = clock_timestamp() where start = $1
), mine as (
    select l.run, l.step, l.part, beat.lease
    from batchwright_lease l join unnest($2, $3) as beat (owner, lease) using (owner)
    where l.owner <> 0 for no key update of l skip locked
), renewed as (
    update batchwright_lease l set until = clock_timestamp() + make_interval(secs => mine.lease)
    from mine where (l.run, l.step, l.part) = (mine.run, mine.step, mine.part)
    returning l.owner
)
select owner, exists (select from batchwright_lease l where l.owner = beat.owner and l.owner <> 0)
from unnest($2) as beat (owner) where owner not in (select owner from renewed)";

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
        output = coalesce($13::json, output), done = $14, saved_at = clock_timestamp()
    where run = $1 and step = $2 and part = $3 and owner = $4 and seq = $5 - 1
        and current_setting('batchwright.tx', true) = 'open'
    returning run, step, part
), lease as (
    delete from batchwright_lease l using part, level
    where $14 and is_low and (l.run, l.step, l.part) = (part.run, part.step, part.part)
), reject as (
    insert into batchwright_reject (run, step, part, position, kind, reason)
    select part.*, x.position::json, x.kind, x.reason from part, unnest($15, $16, $17) as x (position, kind, reason)
)
select exists (select from part), current_setting('batchwright.tx', true) is not distinct from 'open', $14 and not is_low
from level";

/// Takes the lease of a part away after its last save, if that could not do it. It does not matter whether this works,
/// because nobody looks at the lease of a part that is done.
pub(crate) const FORGET: &str =
    "delete from batchwright_lease where run = $1 and step = $2 and part = $3 and owner = $4";
