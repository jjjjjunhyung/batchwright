# Tables

Version 2, with 1 addition. The names of the tables are the same in every database. In MongoDB they are collections, and
the few things that are different there are [below](#in-mongodb). So is [what is different in MySQL and MariaDB](#in-mysql-and-mariadb),
with statements for these.

`prepare` creates the tables, and adds what is missing in those of an older version (R6). Every program can call it before its first
start, also while others are at work. For a database that is changed by migrations only, the statements are in the modules `postgres`
and `mysql`: `SCHEMA` makes everything, and `ADDITIONS` has what came after the first version for this database, one text for each
number. `UPGRADES` in `postgres` is for the tables of 0.0.1.

In PostgreSQL the tables are in the first schema of the `search_path`, or in another one:
`Pg::connect(address).await?.schema("batch")`. `prepare` makes that one as well.

What else there is to know for whoever looks after the database is in [production.md](production.md): poolers, TLS, connections, backups
and a failover.

## Older and newer versions of the crate

Within 1.x nothing is taken away from the tables and nothing gets another meaning. There are only additions: a table, a column, a
value. So programs with different versions work with the same tables at the same time, also on the same run, from 0.1.0 on:

1. Call `prepare` with the new version, or run the `ADDITIONS` that are missing. Programs with the old one go on meanwhile.
2. Replace the programs, one after the other. Each of them goes on where another one has left a run.

A program that needs an addition that is not there says to call `prepare`, and does nothing else. Additions that it does not know are
no reason to stop, so a program can also go back to an older version. That one does not know what is new: 0.1.0 writes nothing into
`batchwright_work` and no numbers into a run that it completes, and `runs(..)` adds them up then. If it deletes a run in MongoDB, the
rows in `batchwright_work` stay until somebody calls `delete(..)` or `prepare` with a newer version.

Only a change that makes older programs do harm gives the tables another version. Programs refuse tables of a version that they do not
know. That was so for 0.0.1, whose tables have version 1.

## The tables

`batchwright_version`: one row.

| Column | Type | Meaning |
|---|---|---|
| version | int | version of these tables (R6) |
| additions | int | how much was added to them since 0.1.0. A table without this column has nothing of it |

`batchwright_run`: one row per run and round. Unique: job, key, round.

| Column | Type | Meaning |
|---|---|---|
| run | bigint, key | number of the run |
| job, key | text | what the run is called (R1) |
| round | int | 1, and one more with each `again` (R5). The highest round is the one that counts |
| state | text | `open`, `completed` or `abandoned` (R5). A program leaves a run alone if it does not know its state (R6) |
| params | json, empty | parameters of the first start (R3). Empty from `again` until the next start |
| value | json, empty | what the job function returned (R2) |
| created_at, ended_at | time | |
| read, written | bigint, empty | what the steps at the top have read and written in all starts. These and the next two are there once the run is completed, unless 0.1.0 has done that (R33) |
| rejected, in_doubt | bigint, empty | how many items were set aside, and how many are in doubt. Those of steps inside of parts are among them |
| left_out | int, empty | how many steps have no result, because the job has gone on without them or somebody has taken them out of the run (R4) |
| unblocked_at | time, empty | when somebody has called `unblock` last (R13, R37) |

`batchwright_start`: one row per start of a run that was open at that moment.

| Column | Type | Meaning |
|---|---|---|
| start | bigint, key | random number of the start |
| run | bigint | |
| host | text | where it ran, with the number of the process |
| began_at, seen_at, ended_at | time | `seen_at` moves three times per lease while the process lives |
| ending | text, empty | `completed`, `stopped`, `failed` or `refused`. Empty and not seen for a while: it vanished (R5). One that was refused has done nothing in the run, for example because of other parameters (R3), or because the starts before it came to nothing (R37) |
| failure | text, empty | the error and what caused it, at most 4,000 characters, also of a start that was stopped if something else went wrong in it (R29). It can contain data of an item, unless the job takes that out with `Job::mask` (R31) |
| until | time | until when the start counts as alive (R2). It moves together with `seen_at` |
| stop | bool | somebody has asked it to stop (R29) |

`batchwright_step`: one row per step. Key: run, step.

| Column | Type | Meaning |
|---|---|---|
| run | bigint | |
| step | text | name of the step. A step inside of a part is called `files[3] > load`. No step at the top has ` > ` in its name, so `files[3]` and `files[old]` are steps of their own beside `files` |
| parts | int | number of parts (R10) |
| start | bigint | the start that began it |
| created_at | time | |
| failure | text, empty | why it has no result, if the job has gone on without it or somebody has taken it out of the run (R4). Its parts then count as done |
| renamed_to | text, empty | the name of the step that this is only an older name for (R8). Such a row has no parts, and nobody begins a step under it |

`batchwright_part`: one row per part. Key: run, step, part.

| Column | Type | Meaning |
|---|---|---|
| run, step, part | | parts count from 0 |
| input | json | what the split gave this part (R10) |
| owner | bigint | random number of the last owner, 0 if there was none (R11) |
| seq | bigint | number of times something was saved. A save has to be the next one (R12) |
| source | json, empty | what the part reads from (R28) |
| position | json, empty | where reading goes on (R16) |
| sending | json, empty | items on their way out: `{"maybe": [positions]}`. If each item has a result of its own, `settled` has those behind the position with which everything was done (R22). If the step ends without a result, each position in `maybe` becomes a row in `batchwright_reject`, and the note goes away. For a part that writes a file: `{"file": {"name", "bytes", "fingerprint"}}`, which is the file that has what was written so far, and how much of it counts. `packed` is there if it is, `whole` once only its name is missing, and `same_as` if somebody else writes the same file (R34) |
| read, written, rejected, in_doubt | bigint | counts over all starts. A record counts as read once something has become of it. An item in doubt that was sent again counts as written |
| output | json, empty | result of a step that is not split (R7) |
| done | bool | |
| saved_at | time, empty | when something was saved last |
| settings | json, empty | how the part reads its source, such as the separator of a CSV file (R28) |

`batchwright_lease`: one row per part that is not done. It goes away when the part is done. It is a row of
its own so that renewing a lease never waits for the transaction of a chunk, and never disturbs one. If a process
dies or loses its connection right after the last save of a part, the row can stay until the run is completed: in
MongoDB, MySQL and MariaDB, and in PostgreSQL if a function has chosen the isolation level `repeatable read` or
`serializable`. The lease of a part that is done means nothing.

| Column | Type | Meaning |
|---|---|---|
| run, step, part | | key |
| owner | bigint | 0 if nobody had it yet, or it was given back. No two parts have the same owner |
| start | bigint | the start that has it or had it last |
| until | time | by the clock of the database (R11) |
| taken | int | how often the part was taken. More than once means `again` (R9) |
| vanished | int | owners in a row that vanished without having saved anything (R13) |
| seq | bigint | how often something was saved for the part and the steps inside of it when it was taken, to see whether the owner saved anything (R13) |

`batchwright_reject`: one row per item that was set aside.

| Column | Type | Meaning |
|---|---|---|
| run, step, part | | |
| position | json | of the item |
| kind | text | `read`, `work`, `write`, `send` or `doubt` (R21, R22) |
| reason | text | the error, at most 4,000 characters. It can contain data of the item, unless the job takes that out with `Job::mask` (R31) |
| created_at | time | |
| id | bigint, key | |
| item | text, empty | the item itself, if the step keeps it (R21), at most 4,000 characters |

`batchwright_work`: one row for each start and each step at the top that it came to (R38). Key: start, step. All numbers are those
of this start alone, with what is inside of the step. The row changes with each heartbeat and at the end of the start, so after a
crash the last of it can be missing.

| Column | Type | Meaning |
|---|---|---|
| start, step | | |
| run | bigint | |
| began_at, ended_at | time | when the start came to the step, and when it was done with it |
| seen_at | time | when this row was written last |
| ending | text, empty | `completed`, `stopped` or `failed`. Without it the start is still in the step, or it has vanished there |
| failure | text, empty | why the step was not completed, as in `batchwright_start` |
| parts | int | how many parts the start has worked on |
| read, written, rejected, in_doubt | bigint | what it has saved |
| chunks, tries | bigint | how many chunks it has saved, and how often it has tried something again, because it can work the next time (R19) |
| read_ms, work_ms, write_ms, save_ms, wait_ms | bigint | where its time went, in milliseconds: in the source, in the functions that work on items, in those that write or send them, in the calls that save how far it is, and until something else was over. Parts that it works on at the same time are added up, so this can be longer than the step |

## In MongoDB

A value of the type `json` is stored as text, so that it comes back the way it was written. In a sharded cluster the
collections have to be on the same shard, as they are unless somebody shards or moves them. These are the names of the
keys, and the fields that are only there:

| Collection | `_id` | More fields |
|---|---|---|
| `batchwright_version` | `tables` | `swept_at`: when `prepare` has looked last for rows in `batchwright_work` whose run is gone, which it does once a day |
| `batchwright_run` | number of the run. There is no field `run`. Of the runs that are open, each has another job and key, which an index makes sure of | `steps`: goes up whenever a step is split, or is about to become another name. Whoever completes the run sees by it that nothing has changed since it has looked. `alone`: the last start that wanted to be alone, which is in the way of the next one until it is among the starts itself (R2). Its `call` is another number each time that this is written. `left`: nobody goes on with this round, which was given up (R5) |
| `batchwright_start` | number of the start. There is no field `start` | `call`: the number of the call that has written the row last. What an earlier one has sent can arrive after it, and changes nothing then (R2). `stop` has the numbers of the runs in which somebody has asked it to stop, so that this is about no other round (R29) |
| `batchwright_step` | `run/step` | `ready`: whether the parts are made. Until then the split is in `inputs`, and `created_at` is a time of the program that has written it. Then it becomes that of the server, like all others. `closing`: somebody has begun to end the step without a result, and this is what its `failure` will be. Whoever comes to the step next brings this to its end (R4). `formerly`: the older names, as long as not all of them are other names for this one. Nobody makes its parts before that, and from then on it stays a step. Of two steps that have this field and a name in common, the first one by the alphabet stays, and the other one becomes another name for it (R8) |
| `batchwright_part` | `run/step/part` | `settled`: how often somebody looked up what became of a commit (R18) |
| `batchwright_lease` | `run/step/part` | `session`: what the owner's last transaction ran in, so that others can end it. `by`: the owner number that began it. `turn`: another number whenever somebody takes the part, or another process looks up what became of its commit (R18). Both end what runs in `session`. So does whoever gives the run up, once none of its parts has an owner any more. If the number stays the same until the owner gives the part back, nobody has done that. Then the lease forgets the session, and the driver of its process can use it for something else. `marks`: one number for each process that is about to take the part. A failover that takes a step away takes them away as well, and then the part is not taken (R12) |
| `batchwright_reject` | made by the driver. For an item that was in doubt when its step ended without a result (R22) it is `run/step/part/` and the place in the note, so that two who do this at the same time record it once | |
| `batchwright_work` | `start/step` | |

## What to ask

A program asks with the calls of `Store`, which are the same for every database:

| Call | What it says |
|---|---|
| `find(job, key)` | the run with this key, its highest round: its state, how many starts are at work on it, how the last one has ended, what was read and written, and what was left out |
| `runs(&RunQuery::new())` | the same for a hundred runs, the last ones first. `job`, `key`, `open`, `idle`, `unclean`, `completed_within`, `ended_before` and `limit` say which ones |
| `starts(run, limit)` | each start of a run, the last one first, and what it has done for each step at the top |
| `steps(run)` | how far each step is, over all starts |
| `rejects(run, skip, limit)` | the items that were set aside, and why |

The same in words is one command: `show import-orders 2026-12-27`. The program that runs the job can have it, and so does the program
`batchwright`, see the module `operate` of the crate. With `--json` other programs can read it, and that stays the same in all versions 1.x.

The rest is for somebody with a client of the database, here for PostgreSQL. The same for MySQL and MariaDB is
[at the end](#in-mysql-and-mariadb). The tables may get more columns with every version, so name those that you want instead of asking
for `*`.

Runs that are open although nobody works on them, and how their last start ended.
Without an `ending` its process vanished, and without a `host` nobody has started the run since `again`. A
start that was refused, for example because of other parameters, is here as well, although nothing is wrong
with the run:

```sql
select r.job, r.key, s.ending, s.failure, s.host, s.seen_at
from batchwright_run r
left join lateral (
    select * from batchwright_start s where s.run = r.run order by s.began_at desc limit 1
) s on true
where r.state = 'open' and not exists (
    select from batchwright_start a
    where a.run = r.run and a.ending is null and a.until > now()
)
order by s.seen_at desc;
```

How far the open runs are:

```sql
select r.job, r.key, p.step, count(*) filter (where p.done) as done, count(*) as parts,
    sum(p.read) as read, sum(p.written) as written, sum(p.rejected) as rejected, max(p.saved_at) as saved_at
from batchwright_part p
join batchwright_run r using (run)
where r.state = 'open'
group by p.run, r.job, r.key, p.step
order by p.run, saved_at;
```

Parts that a living process works on, but for which nothing was saved in the last 10 minutes. For a `.run`
or a `.tx` that takes long this is normal:

```sql
select r.job, r.key, l.step, l.part, s.host, coalesce(p.saved_at, t.created_at) as last_sign
from batchwright_lease l
join batchwright_part p using (run, step, part)
join batchwright_step t using (run, step)
join batchwright_run r using (run)
join batchwright_start s on s.start = l.start
where l.owner <> 0 and l.until > now() and not p.done
    and coalesce(p.saved_at, t.created_at) < now() - interval '10 minutes';
```

Runs of the last week that were completed without something, and how much that is. Without `rejected` 0.1.0 has completed the run:

```sql
select job, key, ended_at, rejected, in_doubt, left_out
from batchwright_run
where state = 'completed' and ended_at > now() - interval '7 days' and (rejected > 0 or in_doubt > 0 or left_out > 0)
order by ended_at desc;
```

How long a step took in each run, and where the time went. A run with several starts has a row for each:

```sql
select r.key, w.began_at, w.ended_at - w.began_at as took, w.ending, w.written,
    round(w.written / greatest(extract(epoch from w.seen_at - w.began_at), 1)) as per_second,
    w.read_ms, w.work_ms, w.write_ms, w.save_ms, w.wait_ms
from batchwright_work w
join batchwright_run r using (run)
where r.job = 'import-orders' and w.step = 'load'
order by w.began_at desc limit 30;
```

What was set aside, and why:

```sql
select r.round, x.step, x.part, x.position, x.kind, x.reason, x.item
from batchwright_reject x
join batchwright_run r using (run)
where r.job = 'import-orders' and r.key = '2026-12-27'
order by r.round, x.created_at;
```

The first of these in MongoDB:

```js
db.batchwright_run.aggregate([
    { $match: { state: "open" } },
    { $lookup: {
        from: "batchwright_start", localField: "_id", foreignField: "run", as: "last",
        pipeline: [{ $sort: { began_at: -1 } }, { $limit: 1 }],
    } },
    { $lookup: {
        from: "batchwright_start", localField: "_id", foreignField: "run", as: "alive",
        pipeline: [{ $match: { ending: null, $expr: { $gt: ["$until", "$$NOW"] } } }],
    } },
    { $match: { alive: [] } },
    { $project: { job: 1, key: 1, "last.ending": 1, "last.failure": 1, "last.host": 1, "last.seen_at": 1 } },
])
```

## What to do

Do not change the tables by hand while a run is open. There are calls for it, on every `Store`, and a command for each of them (`operate`):

| Call | When |
|---|---|
| `stop(job, key)` | the processes that work on the run shall end soon. They finish the chunk they are at, and the next start goes on there (R29) |
| `unblock(job, key)` | parts were given up, because the processes that worked on them vanished (R13), or the last starts came to nothing and no other one begins (`max_starts`, R37), and the reason is gone |
| `drop_step(job, key, step)` | the program does not have a step any more that is not done, and the run cannot be completed because of it (R4). The step counts as done after that, and what it has saved stays. A program that still comes to it gets an error |
| `abandon(job, key)` | the run is not wanted any more, or its parameters or its input have changed (R5). If the call fails, make it again: only then can no process go on with the run |
| `again(job, key)` | a run that is completed or was given up shall be done once more (R5). The next start does everything again, and what the earlier round wrote is still there. Make the first step of the job delete it, if that matters. If the call fails, look at the run before you repeat it: the new round can be there all the same, and once it is completed this would begin one more |

## What a role needs

The role that calls `prepare` has to own the tables and may create more in their schema, as long as something is missing. After that
it needs no more than to read `batchwright_version`. So programs can work with another role, which owns nothing and does not have to.
This is enough for them, with the calls for an operator:

```sql
create role shop_batch login;
grant usage on schema public to shop_batch;
grant select on batchwright_version to shop_batch;
grant select, insert, update on batchwright_run, batchwright_start, batchwright_step, batchwright_part, batchwright_work to shop_batch;
grant select, insert, update, delete on batchwright_lease to shop_batch;
grant select, insert on batchwright_reject to shop_batch;
-- Only for `delete(..)`, which takes everything else of a run with it.
grant delete on batchwright_run to shop_batch;
```

What the functions of a job do with other tables comes on top of it. Do not forget the grants after an addition that makes a new
table: with [`alter default privileges`](production.md#the-tables-and-their-rights) the role gets them by itself. This is what each call needs: to select (S), insert (I), update
(U) and delete (D) rows of `batchwright_version` and the others:

| Call | version | run | start | step | part | lease | reject | work |
|---|---|---|---|---|---|---|---|---|
| a start | S | S I U | S I U | S I U | S I U | S I U D | S I | S I U |
| `find(..)`, `runs(..)` | S | S | S | S | S | | S | |
| `starts(..)` | S | | S | | | | | S |
| `steps(..)` | S | | | S | S | S | | |
| `rejects(..)` | S | | | | | | S | |
| `stop(..)` | S | S U | S U | | | | | |
| `unblock(..)` | S | S U | | | | S U | | |
| `drop_step(..)` | S | S U | | S U | S U | S D | I | |
| `abandon(..)` | S | S U | | | S U | S U | | |
| `again(..)` | S | S I U | | | | | | |
| `delete(..)` | S | S D | | S | | | | |

Somebody who only looks, such as an alarm that calls `batchwright check`, needs no more than to read them:

```sql
create role shop_watch login;
grant usage on schema public to shop_watch;
grant select on batchwright_version, batchwright_run, batchwright_start, batchwright_step, batchwright_part, batchwright_lease,
    batchwright_reject, batchwright_work to shop_watch;
```

In MongoDB a user needs the role `readWrite` of the database for a start, for `prepare` and for every call that changes something. To
look, `read` is enough. Let all programs that work on the same runs have the same user. A transaction that a dead process has left open
is ended by whoever takes its part, but the server only lets the same user do that. Another one has to wait until the server ends it,
which takes a minute, if both write the same documents.

## Delete old runs

A run that is deleted is forgotten: a start with the same key does its work again. `store.delete(..)` takes the time that has to have
gone by since a run ended:

```rust
store.delete(Duration::from_secs(90 * 24 * 60 * 60)).await?;
```

The command for it is `delete 90d --yes`, and without `--yes` it only says what it would delete. Runs that are open stay, however old they
are. `check --idle 30d` finds those that nobody goes on with.

By hand, in PostgreSQL the other tables follow the run:

```sql
delete from batchwright_run where state <> 'open' and ended_at < now() - interval '90 days';
```

In MongoDB the run comes last, so that a deletion that was cut off can be repeated:

```js
const before = new Date(Date.now() - 90 * 24 * 60 * 60 * 1000);
const old = db.batchwright_run.find({ state: { $ne: "open" }, ended_at: { $lt: before } })
    .map(run => run._id).toArray();
for (const name of ["start", "step", "part", "lease", "reject", "work"]) {
    db["batchwright_" + name].deleteMany({ run: { $in: old } });
}
db.batchwright_run.deleteMany({ _id: { $in: old } });
```

## In MySQL and MariaDB

The same statements make the tables in both (`mysql::SCHEMA`). They have begun with everything that the others got since 0.1.0, so they
have 1 addition from the start, and `mysql::ADDITIONS` is empty. `read` and `key` are words of SQL here and need backquotes.

Names are compared byte by byte, also a space at the end. A job and a key are a `varchar(200)`. The name of a step is a `varchar(750)`
together with the names of everything around it, and a step with a longer one is refused. A value of the type `json` is stored as
`longtext`, so that it comes back the way it was written: the type `json` of MySQL changes a number with many digits. A time is a
`datetime(6)` in UTC, so compare it with `utc_timestamp()` and not with `now()`.

This is only there:

| Table | |
|---|---|
| `batchwright_mark` | `tx`, a random number, and `run`. A row for each transaction in which a function of a job works. It is written as the first thing in there and deleted as the last one. So nobody ever sees one, unless the function has ended the transaction itself (R20). `delete(..)` takes it away with the run |
| `batchwright_lease` | `holder`: the same as `owner`, but without a value if nobody has the part. An index makes sure that no two parts have the same one |

No table has a foreign key, because a row with one locks the run that it belongs to. Whoever deletes a run by hand has to delete what
belongs to it.

Each session of the engine also has a lock with a name (`get_lock`), and one more for the owner of the part while it works in a
transaction. The names begin with `batchwright.`. By these the next owner finds the session of one that is gone, and ends it: the
server does not notice that a client is gone as long as it works on a statement or waits for a row. It lets only the same user do
that. So let all programs that work on the same runs have the same user. Without that a part is taken all the same, but what the last
owner has locked can stay locked for up to its lease.

Runs that are open although nobody works on them, and how their last start ended:

```sql
select r.job, r.`key`, s.ending, s.failure, s.host, s.seen_at
from batchwright_run r
left join batchwright_start s on s.start = (
    select b.start from batchwright_start b where b.run = r.run order by b.began_at desc limit 1
)
where r.state = 'open' and not exists (
    select 1 from batchwright_start a
    where a.run = r.run and a.ending is null and a.until > utc_timestamp()
)
order by s.seen_at desc;
```

How far the open runs are:

```sql
select r.job, r.`key`, p.step, sum(p.done) as done, count(*) as parts,
    sum(p.`read`) as `read`, sum(p.written) as written, sum(p.rejected) as rejected, max(p.saved_at) as saved_at
from batchwright_part p
join batchwright_run r using (run)
where r.state = 'open'
group by p.run, r.job, r.`key`, p.step
order by p.run, saved_at;
```

Parts that a living process works on, but for which nothing was saved in the last 10 minutes:

```sql
select r.job, r.`key`, l.step, l.part, s.host, coalesce(p.saved_at, t.created_at) as last_sign
from batchwright_lease l
join batchwright_part p using (run, step, part)
join batchwright_step t using (run, step)
join batchwright_run r using (run)
join batchwright_start s on s.start = l.start
where l.owner <> 0 and l.until > utc_timestamp() and not p.done
    and coalesce(p.saved_at, t.created_at) < utc_timestamp() - interval 10 minute;
```

Runs of the last week that were completed without something, and how much that is:

```sql
select job, `key`, ended_at, rejected, in_doubt, left_out
from batchwright_run
where state = 'completed' and ended_at > utc_timestamp() - interval 7 day and (rejected > 0 or in_doubt > 0 or left_out > 0)
order by ended_at desc;
```

How long a step took in each run, and where the time went:

```sql
select r.`key`, w.began_at, timediff(w.ended_at, w.began_at) as took, w.ending, w.written,
    round(w.written / greatest(timestampdiff(second, w.began_at, w.seen_at), 1)) as per_second,
    w.read_ms, w.work_ms, w.write_ms, w.save_ms, w.wait_ms
from batchwright_work w
join batchwright_run r using (run)
where r.job = 'import-orders' and w.step = 'load'
order by w.began_at desc limit 30;
```

What was set aside, and why:

```sql
select r.round, x.step, x.part, x.position, x.kind, x.reason, x.item
from batchwright_reject x
join batchwright_run r using (run)
where r.job = 'import-orders' and r.`key` = '2026-12-27'
order by r.round, x.created_at;
```

The user that calls `prepare` needs the right to create tables as long as something is missing. This is enough for a user that only
runs jobs, here in the database `shop`:

```sql
create user shop_batch identified by 'another password';
grant select on shop.batchwright_version to shop_batch;
grant select, insert, update, delete on shop.batchwright_run to shop_batch;
grant select, insert, update, delete on shop.batchwright_start to shop_batch;
grant select, insert, update, delete on shop.batchwright_step to shop_batch;
grant select, insert, update, delete on shop.batchwright_part to shop_batch;
grant select, insert, update, delete on shop.batchwright_lease to shop_batch;
grant select, insert, delete on shop.batchwright_reject to shop_batch;
grant select, insert, update, delete on shop.batchwright_work to shop_batch;
grant select, insert, delete on shop.batchwright_mark to shop_batch;
```

Each call needs these, as [above](#what-a-role-needs). Only `delete(..)` has to delete from most of them. MariaDB lets `stop(..)`,
`drop_step(..)` and `again(..)` do without the U for the run, because they only lock it:

| Call | version | run | start | step | part | lease | reject | work | mark |
|---|---|---|---|---|---|---|---|---|---|
| a start | S | S I U | S I U | S I U | S I U | S I U D | S I | S I U | S I D |
| `find(..)`, `runs(..)` | S | S | S | S | S | | S | | |
| `starts(..)` | S | | S | | | | | S | |
| `steps(..)` | S | | | S | S | S | | | |
| `rejects(..)` | S | | | | | | S | | |
| `stop(..)` | S | S U | S U | | | | | | |
| `unblock(..)` | S | S U | | | | S U | | | |
| `drop_step(..)` | S | S U | | S U | S U | S D | I | | |
| `abandon(..)` | S | S U | | | S U | S U | | | |
| `again(..)` | S | S I U | | | | | | | |
| `delete(..)` | S | S D | S D | S D | S D | S D | S D | S D | S D |

Somebody who only looks, such as an alarm that calls `batchwright check`, needs no more than to read them:

```sql
create user shop_watch identified by 'one more password';
grant select on shop.batchwright_version to shop_watch;
grant select on shop.batchwright_run to shop_watch;
grant select on shop.batchwright_start to shop_watch;
grant select on shop.batchwright_step to shop_watch;
grant select on shop.batchwright_part to shop_watch;
grant select on shop.batchwright_lease to shop_watch;
grant select on shop.batchwright_reject to shop_watch;
grant select on shop.batchwright_work to shop_watch;
```

To delete old runs by hand, begin with what belongs to them. The run comes last, so that this can be repeated if it was cut off:

```sql
set @old = utc_timestamp() - interval 90 day;
delete x from batchwright_start x join batchwright_run r using (run) where r.state <> 'open' and r.ended_at < @old;
delete x from batchwright_step x join batchwright_run r using (run) where r.state <> 'open' and r.ended_at < @old;
delete x from batchwright_part x join batchwright_run r using (run) where r.state <> 'open' and r.ended_at < @old;
delete x from batchwright_lease x join batchwright_run r using (run) where r.state <> 'open' and r.ended_at < @old;
delete x from batchwright_reject x join batchwright_run r using (run) where r.state <> 'open' and r.ended_at < @old;
delete x from batchwright_work x join batchwright_run r using (run) where r.state <> 'open' and r.ended_at < @old;
delete x from batchwright_mark x join batchwright_run r using (run) where r.state <> 'open' and r.ended_at < @old;
delete from batchwright_run where state <> 'open' and ended_at < @old;
```
