# Tables

Version 2 in PostgreSQL. The names of the tables are the same in every database. In MongoDB they are collections, and
the few things that are different there are [below](#in-mongodb). They still have version 1.

`prepare` creates the tables, and brings those of an older version up to date (R6). For a database that is changed by
migrations only, the statements are in the constants `SCHEMA` and `UPGRADES` of the module `postgres`.

`batchwright_version`: one row.

| Column | Type | Meaning |
|---|---|---|
| version | int | version of these tables (R6) |

`batchwright_run`: one row per run and round. Unique: job, key, round.

| Column | Type | Meaning |
|---|---|---|
| run | bigint, key | number of the run |
| job, key | text | what the run is called (R1) |
| round | int | 1, and one more with each `again` (R5). The highest round is the one that counts |
| state | text | `open`, `completed` or `abandoned` (R5) |
| params | json, empty | parameters of the first start (R3). Empty from `again` until the next start |
| value | json, empty | what the job function returned (R2) |
| created_at, ended_at | time | |

`batchwright_start`: one row per start of a run that was open at that moment.

| Column | Type | Meaning |
|---|---|---|
| start | bigint, key | random number of the start |
| run | bigint | |
| host | text | where it ran, with the number of the process |
| began_at, seen_at, ended_at | time | `seen_at` moves three times per lease while the process lives |
| ending | text, empty | `completed`, `stopped` or `failed`. Empty and not seen for a while: it vanished (R5) |
| failure | text, empty | the error and what caused it, at most 4,000 characters, also of a start that was stopped if something else went wrong in it (R29). It can contain data of an item |

`batchwright_step`: one row per step. Key: run, step.

| Column | Type | Meaning |
|---|---|---|
| run | bigint | |
| step | text | name of the step. A step inside of a part is called `files[3] > load` |
| parts | int | number of parts (R10) |
| start | bigint | the start that began it |
| created_at | time | |

`batchwright_part`: one row per part. Key: run, step, part.

| Column | Type | Meaning |
|---|---|---|
| run, step, part | | parts count from 0 |
| input | json | what the split gave this part (R10) |
| owner | bigint | random number of the last owner, 0 if there was none (R11) |
| seq | bigint | number of times something was saved. A save has to be the next one (R12) |
| source | json, empty | what the part reads from (R28) |
| position | json, empty | where reading goes on (R16) |
| sending | json, empty | items on their way out: `{"maybe": [positions]}` (R22) |
| read, written, rejected, in_doubt | bigint | counts over all starts. An item in doubt that was sent again counts as written |
| output | json, empty | result of a step that is not split (R7) |
| done | bool | |
| saved_at | time, empty | when something was saved last |

`batchwright_lease`: one row per part that is not done. It goes away when the part is done. It is a row of
its own so that renewing a lease never waits for the transaction of a chunk, and never disturbs one. If a function
has chosen the isolation level `repeatable read` or `serializable`, or if the process dies in MongoDB at the wrong
moment, the row can stay for a while. The lease of a part that is done means nothing.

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
| kind | text | `read`, `work`, `write` or `doubt` (R21, R22) |
| reason | text | the error, at most 4,000 characters. It can contain data of the item |
| created_at | time | |
| id | bigint, key | |

## In MongoDB

A value of the type `json` is stored as text, so that it comes back the way it was written. In a sharded cluster the
collections have to be on the same shard, as they are unless somebody shards or moves them. These are the names of the
keys, and the fields that are only there:

| Collection | `_id` | More fields |
|---|---|---|
| `batchwright_version` | `tables` | |
| `batchwright_run` | number of the run. There is no field `run` | `steps`: how often steps were split. Whoever completes the run sees by it that no new one has come |
| `batchwright_start` | number of the start. There is no field `start` | |
| `batchwright_step` | `run/step` | `ready`: whether the parts are made. Until then the split is in `inputs` |
| `batchwright_part` | `run/step/part` | `settled`: how often somebody looked up what became of a commit (R18) |
| `batchwright_lease` | `run/step/part` | `session`: what the owner's last transaction ran in, so that others can end it. `by`: the owner number that began it. `turn`: another number whenever somebody takes the part, or another process looks up what became of its commit (R18). Both end what runs in `session`. So does whoever gives the run up, once none of its parts has an owner any more. If the number stays the same until the owner gives the part back, nobody has done that. Then the lease forgets the session, and the driver of its process can use it for something else. `marks`: one number for each process that is about to take the part. A failover that takes a step away takes them away as well, and then the part is not taken (R12) |
| `batchwright_reject` | made by the driver | |

## What to ask

These are for PostgreSQL. Runs that are open although nobody works on them, and how their last start ended.
Without an `ending` its process vanished, and without a `host` nobody has started the run since `again`. A
start that was refused, for example because of other parameters, is here as well, although nothing is wrong
with the run. A process counts as gone if it was not seen for a minute. For jobs with a longer `lease` than
that, write the lease there:

```sql
select r.job, r.key, s.ending, s.failure, s.host, s.seen_at
from batchwright_run r
left join lateral (
    select * from batchwright_start s where s.run = r.run order by s.began_at desc limit 1
) s on true
where r.state = 'open' and not exists (
    select from batchwright_start a
    where a.run = r.run and a.ending is null and a.seen_at > now() - interval '1 minute'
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

What was set aside, and why:

```sql
select r.round, x.step, x.part, x.position, x.kind, x.reason
from batchwright_reject x
join batchwright_run r using (run)
where r.job = 'import-orders' and r.key = '2026-12-27'
order by r.round, x.created_at;
```

The first of them in MongoDB:

```js
db.batchwright_run.aggregate([
    { $match: { state: "open" } },
    { $lookup: {
        from: "batchwright_start", localField: "_id", foreignField: "run", as: "last",
        pipeline: [{ $sort: { began_at: -1 } }, { $limit: 1 }],
    } },
    { $lookup: {
        from: "batchwright_start", localField: "_id", foreignField: "run", as: "alive",
        pipeline: [{ $match: {
            ending: null, $expr: { $gt: ["$seen_at", { $subtract: ["$$NOW", 60000] }] },
        } }],
    } },
    { $match: { alive: [] } },
    { $project: { job: 1, key: 1, "last.ending": 1, "last.failure": 1, "last.host": 1, "last.seen_at": 1 } },
])
```

## What to do

Do not change the tables by hand while a run is open. There are three calls for it, on every `Store`:

| Call | When |
|---|---|
| `unblock(job, key)` | parts were given up, because the processes that worked on them vanished (R13), and the reason is gone |
| `abandon(job, key)` | the run is not wanted any more, or its steps, its parameters or its input have changed (R5). If the call fails, make it again: only then can no process go on with the run |
| `again(job, key)` | a run that is completed or was given up shall be done once more (R5). The next start does everything again, and what the earlier round wrote is still there. Make the first step of the job delete it, if that matters. If the call fails, look at the run before you repeat it: the new round can be there all the same, and once it is completed this would begin one more |

[operate_postgres.rs](../crates/batchwright/examples/operate_postgres.rs) is a small program for them.

## Delete old runs

A run that is deleted is forgotten: a start with the same key does its work again. In PostgreSQL the other
tables follow the run:

```sql
delete from batchwright_run where state <> 'open' and ended_at < now() - interval '90 days';
```

In MongoDB the run comes last, so that a deletion that was cut off can be repeated:

```js
const before = new Date(Date.now() - 90 * 24 * 60 * 60 * 1000);
const old = db.batchwright_run.find({ state: { $ne: "open" }, ended_at: { $lt: before } })
    .map(run => run._id).toArray();
for (const name of ["start", "step", "part", "lease", "reject"]) {
    db["batchwright_" + name].deleteMany({ run: { $in: old } });
}
db.batchwright_run.deleteMany({ _id: { $in: old } });
```
