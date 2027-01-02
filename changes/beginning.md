This is the first version that promises to stay as it is.
[docs/stability.md](https://github.com/jjjjjunhyung/batchwright/blob/main/docs/stability.md) says what that means.

### What is new, in ten lines

- MySQL and MariaDB keep the runs as well, beside PostgreSQL and MongoDB.
- `rows` and `documents` read a table or a collection, and write the order that a query of your own can forget.
- More files: columns of a fixed width, JSON Lines, JSON arrays, text, compressed ones, and a large one in pieces.
- `.write_to(..)` writes a file in which every item is there once, also after a crash.
- `.send_one(..)` sends with a call for each item, and `.map_chunk(..)` works on a whole chunk with one call.
- Tries have real pauses between them, and only what has failed is tried again.
- `.ahead(..)` reads on while a chunk is saved, and `.compute(..)` works on several cores.
- `show` says what has failed in the night, why, and what to do. It is a command of your program, or of `batchwright`.
- `.stop_on_signals()` ends a job in time, an exit code says what to do next, and a panic is an error like any other.
- `testing::at_every_crash` lets a job of yours die at every moment of a test.

### Coming from 0.1.0

Runs that 0.1.0 has begun go on, and processes with 0.1.0 can work beside new ones. Before the first start with this
version:

- Look at the queries that you give to `pages`. Without an `order by` they could lose rows, and the run was completed
  all the same. Most of these mistakes are an error now, but not all of them can be seen. `postgres::rows`,
  `mysql::rows` and `mongodb::documents` cannot make them.
- Call `prepare` once with the new version, also while jobs are at work. If only migrations may change your database,
  run the statements in `postgres::ADDITIONS`. Until then a start ends with an error of the kind `Tables`, before it
  does anything.
- A role of PostgreSQL that does not own the tables needs rights for the new one: `grant select, insert, update on
  batchwright_work to shop_batch`. Without them the job works, and a warning says that the history cannot be written. In
  MongoDB the role `readWrite` is enough, as before.
- If something reads your log, look at its fields: `name` of the span `job` is called `job`, and a time is a number of
  milliseconds, such as `elapsed_ms` in place of `elapsed`. `docs/rules.md` lists all lines under R32.

These have another name or another form:

- `Job::time_limit` and `Step::time_limit` are `stall_limit`, and `ErrorKind::TimeLimit` is `ErrorKind::Stalled`. It was
  never a limit for how long a step may take, but for how long a part may go on without saving anything.
- A database that cannot be reached, or does not answer, is `ErrorKind::Unavailable`. It was `ErrorKind::Database`,
  which is only left for what the database refuses or has lost. The compiler does not find this one.
- `Mongo::connect` returns an `Error` of this crate, as `Pg::connect` does.
- A `match` on `Doubt` needs an arm for others that may come.
- The position of a `Source` of your own has to be `Sync` as well.
- The number of a part is a `usize` everywhere, as it is in `Part::number`: in `RejectInfo` and in `StepInfo::given_up`.
  `RunInfo::round` is a `u32`.
- A function of your own that names the type `Reading<Tx, S, P>` needs `S: Source`.
- `RunQuery::parts` is gone, and `Store` has more functions. This is only for those who have a `Store` of their own.
  What is needed for that is not a part of the promise, and not in the documentation any more.

The same job behaves differently here:

- The pauses between two tries of a function are 0.2, 0.8, 3.2, 12.8 and then 30 seconds. They began with 10
  milliseconds. So `.tries(5)` takes 17 seconds and not 0.15, and a service can be away for ten. Set others with
  `pauses`.
- `.tries(..)` is not cut short by the `patience` any more. So many that they do not fit into the `stall_limit` are
  refused, which begins with `.tries(101)`.
- After a panic the next start goes on at once, and the run knows its text. 0.1.0 took it for a process that was killed,
  and after five of them the part was given up. The program still ends with the panic.
- With `Doubt::Record` an item without an answer is recorded at once, with the error as its reason. Then the step ends,
  as before, and the next start goes on behind it.
- Once an error ends the step, no other item is begun, and the functions that are under way come to their end. 0.1.0 cut
  them off in the middle.
- Two records with the same position, and two rows with the same key, end every start with an error of the kind
  `Misuse`.
- A file is read with the same settings until the run is completed, such as the delimiter. Another one is refused now. A
  run that 0.1.0 has begun does not know its settings, and goes on.
- A start that is refused, for example because of other parameters, ends as `refused` in `batchwright_start`, and not as
  `failed`.
- An address of a database that cannot be read is `ErrorKind::Misuse`, because trying again does not help.
