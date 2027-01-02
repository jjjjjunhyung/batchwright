# What stays the same

What version 1.0 promises for all versions 1.x, and what it does not. A later 1.x can have more of everything. But
nothing that stands under "Promised" goes away or means something else before 2.0.

If the code does something else than this page or [a rule](rules.md) says, the code is wrong. Then it is repaired, and
that is no broken promise.

## Promised

**Your data.** What a step writes into the database is saved together with its position, and a step that is done is not
done again. All [rules](rules.md) keep their number and their meaning. They can get longer, because a later version can
do more.

**Your program.** The functions and types that the documentation shows stay. So a program that compiles with 1.0
compiles with every later 1.x, and you can take each of them without changing anything. A tool compares them with the
last version at each change. Two things are left out:

- What the documentation does not show, although a program could name it.
- The inside of `Store`, which only somebody needs who connects another database. What an operator calls is promised,
  such as `find`, `runs` and `stop`. If you have a `Store` of your own, look at it again before each update.

More kinds of errors can come, and more answers to doubt. So a `match` on `ErrorKind` or `Doubt` needs an arm for the
others. The compiler asks for it.

**Runs that are open.** A run that one version has begun goes on with every later one, also if it was killed in the
middle of a file. This is so from 0.1.0 on. Your part of it is that the program still fits: the names of its steps, its
parameters, and the types that its steps return. [The
guide](https://docs.rs/batchwright/latest/batchwright/guide/running/#changing-a-job-while-a-run-is-open) says what you
can change while a run is open.

**Several programs with one database.** Programs with different versions 1.x work with the same tables at the same time,
also on the same run. So you can update one after the other:

1. Call `prepare` with the new version, or run the statements that are missing. The programs with the older one go on
   meanwhile.
2. Replace the programs in any order, while jobs are at work.

You can also go back to an older version, and leave the tables as they are. Only a run that uses something the older one
does not have has to be finished with the newer one. If the older one finds something in the tables that it does not
know, it leaves the run alone, with an error of the kind `Tables`. But it cannot see a new setting of a source that it
has as well, and would read on without that.

**The tables.** Within 1.x no column goes away, and none means something else. So the queries in [tables.md](tables.md)
go on working, and so do those that you make of the columns in them. Name the columns that you want instead of asking
for `*`, because more can come. The columns that no query there uses are for the engine, such as `position` and
`sending` of a part. More forms of what is in these can come.

**What a program outside can go by:**

- The kinds of errors, and what `exit_code` makes of them: 75, 78 or 1. A new kind gets one of these as well.
- The four lines of the log that say how a start has ended, with their words, their levels and their fields. And in all
  lines the target `batchwright` and the fields `job`, `key`, `step` and `part` (R32). So an alarm can look for `the
  start has failed`.
- The commands of `operate` and of the program `batchwright`, what they end with, and the fields that they print with
  `--json` (R40).

## Not promised

**Words.** The texts of errors, all other lines of the log, and what the commands and a report print for people. They
can get better with every version. So decide by the kind of an error and by the fields of a line, and not by their text.

**Defaults.** For example, a chunk has 1,000 items, a lease takes 30 seconds, and after an error that passes the same is
tried again for two minutes. If your job needs such a number, set it.

**Speed, and the number of connections.** Both can be others with every version. `max_transactions` stays the setting
for the connections.

**The version of Rust.** A newer one can be needed from 1.1, 1.2 and so on, and never from a version in between, such as
1.0.1. With `postgres`, `mysql` and `mongodb` you also need what the driver needs, and the driver decides about that by
itself.

**Old versions of databases.** Once its makers do not repair a version any more, 1.1, 1.2 and so on can leave it out.
The changelog says so then.

**The driver.** Your functions get a transaction of the driver, so its version is a part of your program. `postgres` and
`mysql` mean sqlx 0.9, and `mongodb` means version 3 of the official driver, in all versions 1.x. When there is a new
one that does not go together with the old one, it gets a feature and a module of its own beside it. From then on the
old one stays for a year at least, and only 2.0 can take it away.

**What `testing` tries.** A later version can find more moments for a crash. Then a test of yours can fail that has
passed before, and your job has a mistake that nobody has seen until then.

## The numbers of the versions

| | What comes with it |
|---|---|
| 1.0.1 | repairs, and nothing new |
| 1.1 | something new, and nothing that keeps a program from compiling |
| 1.1.0-rc.1 | a candidate for 1.1, for those who want to try it. Cargo only takes it if a program names it |
| 2.0 | everything else |

## Repairs

Repairs come with the newest version 1.x. Once 1.1 is out there is no other 1.0.x, because 1.1 can take its place
without any change. Once 2.0 is out, the last 1.x still gets repairs for six months: of what loses data or repeats it,
and of weaknesses in security.

[The changelog](../CHANGELOG.md) says what changes for a program with each version.
