# How to help

If something does not work, is missing or is hard to understand, [open an
issue](https://github.com/jjjjjunhyung/batchwright/issues/new/choose). If rows are missing or there twice, nothing else
is as important, and there is a form of its own for that. A weakness in security is no issue for everybody to read.
[SECURITY.md](SECURITY.md) says where it goes.

If you want to change something larger, open an issue before you write it. Then nobody works for nothing.

## How this repository is built

The engine is written from rules. So a change to what it does goes through four places, in this order:

1. **The rule.** [docs/rules.md](docs/rules.md) says what the engine does, in words that somebody can check. Change the
   sentence first. The numbers of the rules stay. If code and rule disagree, the code is wrong.
2. **The test.** It is written from the rule, and not from the code. Its name begins with the number:
   `r21_no_more_than_a_share_of_the_records_is_set_aside`.
3. **The code.**
4. **The deliberate break.** An entry in [tools/sabotage](tools/sabotage) changes the code so that it breaks the rule,
   and names the test that has to fail then. A test that nobody has seen fail can be one that always passes.

| Folder | |
|---|---|
| `crates/batchwright` | the crate. Its folder `tests` needs real databases |
| `crates/batchwright-testkit` | most of the tests, and what they need: a database that only exists in memory, and can die, freeze or lose its last commits at every call. And the checks that every database has to pass |
| `crates/batchwright-guide` | runs the examples of the documentation on real databases, as they are printed |
| `crates/batchwright-chaos` | kills, freezes and cuts off real processes on real databases, and counts what is left |
| `crates/batchwright-orders` | lets a few processes work on MongoDB in orders that come from a seed |
| `crates/batchwright-upgrade` | lets processes with this version and with 0.1.0 share their runs, and kills them. A workspace of its own |
| `crates/batchwright-nightly` | the job of the workflow that loads real data every night while its processes are killed |
| `crates/batchwright-bench` | compares jobs with loops that were written by hand |
| `examples` | programs that use the crate together with others. A workspace of its own as well |

## Run the tests

Without a database this is all. Tests that need one are skipped, and say so:

```sh
cargo test --workspace --all-features
```

These are more than 2,000 tests. On a laptop with 14 cores (Apple M4 Pro) that had other things to do as well, they took
seven minutes, and the build before that three or four. To work on one thing name it: `cargo test -p batchwright-testkit
--test sending r22`.

The databases are in containers:

```sh
tools/databases.sh          # PostgreSQL 17 and MongoDB 6.0. For others: tools/databases.sh 19 9.0
tools/databases.sh mysql    # MySQL 8.4 and MariaDB 11.8

export BATCHWRIGHT_PG='postgres://postgres:batch@127.0.0.1:5432/postgres'
export BATCHWRIGHT_MONGODB='mongodb://127.0.0.1:27017/?directConnection=true&replicaSet=rs'
export BATCHWRIGHT_MYSQL='mysql://root@127.0.0.1:3306/mysql'
export BATCHWRIGHT_MARIADB='mysql://root@127.0.0.1:3307/mysql'
cargo test --workspace --all-features
```

The tests make databases of their own there. Some of them measure time, so on a computer that is busy they can fail for
no good reason. Then let fewer of them run at the same time: `-- --test-threads 4`. To take the containers away again:

```sh
docker rm -f batchwright-test-pg batchwright-test-mongodb batchwright-test-mysql batchwright-test-mariadb
```

The list of breaks is tried with the numbers of the rules that you have touched:

```sh
python3 tools/sabotage.py R17 R34
```

It does so in copies of the repository, and builds the crate anew for each entry. So a rule with a few entries takes
some minutes, and all rules together take hours. Each copy needs some gigabytes of disk space.

How to use the programs in `batchwright-chaos`, `batchwright-upgrade` and `batchwright-bench` stands at the top of their
`src/main.rs`. Run the first one for a while after a change to the engine or to a store.

## What a change has to bring

- **The next start as well.** Two mistakes have cost the most here: a repair that only holds for the first start, and
  one that stops the good parts of a step together with the bad one. So every test of an error looks at the start after
  it, and where it makes sense at two processes and at a step with parts.
- **All databases.** What one store learns, all of them learn: PostgreSQL, MySQL and MariaDB, MongoDB, `memory` and the
  simulation in the test kit. A check in `crates/batchwright-testkit/src/conformance.rs` holds for all of them.
- **What is stored keeps its form.** Programs with other versions read it, see [docs/stability.md](docs/stability.md). A
  table or a column can come, and none goes away.
- **No function goes away**, and none needs something else than before.
- **A line in `changes/`** if a user notices it. Take a file with a name of your own there, such as `changes/csv.md`,
  with a list below `### Added`, `### Changed` or `### Fixed`. `python3 tools/changelog.py` shows what becomes of it.
  Nobody writes into CHANGELOG.md before a release.
- **The documentation of the function**, with an example that is compiled, and runs if it needs no database. Examples
  for a database get a test in `crates/batchwright-guide`, which runs them as they are printed. The same goes for the
  guide.
- **Words like those that are there.** Simple English and short sentences, for readers whose first language is another
  one. A comment says why, and not what the code says already.

`unsafe` is forbidden. What does not belong to a database has to build with Rust 1.85.

These have to pass. CI runs them too, and the tests with the oldest and the newest versions of the databases. The tools
need Python 3.11:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo clippy -p batchwright --all-targets --no-default-features -- -D warnings
RUSTDOCFLAGS='-D warnings' cargo doc --workspace --all-features --no-deps
python3 tools/sabotage.py --fits        # the texts that the list wants to change are still there
python3 tools/release_notes.py          # the changelog and changes/ can be used for a release
python3 -m unittest discover tools      # the tools, and the links, numbers and versions in the documents
```

What you send in is licensed like the rest, under the MIT license and the Apache License 2.0.
