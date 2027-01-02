### Added

- Every night a job loads real data, the downloads of a day from crates.io with more than 400,000 rows, into PostgreSQL
  and MongoDB. Its processes are killed, frozen and cut off all the time, and one of the runs was begun by the version
  of the crate that is published. Then the tables are compared with the files, row for row. To do the same at home
  there is `tools/nightly.py`.
- `crates/batchwright-bench` measures what a job costs beside a loop that was written by hand, with the same driver, the
  same statements and as many rows in a transaction.
- From 1.0.0 on every change is compared with the last published version, so that nothing that a program uses goes away
  within 1.x.
