### Added

- Every night a job loads real data, the downloads of a day from crates.io with more than 400,000 rows, into PostgreSQL, MySQL, MariaDB
  and MongoDB. Its processes are killed, frozen and cut off all the time, and one of the runs was begun by the version of the crate that
  is published, where that has the database. Then the tables are compared with the files, row for row. At home this does the same:
  `python3 tools/nightly.py <address>`.
- `crates/batchwright-bench` measures what a job costs beside a loop that was written by hand, with the same driver, the same statements
  and as many rows in a transaction. Each week it looks whether something has become slower.
- From 1.0.0 on every change is compared with the last published version: no function may be gone, and none may need or return another
  type. So nothing that a program uses goes away within 1.x.
- A version with a hyphen, such as 1.1.0-rc.1, is a candidate for those who want to try it. Cargo only takes it if a program names it, and
  GitHub shows it as a prerelease.
