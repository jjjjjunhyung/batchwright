### Added

- `testing::at_every_crash`, behind the feature `testing`, tests whether a job of yours goes on after a crash at any moment. It runs a test again and
  again, and each time the process of the job dies somewhere else: right before something is saved, right after it, or in the middle of a function that
  sends. Or a transaction is undone as after a deadlock, or the start is asked to stop. Then the program is started again, and the test looks at what is
  there. So it finds what the engine cannot see: work outside of steps, a `run` that ignores `again`, a mail that is sent inside of a transaction, a
  file that is written outside, a number that is counted in memory, a clock in the parameters. It says in words what has happened and when, and
  `at_crash` runs that one alone. A program is tested as it is, and nobody has to hand anything to its jobs. In memory all of it takes some hundredths
  of a second. With PostgreSQL and MongoDB a crash takes about as long as two starts of the job, because nobody waits for the lease of the dead process.
- `testing::chunks` runs one step or a few, and ends after so many chunks. So a test can look at one chunk, in memory or in the database.
- `testing::Fake` stands for a table, or for a mailbox or a file, in tests that run in memory.
