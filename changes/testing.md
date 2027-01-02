### Added

- `testing::at_every_crash`, behind the feature `testing`, tests whether a job of yours goes on after a crash at any
  moment. It runs a test again and again, and each time the process of the job dies somewhere else, a transaction is
  undone, or the start is asked to stop. Then the program is started again, and the test looks at what is there. It
  finds what the engine cannot see, such as work outside of steps, a `run` that ignores `again`, or a mail that is sent
  in the middle of a transaction, and says in words when that was.
- `testing::chunks` runs one step or a few, and ends after so many chunks. `testing::Fake` stands for a table, a mailbox
  or a file in tests that run in memory.
