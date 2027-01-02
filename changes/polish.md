### Added

- `Error::masked()` is the text of an error after `Job::mask` has changed it. The error itself stays as it is, so a
  `main` that prints it with `{error:?}` shows everything. `ErrorKind` has a few words for each kind (`{kind}`).
- `StepReport::already_done` says that a step was done before this start came to it.
- `store.steps(run)` and the command `show` say how far a file is that a step writes, and what it is called until then.
- The log says once for each step that its functions wait for connections, and which setting lets more of them have one.
  0.1.0 only said so on the level `DEBUG`.
- The positions in files can be the keys of a map (`Eq`, `Hash`), the name of the key in `pages` can be a `String`, and a
  test of a function for `watch` can begin with `Progress::default()`.

### Changed

- Everything that the log says has the target `batchwright`, each event and each span. It was the path of a module, such
  as `batchwright::job`. A filter like `batchwright=info` goes on working.
- The error about an item that went out and got no answer says that it may have been sent, and what becomes of it. It
  sounded as if the item had not gone out.

### Fixed

- MongoDB: a run, a step and an item that was set aside have the time of the server, like everything else. It was the
  clock of the program, so a short run could end before it had begun.
