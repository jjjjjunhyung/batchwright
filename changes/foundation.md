### Added

- `ErrorKind::Unavailable`: the database could not be reached, did not answer in time, or said all the time that the same
  can work later. `ErrorKind::Database` was the kind for that, and is only left for what the database refuses or has
  lost.
- `Error::exit_code()` says what a program can end with: 75 if the next start can just go on later, 78 if somebody has to
  look at it first, and 1 for the others.
- `Source::settings`: a source says how it reads its input, such as the delimiter of a file. A start with other settings
  than the first one is refused, because the rows would be a mix of both.

### Changed

- The position of a `Source` has to be `Sync` as well.
- `time_limit` of `Job` and `Step` is called `stall_limit`, and `ErrorKind::TimeLimit` is `ErrorKind::Stalled`. It is not
  about how long a step may take, but about how long a part may go on without saving anything.
- `Mongo::connect` returns an `Error` of this crate, as `Pg::connect` does.
- `Doubt` is `#[non_exhaustive]`, and nobody but the crate can implement `Process`, so that both can grow.
- The documentation of the module `store` shows what an operator calls, and only that is promised for all versions 1.x. The
  rest is for the modules that connect a database, and can be another one in each version. For those who have a `Store` of
  their own: a query says what it wants with functions such as `of_job` instead of `parts`, `Reject` has one more field,
  and there is one more `Ending`.
