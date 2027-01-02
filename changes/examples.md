### Added

- A folder `examples` with programs that use batchwright together with other crates, to copy from. Each of them is killed in the
  middle by its test, started again and counted:
  - a partition of Kafka as a source, where messages that have expired, a topic that was made anew, the gaps of transactions and a
    broker that is behind the others are noticed instead of losing something without a word,
  - the messages of a queue, which go through a table, and why a source cannot read from a queue,
  - sources for a large XML file and for an Avro object container file, which go on in the middle,
  - a table that goes into one packed file: its pieces are written at the same time, put together in a last step, and sent away once,
  - what `Job::watch` tells Prometheus and OpenTelemetry, with names for the numbers, and what an alarm should look at,
  - a nightly job with files, a database and a service, as a CronJob of Kubernetes: its exit codes, its signals, a role with few rights
    in the database, and the nights that were missed.

### Changed

- The documentation of `Reader::saved` says that it does not make a source of a queue. A message could get lost there, and the run was
  completed.
- Each part of a step has one span `part`. Until now there was a second one inside of it, and each line of the log had both.
- The span `job` is closed when `Job::run` comes back. Until now the heartbeat could hold it for a moment longer, and a program that ended
  right after the job had no span of the start in its traces.
