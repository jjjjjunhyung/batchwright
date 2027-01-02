# Coming from Spring Batch

What you know from Spring Batch 6.1, and what does the same here. Rules such as R12 are in [rules.md](rules.md). One
whole job in both, and how to move over, is in [a chapter of the
guide](https://docs.rs/batchwright/latest/batchwright/guide/spring_batch/).

## Words

| Spring Batch | Here |
|---|---|
| job instance | run: the name of a job and a key |
| job execution | start |
| step execution | what one start has done for one step, in `batchwright_work` (R38). How far the step is over all starts is in `batchwright_part` |
| partition | part |
| skipped item | item that was set aside |
| identifying parameters | the key, given on its own: `Job::new("import-orders", day)` |
| other parameters | `params`. A start with other values than the first one is refused (R3). What may change between two starts is an ordinary argument of your function |
| `ExecutionContext` | the position of a part, the value that a step returned, the input of a part. Nobody has to fill it in |
| job repository, `BATCH_*` tables | a `Store` with tables of its own. The two do not read each other's history |
| prefix of the tables | `.schema("batch")` of `Pg`, and another database in MySQL, MariaDB and MongoDB |
| `ResourcelessJobRepository` | `batchwright::memory::Memory` |

## Jobs and flows

| Spring Batch | Here |
|---|---|
| `JobBuilder`, `@Bean Job` | an ordinary `async fn` |
| `next`, `on("..").to(..)`, `JobExecutionDecider` | the next line, `if` and `match`. Decide by values that steps have returned, because they stay the same when the run is carried on |
| `on("FAILED").to(..)` | the step returns an error, and `cx.go_on_without(error)` lets the job go on. From then on every start takes that way, and the run can be completed (R4) |
| `on("COMPLETED WITH SKIPS")` | the step returns its `Counts`: `if loaded.rejected > 0` |
| split flow | `tokio::join!`, where every flow comes to its end. `tokio::try_join!` cuts the others off at the first error |
| `JobStep`, `FlowStep` | another `async fn` that gets the `Cx`, or `Job::run` inside of a step with `.run(..)` |
| `@StepScope`, `@JobParameter`, `#{jobParameters[..]}` | arguments of the function |
| `JobParametersValidator` | code in front of `Job::run` |
| `ExecutionContextPromotionListener` | a step returns a value, and the next one uses it |
| `JobExecutionListener`, `StepExecutionListener` | code before and after `Job::run`, or before and after the step |
| `ChunkListener`, `ItemReadListener` and the others | the functions that you give to the step. For whoever only wants to watch there are `Job::watch`, which is called after each save (R38), and the events of `tracing` (R32) |
| Micrometer metrics | `Job::watch`, with an example for [Prometheus](https://github.com/jjjjjunhyung/batchwright/tree/main/examples/prometheus) and one for [OpenTelemetry](https://github.com/jjjjjunhyung/batchwright/tree/main/examples/opentelemetry). `Report::steps` has the counts of each step and where its time went |
| `RunIdIncrementer`, `startNextInstance` | another key is another run, and `again` begins one anew under the same key |
| `allowStartIfComplete` | `cx.each_start(name, ..)` does something in every start, such as getting a token (R36). Other processes do it too while the first one works, so it must not delete what they have written. What a load has to clean up before it is a step of its own, `.tx(..)`, which is done once for the run. A step that is done is not done again |
| `startLimit` | `Job::max_starts(5)`, for the whole run and not for a step. It counts starts that have failed one after the other without saving anything (R37) |
| `JobOperator.start`, `CommandLineJobOperator` | `Job::run(..)` in your own `main` |
| exit codes, `ExitCodeMapper` | `error.exit_code()`: 75 if the next start can just go on later, 78 if somebody has to look at it first, and 1 for the others (R31) |
| a `TaskExecutor` for the operator, so that a request does not wait | `Job::spawn(..)` |
| scheduler | not there, as in Spring Batch: cron, a CronJob of Kubernetes, or your own code |

## Steps

| Spring Batch | Here |
|---|---|
| `Tasklet` that works in the database | `.tx(..)`, exactly once (R9) |
| `Tasklet` that does something else, `SystemCommandTasklet` | `.run(..)`, at least once (R9) |
| `chunk(1000)` | `.read(..).chunks(1000).write(..)` |
| `CompletionPolicy` with a time | `.chunks(1000).or_after(..)`: a chunk also ends after this time (R17) |
| `transactionAttribute` | in PostgreSQL the function chooses the isolation level itself, with its first statement, and in MySQL and MariaDB the options of the pool do. For the time there is `.stall_limit(..)` (R15) |
| `ItemCountAware`, `ResourceAware` | `.with_position()`. Every function gets the item with the place where it was read |

### Reading

| Spring Batch | Here |
|---|---|
| `ItemReader`, `ItemStream` | `Source`. Every item comes with the position after it, and `open` gets the last one that was saved. There is no `update` to forget. `Reader::saved` tells a source up to where everything is saved |
| `JdbcPagingItemReader` | `postgres::rows(&store, "select ..").key("id")`, and the same in `mysql`. The engine writes the order, and two rows with the same key are an error (R35) |
| `JdbcCursorItemReader`, `JpaCursorItemReader` | not there. Such a reader begins its query anew after a crash, and passes over as many rows as it has read before, whatever these are by then. `rows` goes on after the last key |
| `JpaPagingItemReader`, `RepositoryItemReader`, `PageableItemReader` | `pages("id", fetch, key)` with a function of yours that gets one page after a key |
| `MongoPagingItemReader`, `MongoCursorItemReader` | `mongodb::documents(collection, filter)` |
| a column as a process indicator, `saveState(false)` | `pages` with a query such as `where not done`. Mark the rows as done in the transaction that writes them (R27) |
| `FlatFileItemReader` | `csv` for delimiters, `fixed_width`, `json_lines`, and `lines` for everything else. Bytes become the fields of a struct through `serde` |
| `linesToSkip`, `comments`, `encoding`, `quoteCharacter` | `.skip_lines(3)`, `.comment(b'#')`, `.decode(..)`, `.quote(b'\'')` |
| `strict(false)` | not there. A file that is missing is an error |
| `NoWorkFoundStepExecutionListener` of the reference | `.at_least(1)`: an empty file is an error, nothing is saved, and the next start can read the right one (R28) |
| `JsonItemReader` | `json_array` |
| `MultiResourceItemReader` | `files(paths, \|path\| csv::<Order>(path))`. To read them at the same time, make a part of each |
| `ResourcesItemReader`, `ListItemReader` | `list("files", paths)` |
| `StaxEventItemReader`, `AvroItemReader` | not there, but [an example](https://github.com/jjjjjunhyung/batchwright/tree/main/examples) of a source for each, which goes on in the middle of a large file |
| `KafkaItemReader` | not there, but [an example](https://github.com/jjjjjunhyung/batchwright/tree/main/examples/kafka) of a source for a partition. The offset is its position, and is saved together with the rows |
| `AmqpItemReader`, `JmsItemReader` | not there. A queue has no place to go on from. Put the messages into a table first, and read that. There is [an example](https://github.com/jjjjjunhyung/batchwright/tree/main/examples/queue) |
| compressed files | `.unpack(..)` with a crate such as `flate2` or `zstd` |

### Working on items

| Spring Batch | Here |
|---|---|
| `ItemProcessor`, returning `null` | `.map(..)`, `.filter_map(..)` returning `None` |
| `CompositeItemProcessor`, `ClassifierCompositeItemProcessor` | several `.map(..)` one behind the other, and a `match` inside of one |
| `ValidatingItemProcessor` | `.map(..)` that returns an error for an item that is not valid |
| one query for all items of a chunk | `.map_chunk(..)`, which has a result for each item |
| `AsyncItemProcessor`, `taskExecutor` of a step | `.at_once(20)` for functions that wait. For one that computes `.compute(8, ..)`, on 8 threads. The order stays (R17, R26) |

### Writing

| Spring Batch | Here |
|---|---|
| `JdbcBatchItemWriter`, `MongoItemWriter` and the others for databases | the function given to `.write(..)`, with your own SQL or calls of the driver, and the transaction of the chunk |
| `CompositeItemWriter`, `ClassifierCompositeItemWriter` | several statements in this function, and a `match` |
| `FlatFileItemWriter` | `.write_to(OutFile::new(path))`. `.map(..)` makes the line, for example with `csv_line`. Every item is in the file once, also after a crash, and it gets its name when it is whole (R34) |
| `headerCallback`, `footerCallback` | `.header(..)`, `.footer(\|counts\| ..)` |
| `JsonFileItemWriter`, `StaxEventItemWriter` | the same with `json_line` or a text of your own, and with `.header(..)`, `.between(..)` and `.footer(..)` for what is around the items |
| `append(true)` | not there. A file that has the name already is replaced at the end |
| `MultiResourceItemWriter` | not there. Each part of a step writes a file of its own |
| `KafkaItemWriter`, `SimpleMailMessageItemWriter`, a call to a service | `.send_one(doubt, ..)` with a call for each item, `.send_each(doubt, ..)` and `.send(doubt, ..)` with one for many. `Doubt` says what happens to items that may have gone out already (R22): `Resend` is at least once, and `Record` is at most once |

## Skip and retry

| Spring Batch | Here |
|---|---|
| `skip`, `skipLimit` | `.max_rejects(10)`, for each part or for all parts of a step together. It is 0 unless set, and counts over all starts (R21) |
| `SkipPolicy` of your own | `.max_reject_share(0.01, 1000)` for one in a hundred. Everything else is in the error that the function returns |
| `skip(Some.class)` | the function says it with the error: `bad(error)` for the item, `fatal(error)` to end the step |
| `SkipListener` | each item that was set aside is a row in `batchwright_reject` with its position and the reason. `.keep_rejected(as_json)` keeps the item itself as well |
| `retry(Some.class)` | errors that pass are tried again without asking: those of the database, and lost connections to anything. Any other one that is worth another try comes back as `passing(error)` (R19) |
| `retryLimit(3)`, `maxRetries(3)` | `.tries(4)`, because the first try counts here. After that the item is a bad one. Without `tries` a function is tried again for as long as the `patience` of the step |
| delay, multiplier and jitter of a `RetryPolicy` | `.pauses(first..=longest)`. Each pause is four times as long as the one before, and a random part comes on top |
| `processorNonTransactional` | not needed. What a function has made of an item is kept until its chunk is saved, also while the engine looks for a bad one |

Two things are different in a way that matters for your functions:

- After an error that passes, the writer is called again in a **new transaction**. So a deadlock can just be tried
  again, and nothing that the writer has done before is there twice. Spring Batch 6 tries again inside of the same one.
- If the database refuses a chunk, Spring Batch writes its items once more, **one by one**. Here the engine writes the
  first half and then the rest, and does the same with a half that is refused. So a function has to work with any number
  of items.

## More than one thread or process

| Spring Batch | Here |
|---|---|
| partitioned step, `Partitioner` | `.parts(split).each(4, ..)`. The split returns one input for each part and is stored once (R10) |
| `gridSize` | how many inputs the split returns |
| the `TaskExecutor` of a partitioned step | the number in `.each(4, ..)`: so many parts at the same time in each process |
| one large file in several partitions | `.pieces(8)` of `csv`, `fixed_width`, `json_lines` and `lines` |
| local chunking, `ChunkTaskExecutorItemWriter` | `.parts(..)`. Each part reads for itself |
| remote partitioning, remote step, a broker | start the same job in more processes. They share the parts through the database |
| remote chunking | not there. Each process reads what it works on |
| `JobExecutionAlreadyRunningException` while another process works | with `Job::alone` the second start is refused. Otherwise it joins, and the two share the parts. If there is only one, it waits until the other is done, and returns the same result (R2) |

All of a start is one task: `at_once(8)` and `each(8, ..)` let eight things wait at the same time, but they compute one
after the other, on one core. `.compute(8, ..)` uses more of them, and so do more processes.

## Operating

| Spring Batch | Here |
|---|---|
| `JobRepository`, `JobOperator.getSummary` and the queries beside it | `store.find(job, key)`, `store.runs(..)`, `store.starts(run, ..)`, `store.steps(run)`, `store.rejects(run, ..)`. As a command: `show import-orders 2026-12-27` |
| `JobOperator.restart` | start the job again with the same key |
| `JobOperator.stop` | `store.stop(job, key)` from anywhere |
| `JobExecutionShutdownHook` | `.stop_on_signals()` and `.stop_within(..)` (R29) |
| `JobOperator.recover` after a crash | not needed. The next start waits until the lease of the dead process is over, 30 seconds unless set, and goes on by itself (R11) |
| `JobOperator.abandon` | `store.abandon(job, key)` (R5), see [tables.md](tables.md#what-to-do) |
| deleting old executions with SQL | `store.delete(..)`, or the command `delete 90d --yes` |

## Tests

| Spring Batch | Here |
|---|---|
| `@SpringBatchTest`, `JobOperatorTestUtils.startJob` | `Job::run` in an ordinary test, with `Memory` in place of a database if the functions allow it |
| `JobOperatorTestUtils.startStep` | `testing::chunks(&store, n, ..)` runs one step or a few, and ends after `n` chunks (R39) |
| a test for a restart | `testing::at_every_crash` lets the job die at every moment and starts it again |

## Different on purpose

- **The position is saved with the data, always.** In Spring Batch that depends on whether the history and the data
  share a transaction manager, and no error tells you when they do not. Here `.write` only exists for the database that
  keeps the history. For everything else there is `.send`, and its name says that it can only promise less.
- **A run completes only if everything it began is done** (R4). An error that was caught and forgotten cannot end in a
  green job.
- **An item that the database refuses is only set aside if it is refused on its own** (R21), twice in a row and after
  everything before it was written. The limit counts over all starts. In Spring Batch each execution begins to count
  anew.
- **A step that is not finished and gets another name is noticed** (R8). It does not silently run from the beginning. A
  step that is done and gets another name is a new one, and its work is done once more, unless it says
  `.formerly("load")`.
- **Another input is noticed** (R28). A run that has begun with one file, one list or one query of `rows` does not go on
  with another.
- **No setting is ignored** (R30). One that cannot be followed is an error before the step begins.

## Not there

- Oracle, SQL Server, Db2, SQLite and all other databases than PostgreSQL, MySQL, MariaDB and MongoDB, as the place for
  the history and for `.write`. A source of your own can read from any of them.
- Ready readers for cursors, stored procedures, LDIF, Redis, XML, Avro and messages, and ready writers for a table, Avro
  and mails. Here a reader is a `Source` of yours, and a writer is a function.
- Files that are not on a disk. Where Spring has a `Resource` for an address or an object store, fetch the file in a
  step before.
- A file that goes on in a new one after so many items, or that is added to one that is there already.
- A step that is done once more in the same run, as with `allowStartIfComplete(true)`. `again` begins the whole run
  anew.
- `preventRestart`. Every run that is open can be carried on.
- `stopAndRestart`, which ends a job in the middle until somebody has looked. Make two jobs of it, or let a step return
  an error as long as nobody has said that it may go on.
- A registry of jobs, and a command that starts one by its name. The program that has the job starts it.
- Remote chunking, where one process reads and others work.
- A call that reads the `BATCH_*` tables. Runs of Spring Batch that are not finished have to come to their end there.
