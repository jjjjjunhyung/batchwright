# Coming from Spring Batch

What you know from Spring Batch 6, and what does the same here. Rules such as R12 are in
[rules.md](rules.md).

## Words

| Spring Batch | Here |
|---|---|
| job instance | run: the name of a job and a key |
| job execution | start |
| step execution | the row of a part in `batchwright_part` |
| identifying parameters | the key, given on its own: `Job::new("import-orders", day)` |
| other parameters | `params`. A start with other values than the first one is refused (R3). What may change between two starts is an ordinary argument of your function |
| `ExecutionContext` | the position of a part, the value a step returned, the input of a part |
| job repository, `BATCH_*` tables | a `Store` with tables of its own. The two do not read each other's history |

## Jobs and flows

| Spring Batch | Here |
|---|---|
| `JobBuilder`, `@Bean Job` | an ordinary `async fn` |
| `next`, `on("..").to(..)`, `JobExecutionDecider` | the next line, `if` and `match`. Decide on values that steps returned, because they stay the same when the run is carried on |
| split flow | `tokio::join!` or `tokio::try_join!` |
| `@StepScope`, `#{jobParameters[..]}` | arguments of the function |
| `ExecutionContextPromotionListener` | a step returns a value, and the next one uses it |
| listeners | code before and after the step, or in the functions it is given |
| `RunIdIncrementer` | not needed. Another key is another run, and `again` repeats one |
| `allowStartIfComplete` | code outside of a step. It runs in every start |
| `startLimit` | not there. A part whose processes vanish five times in a row is given up (R13) |
| `JobLauncher`, `JobOperator.start`, command line runner | `Job::run(..)` in your own `main`. An error there makes the process exit with 1 |
| scheduler | not there, as in Spring Batch: cron, a Kubernetes CronJob, or your own code |

## Steps

| Spring Batch | Here |
|---|---|
| `Tasklet` that works in the database | `.tx(..)`, exactly once (R9) |
| `Tasklet` that does something else | `.run(..)`, at least once (R9) |
| `chunk(1000)` | `.read(..).chunks(1000).write(..)` |
| `ItemReader`, `ItemStream` | `Source`. Every item comes with the position after it, so there is no `open`, `update` and `close` to get wrong |
| `JdbcPagingItemReader` | `pages("id", fetch, key)` with your own query |
| `JdbcCursorItemReader` | not there. A cursor cannot be continued by another process, so it would only work until the first crash |
| `FlatFileItemReader` | `csv`. Other formats need a `Source` of your own |
| `ItemProcessor`, returning `null` | `.map(..)`, `.filter_map(..)` returning `None` |
| `AsyncItemProcessor` | `.at_once(20)`. The order stays (R17) |
| `JdbcBatchItemWriter` and other writers | the function given to `.write(..)`, with your own SQL and the transaction of the chunk |
| `KafkaItemWriter`, mail, HTTP | `.send(doubt, ..)`, which says what happens to items that may have gone out twice (R22) |
| `skip`, `skipLimit`, `SkipListener` | `.max_rejects(10)`. Each rejected item is a row in `batchwright_reject` |
| `retry`, `retryLimit`, back-off | errors that pass are tried again without asking: those of the database, and lost connections to anything. Any other one that is worth another try comes back as `passing(error)` (R19) |
| `noRollback`, `processorNonTransactional`, `readerIsTransactionalQueue` | not needed: items are kept until their chunk is saved |

## More than one thread or process

| Spring Batch | Here |
|---|---|
| partitioned step, `Partitioner`, `gridSize` | `.parts(split).each(4, ..)`. The split is stored once (R10) |
| remote partitioning, remote chunking, a broker | start the same job in more processes. They share the parts through the database |
| multi-threaded step | not there, because it cannot be restarted in Spring Batch either. `.at_once(..)` for slow calls, `.parts(..)` for more speed |
| `JobExecutionAlreadyRunningException` after a crash, `recover` | the lease of the dead process runs out after 30 seconds, and the next start goes on (R11) |
| `JobOperator.stop` | `.stop_on(signal)` for a start (R29) |
| `JobOperator.abandon` | `store.abandon(job, key)` (R5), see [tables.md](tables.md#what-to-do) |

## Different on purpose

- **The position is saved with the data, always.** In Spring Batch that depends on whether the history
  and the data share a transaction manager, and nothing tells you when they do not. Here `.write` only
  exists for the database that keeps the history. For everything else there is `.send`, and its name says
  that it can only promise less.
- **A run completes only if everything it began is done** (R4). An error that was caught and forgotten
  cannot end in a green job.
- **A rejected item is recorded together with the items before it** (R21), and the limit counts over all
  starts.
- **A renamed step is noticed** (R8). It does not silently run from the beginning.
- **No setting is ignored** (R30).

## Not there yet

- Telling errors of an item apart, as `skip` and `retry` do by their type. Every error of an item that is not
  a passing one counts towards `max_rejects`. Until then the function decides: it returns `passing(error)`, or
  leaves the item out with `None` and writes down why.
- A step that may fail without the run failing, as `on("FAILED").to(..)`. Until then its function returns the
  error as a value, `Ok(Err(text))`, and the next line looks at it.
- Anything to see while a job runs: log lines, metrics, tracing. Until then: SQL, see
  [tables.md](tables.md#what-to-ask).
- Stopping a run from outside of its processes. Until then: a signal to each of them, with `.stop_on(..)`.
- The rejected item itself, as a `SkipListener` gets it. Its position and the reason are kept, not its content.
- A place for work on a whole chunk before it is written, such as one query for all its items. Until then: in
  the function of the source or in the writer.
- MySQL, Oracle and SQL Server.
- Files with columns of a fixed width, files as output, JSON Lines, XML.
- Help with testing jobs without a database.
