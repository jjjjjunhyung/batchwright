# Coming from Spring Batch

What you know from Spring Batch 6, and what does the same here. Rules such as R12 are in
[rules.md](rules.md).

## Words

| Spring Batch | Here |
|---|---|
| job instance | run: the name of a job and a key |
| job execution | start |
| step execution | the row of a part in `batchwright_part`. It adds up all starts, so there is none for each try |
| identifying parameters | the key, given on its own: `Job::new("import-orders", day)` |
| other parameters | `params`. A start with other values than the first one is refused (R3). What may change between two starts is an ordinary argument of your function |
| `ExecutionContext` | the position of a part, the value a step returned, the input of a part |
| job repository, `BATCH_*` tables | a `Store` with tables of its own. The two do not read each other's history |
| `ResourcelessJobRepository` | `batchwright::memory::Memory` |

## Jobs and flows

| Spring Batch | Here |
|---|---|
| `JobBuilder`, `@Bean Job` | an ordinary `async fn` |
| `next`, `on("..").to(..)`, `JobExecutionDecider` | the next line, `if` and `match`. Decide on values that steps returned, because they stay the same when the run is carried on |
| `on("FAILED").to(..)` | the step returns an error, and `cx.go_on_without(error)` lets the job go on. From then on every start takes that way, and the run can be completed (R4) |
| split flow | `tokio::join!`, where every flow comes to its end. `tokio::try_join!` cuts the others off at the first error |
| `@StepScope`, `#{jobParameters[..]}` | arguments of the function |
| `ExecutionContextPromotionListener` | a step returns a value, and the next one uses it |
| listeners | code before and after the step, or in the functions it is given. For whoever only wants to watch there is `Job::watch`, which is called after each save (R38), and there are events of `tracing` (R32) |
| Micrometer metrics, `BatchMetrics` | `Job::watch` gets the numbers for them while the job works, and `Report::steps` has the counts of each step and where its time went (R38) |
| `RunIdIncrementer` | not needed. Another key is another run, and `again` repeats one |
| `allowStartIfComplete` | `cx.each_start(name, ..)` does something in every start, such as getting a token (R36). But so does a second process that joins while the first one works. If it deletes something there, what the first one has written is gone, and both end well. So it must not change anything that the others use, and neither must code outside of a step (R7). What a load has to clean up before it is a step of its own, `.tx(..)`, which is done once for the run |
| `startLimit` | not there. A part whose processes vanish five times in a row is given up (R13) |
| `JobLauncher`, `JobOperator.start`, command line runner | `Job::run(..)` in your own `main`. An error there makes the process exit with 1, or with what `error.exit_code()` says |
| a `TaskExecutor` for the job launcher, so that a request does not wait | `Job::spawn(..)` |
| `JobExplorer`, `JobRepository.findRunningJobExecutions` | `store.runs(..)`, `store.steps(run)`, `store.rejects(run, ..)` |
| scheduler | not there, as in Spring Batch: cron, a Kubernetes CronJob, or your own code |

## Steps

| Spring Batch | Here |
|---|---|
| `Tasklet` that works in the database | `.tx(..)`, exactly once (R9) |
| `Tasklet` that does something else | `.run(..)`, at least once (R9) |
| `chunk(1000)` | `.read(..).chunks(1000).write(..)` |
| `ItemReader`, `ItemStream` | `Source`. Every item comes with the position after it, and `open` gets the last one that was saved. There is no `update` and no `close` to get wrong |
| `JdbcPagingItemReader` | `postgres::rows(&store, "select ..").key("id")`, or `pages("id", fetch, key)` with a query that has its own order |
| `JdbcCursorItemReader` | not there. In Spring Batch it reads the same query from the beginning after a crash and passes over as many rows as it has read before, whatever these are by then. `pages` goes on after the last key |
| `FlatFileItemReader` | `csv`. Other formats need a `Source` of your own |
| `linesToSkip`, `comments`, `encoding`, `quoteCharacter` | `.skip_lines(3)`, `.comment(b'#')`, `.decode(..)`, `.quote(b'\'')` |
| `ItemProcessor`, returning `null` | `.map(..)`, `.filter_map(..)` returning `None` |
| `ItemCountAware`, `ResourceAware` | `.with_position()`. Every function gets the item with the place where it was read |
| `AsyncItemProcessor` | `.at_once(20)`. The order stays (R17) |
| `JdbcBatchItemWriter` and other writers | the function given to `.write(..)`, with your own SQL and the transaction of the chunk |
| `KafkaItemWriter`, mail, HTTP | `.send(doubt, ..)`, which says what happens to items that may have gone out twice (R22), or `.send_each(doubt, ..)`, if there is an answer for each item |
| `skip`, `skipLimit`, `SkipListener` | `.max_rejects(10)`, for each part or for all parts of a step together. Each rejected item is a row in `batchwright_reject` |
| `skip(Some.class)`, `noSkip(Other.class)` | the function says it with the error: `bad(error)`, `fatal(error)` (R21) |
| `retry(Some.class)`, back-off | errors that pass are tried again without asking: those of the database, and lost connections to anything. Any other one that is worth another try comes back as `passing(error)` (R19) |
| `retryLimit` | `.tries(5)`. After that the item is a bad one. Without it a function is tried again for as long as the `patience` of the step |
| `taskTimeout`, settings of a step | `cx.step("load").stall_limit(..).patience(..)` |
| `noRollback`, `processorNonTransactional` | not needed: items are kept until their chunk is saved |
| `readerIsTransactionalQueue`, messages from a queue | not there. A queue has no position to go on from, and a source does not hear when its items were saved, so a crash would lose what was taken from the queue by then. Put the messages into a table first, and read that |

## More than one thread or process

| Spring Batch | Here |
|---|---|
| partitioned step, `Partitioner`, `gridSize` | `.parts(split).each(4, ..)`. The split returns one input for each partition and is stored once (R10). 4 of them are worked on at the same time in each process |
| remote partitioning, remote chunking, a broker | start the same job in more processes. They share the parts through the database |
| multi-threaded step | `.at_once(8)`. As in Spring Batch 6 the items of a chunk are worked on at the same time, and read and written one after the other. It is one task, so this helps with waiting. For work that computes see [below](#more-than-one-core) |
| `JobExecutionAlreadyRunningException` while another process works | with `Job::alone` the second start is refused. Otherwise it joins, and the two share the parts. If there is only one, it waits until the other is done, and returns the same result (R2) |
| the same after a crash, `recover` | the next start waits until the lease of the dead process is over, at most 30 seconds, and goes on by itself (R11) |
| `JobOperator.stop` | `store.stop(job, key)` from anywhere, or `.stop_on_signals()` and `.stop_on(..)` in the process itself (R29) |
| `JobOperator.abandon` | `store.abandon(job, key)` (R5), see [tables.md](tables.md#what-to-do) |

## Different on purpose

- **The position is saved with the data, always.** In Spring Batch that depends on whether the history
  and the data share a transaction manager, and nothing tells you when they do not. Here `.write` only
  exists for the database that keeps the history. For everything else there is `.send`, and its name says
  that it can only promise less.
- **A run completes only if everything it began is done** (R4). An error that was caught and forgotten
  cannot end in a green job.
- **An item that the database refuses is only set aside if it is refused on its own** (R21), after everything before it
  was saved. The limit counts over all starts.
- **A step that is not finished and gets another name is noticed** (R8). It does not silently run from the beginning.
  A step that is done and gets another name is a new one, and its work is done once more.
- **No setting is ignored** (R30).

## More than one core

All of a start is one task: `at_once(8)` and `each(8, ..)` let eight things wait at the same time, but they compute one
after the other, on one core. If a function computes for long, hand it to another thread with
`tokio::task::spawn_blocking`, and as many of them at once as there are cores:

```rust
.at_once(8).map(async |order| Ok(tokio::task::spawn_blocking(move || price(order)).await?))
```

A function that only computes, and is not `async`, can go in front: `.compute(8, |order| price(order))` has it work on 8
threads, and the order stays (R26).

Or start the same job in more processes, which share the parts of a step (R11).

## Not there yet

- The rejected item itself, as a `SkipListener` gets it. Its position and the reason are kept, not its content.
- A place for work on a whole chunk before it is written, such as one query for all its items. Until then: in
  the function of the source or in the writer.
- A limit for bad items as a share of all, such as 1 %. Until then: compare the `Counts` that a step returns, and return an
  error.
- One large file in several parts.
- MySQL, Oracle and SQL Server.
- Files with columns of a fixed width, files as output, compressed files, JSON Lines, XML.
