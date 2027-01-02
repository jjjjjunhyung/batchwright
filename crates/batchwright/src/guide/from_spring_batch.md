This chapter is for somebody who has worked with Spring Batch for years, and who may be new to Rust. It shows one typical job twice, first
with Spring Batch 6.1 and then here. After that it says what is different on purpose, what you can forget, and how to move over while the
old jobs go on. [`docs/spring-batch.md`] has a table with the classes and settings of Spring Batch, and with what does their work here.

# The job in Java

The job loads the orders of a day from a CSV file. For each order a processor looks up the price. Up to ten bad lines may be skipped. If
there was one, a decider sends the job to a step that writes a complaint. At the end a partitioned step books the sales, in eight partitions
at the same time.

These are the tables, for both programs:

```sql
create table product (id bigint primary key, price bigint not null);
create table sale (id bigint primary key, sold_on date not null, amount bigint not null);
create index on sale (sold_on, id);
create table complaint (sold_on date not null);
create table booking (sale bigint primary key, amount bigint not null);
```

This is the Java program, without its imports, the class `UnknownProductException` and the beans for the database:

```java
record OrderLine(long id, long product, long pieces) {}

record Sale(long id, LocalDate day, long amount) {}

@Configuration
@EnableBatchProcessing
@EnableJdbcJobRepository
class OrdersJob {

    @Bean
    Job orders(JobRepository jobRepository, Step load, Step complain, Step book, JobExecutionDecider wasSkipped) {
        return new JobBuilder("orders", jobRepository)
            .start(load)
            .next(wasSkipped).on("YES").to(complain).next(book)
            .from(wasSkipped).on("NO").to(book)
            .end()
            .build();
    }

    @Bean
    JobExecutionDecider wasSkipped() {
        return (jobExecution, stepExecution) ->
            new FlowExecutionStatus(stepExecution.getSkipCount() > 0 ? "YES" : "NO");
    }

    // The step with a reader, a processor and a writer

    @Bean
    Step load(JobRepository jobRepository, PlatformTransactionManager transactionManager,
            FlatFileItemReader<OrderLine> orderReader, ItemProcessor<OrderLine, Sale> toSale,
            JdbcBatchItemWriter<Sale> saleWriter) {
        return new StepBuilder("load", jobRepository)
            .<OrderLine, Sale>chunk(1000)
            .transactionManager(transactionManager)
            .reader(orderReader)
            .processor(toSale)
            .writer(saleWriter)
            .faultTolerant()
            .retry(TransientDataAccessException.class)
            .retryLimit(4)
            .skip(FlatFileParseException.class)
            .skip(UnknownProductException.class)
            .skipLimit(10)
            .build();
    }

    @Bean
    @StepScope
    FlatFileItemReader<OrderLine> orderReader(@JobParameter LocalDate day) {
        return new FlatFileItemReaderBuilder<OrderLine>()
            .name("orderReader")
            .resource(new FileSystemResource("orders-" + day + ".csv"))
            .linesToSkip(1)
            .delimited().names("id", "product", "pieces")
            .targetType(OrderLine.class)
            .build();
    }

    @Bean
    @StepScope
    ItemProcessor<OrderLine, Sale> toSale(@JobParameter LocalDate day, JdbcTemplate jdbc) {
        return order -> {
            List<Long> price = jdbc.queryForList("select price from product where id = ?", Long.class, order.product());
            if (price.isEmpty()) {
                throw new UnknownProductException(order.product());
            }
            return new Sale(order.id(), day, price.get(0) * order.pieces());
        };
    }

    @Bean
    JdbcBatchItemWriter<Sale> saleWriter(DataSource dataSource) {
        return new JdbcBatchItemWriterBuilder<Sale>()
            .dataSource(dataSource)
            .sql("insert into sale (id, sold_on, amount) values (:id, :day, :amount)")
            .beanMapped()
            .build();
    }

    @Bean
    Step complain(JobRepository jobRepository, PlatformTransactionManager transactionManager, JdbcTemplate jdbc) {
        return new StepBuilder("complain", jobRepository)
            .tasklet((contribution, context) -> {
                Object day = context.getStepContext().getJobParameters().get("day");
                jdbc.update("insert into complaint (sold_on) values (?)", day);
                return RepeatStatus.FINISHED;
            }, transactionManager)
            .build();
    }

    // The partitioned step

    @Bean
    Step book(JobRepository jobRepository, Step bookRange, Partitioner ranges) {
        return new StepBuilder("book", jobRepository)
            .partitioner("bookRange", ranges)
            .step(bookRange)
            .gridSize(8)
            .taskExecutor(new SimpleAsyncTaskExecutor("book-"))
            .build();
    }

    @Bean
    @StepScope
    Partitioner ranges(@JobParameter LocalDate day, JdbcTemplate jdbc) {
        return gridSize -> {
            Map<String, ExecutionContext> partitions = new HashMap<>();
            Map<String, Object> all = jdbc.queryForMap(
                "select min(id) as first, max(id) as last from sale where sold_on = ?", day);
            if (all.get("first") == null) {
                return partitions;
            }
            long first = ((Number) all.get("first")).longValue();
            long last = ((Number) all.get("last")).longValue();
            long size = (last - first) / gridSize + 1;
            for (long from = first; from <= last; from += size) {
                ExecutionContext range = new ExecutionContext();
                range.putLong("from", from);
                range.putLong("to", Math.min(from + size - 1, last));
                partitions.put("range" + from, range);
            }
            return partitions;
        };
    }

    @Bean
    Step bookRange(JobRepository jobRepository, PlatformTransactionManager transactionManager,
            JdbcPagingItemReader<Sale> saleReader, JdbcBatchItemWriter<Sale> bookingWriter) {
        return new StepBuilder("bookRange", jobRepository)
            .<Sale, Sale>chunk(1000)
            .transactionManager(transactionManager)
            .reader(saleReader)
            .writer(bookingWriter)
            .build();
    }

    @Bean
    @StepScope
    JdbcPagingItemReader<Sale> saleReader(DataSource dataSource, @JobParameter LocalDate day,
            @Value("#{stepExecutionContext['from']}") Long from, @Value("#{stepExecutionContext['to']}") Long to)
            throws Exception {
        return new JdbcPagingItemReaderBuilder<Sale>()
            .name("saleReader")
            .dataSource(dataSource)
            .selectClause("select id, sold_on as \"day\", amount")
            .fromClause("from sale")
            .whereClause("where sold_on = :day and id between :from and :to")
            .parameterValues(Map.of("day", day, "from", from, "to", to))
            .sortKeys(Map.of("id", Order.ASCENDING))
            .rowMapper(new DataClassRowMapper<>(Sale.class))
            .pageSize(1000)
            .build();
    }

    @Bean
    JdbcBatchItemWriter<Sale> bookingWriter(DataSource dataSource) {
        return new JdbcBatchItemWriterBuilder<Sale>()
            .dataSource(dataSource)
            .sql("insert into booking (sale, amount) values (:id, :amount)")
            .beanMapped()
            .build();
    }
}
```

# The same job here

This is the whole program. Its dependencies are those of the [first chapter](crate::guide::first_job#the-program):

```rust,no_run
use batchwright::postgres::{Pg, PgTx, rows};
use batchwright::{Cx, Error, Job, Result, csv};
use std::process::ExitCode;

#[derive(serde::Deserialize)]
struct Order {
    id: i64,
    product: i64,
    pieces: i64,
}

#[derive(sqlx::FromRow)]
struct Sale {
    id: i64,
    amount: i64,
}

async fn orders(cx: Cx<PgTx>, store: &Pg, day: &str) -> Result<()> {
    // The step with a reader, a processor and a writer.
    let orders = cx.step("load").read(csv::<Order>(format!("orders-{day}.csv")));
    let sales = orders.chunks(1000).max_rejects(10).map(async |order| to_sale(store, order).await);
    let loaded = sales.write(async |tx, sales| save(tx, day, sales).await).await?;

    // The decider.
    if loaded.rejected > 0 {
        cx.step("complain").tx(async |tx| {
            let sql = "insert into complaint (sold_on) values ($1::date)";
            sqlx::query(sql).bind(day).execute(&mut **tx).await?;
            Ok(())
        }).await?;
    }

    // The partitioned step: the partitioner, and what each part does.
    let ranges = async || {
        let sql = "select min(id), max(id)
                   from (select id, ntile(8) over (order by id) as part from sale where sold_on = $1::date) sales
                   group by part";
        let ranges: Vec<(i64, i64)> = sqlx::query_as(sql).bind(day).fetch_all(store.pool()).await?;
        Ok(ranges)
    };
    cx.step("book").parts(ranges).each(8, async |part, (from, to)| {
        let sql = "select id, amount from sale where sold_on = $1::date and id between $2 and $3";
        let sales = rows::<Sale>(store, sql).bind(day).bind(from).bind(to).key("id");
        part.read(sales).chunks(1000).write(book).await?;
        Ok(())
    }).await?;
    Ok(())
}

/// The processor. An error is about this order.
async fn to_sale(store: &Pg, order: Order) -> Result<Sale> {
    let price = sqlx::query_scalar("select price from product where id = $1").bind(order.product);
    let price: Option<i64> = price.fetch_optional(store.pool()).await?;
    let price = price.ok_or_else(|| format!("there is no product {}", order.product))?;
    Ok(Sale { id: order.id, amount: price * order.pieces })
}

/// The writer of the first step.
async fn save(tx: &mut PgTx, day: &str, sales: &[Sale]) -> Result<()> {
    let (ids, amounts): (Vec<_>, Vec<_>) = sales.iter().map(|sale| (sale.id, sale.amount)).unzip();
    let sql = "insert into sale (sold_on, id, amount) select $1::date, * from unnest($2::bigint[], $3::bigint[])";
    sqlx::query(sql).bind(day).bind(ids).bind(amounts).execute(&mut **tx).await?;
    Ok(())
}

/// The writer of the second one.
async fn book(tx: &mut PgTx, sales: &[Sale]) -> Result<()> {
    let (ids, amounts): (Vec<_>, Vec<_>) = sales.iter().map(|sale| (sale.id, sale.amount)).unzip();
    let sql = "insert into booking (sale, amount) select * from unnest($1::bigint[], $2::bigint[])";
    sqlx::query(sql).bind(ids).bind(amounts).execute(&mut **tx).await?;
    Ok(())
}

async fn run() -> Result<(), Error> {
    let day = std::env::args().nth(1).expect("usage: orders <day>");
    let store = Pg::connect("postgres://localhost/shop").await?;
    store.prepare().await?;
    let job = Job::new("orders", &day).stop_on_signals();
    println!("{}", job.run(&store, async |cx| orders(cx, &store, &day).await).await?);
    Ok(())
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt().init();
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error:?}");
            error.exit_code().into()
        }
    }
}
```

If Rust is new to you, these three things help to read it:

- `async |tx| { .. }` is a lambda.
- `?` behind a call hands its error on to the caller. This is like an exception that a method declares with `throws`.
- `&mut **tx` is the connection of the transaction, in the form that sqlx needs. sqlx is the library for the database.

If a step fails, its `?` ends the job function, and with it the start. The next start with the same day goes on there.

# What is different on purpose

**The rows and the position are always in one transaction.** In Spring Batch this depends on the transaction manager of the step. It has to
be the one of the database in which the job repository is. With another one, or without `.transactionManager(..)`, the step works as well,
and you notice the difference only after a crash. Here the function of `write` gets the transaction that also saves the position. There is
no other one to choose. For everything outside of the database there is [`send`](crate::guide::sending), which promises less, and says so.

**You do not list the errors that are worth another try.** A deadlock, a lost connection and the like are tried again in a new transaction.
Since version 6.0 Spring Batch tries again inside of the same transaction. This does not help after a deadlock in PostgreSQL, because
PostgreSQL takes no more statements in a transaction after an error. If an error of your own is worth another try, mark it with
[`passing`](crate::passing()).

**You do not list the errors that can be skipped.** If a function gets one item and returns an error, the error is about this item, and the
item can be set aside. Only `passing` and [`fatal`](crate::fatal()) say something else.

**The limit counts over all starts.** In Spring Batch each execution of a step counts anew. With a limit of ten, a file with fifteen bad
lines fails in the first execution, and the second one completes it. Here the second start ends at the same line, until you allow more bad
rows.

**A second process helps.** If a job instance is running, Spring Batch refuses a second execution with a
`JobExecutionAlreadyRunningException`. Here the second process joins the run, and both share the parts of a step. So you need no remote
partitioning and no broker for this. [`Job::alone`](crate::Job::alone) refuses the second one.

**A run is completed only if everything that it began is done.** If you catch the error of a step and go on, the start still fails at its
end. If the job can do without the step, say so with [`go_on_without`](crate::Cx::go_on_without). In Spring Batch `.on("FAILED").to(..)` is
there for that.

# What you can forget

**Beans and scopes.** There is no container. A job is a function, and it gets what it needs as arguments. Spring Batch needs `@StepScope`
and `#{..}` because a bean can be made before the parameters of the job are known. A function is only called when they are known.

**Job parameters that make the run.** In Spring Batch the name of the job and all identifying parameters make a job instance. Here the name
and the key make a run, and you choose the key yourself: `Job::new("orders", day)`. Hand all other values that change the result to
[`params`](crate::Job::params). They do not make another run. A start with other values than the first one is refused, because half of the
work would be done with each. A value that may change between two starts, such as the number of threads, is an ordinary argument, and nobody
remembers it. There is no `RunIdIncrementer`. To do the work of a run once more, call [`again`](crate::store::Store::again).

**The `ExecutionContext`.** It has four uses, and here each of them has a place of its own:

- The position of a reader. Every source gives it together with the item, and the engine saves it.
- What one step finds out for another one. That is what the step returns.
- The input of a partition. That is what the function of `parts` returns.
- A sum that a writer adds up. There is nothing for this. Compute it from the table, in a step behind the writer. A variable of your program
  only knows what this start has done.

**Listeners.** What you did before and after a step are lines in front of it and behind it. Such lines run in every start. So put whatever
changes something into a step. In place of a `SkipListener` there is the table `batchwright_reject`. It has every bad item with its reason,
and with [`keep_rejected`](crate::Reading::keep_rejected) also its text. For numbers there is [`watch`](crate::Job::watch).

**The setup of a `JobRepository`.** `Pg::connect(..)` is all of it, and `prepare` makes the tables. They have to be in the same database as
the tables of the job.

**Restarting a failed job.** There is no `restart`. Start the job with the same key, and it goes on. In Spring Batch the execution stays
`STARTED` after a crash, and somebody has to call `recover` before it can be restarted. Here the next start finds out by itself that the
other process is gone. It waits for up to 30 seconds for that, see [the first chapter](crate::guide::first_job#kill-it).

**`allowStartIfComplete`.** [`each_start`](crate::Cx::each_start) does something in every start, such as getting a token. But do not clean
up there, because a second process that joins would delete what the first one has just written. Cleaning up before a load is a step of its
own, which is done once in the run.

# How to move over

The two know nothing of each other. The tables of Spring Batch begin with `BATCH_`, and those of batchwright with `batchwright_`. So they
can be in the same database, and neither of them reads the history of the other. That is why a job moves between two runs, and never in the
middle of one:

1. Begin with a job that is not your most important one. Keep its key. If the identifying parameter was the day, the key is the day.
2. Let the new job work beside the old one for some days, with the same input, but into tables of its own, such as `sale_new`. Compare the
   number of rows and their sums. You also see how long it takes.
3. Choose a day for the change. The old job completes everything up to the day before, also the runs that have failed. The new job begins
   with that day.
4. Change the scheduler. The new program ends with other codes. `CommandLineJobOperator` ends with 0, 1 or 2 unless you have set something
   else. The codes of the new program are in [the chapter about running a job](crate::guide::running#exit-codes). Never let the scheduler
   start both jobs for the same day, because neither of them would notice.
5. Keep the old job until the new one has also done the work that is rare, such as the end of a month. If something is wrong, go back in the
   same way.

Then move the next job. If two jobs hand something on through a table, you can still move them one by one, because the table stays as it is.

[`docs/spring-batch.md`]: https://github.com/jjjjjunhyung/batchwright/blob/main/docs/spring-batch.md
