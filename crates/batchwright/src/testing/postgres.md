
# With PostgreSQL

Here the functions of the job are tested as they are, with their SQL. A test needs a schema of its own, because others run at the same
time, and for each crash its tables are empty and the run is another one:

```
use batchwright::postgres::{Pg, PgTx, pool_options};
use batchwright::testing::at_every_crash;
use batchwright::{Cx, Job, Result, list};
use sqlx::{AssertSqlSafe, postgres::PgConnectOptions};

async fn import(store: &Pg, day: &str) -> Result<()> {
    let report = Job::new("import", day).run(store, async |cx: Cx<PgTx>| {
        let new = cx.step("load").read(list("orders", vec![1_i64, 2, 3, 4, 5]));
        new.chunks(2).write(async |tx, rows: &[i64]| {
            let insert = sqlx::query("insert into orders select * from unnest($1::bigint[])");
            insert.bind(rows).execute(&mut **tx).await?;
            Ok(())
        }).await?;
        Ok(())
    }).await?;
    println!("{report:?}");
    Ok(())
}

/// A schema with what the job needs, and with nothing from the last time.
async fn schema(address: &str, name: &str) -> Result<Pg> {
    let address: PgConnectOptions = address.parse()?;
    let address = address.options([("search_path", name)]);
    let store = Pg::new(pool_options().connect_lazy_with(address));
    let tables = format!("drop schema if exists {name} cascade; create schema {name};
        create table orders (id bigint not null)");
    sqlx::raw_sql(AssertSqlSafe(tables)).execute(store.pool()).await?;
    store.prepare().await?;
    Ok(store)
}

# /*
#[tokio::test]
async fn every_order_is_there_once() -> Result<()> {
    let store = schema(&std::env::var("DATABASE_URL")?, "test_import").await?;
# */
# async fn every_order_is_there_once() -> Result<()> {
#     let Ok(address) = std::env::var("BATCHWRIGHT_PG") else { return Ok(()) };
#     let store = schema(&address, "test_import").await?;
    at_every_crash(async |crash| {
        sqlx::query("truncate orders").execute(store.pool()).await?;
        // For the job each crash is another day.
        let day = format!("day {}", crash.number());
        crash.run(async || import(&store, &day).await).await?;
        let orders = sqlx::query_scalar("select id from orders order by id");
        let orders: Vec<i64> = orders.fetch_all(store.pool()).await?;
        assert_eq!(orders, [1, 2, 3, 4, 5]);
        Ok(())
    }).await;
    Ok(())
}
# #[tokio::main]
# async fn main() -> Result<()> { every_order_is_there_once().await }
```

The clock has to go on here, so there is no `start_paused`. Each crash takes about as long as two starts of the job, so all those of a small job
take a second or two. Nobody waits for the [`lease`](crate::Job::lease) of a dead process, because the test lets it run out at once. With
`#[sqlx::test]` a test has a database of its own already. Then the store is [`Pg::new`](crate::postgres::Pg::new)`(pool)`, and `prepare` makes
its tables there.
