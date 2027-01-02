
# With MySQL and MariaDB

The same with a database for each test. A `truncate` outside of the job is fine, but for a few rows `delete` is quicker here:

```
use batchwright::mysql::{Mysql, MysqlTx, pool_options};
use batchwright::testing::at_every_crash;
use batchwright::{Cx, Job, Result, list};
use sqlx::{AssertSqlSafe, QueryBuilder, mysql::{MySqlConnectOptions, MySqlPool}};

async fn import(store: &Mysql, day: &str) -> Result<()> {
    let report = Job::new("import", day).run(store, async |cx: Cx<MysqlTx>| {
        let new = cx.step("load").read(list("orders", vec![1_i64, 2, 3, 4, 5]));
        new.chunks(2).write(async |tx, rows: &[i64]| {
            let mut insert = QueryBuilder::new("insert into orders (id) ");
            insert.push_values(rows, |mut row, id| { row.push_bind(*id); });
            insert.build().execute(&mut **tx).await?;
            Ok(())
        }).await?;
        Ok(())
    }).await?;
    println!("{report:?}");
    Ok(())
}

/// A database with what the job needs, and with nothing from the last time.
async fn database(address: &str, name: &str) -> Result<Mysql> {
    let address: MySqlConnectOptions = address.parse()?;
    let server = MySqlPool::connect_with(address.clone()).await?;
    let new = format!("drop database if exists {name}; create database {name};
        create table {name}.orders (id bigint not null)");
    sqlx::raw_sql(AssertSqlSafe(new)).execute(&server).await?;
    let store = Mysql::new(pool_options().connect_lazy_with(address.database(name)));
    store.prepare().await?;
    Ok(store)
}

# /*
#[tokio::test]
async fn every_order_is_there_once() -> Result<()> {
    let store = database(&std::env::var("DATABASE_URL")?, "test_import").await?;
# */
# async fn every_order_is_there_once() -> Result<()> {
#     let Ok(address) = std::env::var("BATCHWRIGHT_MYSQL") else { return Ok(()) };
#     let store = database(&address, "test_import").await?;
    at_every_crash(async |crash| {
        sqlx::query("delete from orders").execute(store.pool()).await?;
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

Such a test also finds a table that has no transactions, such as one of MyISAM: what the dead process has written there is not undone, and is
there twice in the end.
