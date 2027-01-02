
# With MySQL or MariaDB

The same for both of them. A schema is a database there, so each test makes one:

```
use batchwright::mysql::{Mysql, MysqlTx, pool_options};
use batchwright::testing::at_every_crash;
use batchwright::{Cx, Job, Result, list};
use sqlx::{AssertSqlSafe, Connection, MySqlConnection, QueryBuilder, mysql::MySqlConnectOptions};

async fn import(store: &Mysql, day: &str) -> Result<()> {
    let report = Job::new("import", day).run(store, async |cx: Cx<MysqlTx>| {
        let new = cx.step("load").read(list("orders", vec![1_i64, 2, 3, 4, 5]));
        new.chunks(2).write(async |tx, rows: &[i64]| {
            let mut insert = QueryBuilder::new("insert into orders (id) ");
            insert.push_values(rows, |mut row, id| {
                row.push_bind(*id);
            });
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
    let mut server = MySqlConnection::connect_with(&address).await?;
    let tables = format!("drop database if exists {name}; create database {name};
        create table {name}.orders (id bigint not null)");
    sqlx::raw_sql(AssertSqlSafe(tables)).execute(&mut server).await?;
    let store = Mysql::new(pool_options().connect_lazy_with(address.database(name)));
    store.prepare().await?;
    Ok(store)
}

# /*
#[tokio::test]
async fn every_order_is_there_once() -> Result<()> {
    let store = database(&std::env::var("DATABASE_URL")?, "test_import").await?;
# */
# async fn every_order_is_there_once(variable: &str) -> Result<()> {
#     let Ok(address) = std::env::var(variable) else { return Ok(()) };
#     // Others can run this at the same time on the same server.
#     let name = format!("test_import_{}", std::process::id());
#     let store = database(&address, &name).await?;
    at_every_crash(async |crash| {
        sqlx::query("delete from orders").execute(store.pool()).await?;
        // For the job each crash is another day.
        let day = format!("day {}", crash.number());
        crash.run(async || import(&store, &day).await).await?;
        let orders = sqlx::query_scalar("select id from orders order by id");
        let orders: Vec<i64> = orders.fetch_all(store.pool()).await?;
        assert_eq!(orders, [1, 2, 3, 4, 5]);
        Ok(())
    }).await;
#   sqlx::query(AssertSqlSafe(format!("drop database {name}"))).execute(store.pool()).await?;
    Ok(())
}
# #[tokio::main]
# async fn main() -> Result<()> {
#     every_order_is_there_once("BATCHWRIGHT_MYSQL").await?;
#     every_order_is_there_once("BATCHWRIGHT_MARIADB").await
# }
```

Let the tables be of InnoDB, as they are without a word about it. Those of MyISAM have no transactions, and the test finds the rows that a dead
process has left there.
