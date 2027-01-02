//! The examples for MySQL and MariaDB in the guide and in the documentation of the functions, each in a job that ends.
//!
//! `BATCHWRIGHT_MYSQL` and `BATCHWRIGHT_MARIADB` are the addresses of servers on which the tests make databases of their own. Without one
//! of them nothing is tried there.

mod shop;

use batchwright::mysql::{Mysql, MysqlTx};
use batchwright::store::Store;
use batchwright::{Cx, Job, Part, Result, csv, list};
use batchwright_guide::{
    file, first_job, mysql, mysql_each, mysql_rows, mysql_tx, read_in, table_to_table,
};
use futures_util::future::try_join;
use shop::{Shop, folder, on_mysql};
use sqlx::{AssertSqlSafe, Connection, MySqlConnection};
use std::fs;

/// Runs the function of an example as a job with this key.
async fn job<T: serde::Serialize + serde::de::DeserializeOwned>(
    shop: &Shop<Mysql>,
    key: &str,
    work: impl AsyncFnOnce(Cx<MysqlTx>) -> Result<T>,
) -> Result<T> {
    Ok(Job::new("example", key).run(&shop.store, work).await?.value)
}

/// The first column of the first row.
async fn one(shop: &Shop<Mysql>, sql: &str) -> Result<i64> {
    let one = sqlx::query_scalar(AssertSqlSafe(sql.to_owned()));
    Ok(one.fetch_one(shop.store.pool()).await?)
}

/// The functions of the guide that write a whole chunk with one statement.
#[tokio::test]
async fn one_statement_writes_a_chunk() -> Result<()> {
    let tables = "create table orders (id bigint primary key, customer text not null, amount bigint not null);
         create table sale (order_id bigint primary key, amount bigint not null);
         insert into sale values (1, 5)";
    on_mysql(tables, async |shop| {
        use first_job::with_mysql_or_mongodb::{Order, save};
        use table_to_table::writing_with_one_statement as tables;
        let write = async |cx: Cx<MysqlTx>| {
            let numbers = cx
                .step("orders")
                .read(list("orders", (1..=2_500).collect()));
            let orders = numbers.map(async |id: i64| {
                let customer = format!("customer {id}");
                Ok(Order {
                    id,
                    customer,
                    amount: id % 500,
                })
            });
            orders.write(save).await?;
            let sales = cx.step("sales").read(list("sales", vec![1, 2, 3]));
            let sales = sales.map(async |order_id| {
                Ok(tables::Sale {
                    order_id,
                    amount: 7,
                })
            });
            sales.write(tables::save).await?;
            Ok(())
        };
        job(shop, "1", write).await?;
        assert_eq!(one(shop, "select count(*) from orders").await?, 2_500);
        let changed = "select count(*) from sale where amount = 7";
        assert_eq!(one(shop, changed).await?, 3);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn the_functions_of_the_module_do_what_they_say() -> Result<()> {
    let tables = "create table orders (id bigint primary key auto_increment, at datetime not null, text text, day date, amount bigint);
        insert into orders (at, text, day, amount)
        with recursive n as (select 1 as n union all select n + 1 from n where n < 730)
        select now() + interval 1 hour - interval n day, concat('order ', n), date('2026-12-27') - interval n % 2 day, n from n";
    on_mysql(tables, async |shop| {
        mysql::module::start().await?;
        let old = "select count(*) from orders where at < now() - interval 1 year";
        assert_eq!(one(shop, old).await?, 0);
        mysql::prepare::example().await?;
        mysql_tx::mysqltx::example().await?;

        let left = one(shop, "select count(*) from orders").await?;
        let large = one(shop, "select count(*) from orders where amount > 100").await?;
        let read = async |cx: Cx<MysqlTx>| {
            let pages = mysql::pool_options::job(shop.store.pool().clone());
            let pages = cx.step("pages").read(pages).chunks(100);
            let pages = pages.write(async |_, _| Ok(())).await?;
            let rows = mysql_rows::rows_2::all(&shop.store, "orders");
            let rows = cx
                .step("rows")
                .read(rows)
                .write(async |_, _| Ok(()))
                .await?;
            Ok((pages.written, rows.written))
        };
        assert_eq!(job(shop, "1", read).await?, (left as u64, large as u64));

        job(shop, "2", async |cx| {
            mysql_rows::rows::job(cx, &shop.store, "2026-12-27").await
        })
        .await?;
        let of_day = one(shop, "select count(*) from orders where day = '2026-12-27'").await?;
        let run = shop.store.find("example", "2").await?.expect("it is there");
        assert_eq!(run.counts.read, of_day as u64);
        let day = sqlx::query_scalar("select cast(date(now() - interval 3 day) as char)");
        let day: String = day.fetch_one(shop.store.pool()).await?;
        job(shop, "3", async |cx| {
            mysql_rows::rows_3::job(cx, &shop.store, &day).await
        })
        .await?;
        let run = shop.store.find("example", "3").await?.expect("it is there");
        assert_eq!(run.counts.read, 1);
        Ok(())
    })
    .await
}

/// If the second statement of an item fails, nothing of the first one stays.
#[tokio::test]
async fn items_with_two_statements_are_written_or_not() -> Result<()> {
    let tables = "create table orders (id bigint primary key, amount bigint not null);
        create table customers (id bigint primary key, due bigint not null check (due <= 1000));
        insert into customers values (1, 0), (2, 999)";
    on_mysql(tables, async |shop| {
        read_in(&folder(&shop.name));
        fs::write(
            file("orders.csv"),
            "id,customer,amount\n1,1,10\n2,2,10\n3,1,10\n3,1,10\n",
        )?;
        job(shop, "1", mysql_each::each::job).await?;
        let run = shop.store.find("example", "1").await?.expect("it is there");
        assert_eq!((run.counts.written, run.counts.rejected), (2, 2));
        assert_eq!(one(shop, "select count(*) from orders").await?, 2);
        assert_eq!(
            one(shop, "select cast(sum(due) as signed) from customers").await?,
            20 + 999
        );
        Ok(())
    })
    .await
}

/// The chapter about the settings counts 24 connections of a process that uses `connect`, here as well.
#[tokio::test]
async fn a_process_has_no_more_connections_than_the_page_says() -> Result<()> {
    on_mysql("create table `rows` (id bigint)", async |shop| {
        let store = Mysql::connect(&shop.address).await?;
        let work = async |cx: Cx<MysqlTx>| {
            let parts = cx.step("rows").parts(async || Ok((0..60).collect()));
            let each = async |part: Part<MysqlTx>, number: i64| {
                let write = async |tx: &mut MysqlTx| {
                    let wait = || sqlx::query("select sleep(0.05)").execute(store.pool());
                    try_join(wait(), wait()).await?;
                    let insert = sqlx::query("insert into `rows` values (?)").bind(number);
                    insert.execute(&mut **tx).await?;
                    Ok(())
                };
                Ok(part.tx(write).await?)
            };
            parts.each(20, each).await?;
            Ok(())
        };
        let working = async {
            let report = Job::new("example", "1").run(&store, work).await?;
            assert!(report.is_clean());
            Ok(())
        };
        // Those of this test itself were there before, and no other one comes.
        let mut looks = MySqlConnection::connect(&shop.address).await?;
        let count = "select count(*) from information_schema.processlist where db = database()";
        let before: i64 = sqlx::query_scalar(count).fetch_one(&mut looks).await?;
        let mut most = 0;
        let looking = async {
            let mut done = 0;
            while done < 60 {
                let now: i64 = sqlx::query_scalar(count).fetch_one(&mut looks).await?;
                most = most.max(now);
                let rows = sqlx::query_scalar("select count(*) from `rows`");
                done = rows.fetch_one(&mut looks).await?;
            }
            Ok::<_, batchwright::BoxError>(())
        };
        try_join(working, looking).await?;
        assert!((20..=24).contains(&(most - before)), "{most} with {before}");
        Ok(())
    })
    .await
}

/// The orders of the first chapter with the function for MySQL, from a file.
#[tokio::test]
async fn the_first_job_works_with_the_other_writer() -> Result<()> {
    let tables = "create table orders (id bigint primary key, customer text not null, amount bigint not null)";
    on_mysql(tables, async |shop| {
        read_in(&folder(&shop.name));
        fs::write(file("orders.csv"), "1,kim,500\n2,lee,a lot\n3,park,700\n")?;
        let load = async |cx: Cx<MysqlTx>| {
            use first_job::with_mysql_or_mongodb::{Order, save};
            let orders = csv::<(i64, String, i64)>(file("orders.csv")).header(false);
            let orders = cx.step("load").read(orders).chunks(1000).max_rejects(10);
            let orders = orders.map(async |(id, customer, amount)| {
                Ok(Order {
                    id,
                    customer,
                    amount,
                })
            });
            Ok(orders.write(save).await?.rejected)
        };
        assert_eq!(job(shop, "1", load).await?, 1);
        assert_eq!(one(shop, "select count(*) from orders").await?, 2);
        Ok(())
    })
    .await
}
