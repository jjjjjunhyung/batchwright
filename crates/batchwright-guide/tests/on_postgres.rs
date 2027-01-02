//! The examples for PostgreSQL in the guide and in the documentation of the functions, each in a job that ends.
//!
//! `BATCHWRIGHT_PG` is the address of a server on which the tests make databases of their own. Without it they are skipped.

mod shop;

use batchwright::postgres::{Pg, PgTx};
use batchwright::store::{RunQuery, Store};
use batchwright::{Cx, Job, Part, Result};
use batchwright_guide::{
    file, postgres, postgres_each, postgres_rows, read_in, reading, running, sending, settings,
    table_to_table,
};
use futures_util::future::try_join;
use shop::{Shop, block, folder, on_postgres};
use std::fs;

const TABLE_TO_TABLE: &str = include_str!("../../batchwright/src/guide/table_to_table.md");
const SENDING: &str = include_str!("../../batchwright/src/guide/sending.md");
const PRODUCTION: &str = include_str!("../../../docs/production.md");

/// Runs the function of an example as a job with this key.
async fn job<T: serde::Serialize + serde::de::DeserializeOwned>(
    shop: &Shop<Pg>,
    key: &str,
    work: impl AsyncFnOnce(Cx<PgTx>) -> Result<T>,
) -> Result<T> {
    Ok(Job::new("example", key).run(&shop.store, work).await?.value)
}

/// Orders of several days, and the prices of what they are about.
const ORDERS: &str = "
    insert into product select id, id * 10 from generate_series(1, 50) id;
    insert into orders (id, placed_at, product, pieces)
    select id, timestamptz '2026-12-26 12:00Z' + id * interval '30 seconds', 1 + id % 50, 1 + id % 3
    from generate_series(1, 5000) id";

/// What is different between the sales and the orders that this is true of.
fn wrong_sales(amount: &str, orders: &str) -> String {
    format!(
        "select count(*) from sale s full join (
             select o.id, {amount} as amount from orders o join product p on p.id = o.product where {orders}
         ) o on o.id = s.order_id
         where s.amount is distinct from o.amount"
    )
}

#[tokio::test]
async fn what_a_step_has_found_stays_the_limit() -> Result<()> {
    on_postgres("", async |shop| {
        job(shop, "1", table_to_table::rows_that_come_late::job).await?;
        let limit = "select output #>> '{}' from batchwright_part where step = 'until'";
        let limit: String = shop.one(limit).await?;
        let is_an_hour_ago = format!(
            "select '{limit}'::timestamptz between now() - interval '61 minutes' and now() - interval '60 minutes'"
        );
        assert!(shop.one::<bool>(&is_an_hour_ago).await?, "{limit}");
        Ok(())
    })
    .await
}

/// Two runs at the same moment share the orders that nobody has taken, and each of them is in one of the two.
#[tokio::test]
async fn an_order_belongs_to_one_run() -> Result<()> {
    on_postgres(&block(TABLE_TO_TABLE, "sql", 0), async |shop| {
        shop.run_sql(&block(TABLE_TO_TABLE, "sql", 1)).await?;
        shop.run_sql(ORDERS).await?;
        let sales = async |cx| table_to_table::what_is_not_done_yet::sales(cx, &shop.store).await;
        try_join(job(shop, "1", sales), job(shop, "2", sales)).await?;
        let runs = shop.store.runs(&RunQuery::new()).await?;
        let read: Vec<_> = runs.iter().map(|run| run.counts.read).collect();
        assert_eq!(read.iter().sum::<u64>(), 5_000, "{read:?}");
        for run in runs {
            let taken = format!("select count(*) from orders where run = {}", run.run);
            assert_eq!(shop.one::<i64>(&taken).await?, run.counts.read as i64);
        }
        // What comes later is for the next run.
        shop.run_sql("insert into orders (id, product, pieces) values (6000, 1, 1)")
            .await?;
        job(shop, "3", sales).await?;
        let last = shop.store.find("example", "3").await?;
        assert_eq!(last.expect("it is there").counts.read, 1);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn what_is_marked_as_done_is_read_once() -> Result<()> {
    on_postgres(&block(TABLE_TO_TABLE, "sql", 0), async |shop| {
        shop.run_sql(ORDERS).await?;
        shop.run_sql("alter table orders add column done bool not null default false")
            .await?;
        let sales = async |cx| table_to_table::what_is_not_done_yet_2::sales(cx, &shop.store).await;
        job(shop, "1", sales).await?;
        let run = shop.store.find("example", "1").await?.expect("it is there");
        assert_eq!((run.counts.read, run.counts.written), (5_000, 5_000));
        assert!(
            shop.one::<bool>("select bool_and(done) from orders")
                .await?
        );
        Ok(())
    })
    .await
}

/// The statement with `on conflict` gives a row that is there another amount.
#[tokio::test]
async fn one_statement_inserts_and_changes() -> Result<()> {
    on_postgres(&block(TABLE_TO_TABLE, "sql", 0), async |shop| {
        shop.run_sql("insert into sale values (1, 5)").await?;
        let sql = sqlx::AssertSqlSafe(block(TABLE_TO_TABLE, "sql", 2));
        let sql = sqlx::query(sql).bind(vec![1_i64, 2]).bind(vec![7_i64, 8]);
        sql.execute(shop.store.pool()).await?;
        let sales = "select string_agg(order_id || ':' || amount, ' ' order by order_id) from sale";
        assert_eq!(shop.one::<String>(sales).await?, "1:7 2:8");
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_step_decides_by_what_another_one_has_found() -> Result<()> {
    on_postgres(&block(TABLE_TO_TABLE, "sql", 0), async |shop| {
        shop.run_sql(ORDERS).await?;
        shop.run_sql("create table problem (day date, missing bigint)")
            .await?;
        let of_day = async |cx| table_to_table::several_steps::job(cx, "2026-12-27").await;
        job(shop, "1", of_day).await?;
        // 2,880 half minutes of the day, without those after the last order.
        assert_eq!(shop.one::<i64>("select missing from problem").await?, 2_880);
        shop.run_sql("insert into sale select id, 1 from orders")
            .await?;
        job(shop, "2", of_day).await?;
        assert_eq!(shop.one::<i64>("select count(*) from problem").await?, 1);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_hundred_parts_have_each_order_once() -> Result<()> {
    on_postgres(&block(TABLE_TO_TABLE, "sql", 0), async |shop| {
        shop.run_sql(&block(TABLE_TO_TABLE, "sql", 1)).await?;
        shop.run_sql(ORDERS).await?;
        // The `id`s have large gaps, which is why the ranges go by the number of rows.
        shop.run_sql("update orders set id = id * 1000000 where id % 7 = 0")
            .await?;
        let sales = async |cx: Cx<PgTx>| {
            let take = sqlx::query("update orders set run = $1").bind(cx.run());
            take.execute(shop.store.pool()).await?;
            table_to_table::parts::job(cx, &shop.store).await
        };
        job(shop, "1", sales).await?;
        let wrong = wrong_sales("p.price * o.pieces", "true");
        assert_eq!(shop.one::<i64>(&wrong).await?, 0);
        let parts =
            "select count(*) = 100 and min(read) = 50 and max(read) = 50 from batchwright_part";
        assert!(shop.one::<bool>(parts).await?);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_step_that_reads_ahead_writes_the_same() -> Result<()> {
    on_postgres(&block(TABLE_TO_TABLE, "sql", 0), async |shop| {
        shop.run_sql(ORDERS).await?;
        let sales = async |cx| table_to_table::read_ahead::job(cx, &shop.store).await;
        job(shop, "1", sales).await?;
        assert_eq!(shop.one::<i64>(&wrong_sales("o.pieces", "true")).await?, 0);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn the_answers_of_a_service_are_kept() -> Result<()> {
    let tables = "create table invoice (id bigint primary key, customer text not null, amount bigint not null, receipt text);
        insert into invoice select id, 'customer ' || id, id from generate_series(1, 1000) id";
    on_postgres(tables, async |shop| {
        let send = async |cx| sending::keep_the_answer::job(cx, &shop.store).await;
        job(shop, "1", send).await?;
        let kept = "select bool_and(receipt = 'receipt of ' || id) from invoice";
        assert!(shop.one::<bool>(kept).await?);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn mails_are_written_down_before_they_go_out() -> Result<()> {
    let tables = block(SENDING, "sql", 0)
        + "create table invoice (id bigint primary key, address text not null, paid_at timestamptz, due date not null);
           insert into invoice
           select id, id || '@example.org', case when id % 2 = 0 then now() end, date '2026-12-01' + id % 40
           from generate_series(1, 200) id";
    on_postgres(&tables, async |shop| {
        let remind = async |cx| {
            sending::first_write_down_what_goes_out::remind(cx, &shop.store, "2026-12-27").await
        };
        job(shop, "1", remind).await?;
        let sent = "select (select count(*) from mail where sent_at is not null)
            = (select count(*) from invoice where paid_at is null and due < '2026-12-27')";
        assert!(shop.one::<bool>(sent).await?);
        assert!(shop.one::<i64>("select count(*) from mail").await? > 50);
        Ok(())
    })
    .await
}

/// How many connections a process with this store has at most, if it works on so many parts at the same time and each of them uses the
/// pool as much as it can.
async fn most_connections(shop: &Shop<Pg>, store: &Pg, at_once: usize) -> Result<i64> {
    shop.run_sql("truncate rows").await?;
    let work = async |cx: Cx<PgTx>| {
        let parts = cx.step("rows").parts(async || Ok((0..60).collect()));
        let each = async |part: Part<PgTx>, number: i64| {
            let write = async |tx: &mut PgTx| {
                let wait = || sqlx::query("select pg_sleep(0.05)").execute(store.pool());
                try_join(wait(), wait()).await?;
                let insert = sqlx::query("insert into rows values ($1)").bind(number);
                insert.execute(&mut **tx).await?;
                Ok(())
            };
            Ok(part.tx(write).await?)
        };
        parts.each(at_once, each).await?;
        Ok(())
    };
    let job = Job::new("example", at_once);
    let working = async {
        let report = job.run(store, work).await?;
        assert!(report.is_clean());
        Ok(())
    };
    let mut most = 0;
    let looking = async {
        while shop.one::<i64>("select count(*) from rows").await? < 60 {
            let sql = "select count(*) from pg_stat_activity where application_name = 'the_job'
                and datname = current_database()";
            most = shop.one::<i64>(sql).await?.max(most);
        }
        Ok::<_, batchwright::BoxError>(())
    };
    try_join(working, looking).await?;
    Ok(most)
}

/// The chapter about the settings counts the connections of a process: 24 with `connect`, and 13 with the store that it shows.
#[tokio::test]
async fn a_process_has_no_more_connections_than_the_page_says() -> Result<()> {
    on_postgres("create table rows (id bigint)", async |shop| {
        let address = format!("{}?application_name=the_job", shop.address);
        let small = settings::how_many_connections::connect(&address)?;
        let most = most_connections(shop, &small, 4).await?;
        assert!((10..=13).contains(&most), "{most}");
        // Its connections are closed when nobody has it any more, which takes a moment.
        small.pool().close().await;
        drop(small);
        let none =
            "select not exists (select from pg_stat_activity where application_name = 'the_job'
            and datname = current_database())";
        shop.until(none).await?;
        let usual = Pg::connect(&address).await?;
        let most = most_connections(shop, &usual, 20).await?;
        assert!((20..=24).contains(&most), "{most}");
        Ok(())
    })
    .await
}

/// The tables of 0.1.0 get another one. The role of the jobs has the rights for it, if the owner has said before what the page shows.
#[tokio::test]
async fn a_role_gets_the_rights_for_what_is_added() -> Result<()> {
    on_postgres("", async |shop| {
        let role = format!("{}_role", shop.name);
        let older = include_str!("../../batchwright/tests/tables-2.sql");
        let says = block(PRODUCTION, "sql", 0).replace("shop_batch", &role);
        assert!(says.contains(&role), "{says}");
        for (schema, says) in [("has_said_it", &*says), ("has_not", "")] {
            let begin = format!("create schema {schema}; set search_path to {schema}; {older}; {says}");
            let begin = begin.replace("in schema public", &format!("in schema {schema}"));
            shop.run_sql(&format!("create role {role}; {begin}; set search_path to default")).await?;
            shop.store.clone().schema(schema).prepare().await?;
            let may = format!("select has_table_privilege('{role}', '{schema}.batchwright_work', 'insert, update')");
            let may: bool = shop.one(&may).await?;
            shop.run_sql(&format!("drop owned by {role}; drop role {role}")).await?;
            assert_eq!(may, !says.is_empty(), "{schema}");
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_service_has_a_schema_of_its_own() -> Result<()> {
    on_postgres("", async |shop| {
        let store = running::several_services_with_one_database::connect(&shop.address).await?;
        store.prepare().await?;
        let nightly = Job::new("nightly", "1").run(&store, async |_| Ok(()));
        assert!(nightly.await?.is_clean());
        assert!(shop.store.find("nightly", "1").await?.is_none());
        assert_eq!(
            shop.one::<i64>("select count(*) from billing.batchwright_run")
                .await?,
            1
        );
        Ok(())
    })
    .await
}

/// The settings of this example have to go together, or the step is refused.
#[tokio::test]
async fn the_settings_of_the_guide_go_together() -> Result<()> {
    on_postgres("", async |shop| {
        let folder = folder("settings");
        fs::write(folder.join("orders.csv"), "id\n1\n2\n3\n")?;
        let file = folder.join("orders.csv").display().to_string();
        settings::top::start(&shop.store, "2026-12-27", &file).await?;
        let run = shop.store.find("prices", "2026-12-27").await?;
        assert_eq!(run.expect("it is there").counts.written, 3);
        Ok(())
    })
    .await
}

/// The function that finds out by itself which orders are there already, and the one with a savepoint for some of them.
#[tokio::test]
async fn a_writer_says_of_each_item_whether_it_was_written() -> Result<()> {
    let tables = "create table orders (id bigint primary key); insert into orders values (3), (7)";
    on_postgres(tables, async |shop| {
        let folder = folder("write-each");
        read_in(&folder);
        fs::write(file("orders.csv"), "id\n1\n2\n3\n4\n4\n5\n6\n7\n8\n")?;
        job(shop, "1", reading::write_each::example::job).await?;
        let run = shop.store.find("example", "1").await?.expect("it is there");
        assert_eq!((run.counts.written, run.counts.rejected), (6, 3));
        assert_eq!(shop.one::<i64>("select count(*) from orders").await?, 8);

        shop.run_sql(
            "drop table orders; create table customer (id bigint primary key); insert into customer values (1), (2);
             create table orders (id bigint primary key, customer bigint references customer)",
        )
        .await?;
        fs::write(file("orders.csv"), "id,customer\n1,1\n2,9\n3,2\n3,1\n4,1\n")?;
        job(shop, "2", reading::write_each_2::example::job).await?;
        assert_eq!(shop.one::<String>("select string_agg(id::text, ' ' order by id) from orders").await?, "1 3 4");
        Ok(())
    })
    .await
}

#[tokio::test]
async fn the_functions_of_the_module_do_what_they_say() -> Result<()> {
    let tables = "create table orders (id bigserial primary key, at timestamptz not null, text text, day date, amount bigint);
        insert into orders (at, text, day, amount)
        select now() + interval '1 hour' - n * interval '1 day', 'order ' || n, '2026-12-27'::date - n % 2, n from generate_series(1, 730) n";
    on_postgres(tables, async |shop| {
        // The example at the top deletes what is older than a year, in a run with a key of its own.
        postgres::module::start().await?;
        let old = "select count(*) from orders where at < now() - interval '1 year'";
        assert_eq!(shop.one::<i64>(old).await?, 0);
        postgres::prepare::example().await?;
        postgres::schema::example().await?;
        assert!(
            shop.one::<bool>("select to_regclass('batch.batchwright_run') is not null")
                .await?
        );

        let left: i64 = shop.one("select count(*) from orders").await?;
        let read = async |cx: Cx<PgTx>| {
            let pages = postgres::pool_options::job(shop.store.pool().clone());
            let pages = cx.step("pages").read(pages).chunks(100);
            let pages = pages.write(async |_, _| Ok(())).await?;
            let rows = postgres_rows::rows_2::all(&shop.store, "orders");
            let rows = cx
                .step("rows")
                .read(rows)
                .write(async |_, _| Ok(()))
                .await?;
            Ok((pages.written, rows.written))
        };
        let large: i64 = shop
            .one("select count(*) from orders where amount > 100")
            .await?;
        assert_eq!(job(shop, "1", read).await?, (left as u64, large as u64));

        let of_day = async |cx| postgres_rows::rows::job(cx, &shop.store, "2026-12-27").await;
        job(shop, "2", of_day).await?;
        let of_day: i64 = shop
            .one("select count(*) from orders where day = '2026-12-27'")
            .await?;
        let run = shop.store.find("example", "2").await?.expect("it is there");
        assert_eq!(run.counts.read, of_day as u64);
        let day: String = shop.one("select (current_date - 3)::text").await?;
        job(shop, "3", async |cx| {
            postgres_rows::rows_3::job(cx, &shop.store, &day).await
        })
        .await?;
        let run = shop.store.find("example", "3").await?.expect("it is there");
        assert_eq!(run.counts.read, 1);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn items_with_a_savepoint_are_written_one_by_one() -> Result<()> {
    let tables = "create table orders (id bigint primary key, amount bigint check (amount > 0))";
    on_postgres(tables, async |shop| {
        let folder = folder("postgres-each");
        read_in(&folder);
        let rows = (1..=1_000).map(|id| format!("{id},{}\n", if id % 300 == 0 { 0 } else { id }));
        fs::write(
            file("orders.csv"),
            "id,amount\n".to_owned() + &rows.collect::<String>(),
        )?;
        job(shop, "1", postgres_each::each::job).await?;
        let run = shop.store.find("example", "1").await?.expect("it is there");
        assert_eq!((run.counts.written, run.counts.rejected), (997, 3));
        assert_eq!(shop.one::<i64>("select count(*) from orders").await?, 997);
        Ok(())
    })
    .await
}
