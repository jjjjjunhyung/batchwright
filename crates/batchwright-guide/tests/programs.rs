//! The whole programs of the README and the guide: started, killed and started again, as the pages say it.
//!
//! `BATCHWRIGHT_PG`, `BATCHWRIGHT_MYSQL`, `BATCHWRIGHT_MARIADB` and `BATCHWRIGHT_MONGODB` are the addresses of servers on which the tests
//! make databases of their own. Without one of them its tests are skipped.

mod shop;

use batchwright::operate::operate_into;
use batchwright::postgres::Pg;
use batchwright::store::Store;
use batchwright::{Result, mongodb::Mongo};
use mongodb::bson::{Document, doc};
use shop::{
    Shop, assert_logs, assert_words, block, folder, on_mongodb, on_mysql, on_postgres, read, sh,
    without_numbers, words,
};
use sqlx::AssertSqlSafe;
use std::fs::{self, File};
use std::path::Path;
use std::process::{Child, Command};
use std::time::Duration;
use tokio::time::sleep;

const README: &str = include_str!("../../../README.md");
const FIRST_JOB: &str = include_str!("../../batchwright/src/guide/first_job.md");
const TABLE_TO_TABLE: &str = include_str!("../../batchwright/src/guide/table_to_table.md");
const RUNNING: &str = include_str!("../../batchwright/src/guide/running.md");
const FROM_SPRING_BATCH: &str = include_str!("../../batchwright/src/guide/from_spring_batch.md");

/// What Ctrl-C does.
fn interrupt(child: &Child) -> std::io::Result<()> {
    let id = child.id().to_string();
    Command::new("kill").args(["-INT", &id]).status().map(drop)
}

/// The first chapter of the guide, with fewer orders in the file. Nobody waits here until a lease is over.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_first_job_goes_on_after_a_kill() -> Result<()> {
    on_postgres(&block(FIRST_JOB, "sql", 0), async |shop| {
        let folder = folder("first-job");
        let file = block(FIRST_JOB, "sh", 2);
        assert!(file.contains("2000000"), "{file}");
        sh(&folder, &file.replace("2000000", "300000"));

        // Killed in the middle. All rows of the chunks that were saved are there, except for the broken one.
        let (program, log) = ("first_job::the_program", folder.join("1.log"));
        let mut first = shop.program(program, &folder, &["2026-12-27"]);
        let mut first = first.stdout(File::create(&log)?).spawn()?;
        shop.until("select count(*) > 20000 from orders").await?;
        first.kill()?;
        first.wait()?;
        let look = AssertSqlSafe(block(FIRST_JOB, "sql", 1));
        let look = sqlx::query_as(look).fetch_one(shop.store.pool());
        let (count, last): (i64, i64) = look.await?;
        assert_eq!((count, last % 1000), (last - 1, 0));
        assert!(last < 300_000, "it was done before it was killed");

        // The next one waits for the dead one, and goes on behind it.
        let log = folder.join("2.log");
        let mut second = shop.program(program, &folder, &["2026-12-27"]);
        let mut second = second.stdout(File::create(&log)?).spawn()?;
        while !read(&log).contains("waits for another process") {
            assert_eq!(second.try_wait()?, None, "{}", read(&log));
            sleep(Duration::from_millis(20)).await;
        }
        shop.let_leases_run_out().await?;
        let ended = second.wait()?;
        let said = read(&log);
        assert_eq!(ended.code(), Some(0), "{said}");
        assert_logs(&said, &block(FIRST_JOB, "text", 1));
        assert!(
            said.contains(&format!("{{\"line\":{},", last + 1)),
            "{said}"
        );
        let (_, report) = said.rsplit_once("\nrun 1 is ").expect("a report");
        let printed = block(FIRST_JOB, "text", 2);
        let (_, printed) = printed.split_once("run 1 is ").expect("a report");
        assert_eq!(without_numbers(report), without_numbers(printed));
        let all = "select count(*) = 299999 and count(distinct id) = 299999 from orders";
        assert!(
            shop.one::<bool>(all).await?,
            "some are missing or there twice"
        );

        // The third one has nothing to do, and still knows the total.
        let third = shop.run(program, &folder, &["2026-12-27"]);
        assert!(
            third.out.contains("the run was completed before"),
            "{third}"
        );
        let total: i64 = shop.one("select sum(amount)::bigint from orders").await?;
        assert!(
            third.out.ends_with(&format!("\ntotal: {total}\n")),
            "{third}"
        );
        assert_eq!(shop.one::<i64>("select count(*) from totals").await?, 1);

        // The program that can also be asked what has happened.
        let program = "first_job::see_what_has_happened";
        let show = shop.run(program, &folder, &["batch", "show", "import-orders"]);
        assert_eq!(show.code, Some(0), "{show}");
        // Where the time of a start went depends on the computer.
        let printed = block(FIRST_JOB, "text", 4);
        let (printed, starts) = printed.split_once("Starts, ").expect("there are some");
        assert_words(&show.out, printed);
        for words in [
            "the last one first",
            "completed after",
            "vanished",
            "in its function",
        ] {
            assert!(
                starts.contains(words) && show.out.contains(words),
                "{words}: {show}"
            );
        }
        let rejects = ["batch", "rejects", "import-orders", "2026-12-27"];
        let rejects = shop.run(program, &folder, &rejects);
        let printed = block(FIRST_JOB, "text", 5);
        assert_eq!(without_numbers(&rejects.out), without_numbers(&printed));
        Ok(())
    })
    .await
}

/// The same chapter says that nobody waits after Ctrl-C.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_job_that_was_asked_to_stop_goes_on_at_once() -> Result<()> {
    on_postgres(&block(FIRST_JOB, "sql", 0), async |shop| {
        let folder = folder("stopped");
        let file = block(FIRST_JOB, "sh", 2);
        sh(&folder, &file.replace("2000000", "300000"));
        let program = "first_job::see_what_has_happened";
        let (log, errors) = (folder.join("1.log"), folder.join("1.err"));
        let mut first = shop.program(program, &folder, &["2026-12-27"]);
        let first = first
            .stdout(File::create(&log)?)
            .stderr(File::create(&errors)?);
        let mut first = first.spawn()?;
        shop.until("select count(*) > 20000 from orders").await?;
        interrupt(&first)?;
        assert_eq!(first.wait()?.code(), Some(75), "{}", read(&log));
        let printed = block(FIRST_JOB, "text", 6);
        let (printed, error) = printed.rsplit_once("\nthe start ").expect("an error");
        assert_logs(&read(&log), printed);
        assert_eq!(read(&errors), format!("the start {error}"));

        let second = shop.run(program, &folder, &["2026-12-27"]);
        assert_eq!(second.code, Some(0), "{second}");
        assert!(
            !second.out.contains("waits for another process"),
            "{second}"
        );
        let all = "select count(*) = 299999 and count(distinct id) = 299999 from orders";
        assert!(
            shop.one::<bool>(all).await?,
            "some are missing or there twice"
        );
        Ok(())
    })
    .await
}

/// The program at the top of the README, which is also the one at the top of the documentation.
#[tokio::test]
async fn the_first_thing_that_a_reader_sees_works() -> Result<()> {
    for program in ["readme::batchwright", "start::module"] {
        on_postgres(&block(README, "sql", 0), async |shop| {
            let folder = folder(&program.replace("::", "-"));
            fs::write(folder.join("orders.csv"), orders(2_500, &[17, 1_800]))?;
            for starts in 1..=2 {
                let said = shop.run(program, &folder, &[]);
                let look = "some rows were set aside, and somebody has to look at them\n";
                assert_eq!((said.code, &*said.errors), (Some(0), look));
                let report = "2,500 read, 2,498 written, 2 set aside";
                assert!(said.out.contains(report), "start {starts}: {said}");
            }
            let sums =
                "select count(*) = 2498 and sum(amount) = (select amount from totals) from orders";
            assert!(shop.one::<bool>(sums).await?);
            assert_eq!(shop.one::<i64>("select count(*) from totals").await?, 1);
            Ok(())
        })
        .await?;
    }
    Ok(())
}

/// What the README and the chapter about running a job show of a run that has failed in the night.
#[tokio::test]
async fn a_run_that_has_failed_looks_like_on_the_pages() -> Result<()> {
    // Two bad orders are allowed, and then there is no table for the sum. Eleven are too many.
    let nights = [
        (README, vec![17, 1_800], "drop table totals"),
        (RUNNING, (1..=11).map(|n| n * 100).collect(), ""),
    ];
    for (page, broken, before) in nights {
        on_postgres(&block(README, "sql", 0), async |shop| {
            let folder = folder("morning");
            fs::write(folder.join("orders.csv"), orders(2_500, &broken))?;
            shop.run_sql(before).await?;
            let night = shop.run("readme::batchwright", &folder, &[]);
            assert_eq!(night.code, Some(1), "{night}");
            let (mut out, mut errors) = (vec![], vec![]);
            let show = vec!["show".into(), "import-orders".into()];
            let code = operate_into(&shop.store, show, &mut out, &mut errors).await;
            assert_eq!((code, &*errors), (0, &[][..]));
            let printed = block(page, "text", 0);
            let printed = printed.trim_start_matches("$ batchwright show import-orders");
            let (out, printed) = (words(&String::from_utf8(out)?), words(printed));
            // The page leaves out what comes behind that.
            assert_eq!(out[..printed.len().min(out.len())], printed);
            Ok(())
        })
        .await?;
    }
    Ok(())
}

/// A file for these programs. The amounts of some orders are no numbers.
fn orders(count: u32, broken: &[u32]) -> String {
    let orders = (1..=count).map(|id| match broken.contains(&id) {
        true => format!("{id},a lot\n"),
        false => format!("{id},{}\n", id % 500),
    });
    "id,amount\n".to_owned() + &orders.collect::<String>()
}

/// The program of the chapter about tables. Two orders can have the same time, and some have a product that is not there.
#[tokio::test]
async fn every_order_of_the_day_becomes_a_sale() -> Result<()> {
    on_postgres(&block(TABLE_TO_TABLE, "sql", 0), async |shop| {
        shop.run_sql(
            "insert into product select id, id * 10 from generate_series(1, 50) id;
             insert into orders (id, placed_at, product, pieces)
             select id, timestamptz '2026-12-26 23:00Z' + id / 20 * interval '20 seconds', 1 + id % 50, 1 + id % 3
             from generate_series(1, 100000) id;
             update orders set product = 99 where id in (20000, 30000)",
        )
        .await?;
        let said = shop.run("table_to_table::the_job", Path::new("."), &["2026-12-27"]);
        assert_eq!(said.code, Some(0), "{said}");
        assert!(said.out.contains("2 set aside"), "{said}");
        let wrong: i64 = shop
            .one(
                "select count(*) from sale s full join (
                     select o.id, p.price * o.pieces as amount from orders o join product p on p.id = o.product
                     where placed_at >= '2026-12-27Z' and placed_at < '2026-12-28Z'
                 ) o on o.id = s.order_id
                 where s.amount is distinct from o.amount",
            )
            .await?;
        let count: i64 = shop.one("select count(*) from sale").await?;
        assert_eq!((wrong, count), (0, 86_398), "{said}");
        let rejects = shop.store.runs(&batchwright::store::RunQuery::new()).await?;
        let rejects = shop.store.rejects(rejects[0].run, 0, 10).await?;
        assert!(rejects[0].reason.contains("there is no product 99"));
        Ok(())
    })
    .await
}

/// The program for every night makes up for the last seven days, and a day that fails is in nobody's way.
#[tokio::test]
async fn each_night_makes_up_for_those_before() -> Result<()> {
    let tables = "create table orders (id bigserial primary key, day date not null);
         create table total (day date primary key, orders bigint check (orders <> 3));
         insert into orders (day) select current_date - n from generate_series(1, 7) n, generate_series(1, n)";
    on_postgres(tables, async |shop| {
        let (here, program) = (Path::new("."), "running::a_program_for_every_night");
        assert_eq!(shop.run(program, here, &["batch", "prepare"]).code, Some(0));
        // The day with three orders fails, because its total is refused.
        let night = shop.run(program, here, &[]);
        assert_eq!(night.code, Some(1), "{night}");
        let day: String = shop.one("select (current_date - 3)::text").await?;
        assert!(
            night
                .errors
                .starts_with(&format!("{day}: step `total` failed")),
            "{night}"
        );
        let days = "select array_agg(orders order by orders) = '{1,2,4,5,6,7}' from total";
        assert!(shop.one::<bool>(days).await?, "{night}");
        let show = shop.run(program, here, &["batch", "show", "import-orders", &day]);
        let (stands, why) = show.out.split_once("\n\nWhy\n").expect("a reason");
        let failed = format!("import-orders {day}: failed ");
        assert!(stands.starts_with(&failed) && why.starts_with("  Something went wrong"), "{show}");

        // The alarm of the page hears of it once nobody has worked on it for an hour.
        let alarm = block(RUNNING, "sh", 1);
        let alarm: Vec<_> = alarm.split_whitespace().skip(1).collect();
        let check = shop.run(program, here, &alarm);
        assert_eq!(
            (check.code, &*check.out),
            (Some(0), "all is well\n"),
            "{check}"
        );
        shop.run_sql(
            "update batchwright_run set created_at = created_at - interval '2 hours', ended_at = ended_at - interval '2 hours';
             update batchwright_start set seen_at = seen_at - interval '2 hours', ended_at = ended_at - interval '2 hours'",
        )
        .await?;
        let check = shop.run(program, here, &alarm);
        let idle = format!("idle: nobody works on import-orders {day}");
        assert!(
            check.code == Some(2) && check.out.starts_with(&idle),
            "{check}"
        );

        shop.run_sql("alter table total drop constraint total_orders_check")
            .await?;
        let night = shop.run(program, here, &[]);
        assert_eq!(night.code, Some(0), "{night}");
        assert_eq!(shop.one::<i64>("select count(*) from total").await?, 7);

        // Old runs go away only if somebody is sure.
        shop.run_sql("update batchwright_run set ended_at = ended_at - interval '91 days'")
            .await?;
        let (mut left, delete) = (vec![], block(RUNNING, "sh", 2));
        for line in delete.lines() {
            let line = line.split('#').next().unwrap_or(line);
            let args: Vec<_> = line.split_whitespace().skip(1).collect();
            shop.run(program, here, &args);
            left.push(
                shop.one::<i64>("select count(*) from batchwright_run")
                    .await?,
            );
        }
        assert_eq!(left, [7, 0]);
        Ok(())
    })
    .await
}

/// The job in the chapter for those who know Spring Batch: a step that skips, the decider behind it, and the step with partitions.
#[tokio::test]
async fn the_job_from_spring_batch_does_the_same_here() -> Result<()> {
    on_postgres(&block(FROM_SPRING_BATCH, "sql", 0), async |shop| {
        let products = "insert into product select id, id * 10 from generate_series(1, 20) id";
        shop.run_sql(products).await?;
        let folder = folder("spring-batch");
        let program = "from_spring_batch::the_same_job_here";
        // Two bad lines on the first day: a product that is not there, and no number. None on the second one.
        for (day, broken) in [("2026-12-27", true), ("2026-12-28", false)] {
            let first = if broken { 1 } else { 10_001 };
            let lines = (first..first + 3_000).map(|id| match id {
                100 => format!("{id},21,1\n"),
                200 => format!("{id},many,1\n"),
                id => format!("{id},{},{}\n", 1 + id % 20, 1 + id % 4),
            });
            let file = "id,product,pieces\n".to_owned() + &lines.collect::<String>();
            fs::write(folder.join(format!("orders-{day}.csv")), file)?;
            let said = shop.run(program, &folder, &[day]);
            assert_eq!(said.code, Some(0), "{said}");
            let complaint = format!("select count(*) from complaint where sold_on = '{day}'");
            assert_eq!(
                shop.one::<i64>(&complaint).await?,
                i64::from(broken),
                "{said}"
            );
        }
        assert_eq!(shop.one::<i64>("select count(*) from sale").await?, 5_998);
        let wrong = "select count(*) from sale full join booking on sale.id = booking.sale
            where sale.amount is distinct from booking.amount";
        assert_eq!(shop.one::<i64>(wrong).await?, 0);
        let parts = "select count(*) from batchwright_part where step = 'book'";
        assert_eq!(shop.one::<i64>(parts).await?, 16);
        Ok(())
    })
    .await
}

/// A job in a file of its own, which the guide names for each database. It is asked to stop in the middle, and goes on at once.
async fn is_stopped_and_goes_on<S>(
    shop: &Shop<S>,
    program: &str,
    count: impl AsyncFn() -> Result<i64>,
) -> Result<()> {
    let folder = folder(&format!("{program}-{}", shop.name));
    fs::write(folder.join("orders.csv"), orders(100_000, &[17]))?;
    let (program, args) = (format!("{program}::program"), ["orders.csv", "2026-12-27"]);
    let mut first = shop.program(&program, &folder, &args).spawn()?;
    while count().await? < 5_000 {
        assert_eq!(first.try_wait()?, None);
        sleep(Duration::from_millis(5)).await;
    }
    interrupt(&first)?;
    assert_eq!(first.wait()?.code(), Some(75));
    let between = count().await?;
    assert!(between % 1000 == 999 && between < 99_999, "{between}");
    let second = shop.run(&program, &folder, &args);
    assert_eq!(second.code, Some(0), "{second}");
    let sum: u64 = (1..=100_000)
        .filter(|id| *id != 17)
        .map(|id| id % 500)
        .sum();
    assert!(
        second.out.starts_with(&format!("total {sum}\n")),
        "{second}"
    );
    assert_eq!(count().await?, 99_999);
    Ok(())
}

#[tokio::test]
async fn the_same_job_goes_on_in_each_database() -> Result<()> {
    let tables = "create table orders (id bigint primary key, amount bigint not null);
         create table totals (amount bigint not null);";
    on_postgres(tables, async |shop| {
        let count = async || shop.one("select count(*) from orders").await;
        is_stopped_and_goes_on(shop, "import_postgres", count).await
    })
    .await?;
    on_mysql(tables, async |shop| {
        let count = async || {
            let count = sqlx::query_scalar("select count(*) from orders");
            Ok(count.fetch_one(shop.store.pool()).await?)
        };
        is_stopped_and_goes_on(shop, "import_mysql", count).await
    })
    .await?;
    on_mongodb(&[], async |shop: &Shop<Mongo>| {
        let database = shop.store.client().database(&shop.name);
        let orders = database.collection::<Document>("orders");
        let count = async || Ok(orders.count_documents(doc! {}).await?.try_into()?);
        is_stopped_and_goes_on(shop, "import_mongodb", count).await
    })
    .await
}

/// The commands at the top of the program, one after the other, each as it stands there.
#[tokio::test]
async fn the_commands_of_a_program_do_what_its_comments_say() -> Result<()> {
    const PROGRAM: &str = include_str!("../../batchwright/examples/operate_postgres.rs");
    on_postgres("", async |shop: &Shop<Pg>| {
        let folder = folder("operate");
        let shown = PROGRAM.lines().filter_map(|line| line.strip_prefix("//! "));
        // Behind each of them stands what it does.
        let commands = shown.filter(|line| line.contains("shop ") && line.contains(" # "));
        let ends = [
            (0, "the tables have all that this version needs"),
            (1, "there is no file `prices.csv`"),
            (0, "start the job again with this key"),
            (0, "run 1 is completed"),
            (0, "import  2026-12-27  completed"),
            (0, "all is well"),
            (0, "drop-step"),
        ];
        assert_eq!(commands.clone().count(), ends.len());
        for (command, (code, says)) in commands.zip(ends) {
            let program = shop.program("operate_postgres::program", &folder, &[]);
            let mut shell = Command::new("sh");
            let shop = program.get_program().display();
            shell
                .arg("-c")
                .arg(format!("shop() {{ '{shop}' \"$@\"; }}\n{command}"));
            let variables = program
                .get_envs()
                .filter_map(|(name, to)| Some((name, to?)));
            let output = shell.current_dir(&folder).envs(variables).output()?;
            let out = String::from_utf8(output.stdout)? + &String::from_utf8(output.stderr)?;
            assert_eq!(output.status.code(), Some(code), "{command}: {out}");
            assert!(out.contains(says), "{command}: {out}");
        }
        Ok(())
    })
    .await
}
