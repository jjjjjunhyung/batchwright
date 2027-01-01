//! `postgres::rows`, whose order the engine writes itself: R35 of docs/rules.md, and R27 for `pages` on a real table.
//!
//! `BATCHWRIGHT_PG` is the address of a server on which the tests make databases of their own.

use batchwright::postgres::{Pg, PgTx, RowKey, Rows, rows};
use batchwright::{Cx, Error, ErrorKind, Job, Part, Reader, Result, Source, pages};
use batchwright_testkit::conformance::{new_name, server};
use futures_util::FutureExt;
use futures_util::future::join;
use serde_json::{Value, json};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions, PgRow};
use sqlx::{AssertSqlSafe, FromRow, PgPool};
use std::cell::Cell;
use std::panic::{AssertUnwindSafe, resume_unwind};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;
use tokio::time::timeout;

/// A database of its own, in which a test copies rows from one table to another one.
struct Db {
    options: PgConnectOptions,
    pool: PgPool,
    store: Pg,
    runs: AtomicU64,
}

/// Runs a test in a database of its own. Without a server it is skipped.
fn run(test: impl AsyncFnOnce(&Db)) {
    let Some(address) = server("BATCHWRIGHT_PG") else {
        return;
    };
    let runtime = tokio::runtime::Builder::new_multi_thread();
    let runtime = { runtime }.worker_threads(2).enable_all().build().unwrap();
    runtime.block_on(async {
        let options: PgConnectOptions = address.parse().expect("not an address");
        let few = PgPoolOptions::new().max_connections(1);
        let server = few.connect_with(options.clone()).await.expect("no server");
        let name = new_name();
        let create = AssertSqlSafe(format!("create database {name}"));
        sqlx::query(create).execute(&server).await.unwrap();
        let options = options.database(&name);
        let pool = PgPoolOptions::new().max_connections(8);
        let pool = pool.connect_lazy_with(options.clone());
        let store = Pg::new(pool.clone());
        store.prepare().await.unwrap();
        let db = Db {
            options,
            pool,
            store,
            runs: AtomicU64::new(0),
        };
        let table = "create table copied (n bigserial primary key, run text, id bigint)";
        db.run(table).await;
        let tested = timeout(Duration::from_secs(100), test(&db));
        let tested = AssertUnwindSafe(tested).catch_unwind().await;
        db.pool.close().await;
        let drop = AssertSqlSafe(format!("drop database {name} with (force)"));
        sqlx::query(drop).execute(&server).await.unwrap();
        match tested {
            Ok(tested) => tested.expect("it did not come to its end"),
            Err(panic) => resume_unwind(panic),
        }
    });
}

impl Db {
    async fn run(&self, sql: &str) {
        let done = sqlx::raw_sql(AssertSqlSafe(sql)).execute(&self.pool).await;
        done.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    async fn ids(&self, sql: &str) -> Vec<i64> {
        let ids = sqlx::query_scalar(AssertSqlSafe(sql)).fetch_all(&self.pool);
        ids.await.unwrap_or_else(|e| panic!("{sql}: {e}"))
    }

    /// A key for a run that nobody has had.
    fn new_run(&self) -> String {
        format!("run {}", self.runs.fetch_add(1, Relaxed))
    }

    /// What a run has copied, in this order.
    async fn copied(&self, run: &str) -> Vec<i64> {
        let sql = "select id from copied where run = $1 order by n";
        let ids = sqlx::query_scalar(sql).bind(run).fetch_all(&self.pool);
        ids.await.unwrap()
    }

    /// One start that copies the rows, and dies with the chunk of this number if there is one.
    async fn copy<S>(
        &self,
        run: &str,
        source: S,
        chunk: usize,
        dies: Option<u32>,
    ) -> Result<(), Error>
    where
        S: Source<Item = Id>,
    {
        let chunks = Cell::new(0);
        let work = async |cx: Cx<PgTx>| {
            let write = async |tx: &mut PgTx, ids: &[Id]| {
                chunks.set(chunks.get() + 1);
                if Some(chunks.get()) == dies {
                    return Err("it dies".into());
                }
                let ids: Vec<i64> = ids.iter().map(|id| id.0).collect();
                let sql = "insert into copied (run, id) select $1, id from unnest($2::bigint[]) id";
                sqlx::query(sql)
                    .bind(run)
                    .bind(ids)
                    .execute(&mut **tx)
                    .await?;
                Ok(())
            };
            let rows = cx.step("copy").read(source).chunks(chunk);
            rows.write(write).await?;
            Ok(())
        };
        let job = Job::new("copy", run).patience(Duration::from_secs(10));
        job.run(&self.store, work).await.map(drop)
    }
}

/// A row of which only the number counts.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Id(i64);

impl FromRow<'_, PgRow> for Id {
    fn from_row(row: &PgRow) -> Result<Self, sqlx::Error> {
        sqlx::Row::try_get(row, "id").map(Id)
    }
}

/// A table with 60 rows, which were written in another order than that of any key.
const MANY: &str = r#"
    create type mood as enum ('sad', 'fine', 'glad');
    create domain hour as timestamptz;
    create table many as select id, id::int as small, (id - 30)::bigint * 4000000000 as large,
        (case when id % 2 = 0 then 'word ' else 'Word ' end || chr(96 + (id % 26)::int) || id) collate "en-x-icu" as word,
        (case when id % 2 = 0 then 'word ' else 'Word ' end || id) collate "C" as plain,
        ('word ' || id)::varchar(40) as short, lpad(id::text, 4)::char(9) as padded,
        md5(id::text)::uuid as uid, 'x' || chr(7 + id::int) || E'\\''"' as odd,
        timestamptz '2026-02-03 04:05:06.789012+09' + id * interval '40 days 1 hour' as at,
        timestamp '2026-02-03 04:05:06' + id * interval '40 days' as local,
        (timestamptz '2026-02-03 04:05:06+00' + id * interval '40 days') :: hour as hour,
        date '2026-02-03' + id::int * 3 as day, id / 7::numeric as price, id / 7::float8 as part, id / 7::real as less,
        id * interval '7 hours' as since, decode(lpad(to_hex(id), 4, '0'), 'hex') as bytes,
        (array['sad', 'fine', 'glad'])[1 + id % 3]::mood as mood, id % 7 as seventh, id % 2 = 0 as is_even,
        id as "Of ""it"" all", array[id % 5, id] as list
    from generate_series(1::bigint, 60) id order by md5(id::text || 'x')"#;

/// Each start dies somewhere, and the next one goes on behind what it has saved. The rows come in the order of the database.
#[test]
fn r35_every_row_is_read_once_whatever_its_key_is() {
    run(async |db: &Db| {
        db.run(MANY).await;
        for keys in [
            &["id"][..],
            &["small"],
            &["large"],
            &["word"],
            &["plain"],
            &["short"],
            &["padded"],
            &["uid"],
            &["odd"],
            &["at"],
            &["local"],
            &["hour"],
            &["day"],
            &["price"],
            &["part"],
            &["less"],
            &["since"],
            &["bytes"],
            &["Of \"it\" all"],
            &["list"],
            &["mood", "id"],
            &["seventh", "small"],
            &["is_even", "seventh", "word"],
            &["seventh", "at", "uid"],
        ] {
            let order: Vec<_> = keys
                .iter()
                .map(|key| format!("\"{}\"", key.replace('"', "\"\"")))
                .collect();
            let right = format!("select id from many order by {}", order.join(", "));
            let right = db.ids(&right).await;
            for (page, chunk) in [
                (1, 7),
                (4, 4),
                (7, 10),
                (59, 9),
                (60, 11),
                (61, 60),
                (1000, 13),
            ] {
                let what = format!("{keys:?}, pages of {page}, chunks of {chunk}");
                let source = || {
                    let rows = rows(&db.store, "select * from many").page(page);
                    keys.iter().fold(rows, |rows, key| rows.key(*key))
                };
                let run = db.new_run();
                for dies in [2, 3] {
                    let end = db.copy(&run, source(), chunk, Some(dies)).await;
                    if end.is_ok() {
                        break;
                    }
                }
                let end = db.copy(&run, source(), chunk, None).await;
                end.unwrap_or_else(|e| panic!("{what}: {e:?}"));
                assert_eq!(db.copied(&run).await, right, "{what}");
            }
        }
    });
}

/// The first start writes a day as `03/02/2026`, and the second one would read that as the 2nd of March.
#[test]
fn r35_the_settings_of_a_session_change_nothing_about_where_reading_goes_on() {
    run(async |db: &Db| {
        db.run(MANY).await;
        // The driver sets both when it connects, so this comes after it.
        let store = |zone: &str, style: &str| {
            let set = format!("set timezone = '{zone}'; set datestyle = '{style}'");
            let pool = PgPoolOptions::new().after_connect(move |connection, _| {
                let set = AssertSqlSafe(set.clone());
                Box::pin(async move { sqlx::raw_sql(set).execute(connection).await.map(drop) })
            });
            Pg::new(pool.connect_lazy_with(db.options.clone()))
        };
        let first = store("Asia/Seoul", "SQL,DMY");
        let second = store("America/New_York", "SQL,MDY");
        let third = store("Europe/Berlin", "German,YMD");
        for key in ["at", "local", "hour", "day"] {
            let right = db.ids(&format!("select id from many order by {key}")).await;
            let source = |store: &Pg| rows(store, "select * from many").key(key).page(3);
            let run = db.new_run();
            for (store, dies) in [(&first, Some(3)), (&second, Some(4)), (&third, None)] {
                let end = db.copy(&run, source(store), 5, dies).await;
                assert_eq!(end.is_err(), dies.is_some(), "{key}: {end:?}");
            }
            assert_eq!(db.copied(&run).await, right, "{key}");
        }
    });
}

/// Ends three starts of a run with the same error, and returns it. Nothing but these rows is copied.
async fn always_fails(
    db: &Db,
    source: impl Fn() -> Rows<Id>,
    chunk: usize,
    copied: &[i64],
) -> String {
    let run = db.new_run();
    let mut said: Option<String> = None;
    for start in 1..=3 {
        let error = db.copy(&run, source(), chunk, None).await;
        let error = error.expect_err("it is no mistake");
        let text = format!("{error:?}");
        assert_eq!(error.kind(), ErrorKind::Misuse, "{text}");
        assert_eq!(*said.get_or_insert(text.clone()), text, "start {start}");
        assert_eq!(db.copied(&run).await, copied, "start {start}: {text}");
    }
    said.unwrap()
}

/// They can be next to each other in a page, or on both sides of a border.
#[test]
fn r35_two_rows_with_the_same_key_end_every_start() {
    run(async |db: &Db| {
        db.run("create table twins as select id, id as at from generate_series(1, 20::bigint) id")
            .await;
        db.run("insert into twins values (100, 8)").await;
        for page in 1..=9 {
            let source = || rows(&db.store, "select * from twins").key("at").page(page);
            // Every page that has both of them is not used at all.
            let whole_pages = (1..=8).rev().find(|n| n % i64::from(page) == 0);
            let before = whole_pages
                .filter(|n| *n < 8)
                .unwrap_or(8 - i64::from(page));
            let before: Vec<_> = (1..=before.max(0)).collect();
            let said = always_fails(db, source, 3, &before).await;
            assert!(
                said.contains("two rows have the same key `at`, which is 8"),
                "{said}"
            );
        }
        // With one more key they are not the same any more.
        let source = rows(&db.store, "select * from twins")
            .key("at")
            .key("id")
            .page(3);
        let run = db.new_run();
        db.copy(&run, source, 3, None).await.unwrap();
        let copied = db.copied(&run).await;
        assert_eq!(copied, db.ids("select id from twins order by at, id").await);
        assert_eq!(copied[7..9], [8, 100]);
    });
}

/// 1.0 and 1.00 are two texts, and so are `a` and `A`. The database says whether they are the same.
#[test]
fn r35_the_database_says_which_keys_are_the_same() {
    run(async |db: &Db| {
        db.run(
            "create collation any_case (provider = icu, locale = 'und-u-ks-level2', deterministic = false);
             create table twins (id bigint, price numeric, name text collate any_case, half float8);
             insert into twins values (1, 0.5, 'x', -1), (2, 1.0, 'a', -0.0), (3, 1.00, 'A', 0), (4, 2, 'b', 1)",
        )
        .await;
        for (key, before) in [("price", vec![1]), ("half", vec![1]), ("name", vec![])] {
            let source = || rows(&db.store, "select * from twins").key(key).page(1);
            let said = always_fails(db, source, 1, &before).await;
            assert!(said.contains("two rows have the same key"), "{said}");
        }
    });
}

/// It would be on no page. This is found before the first row is used, also if the last page would show it.
#[test]
fn r35_a_row_without_a_key_ends_every_start() {
    run(async |db: &Db| {
        db.run(
            "create table gaps (id bigint, a int, b text);
             insert into gaps select i, i / 3, 'b' || i from generate_series(1, 20) i",
        )
        .await;
        let all = "select * from gaps";
        for (gap, keys) in [
            ("(100, null, 'b')", &["a", "b"][..]),
            ("(100, 1, null)", &["a", "b"]),
            ("(100, 50, null)", &["b"]),
            ("(null, 50, 'c')", &["id"]),
        ] {
            db.run(&format!("insert into gaps values {gap}")).await;
            let source = || {
                let rows = rows(&db.store, all).page(4);
                keys.iter().fold(rows, |rows, key| rows.key(*key))
            };
            let said = always_fails(db, source, 3, &[]).await;
            assert!(said.contains("a row without a value in its key"), "{said}");
            assert!(said.contains(&keys.join(", ")), "{said}");
            // The query can leave it out.
            let run = db.new_run();
            let some =
                "select * from gaps where a is not null and b is not null and id is not null";
            let source = rows(&db.store, some).key("a").key("b").page(4);
            db.copy(&run, source, 3, None).await.unwrap();
            assert_eq!(db.copied(&run).await.len(), 20);
            db.run("delete from gaps where id is null or id > 20").await;
        }
    });
}

/// It happens while the first pages are read. The query for the next page passes over such a row, so the end is not reached.
#[test]
fn r35_a_row_that_loses_its_key_meanwhile_is_not_passed_over() {
    run(async |db: &Db| {
        db.run("create table gaps as select id, id / 5 as a, 'b' || lpad(id::text, 2, '0') as b from generate_series(1, 20::bigint) id")
            .await;
        for gap in [
            "b = null where id = 14",
            "a = null where id = 20",
            "a = null where id = 2",
        ] {
            let source = || {
                rows::<Id>(&db.store, "select * from gaps")
                    .key("a")
                    .key("b")
                    .page(4)
            };
            let mut reader = source().open(None).await.unwrap();
            for id in 1..=4 {
                assert_eq!(reader.next().await.unwrap().unwrap().0.unwrap(), Id(id));
            }
            db.run(&format!("update gaps set {gap}")).await;
            let (mut last, mut error) = (None, None);
            while error.is_none() {
                match reader.next().await {
                    Ok(next) => last = Some(next.expect("it was passed over").1),
                    Err(e) => error = Some(e.to_string()),
                }
            }
            // The next start says the same.
            let mut reader = source().open(last).await.unwrap();
            let again = reader.next().await.err().map(|e| e.to_string());
            assert_eq!(again, error);
            assert!(
                error
                    .unwrap()
                    .contains("without a value in its key (`a, b`)")
            );
            db.run("update gaps set a = id / 5, b = 'b' || lpad(id::text, 2, '0')")
                .await;
        }
    });
}

/// The engine puts the query into one of its own.
#[test]
fn r35_a_query_can_be_written_in_any_way() {
    run(async |db: &Db| {
        db.run(
            "create table orders as select id, id % 3 as customer, 'order ' || id as note from generate_series(1, 30::bigint) id;
             create table customers as select id, 'customer ' || id as name from generate_series(0, 2::bigint) id",
        )
        .await;
        let all: Vec<_> = (1..=30).collect();
        let second: Vec<_> = (1..=30).filter(|id| id % 3 == 2).collect();
        for (sql, right) in [
            ("select id from orders", &all),
            ("select id from orders;", &all),
            ("  select id from orders ; -- all; of them", &all),
            ("select id from orders -- without an end", &all),
            ("select id from orders /* '; */", &all),
            ("select id, ';' as note, '--' as other from orders;", &all),
            ("select id, $a$ ; $a$ as \"; --\" from orders;", &all),
            ("select id, E'\\'; --' as note from orders;", &all),
            ("select id, '\\' as note from orders;", &all),
            ("select id from orders order by note desc", &all),
            ("select id from orders order by note desc limit 1000", &all),
            (
                "select o.id, c.name from orders o join customers c on c.id = o.customer where c.id = 2",
                &second,
            ),
            (
                "with theirs as (select * from orders where customer = 2) select id from theirs",
                &second,
            ),
            (
                "select id from orders where customer = 2 union all select id from orders where false",
                &second,
            ),
            (
                "select id, row_number() over (order by note) as place from orders",
                &all,
            ),
            ("select max(id) as id from orders group by id", &all),
            ("select distinct id from orders", &all),
            ("table orders", &all),
            ("values (1::bigint)", &vec![]),
        ] {
            let source = || rows(&db.store, sql).key("id").page(7);
            let run = db.new_run();
            let first = db.copy(&run, source(), 4, Some(2)).await;
            if right.is_empty() {
                // It has no column with this name.
                let error = format!("{:?}", first.unwrap_err());
                assert!(error.contains("id does not exist"), "{sql}: {error}");
                continue;
            }
            first.expect_err("it dies");
            let end = db.copy(&run, source(), 4, None).await;
            end.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
            assert_eq!(db.copied(&run).await, *right, "{sql}");
        }
    });
}

/// They are encoded at once, so they can be borrowed. Where reading goes on comes behind them.
#[test]
fn r35_values_of_every_kind_can_be_bound() {
    run(async |db: &Db| {
        let word = String::from("w' or true --");
        let sql = "select id from generate_series(1, $1) id where $2 and id % 2 = $3 and $4 = 1.5::float8 and $5 = 'w'' or true --'
            and $6 is null and id = any($7) and $8 = '\\x0102'::bytea and $9[1] = 'a' and $10 = 7::smallint";
        let source = || {
            let some: Vec<i64> = (1..=40).collect();
            let rows = rows::<Id>(&db.store, sql).key("id").page(4);
            let rows = rows.bind(30_i64).bind(true).bind(1_i64).bind(1.5_f64);
            let rows = rows.bind(&*word).bind(None::<String>).bind(&some[..]);
            rows.bind(&[1_u8, 2][..]).bind(vec!["a", "b"]).bind(7_i16)
        };
        let run = db.new_run();
        db.copy(&run, source(), 3, Some(3))
            .await
            .expect_err("it dies");
        db.copy(&run, source(), 3, None).await.unwrap();
        let odd: Vec<_> = (1..=30).filter(|id| id % 2 == 1).collect();
        assert_eq!(db.copied(&run).await, odd);
    });
}

/// One value too few would be found in the first page, but not by a start that goes on: the place of it has the key then.
#[test]
fn r35_a_value_that_is_missing_or_too_much_ends_every_start() {
    run(async |db: &Db| {
        let sql = "select id from generate_series(1, 9::bigint) id where id > $1 and id::text > $2";
        let source = |values: usize| {
            let rows = rows::<Id>(&db.store, sql).key("id").page(4);
            ["", "", ""][..values]
                .iter()
                .fold(rows.bind(0_i64), |rows, text| rows.bind(*text))
        };
        for values in [0, 2] {
            let first = source(values).open(None).await.err();
            let later = source(values).open(Some(after("1"))).await.err();
            for error in [first, later] {
                let text = error.expect("it reads something").to_string();
                assert!(text.contains("parameter"), "{text}");
            }
        }
        source(1).open(Some(after("1"))).await.unwrap();
    });
}

/// A position as the database has it.
fn after(key: &str) -> RowKey {
    serde_json::from_value(json!([key])).unwrap()
}

/// What a source says about itself is stored, and so is where reading goes on. Both keep their form.
#[test]
fn r28_the_query_its_keys_and_its_values_are_remembered() {
    run(async |db: &Db| {
        let sql = "select id, at\n    from orders -- all\n where day = $1 ;";
        let source = || {
            rows::<Id>(&db.store, sql)
                .key("at")
                .key("id")
                .bind("2026-12-27")
        };
        let said = source().describe().await.unwrap();
        let expected: Value = json!({ "rows": {
            "query": "select id, at from orders where day = $1",
            "key": ["at", "id"],
            "bound": "169887a2e66959c2",
        } });
        assert_eq!(said, expected);
        // Neither the size of a page nor the way in which the query is written changes what is read.
        let again = rows::<Id>(&db.store, "select id, at from orders where day = $1");
        let again = again
            .bind(String::from("2026-12-27"))
            .key("at")
            .key("id")
            .page(7);
        assert_eq!(again.describe().await.unwrap(), expected);
        assert!(source().settings().is_null());
        let others = [
            rows::<Id>(&db.store, "select id, at from orders where day <> $1")
                .key("at")
                .key("id")
                .bind("2026-12-27"),
            rows(&db.store, sql).key("id").key("at").bind("2026-12-27"),
            rows(&db.store, sql).key("at").bind("2026-12-27"),
            source().bind(1_i64),
            rows(&db.store, sql).key("at").key("id").bind("2026-12-28"),
            rows(&db.store, sql).key("at").key("id").bind(""),
            rows(&db.store, sql)
                .key("at")
                .key("id")
                .bind(None::<String>),
            rows(&db.store, sql).key("at").key("id"),
        ];
        let mut seen = vec![expected.to_string()];
        for other in others {
            let said = other.describe().await.unwrap().to_string();
            assert!(!seen.contains(&said), "{said}");
            // Values can be personal data.
            assert!(!said.contains("2026-12"), "{said}");
            assert!(!format!("{other:?}").contains("2026-12"), "{other:?}");
            seen.push(said);
        }

        db.run("create table numbers as select id, id / 2 as half from generate_series(1, 9::bigint) id").await;
        let source = || {
            rows::<Id>(&db.store, "select * from numbers")
                .key("half")
                .key("id")
        };
        let mut reader = source().open(None).await.unwrap();
        for _ in 1..=3 {
            reader.next().await.unwrap();
        }
        let (row, at) = reader.next().await.unwrap().unwrap();
        assert_eq!(row.unwrap(), Id(4));
        assert_eq!(json!(at).to_string(), r#"["2","4"]"#);
        assert_eq!(at.values(), ["2", "4"]);
        let at = serde_json::from_str(r#"["2","4"]"#).unwrap();
        let mut reader = source().open(Some(at)).await.unwrap();
        assert_eq!(reader.next().await.unwrap().unwrap().0.unwrap(), Id(5));
    });
}

/// Rows of both conditions would be copied, and nobody would hear of it.
#[test]
fn r28_a_run_is_not_carried_on_with_another_query() {
    run(async |db: &Db| {
        db.run("create table numbers as select id, 100 - id as back from generate_series(1, 20::bigint) id").await;
        let sql = "select * from numbers where id > $1";
        let source = || rows(&db.store, sql).key("id").bind(5_i64).page(4);
        let run = db.new_run();
        db.copy(&run, source(), 3, Some(3))
            .await
            .expect_err("it dies");
        let others = [
            rows(&db.store, sql).key("id").bind(6_i64),
            rows(&db.store, sql).key("back").bind(5_i64),
            rows(&db.store, "select * from numbers where id >= $1")
                .key("id")
                .bind(5_i64),
        ];
        for other in others {
            let error = db.copy(&run, other, 3, None).await.unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Changed, "{error:?}");
            assert_eq!(db.copied(&run).await, [6, 7, 8, 9, 10, 11]);
        }
        db.copy(&run, source().page(5), 3, None).await.unwrap();
        assert_eq!(db.copied(&run).await, (6..=20).collect::<Vec<_>>());
    });
}

/// 7 and 12 have no amount, and the type of the program wants one. Each is a bad record by itself, wherever it is in its page.
#[test]
fn r35_a_row_that_does_not_fit_the_type_is_one_bad_record() {
    #[derive(Debug, FromRow)]
    struct Order {
        id: i64,
        amount: i64,
    }
    run(async |db: &Db| {
        db.run("create table orders as select id, case when id not in (7, 12) then id * 10 end as amount from generate_series(1, 15::bigint) id")
            .await;
        for most in [0, 1, 2] {
            let run = db.new_run();
            let work = async |cx: Cx<PgTx>| {
                let orders = rows::<Order>(&db.store, "select * from orders")
                    .key("id")
                    .page(6);
                let orders = cx.step("copy").read(orders).chunks(4).max_rejects(most);
                let write = async |tx: &mut PgTx, orders: &[Order]| {
                    for Order { id, amount } in orders {
                        let sql = "insert into copied (run, id) values ($1, $2)";
                        let insert = sqlx::query(sql).bind(&run).bind(id + amount - 10 * id);
                        insert.execute(&mut **tx).await?;
                    }
                    Ok(())
                };
                Ok(orders.write(write).await?)
            };
            let end = Job::new("copy", &run).run(&db.store, work).await;
            let right = |last: i64| {
                (1..=last)
                    .filter(|id| ![7, 12].contains(id))
                    .collect::<Vec<_>>()
            };
            if most == 2 {
                let counts = end.unwrap().value;
                assert_eq!((counts.read, counts.rejected), (15, 2));
                assert_eq!(db.copied(&run).await, right(15));
                let sql = "select position::text from batchwright_reject r join batchwright_run u using (run)
                    where u.key = $1 and kind = 'read' and reason like '%amount%' order by position::text";
                let aside = sqlx::query_scalar(sql).bind(&run).fetch_all(&db.pool);
                let aside: Vec<String> = aside.await.unwrap();
                assert_eq!(aside, [r#"["12"]"#, r#"["7"]"#]);
                continue;
            }
            let error = end.unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Function, "{error:?}");
            let bad = [7, 12][most as usize];
            let text = format!("{error:?}");
            assert!(
                text.contains(&format!(r#"the item at ["{bad}"] cannot be read"#)),
                "{text}"
            );
            assert!(text.contains("amount"), "{text}");
            assert_eq!(db.copied(&run).await, right(bad - 1));
        }
    });
}

/// Other processes write into the table between any two pages. What is there all the time is read once.
#[test]
fn r35_rows_that_come_and_go_are_no_mistake() {
    run(async |db: &Db| {
        db.run("create table busy as select id from generate_series(2, 200::bigint, 2) id")
            .await;
        db.run("create unique index on busy (id)").await;
        for page in [1, 2, 3, 10] {
            let source = rows::<Id>(&db.store, "select id from busy")
                .key("id")
                .page(page);
            let mut reader = source.open(None).await.unwrap();
            let (mut read, mut turn) = (vec![], 0_i64);
            while let Some((id, _)) = reader.next().await.unwrap() {
                read.push(id.unwrap().0);
                if read.len() % page as usize == 0 {
                    // Odd numbers come and go, before and behind the place where it reads.
                    turn += 1;
                    let odd = (turn * 37 % 100) * 2 + 1;
                    let next = read.last().unwrap() + 1;
                    db.run(&format!(
                        "delete from busy where id % 2 = 1 and id % 5 = {};
                         insert into busy values ({odd}), ({next}) on conflict do nothing",
                        turn % 5
                    ))
                    .await;
                }
            }
            assert!(read.is_sorted_by(|a, b| a < b), "{read:?}");
            let even = read.iter().filter(|id| **id % 2 == 0);
            assert_eq!(even.count(), 100, "{read:?}");
            db.run("delete from busy where id % 2 = 1").await;
        }
    });
}

/// How much the server has read of a table so far: whole tables, and rows by an index.
async fn scans(db: &Db, index_scans: i64) -> (i64, i64) {
    for _ in 0..200 {
        let sql = "select seq_scan, idx_scan, idx_tup_fetch from pg_stat_user_tables where relname = 'large'";
        let found: (i64, i64, i64) = sqlx::query_as(sql).fetch_one(&db.pool).await.unwrap();
        // The server writes it down a moment later, when a connection has nothing to do.
        if found.1 >= index_scans {
            return (found.0, found.2);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("the index was not used");
}

/// 30,000 rows in pages of 1,000. Every page goes straight to its first row, by an index for one column or for two.
#[test]
fn r35_every_page_begins_with_a_look_into_the_index() {
    run(async |db: &Db| {
        for (keys, index) in [(&["id"][..], "(id)"), (&["day", "id"], "(day, id)")] {
            db.run(&format!(
                "drop table if exists large;
                 create table large as select id, id % 50 as day, repeat('x', 50) as note from generate_series(1, 30000::bigint) id;
                 create unique index on large {index}"
            ))
            .await;
            db.run("vacuum analyze large").await;
            let (before, _) = scans(db, 0).await;
            let source = rows::<Id>(&db.store, "select * from large where note <> $1").bind("");
            let source = keys.iter().fold(source, |rows, key| rows.key(*key));
            let mut reader = source.open(None).await.unwrap();
            let mut count = 0;
            while let Some((row, _)) = reader.next().await.unwrap() {
                row.unwrap();
                count += 1;
            }
            assert_eq!(count, 30_000);
            let (whole, fetched) = scans(db, 30).await;
            // To look for rows without a key, at the beginning and at the end. Newer versions know that there are none.
            assert!(whole - before <= 2, "{whole} times all of it");
            // For the last pages it can be cheaper to read all that is left. Without the index it would be half a million.
            assert!((30_000..35_000).contains(&fetched), "{fetched} rows");
        }
    });
}

#[test]
fn r30_rows_that_cannot_be_read_are_refused() {
    run(async |db: &Db| {
        db.run("create table orders as select 1::bigint as id, 2 as amount, '{}'::json as note")
            .await;
        let all = "select * from orders";
        for (source, kind, what) in [
            (rows(&db.store, all), ErrorKind::Misuse, "`.key(\"id\")`"),
            (
                rows(&db.store, all).key("id").page(0),
                ErrorKind::Misuse,
                "`page(0)`",
            ),
            (
                rows(&db.store, "select 1 as id; select 2 as id").key("id"),
                ErrorKind::Misuse,
                "more than one statement",
            ),
            (
                rows(&db.store, all).key("ID"),
                ErrorKind::Function,
                "ID does not exist",
            ),
            (
                rows(&db.store, all).key("note"),
                ErrorKind::Function,
                "json",
            ),
            (
                rows(&db.store, "delete from orders returning id").key("id"),
                ErrorKind::Function,
                "syntax error",
            ),
            (
                rows(&db.store, "select * from nowhere").key("id"),
                ErrorKind::Function,
                "nowhere",
            ),
        ] {
            let end = db.copy(&db.new_run(), source, 3, None).await;
            let error = end.expect_err(what);
            let text = format!("{error:?}");
            assert_eq!(error.kind(), kind, "{text}");
            assert!(
                text.contains(what) && text.contains("step `copy`"),
                "{text}"
            );
        }
        assert_eq!(db.ids("select id from orders").await, [1]);
    });
}

/// Somebody ends the connection that reads, before every page. That passes, and no row is read twice.
#[test]
fn r19_rows_are_read_on_after_a_connection_was_lost() {
    run(async |db: &Db| {
        db.run("create table orders as select id from generate_series(1, 50::bigint) id")
            .await;
        // The pool does not look whether a connection is still there.
        let few = PgPoolOptions::new()
            .max_connections(1)
            .test_before_acquire(false);
        let few = few.connect_lazy_with(db.options.clone().application_name("reads"));
        let (run, cuts) = (db.new_run(), AtomicU64::new(0));
        let work = async |cx: Cx<PgTx>| {
            let source = rows::<Id>(few.clone(), "select id from orders")
                .key("id")
                .page(10);
            let ids = cx.step("copy").read(source).chunks(10);
            let write = async |tx: &mut PgTx, ids: &[i64]| {
                let sql = "insert into copied (run, id) select $1, id from unnest($2::bigint[]) id";
                sqlx::query(sql)
                    .bind(&run)
                    .bind(ids)
                    .execute(&mut **tx)
                    .await?;
                let cut = "select count(pg_terminate_backend(pid)) from pg_stat_activity where application_name = 'reads'";
                cuts.fetch_add(db.ids(cut).await[0] as u64, Relaxed);
                Ok(())
            };
            ids.map(async |id: Id| Ok(id.0)).write(write).await?;
            Ok(())
        };
        drop(Job::new("copy", &run).run(&db.store, work).await.unwrap());
        assert_eq!(db.copied(&run).await, (1..=50).collect::<Vec<_>>());
        assert!(cuts.into_inner() >= 4);
    });
}

/// Every part has its own query, and two processes share them. One of them dies now and then.
#[test]
fn r35_the_parts_of_a_step_read_rows_beside_each_other() {
    run(async |db: &Db| {
        db.run("create table orders as select id from generate_series(1, 400::bigint) id")
            .await;
        let (run, chunks) = (db.new_run(), AtomicU64::new(0));
        let work = async |cx: Cx<PgTx>| {
            let parts = cx.step("copy").parts(async || Ok((0..8).collect()));
            let each = async |part: Part<PgTx>, number: i64| {
                let sql = "select id from orders where id > $1 and id <= $2";
                let orders = rows::<Id>(&db.store, sql).key("id").page(9);
                let orders = orders.bind(50 * number).bind(50 * number + 50);
                let write = async |tx: &mut PgTx, ids: &[i64]| {
                    if chunks.fetch_add(1, Relaxed) % 11 == 10 {
                        return Err("it dies".into());
                    }
                    let sql =
                        "insert into copied (run, id) select $1, id from unnest($2::bigint[]) id";
                    sqlx::query(sql)
                        .bind(&run)
                        .bind(ids)
                        .execute(&mut **tx)
                        .await?;
                    Ok(())
                };
                // The same chain as for any other source.
                let ids = part
                    .read(orders)
                    .chunks(7)
                    .ahead(20)
                    .compute(2, |id| Ok(id.0));
                ids.with_position()
                    .map(async |(id, _)| Ok(id))
                    .write(write)
                    .await?;
                Ok(())
            };
            Ok(parts.each(3, each).await?)
        };
        for _ in 0..20 {
            let start = || Job::new("copy", &run).run(&db.store, work);
            if let (Ok(_), Ok(_)) = join(start(), start()).await {
                break;
            }
        }
        let mut copied = db.copied(&run).await;
        copied.sort_unstable();
        assert_eq!(copied, (1..=400).collect::<Vec<_>>());
    });
}

/// The query of `pages` has no `order by`. Every third row was updated, so the server gives it behind all others.
#[test]
fn r27_pages_without_an_order_never_complete_a_run() {
    run(async |db: &Db| {
        db.run(
            "create table orders (id bigint primary key, note text) with (autovacuum_enabled = false);
             insert into orders select id, '' from generate_series(1, 5000) id;
             update orders set note = 'paid' where id % 3 = 0",
        )
        .await;
        let source = |order: &str| {
            let (pool, sql) = (
                db.pool.clone(),
                format!("select id from orders where id > $1 {order} limit 1000"),
            );
            let fetch = move |after: Option<i64>| {
                let (pool, sql) = (pool.clone(), AssertSqlSafe(sql.clone()));
                async move {
                    let page = sqlx::query_as(sql).bind(after.unwrap_or(i64::MIN));
                    Ok(page.fetch_all(&pool).await?)
                }
            };
            pages("id", fetch, |id: &(i64,)| id.0)
        };
        let copy = async |run: &str, order: &str| {
            let work = async |cx: Cx<PgTx>| {
                let ids = cx.step("copy").read(source(order)).chunks(700);
                let write = async |tx: &mut PgTx, ids: &[i64]| {
                    let sql =
                        "insert into copied (run, id) select $1, id from unnest($2::bigint[]) id";
                    sqlx::query(sql)
                        .bind(run)
                        .bind(ids)
                        .execute(&mut **tx)
                        .await?;
                    Ok(())
                };
                ids.map(async |(id,)| Ok(id)).write(write).await?;
                Ok(())
            };
            Job::new("copy", run).run(&db.store, work).await.map(drop)
        };
        let run = db.new_run();
        for start in 1..=4 {
            // The last two are two processes at the same time.
            let (one, other) = match start < 4 {
                true => (copy(&run, "").await, Err(None)),
                false => {
                    let (one, other) = join(copy(&run, ""), copy(&run, "")).await;
                    (one, other.map_err(Some))
                }
            };
            for error in one.err().into_iter().chain(other.expect_err("completed")) {
                let text = format!("{error:?}");
                assert_eq!(error.kind(), ErrorKind::Misuse, "{text}");
                assert!(text.contains("the smallest first"), "{text}");
            }
            let copied = db.copied(&run).await;
            assert!(copied.iter().all(|id| id % 3 != 0), "start {start}");
        }
        let run = db.new_run();
        copy(&run, "order by id").await.unwrap();
        assert_eq!(db.copied(&run).await, (1..=5000).collect::<Vec<_>>());
    });
}
