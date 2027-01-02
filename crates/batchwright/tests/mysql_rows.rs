//! `mysql::rows`, whose order the engine writes itself, on MySQL and on MariaDB: R35 of docs/rules.md.
//!
//! [`my`] says where the servers are.

mod my;

use batchwright::mysql::{Mysql, MysqlTx, RowKey, Rows, rows};
use batchwright::store::{Cause, Store};
use batchwright::{Cx, Error, ErrorKind, Job, Part, Reader, Result, Source};
use batchwright_testkit::conformance::Database;
use futures_util::future::join;
use my::My;
use serde_json::{Value, json};
use sqlx::mysql::{MySqlPoolOptions, MySqlRow};
use sqlx::{AssertSqlSafe, Column, FromRow, Row, TypeInfo};
use std::cell::Cell;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;

on_both! {
    r35_every_row_is_read_once_whatever_its_key_is
    r35_the_settings_of_a_session_change_nothing_about_where_reading_goes_on
    r35_two_rows_with_the_same_key_end_every_start
    r35_the_database_says_which_keys_are_the_same
    r35_a_row_without_a_key_ends_every_start
    r35_a_row_that_loses_its_key_meanwhile_is_not_passed_over
    r35_a_key_that_is_too_long_to_be_sorted_by_ends_every_start
    r35_a_query_can_be_written_in_any_way
    r35_a_backslash_means_what_it_means_to_the_session
    r35_a_row_has_the_types_that_the_query_has_by_itself
    r35_values_of_every_kind_can_be_bound
    r35_a_value_that_is_missing_or_too_much_ends_every_start
    r28_the_query_its_keys_and_its_values_are_remembered
    r28_a_run_is_not_carried_on_with_another_query
    r35_a_row_that_does_not_fit_the_type_is_one_bad_record
    r35_rows_that_come_and_go_are_no_mistake
    r35_every_page_begins_with_a_look_into_the_index
    r30_rows_that_cannot_be_read_are_refused
    r19_rows_are_read_on_after_a_connection_was_lost
    r35_the_parts_of_a_step_read_rows_beside_each_other
}

/// A store, and a table into which rows are copied.
async fn copies(db: &My) -> Mysql {
    db.run("create table copied (n bigint auto_increment primary key, run varchar(50), id bigint)")
        .await;
    db.process().await
}

/// A key for a run that nobody has had.
fn new_run() -> String {
    static RUNS: AtomicU64 = AtomicU64::new(0);
    format!("run {}", RUNS.fetch_add(1, Relaxed))
}

async fn ids(db: &My, sql: &str) -> Vec<i64> {
    let ids = sqlx::query_scalar(AssertSqlSafe(sql)).fetch_all(&db.pool);
    ids.await.unwrap_or_else(|e| panic!("{sql}: {e}"))
}

/// What a run has copied, in this order.
async fn copied(db: &My, run: &str) -> Vec<i64> {
    ids(
        db,
        &format!("select id from copied where run = '{run}' order by n"),
    )
    .await
}

async fn insert(tx: &mut MysqlTx, run: &str, ids: impl Iterator<Item = i64>) -> Result<()> {
    let mut query = sqlx::QueryBuilder::new("insert into copied (run, id) ");
    query.push_values(ids, |mut row, id| {
        row.push_bind(run.to_owned()).push_bind(id);
    });
    query.build().execute(&mut **tx).await?;
    Ok(())
}

/// One start that copies the rows, and dies with the chunk of this number if there is one.
async fn copy<S>(
    store: &Mysql,
    run: &str,
    source: S,
    chunk: usize,
    dies: Option<u32>,
) -> Result<(), Error>
where
    S: Source<Item = Id>,
{
    let chunks = Cell::new(0);
    let work = async |cx: Cx<MysqlTx>| {
        let write = async |tx: &mut MysqlTx, ids: &[Id]| {
            chunks.set(chunks.get() + 1);
            if Some(chunks.get()) == dies {
                return Err("it dies".into());
            }
            insert(tx, run, ids.iter().map(|id| id.0)).await
        };
        let rows = cx.step("copy").read(source).chunks(chunk);
        rows.write(write).await?;
        Ok(())
    };
    let job = Job::new("copy", run).patience(Duration::from_secs(10));
    job.run(store, work).await.map(drop)
}

/// A row of which only the number counts.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Id(i64);

impl FromRow<'_, MySqlRow> for Id {
    fn from_row(row: &MySqlRow) -> Result<Self, sqlx::Error> {
        Row::try_get(row, "id").map(Id)
    }
}

/// The numbers from 1 to this one, as a table with the column `id`.
fn numbers(last: u32) -> String {
    let digits = "(select 0 as d union all select 1 union all select 2 union all select 3 union all select 4 union all select 5
        union all select 6 union all select 7 union all select 8 union all select 9)";
    let places = (0..last.to_string().len() as u32).map(|n| {
        (
            format!("{} * d{n}.d", 10_u32.pow(n)),
            format!("{digits} d{n}"),
        )
    });
    let (sum, tables): (Vec<_>, Vec<_>) = places.unzip();
    format!(
        "(select id from (select cast({} + 1 as signed) as id from {}) counted where id <= {last}) numbers",
        sum.join(" + "),
        tables.join(" cross join ")
    )
}

/// A table with 60 rows, which were written in another order than that of any key.
fn many(db: &My) -> String {
    let (accents, more) = match db.is_maria {
        true => ("utf8mb4_uca1400_ai_cs", ", v6 inet6, uid2 uuid"),
        false => ("utf8mb4_0900_as_cs", ""),
    };
    let values = match db.is_maria {
        true => {
            ", concat('2001:', hex(id * 7919 % 997), '::', hex(id)), insert(insert(md5(id * 3), 13, 1, '4'), 17, 1, 'a')"
        }
        false => "",
    };
    format!(
        "create table many (
            id bigint, tiny tinyint unsigned, small smallint, large bigint, huge bigint unsigned, is_even boolean, seventh int,
            word varchar(40), exact_word varchar(40) collate {accents}, bin varchar(40) character set utf8mb4 collate utf8mb4_bin,
            old varchar(40) character set latin1 collate latin1_swedish_ci, older varchar(40) character set utf8mb3, wide char(20) character set utf16,
            padded char(9), odd varchar(20), long_word text, uid binary(16), bytes varbinary(9), blobs blob,
            at datetime(6), at_second datetime, moment timestamp(6) null, day date, since time(3), year year,
            price decimal(20, 9), whole decimal(30, 0), part double, bits bit(20), `Of ``it`` all` int, `select` int {more}
        ) engine = innodb default character set utf8mb4;
        insert into many select id, id, 30 - id, (id - 30) * 4000000000, 18446744073709551615 - id * 7, id % 2, id % 7,
            concat(if(id % 2, 'word ', 'Word '), char(96 + id % 26), id),
            concat(if(id % 2, 'word', 'Word'), id % 3), concat(if(id % 2, 'word', 'Word'), id),
            concat(char(192 + id % 30 using latin1), id), concat('\u{e9}', id), concat('\u{1f600}', id),
            lpad(id, 4, ' '), concat('x', char(7 + id), '\\\\''\"', id), concat('long ', id), unhex(left(sha2(id, 256), 32)), unhex(hex(id * 97)),
            unhex(left(sha2(id + 1, 256), 32)),
            timestamp('2026-02-03 04:05:06.789012') + interval id * 961 hour, timestamp('1926-02-03 04:05:06') + interval id * 961 hour,
            timestamp('2026-02-03 04:05:06.789012') + interval id * 961 hour, date('2026-02-03') + interval id * 3 day,
            sec_to_time((id - 30) * 25200.123), 1970 + id, (id - 30) / 7, id * 1000000000000000000000, (id - 30) / 7e0, id * 17, id, 60 - id {values}
        from {} order by sha2(concat(id, 'x'), 256)",
        numbers(60)
    )
}

/// Each start dies somewhere, and the next one goes on behind what it has saved. The rows come in the order of the database.
async fn r35_every_row_is_read_once_whatever_its_key_is(db: &My) {
    let store = copies(db).await;
    db.run(many(db)).await;
    let mut all = vec![
        &["id"][..],
        &["tiny"],
        &["small"],
        &["large"],
        &["huge"],
        &["word"],
        &["bin"],
        &["old"],
        &["older"],
        &["wide"],
        &["padded"],
        &["odd"],
        &["long_word"],
        &["uid"],
        &["bytes"],
        &["blobs"],
        &["at"],
        &["at_second"],
        &["moment"],
        &["day"],
        &["since"],
        &["year"],
        &["price"],
        &["whole"],
        &["part"],
        &["bits"],
        &["Of `it` all"],
        &["select"],
        &["seventh", "small"],
        &["is_even", "seventh", "word"],
        &["exact_word", "price"],
        &["seventh", "at", "uid"],
    ];
    if db.is_maria {
        all.extend([&["v6"][..], &["uid2"]]);
    }
    for (number, keys) in all.into_iter().enumerate() {
        let order: Vec<_> = keys
            .iter()
            .map(|key| format!("`{}`", key.replace('`', "``")))
            .collect();
        let right = format!("select id from many order by {}", order.join(", "));
        let right = ids(db, &right).await;
        let whole = if number % 2 == 0 { 60 } else { 1000 };
        for (page, chunk) in [(1, 20), (7, 10), (whole, 13)] {
            let what = format!("{keys:?}, pages of {page}, chunks of {chunk}");
            let source = || {
                let rows = rows(&store, "select * from many").page(page);
                keys.iter().fold(rows, |rows, key| rows.key(*key))
            };
            let run = new_run();
            let first = copy(&store, &run, source(), chunk, Some(3)).await;
            assert!(first.is_err(), "{what}");
            let end = copy(&store, &run, source(), chunk, None).await;
            end.unwrap_or_else(|e| panic!("{what}: {e:?}"));
            assert_eq!(copied(db, &run).await, right, "{what}");
        }
    }
}

/// Options for a pool whose sessions begin with this. The driver sets some of it when it connects, so this comes after it.
fn sessions(sql: &str) -> MySqlPoolOptions {
    let sql = sql.to_owned();
    MySqlPoolOptions::new().after_connect(move |connection, _| {
        let set = AssertSqlSafe(sql.clone());
        Box::pin(async move { sqlx::raw_sql(set).execute(connection).await.map(drop) })
    })
}

/// The first start sees a moment as 13 o'clock that the second one sees as 23 o'clock.
async fn r35_the_settings_of_a_session_change_nothing_about_where_reading_goes_on(db: &My) {
    let store = copies(db).await;
    db.run(many(db)).await;
    let set = |zone: &str, mode: &str, more: &str| {
        db.store(sessions(&format!(
            "set time_zone = '{zone}', sql_mode = '{mode}'; {more}"
        )))
    };
    let first = set("+09:00", "", "set lc_time_names = 'ko_KR'");
    let second = set(
        "-05:30",
        "ANSI_QUOTES,STRICT_ALL_TABLES",
        "set div_precision_increment = 9",
    );
    let third = set(
        "+00:00",
        "PIPES_AS_CONCAT,NO_BACKSLASH_ESCAPES",
        "set collation_connection = 'utf8mb4_bin'",
    );
    for key in [
        "moment", "at", "day", "since", "padded", "word", "price", "part",
    ] {
        let right = ids(db, &format!("select id from many order by {key}")).await;
        let source = |store: &Mysql| rows(store, "select * from many").key(key).page(3);
        let run = new_run();
        for (from, dies) in [(&first, Some(3)), (&second, Some(4)), (&third, None)] {
            let end = copy(&store, &run, source(from), 5, dies).await;
            assert_eq!(end.is_err(), dies.is_some(), "{key}: {end:?}");
        }
        assert_eq!(copied(db, &run).await, right, "{key}");
    }
    let mut reader = rows::<Id>(&first, "select * from many")
        .key("moment")
        .open(None)
        .await
        .unwrap();
    let (_, at) = reader.next().await.unwrap().unwrap();
    assert_eq!(at.values(), ["2026-03-15 05:05:06.789012"]);
}

/// Ends three starts of a run with the same error, and returns it. Nothing but these rows is copied.
async fn always_fails(
    db: &My,
    store: &Mysql,
    source: impl Fn() -> Rows<Id>,
    chunk: usize,
    before: &[i64],
) -> String {
    let run = new_run();
    let mut said: Option<String> = None;
    for start in 1..=3 {
        let error = copy(store, &run, source(), chunk, None).await;
        let error = error.expect_err("it is no mistake");
        let text = format!("{error:?}");
        assert_eq!(error.kind(), ErrorKind::Misuse, "{text}");
        assert_eq!(*said.get_or_insert(text.clone()), text, "start {start}");
        assert_eq!(copied(db, &run).await, before, "start {start}: {text}");
    }
    said.unwrap()
}

/// They can be next to each other in a page, or on both sides of a border. That is so for keys whose texts the engine compares itself, and
/// for those about which it asks the server.
async fn r35_two_rows_with_the_same_key_end_every_start(db: &My) {
    let store = copies(db).await;
    db.run(format!(
        "create table twins (id bigint, at bigint, name varchar(9));
         insert into twins select id, id, lpad(id, 3, '0') from {};
         insert into twins values (100, 8, '008')",
        numbers(20)
    ))
    .await;
    for (key, value) in [("at", "8"), ("name", "008")] {
        for page in 1..=9 {
            let source = || rows(&store, "select * from twins").key(key).page(page);
            // Every page that has both of them is not used at all.
            let whole_pages = (1..=8).rev().find(|n| n % i64::from(page) == 0);
            let before = whole_pages
                .filter(|n| *n < 8)
                .unwrap_or(8 - i64::from(page));
            let before: Vec<_> = (1..=before.max(0)).collect();
            let said = always_fails(db, &store, source, 3, &before).await;
            let what = format!("two rows have the same key `{key}`, which is {value}");
            assert!(said.contains(&what), "{said}");
        }
        // With one more key they are not the same any more.
        let source = rows(&store, "select * from twins")
            .key(key)
            .key("id")
            .page(3);
        let run = new_run();
        copy(&store, &run, source, 3, None).await.unwrap();
        let copied = copied(db, &run).await;
        let right = format!("select id from twins order by {key}, id");
        assert_eq!(copied, ids(db, &right).await);
        assert_eq!(copied[7..9], [8, 100]);
    }
}

/// `a` and `A` are two texts, and so are `0` and `-0`. The database says whether they are the same.
async fn r35_the_database_says_which_keys_are_the_same(db: &My) {
    let store = copies(db).await;
    db.run(
        "create table twins (id bigint, name varchar(20) collate utf8mb4_general_ci, old varchar(20) character set latin1, half double);
         insert into twins values (1, 'x', 'x', -1), (2, 'a', 'b ', -0.0), (3, 'A', 'b', 0), (4, 'b', 'c', 1)",
    )
    .await;
    db.run("update twins set half = -0e0 where id = 2").await;
    for (key, before) in [("half", vec![1]), ("name", vec![]), ("old", vec![])] {
        // In MariaDB there is only one zero.
        if db.is_maria && key == "half" {
            continue;
        }
        let run = new_run();
        for _ in 1..=3 {
            let source = rows(&store, "select * from twins").key(key).page(1);
            let error = copy(&store, &run, source, 1, None).await.expect_err(key);
            assert_eq!(error.kind(), ErrorKind::Misuse, "{error}");
            assert!(
                format!("{error:?}").contains("two rows have the same key"),
                "{error:?}"
            );
            assert_eq!(copied(db, &run).await, before);
        }
    }
    // To a collation that looks at every byte they are not.
    let other = "select id, name collate utf8mb4_bin as name from twins";
    let run = new_run();
    let source = rows(&store, other).key("name").page(1);
    copy(&store, &run, source, 1, None).await.unwrap();
    assert_eq!(copied(db, &run).await, [3, 2, 4, 1]);
}

/// It would be on no page. This is found before the first row is used, also if the last page would show it.
async fn r35_a_row_without_a_key_ends_every_start(db: &My) {
    let store = copies(db).await;
    db.run(format!(
        "create table gaps (id bigint, a int, b varchar(9), day date);
         insert into gaps select id, id div 3, concat('b', id), date('2026-01-01') + interval id day from {}",
        numbers(20)
    ))
    .await;
    let all = "select * from gaps";
    for (gap, keys) in [
        ("(100, null, 'b', '2027-01-01')", &["a", "b"][..]),
        ("(100, 1, null, '2027-01-01')", &["a", "b"]),
        // This one would only come in a later page.
        ("(100, 5, null, '2027-01-01')", &["a", "b"]),
        ("(100, 50, null, '2027-01-01')", &["b"]),
        ("(null, 50, 'c', '2027-01-01')", &["id"]),
        ("(100, 50, 'c', null)", &["day"]),
    ] {
        db.run(format!("insert into gaps values {gap}")).await;
        let source = || {
            let rows = rows(&store, all).page(4);
            keys.iter().fold(rows, |rows, key| rows.key(*key))
        };
        let said = always_fails(db, &store, source, 3, &[]).await;
        assert!(said.contains("a row without a value in its key"), "{said}");
        assert!(said.contains(&keys.join(", ")), "{said}");
        // The query can leave it out.
        let run = new_run();
        let some = "select * from gaps where a is not null and b is not null and id is not null and day is not null";
        let source = rows(&store, some).key("a").key("b").page(4);
        copy(&store, &run, source, 3, None).await.unwrap();
        assert_eq!(copied(db, &run).await.len(), 20);
        db.run("delete from gaps where id is null or id > 20").await;
    }
}

/// It happens while the first pages are read. The query for the next page passes over such a row, so the end is not reached.
async fn r35_a_row_that_loses_its_key_meanwhile_is_not_passed_over(db: &My) {
    let store = copies(db).await;
    db.run(format!(
        "create table gaps (id bigint, a int, b varchar(9));
         insert into gaps select id, id div 5, concat('b', lpad(id, 2, '0')) from {}",
        numbers(20)
    ))
    .await;
    for gap in [
        "b = null where id = 14",
        "a = null where id = 20",
        "a = null where id = 2",
    ] {
        let source = || {
            rows::<Id>(&store, "select * from gaps")
                .key("a")
                .key("b")
                .page(4)
        };
        let mut reader = source().open(None).await.unwrap();
        for id in 1..=4 {
            assert_eq!(reader.next().await.unwrap().unwrap().0.unwrap(), Id(id));
        }
        db.run(format!("update gaps set {gap}")).await;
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
        db.run("update gaps set a = id div 5, b = concat('b', lpad(id, 2, '0'))")
            .await;
    }
}

/// Before it sorts, a server cuts off what is longer than 1024 bytes. Of two keys that are the same up to there, each can come first, and a page
/// would pass over the other one.
async fn r35_a_key_that_is_too_long_to_be_sorted_by_ends_every_start(db: &My) {
    let store = copies(db).await;
    db.run(format!(
        "create table urls (id bigint, url varchar(2000) collate utf8mb4_bin, old varchar(2000) character set latin1, bytes varbinary(2000),
            accents varchar(2000) collate {});
         insert into urls select id, concat(repeat('x', 1100), lpad(id * 7 % 50, 2, '0')), concat(repeat('x', 1100), lpad(id * 7 % 50, 2, '0')),
            concat(repeat('x', 1100), lpad(id * 7 % 50, 2, '0')), concat(repeat('x', 1100), lpad(id * 7 % 50, 2, '0')) from {}",
        if db.is_maria { "utf8mb4_uca1400_ai_cs" } else { "utf8mb4_0900_as_cs" },
        numbers(49)
    ))
    .await;
    for key in ["url", "old", "bytes", "accents"] {
        let source = || rows(&store, "select * from urls").key(key).page(10);
        let said = always_fails(db, &store, source, 3, &[]).await;
        assert!(said.contains("max_sort_length"), "{key}: {said}");
        // With a higher limit their order is right.
        let more = db.store(sessions("set max_sort_length = 20000"));
        let run = new_run();
        let source = rows(&more, "select * from urls").key(key).page(10);
        copy(&store, &run, source, 3, None)
            .await
            .unwrap_or_else(|e| panic!("{key}: {e:?}"));
        let right: Vec<i64> = (1..50).map(|n| n * 43 % 50).collect();
        assert_eq!(copied(db, &run).await, right, "{key}");
        // So it is for those that are short enough.
        let run = new_run();
        let short = format!("select id, right({key}, 200) as {key} from urls");
        let source = rows(&store, AssertSqlSafe(short)).key(key).page(10);
        let short = copy(&store, &run, source, 3, None).await;
        match key == "accents" && !db.is_maria {
            // Each character of these has a place for its accents, and one for its case.
            true => drop(short.expect_err("that is too much for 200")),
            false => {
                short.unwrap_or_else(|e| panic!("{key}: {e:?}"));
                assert_eq!(copied(db, &run).await, right, "{key}");
            }
        }
    }
}

/// The engine puts the query into one of its own.
async fn r35_a_query_can_be_written_in_any_way(db: &My) {
    let store = copies(db).await;
    db.run(format!(
        "create table orders (id bigint primary key, customer int, note varchar(20));
         insert into orders select id, id % 3, concat('order ', id) from {};
         create table customers (id int primary key, name varchar(20));
         insert into customers values (0, 'customer 0'), (1, 'customer 1'), (2, 'customer 2')",
        numbers(30)
    ))
    .await;
    let all: Vec<_> = (1..=30).collect();
    let second: Vec<_> = (1..=30).filter(|id| id % 3 == 2).collect();
    for (sql, right) in [
        ("select id from orders", &all),
        ("select id from orders;", &all),
        ("  select id from orders ; -- all; of them", &all),
        ("select id from orders -- without an end", &all),
        ("select id from orders # without an end", &all),
        ("select id from orders /* '; */", &all),
        ("select id from orders where 2 = 1--1 ;", &all),
        (
            "select id from orders where customer = /*!50000 2 + */ 0;",
            &second,
        ),
        (
            "select id, ';' as note, '--' as other, \"#;\" as third from orders;",
            &all,
        ),
        (
            "select id, '\\'; --' as note, \"\\\"; #\" as other from orders;",
            &all,
        ),
        ("select id, '\\\\' as note from orders;", &all),
        ("select id, 'it''s' as `;  #` from orders;", &all),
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
        ("select id as other from orders", &vec![]),
    ] {
        let source = || rows(&store, sql).key("id").page(7);
        let run = new_run();
        let first = copy(&store, &run, source(), 4, Some(2)).await;
        if right.is_empty() {
            // It has no column with this name.
            let error = format!("{:?}", first.unwrap_err());
            assert!(error.contains("nknown column"), "{sql}: {error}");
            continue;
        }
        first.expect_err("it dies");
        let end = copy(&store, &run, source(), 4, None).await;
        end.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        assert_eq!(copied(db, &run).await, *right, "{sql}");
    }
}

/// Each of these is one query to some sessions and several to others. The server says which.
async fn r35_a_backslash_means_what_it_means_to_the_session(db: &My) {
    let store = copies(db).await;
    db.run("create table one (id bigint, `\\` int); insert into one values (1, 1)")
        .await;
    let usual = db.store(MySqlPoolOptions::new());
    let plain = db.store(sessions(
        "set sql_mode = concat(@@sql_mode, ',NO_BACKSLASH_ESCAPES')",
    ));
    let names = db.store(sessions(
        "set sql_mode = concat(@@sql_mode, ',ANSI_QUOTES')",
    ));
    for (sql, works) in [
        (
            r"select id, '\' as note, ';' as other from one ;",
            [false, true, false],
        ),
        (
            r"select id, '\'  ;  --' as note from one ;",
            [true, false, true],
        ),
        (
            r#"select id, "\"  ;  --" as note from one ;"#,
            [true, false, false],
        ),
        (r#"select id, "\" as note from one ;"#, [false, true, true]),
    ] {
        for (store_of, works) in [&usual, &plain, &names].into_iter().zip(works) {
            let source = rows::<Id>(store_of, sql).key("id");
            let end = copy(&store, &new_run(), source, 3, None).await;
            assert_eq!(end.is_ok(), works, "{sql}: {end:?}");
        }
    }
    // What is between the quotes belongs to the query, and is not written in another way.
    let source = rows::<Id>(&usual, r"select id, '\'  ;  --' as note from one ;").key("id");
    let said = source.describe().await.unwrap();
    assert_eq!(
        said["rows"]["query"],
        r"select id, '\'  ;  --' as note from one"
    );
}

/// The server writes the rows of a page down before it sends them, if the key is a text. Nobody may notice that.
async fn r35_a_row_has_the_types_that_the_query_has_by_itself(db: &My) {
    db.run(
        "create table kinds (id bigint unsigned primary key, name varchar(20) not null, a tinyint(1), b tinyint, c int unsigned, d decimal(9, 3),
            e float, f double, g date, h time(3), i datetime(6), j timestamp null, k year, l char(3), m text, n blob, o binary(3), p varbinary(3),
            q enum('x', 'y'), r set('x', 'y'), s json, t bit(9), u varchar(9) character set latin1, v longtext collate utf8mb4_bin, w point,
            unique key (name));
         insert into kinds values (1, 'a', 1, 2, 3, 4.5, 0.5, 0.25, '2026-01-01', '10:00:00.5', '2026-01-01 10:00:00.5', '2026-01-01 10:00:00', 2026, 'l',
            'm', 'n', 'o', 'p', 'y', 'x,y', '{\"a\": [1, 2.50]}', 5, 'u', 'v', point(1, 2))",
    )
    .await;
    let (store, sql) = (db.process().await, "select * from kinds");
    let plain: Whole = sqlx::query_as(sql).fetch_one(&db.pool).await.unwrap();
    for key in ["id", "name"] {
        let source = rows::<Whole>(&store, sql).key(key);
        let mut reader = source.open(None).await.unwrap();
        let (row, _) = reader.next().await.unwrap().expect("there is one");
        assert_eq!(row.unwrap(), plain, "{key}");
    }
}

/// The names, the types and the bytes of the columns that `kinds` has.
#[derive(Debug, PartialEq)]
struct Whole(Vec<(String, String, Vec<u8>)>);

impl FromRow<'_, MySqlRow> for Whole {
    fn from_row(row: &MySqlRow) -> Result<Self, sqlx::Error> {
        let columns = row.columns().iter().take(25).map(|column| {
            let (name, kind) = (column.name().to_owned(), column.type_info().name());
            Ok((
                name,
                kind.to_owned(),
                row.try_get_unchecked(column.ordinal())?,
            ))
        });
        columns.collect::<Result<_, sqlx::Error>>().map(Whole)
    }
}

/// They are encoded at once, so they can be borrowed. Where reading goes on comes behind them.
async fn r35_values_of_every_kind_can_be_bound(db: &My) {
    let store = copies(db).await;
    db.run(format!(
        "create table many as select * from {}",
        numbers(40)
    ))
    .await;
    let word = String::from("w' or true --");
    let sql = "select id from many where id <= ? and ? and id % 2 = ? and ? = 1.5e0 and ? = 'w'' or true --' and ? is null and ? = x'0102'
        and ? = 7 and ? = 18446744073709551615 and id > ?";
    let source = || {
        let rows = rows::<Id>(&store, sql).key("id").page(4);
        let rows = rows.bind(30_i64).bind(true).bind(1_i64).bind(1.5_f64);
        let rows = rows.bind(&*word).bind(None::<String>).bind(&[1_u8, 2][..]);
        rows.bind(7_i16).bind(u64::MAX).bind(0_u8)
    };
    let run = new_run();
    let first = copy(&store, &run, source(), 3, Some(3)).await;
    first.expect_err("it dies");
    copy(&store, &run, source(), 3, None).await.unwrap();
    let odd: Vec<_> = (1..=30).filter(|id| id % 2 == 1).collect();
    assert_eq!(copied(db, &run).await, odd);
}

/// A value too few is found by a start that goes on as well, although the place of it has the key then.
async fn r35_a_value_that_is_missing_or_too_much_ends_every_start(db: &My) {
    let store = db.process().await;
    db.run(format!("create table many as select * from {}", numbers(9)))
        .await;
    let sql = "select id from many where id > ? and concat(id, '') > ?";
    let source = |values: usize| {
        let rows = rows::<Id>(&store, sql).key("id").page(4);
        let texts = &["", "", ""][..values];
        texts
            .iter()
            .fold(rows.bind(0_i64), |rows, text| rows.bind(*text))
    };
    for values in [0, 2] {
        let first = source(values).open(None).await.err();
        let later = source(values).open(Some(after(&["1"]))).await.err();
        for error in [first, later] {
            let error = error.expect("it reads something");
            assert!(error.to_string().contains("parameter"), "{error}");
            assert_eq!(store.cause(&*error), Some(Cause::Other), "{error}");
        }
    }
    source(1).open(Some(after(&["1"]))).await.unwrap();
}

/// A position as the database has it.
fn after(key: &[&str]) -> RowKey {
    serde_json::from_value(json!(key)).unwrap()
}

/// What a source says about itself is stored, and so is where reading goes on. Both keep their form.
async fn r28_the_query_its_keys_and_its_values_are_remembered(db: &My) {
    let store = db.process().await;
    let sql = "select id, at\n    from orders -- all\n where day = ? ; # the end";
    let source = || {
        rows::<Id>(&store, sql)
            .key("at")
            .key("id")
            .bind("2026-12-27")
    };
    let said = source().describe().await.unwrap();
    let expected: Value = json!({ "rows": {
        "query": "select id, at from orders where day = ?",
        "key": ["at", "id"],
        "bound": "f9f60604718cac16",
    } });
    assert_eq!(said, expected);
    // Neither the size of a page nor the way in which the query is written changes what is read.
    let again = rows::<Id>(&store, "select id, at from orders where day = ?");
    let again = again
        .bind(String::from("2026-12-27"))
        .key("at")
        .key("id")
        .page(7);
    assert_eq!(again.describe().await.unwrap(), expected);
    assert!(source().settings().is_null());
    let of = |sql: &'static str| rows::<Id>(&store, sql);
    let others = [
        of("select id, at from orders where day <> ?")
            .key("at")
            .key("id")
            .bind("2026-12-27"),
        of(sql).key("id").key("at").bind("2026-12-27"),
        of(sql).key("at").bind("2026-12-27"),
        source().bind(1_i64),
        of(sql).key("at").key("id").bind("2026-12-28"),
        of(sql).key("at").key("id").bind(""),
        of(sql).key("at").key("id").bind(None::<String>),
        of(sql).key("at").key("id"),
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

    db.run(format!(
        "create table halves as select id, id div 2 as half from {}",
        numbers(9)
    ))
    .await;
    let source = || {
        rows::<Id>(&store, "select * from halves")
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
    // Nothing comes after a position that is no value of the key. That is not the end.
    for wrong in [&["x", "4"][..], &["2"], &["2", "4", "6"], &["2", ""]] {
        let error = source()
            .open(Some(after(wrong)))
            .await
            .expect_err("it is none");
        let error = error.downcast::<Error>().expect("one of the engine");
        assert_eq!(error.kind(), ErrorKind::Misuse, "{wrong:?}: {error}");
    }
}

/// Rows of both conditions would be copied, and nobody would hear of it.
async fn r28_a_run_is_not_carried_on_with_another_query(db: &My) {
    let store = copies(db).await;
    db.run(format!(
        "create table many as select id, 100 - id as back from {}",
        numbers(20)
    ))
    .await;
    let sql = "select * from many where id > ?";
    let source = || rows(&store, sql).key("id").bind(5_i64).page(4);
    let run = new_run();
    let first = copy(&store, &run, source(), 3, Some(3)).await;
    first.expect_err("it dies");
    let others = [
        rows(&store, sql).key("id").bind(6_i64),
        rows(&store, sql).key("back").bind(5_i64),
        rows(&store, "select * from many where id >= ?")
            .key("id")
            .bind(5_i64),
    ];
    for other in others {
        let error = copy(&store, &run, other, 3, None).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Changed, "{error:?}");
        assert_eq!(copied(db, &run).await, [6, 7, 8, 9, 10, 11]);
    }
    copy(&store, &run, source().page(5), 3, None).await.unwrap();
    assert_eq!(copied(db, &run).await, (6..=20).collect::<Vec<_>>());
}

/// 7 and 12 have no amount, and the type of the program wants one. Each is a bad record by itself, wherever it is in its page.
async fn r35_a_row_that_does_not_fit_the_type_is_one_bad_record(db: &My) {
    #[derive(Debug, FromRow)]
    struct Order {
        id: i64,
        amount: i64,
    }
    let store = copies(db).await;
    db.run(format!(
        "create table orders as select id, if(id not in (7, 12), id * 10, null) as amount from {}",
        numbers(15)
    ))
    .await;
    for most in [0, 1, 2] {
        let run = new_run();
        let work = async |cx: Cx<MysqlTx>| {
            let orders = rows::<Order>(&store, "select * from orders")
                .key("id")
                .page(6);
            let orders = cx.step("copy").read(orders).chunks(4).max_rejects(most);
            let write = async |tx: &mut MysqlTx, orders: &[Order]| {
                let ids = orders
                    .iter()
                    .map(|Order { id, amount }| id + amount - 10 * id);
                insert(tx, &run, ids).await
            };
            Ok(orders.write(write).await?)
        };
        let end = Job::new("copy", &run).run(&store, work).await;
        let right = |last: i64| {
            (1..=last)
                .filter(|id| ![7, 12].contains(id))
                .collect::<Vec<_>>()
        };
        if most == 2 {
            let counts = end.unwrap().value;
            assert_eq!((counts.read, counts.rejected), (15, 2));
            assert_eq!(copied(db, &run).await, right(15));
            let aside = db.table("reject").await;
            let aside: Vec<_> = aside.iter().rev().take(2).collect();
            for (row, position) in aside.iter().zip([r#"["12"]"#, r#"["7"]"#]) {
                assert_eq!(
                    (&row["position"], &row["kind"]),
                    (&json!(position), &json!("read"))
                );
                assert!(row["reason"].to_string().contains("amount"), "{row}");
            }
            continue;
        }
        let error = end.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Function, "{error:?}");
        let bad = [7, 12][most as usize];
        let text = format!("{error:?}");
        let what = format!(r#"the item at ["{bad}"] cannot be read"#);
        assert!(text.contains(&what) && text.contains("amount"), "{text}");
        assert_eq!(copied(db, &run).await, right(bad - 1));
    }
}

/// Other processes write into the table between any two pages. What is there all the time is read once.
async fn r35_rows_that_come_and_go_are_no_mistake(db: &My) {
    let store = db.process().await;
    db.run(format!(
        "create table busy (id bigint primary key) engine = innodb; insert into busy select id * 2 from {}",
        numbers(100)
    ))
    .await;
    for page in [1, 2, 3, 10] {
        let source = rows::<Id>(&store, "select id from busy")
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
                db.run(format!(
                    "delete from busy where id % 2 = 1 and id % 5 = {}; insert ignore into busy values ({odd}), ({next})",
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
}

/// 30,000 rows in pages of 300. Every page goes straight to its first row, by an index for one column or for several, whatever its type is.
/// The session counts the rows that it reads.
async fn r35_every_page_begins_with_a_look_into_the_index(db: &My) {
    db.run(format!(
        "create table large (
            id bigint primary key, big bigint unsigned not null, day int not null, word varchar(40) not null, bin varchar(40) collate utf8mb4_bin not null,
            old varchar(40) character set latin1 not null, uid binary(16) not null, at datetime(6) not null, moment timestamp(6) not null,
            date date not null, price decimal(20, 4) not null, part double not null, note varchar(60) not null,
            unique key (big), unique key (day, id), unique key (word), unique key (bin), unique key (old), unique key (uid), unique key (at),
            unique key (moment), unique key (date, price), unique key (price), unique key (part)
        ) engine = innodb;
        insert into large select id, id, id % 50, concat('w', id), concat('w', id), concat('w', id),
            unhex(left(sha2(id, 256), 32)),
            timestamp('2020-01-01') + interval id minute, timestamp('2020-01-01') + interval id minute, date('2020-01-01') + interval id % 40 day, id / 8,
            id / 8e0, repeat('x', 50) from {}",
        numbers(30_000)
    ))
    .await;
    db.run("analyze table large").await;
    for keys in [
        &["id"][..],
        &["big"],
        &["day", "id"],
        &["word"],
        &["bin"],
        &["old"],
        &["uid"],
        &["at"],
        &["moment"],
        &["date", "price"],
        &["price"],
        &["part"],
    ] {
        let one = MySqlPoolOptions::new().max_connections(1);
        let pool = one.connect_lazy_with(db.options.clone());
        let source = rows::<Id>(pool.clone(), "select * from large where note <> ?");
        let source = source.bind("").page(300);
        let source = keys.iter().fold(source, |rows, key| rows.key(*key));
        let mut reader = source.open(None).await.unwrap();
        let before = rows_read(&pool).await;
        let mut count = 0;
        while let Some((row, _)) = reader.next().await.unwrap() {
            row.unwrap();
            count += 1;
        }
        assert_eq!(count, 30_000);
        let read = rows_read(&pool).await - before;
        // If the key is a text, the server reads each row of a page some ten times more, to compare it with the one before. From the first row
        // on it would be one and a half million in all.
        assert!(read < 500_000, "{keys:?}: {read} rows");
    }
}

async fn rows_read(pool: &sqlx::MySqlPool) -> i64 {
    let status = "show session status where variable_name in ('Handler_read_next', 'Handler_read_key', 'Handler_read_rnd', 'Handler_read_rnd_next',
        'Handler_read_first')";
    let rows = sqlx::raw_sql(status).fetch_all(pool).await.unwrap();
    let counts = rows.iter().map(|row| row.get::<String, _>(1));
    counts.map(|count| count.parse::<i64>().unwrap()).sum()
}

async fn r30_rows_that_cannot_be_read_are_refused(db: &My) {
    let store = copies(db).await;
    db.run(
        "set @@session.sql_mode = '';
         create table orders (id bigint, amount int, document json, price float, kind enum('z', 'a'), kinds set('z', 'a'), place point, day date, at datetime);
         insert into orders values (1, 2, '{}', 0.1, 'z', 'z', point(1, 1), '0000-00-00', '2026-00-00')",
    )
    .await;
    let all = "select * from orders";
    let czech = "select id, convert('a' using cp1250) collate cp1250_czech_cs as name from orders";
    // Without an index MariaDB forgets the case of the letters when it sorts these.
    let exact = match db.is_maria {
        true => {
            "select id, convert('a' using utf8mb4) collate utf8mb4_uca1400_as_cs as name from orders"
        }
        false => czech,
    };
    let zone = db.store(sessions("set time_zone = 'SYSTEM'"));
    db.run("create table moments (id bigint, at timestamp); insert into moments values (1, '2026-01-01')").await;
    for (source, kind, what) in [
        (rows(&store, all), ErrorKind::Misuse, "`.key(\"id\")`"),
        (
            rows(&store, all).key("id").page(0),
            ErrorKind::Misuse,
            "`page(0)`",
        ),
        (
            rows(&store, "select 1 as id; select 2 as id").key("id"),
            ErrorKind::Misuse,
            "more than one statement",
        ),
        (
            rows(&store, all).key("nobody"),
            ErrorKind::Function,
            "nobody",
        ),
        (
            rows(&store, all).key("price"),
            ErrorKind::Misuse,
            "the type `FLOAT`",
        ),
        (
            rows(&store, all).key("kind"),
            ErrorKind::Misuse,
            "cannot be sorted by `kind`",
        ),
        (
            rows(&store, all).key("kinds"),
            ErrorKind::Misuse,
            "cannot be sorted by `kinds`",
        ),
        (
            rows(&store, all).key("place"),
            ErrorKind::Misuse,
            "the type `GEOMETRY`",
        ),
        (
            rows(&store, czech).key("name"),
            ErrorKind::Misuse,
            "the collation `cp1250_czech_cs`",
        ),
        (
            rows(&store, exact).key("name"),
            ErrorKind::Misuse,
            "which the server sorts wrong",
        ),
        (
            rows(&zone, "select * from moments").key("at"),
            ErrorKind::Misuse,
            "the time zone `SYSTEM`",
        ),
        (
            rows(&store, "delete from orders").key("id"),
            ErrorKind::Function,
            "SQL syntax",
        ),
        (
            rows(&store, "select * from nowhere").key("id"),
            ErrorKind::Function,
            "nowhere",
        ),
        (
            rows(&store, "select id, id from orders").key("id"),
            ErrorKind::Function,
            "Duplicate column",
        ),
    ] {
        let end = copy(&store, &new_run(), source, 3, None).await;
        let error = end.expect_err(what);
        let text = format!("{error:?}");
        assert_eq!(error.kind(), kind, "{what}: {text}");
        assert!(
            text.contains(what) && text.contains("step `copy`"),
            "{what}: {text}"
        );
    }
    assert_eq!(ids(db, "select id from orders").await, [1]);
    // To MySQL this is no date, so no row would come after it. MariaDB can go on there.
    let source = rows(&store, all).key("day");
    match copy(&store, &new_run(), source, 3, None).await {
        Ok(()) => assert!(db.is_maria),
        Err(error) => {
            assert_eq!(error.kind(), ErrorKind::Misuse);
            let text = format!("{error:?}");
            assert!(
                !db.is_maria && text.contains("(`day`) is not the same any more"),
                "{text}"
            );
        }
    }
}

/// Somebody ends the connection that reads, before every page. That passes, and no row is read twice.
async fn r19_rows_are_read_on_after_a_connection_was_lost(db: &My) {
    let store = copies(db).await;
    db.run(format!(
        "create table orders as select * from {}",
        numbers(50)
    ))
    .await;
    // The pool does not look whether a connection is still there.
    let few = sessions("do get_lock(concat('reads ', database()), 0)").max_connections(1);
    let few = few
        .test_before_acquire(false)
        .connect_lazy_with(db.options.clone());
    let (run, cuts) = (new_run(), AtomicU64::new(0));
    let work = async |cx: Cx<MysqlTx>| {
        let source = rows::<Id>(few.clone(), "select id from orders")
            .key("id")
            .page(10);
        let ids = cx.step("copy").read(source).chunks(10);
        let write = async |tx: &mut MysqlTx, ids: &[i64]| {
            insert(tx, &run, ids.iter().copied()).await?;
            let cut = "kill connection is_used_lock(concat('reads ', database()))";
            if sqlx::raw_sql(cut).execute(&db.pool).await.is_ok() {
                cuts.fetch_add(1, Relaxed);
            }
            Ok(())
        };
        ids.map(async |id: Id| Ok(id.0)).write(write).await?;
        Ok(())
    };
    drop(Job::new("copy", &run).run(&store, work).await.unwrap());
    assert_eq!(copied(db, &run).await, (1..=50).collect::<Vec<_>>());
    assert!(cuts.into_inner() >= 4);
}

/// Every part has its own query, and two processes share them. One of them dies now and then.
async fn r35_the_parts_of_a_step_read_rows_beside_each_other(db: &My) {
    let stores = [copies(db).await, db.process().await];
    db.run(format!(
        "create table orders as select * from {}",
        numbers(400)
    ))
    .await;
    let (run, chunks) = (new_run(), AtomicU64::new(0));
    let work = async |store: &Mysql, cx: Cx<MysqlTx>| {
        let parts = cx.step("copy").parts(async || Ok((0..8).collect()));
        let each = async |part: Part<MysqlTx>, number: i64| {
            let sql = "select id from orders where id > ? and id <= ?";
            let orders = rows::<Id>(store, sql).key("id").page(9);
            let orders = orders.bind(50 * number).bind(50 * number + 50);
            let write = async |tx: &mut MysqlTx, ids: &[i64]| {
                if chunks.fetch_add(1, Relaxed) % 11 == 10 {
                    return Err("it dies".into());
                }
                insert(tx, &run, ids.iter().copied()).await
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
        let start = async |store: &Mysql| {
            let job = Job::new("copy", &run);
            job.run(store, async |cx| work(store, cx).await).await
        };
        if let (Ok(_), Ok(_)) = join(start(&stores[0]), start(&stores[1])).await {
            break;
        }
    }
    let mut copied = copied(db, &run).await;
    copied.sort_unstable();
    assert_eq!(copied, (1..=400).collect::<Vec<_>>());
}
