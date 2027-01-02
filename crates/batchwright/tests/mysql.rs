//! The checks of `batchwright_testkit::conformance` on MySQL and MariaDB, and what an error of them means.
//!
//! [`my`] says where the servers are.

mod my;

use batchwright::mysql::{self, Mysql, MysqlTx, SCHEMA, pool_options};
use batchwright::operate::operate_into;
use batchwright::store::{
    Cause, Claim, CommitError, Counts, Ending, Fut, Reject, RunQuery, RunState, Save, StepId,
    Store, Take, Work,
};
use batchwright::{Cx, Doubt, Error, ErrorKind, Job, Part, Result, Times, bad, fatal};
use batchwright_testkit::conformance::{Database, assert_causes, assert_seen_through, undone};
use batchwright_testkit::events::Events;
use batchwright_testkit::records::records;
use futures_util::future::{join, join_all};
use my::{MINUTE, My, SECOND, SHORT, begin};
use serde_json::{Value, json};
use sqlx::mysql::MySqlPoolOptions;
use sqlx::{AssertSqlSafe, Connection, MySqlConnection, MySqlPool};
use std::collections::{BTreeMap, HashSet};
use std::sync::Mutex;
use std::sync::atomic::{AtomicI64, Ordering::Relaxed};
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::{Instant, sleep, timeout};

mod conformance {
    mod on_mysql {
        batchwright_testkit::conformance!(crate::my::mysql);
    }
    mod on_mariadb {
        batchwright_testkit::conformance!(crate::my::mariadb);
    }
}

on_both! {
    r15_a_call_does_not_wait_long_for_connections_that_went_silent
    r15_a_call_that_was_cut_off_does_not_keep_its_place
    r15_a_call_with_little_time_does_not_try_all_connections_that_went_silent
    r15_a_question_about_a_transaction_does_not_hold_up_the_heartbeat
    r15_a_transaction_is_gone_when_its_server_has_vanished
    r15_a_transaction_is_gone_when_its_session_is_another_one
    r15_a_transaction_is_gone_when_its_function_waits_too_long
    r15_a_statement_that_nobody_waits_for_is_ended
    r15_what_a_dead_owner_has_begun_ends_when_the_part_has_the_next_one
    each_call_needs_the_rights_in_the_documentation
    the_queries_in_the_documentation_work
    the_role_in_the_documentation_has_enough_rights
    r11_a_take_reads_few_rows_whatever_the_server_knows_about_the_tables
    r11_a_take_that_sees_a_part_in_no_answer_looks_again
    r11_a_take_hears_that_an_owner_has_woken_up
    r38_a_note_that_waits_does_not_hold_up_the_heartbeat
    r11_the_engine_needs_no_connection_of_the_job
    r11_the_engine_has_two_connections_more_than_the_pool_may_have
    connections_that_are_too_old_are_replaced
    what_the_pool_does_with_a_new_connection_is_done_for_the_engine
    r20_whatever_ends_a_transaction_is_noticed
    r20_a_transaction_that_the_user_ended_is_noticed_although_the_tables_are_locked
    r20_the_answer_that_a_transaction_has_ended_comes_at_once
    r20_a_function_that_commits_and_then_fails_in_a_transaction_of_its_own_is_not_called_again
    r20_a_function_that_commits_and_hides_an_error_in_a_transaction_of_its_own_is_refused
    r20_a_table_that_a_function_makes_ends_its_transaction
    r20_the_session_says_at_which_isolation_level_a_function_works
    r20_a_function_can_begin_a_transaction_inside_of_its_own
    r20_a_writer_that_passes_over_an_error_saves_the_others_and_somebody_hears_of_it
    r20_a_table_without_transactions_keeps_what_was_undone
    r19_a_deadlock_that_a_function_passes_over_is_tried_again
    r19_parts_that_meet_in_the_same_rows_are_all_written_once
    r15_the_pool_does_not_wait_long_for_a_connection_that_went_silent
    r15_a_connection_that_went_silent_does_not_keep_its_place
    r21_errors_about_a_row_blame_the_data
    r19_passing_errors_are_known
    r21_errors_of_the_program_blame_nobody
    r19_a_transparent_error_does_not_hide_what_the_server_said
    r19_a_statement_that_is_too_large_says_so_in_the_end
    r21_a_value_that_does_not_fit_is_never_cut_off
    r6_tables_are_made_once
    r6_prepare_goes_on_wherever_it_was_cut_off
    r6_a_version_that_never_was_is_refused
    r5_a_start_makes_a_run_that_was_deleted_just_now
    r5_a_start_that_stood_still_makes_no_second_open_round
    r9_a_function_can_take_long_whatever_its_isolation_level
    r7_the_lease_of_a_part_that_is_done_means_nothing
    r15_parts_that_wait_for_a_connection_do_not_fail
    r21_a_function_finds_the_bad_rows_without_savepoints
    r15_the_functions_work_in_no_more_transactions_than_set
    a_store_is_made_from_an_address
    r31_an_error_says_that_the_server_refuses_connections
    r31_an_error_names_a_step_whose_name_is_too_long
    r20_what_a_function_sets_for_the_session_does_not_reach_the_next_one
    r19_a_time_limit_for_statements_ends_no_start_that_only_waits
    r21_check_notices_another_owner_whatever_the_isolation_level
    r21_going_back_notices_another_owner_whatever_the_isolation_level
    r21_the_last_change_counts_if_a_row_comes_twice_in_an_upsert
    r33_a_start_can_meet_the_moment_in_which_its_old_run_is_deleted
    r30_connections_with_another_character_set_are_refused
    r31_nothing_that_the_job_keeps_is_in_the_text_of_a_statement
    r21_each_item_is_written_or_undone_by_itself
    r21_each_blames_the_right_one_of_two_items
    r21_each_ends_with_an_error_that_is_not_about_an_item
    r21_each_can_be_inside_of_another_one
    r20_the_function_for_each_item_leaves_the_transaction_open
    r20_a_temporary_table_does_not_reach_the_next_function
    r31_a_result_that_is_too_large_for_the_server_says_so
    the_engine_works_whatever_the_modes_of_the_session_are
    r40_a_user_who_may_only_read_sees_everything
    r10_a_large_split_reads_few_rows_after_small_ones
    r19_a_row_that_somebody_keeps_is_waited_for_again
    r19_sessions_that_somebody_ends_cost_no_row
    r19_a_time_limit_for_statements_is_nothing_that_the_job_has_done
    r19_what_another_job_has_given_up_can_work_the_next_time
    r21_bad_rows_are_found_at_every_isolation_level
    r21_what_is_refused_costs_no_transaction
    r21_the_savepoints_of_a_writer_are_its_own
    r20_a_writer_that_goes_on_in_another_transaction_is_not_called_again
    r33_a_time_is_the_same_in_every_time_zone
    r33_no_question_makes_a_table_on_the_disk_of_the_server
}

/// These take the time that they need.
mod several {
    use crate::my;
    use batchwright_testkit::random::{self, Setting};

    /// A few random jobs that are always the same ones. See `batchwright_testkit::random` for how to run more of them.
    #[tokio::test]
    async fn r16_random_jobs_write_every_item_once_on_mysql() {
        let database = async |_| my::mysql().await;
        random::write::write(random::seeds(12), &Setting::in_real_time(), database).await;
    }

    #[tokio::test]
    async fn r16_random_jobs_write_every_item_once_on_mariadb() {
        let database = async |_| my::mariadb().await;
        random::write::write(random::seeds(12), &Setting::in_real_time(), database).await;
    }

    /// The same for jobs that send, with a receiver that remembers what it got.
    #[tokio::test]
    async fn r22_random_jobs_send_every_item_as_they_say_on_mysql() {
        let database = async |_| my::mysql().await;
        random::send::send(random::seeds(12), &Setting::in_real_time(), database).await;
    }

    #[tokio::test]
    async fn r22_random_jobs_send_every_item_as_they_say_on_mariadb() {
        let database = async |_| my::mariadb().await;
        random::send::send(random::seeds(12), &Setting::in_real_time(), database).await;
    }

    #[test]
    fn r11_random_jobs_are_done_by_several_processes_on_mysql() {
        random::many::many(random::seeds(8), 8, my::mysql);
    }

    #[test]
    fn r11_random_jobs_are_done_by_several_processes_on_mariadb() {
        random::many::many(random::seeds(8), 8, my::mariadb);
    }

    #[test]
    fn r15_a_call_from_outside_of_a_start_does_not_wait_without_an_end_on_mysql() {
        crate::in_hours(my::mysql());
    }

    #[test]
    fn r15_a_call_from_outside_of_a_start_does_not_wait_without_an_end_on_mariadb() {
        crate::in_hours(my::mariadb());
    }
}

/// How long a call may take that meets one silent connection, which has five seconds to answer.
const SOON: Duration = Duration::from_secs(9);

/// A statement that fails as if another transaction had been in the way.
const BUSY: &str =
    "signal sqlstate '40001' set mysql_errno = 1213, message_text = 'somebody is in the way'";

type Errors = Vec<(&'static str, sqlx::Error)>;

fn one_connection() -> MySqlPoolOptions {
    MySqlPoolOptions::new().max_connections(1)
}

/// Options for a pool whose sessions begin with this.
fn sessions(sql: &'static str) -> MySqlPoolOptions {
    MySqlPoolOptions::new().after_connect(move |connection, _| {
        Box::pin(async move { sqlx::raw_sql(sql).execute(connection).await.map(drop) })
    })
}

/// Some statements in a transaction of a function.
async fn in_tx(tx: &mut MysqlTx, sql: &str) -> Result<()> {
    let sql = AssertSqlSafe(sql.to_owned());
    sqlx::raw_sql(sql).execute(&mut **tx).await?;
    Ok(())
}

/// The number of a row that a function can look at, in a text.
async fn of_tx(tx: &mut MysqlTx, sql: &'static str) -> Result<String> {
    Ok(sqlx::query_scalar(sql).fetch_one(&mut **tx).await?)
}

/// Takes the only part of a new step.
async fn own(store: &Mysql) -> Claim {
    let opened = store.open("job", "1", &Value::Null, 1, MINUTE, false).await;
    let run = opened.expect("no run").run;
    let step = "step".into();
    let at = StepId { run, step };
    let split = store.split(&at, 1, &[Value::Null], None, &[], &[]).await;
    split.expect("no part");
    let taken = store.take(&at, 1, 1, MINUTE, &[], &[]).await;
    match taken.expect("nothing was taken") {
        Take::Part(claim) => claim,
        other => panic!("the part is free, but `take` says {other:?}"),
    }
}

/// The session of the transaction. There is one for each connection.
async fn session(tx: &mut MysqlTx) -> Result<i64> {
    let session = sqlx::query_scalar("select cast(connection_id() as signed)");
    Ok(session.fetch_one(&mut **tx).await?)
}

/// The sessions for so many transactions at the same time.
async fn all_sessions(store: &Mysql, transactions: usize) -> Vec<i64> {
    let (mut begun, mut all) = (vec![], vec![]);
    for _ in 0..transactions {
        let mut tx = begin(store, MINUTE).await;
        all.push(session(&mut tx).await.expect("no answer"));
        begun.push(tx);
    }
    for tx in begun {
        store.rollback(tx).await;
    }
    all.sort_unstable();
    all
}

/// A server has vanished, and another one is in its place. All connections of the engine are silent. The next
/// call finds that out with the first one, and does not try the others.
async fn r15_a_call_does_not_wait_long_for_connections_that_went_silent(db: &My) {
    let (pool, line) = db.line(MySqlPoolOptions::new().max_connections(4));
    let store = Mysql::new(pool);
    all_sessions(&store, 4).await;
    store.beat(1, MINUTE, &[]).await.expect("no heartbeat");
    line.silence();
    let (found, beat) = join(
        timeout(SOON, store.unfinished(1, "", &[])),
        timeout(SOON, store.beat(1, MINUTE, &[])),
    )
    .await;
    let found = found.expect("the call waits for a server that is not there");
    found.expect("no answer");
    let beat = beat.expect("the heartbeat waits for a server that is not there");
    beat.expect("no answer");
}

/// The same, but the connection was in use at that moment. A call that is cut off after that does not keep its place,
/// and neither does a transaction that is dropped. There is only one place.
async fn r15_a_call_that_was_cut_off_does_not_keep_its_place(db: &My) {
    let (pool, line) = db.line(one_connection());
    let store = Mysql::new(pool);
    for undone in [true, false] {
        let tx = begin(&store, MINUTE).await;
        line.silence();
        if undone {
            let undone = timeout(SHORT, store.rollback(tx)).await;
            assert!(undone.is_err(), "the server is still there");
        } else {
            drop(tx);
        }
        let next = timeout(SOON, begin(&store, MINUTE)).await;
        let next = next.expect("its place is still taken");
        store.rollback(next).await;
    }
}

/// With a short lease the engine does not let the first connection have its time to answer. The next call gets a new
/// one all the same, and does not try the other silent ones.
async fn r15_a_call_with_little_time_does_not_try_all_connections_that_went_silent(db: &My) {
    let (pool, line) = db.line(MySqlPoolOptions::new().max_connections(4));
    let store = Mysql::new(pool);
    all_sessions(&store, 4).await;
    line.silence();
    let first = timeout(SHORT, store.unfinished(1, "", &[])).await;
    assert!(first.is_err(), "the server is still there");
    let next = timeout(Duration::from_secs(4), store.unfinished(1, "", &[])).await;
    let next = next.expect("the call waits for a server that is not there");
    next.expect("no answer");
}

/// The answer to the question whether a transaction is still there takes a minute. A heartbeat comes through all the
/// same, or parts with shorter leases would get lost.
async fn r15_a_question_about_a_transaction_does_not_hold_up_the_heartbeat(db: &My) {
    let (pool, line) = db.line_of(MySqlPoolOptions::new(), "is_used_lock");
    let store = Mysql::new(pool);
    // The first question comes after two seconds, and gets two seconds.
    let tx = begin(&store, 6 * SECOND).await;
    line.hold();
    let beat = async {
        sleep(Duration::from_millis(2500)).await;
        timeout(SECOND, store.beat(1, MINUTE, &[])).await
    };
    tokio::select! {
        why = store.gone(&tx) => panic!("nobody has said that: {why}"),
        beat = beat => {
            let beat = beat.expect("the heartbeat waits for the answer to the question");
            beat.expect("no answer");
        }
    }
}

/// Somebody has locked a run and never lets it go. To the caller this is the same as a server that has vanished
/// after the first answer. Nobody else limits these calls. The sessions that have waited for the run are ended.
fn in_hours(database: impl Future<Output = Option<My>>) {
    batchwright_testkit::conformance::run_for(60 * MINUTE, database, async |db: &My| {
        let store = db.process().await;
        let opened = store.open("job", "1", &Value::Null, 1, MINUTE, false).await;
        opened.expect("no run");
        let lock = "start transaction; select * from batchwright_run for update";
        let other = db.begin(lock).await;
        let calls: [Fut<'_, Result<(), Error>>; 3] = [
            store.abandon("job", "1"),
            store.again("job", "1"),
            store.unblock("job", "1"),
        ];
        for mut call in calls {
            // The server can still be at work on the last one.
            let before = db.waiting().await;
            let since = Instant::now();
            tokio::select! {
                early = &mut call => panic!("it did not wait: {early:?}"),
                () = db.another_waits(&before) => {}
            }
            // Nothing happens any more but that time goes by.
            tokio::time::pause();
            let end = timeout(3 * MINUTE, &mut call).await;
            let took = since.elapsed();
            tokio::time::resume();
            assert!(took < 2 * MINUTE + SHORT, "it took {took:?}");
            let error = end.expect("it still waits").expect_err("the row is locked");
            assert_eq!(error.kind(), ErrorKind::Unavailable);
            let text = format!("{error:?}");
            assert!(text.contains("did not answer"), "{text}");
        }
        store.runs(&RunQuery::new()).await.expect("no answer");
        sleep(5 * SHORT).await;
        assert_eq!(db.waiting().await, [0; 0], "these wait for nobody");
        drop(other);
        store
            .abandon("job", "1")
            .await
            .expect("it can be made again");
    });
}

/// A server has vanished with a transaction. The function that works in it does not hear of that. The connection for
/// the questions was one to the old server, too, so there is no answer to the next one, which means nothing.
async fn r15_a_transaction_is_gone_when_its_server_has_vanished(db: &My) {
    let (pool, line) = db.line(MySqlPoolOptions::new());
    let store = Mysql::new(pool);
    let mut tx = begin(&store, 6 * SECOND).await;
    // Otherwise the server would end it after its lease.
    in_tx(&mut tx, "set session wait_timeout = 600")
        .await
        .expect("no answer");
    let mut gone = store.gone(&tx);
    // It asks every 2 seconds, and has the answer to the first question by then.
    let early = timeout(3 * SECOND, &mut gone).await;
    assert!(early.is_err(), "the server has it: {early:?}");
    line.silence();
    let early = timeout(4 * SECOND, &mut gone).await;
    assert!(early.is_err(), "the server still has it: {early:?}");
    db.end_sessions().await;
    let why = timeout(8 * SECOND, gone).await;
    let why = why.expect("nobody says that it is gone");
    assert!(why.to_string().contains("another server"), "{why}");
}

/// Another server knows nothing of the session, although it can have one with the same number. That is so as well if the function gives back
/// all locks of its session, which are not its own.
async fn r15_a_transaction_is_gone_when_its_session_is_another_one(db: &My) {
    let store = db.process().await;
    let mut tx = begin(&store, SECOND).await;
    in_tx(&mut tx, "do release_all_locks()")
        .await
        .expect("no answer");
    let why = timeout(SECOND, store.gone(&tx)).await;
    let why = why.expect("nobody says that it is gone");
    assert!(why.to_string().contains("another server"), "{why}");
}

/// The server has ended it, because it has heard nothing of the function for longer than the lease.
async fn r15_a_transaction_is_gone_when_its_function_waits_too_long(db: &My) {
    let store = db.process().await;
    let tx = begin(&store, SECOND).await;
    let why = timeout(3 * SECOND, store.gone(&tx)).await;
    let why = why.expect("nobody says that it is gone");
    assert!(why.to_string().contains("the `lease`"), "{why}");
}

/// A function is cut off in the middle of a statement. The server does not notice that nobody waits for it, and would keep the rows locked
/// for a minute. The next call of the same process ends it.
async fn r15_a_statement_that_nobody_waits_for_is_ended(db: &My) {
    let store = db.process().await;
    let mut tx = begin(&store, MINUTE).await;
    db.put(&mut tx, 1).await.expect("no row");
    let slow = timeout(3 * SHORT, in_tx(&mut tx, "select sleep(60)")).await;
    assert!(slow.is_err(), "it took no time");
    drop(tx);
    let impatient = "set innodb_lock_wait_timeout = 1; insert into `rows` values (1)";
    db.error(impatient).await;
    store.unfinished(1, "", &[]).await.expect("no answer");
    db.run(impatient).await;
}

/// The process has died in the middle of a statement, so nobody is there to end it. Whoever takes the part does that, and then finds no row
/// locked. It does not matter whether the lease has run out or the part was given back.
async fn r15_what_a_dead_owner_has_begun_ends_when_the_part_has_the_next_one(db: &My) {
    for (key, is_released) in [(1, false), (2, true)] {
        let (dead, next) = (db.process().await, db.process().await);
        let (at, start) = start_with(&dead, &key.to_string(), "step", 1).await;
        let owner = NUMBERS.fetch_add(1, Relaxed);
        let lease = if is_released { MINUTE } else { SHORT };
        let taken = dead.take(&at, start, owner, lease, &[], &[]).await;
        let Take::Part(claim) = taken.expect("no part") else {
            panic!("the part is free");
        };
        let mut tx = dead.begin(&claim).await.expect("no transaction");
        db.put(&mut tx, key).await.expect("no row");
        let slow = timeout(3 * SHORT, in_tx(&mut tx, "select sleep(60)")).await;
        assert!(slow.is_err(), "it took no time");
        if is_released {
            next.release(owner).await.expect("no answer");
        }
        // Without its last words.
        std::mem::forget(tx);
        let owner = NUMBERS.fetch_add(1, Relaxed);
        let taken = next.take(&at, start, owner, MINUTE, &[], &[]).await;
        let Take::Part(claim) = taken.expect("no part") else {
            panic!("the part is free");
        };
        let mut tx = next.begin(&claim).await.expect("no transaction");
        let put = timeout(5 * SECOND, db.put(&mut tx, key)).await;
        put.expect("the row is locked").expect("no row");
        let save = Save {
            seq: 1,
            done: true,
            ..Save::default()
        };
        next.commit(tx, &claim, &save)
            .await
            .expect("nobody else has it");
    }
    assert_eq!(db.rows().await, [1, 2]);
}

/// The page that says what rights a user needs.
const TABLES: &str = include_str!("../../../docs/tables.md");

/// The part of it about these servers.
fn on_this_page() -> &'static str {
    let (_, page) = TABLES
        .split_once("## In MySQL and MariaDB")
        .expect("there is such a part");
    page.split("\n## ").next().unwrap_or(page)
}

/// The rights with each table that each call needs: pairs of a right and a table.
fn rights_of_calls() -> Vec<(String, Vec<(&'static str, &'static str)>)> {
    let cells = |line: &'static str| line.trim_matches('|').split('|').map(str::trim);
    let lines = on_this_page().lines();
    let mut table = lines.skip_while(|line| !line.starts_with("| Call | version |"));
    let names: Vec<_> = cells(table.next().expect("no table")).skip(1).collect();
    let rows = table.skip(1).take_while(|line| line.starts_with('|'));
    let rows = rows.flat_map(|row| {
        let mut cells = cells(row);
        let calls = cells.next().expect("no call").split(", ");
        let cells = names.iter().zip(cells);
        let rights = cells.flat_map(|(table, rights)| {
            let rights = rights.split_whitespace().map(|right| match right {
                "S" => "select",
                "I" => "insert",
                "U" => "update",
                "D" => "delete",
                other => panic!("there is no right {other}"),
            });
            rights.map(move |right| (right, *table))
        });
        let rights: Vec<_> = rights.collect();
        calls.map(move |call| (call.trim_matches('`').to_owned(), rights.clone()))
    });
    rows.collect()
}

/// For starts and owners, of which no two have the same one.
static NUMBERS: AtomicI64 = AtomicI64::new(1_000_000);

/// Everything that a start can do with our tables, one after the other: a step that had another name before, in which an item is set aside,
/// and one that may have sent something and has no result.
async fn whole_start(store: &Mysql, key: &str) -> Result<()> {
    let text = |error: CommitError| format!("{error:?}");
    let (start, params) = (NUMBERS.fetch_add(1, Relaxed), json!(1));
    let opened = store.open("job", key, &params, start, MINUTE, true);
    let run = opened.await?.run;
    store.unfinished(run, "", &[]).await?;
    store.begun(run, "load[0] > ").await?;
    for (step, formerly) in [("load", vec!["read".to_owned()]), ("send", vec![])] {
        let at = StepId {
            run,
            step: step.into(),
        };
        let owner = NUMBERS.fetch_add(1, Relaxed);
        let inputs = [Value::Null];
        let split = store.split(&at, start, &inputs, None, &[], &formerly);
        split.await?;
        let taken = store.take(&at, start, owner, MINUTE, &[], &[]).await?;
        let Take::Part(claim) = taken else {
            return Err(format!("nothing was taken: {taken:?}").into());
        };
        store.beat(start, MINUTE, &[(owner, MINUTE)]).await?;
        let is_load = step == "load";
        let aside = Reject {
            position: json!(7),
            kind: "work",
            reason: "it is broken".into(),
            item: None,
        };
        let save = Save {
            seq: 1,
            sending: (!is_load).then(|| json!({ "maybe": [1, 2] })),
            rejects: Vec::from_iter(is_load.then_some(aside)),
            done: is_load,
            ..Save::default()
        };
        let mut tx = store.begin(&claim).await?;
        store.check(&mut tx, &claim).await.map_err(text)?;
        store.rollback(tx).await;
        let tx = store.begin(&claim).await?;
        store.commit(tx, &claim, &save).await.map_err(text)?;
        store.settle(&claim, 1).await?;
        store.release(owner).await?;
        if !is_load {
            store.fail(&at, start, "it has failed", &[]).await?;
        }
        store.rejected(&at).await?;
        store.done(&at).await?;
        store.note(run, start, &[work(step)]).await?;
    }
    let ending = Ending::Completed(Value::Null);
    let left = undone(store.finish(run, start, &ending, &[]).await?);
    assert_eq!(left, [""; 0]);
    Ok(())
}

/// A run with rows in each table, with a step `left` that is not done.
async fn run_for_calls(store: &Mysql, key: &str) -> Result<i64> {
    whole_start(store, key).await?;
    store.again("job", key).await?;
    let (at, start) = start_with(store, key, "left", 2).await;
    let owner = NUMBERS.fetch_add(1, Relaxed);
    let taken = store.take(&at, start, owner, MINUTE, &[], &[]).await?;
    let Take::Part(claim) = taken else {
        return Err(format!("nothing was taken: {taken:?}").into());
    };
    let save = Save {
        seq: 1,
        sending: Some(json!({ "maybe": [1] })),
        ..Save::default()
    };
    let saved = store.commit(store.begin(&claim).await?, &claim, &save);
    saved.await.map_err(|error| format!("{error:?}"))?;
    store.release(owner).await?;
    store.note(at.run, start, &[work("left")]).await?;
    Ok(at.run)
}

/// Makes a call that is in the documentation.
async fn make_call(store: &Mysql, call: &str, key: &str, run: i64) -> Result<()> {
    let new = RunQuery::new;
    match call {
        "a start" => whole_start(store, key).await?,
        "find(..)" => drop(store.find("job", key).await?),
        "runs(..)" => {
            drop(store.runs(&new().job("job").key(key)).await?);
            drop(store.runs(&new().open().idle(SHORT)).await?);
            drop(store.runs(&new().unclean().ended_before(SHORT)).await?);
        }
        "starts(..)" => drop(store.starts(run, 10).await?),
        "steps(..)" => drop(store.steps(run).await?),
        "rejects(..)" => drop(store.rejects(run, 0, 10).await?),
        "stop(..)" => drop(store.stop("job", key).await?),
        "unblock(..)" => store.unblock("job", key).await?,
        "drop_step(..)" => store.drop_step("job", key, "left").await?,
        "abandon(..)" => store.abandon("job", key).await?,
        "again(..)" => store.again("job", key).await?,
        "delete(..)" => drop(store.delete(Duration::ZERO).await?),
        _ => panic!("nobody knows how to call {call}"),
    }
    Ok(())
}

/// Each call works for a user that has exactly the rights in the documentation, and for none that misses one of them.
async fn each_call_needs_the_rights_in_the_documentation(db: &My) {
    let owner = db.process().await;
    let role = db.role("").await;
    let change = async |verb: &str, rights: &[(&str, &str)], to: &str| {
        for (right, table) in rights {
            let (name, user) = (&db.name, db.user());
            db.run(format!(
                "{verb} {right} on {name}.batchwright_{table} {to} {user}"
            ))
            .await;
        }
    };
    // Otherwise it may not even choose the database.
    db.run(format!(
        "create table nothing (id int); grant select on nothing to {}",
        db.user()
    ))
    .await;
    for (call, rights) in rights_of_calls() {
        let run = run_for_calls(&owner, &call).await.expect(&call);
        if ["a start", "again(..)", "delete(..)"].contains(&&*call) {
            owner.abandon("job", &call).await.expect(&call);
        }
        if call == "a start" {
            owner.again("job", &call).await.expect(&call);
        }
        // Another one each time, because a session keeps what it knows about the rights for a while.
        let store = || Mysql::new(one_connection().connect_lazy_with(role.clone()));
        change("grant", &rights, "to").await;
        for (number, right) in rights.iter().enumerate() {
            // To lock a row it is enough for this server that it can be read.
            let only_locks = ["stop(..)", "drop_step(..)", "again(..)"].contains(&&*call);
            if db.is_maria && only_locks && *right == ("update", "run") {
                continue;
            }
            change("revoke", &[*right], "from").await;
            let key = match &*call {
                "a start" => format!("{number}"),
                _ => call.clone(),
            };
            let without = make_call(&store(), &call, &key, run).await;
            let Err(error) = without else {
                panic!("{call} does not need {right:?}");
            };
            let error = format!("{error:?}");
            assert!(error.contains("command denied"), "{call}: {error}");
            change("grant", &[*right], "to").await;
        }
        let all = make_call(&store(), &call, &call, run).await;
        all.unwrap_or_else(|e| panic!("{call} needs more: {e:?}"));
        change("revoke", &rights, "from").await;
    }
}

/// Whoever copies a query out of the documentation gets an answer.
async fn the_queries_in_the_documentation_work(db: &My) {
    let store = db.process().await;
    run_for_calls(&store, "2026-12-27").await.expect("no run");
    let blocks = on_this_page().split("```sql").skip(1);
    let blocks = blocks.map(|block| block.split("```").next().unwrap_or(block).trim());
    let queries: Vec<_> = blocks
        .filter(|sql| !sql.starts_with("create user"))
        .collect();
    for &sql in &queries {
        let answer = sqlx::raw_sql(AssertSqlSafe(sql.to_owned()))
            .fetch_all(&db.pool)
            .await;
        answer.unwrap_or_else(|e| panic!("{e}:\n{sql}"));
    }
    assert!(queries.len() > 5, "only {}", queries.len());
}

/// The statements in the documentation make a user that can do everything but change the tables: all the calls, and a job with items that are
/// set aside, a step that has failed and a heartbeat.
async fn the_role_in_the_documentation_has_enough_rights(db: &My) {
    let (_, rights) = on_this_page()
        .split_once("create user shop_batch")
        .expect("no user");
    let (password, rights) = rights.split_once(';').expect("no end");
    assert!(password.contains("identified by"), "{password}");
    let (rights, _) = rights.split_once("```").expect("no end");
    let rights = rights
        .replace("shop_batch", "{user}")
        .replace("shop.", &format!("{}.", db.name));
    let role = db.role(&rights).await;
    db.run(format!("grant insert on `rows` to {}", db.user()))
        .await;
    let store = Mysql::new(pool_options().connect_lazy_with(role));
    store.prepare().await.expect("nothing is missing");
    for (call, _) in rights_of_calls() {
        let run = run_for_calls(&store, &call).await.expect(&call);
        if ["again(..)", "delete(..)"].contains(&&*call) {
            store.abandon("job", &call).await.expect(&call);
        }
        let key = format!("for {call}");
        let key = if call == "a start" { &key } else { &call };
        make_call(&store, &call, key, run).await.expect(&call);
    }

    let job = Job::new("job", "1").alone().lease(SECOND);
    let work = async |cx: Cx<MysqlTx>| {
        let parts = cx.step("files").formerly("old");
        let parts = parts.parts(async || Ok(vec![0, 100]));
        let each = async |part: Part<MysqlTx>, first: i64| {
            let rows = part.step("load").read(records(first + 1..=first + 7));
            let rows = rows.chunks(3).max_rejects(1).map(async |n| match n % 100 {
                5 => Err("it is a bad one".into()),
                _ => Ok(n),
            });
            rows.write(insert).await?;
            // Longer than until the next heartbeat.
            let wait = part.step("wait").run(async |_| {
                sleep(10 * SHORT).await;
                Ok(())
            });
            wait.await?;
            Ok(())
        };
        let counts = parts.each(2, each).await?;
        let mails = cx.step("mails").read(records(1..=5)).chunks(2);
        let send = async |_: &[i64], _| Err("the mail server is broken".into());
        if let Err(error) = mails.send(Doubt::Record, send).await {
            cx.go_on_without(error).await?;
        }
        Ok(counts.written)
    };
    let report = job.run(&store, work).await.expect("it has enough rights");
    assert_eq!(report.value, 12);
    let run = store.find("job", "1").await.expect("no answer");
    let run = run.expect("no run");
    assert_eq!((run.state.as_str(), run.left_out), ("completed", 1));
    assert_eq!((run.counts.rejected, run.counts.in_doubt), (2, 2));
}

/// The usual writer.
async fn insert(tx: &mut MysqlTx, rows: &[i64]) -> Result<()> {
    let mut query = sqlx::QueryBuilder::new("insert into `rows` ");
    query.push_values(rows, |mut row, id| {
        row.push_bind(*id);
    });
    query.build().execute(&mut **tx).await?;
    Ok(())
}

/// What a start has done for this step.
fn work(step: &str) -> Work {
    Work {
        step: step.into(),
        began: SHORT,
        ended: None,
        ending: None,
        failure: None,
        parts: 1,
        counts: Counts::default(),
        times: Times::default(),
    }
}

/// A start with a step that has so many parts.
async fn start_with(store: &Mysql, key: &str, step: &str, parts: usize) -> (StepId, i64) {
    let start = NUMBERS.fetch_add(1, Relaxed);
    let opened = store.open("job", key, &Value::Null, start, MINUTE, false);
    let run = opened.await.expect("no run").run;
    let at = StepId {
        run,
        step: step.into(),
    };
    let inputs = vec![Value::Null; parts];
    let split = store.split(&at, start, &inputs, None, &[], &[]).await;
    assert_eq!(split.expect("no parts"), [""; 0]);
    (at, start)
}

/// Takes so many parts, after a step that was done before.
async fn take_some(store: &Mysql, (at, start): &(StepId, i64), seen: &[String], count: i64) {
    for _ in 0..count {
        let owner = NUMBERS.fetch_add(1, Relaxed);
        let taken = store.take(at, *start, owner, MINUTE, &[], seen).await;
        let taken = taken.expect("nothing was taken");
        assert!(matches!(taken, Take::Part(_)), "{taken:?}");
    }
}

/// To take one of 3,000 parts the server reads a few rows, and so it does whatever it knows about the tables: nothing at all, that they
/// were empty, or that there were other runs on which nobody works or somebody works on everything. The session counts what it reads.
async fn r11_a_take_reads_few_rows_whatever_the_server_knows_about_the_tables(db: &My) {
    for known in ["nothing", "empty", "other runs", "busy ones"] {
        let store = db.store(one_connection());
        if known == "empty" {
            db.run("analyze table batchwright_lease, batchwright_part")
                .await;
        }
        if ["other runs", "busy ones"].contains(&known) {
            for run in 0..20 {
                let start = start_with(&store, &format!("{known} {run}"), "step", 50).await;
                if known == "busy ones" {
                    take_some(&store, &start, &[], 50).await;
                }
            }
            db.run("analyze table batchwright_lease, batchwright_part")
                .await;
        }
        let start = start_with(&store, known, "before", 0).await.1;
        let (at, _) = start_with(&store, known, "step", 3_000).await;
        let before = rows_read(&store).await;
        take_some(&store, &(at, start), &["before".into()], 50).await;
        let read = rows_read(&store).await - before;
        // The answers to `show status` are some hundred rows themselves.
        assert!(read < 15_000, "{known}: {read} rows were read to take 50");
    }
}

/// A take asks several questions, and somebody can take a part between two of them. Here the part is not there yet for the first questions, and
/// the last one waits until it is. Then it is neither done, nor has anybody given it up, nor is the run closed.
async fn r11_a_take_that_sees_a_part_in_no_answer_looks_again(db: &My) {
    let store = db.process().await;
    for (key, given_up) in [("one", false), ("another", true)] {
        let (at, start) = start_with(&store, key, "step", 2).await;
        if given_up {
            let lost = format!(
                "update batchwright_lease set vanished = 5 where run = {} and part = 0",
                at.run
            );
            db.run(lost).await;
        } else {
            take_some(&store, &(at.clone(), start), &[], 1).await;
            db.run(format!(
                "update batchwright_part set done = 1 where run = {} and part = 0",
                at.run
            ))
            .await;
        }
        let its = format!("where run = {} and part = 1", at.run);
        db.run(format!(
            "create table kept_{key} as select * from batchwright_part {its}; delete from batchwright_part {its}"
        ))
        .await;
        let mut other = db.begin("lock tables batchwright_step write").await;
        let owner = NUMBERS.fetch_add(1, Relaxed);
        let comes = async {
            db.another_waits(&[]).await;
            db.run(format!(
                "insert into batchwright_part select * from kept_{key}"
            ))
            .await;
            let unlocked = sqlx::raw_sql("unlock tables").execute(&mut other).await;
            unlocked.expect("no end");
        };
        let (taken, ()) = join(store.take(&at, start, owner, MINUTE, &[], &[]), comes).await;
        match taken.expect("no answer") {
            Take::Part(claim) => assert_eq!(claim.part, 1),
            other => panic!("given up: {given_up}, the part is free, but `take` says {other:?}"),
        }
    }
}

/// The last of five owners stood still, and its lease is over. So the part is given up when a take begins to ask. Then the owner wakes up: it is
/// done with the part, has saved a chunk, or renews its lease. What was so before is no reason to say that the step is given up.
async fn r11_a_take_hears_that_an_owner_has_woken_up(db: &My) {
    let (pool, line) = db.line_of(MySqlPoolOptions::new(), "select parts from");
    let (slow, store) = (Mysql::new(pool), db.process().await);
    for (now, expected) in [("done", "done"), ("saved", "a part"), ("renewed", "wait")] {
        let (at, start) = start_with(&store, now, "step", 1).await;
        let owner = NUMBERS.fetch_add(1, Relaxed);
        let taken = store.take(&at, start, owner, MINUTE, &[], &[]).await;
        let Take::Part(claim) = taken.expect("nothing was taken") else {
            panic!("the part is free");
        };
        let stood_still = format!(
            "update batchwright_lease set vanished = 4, until = '2000-01-01' where run = {}",
            at.run
        );
        db.run(stood_still).await;
        let tx = store.begin(&claim).await.expect("no transaction");
        line.hold();
        let wakes_up = async {
            line.holds().await;
            if now == "renewed" {
                store.rollback(tx).await;
                let beat = store.beat(start, MINUTE, &[(owner, MINUTE)]).await;
                assert_eq!(beat.expect("no answer").lost, [0; 0]);
            } else {
                let save = Save {
                    seq: 1,
                    done: now == "done",
                    ..Save::default()
                };
                let saved = store.commit(tx, &claim, &save).await;
                saved.expect("nobody else has the part");
            }
            line.go();
        };
        let next = NUMBERS.fetch_add(1, Relaxed);
        let (taken, ()) = join(slow.take(&at, start, next, MINUTE, &[], &[]), wakes_up).await;
        let taken = taken.expect("no answer");
        let hears = match &taken {
            Take::Done(_) => "done",
            Take::Wait => "wait",
            Take::Part(_) => "a part",
            _ => "something else",
        };
        assert_eq!(hears, expected, "{now}: {taken:?}");
    }
}

/// How many rows the session has read so far. The store uses the same one for everything here.
async fn rows_read(store: &Mysql) -> i64 {
    let mut tx = begin(store, MINUTE).await;
    let status = "show session status where variable_name like 'Handler_read%'";
    let rows = sqlx::raw_sql(status).fetch_all(&mut *tx).await;
    let rows = rows.expect("no answer");
    store.rollback(tx).await;
    let count = rows.iter().map(|row| sqlx::Row::get::<String, _>(row, 1));
    count
        .map(|count| count.parse::<i64>().expect("a number"))
        .sum()
}

/// Somebody has locked the table with the history, and nothing else. The note waits for that, and the heartbeat does not.
async fn r38_a_note_that_waits_does_not_hold_up_the_heartbeat(db: &My) {
    let store = db.process().await;
    let (at, start) = start_with(&store, "key", "step", 1).await;
    let mut other = db.begin("lock tables batchwright_work write").await;
    let work = [work("step")];
    let mut note = store.note(at.run, start, &work);
    let early = timeout(5 * SHORT, &mut note).await;
    assert!(early.is_err(), "it did not wait: {early:?}");
    for _ in 0..3 {
        let beat = timeout(SOON, store.beat(start, MINUTE, &[])).await;
        beat.expect("it waits for the note").expect("no answer");
    }
    let unlocked = sqlx::raw_sql("unlock tables").execute(&mut other).await;
    unlocked.expect("no end");
    note.await.expect("the table is free");
    assert_eq!(db.table("work").await.len(), 1);
}

/// The job has used up the pool, and the engine does all its work all the same.
async fn r11_the_engine_needs_no_connection_of_the_job(db: &My) {
    let pool = one_connection().connect_lazy_with(db.options.clone());
    let used = pool.acquire().await.expect("no connection");
    let work = async |cx: Cx<MysqlTx>| {
        let step = cx.step("step");
        step.tx(async |tx| db.put(tx, 1).await).await?;
        Ok(())
    };
    let store = Mysql::new(pool);
    let done = Job::new("job", 1).patience(SHORT).run(&store, work).await;
    let _ = done.expect("the engine waits for the job");
    drop(used);
    assert_eq!(db.rows().await, [1]);
}

/// The connections are used again after each end of a transaction, and there are never more of them than the pool
/// may have and two more.
async fn r11_the_engine_has_two_connections_more_than_the_pool_may_have(db: &My) {
    let store = db.store(MySqlPoolOptions::new().max_connections(2));
    store.prepare().await.expect("no tables");
    let before = all_sessions(&store, 4).await;
    let mut used = vec![];
    for _ in 0..4 {
        used.push(begin(&store, MINUTE).await);
    }
    let fifth = timeout(5 * SHORT, store.unfinished(1, "", &[])).await;
    fifth.expect_err("there is a fifth one");
    for tx in used {
        store.rollback(tx).await;
    }
    assert_eq!(all_sessions(&store, 4).await, before);

    let work = async |cx: Cx<MysqlTx>| {
        let mut sessions = vec![];
        for n in 0..8 {
            let step = cx.step(format!("step {n}"));
            sessions.push(step.tx(session).await?);
        }
        Ok(sessions)
    };
    let done = Job::new("job", 1).run(&store, work).await;
    let done = done.expect("the job failed").value;
    assert!(
        done.iter().all(|session| before.contains(session)),
        "{done:?} are not all in {before:?}"
    );
}

/// As the pool would do it.
async fn connections_that_are_too_old_are_replaced(db: &My) {
    let idle = MySqlPoolOptions::new().idle_timeout(SHORT);
    let old = MySqlPoolOptions::new().max_lifetime(SHORT);
    for options in [idle, old] {
        let store = db.store(options);
        let before = all_sessions(&store, 1).await;
        sleep(2 * SHORT).await;
        assert_ne!(all_sessions(&store, 1).await, before);
    }
}

/// It can say where the tables are, for example. They are found there, whatever a function does with its session.
async fn what_the_pool_does_with_a_new_connection_is_done_for_the_engine(db: &My) {
    let other = format!("{}_other", db.name);
    db.run(format!(
        "create database {other}; create table {other}.mine (id bigint)"
    ))
    .await;
    let (this, database) = (db.name.clone(), other.clone());
    let options = MySqlPoolOptions::new().after_connect(move |connection, _| {
        let choose = AssertSqlSafe(format!("use {database}"));
        Box::pin(async move { sqlx::raw_sql(choose).execute(connection).await.map(drop) })
    });
    let store = db.store(options);
    store.prepare().await.expect("the tables cannot be made");
    let work = async |cx: Cx<MysqlTx>| {
        let work = async |tx: &mut MysqlTx| {
            in_tx(tx, &format!("insert into mine values (1); use {this}")).await
        };
        Ok(cx.step("step").tx(work).await?)
    };
    let done = Job::new("job", 1).run(&store, work).await;
    let _ = done.expect("the job does not find its table");
    assert_eq!(db.table("run").await.len(), 0, "it was the other one");
    let rows = format!("select count(*) from {other}.mine");
    assert_eq!(db.ask(rows).await, 1);
    db.run(format!("drop database {other}")).await;
}

/// Each statement that commits what was done before it, and each that undoes it. After a statement that has failed the transaction goes on, so
/// that is none of them. All of these use the same connection, one after the other.
async fn r20_whatever_ends_a_transaction_is_noticed(db: &My) {
    let store = db.store(one_connection());
    let claim = own(&store).await;
    db.run("create table more (id bigint primary key) engine = innodb")
        .await;
    let (mut row, mut kept) = (0, vec![]);
    for (does, ended) in [
        ("do 1", None),
        ("savepoint here; rollback to here", None),
        ("create temporary table if not exists mine (id int)", None),
        ("commit", Some(true)),
        ("commit; start transaction", Some(true)),
        ("start transaction", Some(true)),
        ("rollback", Some(false)),
        ("rollback; start transaction", Some(false)),
        ("rollback and chain", Some(false)),
        ("set autocommit = 1", Some(true)),
        ("create table if not exists another (id int)", Some(true)),
        ("alter table more comment 'changed'", Some(true)),
        ("truncate more", Some(true)),
        ("lock tables `rows` write", Some(true)),
        ("analyze table more", Some(true)),
        ("do 1", None),
    ] {
        for (fails, saves) in [(false, false), (false, true), (true, false), (true, true)] {
            let mut tx = store.begin(&claim).await.expect("no transaction");
            row += 1;
            db.put(&mut tx, row).await.expect("no row");
            in_tx(&mut tx, does).await.expect(does);
            if fails {
                let failed = in_tx(&mut tx, "insert into nothing values (1)").await;
                failed.expect_err("there is no such table");
            }
            // A number that is not the next one, so that nothing is saved.
            let save = Save {
                seq: 9,
                ..Save::default()
            };
            let answer = match saves {
                true => store.commit(tx, &claim, &save).await,
                false => {
                    let checked = store.check(&mut tx, &claim).await;
                    store.rollback(tx).await;
                    checked
                }
            };
            let text = format!("`{does}`, fails: {fails}, saves: {saves}: {answer:?}");
            match (ended, answer) {
                (Some(was_kept), Err(CommitError::Ended)) => {
                    if was_kept {
                        kept.push(row);
                    }
                }
                (None, Err(CommitError::NotOwner)) => assert!(saves, "{text}"),
                (None, Ok(())) => assert!(!saves, "{text}"),
                _ => panic!("{text}"),
            }
        }
    }
    assert_eq!(db.rows().await, kept);
    assert_eq!(db.table("part").await[0]["seq"], 0, "something was saved");
}

/// Somebody else has locked the tables of the engine. What the session and the mark of the transaction say does not have to wait for them.
async fn r20_a_transaction_that_the_user_ended_is_noticed_although_the_tables_are_locked(db: &My) {
    let store = db.process().await;
    let claim = own(&store).await;
    for (does, ended) in [
        ("commit", true),
        ("rollback", true),
        ("commit; start transaction", true),
        ("do 1", false),
    ] {
        let mut tx = store.begin(&claim).await.expect("no transaction");
        in_tx(&mut tx, does).await.expect(does);
        let lock =
            "lock tables batchwright_lease write, batchwright_part write, batchwright_run write";
        let other = db.begin(lock).await;
        let checked = timeout(5 * SHORT, store.check(&mut tx, &claim)).await;
        drop(other);
        store.rollback(tx).await;
        match checked {
            Ok(Err(CommitError::Ended)) => assert!(ended, "{does}"),
            Err(_) => assert!(!ended, "{does}: it waits"),
            other => panic!("{does}: {other:?}"),
        }
    }
}

/// The step could be cut off while the store waits for something else, and then nobody would hear what the function has
/// done.
async fn r20_the_answer_that_a_transaction_has_ended_comes_at_once(db: &My) {
    let (pool, line) = db.line_of(MySqlPoolOptions::new(), "do release_lock");
    let store = Mysql::new(pool);
    let claim = own(&store).await;
    for does in ["commit", "commit; start transaction", "rollback"] {
        let mut tx = store.begin(&claim).await.expect("no transaction");
        in_tx(&mut tx, does).await.expect(does);
        // Only the last message has this in it, and the one that undoes what is left.
        let save = Save {
            seq: 9,
            ..Save::default()
        };
        line.hold();
        let answer = timeout(20 * SHORT, store.commit(tx, &claim, &save)).await;
        line.go();
        assert!(
            matches!(answer, Ok(Err(CommitError::Ended))),
            "{does}: {answer:?}"
        );
    }
}

/// The error of its last statement says that the same can work the next time. But what it has committed itself would
/// be there twice.
async fn r20_a_function_that_commits_and_then_fails_in_a_transaction_of_its_own_is_not_called_again(
    db: &My,
) {
    let store = db.process().await;
    let calls = AtomicI64::new(0);
    let work = async |cx: Cx<MysqlTx>| {
        let work = async |tx: &mut MysqlTx| {
            db.put(tx, calls.fetch_add(1, Relaxed)).await?;
            in_tx(tx, "commit; start transaction").await?;
            in_tx(tx, BUSY).await
        };
        Ok(cx.step("step").tx(work).await?)
    };
    let ended = Job::new("job", 1).run(&store, work).await;
    let error = ended.expect_err("the function has ended the transaction");
    assert_eq!(error.kind(), ErrorKind::Misuse, "{error}");
    assert_eq!(db.rows().await, [0]);
}

/// It does not even say that something has failed. Then the engine is the first to hear of it, when it saves.
async fn r20_a_function_that_commits_and_hides_an_error_in_a_transaction_of_its_own_is_refused(
    db: &My,
) {
    let store = db.process().await;
    let work = async |cx: Cx<MysqlTx>| {
        let work = async |tx: &mut MysqlTx| {
            in_tx(tx, "commit; start transaction").await?;
            let _ = in_tx(tx, BUSY).await;
            Ok(())
        };
        Ok(cx.step("step").tx(work).await?)
    };
    let ended = Job::new("job", 1).run(&store, work).await;
    let error = ended.expect_err("the function has ended the transaction");
    assert_eq!(error.kind(), ErrorKind::Misuse, "{error}");
}

/// Nobody who writes `truncate` or `create table` thinks of a commit. The chunk is refused, in this start and in the next one. Two processes
/// and a step with parts do not change that, and the parts that are right are done.
async fn r20_a_table_that_a_function_makes_ends_its_transaction(db: &My) {
    db.run("create table total (day int primary key) engine = innodb")
        .await;
    for start in 1..=2 {
        let processes = [db.process().await, db.process().await];
        let work = async |cx: Cx<MysqlTx>| {
            let days = cx.step("days").parts(async || Ok((1..=4).collect()));
            let each = async |part: Part<MysqlTx>, day: i64| {
                let work = async |tx: &mut MysqlTx| {
                    if day == 3 {
                        in_tx(tx, "truncate total").await?;
                    }
                    db.put(tx, 10 * start + day).await
                };
                Ok(part.tx(work).await?)
            };
            days.each(2, each).await?;
            Ok(())
        };
        let starts = processes
            .iter()
            .map(|store| Job::new("job", 1).run(store, work));
        for ended in join_all(starts).await {
            let error = ended.expect_err("one of the parts cannot be done");
            let text = format!("{error:?}");
            assert!(
                text.contains("has ended the transaction"),
                "{start}: {text}"
            );
        }
    }
    // The part that is wrong has written nothing, because its row came after the end of the transaction.
    assert_eq!(db.rows().await, [11, 12, 14]);
}

/// The transaction has begun before the function is called, so its level cannot be changed any more. It is that of the session.
async fn r20_the_session_says_at_which_isolation_level_a_function_works(db: &My) {
    for (key, set, expected) in [
        (1, "do 1", "REPEATABLE-READ"),
        (
            2,
            "set session transaction isolation level read committed",
            "READ-COMMITTED",
        ),
        (
            3,
            "set session transaction isolation level serializable",
            "SERIALIZABLE",
        ),
    ] {
        let store = db.store(sessions(set));
        let work = async |cx: Cx<MysqlTx>| {
            let work = async |tx: &mut MysqlTx| {
                let late = in_tx(tx, "set transaction isolation level read uncommitted").await;
                late.expect_err("the transaction has begun");
                of_tx(tx, "select @@session.transaction_isolation").await
            };
            // The engine has used the same sessions in between, at a level of its own.
            cx.step("first").tx(work).await?;
            Ok(cx.step("second").tx(work).await?)
        };
        let done = Job::new("job", key).run(&store, work).await;
        assert_eq!(done.expect("the job failed").value, expected);
    }
}

/// sqlx makes a savepoint of a transaction that a function begins in the one it was given.
async fn r20_a_function_can_begin_a_transaction_inside_of_its_own(db: &My) {
    let store = db.store(one_connection());
    let insert = async |tx: &mut MySqlConnection, row: i64| {
        let insert = sqlx::query("insert into `rows` values (?)").bind(row);
        insert.execute(tx).await.map(drop)
    };
    let work = async |cx: Cx<MysqlTx>| {
        // Every step has the same connection.
        for n in 1..=3 {
            let work = async |tx: &mut MysqlTx| {
                let mut inner = tx.begin().await?;
                insert(&mut inner, 10 * n).await?;
                inner.rollback().await?;
                let mut inner = tx.begin().await?;
                insert(&mut inner, n).await?;
                Ok(inner.commit().await?)
            };
            cx.step(format!("step {n}")).tx(work).await?;
        }
        Ok(())
    };
    let done = Job::new("job", 1).run(&store, work).await;
    let _ = done.expect("the job failed");
    assert_eq!(db.rows().await, [1, 2, 3]);
}

/// Every tenth row is there already, and the writer does not say so. The others are saved, and the step counts all of them, because nobody
/// has told the engine anything else. But the log has a warning, once for the step. A function that says for each item what became of it
/// gives no reason for one, and neither does one that goes back to a savepoint.
async fn r20_a_writer_that_passes_over_an_error_saves_the_others_and_somebody_hears_of_it(db: &My) {
    db.run("insert into `rows` values (10), (20), (30), (110), (210)")
        .await;
    let store = db.process().await;
    let said = "a statement has failed, and the function has gone on";
    let events = Events::new();
    let work = async |cx: Cx<MysqlTx>| {
        let load = cx.step("load").read(records(1..=30)).chunks(10);
        let load = load.write(async |tx: &mut MysqlTx, rows: &[i64]| {
            for row in rows {
                let _ = db.put(tx, *row).await;
            }
            Ok(())
        });
        let counts = load.await?;
        let heard = events.with(said);

        let each = cx.step("each").read(records(101..=120)).max_rejects(9);
        let each = each.write_each(async |tx: &mut MysqlTx, rows: &[i64]| {
            let mut results = vec![];
            for row in rows {
                results.push(db.put(tx, *row).await);
            }
            Ok(results)
        });
        let each = each.await?;
        let back = cx.step("back").tx(async |tx: &mut MysqlTx| {
            for row in 205..=212 {
                let mut inner = tx.begin().await?;
                let insert = sqlx::query("insert into `rows` values (?)").bind(row);
                match insert.execute(&mut *inner).await {
                    Ok(_) => inner.commit().await?,
                    Err(_) => inner.rollback().await?,
                }
            }
            Ok(())
        });
        back.await?;
        Ok((counts.written, heard, each.rejected))
    };
    let done = Job::new("job", 1).run(&store, work).await;
    let (written, heard, rejected) = done.expect("the job failed").value;
    assert_eq!((written, rejected), (30, 1));
    assert_eq!(heard.len(), 1, "{heard:?}");
    for text in ["WARN", "step=load", "part=0", "failed=1"] {
        assert!(heard[0].contains(text), "{}", heard[0]);
    }
    assert_eq!(events.with(said).len(), 1);
    let rows: Vec<_> = (1..=30).chain(101..=120).chain(205..=212).collect();
    assert_eq!(db.rows().await, rows);
}

/// What the server cannot do: rows in such a table stay, whatever becomes of the chunk.
async fn r20_a_table_without_transactions_keeps_what_was_undone(db: &My) {
    db.run("create table old (id bigint) engine = myisam").await;
    let store = db.process().await;
    let work = async |cx: Cx<MysqlTx>| {
        let work = async |tx: &mut MysqlTx| {
            in_tx(
                tx,
                "insert into old values (1); insert into `rows` values (1)",
            )
            .await?;
            Err::<(), _>("it is broken".into())
        };
        Ok(cx.step("step").tx(work).await?)
    };
    Job::new("job", 1)
        .run(&store, work)
        .await
        .expect_err("it is broken");
    assert_eq!(db.ask("select count(*) from old").await, 1);
    assert_eq!(db.rows().await, [0; 0]);
}

/// The server has undone all of the transaction, also what was written before. The function does not say so, and goes on. Nothing of that may
/// be saved, and the chunk is written again.
async fn r19_a_deadlock_that_a_function_passes_over_is_tried_again(db: &My) {
    db.run("create table account (id int primary key, balance int) engine = innodb; insert into account values (1, 0), (2, 0)")
        .await;
    let store = db.process().await;
    let (calls, hidden) = (AtomicI64::new(0), AtomicI64::new(0));
    let has_first = Notify::new();
    let work = async |cx: Cx<MysqlTx>| {
        let work = async |tx: &mut MysqlTx| {
            let is_first = calls.fetch_add(1, Relaxed) == 0;
            db.put(tx, 1).await?;
            in_tx(tx, "update account set balance = balance + 1 where id = 1").await?;
            if is_first {
                has_first.notify_one();
                sleep(3 * SHORT).await;
            }
            if in_tx(tx, "update account set balance = balance + 1 where id = 2")
                .await
                .is_err()
            {
                hidden.fetch_add(1, Relaxed);
            }
            db.put(tx, 2).await
        };
        Ok(cx.step("step").tx(work).await?)
    };
    // Has changed more rows, so it is not the one that the server ends.
    let other = async {
        has_first.notified().await;
        let mut other = db
            .begin("start transaction; insert into `rows` values (11), (12), (13), (14); update account set balance = 5 where id = 2")
            .await;
        let end = "update account set balance = 5 where id = 1; commit";
        sqlx::raw_sql(end)
            .execute(&mut other)
            .await
            .expect("it has changed more");
    };
    let (done, ()) = join(Job::new("job", 1).run(&store, work), other).await;
    let _ = done.expect("the function was not called again");
    assert_eq!((hidden.into_inner(), calls.into_inner()), (1, 2));
    assert_eq!(db.rows().await, [1, 2, 11, 12, 13, 14]);
    assert_eq!(
        db.ask("select cast(sum(balance) as signed) from account")
            .await,
        12
    );
}

/// Several processes, each with several parts, change the same few rows in another order each time. So they end up in each other's way again
/// and again, at each isolation level, and in the end the sum is right.
async fn r19_parts_that_meet_in_the_same_rows_are_all_written_once(db: &My) {
    db.run("create table account (id int primary key, balance bigint not null) engine = innodb; insert into account values (0, 0), (1, 0), (2, 0), (3, 0), (4, 0)")
        .await;
    let calls = AtomicI64::new(0);
    for (key, level) in [
        (1, "repeatable read"),
        (2, "read committed"),
        (3, "serializable"),
    ] {
        let set: &'static str = match level {
            "repeatable read" => "do 1",
            "read committed" => "set session transaction isolation level read committed",
            _ => "set session transaction isolation level serializable",
        };
        let processes = [db.store(sessions(set)), db.store(sessions(set))];
        let work = async |cx: Cx<MysqlTx>| {
            let parts = cx.step("load").parts(async || Ok((0..8).collect()));
            let each = async |part: Part<MysqlTx>, first: i64| {
                let rows = part
                    .read(records((0..40).map(|n| 100 * first + n)))
                    .chunks(8);
                let write = rows.write(async |tx: &mut MysqlTx, rows: &[i64]| {
                    calls.fetch_add(1, Relaxed);
                    for row in rows {
                        let id = (row * 7 + first) % 5;
                        in_tx(
                            tx,
                            &format!("update account set balance = balance + 1 where id = {id}"),
                        )
                        .await?;
                    }
                    Ok(())
                });
                write.await?;
                Ok(())
            };
            Ok(parts.each(4, each).await?.written)
        };
        let starts = processes
            .iter()
            .map(|store| Job::new("job", key).run(store, work));
        for done in join_all(starts).await {
            assert_eq!(done.expect(level).value, 320);
        }
        let sum = "select cast(sum(balance) as signed) from account";
        assert_eq!(db.ask(sum).await, 320 * key, "{level}");
    }
    assert!(calls.into_inner() > 120, "nobody was in anybody's way");
}

/// Our options for a pool: a connection that has gone silent in the pool is not handed out.
async fn r15_the_pool_does_not_wait_long_for_a_connection_that_went_silent(db: &My) {
    let (pool, line) = db.line(pool_options().max_connections(1));
    drop(pool.acquire().await.expect("no connection"));
    while pool.num_idle() == 0 {
        sleep(SHORT / 20).await;
    }
    line.silence();
    let next = timeout(SOON, pool.acquire()).await;
    let next = next.expect("the pool waits for a server that is not there");
    next.expect("no connection");
}

/// The same for one that was in use when its server vanished. Its place in the pool is free soon after it comes back.
async fn r15_a_connection_that_went_silent_does_not_keep_its_place(db: &My) {
    let (pool, line) = db.line(pool_options().max_connections(1));
    let used = pool.acquire().await.expect("no connection");
    line.silence();
    drop(used);
    let next = timeout(SOON, pool.acquire()).await;
    let next = next.expect("its place is still taken");
    next.expect("no connection");
}

fn causes(db: &My, expected: Cause, errors: Errors) {
    let store = Mysql::new(db.pool.clone());
    assert_causes(&store, expected, errors, |e| {
        anyhow::Error::new(e).context("while saving").into()
    });
}

async fn data_errors(db: &My) -> Errors {
    db.run(
        "insert into `rows` values (1), (2), (3);
         create table strict (
             row_id bigint, amount int, name varchar(3) not null, day date, kind enum('a', 'b'), few tinyint unsigned, half decimal(5, 2),
             document json, place point, foreign key (row_id) references `rows` (id), constraint positive check (amount > 0)
         ) engine = innodb;
         insert into strict (row_id, amount, name) values (3, 1, 'a');
         create table full (id tinyint auto_increment primary key) engine = innodb; insert into full values (127);
         create table early (id int primary key) engine = innodb partition by range (id) (partition few values less than (10));
         create view small as select * from `rows` where id < 100 with check option;
         create table watched (id int) engine = innodb;
         create trigger looks before insert on watched for each row signal sqlstate '45000' set message_text = 'not this one'",
    )
    .await;
    let mut errors = vec![];
    for (what, sql) in [
        ("a second row with the key", "insert into `rows` values (1)"),
        (
            "a change to a key that is there",
            "update `rows` set id = 1 where id = 2",
        ),
        (
            "no such row to refer to",
            "insert into strict (row_id, name) values (9, 'a')",
        ),
        (
            "a row that others refer to",
            "delete from `rows` where id = 3",
        ),
        (
            "a check",
            "insert into strict (amount, name) values (0, 'a')",
        ),
        ("null", "insert into strict (name) values (null)"),
        ("no value", "insert into strict (amount) values (1)"),
        (
            "a text that is too long",
            "insert into strict (name) values ('abcd')",
        ),
        (
            "a text that is no number",
            "insert into strict (amount, name) values ('x', 'a')",
        ),
        (
            "a text that begins with a number",
            "insert into strict (amount, name) values ('1x', 'a')",
        ),
        (
            "a number out of range",
            "insert into strict (amount, name) values (3e9, 'a')",
        ),
        (
            "a negative number",
            "insert into strict (few, name) values (-1, 'a')",
        ),
        (
            "a number with too many digits",
            "insert into strict (half, name) values (12345.6, 'a')",
        ),
        (
            "a day that is not there",
            "insert into strict (day, name) values ('2026-02-30', 'a')",
        ),
        (
            "a value that is none of a few",
            "insert into strict (kind, name) values ('c', 'a')",
        ),
        (
            "a broken document",
            "insert into strict (document, name) values ('{', 'a')",
        ),
        (
            "a broken place",
            "insert into strict (place, name) values ('x', 'a')",
        ),
        (
            "bytes that are no text",
            "insert into strict (name) values (_binary x'ff')",
        ),
        (
            "a division by zero",
            "insert into strict (amount, name) values (1 / 0, 'a')",
        ),
        (
            "a sum out of range",
            "insert into `rows` select 9223372036854775807 + id from `rows`",
        ),
        ("no number is left", "insert into full values (null)"),
        ("no partition", "insert into early values (50)"),
        (
            "more than a view lets through",
            "insert into small values (500)",
        ),
        ("what a trigger says", "insert into watched values (1)"),
        (
            "a date that cannot be read",
            "insert into strict (name, day) values ('a', str_to_date('x', '%Y'))",
        ),
        (
            "two rows where one is asked for",
            "insert into watched select (select id from `rows`)",
        ),
    ] {
        errors.push((what, db.error(sql).await));
    }
    // The server only looks at the whole row when it has all of it, and with this setting it makes such a table.
    let columns: Vec<_> = (0..12).map(|n| format!("c{n} varchar(1000)")).collect();
    db.begin(format!(
        "set innodb_strict_mode = 0; create table wide ({}) engine = innodb row_format = compact character set latin1",
        columns.join(", ")
    ))
    .await;
    let values = ["repeat('x', 1000)"; 12].join(", ");
    let long = db
        .error(format!("insert into wide values ({values})"))
        .await;
    errors.push(("a row that is too long", long));
    errors
}

async fn passing_errors(db: &My) -> Errors {
    db.run("insert into `rows` values (11), (12), (13), (14)")
        .await;
    let mut one = db
        .begin("start transaction; select * from `rows` where id = 11 for update")
        .await;
    let mut two = db
        .begin("start transaction; select * from `rows` where id = 12 for update")
        .await;
    let impatient =
        "set innodb_lock_wait_timeout = 1; select * from `rows` where id = 11 for update";
    let lock = db.error(impatient).await;
    let nowait = db
        .error("select * from `rows` where id = 11 for update nowait")
        .await;
    let (one, two) = join(
        sqlx::raw_sql("select * from `rows` where id = 12 for update").execute(&mut one),
        sqlx::raw_sql("select * from `rows` where id = 11 for update").execute(&mut two),
    )
    .await;
    let deadlock = one.and(two).unwrap_err();

    let mut idle = db
        .begin("set session wait_timeout = 1; start transaction")
        .await;
    sleep(Duration::from_millis(2500)).await;
    let idle = sqlx::raw_sql("select 1").execute(&mut idle).await;

    // Whoever ends a session does not ask what it is just doing.
    let kill = async |sql: &'static str, kill: &str| {
        let mut connection = db.connect().await;
        let id: i64 = sqlx::query_scalar("select cast(connection_id() as signed)")
            .fetch_one(&mut connection)
            .await
            .expect("no number");
        let kill = async {
            sleep(3 * SHORT).await;
            db.run(format!("{kill} {id}")).await;
        };
        let asked = async {
            if sql.is_empty() {
                sleep(6 * SHORT).await;
            }
            let sql = if sql.is_empty() { "select 1" } else { sql };
            sqlx::raw_sql(sql).execute(&mut connection).await
        };
        join(asked, kill)
            .await
            .0
            .expect_err("the session has ended")
    };
    let held = db
        .begin("start transaction; select * from `rows` where id = 13 for update")
        .await;
    let killed = [
        ("a session that was ended", kill("", "kill connection").await),
        (
            "a session that was ended while it has read",
            kill("select count(*) from information_schema.columns a, information_schema.columns b, information_schema.columns c", "kill connection").await,
        ),
        (
            "a session that was ended while it has waited for a row",
            kill("update `rows` set id = 130 where id = 13", "kill connection").await,
        ),
        (
            "a statement that somebody has ended",
            kill("update `rows` set id = 130 where id = 13", "kill query").await,
        ),
    ];
    drop(held);

    let (pool, line) = db.line(MySqlPoolOptions::new());
    let mut lost = pool.acquire().await.expect("no connection");
    line.cut();
    let lost = sqlx::raw_sql("select 1").execute(&mut *lost).await;

    let nobody = db.options.clone().port(1);
    let refused = MySqlConnection::connect_with(&nobody).await;
    let short = MySqlPoolOptions::new().acquire_timeout(Duration::from_millis(10));
    let mut errors = vec![
        ("a lock that takes too long", lock),
        ("a lock that nobody waits for", nowait),
        ("a deadlock", deadlock),
        (
            "a transaction that was idle for too long",
            idle.unwrap_err(),
        ),
        ("a connection that broke", lost.unwrap_err()),
        ("no server", refused.unwrap_err()),
        (
            "no free connection",
            short.connect_with(nobody).await.unwrap_err(),
        ),
        (
            "a transaction that only reads",
            db.error("start transaction read only; insert into `rows` values (5)")
                .await,
        ),
    ];
    errors.extend(killed);
    if db.is_maria {
        // Only this one refuses a row that has changed since the transaction began. The other one changes it all the same.
        let mut old = db
            .begin("start transaction with consistent snapshot; select * from `rows`")
            .await;
        db.run("update `rows` set id = 140 where id = 14").await;
        let met = sqlx::raw_sql("update `rows` set id = 141 where id = 140").execute(&mut old);
        errors.push(("two transactions that met", met.await.unwrap_err()));
    }
    errors
}

/// What the server says about a row is held against the item.
async fn r21_errors_about_a_row_blame_the_data(db: &My) {
    causes(db, Cause::Data, data_errors(db).await);
}

/// What can work the next time is tried again.
async fn r19_passing_errors_are_known(db: &My) {
    causes(db, Cause::Passing, passing_errors(db).await);
}

/// Mistakes of the program are neither tried again nor held against an item. In MySQL the state of some of them looks like that of a row that
/// does not fit.
async fn r21_errors_of_the_program_blame_nobody(db: &My) {
    db.run("create table other (id bigint) engine = innodb")
        .await;
    let mut errors = vec![("no such row", sqlx::Error::RowNotFound)];
    for (what, sql) in [
        ("no such table", "insert into nothing values (1)"),
        ("no such column", "insert into `rows` (nothing) values (1)"),
        ("no SQL", "insert into"),
        (
            "more values than columns",
            "insert into `rows` values (1, 2)",
        ),
        ("a column of two tables", "select id from `rows`, other"),
        ("no such function", "select nothing(1)"),
        (
            "a table that was not locked",
            "lock tables other read; insert into `rows` values (1)",
        ),
        (
            "too late for the isolation level",
            "start transaction; set transaction isolation level serializable",
        ),
    ] {
        errors.push((what, db.error(sql).await));
    }
    let many = format!("select {}", vec!["?"; 70_000].join(", "));
    let many = sqlx::query(AssertSqlSafe(many)).execute(&db.pool).await;
    errors.push(("more places than a statement can have", many.unwrap_err()));
    let few = sqlx::query("insert into `rows` values (?), (?)").bind(1);
    errors.push((
        "fewer values than places",
        few.execute(&db.pool).await.unwrap_err(),
    ));
    causes(db, Cause::Other, errors);
}

/// An error of a job can show that of sqlx as if it were its own. Then there is nothing to be found
/// of sqlx, but what the server said is still there.
async fn r19_a_transparent_error_does_not_hide_what_the_server_said(db: &My) {
    let mut errors = data_errors(db).await;
    errors.extend(passing_errors(db).await);
    errors.retain(|(_, error)| error.as_database_error().is_some());
    assert!(errors.len() > 30, "{}", errors.len());
    assert_seen_through(&Mysql::new(db.pool.clone()), errors);
}

/// The server closes the connection in the middle of a statement that is more than it takes in one message, and cannot say why. To the engine
/// this is a lost connection, so it tries again. In the end the error says what it can be, and with smaller chunks the run goes on.
async fn r19_a_statement_that_is_too_large_says_so_in_the_end(db: &My) {
    db.run(
        "create table large (id bigint primary key, document longblob not null) engine = innodb",
    )
    .await;
    let most = db.ask("select cast(@@global.max_allowed_packet as signed)");
    let length = most.await as usize / 8;
    let store = db.process().await;
    let load = async |rows: usize| {
        let work = async |cx: Cx<MysqlTx>| {
            let load = cx.step("load").read(records(1..=10)).chunks(rows);
            let load = load.max_rejects(1);
            let load = load.write(async |tx: &mut MysqlTx, rows: &[i64]| {
                let mut query = sqlx::QueryBuilder::new("insert into large ");
                query.push_values(rows, |mut row, id| {
                    row.push_bind(*id).push_bind(vec![b'x'; length]);
                });
                query.build().execute(&mut **tx).await?;
                Ok(())
            });
            Ok(load.await?)
        };
        let job = Job::new("job", 1).patience(3 * SECOND);
        job.run(&store, work).await.map(|report| report.value)
    };
    for _ in 1..=2 {
        let error = load(10).await.expect_err("the server does not take it");
        let text = format!("{error:?}");
        assert!(text.contains("max_allowed_packet"), "{text}");
        assert_eq!(db.ask("select count(*) from large").await, 0);
    }
    let counts = load(3).await.expect("these are small enough");
    assert_eq!((counts.written, counts.rejected), (10, 0));
    assert_eq!(db.ask("select count(*) from large").await, 10);
}

/// A server or a pool without the strict mode stores another value than the one it was given, without a word. In a job it is an error, also for
/// a statement that passes over the rows that are there already. Only one with `ignore` goes around it, as the documentation says.
async fn r21_a_value_that_does_not_fit_is_never_cut_off(db: &My) {
    db.run("create table name (id bigint primary key, name varchar(3) not null) engine = innodb")
        .await;
    let store = db.store(sessions("set session sql_mode = ''"));
    let statements = [
        ("insert into name values (?, ?)", 5),
        (
            "insert into name values (?, ?) on duplicate key update id = id",
            5,
        ),
        ("insert ignore into name values (?, ?)", 6),
    ];
    for (key, (insert, written)) in statements.into_iter().enumerate() {
        let work = async |cx: Cx<MysqlTx>| {
            let load = cx.step("load").read(records(1..=6)).max_rejects(1);
            let load = load.write(async |tx: &mut MysqlTx, rows: &[i64]| {
                for id in rows {
                    let name = if *id == 4 { "abcdef" } else { "abc" };
                    let insert = sqlx::query(insert).bind(id).bind(name);
                    insert.execute(&mut **tx).await?;
                }
                Ok(())
            });
            Ok(load.await?.written)
        };
        let done = Job::new("job", key).run(&store, work).await;
        assert_eq!(done.expect("the others fit").value, written, "{insert}");
        let there = "select count(*) from name where name = 'abc'";
        assert_eq!(db.ask(there).await, written as i64, "{insert}");
    }
}

/// Processes that start for the first time can all make the tables, and later ones leave them.
async fn r6_tables_are_made_once(db: &My) {
    db.set_version(None).await;
    let (one, two, three) = (db.process().await, db.process().await, db.process().await);
    let prepared = tokio::try_join!(one.prepare(), two.prepare(), three.prepare());
    prepared.expect("several processes cannot make the tables at the same time");
    assert_eq!(db.table("version").await.len(), 1);

    let opened = one.open("job", "key", &Value::Null, 1, MINUTE, false).await;
    opened.expect("no run");
    one.prepare().await.expect("the tables are there");
    assert_eq!(
        db.table("run").await.len(),
        1,
        "`prepare` has removed a run"
    );

    db.set_version(Some(3)).await;
    let newer = one.prepare().await.expect_err("tables that are newer");
    assert_eq!(newer.kind(), ErrorKind::Tables, "{newer}");
}

/// The statements that make our tables.
async fn form(db: &My) -> Vec<String> {
    let tables = "select table_name from information_schema.tables where table_schema = database() and table_name like 'batchwright%'
        order by table_name";
    let tables: Vec<String> = sqlx::query_scalar(tables)
        .fetch_all(&db.pool)
        .await
        .expect("no tables");
    let mut all = vec![];
    for table in tables {
        let sql = AssertSqlSafe(format!("show create table {table}"));
        let row = sqlx::raw_sql(sql)
            .fetch_one(&db.pool)
            .await
            .expect("no such table");
        all.push(sqlx::Row::get(&row, 1));
    }
    all
}

/// Each statement is committed by itself. So a process that dies in the middle leaves some of the tables, and nobody works with them. Two
/// others, which begin at the same moment, bring all of it to its end, after whichever statement it was cut off.
async fn r6_prepare_goes_on_wherever_it_was_cut_off(db: &My) {
    let new = form(db).await;
    assert_eq!(new.len(), 9);
    let statements: Vec<_> = SCHEMA
        .split(";\n")
        .filter(|sql| !sql.trim().is_empty())
        .collect();
    assert_eq!(statements.len(), 10);
    for made in 0..statements.len() {
        db.set_version(None).await;
        for statement in &statements[..made] {
            db.run(*statement).await;
        }
        let (one, two) = (db.process().await, db.process().await);
        let opened = one.open("job", "key", &Value::Null, 1, MINUTE, false).await;
        let error = opened.expect_err("something is missing").to_string();
        assert!(error.contains("`Mysql::prepare`"), "{error}");
        let (first, second) = join(one.prepare(), two.prepare()).await;
        first
            .and(second)
            .unwrap_or_else(|e| panic!("after {made} statements: {e:?}"));
        assert_eq!(form(db).await, new, "after {made} statements");
        let opened = one.open("job", "key", &Value::Null, 1, MINUTE, false).await;
        opened.expect("nothing is missing");
    }
}

/// Nobody writes these, but the table takes them.
async fn r6_a_version_that_never_was_is_refused(db: &My) {
    for version in [i32::MIN, -1, 0, 1, 3, i32::MAX] {
        db.set_version(Some(version)).await;
        let refused = db.process().await.prepare().await;
        let refused = refused.expect_err("there is no such version");
        assert_eq!(refused.kind(), ErrorKind::Tables, "{version}: {refused:?}");
    }
    db.set_version(Some(2)).await;
    db.set_additions(0).await;
    let refused = db.process().await.prepare().await;
    let refused = refused.expect_err("nobody has made such tables");
    assert_eq!(refused.kind(), ErrorKind::Tables, "{refused:?}");
}

async fn open(store: &Mysql, start: i64, alone: bool) -> batchwright::store::Opened {
    let opened = store.open("job", "key", &Value::Null, start, MINUTE, alone);
    opened.await.expect("the run cannot be opened")
}

/// Completes the run in which this start is.
async fn complete(store: &Mysql, run: i64, start: i64) {
    let ending = Ending::Completed(Value::Null);
    let left = store.finish(run, start, &ending, &[]).await;
    assert_eq!(undone(left.expect("no answer")), [""; 0]);
}

/// A start has seen that there is a run, and somebody deletes that before the start has locked it. So it makes the run.
async fn r5_a_start_makes_a_run_that_was_deleted_just_now(db: &My) {
    let store = db.process().await;
    for (first, late, alone) in [(1, 2, false), (3, 4, true)] {
        let old = open(&store, first, false).await.run;
        complete(&store, old, first).await;
        let (pool, line) = db.line_of(MySqlPoolOptions::new(), "select state, params, value");
        let slow = Mysql::new(pool);
        line.hold();
        let delete = async {
            line.holds().await;
            let deleted = store.delete(Duration::ZERO).await;
            line.go();
            deleted.expect("the run cannot be deleted")
        };
        let (opened, deleted) = join(open(&slow, late, alone), delete).await;
        assert_eq!((deleted, opened.state), (1, RunState::Open));
        assert_ne!(opened.run, old);
        store.abandon("job", "key").await.expect("it is open");
        store.delete(Duration::ZERO).await.expect("no answer");
    }
}

/// A start has seen that there is no run, and then its process stands still. Others make the run, complete it, begin it anew and delete the
/// first round. So the start could make the first round once more, and there would be two that are open.
async fn r5_a_start_that_stood_still_makes_no_second_open_round(db: &My) {
    let store = db.process().await;
    let (pool, line) = db.line_of(MySqlPoolOptions::new(), "insert into `");
    let slow = Mysql::new(pool);
    line.hold();
    let others = async {
        line.holds().await;
        let first = open(&store, 1, false).await.run;
        complete(&store, first, 1).await;
        store.again("job", "key").await.expect("it is completed");
        sleep(SHORT).await;
        assert_eq!(store.delete(Duration::ZERO).await.expect("no answer"), 1);
        let second = open(&store, 2, false).await.run;
        line.go();
        second
    };
    let (late, second) = join(open(&slow, 3, false), others).await;
    assert_eq!((late.run, late.state), (second, RunState::Open));
    let runs = store.runs(&RunQuery::new()).await.expect("no answer");
    assert_eq!(runs.len(), 1, "{runs:?}");
}

/// The heartbeat changes the row of the lease all the time, and in MariaDB a transaction of a higher level must not touch a row that has
/// changed since it began. So these could never be committed if they took longer than the time between two heartbeats.
async fn r9_a_function_can_take_long_whatever_its_isolation_level(db: &My) {
    for (key, set) in [
        (
            1,
            "set session transaction isolation level read uncommitted",
        ),
        (2, "set session transaction isolation level read committed"),
        (3, "set session transaction isolation level repeatable read"),
        (4, "set session transaction isolation level serializable"),
    ] {
        let store = db.store(sessions(set));
        let slowly = async |tx: &mut MysqlTx, row: i64| {
            // From here on it sees everything as it is now.
            in_tx(
                tx,
                "select * from batchwright_lease; select * from batchwright_part",
            )
            .await?;
            db.put(tx, row).await?;
            in_tx(tx, "select sleep(0.8)").await
        };
        let work = async |cx: Cx<MysqlTx>| {
            cx.step("tx")
                .tx(async |tx| slowly(tx, 10 * key).await)
                .await?;
            let load = cx.step("load").read(records(1..=1));
            load.write(async |tx, _| slowly(tx, 10 * key + 1).await)
                .await?;
            Ok(db.ask("select count(*) from batchwright_lease").await)
        };
        let job = Job::new("job", key).lease(SECOND);
        let done = job.patience(5 * SHORT).run(&store, work).await;
        assert_eq!(done.expect(set).value, 0, "{set}");
    }
    assert_eq!(db.rows().await, [10, 11, 20, 21, 30, 31, 40, 41]);
}

/// A process can die after the last save of a part and before it has taken the lease away. It means nothing then: the step is
/// done, the next one begins, and the run is completed.
async fn r7_the_lease_of_a_part_that_is_done_means_nothing(db: &My) {
    for (owner, until) in [(0, "1970-01-01"), (99, "1970-01-01"), (99, "2999-01-01")] {
        let store = db.process().await;
        let work = async |cx: Cx<MysqlTx>, last: bool| {
            cx.step("first").tx(async |_| Ok(())).await?;
            let files = cx.step("files").parts(async || Ok(vec![1, 2]));
            files
                .each(1, async |part, _: i64| {
                    Ok(part.tx(async |_| Ok(())).await?)
                })
                .await?;
            if last {
                cx.step("last").tx(async |_| Ok(())).await?;
            }
            Ok(())
        };
        let key = format!("{owner} {until}");
        let failed = Job::new("job", &key)
            .run(&store, async |cx| {
                work(cx, false).await?;
                Err::<(), _>("not yet".into())
            })
            .await;
        failed.expect_err("the first start does not come to the end");
        for (step, part) in [("first", 0), ("files", 1)] {
            let owner = if owner == 0 { 0 } else { owner + part };
            db.run(format!(
                "insert into batchwright_lease (run, step, part, owner, until)
                 select max(run), '{step}', {part}, {owner}, '{until}' from batchwright_run"
            ))
            .await;
        }
        let steps = store.runs(&RunQuery::new()).await.expect("no answer")[0].run;
        let steps = store.steps(steps).await.expect("no answer");
        assert!(steps.iter().all(|step| step.owned == 0), "{steps:?}");
        let job = Job::new("job", &key).lease(SECOND);
        let done = timeout(20 * SHORT, job.run(&store, async |cx| work(cx, true).await)).await;
        let done = done.expect("somebody waits for a part that is done");
        let _ = done.expect(&key);
        let left = db.table("lease").await;
        assert!(left.is_empty(), "the run is completed: {left:?}");
    }
}

/// Eight parts, and connections for two of them. The others wait for longer than a start tries again, and also for longer than one
/// call may take. A step beside them takes its part and saves it before the next ones have their turn.
async fn r15_parts_that_wait_for_a_connection_do_not_fail(db: &My) {
    let store = db.store(MySqlPoolOptions::new().max_connections(2));
    let since = Instant::now();
    let work = async |cx: Cx<MysqlTx>| {
        let begun = AtomicI64::new(0);
        let long = cx.step("long").parts(async || Ok((1..=8).collect()));
        let long = long.each(8, async |part, row: i64| {
            let work = async |tx: &mut MysqlTx| {
                begun.fetch_add(1, Relaxed);
                db.put(tx, row).await?;
                in_tx(tx, "select sleep(0.8)").await
            };
            Ok(part.tx(work).await?)
        });
        let short = async {
            sleep(SHORT).await;
            let short = cx.step("short").run(async |_| Ok(())).await;
            let begun = begun.load(Relaxed);
            assert!(begun <= 4, "{begun} functions have begun before it");
            short
        };
        tokio::try_join!(long, short)?;
        Ok(())
    };
    let job = Job::new("job", 1).lease(SECOND);
    let done = job.patience(5 * SHORT).run(&store, work).await;
    let _ = done.expect("the database is healthy");
    assert_eq!(db.rows().await, (1..=8).collect::<Vec<_>>());
    assert!(since.elapsed() > 31 * SHORT, "more than two at once");
}

/// Every tenth row is there already. Only the statement is undone that wanted to write it, so the function needs no savepoint for an item
/// that is one statement, and each chunk is saved once.
async fn r21_a_function_finds_the_bad_rows_without_savepoints(db: &My) {
    for n in 1..=20 {
        db.run(format!("insert into `rows` values ({})", 10 * n))
            .await;
    }
    let store = db.process().await;
    let work = async |cx: Cx<MysqlTx>| {
        let items = cx.step("step").read(records(1..=200));
        let items = items.chunks(100).max_rejects(20);
        let write = async |tx: &mut MysqlTx, items: &[i64]| {
            let mut results = vec![];
            for id in items {
                results.push(db.put(tx, *id).await);
            }
            Ok(results)
        };
        Ok(items.write_each(write).await?)
    };
    let done = Job::new("job", 1).run(&store, work).await;
    let counts = done.expect("the good rows can be written").value;
    assert_eq!(
        (counts.read, counts.written, counts.rejected),
        (200, 180, 20)
    );
    assert_eq!(db.rows().await, (1..=200).collect::<Vec<_>>());
    let rejects = db.table("reject").await;
    assert!(rejects.iter().all(|r| r["kind"] == "write"), "{rejects:?}");
    let reason = rejects[0]["reason"].as_str().unwrap_or_default();
    assert!(reason.contains("Duplicate entry '10'"), "{reason}");
    assert_eq!(db.table("part").await[0]["seq"], 2, "two chunks");
}

/// The pool may have ten connections, and the job may work in one transaction only. The function reads over the pool meanwhile.
async fn r15_the_functions_work_in_no_more_transactions_than_set(db: &My) {
    for most in [1, 3] {
        let store = db.process().await.max_transactions(most);
        let (now, highest) = (AtomicI64::new(0), AtomicI64::new(0));
        let work = async |cx: Cx<MysqlTx>| {
            let parts = cx.step("step").parts(async || Ok((0..6).collect()));
            let each = async |part: Part<MysqlTx>, _: i64| {
                let work = async |_: &mut MysqlTx| {
                    highest.fetch_max(now.fetch_add(1, Relaxed) + 1, Relaxed);
                    let sleeps = sqlx::query("select sleep(0.05)");
                    sleeps.fetch_all(store.pool()).await?;
                    now.fetch_sub(1, Relaxed);
                    Ok(())
                };
                Ok(part.tx(work).await?)
            };
            parts.each(6, each).await?;
            Ok(())
        };
        let done = Job::new("job", most).run(&store, work).await;
        let _ = done.expect("the database is healthy");
        assert_eq!(highest.into_inner(), most as i64);
    }
}

/// The short way to a store, and what it says if there is nothing at the address.
async fn a_store_is_made_from_an_address(db: &My) {
    let server = format!(
        "mysql://root@{}:{}",
        db.options.get_host(),
        db.options.get_port()
    );
    let store = Mysql::connect(&format!("{server}/{}", db.name)).await;
    let store = store.expect("the server is there");
    store.prepare().await.expect("the tables are there");
    let found: i64 = sqlx::query_scalar("select count(*) from `rows`")
        .fetch_one(store.pool())
        .await
        .expect("the pool works");
    assert_eq!(found, 0);
    let refused = Mysql::connect("mysql://root@127.0.0.1:1/nothing").await;
    let refused = refused.expect_err("there is no server");
    assert_eq!(refused.kind(), ErrorKind::Unavailable, "{refused:?}");
    // This server answers, and it will say the same the next time.
    let unknown = Mysql::connect(&format!("{server}/nothing")).await;
    let unknown = unknown.expect_err("there is no such database");
    assert_eq!(unknown.kind(), ErrorKind::Database, "{unknown:?}");
    for address in [
        "no address",
        "postgres://localhost/shop",
        "mysql://localhost/shop?ssl-mode=perhaps",
    ] {
        let refused = Mysql::connect(address)
            .await
            .expect_err("nobody can read it");
        assert_eq!(refused.kind(), ErrorKind::Misuse, "{refused:?}");
    }
    let nowhere = Mysql::connect(&server).await.expect("the server is there");
    let nowhere = nowhere.prepare().await.expect_err("it names no database");
    assert_eq!(nowhere.kind(), ErrorKind::Misuse, "{nowhere:?}");
}

/// The server refuses connections, and the pool only says that it has none. The error has to say why.
async fn r31_an_error_says_that_the_server_refuses_connections(db: &My) {
    let nobody = db.options.clone().port(1);
    let pool = MySqlPoolOptions::new().acquire_timeout(SHORT);
    let store = Mysql::new(pool.connect_lazy_with(nobody));
    let work = async |_: Cx<MysqlTx>| Ok(());
    let error = Job::new("job", 1).patience(SHORT).run(&store, work).await;
    let error = format!("{:?}", error.expect_err("there is no server"));
    assert!(error.contains("refused"), "{error}");
}

/// The name of a step has the names of everything around it in front, and the database can store 750 characters. With names of 200 bytes the
/// fourth step is too deep. Every start says so, and the steps around it are not done.
async fn r31_an_error_names_a_step_whose_name_is_too_long(db: &My) {
    let store = db.process().await;
    let name = "x".repeat(200);
    let one = async || Ok(vec![0]);
    for _ in 1..=2 {
        let work = async |cx: Cx<MysqlTx>| {
            let first = cx.step(&*name).parts(one);
            let first = first.each(1, async |part: Part<MysqlTx>, _: i32| {
                let second = part.step(&*name).parts(one);
                let second = second.each(1, async |part: Part<MysqlTx>, _: i32| {
                    let third = part.step(&*name).parts(one);
                    let third = third.each(1, async |part: Part<MysqlTx>, _: i32| {
                        Ok(part.step(&*name).run(async |_| Ok(())).await?)
                    });
                    third.await?;
                    Ok(())
                });
                second.await?;
                Ok(())
            });
            first.await?;
            Ok(())
        };
        let ended = Job::new("job", 1).run(&store, work).await;
        let error = format!("{:?}", ended.expect_err("the name is too long"));
        assert!(error.contains("818 characters"), "{error}");
    }
    let (at, start) = start_with(&store, "key", "step", 1).await;
    let long = StepId {
        run: at.run,
        step: "ü".repeat(751).into(),
    };
    let split = store
        .split(&long, start, &[Value::Null], None, &[], &[])
        .await;
    let failed = store.fail(&long, start, "it is broken", &[]).await;
    for error in [
        split.expect_err("it is too long"),
        failed.expect_err("it is too long"),
    ] {
        let error = error.downcast::<Error>().expect("one of the engine");
        assert_eq!(error.kind(), ErrorKind::Misuse, "{error}");
        assert!(error.to_string().contains("751 characters"), "{error}");
    }
    let fits = StepId {
        run: at.run,
        step: "ü".repeat(750).into(),
    };
    let split = store
        .split(&fits, start, &[Value::Null], None, &[], &[])
        .await;
    assert_eq!(split.expect("it can be stored"), [""; 0]);
    let owner = NUMBERS.fetch_add(1, Relaxed);
    let taken = store.take(&fits, start, owner, MINUTE, &[], &[]).await;
    assert!(matches!(taken, Ok(Take::Part(_))), "{taken:?}");
}

/// A script sets something for the whole session. The next functions get the same connection, and have to
/// find it as it was.
async fn r20_what_a_function_sets_for_the_session_does_not_reach_the_next_one(db: &My) {
    let store = db.store(one_connection());
    let settings = "select concat_ws(' ', @@session.sql_mode, @@session.foreign_key_checks, @@session.unique_checks, @@session.time_zone,
        @@session.sql_safe_updates, @@session.character_set_client, @@session.transaction_isolation, @@session.autocommit,
        @@session.innodb_lock_wait_timeout, @@session.sql_select_limit, database(), @@session.timestamp > 1000000000)";
    let before = Job::new("before", 1).run(&store, async |cx: Cx<MysqlTx>| {
        Ok(cx
            .step("settings")
            .tx(async |tx| of_tx(tx, settings).await)
            .await?)
    });
    let before = before.await.expect("the job failed").value;
    for (key, script) in (1..).zip([
        "set session sql_mode = ''",
        "set session foreign_key_checks = 0",
        "set session unique_checks = 0",
        "set session time_zone = '+09:00'",
        "set session sql_safe_updates = 1",
        "set names latin1",
        "set session transaction isolation level serializable",
        "set session innodb_lock_wait_timeout = 1",
        "set session sql_select_limit = 1",
        "set session timestamp = 5",
        "use information_schema",
        "set session wait_timeout = 1",
    ]) {
        let first = async |cx: Cx<MysqlTx>| {
            Ok(cx
                .step("script")
                .tx(async |tx| in_tx(tx, script).await)
                .await?)
        };
        let done = Job::new("first", key).run(&store, first).await;
        let _ = done.expect(script);
        store.prepare().await.expect(script);
        let second = async |cx: Cx<MysqlTx>| {
            let work = async |tx: &mut MysqlTx| {
                db.put(tx, key).await?;
                of_tx(tx, settings).await
            };
            Ok(cx.step("row").tx(work).await?)
        };
        let done = Job::new("second", key).run(&store, second).await;
        assert_eq!(done.expect(script).value, before, "{script}");
    }
    assert_eq!(db.rows().await.len(), 12);
}

/// The user has a time limit for each statement. Somebody locks a table of the engine for longer than that, which passes. A
/// statement of the job that is too slow does not, so its function is called once.
async fn r19_a_time_limit_for_statements_ends_no_start_that_only_waits(db: &My) {
    let set = match db.is_maria {
        true => "set session max_statement_time = 0.2",
        false => "set session max_execution_time = 200",
    };
    let store = db.store(sessions(set));
    for (key, table) in [(1, "part"), (2, "lease"), (3, "run"), (4, "mark")] {
        let work = async |cx: Cx<MysqlTx>| {
            let load = cx.step("load").read(records(1..=30)).chunks(1);
            let write = async |tx: &mut MysqlTx, rows: &[i64]| {
                db.put(tx, 100 * key + rows[0]).await?;
                in_tx(tx, "select sleep(0.01)").await
            };
            load.write(write).await?;
            Ok(())
        };
        let lock = async {
            sleep(SHORT).await;
            let sql =
                format!("lock tables batchwright_{table} write; select sleep(0.8); unlock tables");
            sqlx::raw_sql(AssertSqlSafe(sql)).execute(&db.pool).await
        };
        let (done, locked) = join(Job::new("job", key).run(&store, work), lock).await;
        locked.expect(table);
        let _ = done.expect(table);
    }
    assert_eq!(db.rows().await.len(), 120);

    let calls = AtomicI64::new(0);
    let slow = async |cx: Cx<MysqlTx>| {
        let work = async |tx: &mut MysqlTx| {
            calls.fetch_add(1, Relaxed);
            let much = "select count(*) from information_schema.columns a, information_schema.columns b, information_schema.columns c";
            in_tx(tx, much).await
        };
        Ok(cx.step("slow").tx(work).await?)
    };
    let error = Job::new("slow", 1).run(&store, slow).await;
    let error = error.expect_err("its statement takes too long");
    assert_eq!(
        (error.kind(), calls.load(Relaxed)),
        (ErrorKind::Function, 1),
        "{error:?}"
    );
}

/// How sessions can begin, by their isolation level.
const LEVELS: [&str; 4] = [
    "set session transaction isolation level read uncommitted",
    "set session transaction isolation level read committed",
    "set session transaction isolation level repeatable read",
    "set session transaction isolation level serializable",
];

/// From here on the transaction sees the tables as they are now. What it has read at the highest level nobody else can change, so there it does
/// not look at the tables of the engine.
async fn look(tx: &mut MysqlTx, level: &str) {
    let ours = "; select count(*) from batchwright_lease; select count(*) from batchwright_part";
    let ours = if level.ends_with("serializable") {
        ""
    } else {
        ours
    };
    let all = format!("select count(*) from nothing_else{ours}");
    in_tx(tx, &all).await.expect(level);
}

/// Gives the part to somebody else.
async fn give(db: &My, from: i64, to: i64) {
    db.run(format!(
        "update batchwright_part set owner = {to} where owner = {from}; update batchwright_lease set owner = {to} where owner = {from}"
    ))
    .await;
}

/// Above `read committed` a function sees everything as it was when its transaction began, also whose part it is. If the next owner
/// has written what is in its way, no item is to blame.
async fn r21_check_notices_another_owner_whatever_the_isolation_level(db: &My) {
    db.run("create table nothing_else (id int) engine = innodb")
        .await;
    let claim = own(&db.process().await).await;
    for level in LEVELS {
        let store = db.store(sessions(level));
        for (is_taken, fails) in [(false, false), (false, true), (true, false), (true, true)] {
            let mut tx = store.begin(&claim).await.expect("no transaction");
            look(&mut tx, level).await;
            if is_taken {
                give(db, claim.owner, 1000).await;
            }
            if fails {
                in_tx(&mut tx, "insert into nothing values (1)")
                    .await
                    .expect_err("there is no such table");
            }
            let checked = store.check(&mut tx, &claim).await;
            let text = format!("{level}, taken: {is_taken}, fails: {fails}: {checked:?}");
            assert_eq!(
                matches!(checked, Err(CommitError::NotOwner)),
                is_taken,
                "{text}"
            );
            assert_eq!(checked.is_ok(), !is_taken, "{text}");
            store.rollback(tx).await;
            give(db, 1000, claim.owner).await;
        }
    }
}

/// The engine looks for a bad item inside of one transaction, and goes back to the last good one. What was written since then is gone, and
/// nothing else. The answer also says if the part has another owner, if the function has ended the transaction or if the server has.
async fn r21_going_back_notices_another_owner_whatever_the_isolation_level(db: &My) {
    db.run("create table nothing_else (id int) engine = innodb; create table heavy (id int) engine = innodb")
        .await;
    let claim = own(&db.process().await).await;
    for (n, level) in (1..).zip(LEVELS) {
        let store = db.store(sessions(level));
        assert!(store.has_savepoints());
        for happens in [
            "nothing",
            "taken",
            "commit",
            "rollback",
            "truncate more",
            "deadlock",
        ] {
            db.run("create table if not exists more (id int primary key) engine = innodb")
                .await;
            let mut tx = store.begin(&claim).await.expect("no transaction");
            look(&mut tx, level).await;
            let first = 100 * n;
            db.put(&mut tx, first).await.expect("no row");
            store.savepoint(&mut tx).await.expect("no savepoint");
            db.put(&mut tx, first + 1).await.expect("no row");
            store
                .back_to_savepoint(&mut tx, &claim)
                .await
                .expect("the part is its own");
            db.put(&mut tx, first + 2).await.expect("no row");
            store.savepoint(&mut tx).await.expect("no savepoint");
            for _ in 0..2 {
                db.put(&mut tx, first + 3).await.expect("no row");
                db.put(&mut tx, first).await.expect_err("it is there");
                store
                    .back_to_savepoint(&mut tx, &claim)
                    .await
                    .expect("the mark stays");
            }
            if happens == "taken" {
                // From the first time on that it went back, nobody else can change the row of the part.
                store.rollback(tx).await;
                tx = store.begin(&claim).await.expect("no transaction");
                look(&mut tx, level).await;
                store.savepoint(&mut tx).await.expect("no savepoint");
            }
            match happens {
                "nothing" => {
                    let save = Save {
                        seq: n,
                        ..Save::default()
                    };
                    store
                        .commit(tx, &claim, &save)
                        .await
                        .expect("the part is its own");
                    assert_eq!(db.rows().await, [first, first + 2], "{level}");
                    db.run("delete from `rows`").await;
                    continue;
                }
                "taken" => give(db, claim.owner, 1000).await,
                "deadlock" => {
                    // The server undoes the one that has changed less.
                    in_tx(&mut tx, "insert into more values (1)")
                        .await
                        .expect("no row");
                    let rows = vec!["(1)"; 60].join(", ");
                    let other = db.begin(format!(
                        "start transaction; insert into heavy values {rows}; insert into more values (2)"
                    ));
                    let mut other = other.await;
                    let meets = sqlx::raw_sql("insert into more values (1)").execute(&mut other);
                    let met = async {
                        sleep(SHORT).await;
                        in_tx(&mut tx, "insert into more values (2)").await
                    };
                    let (_, met) = join(meets, met).await;
                    met.expect_err("they wait for each other");
                }
                statement => in_tx(&mut tx, statement).await.expect(statement),
            }
            let back = store.back_to_savepoint(&mut tx, &claim).await;
            store.rollback(tx).await;
            let text = format!("{level}, {happens}: {back:?}");
            match (happens, back) {
                ("taken", Err(CommitError::NotOwner)) => {}
                ("deadlock", Err(CommitError::Refused(e))) => {
                    assert_eq!(store.cause(&*e), Some(Cause::Passing), "{text}");
                }
                ("commit" | "rollback" | "truncate more", Err(CommitError::Ended)) => {}
                _ => panic!("{text}"),
            }
            give(db, 1000, claim.owner).await;
            db.run("delete from `rows`").await;
        }
    }
}

/// Each account comes several times in every statement. Each change is written, the last one at the end.
async fn r21_the_last_change_counts_if_a_row_comes_twice_in_an_upsert(db: &My) {
    db.run("create table account (id bigint primary key, balance bigint not null) engine = innodb")
        .await;
    let store = db.process().await;
    let work = async |cx: Cx<MysqlTx>| {
        let load = cx.step("load").read(records(0..1000)).chunks(250);
        let write = async |tx: &mut MysqlTx, changes: &[i64]| {
            let mut query = sqlx::QueryBuilder::new("insert into account ");
            query.push_values(changes, |mut row, n| {
                row.push_bind(n * 7 % 101).push_bind(*n);
            });
            query.push(" on duplicate key update balance = values(balance)");
            query.build().execute(&mut **tx).await?;
            Ok(())
        };
        Ok(load.max_rejects(10).write(write).await?)
    };
    let done = Job::new("job", 1).run(&store, work).await;
    let counts = done.expect("the job failed").value;
    assert_eq!((counts.written, counts.rejected), (1000, 0));
    let sql = "select id, balance from account order by id";
    let read: Vec<(i64, i64)> = sqlx::query_as(sql)
        .fetch_all(&db.pool)
        .await
        .expect("no answer");
    let last: BTreeMap<i64, i64> = (0..1000).map(|n| (n * 7 % 101, n)).collect();
    assert_eq!(read, last.into_iter().collect::<Vec<_>>());
}

/// Somebody deletes the old run with the same key at this moment. The start that wants to be alone waits for that, and then there is
/// no such run any more. So it begins a new one, as it would a moment later.
async fn r33_a_start_can_meet_the_moment_in_which_its_old_run_is_deleted(db: &My) {
    let store = db.process().await;
    let job = || Job::new("job", 1).alone();
    let done = job().run(&store, async |_| Ok(1)).await;
    let _ = done.expect("the first run");
    // What `delete` does, which takes long if the run has many parts.
    let mut delete = db.pool.begin().await.expect("no transaction");
    let deleted = sqlx::query("delete from batchwright_run where ended_at < utc_timestamp(6)");
    deleted.execute(&mut *delete).await.expect("no run");
    let next = job().run(&store, async |_| Ok(2));
    let ends = async {
        sleep(3 * SHORT).await;
        delete.commit().await.expect("it is deleted");
    };
    let (next, ()) = join(next, ends).await;
    let next = next.expect("the next run");
    assert_eq!((next.value, next.already_completed), (2, false));
}

/// The server would take every text for one of these characters, and store something else.
async fn r30_connections_with_another_character_set_are_refused(db: &My) {
    let options = db.options.clone().charset("latin1");
    let store = Mysql::new(MySqlPool::connect_lazy_with(options));
    let opened = Job::new("job", "한글").run(&store, async |_| Ok(())).await;
    let error = opened.expect_err("the key would be another one");
    let text = format!("{error:?}");
    assert!(
        text.contains("latin1") && text.contains("utf8mb4"),
        "{text}"
    );
    assert_eq!(db.table("run").await.len(), 0);
}

/// The driver shows the text of every statement in its log, and of slow ones as a warning. So no key, position, parameter or result may be in
/// there, also not as the numbers of its bytes.
async fn r31_nothing_that_the_job_keeps_is_in_the_text_of_a_statement(db: &My) {
    let store = db.process().await;
    let events = Events::of_everybody();
    let secret = "kim@example.com";
    let job = || {
        Job::new("job", format!("key {secret}"))
            .params(&json!({ "of": secret }))
            .lease(SECOND)
    };
    let run = async |fails: bool| {
        let work = async |cx: Cx<MysqlTx>| {
            let items: Vec<_> = (1..=6).map(|n| format!("{n} {secret}")).collect();
            let parts = cx.step("parts").parts(async || Ok(vec![secret.to_owned()]));
            let each = async |part: Part<MysqlTx>, _: String| {
                let load = part.read(Texts(items.clone())).chunks(2).max_rejects(2);
                let load =
                    load.keep_rejected(|item: &String| item.clone())
                        .map(async |item: String| match item.starts_with('3') {
                            true => Err(format!("{item} is broken").into()),
                            false => Ok(item),
                        });
                load.write(async |tx: &mut MysqlTx, items: &[String]| {
                    for item in items {
                        let id: i64 = item[..1].parse()?;
                        db.put(tx, id).await?;
                    }
                    Ok(())
                })
                .await?;
                Ok(())
            };
            parts.each(1, each).await?;
            let mails = cx.step("mails").read(Texts(items.clone())).chunks(2);
            let send = async |_: &[String], _| Err(format!("no answer about {secret}").into());
            if let Err(error) = mails.send(Doubt::Record, send).await {
                cx.go_on_without(error).await?;
            }
            cx.step("slow")
                .run(async |_| {
                    sleep(5 * SHORT).await;
                    Ok(())
                })
                .await?;
            match fails {
                true => Err(format!("it failed because of {secret}").into()),
                false => Ok(secret.to_owned()),
            }
        };
        job().run(&store, work).await
    };
    run(true).await.expect_err("it fails");
    assert_eq!(run(false).await.expect("it goes on").value, secret);
    let found = store
        .find("job", &format!("key {secret}"))
        .await
        .expect("no answer");
    let number = found.expect("it is there").run;
    store
        .runs(&RunQuery::new().key(format!("key {secret}")))
        .await
        .expect("no answer");
    assert_eq!(
        store.rejects(number, 0, 9).await.expect("no answer").len(),
        3
    );
    store
        .again("job", &format!("key {secret}"))
        .await
        .expect("it is completed");

    let statements = events.with("batchwright_part");
    assert!(
        statements.len() > 20,
        "nobody has heard what the driver says: {}",
        statements.len()
    );
    let hex: String = secret.bytes().map(|byte| format!("{byte:02x}")).collect();
    let of_the_driver = |line: &&String| line.contains("db.statement") || line.contains("summary");
    for text in [secret, &hex] {
        let found = events.with(text);
        let found: Vec<_> = found.iter().filter(of_the_driver).collect();
        assert!(found.is_empty(), "{found:#?}");
    }
}

/// Texts that are their own positions.
struct Texts(Vec<String>);

impl batchwright::Source for Texts {
    type Item = String;
    type Position = String;
    type Reader = TextsReader;

    async fn describe(&self) -> Result<Value> {
        Ok(json!({ "texts": self.0 }))
    }

    async fn open(&self, after: Option<String>) -> Result<TextsReader> {
        let after = after.unwrap_or_default();
        Ok(TextsReader(
            self.0
                .iter()
                .filter(|text| **text > after)
                .cloned()
                .collect(),
        ))
    }
}

struct TextsReader(std::collections::VecDeque<String>);

impl batchwright::Reader for TextsReader {
    type Item = String;
    type Position = String;

    async fn next(&mut self) -> Result<Option<batchwright::Record<String, String>>> {
        Ok(self.0.pop_front().map(|text| (Ok(text.clone()), text)))
    }
}

/// The positions of what was set aside for the last run, in their order.
async fn set_aside(db: &My) -> Vec<i64> {
    let last = "select position from batchwright_reject where run = (select max(run) from batchwright_run) order by id";
    let found: Vec<String> = sqlx::query_scalar(last)
        .fetch_all(&db.pool)
        .await
        .expect("no rejects");
    let found = found
        .iter()
        .map(|position| position.parse().expect("a number"));
    let mut all: Vec<i64> = found.collect();
    all.sort_unstable();
    all
}

/// What becomes of the rows from 1 on if the function has two statements for each, and the second one is refused for some. So there is
/// something to undo of each bad row. Returns how often the function was called.
async fn write_with_each(db: &My, key: i64, (last, chunk): (i64, usize), bad: &[i64]) -> i64 {
    db.run("delete from `rows`; insert into `rows` values (-1)")
        .await;
    let store = db.process().await;
    let calls = AtomicI64::new(0);
    let work = async |cx: Cx<MysqlTx>| {
        let items = cx.step("load").read(records(1..=last)).chunks(chunk);
        let write = async |tx: &mut MysqlTx, ids: &[i64]| {
            let each = mysql::each(tx, ids, async |tx, id| {
                calls.fetch_add(1, Relaxed);
                db.put(tx, *id).await?;
                let second = if bad.contains(id) { -1 } else { 10_000 + id };
                db.put(tx, second).await
            });
            each.await
        };
        Ok(items.max_rejects(1000).write_each(write).await?)
    };
    let done = Job::new("each", key).run(&store, work).await;
    let counts = done.expect("the job failed").value;
    let good: Vec<_> = (1..=last).filter(|id| !bad.contains(id)).collect();
    let text = format!("{last} in chunks of {chunk}, bad {bad:?}");
    let expected = (last as u64, good.len() as u64, bad.len() as u64);
    assert_eq!(
        (counts.read, counts.written, counts.rejected),
        expected,
        "{text}"
    );
    assert_eq!(set_aside(db).await, bad, "{text}");
    let second = good.iter().map(|id| 10_000 + id);
    let expected = [-1].into_iter().chain(good.iter().copied()).chain(second);
    assert_eq!(db.rows().await, expected.collect::<Vec<_>>(), "{text}");
    calls.into_inner()
}

/// Each item is written as a whole or not at all, wherever the bad ones are, and each chunk is saved once. A good item is written twice at
/// most, or a few times if several are bad around it. Nobody has to hear of the statements that have failed.
async fn r21_each_item_is_written_or_undone_by_itself(db: &My) {
    let all: Vec<i64> = (1..=120).collect();
    let every_third: Vec<i64> = (1..=40).map(|n| 3 * n).collect();
    let events = Events::new();
    for (key, (last, chunk, bad, most)) in (1..).zip([
        (250, 250, &[][..], 250),
        (250, 250, &[1], 250),
        (250, 250, &[100], 352),
        (250, 250, &[101], 351),
        (250, 250, &[250], 302),
        (250, 100, &[57, 58, 60, 199, 250], 500),
        (120, 120, &every_third, 240),
        (120, 120, &all, 120),
        (1, 1, &[1], 1),
    ]) {
        let calls = write_with_each(db, key, (last, chunk), bad).await;
        assert!(calls <= most, "{calls} calls for {last}, bad {bad:?}");
    }
    for part in db.table("part").await {
        assert!(part["seq"].as_i64().is_some_and(|seq| seq <= 3), "{part}");
    }
    assert_eq!(events.with("a statement has failed"), [""; 0]);
}

/// Two rows of a chunk hurt each other: the one that was read first is written, and the other one is to blame. A row needs the one before it:
/// if that one is bad, both are.
async fn r21_each_blames_the_right_one_of_two_items(db: &My) {
    db.run(
        "create table orders (
            id bigint primary key, code bigint unique, parent bigint, amount bigint, constraint some check (amount > 0),
            foreign key (parent) references orders (id)
        ) engine = innodb",
    )
    .await;
    let store = db.process().await;
    let work = async |cx: Cx<MysqlTx>| {
        let items = cx.step("load").read(records(1..=150)).chunks(150);
        let write = async |tx: &mut MysqlTx, ids: &[i64]| {
            let each = mysql::each(tx, ids, async |tx, id| {
                // 90 has the code of 20, and 120 that of 90, which is free because 90 is not there. 30 has no amount, 31 needs 30, and 32
                // needs 31. 140 needs 20.
                let code = [(90, 20), (120, 90)].iter().find(|(n, _)| n == id);
                let code = code.map_or(*id, |(_, code)| *code);
                let parent = match id {
                    31 | 32 => Some(id - 1),
                    140 => Some(20),
                    _ => None,
                };
                let insert = sqlx::query("insert into orders values (?, ?, ?, ?)");
                let insert = insert.bind(id).bind(code).bind(parent);
                let amount = if *id == 30 { 0 } else { *id };
                insert.bind(amount).execute(&mut **tx).await?;
                Ok(())
            });
            each.await
        };
        Ok(items.max_rejects(9).write_each(write).await?)
    };
    let done = Job::new("job", 1).run(&store, work).await;
    let counts = done.expect("the job failed").value;
    assert_eq!((counts.written, counts.rejected), (146, 4));
    assert_eq!(set_aside(db).await, [30, 31, 32, 90]);
}

/// A deadlock undoes everything, and a wrong statement or a wrong password would be there for the next item as well. So these end the call,
/// and no item is to blame. An error that the function has made itself is about the item, like one that it marks as such.
async fn r21_each_ends_with_an_error_that_is_not_about_an_item(db: &My) {
    let wrong = "insert into nowhere values (1)";
    for (n, what) in (1..).zip(["passes", "wrong", "fatal", "a text", "bad"]) {
        let store = db.process().await;
        let calls = AtomicI64::new(0);
        let first = 1000 * n;
        let work = async |cx: Cx<MysqlTx>| {
            let items = cx.step("load").read(records(1..=9)).max_rejects(9);
            let write = async |tx: &mut MysqlTx, ids: &[i64]| {
                let is_first = calls.fetch_add(1, Relaxed) == 0;
                let each = mysql::each(tx, ids, async |tx, id| {
                    db.put(tx, first + id).await?;
                    match what {
                        _ if *id != 5 => Ok(()),
                        "passes" if is_first => in_tx(tx, BUSY).await,
                        "wrong" => in_tx(tx, wrong).await,
                        "fatal" => Err(fatal("the password is wrong")),
                        "a text" => Err("5 has no customer".into()),
                        "bad" => in_tx(tx, wrong).await.map_err(bad),
                        _ => Ok(()),
                    }
                });
                each.await
            };
            Ok(items.write_each(write).await?)
        };
        let done = Job::new("job", n).run(&store, work).await;
        let written = db.rows_between(first, first + 100).await;
        match what {
            "passes" => {
                assert_eq!(done.expect(what).value.written, 9);
                assert_eq!(calls.into_inner(), 2, "the whole chunk is written again");
            }
            "a text" | "bad" => {
                let counts = done.expect(what).value;
                assert_eq!((counts.written, counts.rejected), (8, 1), "{what}");
                assert_eq!(set_aside(db).await, [5], "{what}");
            }
            _ => {
                let error = done.expect_err(what);
                assert_eq!(error.kind(), ErrorKind::Function, "{error:?}");
                let says = if what == "wrong" {
                    "nowhere"
                } else {
                    "the password"
                };
                assert!(format!("{error:?}").contains(says), "{error:?}");
                assert_eq!(written, [0; 0], "{what}");
                assert_eq!(set_aside(db).await, [0; 0], "{what}");
            }
        }
    }
}

/// Also in a step without items, and inside of itself: an order with its lines. The bad line goes away alone, and the order that is there
/// already goes away with all its lines.
async fn r21_each_can_be_inside_of_another_one(db: &My) {
    db.run("insert into `rows` values (21), (30); create table refused (orders bigint, line bigint) engine = innodb").await;
    let store = db.process().await;
    let work = async |cx: Cx<MysqlTx>| {
        let work = async |tx: &mut MysqlTx| {
            let orders = mysql::each(tx, &[10, 20, 30, 40], async |tx, order| {
                let lines = [order + 1, order + 2, order + 3];
                let written = mysql::each(tx, &lines, async |tx, line| db.put(tx, *line).await);
                let written = written.await?;
                db.put(tx, *order).await?;
                for (line, written) in lines.iter().zip(written) {
                    if written.is_err() {
                        in_tx(tx, &format!("insert into refused values ({order}, {line})")).await?;
                    }
                }
                Ok(())
            });
            let orders = [10, 20, 30, 40].into_iter().zip(orders.await?);
            let bad = orders.filter(|(_, written)| written.is_err());
            let bad: Vec<i64> = bad.map(|(order, _)| order).collect();
            db.put(tx, 99).await?;
            Ok(bad)
        };
        Ok(cx.step("orders").tx(work).await?)
    };
    let done = Job::new("job", 1).run(&store, work).await;
    assert_eq!(done.expect("the job failed").value, [30]);
    let expected = [10, 11, 12, 13, 20, 21, 22, 23, 30, 40, 41, 42, 43, 99];
    assert_eq!(db.rows().await, expected);
    assert_eq!(db.ask("select sum(line) div 1 from refused").await, 21);
}

/// The function for an item ends the transaction. What is done after that would be there whatever becomes of the chunk. A table that it makes
/// does the same.
async fn r20_the_function_for_each_item_leaves_the_transaction_open(db: &My) {
    db.run("create table total (id int) engine = innodb").await;
    for (n, ends) in (1..).zip([
        "commit",
        "rollback",
        "commit; start transaction",
        "rollback; start transaction",
        "truncate total",
    ]) {
        for fails in [false, true] {
            let store = db.process().await;
            let calls = AtomicI64::new(0);
            let work = async |cx: Cx<MysqlTx>| {
                let items = cx.step("load").read(records(1..=3)).max_rejects(3);
                let write = async |tx: &mut MysqlTx, ids: &[i64]| {
                    calls.fetch_add(1, Relaxed);
                    let each = mysql::each(tx, ids, async |tx, _| {
                        in_tx(tx, ends).await?;
                        match fails {
                            true => Err("it is bad".into()),
                            false => Ok(()),
                        }
                    });
                    each.await
                };
                Ok(items.write_each(write).await?)
            };
            let key = 10 * n + i64::from(fails);
            let done = Job::new("job", key).run(&store, work).await;
            let text = format!("`{ends}`, fails: {fails}");
            let error = done.expect_err(&text);
            assert_eq!(error.kind(), ErrorKind::Misuse, "{text}: {error:?}");
            assert_eq!(calls.into_inner(), 1, "{text}");
        }
    }
}

/// A temporary table stays there when the transaction is undone. The function makes it each time and never takes it away, also if it fails in
/// the middle. All calls have the same connection, as far as the engine uses it again.
async fn r20_a_temporary_table_does_not_reach_the_next_function(db: &My) {
    db.run("create table orders (id bigint primary key, amount bigint, constraint some check (amount > 0)) engine = innodb").await;
    let store = db.store(one_connection());
    let mut sessions_used = vec![];
    for (key, drops) in [(1, false), (2, true)] {
        let work = async |cx: Cx<MysqlTx>| {
            let used = Mutex::new(HashSet::new());
            for (step, first) in [("one", 0), ("two", 100)] {
                let items = cx.step(step).read(records(1..=60)).chunks(20);
                let write = async |tx: &mut MysqlTx, ids: &[i64]| {
                    let session = session(tx).await?;
                    used.lock().unwrap().insert(session);
                    in_tx(
                        tx,
                        "create temporary table staging (id bigint, amount bigint)",
                    )
                    .await?;
                    let mut query = sqlx::QueryBuilder::new("insert into staging ");
                    query.push_values(ids, |mut row, id| {
                        let amount = if [7, 8, 41].contains(id) { -id } else { *id };
                        row.push_bind(1000 * key + first + id).push_bind(amount);
                    });
                    query.build().execute(&mut **tx).await?;
                    in_tx(tx, "insert into orders select * from staging").await?;
                    if drops {
                        in_tx(tx, "drop temporary table staging").await?;
                    }
                    Ok(())
                };
                let counts = items.max_rejects(3).write(write).await?;
                assert_eq!((counts.written, counts.rejected), (57, 3));
            }
            Ok(used.into_inner().unwrap())
        };
        let done = Job::new("job", key).run(&store, work).await;
        let used = done.expect("the table is there already").value;
        sessions_used.push(used.len());
    }
    // The one that cleans up after itself loses its connection only if it has failed in the middle.
    assert!(sessions_used[0] > sessions_used[1], "{sessions_used:?}");
    assert_eq!(db.ask("select count(*) from orders").await, 4 * 57);
}

/// The server would close the connection while they are on their way, so the start would try that again and again. Here the next one says the
/// same, and the text is not too large for the one after that.
async fn r31_a_result_that_is_too_large_for_the_server_says_so(db: &My) {
    let most = db
        .ask("select cast(@@global.max_allowed_packet as signed)")
        .await;
    let store = db.process().await;
    let text = |length: i64| "x".repeat(usize::try_from(length).unwrap_or_default());
    for what in ["a result", "an input", "the value of the job"] {
        let start = async |length: i64| {
            let of = |it: &str| text(if what == it { length } else { 1 });
            let work = async |cx: Cx<MysqlTx>| {
                let result = cx.step("result").run(async |_| Ok(of("a result"))).await?;
                let parts = cx.step("parts").parts(async || Ok(vec![of("an input")]));
                let each = async |part: Part<MysqlTx>, input: String| {
                    assert_eq!(input.len(), of("an input").len());
                    Ok(part.tx(async |_| Ok(())).await?)
                };
                parts.each(1, each).await?;
                assert_eq!(result.len(), of("a result").len());
                Ok(of("the value of the job"))
            };
            let job = Job::new("job", what).patience(2 * SECOND);
            job.run(&store, work).await.map(|report| report.value.len())
        };
        for _ in 1..=2 {
            let error = start(most).await.expect_err(what);
            assert_eq!(error.kind(), ErrorKind::Misuse, "{what}: {error:?}");
            assert!(
                format!("{error:?}").contains("max_allowed_packet"),
                "{what}: {error:?}"
            );
        }
        start(most - 100_000).await.expect(what);
    }
}

/// A server or a pool can set many of them, and some change what a statement means. The engine makes all of its calls, and a step inside of a
/// part is there as well. The last ones are only known to MariaDB.
async fn the_engine_works_whatever_the_modes_of_the_session_are(db: &My) {
    let mut all = vec![
        "set session sql_mode = ''",
        "set session sql_mode = 'ANSI'",
        "set session sql_mode = 'TRADITIONAL,ONLY_FULL_GROUP_BY'",
        "set session sql_mode = 'NO_BACKSLASH_ESCAPES,HIGH_NOT_PRECEDENCE,NO_UNSIGNED_SUBTRACTION,NO_AUTO_VALUE_ON_ZERO,PAD_CHAR_TO_FULL_LENGTH'",
        "set session sql_safe_updates = 1",
        "set session autocommit = 0",
        "set session completion_type = 'CHAIN'",
        "set session sql_select_limit = 1000",
        "set session time_zone = '+09:00', session lc_time_names = 'ko_KR'",
        "set session group_concat_max_len = 4, session div_precision_increment = 0",
        "set session collation_connection = 'utf8mb4_bin'",
    ];
    if db.is_maria {
        all.extend([
            "set session sql_mode = 'ORACLE'",
            "set session sql_mode = 'MSSQL'",
            "set session sql_mode = 'SIMULTANEOUS_ASSIGNMENT,TIME_ROUND_FRACTIONAL'",
        ]);
    }
    for (number, set) in all.into_iter().enumerate() {
        let store = db.store(sessions(set));
        store
            .prepare()
            .await
            .unwrap_or_else(|e| panic!("{set}: {e:?}"));
        for (call, _) in rights_of_calls() {
            let key = format!("{call} {number}");
            let run = run_for_calls(&store, &key).await;
            let run = run.unwrap_or_else(|e| panic!("{set}: {call}: {e:?}"));
            if ["again(..)", "delete(..)"].contains(&&*call) {
                store.abandon("job", &key).await.expect(&call);
            }
            let fresh = format!("new {key}");
            let key = if call == "a start" { &fresh } else { &key };
            let made = make_call(&store, &call, key, run).await;
            made.unwrap_or_else(|e| panic!("{set}: {call}: {e:?}"));
        }
        db.run("delete from `rows`").await;
        let work = async |cx: Cx<MysqlTx>| {
            let parts = cx.step("parts").parts(async || Ok(vec![0, 10]));
            let each = async |part: Part<MysqlTx>, first: i64| {
                let load = part
                    .step("load")
                    .read(records(first + 1..=first + 5))
                    .chunks(2);
                let load = load.write(async |tx: &mut MysqlTx, ids: &[i64]| {
                    for id in ids {
                        db.put(tx, *id).await?;
                    }
                    Ok(())
                });
                load.await?;
                Ok(())
            };
            parts.each(2, each).await?;
            Ok(())
        };
        let done = Job::new("whole", number as i64).run(&store, work).await;
        let _ = done.unwrap_or_else(|e| panic!("{set}: {e:?}"));
        assert_eq!(
            db.rows().await,
            [1, 2, 3, 4, 5, 11, 12, 13, 14, 15],
            "{set}"
        );
    }
}

/// An alarm has a user who can read the tables and nothing else. He sees everything, and can change nothing.
async fn r40_a_user_who_may_only_read_sees_everything(db: &My) {
    let (_, rights) = on_this_page()
        .split_once("create user shop_watch")
        .expect("no user");
    let (_, rights) = rights.split_once(';').expect("no end");
    let (rights, _) = rights.split_once("```").expect("no end");
    let rights = rights
        .replace("shop_watch", "{user}")
        .replace("shop.", &format!("{}.", db.name));
    let role = db.role(&rights).await;
    let owner = db.process().await;
    run_for_calls(&owner, "left").await.expect("no run");
    whole_start(&owner, "done").await.expect("no run");
    let store = Mysql::new(pool_options().connect_lazy_with(role));
    let does = async |args: &str| {
        let args = args.split(' ').map(Into::into).collect();
        let (mut out, mut errors) = (vec![], vec![]);
        let code = operate_into(&store, args, &mut out, &mut errors).await;
        let text = [out, errors].map(|text| String::from_utf8(text).expect("no text"));
        (code, text)
    };
    for (args, ends, says) in [
        ("runs", 0, "job  left  at work for "),
        ("runs --json", 0, "\"key\":\"left\""),
        ("show job left", 0, "left  at work"),
        ("show job --json", 0, "\"history\":"),
        ("rejects job done", 0, "it is broken"),
        ("check --late job=1h", 0, "all is well"),
        (
            "check --idle 0s --unclean --late other=1h",
            2,
            "unclean: job done",
        ),
        ("prepare", 0, "the tables have all"),
    ] {
        let (code, [out, errors]) = does(args).await;
        assert_eq!((code, &*errors), (ends, ""), "{args}");
        assert!(out.contains(says), "{args}: {out}");
    }
    for args in [
        "stop job left",
        "unblock job left",
        "abandon job left --yes",
        "again job done --yes",
        "drop-step job left left --yes",
        "delete 0s --yes",
    ] {
        let (code, [out, errors]) = does(args).await;
        assert_eq!((code, &*out), (1, ""), "{args}");
        assert!(errors.contains("command denied"), "{args}: {errors}");
    }
}

/// The server makes the leases of a split from its parts. It finds these by their key, also if all it knows is that the tables are tiny.
async fn r10_a_large_split_reads_few_rows_after_small_ones(db: &My) {
    let store = db.store(one_connection());
    for step in 0..3 {
        let small = start_with(&store, "small", &format!("step {step}"), 10).await;
        take_some(&store, &small, &[], 1).await;
    }
    db.run("analyze table batchwright_lease, batchwright_part, batchwright_step")
        .await;
    let before = rows_read(&store).await;
    start_with(&store, "key", "step", 3_000).await;
    let read = rows_read(&store).await - before;
    assert!(read < 15_000, "{read} rows were read to make 3,000 parts");
}

/// Somebody has a row for longer than a session waits for it. The server undoes only the statement that has waited, and what was written before
/// it is still there. So the chunk is written again as a whole, in whatever way a function writes. Nothing comes twice, and no row is to blame.
/// A function that passes over the error saves the others, and somebody hears of it.
async fn r19_a_row_that_somebody_keeps_is_waited_for_again(db: &My) {
    db.run("create table account (id bigint primary key, balance bigint not null) engine = innodb; insert into account values (1, 0)")
        .await;
    db.run("insert into `rows` values (-1)").await;
    let store = db.store(sessions("set session innodb_lock_wait_timeout = 1"));
    let events = Events::new();
    let ways = [
        "tx",
        "write",
        "a bad row",
        "write_each",
        "each",
        "passes over",
    ];
    for (key, way) in (1..).zip(ways) {
        let (calls, has_written) = (AtomicI64::new(0), Notify::new());
        let first = 100 * key;
        // The third item needs the row that somebody has.
        let one = async |tx: &mut MysqlTx, id: i64| {
            calls.fetch_add(i64::from(id == 1), Relaxed);
            let row = if way == "a bad row" && id == 6 {
                -1
            } else {
                first + id
            };
            db.put(tx, row).await?;
            if id == 3 {
                has_written.notify_one();
                in_tx(tx, "update account set balance = balance + 1 where id = 1").await?;
            }
            Ok::<_, batchwright::BoxError>(())
        };
        let all = async |tx: &mut MysqlTx, ids: &[i64]| {
            for id in ids {
                let done = one(tx, *id).await;
                if way != "passes over" {
                    done?;
                }
            }
            Ok(())
        };
        let work = async |cx: Cx<MysqlTx>| {
            let step = cx.step("step");
            if way == "tx" {
                step.tx(async |tx| all(tx, &[1, 2, 3, 4, 5, 6, 7, 8]).await)
                    .await?;
                return Ok((8, 0));
            }
            let items = step.read(records(1..=8)).max_rejects(1);
            let counts = match way {
                "write_each" => {
                    let write = async |tx: &mut MysqlTx, ids: &[i64]| {
                        let mut results = vec![];
                        for id in ids {
                            results.push(one(tx, *id).await);
                        }
                        Ok(results)
                    };
                    items.write_each(write).await?
                }
                "each" => {
                    let write = async |tx: &mut MysqlTx, ids: &[i64]| {
                        mysql::each(tx, ids, async |tx, id| one(tx, *id).await).await
                    };
                    items.write_each(write).await?
                }
                _ => items.write(all).await?,
            };
            Ok((counts.written, counts.rejected))
        };
        let other = async {
            let mut other = db
                .begin("start transaction; select * from account where id = 1 for update")
                .await;
            has_written.notified().await;
            sleep(15 * SHORT).await;
            let end = sqlx::raw_sql("rollback").execute(&mut other).await;
            end.expect("it has the row");
        };
        // The other one has it first.
        let job = async {
            sleep(SHORT).await;
            Job::new("job", key).run(&store, work).await
        };
        let (done, ()) = join(job, other).await;
        let done = done.unwrap_or_else(|e| panic!("{way}: {e:?}")).value;
        let bad = u64::from(way == "a bad row");
        assert_eq!(done, (8 - bad, bad), "{way}");
        let rows = (1..=8).filter(|id| bad == 0 || *id != 6);
        let rows: Vec<_> = rows.map(|id| first + id).collect();
        assert_eq!(db.rows_between(first, first + 100).await, rows, "{way}");
        let passes = way == "passes over";
        assert_eq!(calls.into_inner() == 1, passes, "{way}");
        let balance = db.ask("select balance from account").await;
        assert_eq!(balance, if passes { key - 1 } else { key }, "{way}");
        let heard = events.with("a statement has failed, and the function has gone on");
        assert_eq!(heard.len(), usize::from(passes), "{way}: {heard:?}");
    }
}

/// Somebody ends all sessions again and again, as an operator does or a proxy: those in which a function works or commits, those of the engine,
/// and that of the heartbeat. Every row is there once, and none is to blame.
async fn r19_sessions_that_somebody_ends_cost_no_row(db: &My) {
    let processes = [db.process().await, db.process().await];
    let work = async |cx: Cx<MysqlTx>| {
        let parts = cx.step("load").parts(async || Ok((0..4).collect()));
        let each = async |part: Part<MysqlTx>, number: i64| {
            let rows = part.read(records(100 * number + 1..=100 * number + 60));
            let rows = rows.chunks(5).max_rejects(60);
            let write = async |tx: &mut MysqlTx, rows: &[i64]| {
                insert(tx, rows).await?;
                in_tx(tx, "select sleep(0.01)").await
            };
            rows.write(write).await?;
            Ok(())
        };
        Ok(parts.each(2, each).await?)
    };
    let (is_over, ended) = (AtomicI64::new(0), AtomicI64::new(0));
    let starts = async {
        let starts = processes
            .iter()
            .map(|store| Job::new("job", 1).run(store, work));
        let done = join_all(starts).await;
        is_over.store(1, Relaxed);
        done
    };
    let ends = async {
        for n in 0..25 {
            sleep(Duration::from_millis(20 + 17 * n % 50)).await;
            if is_over.load(Relaxed) == 1 {
                return;
            }
            db.end_sessions().await;
            ended.fetch_add(1, Relaxed);
        }
    };
    let (done, ()) = join(starts, ends).await;
    for done in done {
        let counts = done.expect("the same can work the next time").value;
        assert_eq!((counts.read, counts.written), (240, 240));
    }
    let rows = (0..4).flat_map(|number| 100 * number + 1..=100 * number + 60);
    assert_eq!(db.rows().await, rows.collect::<Vec<_>>());
    assert_eq!(db.table("reject").await.len(), 0);
    let ended = ended.into_inner();
    assert!(ended > 5, "only {ended} times");
}

/// The store does not know the tables yet, and somebody has the first one that it looks at for longer than a statement may take. Or somebody
/// has the one in which the work is saved for longer than a start tries again. Then the error is one of the database, although the function has
/// done its work. In MySQL the limit is only for statements that read, so there the save just waits.
async fn r19_a_time_limit_for_statements_is_nothing_that_the_job_has_done(db: &My) {
    let set = match db.is_maria {
        true => "set session max_statement_time = 0.3",
        false => "set session max_execution_time = 300",
    };
    for (key, table, secs) in [(1, "version", 0.8), (2, "version", 5.0), (3, "part", 5.0)] {
        let (store, calls) = (db.store(sessions(set)), AtomicI64::new(0));
        let is_at_work = Notify::new();
        let locks = async |secs: f64| {
            let sql = format!(
                "lock tables batchwright_{table} write; select sleep({secs}); unlock tables"
            );
            sqlx::raw_sql(AssertSqlSafe(sql)).execute(&db.pool).await
        };
        let work = async |cx: Cx<MysqlTx>| {
            let work = async |tx: &mut MysqlTx| {
                calls.fetch_add(1, Relaxed);
                is_at_work.notify_one();
                db.put(tx, key).await?;
                sleep(3 * SHORT).await;
                Ok(())
            };
            Ok(cx.step("step").tx(work).await?)
        };
        let is_at_the_end = table == "part";
        let start = async {
            if !is_at_the_end {
                sleep(2 * SHORT).await;
            }
            let job = Job::new("job", key).patience(25 * SHORT);
            job.run(&store, work).await
        };
        let lock = async {
            if is_at_the_end {
                is_at_work.notified().await;
            }
            locks(secs).await
        };
        let (done, locked) = join(start, lock).await;
        locked.expect(table);
        let kind = done.as_ref().err().map(Error::kind);
        let is_over = secs > 1.0 && (db.is_maria || !is_at_the_end);
        let expected = is_over.then_some(ErrorKind::Unavailable);
        assert_eq!(kind, expected, "{table} for {secs} s: {done:?}");
        assert_eq!(calls.load(Relaxed) > 0, key != 2, "{table} for {secs} s");
    }
    let written: &[i64] = if db.is_maria { &[1] } else { &[1, 3] };
    assert_eq!(db.rows().await, written);
}

/// A function runs another job, whose last try is over while somebody still has a table. The function has more time than that job. In MySQL no
/// time limit ends a statement that writes, but one for the wait does.
async fn r19_what_another_job_has_given_up_can_work_the_next_time(db: &My) {
    let (set, secs) = match db.is_maria {
        true => ("set session max_statement_time = 0.3", 3),
        false => ("set session lock_wait_timeout = 1", 6),
    };
    let (outer, inner) = (db.process().await, db.store(sessions(set)));
    let (tries, is_at_work) = (AtomicI64::new(0), Notify::new());
    let work = async |cx: Cx<MysqlTx>| {
        let run_another = async |_| {
            tries.fetch_add(1, Relaxed);
            let work = async |cx: Cx<MysqlTx>| {
                let work = async |tx: &mut MysqlTx| {
                    db.put(tx, 1).await?;
                    is_at_work.notify_one();
                    sleep(2 * SHORT).await;
                    Ok(())
                };
                Ok(cx.step("step").tx(work).await?)
            };
            let job = Job::new("inner", 1).patience(3 * SHORT);
            Ok(job.run(&inner, work).await.map(drop)?)
        };
        Ok(cx.step("step").run(run_another).await?)
    };
    let lock = async {
        is_at_work.notified().await;
        let sql =
            format!("lock tables batchwright_part write; select sleep({secs}); unlock tables");
        sqlx::raw_sql(AssertSqlSafe(sql)).execute(&db.pool).await
    };
    let job = Job::new("outer", 1).patience(100 * SHORT);
    let (done, locked) = join(job.run(&outer, work), lock).await;
    locked.expect("it was not locked");
    let _ = done.expect("the function was not called again");
    assert!(tries.load(Relaxed) > 1, "the first try was good enough");
    assert_eq!(db.rows().await, [1]);
}

/// Above `read committed` a transaction sees everything as it was when it has looked for the first time, and at the highest level nobody can
/// change what it has seen. The bad rows are found all the same.
async fn r21_bad_rows_are_found_at_every_isolation_level(db: &My) {
    db.run("insert into `rows` values (13), (14), (77)").await;
    for (n, level) in (1..).zip(LEVELS) {
        let store = db.store(sessions(level));
        let first = 1000 * n;
        let work = async |cx: Cx<MysqlTx>| {
            let items = cx.step("load").read(records(1..=80)).max_rejects(3);
            let write = async |tx: &mut MysqlTx, ids: &[i64]| {
                in_tx(tx, "select count(*) from `rows`").await?;
                for id in ids {
                    let is_bad = [13, 14, 77].contains(id);
                    db.put(tx, if is_bad { *id } else { first + id }).await?;
                }
                Ok(())
            };
            Ok(items.write(write).await?)
        };
        let done = Job::new("job", first).run(&store, work).await;
        let counts = done.expect(level).value;
        assert_eq!((counts.written, counts.rejected), (77, 3), "{level}");
        assert_eq!(set_aside(db).await, [13, 14, 77], "{level}");
        let written = db.rows_between(first, first + 100).await;
        assert_eq!(written.len(), 77, "{level}");
    }
}

/// What is refused while a bad row is looked for is taken back, and the next call has the same transaction. Only what is written, and the
/// last call before a row is blamed, have one of their own.
async fn r21_what_is_refused_costs_no_transaction(db: &My) {
    db.run("insert into `rows` values (5)").await;
    let store = db.process().await;
    let calls = Mutex::new(vec![]);
    let work = async |cx: Cx<MysqlTx>| {
        let write = async |tx: &mut MysqlTx, ids: &[i64]| {
            // Each transaction has a row of its own in there, which nobody else can see.
            let number = of_tx(tx, "select cast(tx as char) from batchwright_mark").await?;
            let written = insert(tx, ids).await;
            let call = (number, ids.to_vec(), written.is_ok());
            calls.lock().unwrap().push(call);
            written
        };
        let items = cx.step("load").read(records(1..=8)).max_rejects(1);
        Ok(items.write(write).await?)
    };
    let done = Job::new("job", 1).run(&store, work).await;
    assert_eq!(done.expect("the job failed").value.rejected, 1);
    let calls = calls.into_inner().unwrap();
    let what: Vec<_> = calls.iter().map(|(_, ids, ok)| (&**ids, *ok)).collect();
    let expected: [(&[i64], bool); 7] = [
        (&[1, 2, 3, 4, 5, 6, 7, 8], false),
        (&[1, 2, 3, 4], true),
        (&[5, 6, 7, 8], false),
        (&[5, 6], false),
        (&[5], false),
        (&[5], false),
        (&[6, 7, 8], true),
    ];
    assert_eq!(what, expected);
    let of = |call: usize| &calls[call].0;
    assert!(of(2) == of(3) && of(3) == of(4), "{calls:?}");
    let others = HashSet::from([0, 1, 2, 5, 6].map(of));
    assert_eq!(others.len(), 5, "{calls:?}");
}

/// A writer has savepoints of its own, by hand and with sqlx, and leaves some of them open. That of the engine is in front of all of them,
/// so what is refused goes away as a whole.
async fn r21_the_savepoints_of_a_writer_are_its_own(db: &My) {
    db.run("insert into `rows` values (5), (30)").await;
    let store = db.process().await;
    let add = async |connection: &mut MySqlConnection, ids: &[i64], more: i64| {
        let mut query = sqlx::QueryBuilder::new("insert into `rows` ");
        query.push_values(ids, |mut row, id| {
            row.push_bind(id + more);
        });
        query.build().execute(connection).await.map(drop)
    };
    let work = async |cx: Cx<MysqlTx>| {
        let write = async |tx: &mut MysqlTx, ids: &[i64]| {
            in_tx(tx, "savepoint mine; savepoint _sqlx_savepoint_1").await?;
            let mut inner = tx.begin().await?;
            add(&mut inner, ids, 1000).await?;
            let mut deeper = inner.begin().await?;
            // If this fails, both are rolled back with the next statement.
            add(&mut deeper, ids, 0).await?;
            deeper.commit().await?;
            inner.commit().await?;
            in_tx(tx, "savepoint mine").await
        };
        let items = cx.step("load").read(records(1..=40)).max_rejects(2);
        Ok(items.write(write).await?)
    };
    let done = Job::new("job", 1).run(&store, work).await;
    let counts = done.expect("the job failed").value;
    assert_eq!((counts.written, counts.rejected), (38, 2));
    assert_eq!(set_aside(db).await, [5, 30]);
    let good = (1..=40).filter(|n| ![5, 30].contains(n)).map(|n| 1000 + n);
    assert_eq!(db.rows().await, (1..=40).chain(good).collect::<Vec<_>>());
}

/// A writer that commits, begins another transaction and fails there: its rows would be written twice by another call. The savepoint has
/// ended with the first transaction, whatever the second one is like.
async fn r20_a_writer_that_goes_on_in_another_transaction_is_not_called_again(db: &My) {
    let fails = "insert into `rows` select 1 union all select 1";
    for (n, ends) in (1..).zip([
        "commit",
        "commit; start transaction",
        "rollback; start transaction",
        "rollback",
        "create table if not exists more (id int)",
    ]) {
        let store = db.process().await;
        let calls = AtomicI64::new(0);
        let work = async |cx: Cx<MysqlTx>| {
            let write = async |tx: &mut MysqlTx, ids: &[i64]| {
                calls.fetch_add(1, Relaxed);
                if ids.len() == 40 {
                    return Err(bad("there are too many of them"));
                }
                db.put(tx, 100 * n + ids[0]).await?;
                in_tx(tx, ends).await?;
                in_tx(tx, fails).await
            };
            let items = cx.step("load").read(records(1..=40)).max_rejects(40);
            Ok(items.write(write).await?)
        };
        let done = Job::new("job", n).run(&store, work).await;
        let error = done.expect_err("the writer has ended the transaction");
        assert_eq!(error.kind(), ErrorKind::Misuse, "`{ends}`: {error:?}");
        assert_eq!(calls.into_inner(), 2, "`{ends}`");
        assert_eq!(set_aside(db).await, [0; 0], "`{ends}`");
        let written = db.rows_between(100 * n, 100 * n + 100).await.len();
        assert_eq!(
            written,
            usize::from(!ends.starts_with("rollback")),
            "`{ends}`"
        );
    }
}

/// Each process has sessions of another time zone, and so has whoever looks. For all of them it is the same time: a run is as old, and a lease is
/// over at the same moment.
async fn r33_a_time_is_the_same_in_every_time_zone(db: &My) {
    let stores = [
        "set session time_zone = '+00:00'",
        "set session time_zone = '+12:45'",
        "set session time_zone = '-11:00'",
    ]
    .map(|set| db.store(sessions(set)));
    for (key, store) in (0..).zip(&stores) {
        let done = Job::new("job", key).run(store, async |cx: Cx<MysqlTx>| {
            Ok(cx.step("step").tx(async |_| Ok(())).await?)
        });
        let _ = done.await.expect("the job failed");
    }
    let hour = 60 * MINUTE;
    let mut seen = vec![];
    for store in &stores {
        let mut runs = store.runs(&RunQuery::new()).await.expect("no answer");
        runs.sort_by_key(|run| run.run);
        let now = store.now().await.expect("no answer");
        for run in &runs {
            let age = now.duration_since(run.created_at).expect("it has begun");
            let took = run.ended_at.expect("it has ended");
            let took = took.duration_since(run.created_at);
            assert!(age < MINUTE && took.is_ok(), "{age:?}, {took:?}");
        }
        let times = runs.iter().map(|run| (run.created_at, run.ended_at));
        seen.push(times.collect::<Vec<_>>());
        let late = RunQuery::new().ended_before(hour);
        assert_eq!(store.runs(&late).await.expect("no answer").len(), 0);
        assert_eq!(store.delete(hour).await.expect("no answer"), 0);
    }
    assert!(seen[0].len() == 3 && seen[0] == seen[1] && seen[1] == seen[2]);

    for (owner, lease) in [(1, MINUTE), (2, SHORT)] {
        let key = format!("lease {owner}");
        let (at, _) = start_with(&stores[1], &key, "step", 1).await;
        let start = NUMBERS.fetch_add(1, Relaxed);
        let opened = stores[1].open("job", &key, &Value::Null, start, lease, false);
        opened.await.expect("no run");
        let taken = stores[1].take(&at, start, owner, lease, &[], &[]).await;
        assert!(matches!(taken, Ok(Take::Part(_))), "{taken:?}");
        sleep(3 * SHORT).await;
        for store in [&stores[0], &stores[2]] {
            let start = NUMBERS.fetch_add(1, Relaxed);
            let opened = store.open("job", &key, &Value::Null, start, MINUTE, false);
            opened.await.expect("no run");
            let taken = store.take(&at, start, start, SHORT, &[], &[]).await;
            let is_taken = matches!(taken, Ok(Take::Part(_)));
            assert_eq!(is_taken, lease == SHORT, "{lease:?}: {taken:?}");
            sleep(3 * SHORT).await;
        }
    }
}

/// MariaDB writes a table of its own to the disk if it has to put long texts aside for a question. That takes ten times as long, and MariaDB
/// 11.8 ends if the file of such a table is gone, which a second server with the same folder for temporary files does to it. A job needs none,
/// and neither does whoever looks at it. The store uses the same session for nearly everything here.
async fn r33_no_question_makes_a_table_on_the_disk_of_the_server(db: &My) {
    let store = db.store(one_connection());
    let on_disk = async || {
        let mut tx = begin(&store, MINUTE).await;
        let status = "show session status like 'Created_tmp_disk_tables'";
        let row = sqlx::raw_sql(status).fetch_one(&mut *tx).await;
        store.rollback(tx).await;
        sqlx::Row::get::<String, _>(&row.expect("no answer"), 1)
    };
    // The heartbeat has a session of its own, and only the whole server counts for that.
    let on_disk_of_all = async || {
        let status = "show global status like 'Created_tmp_disk_tables'";
        let row = sqlx::raw_sql(status).fetch_one(&db.pool).await;
        sqlx::Row::get::<String, _>(&row.expect("no answer"), 1)
    };
    let job = async |fails: bool| {
        let work = async |cx: Cx<MysqlTx>| {
            let text = cx
                .step("text")
                .run(async |_| Ok("a text".repeat(1000)))
                .await?;
            let parts = cx.step("parts").parts(async || Ok(vec![0, 10]));
            let each = async |part: Part<MysqlTx>, first: i64| {
                let rows = part.step("rows").read(records(first + 1..=first + 5));
                let rows = rows.chunks(2).max_rejects(1).map(async |n| match n % 10 {
                    3 => Err("it is a bad one".into()),
                    _ => Ok(n),
                });
                rows.write(insert).await?;
                Ok(())
            };
            parts.each(1, each).await?;
            match fails {
                true => Err("it is broken".into()),
                false => Ok(text),
            }
        };
        Job::new("whole", 1).run(&store, work).await
    };
    let mut wrong = vec![];
    for (call, _) in rights_of_calls() {
        let run = run_for_calls(&store, &call).await.expect(&call);
        if ["again(..)", "delete(..)"].contains(&&*call) {
            store.abandon("job", &call).await.expect(&call);
        }
        let before = on_disk().await;
        if call == "a start" {
            whole_start(&store, "all calls").await.expect("a start");
            job(true).await.expect_err("it is broken");
            for _ in 1..=2 {
                let _ = job(false).await.expect("nothing is broken");
            }
        } else {
            make_call(&store, &call, &call, run).await.expect(&call);
        }
        let after = on_disk().await;
        if after != before {
            wrong.push(format!("{call}: {before} before, {after} after"));
        }
    }
    let (at, start) = start_with(&store, "beat", "step", 3).await;
    let mut leases = vec![];
    for _ in 0..3 {
        let owner = NUMBERS.fetch_add(1, Relaxed);
        let taken = store.take(&at, start, owner, MINUTE, &[], &[]).await;
        assert!(matches!(taken, Ok(Take::Part(_))), "{taken:?}");
        leases.push((owner, MINUTE));
    }
    // Others make such tables meanwhile, but not each time.
    let mut needs_none = false;
    for _ in 0..200 {
        let before = on_disk_of_all().await;
        let beat = store.beat(start, MINUTE, &leases).await;
        assert!(beat.expect("no beat").lost.is_empty());
        store
            .note(at.run, start, &[work("step")])
            .await
            .expect("no note");
        needs_none = on_disk_of_all().await == before;
        if needs_none {
            break;
        }
    }
    if !needs_none {
        wrong.push("a heartbeat".into());
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
