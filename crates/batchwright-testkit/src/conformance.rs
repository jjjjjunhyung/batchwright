//! Checks that a [`Store`] does what its documentation and the rules say, for any database.
//!
//! The tests of a database crate implement [`Database`] and let [`conformance!`](crate::conformance!)
//! make a test of every check. The checks are written from `docs/rules.md`, `docs/tables.md` and
//! the documentation of the trait, not from a store. A name begins with the rule that is checked.

use batchwright::operate::operate_into;
use batchwright::store::{
    Beat, Cause, Claim, CommitError, Counts, Done, Ending, Finished, Inside, LEFT_IN_DOUBT, Opened,
    Other, Reject, RunInfo, RunQuery, RunState, Save, Settled, StartInfo, StepId, Store, TAKEN_OUT,
    Take, Totals, Unfinished, VANISHED_LIMIT, Work,
};
use batchwright::{BoxError, Cx, Error, ErrorKind, Job, Result, Times};
use futures_util::FutureExt;
use futures_util::future::{join, join_all, join3};
use serde_json::{Value, json};
use std::any::Any;
use std::cell::{Cell, RefCell};
use std::collections::BTreeSet;
use std::error::Error as StdError;
use std::fmt::{self, Display, Formatter};
use std::io::{self, Read, Write, stderr};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::panic::{AssertUnwindSafe, resume_unwind};
use std::sync::atomic::{AtomicI64, Ordering::Relaxed};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, Once, PoisonError};
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::time::{Instant, sleep, timeout};

/// A database that was made for one check, and what the checks need that a [`Store`] does not
/// offer.
pub trait Database: Sized {
    /// What is checked.
    type Store: Store + Clone;

    /// The store of one more process, with connections of its own.
    fn process(&self) -> impl Future<Output = Self::Store>;

    /// The store of a process that can have bad luck, if this database knows how.
    fn unlucky(&self) -> impl Future<Output = Self::Store> {
        self.process()
    }

    /// Whether nothing bad has happened to this process so far. Then it has to do everything right at the first try.
    fn had_luck(&self, _: &Self::Store) -> bool {
        true
    }

    /// Lets a process work until it returns, or until it dies.
    fn live<T>(
        &self,
        _: &Self::Store,
        work: impl Future<Output = T>,
    ) -> impl Future<Output = Option<T>> {
        async { Some(work.await) }
    }

    /// Writes a row of the user. There cannot be two with the same number.
    fn put(&self, tx: &mut Tx<Self>, row: i64) -> impl Future<Output = Result<()>>;

    /// Breaks a constraint that is not checked before the end of the transaction. False if the
    /// database has none.
    fn put_late(&self, tx: &mut Tx<Self>) -> impl Future<Output = Result<bool>>;

    /// Writes a row that the database does not take if another one is not there, as with a foreign key. False, and nothing is written, if
    /// the database has no such thing.
    fn put_behind(
        &self,
        _tx: &mut Tx<Self>,
        _row: i64,
        _other: i64,
    ) -> impl Future<Output = Result<bool>> {
        async { Ok(false) }
    }

    /// Chooses another isolation level for the transaction, which has to come before anything else in it. Does nothing if the database
    /// does not ask for that.
    fn isolate(&self, _tx: &mut Tx<Self>) -> impl Future<Output = Result<()>> {
        async { Ok(()) }
    }

    /// Writes items one by one for [`write_each`](batchwright::Reading::write_each), with the function that the database has for that.
    fn each<T>(
        &self,
        tx: &mut Tx<Self>,
        items: &[T],
        write: impl AsyncFn(&mut Tx<Self>, &T) -> Result<()>,
    ) -> impl Future<Output = Result<Vec<Result<()>>>> {
        one_by_one(tx, items, write)
    }

    /// Ends the transaction behind the back of the engine.
    fn end(&self, tx: &mut Tx<Self>, commit: bool) -> impl Future<Output = ()>;

    /// The rows of the user that were committed, in order.
    fn rows(&self) -> impl Future<Output = Vec<i64>>;

    /// Those from one number on up to another one, which is not among them. A check that has many of them would read all the others each time.
    fn rows_between(&self, first: i64, last: i64) -> impl Future<Output = Vec<i64>> {
        async move {
            let mut rows = self.rows().await;
            rows.retain(|row| (first..last).contains(row));
            rows
        }
    }

    /// The rows of one of the tables in `docs/tables.md`, with the names of their columns.
    fn table(&self, name: &str) -> impl Future<Output = Vec<Value>>;

    /// Those of one run. A check that makes many of them would read all the others each time.
    fn table_of(&self, name: &str, run: i64) -> impl Future<Output = Vec<Value>> {
        async move {
            let mut rows = self.table(name).await;
            rows.retain(|row| row["run"] == run);
            rows
        }
    }

    /// Gives the tables another version, or takes all of them away.
    fn set_version(&self, version: Option<i32>) -> impl Future<Output = ()>;

    /// Says that so much was added to the tables since 0.1.0, whatever is in them.
    fn set_additions(&self, additions: i32) -> impl Future<Output = ()>;

    /// Puts the tables of 0.1.0 in the place of these, without any rows.
    fn make_older(&self) -> impl Future<Output = ()>;

    /// Gives a run a state that this version of the crate does not know.
    fn set_state(&self, run: i64, state: &'static str) -> impl Future<Output = ()>;

    /// Takes out of a run what 0.1.0 does not write when it completes one.
    fn forget_totals(&self, run: i64) -> impl Future<Output = ()>;

    /// Whether its clock has nothing to do with that of the computer.
    fn has_a_clock_of_its_own(&self) -> bool {
        false
    }

    /// Whether a transaction is over once one of its statements has failed. In MySQL and MariaDB only the statement is undone.
    fn an_error_ends_the_transaction(&self) -> bool {
        true
    }

    /// Removes the database.
    fn remove(self) -> impl Future<Output = ()>;
}

/// A database that processes reach over a network.
pub trait Remote: Database {
    /// Like [`process`](Database::process), but its connections go over a line that can be held up
    /// and cut.
    fn remote(&self) -> impl Future<Output = (Self::Store, Line)>;

    /// A process whose job uses every connection it has, until the second value is dropped.
    fn busy(&self) -> impl Future<Output = (Self::Store, Box<dyn Any>)>;
}

/// The transaction of a database.
pub type Tx<D> = <<D as Database>::Store as Store>::Tx;

/// Writes one item after the other, whatever becomes of those before it.
pub(crate) async fn one_by_one<Tx, T>(
    tx: &mut Tx,
    items: &[T],
    write: impl AsyncFn(&mut Tx, &T) -> Result<()>,
) -> Result<Vec<Result<()>>> {
    let mut results = vec![];
    for item in items {
        results.push(write(tx, item).await);
    }
    Ok(results)
}

/// Makes a test of every check. `$database` is an async function that makes a new [`Database`],
/// or returns `None` if there is no server to make it on. A database that is not [`Remote`] leaves
/// out some checks with `conformance!(database, without a network)`, and one that is only in the memory of the program, so that
/// nobody else can change its tables or end its transactions, with `conformance!(database, without a server)`.
#[macro_export]
macro_rules! conformance {
    ($database:path) => {
        $crate::conformance!($database, without a network);
        $crate::conformance! { $database:
            r2_two_that_want_to_be_alone_never_both_work
            r4_a_split_does_not_come_in_while_the_run_ends
            r4_a_split_that_is_too_slow_does_not_keep_the_run_open
            r4_a_step_can_be_ended_although_an_owner_hangs
            r4_the_end_of_a_step_that_was_cut_off_is_brought_to_its_end
            r4_who_ends_a_step_too_late_changes_nothing
            r4_a_split_that_comes_after_its_step_was_taken_out_does_not_keep_the_run_open
            r4_a_step_that_was_ended_during_its_split_stays_so
            r4_a_step_whose_split_was_cut_off_ends_or_goes_on
            r5_a_start_can_meet_the_beginning_of_a_round
            r5_nothing_is_saved_after_a_run_was_given_up
            r5_a_run_can_be_given_up_although_an_owner_hangs
            r5_a_run_is_begun_anew_once_wherever_it_was_cut_off
            r5_a_run_that_was_begun_anew_has_no_old_owners
            r8_two_versions_of_a_program_do_not_both_begin_a_step
            r10_a_split_that_was_cut_off_is_whole_or_not_there
            r10_a_split_that_takes_longer_than_a_lease_comes_to_its_end
            r11_a_take_that_was_cut_off_loses_no_part
            r11_a_slow_take_gets_the_part_of_a_quick_one
            r11_who_waits_for_the_last_part_sees_the_step_done
            r11_a_take_is_right_whatever_happens_between_its_questions
            r11_a_lease_that_was_renewed_is_not_taken
            r11_a_beat_needs_no_connection_of_the_job
            r11_a_beat_does_not_wait_for_a_commit
            r38_a_note_needs_no_connection_of_the_job
            r11_a_take_does_not_wait_for_a_commit
            r11_a_take_is_quick_although_there_are_many_parts
            r11_the_end_of_a_start_and_its_last_take_can_pass_each_other
            r12_a_commit_under_way_is_seen_by_the_next_owner
            r12_a_part_that_is_done_is_not_given_away
            r12_a_take_that_is_too_slow_takes_nothing_from_the_next_owner
            r13_the_order_holds_when_two_come_at_once
            r15_a_process_that_died_is_in_nobodys_way
            r15_a_process_that_is_frozen_is_in_nobodys_way
            r15_a_transaction_that_was_cut_off_while_it_goes_back_is_not_used_again
            r18_settle_waits_for_a_commit_under_way
            r18_a_commit_that_was_cut_off_is_settled
            r19_a_call_can_be_made_again_wherever_it_was_cut_off
        }
    };
    ($database:path, without a network) => {
        $crate::conformance!($database, without a server);
        $crate::conformance! { $database:
            r6_tables_of_another_version_are_refused
            r6_nobody_changes_a_run_in_tables_of_another_version
            r6_a_program_that_misses_something_in_the_tables_says_so
            r6_more_than_a_program_knows_is_in_nobodys_way
            r6_twenty_processes_prepare_at_once
            r6_a_run_in_a_state_that_nobody_knows_is_left_alone
            r15_a_transaction_that_is_there_is_not_gone
            r20_a_transaction_that_the_user_ended_is_noticed
            r20_check_notices_a_transaction_that_the_user_ended
            r20_such_a_transaction_is_noticed_even_if_the_part_has_another_owner
            r20_such_a_transaction_does_not_go_back_to_a_savepoint
            r21_a_constraint_at_the_end_blames_the_data
            r21_an_error_that_was_swallowed_is_no_success
            r21_check_notices_that_the_part_has_another_owner
        }
    };
    ($database:path, without a server) => {
        $crate::conformance! { $database:
            r1_every_job_and_key_is_a_run_of_its_own
            r2_starts_at_the_same_time_make_one_run
            r2_a_completed_run_keeps_its_value
            r2_a_start_that_wants_to_be_alone_hears_who_is_in_its_way
            r2_a_start_that_wants_to_be_alone_does_not_wait_for_a_dead_one
            r2_one_of_many_that_want_to_be_alone_is_written_down
            r2_a_start_that_asks_again_after_its_lease_can_be_refused
            r3_the_parameters_are_those_of_the_first_start
            r4_a_run_is_completed_when_every_step_is_done
            r4_a_step_that_is_not_there_is_not_done
            r4_a_part_is_not_done_before_the_steps_inside_of_it
            r4_processes_can_complete_a_run_together
            r4_a_split_and_the_end_of_the_run_cannot_pass_each_other
            r4_a_step_that_has_failed_counts_as_done
            r4_nobody_works_inside_of_a_step_that_has_failed
            r4_a_step_that_is_done_does_not_fail_any_more
            r4_a_step_fails_or_is_done_but_not_both
            r4_a_step_that_nobody_needs_is_taken_out
            r4_a_step_is_taken_out_or_done_but_not_both
            r4_what_is_inside_of_a_step_fails_with_it_or_is_done_but_not_both
            r4_only_what_is_inside_of_a_step_ends_with_it
            r5_a_failed_or_stopped_run_is_carried_on
            r5_the_highest_round_counts
            r5_nobody_can_save_in_a_run_that_was_given_up
            r5_a_run_can_be_given_up_while_others_work_on_it
            r5_what_happens_to_a_run_is_nothing_to_another_one
            r5_what_does_not_fit_the_run_is_refused
            r6_a_note_with_something_new_in_it_is_left_alone
            r5_a_run_is_begun_anew_once
            r5_there_are_never_two_open_rounds
            r5_a_start_that_asks_again_works_in_the_next_round
            r7_only_a_step_with_one_part_has_a_result
            r7_every_name_is_a_step_of_its_own
            r8_unfinished_steps_come_in_the_order_they_were_begun
            r8_unfinished_steps_inside_of_a_part_are_found
            r8_a_step_is_begun_under_one_of_its_names
            r10_a_split_is_stored_as_it_was_given
            r10_the_first_split_wins
            r10_the_parts_are_there_after_a_split
            r10_a_step_without_parts_is_done
            r10_five_thousand_parts_are_split_at_once
            r10_a_run_that_has_ended_is_not_split
            r11_a_part_is_given_to_one_owner_only
            r11_a_part_is_free_when_its_lease_has_run_out
            r11_the_same_owner_number_gets_the_same_part
            r11_the_same_owner_number_gets_one_part_at_the_same_time
            r11_take_says_what_is_left
            r11_a_start_that_has_ended_gets_nothing
            r11_a_beat_renews_every_lease_for_its_own_time
            r11_a_beat_returns_the_owners_that_lost_their_part
            r11_a_part_that_was_given_back_is_free_at_once
            r11_a_frozen_owner_is_in_nobodys_way
            r11_only_the_owner_of_a_part_splits_a_step_inside_of_it
            r12_only_the_owner_saves
            r12_only_the_next_save_is_accepted
            r12_a_start_that_is_not_known_does_nothing
            r12_no_step_begins_if_one_before_it_got_lost
            r12_no_part_is_taken_if_a_step_before_it_got_lost
            r12_an_owner_keeps_its_part_if_a_step_before_it_got_lost
            r12_a_commit_after_the_part_was_given_back_is_seen_by_the_next_owner
            r13_parts_that_lost_fewer_owners_come_first
            r13_the_order_holds_among_many_parts
            r13_a_part_is_given_up_after_five_owners
            r13_only_owners_that_saved_nothing_are_counted
            r13_what_is_saved_inside_of_a_part_counts
            r13_whoever_looks_at_a_run_sees_when_it_was_unblocked
            r14_a_start_that_ended_has_no_parts
            r15_a_transaction_that_was_left_open_is_in_nobodys_way
            r16_rows_and_state_are_saved_together
            r16_every_field_of_a_save_comes_back
            r16_rejects_are_saved_with_their_chunk
            r18_settle_knows_the_owner
            r18_settle_takes_nothing_from_the_owner
            r19_a_call_can_be_made_twice
            r19_a_store_judges_no_errors_but_its_own
            r21_the_items_that_a_step_has_set_aside_are_counted
            r21_a_transaction_goes_back_to_its_savepoint
            r21_going_back_notices_that_the_part_has_another_owner
            r22_items_in_doubt_are_recorded_when_their_step_ends
            r34_a_file_that_was_begun_leaves_no_item_in_doubt
            r34_an_operator_sees_how_far_a_file_is
            r28_steps_that_are_not_there_are_unfinished
            r28_what_was_begun_inside_of_a_part_is_found
            r29_whether_a_step_is_done_is_told_without_taking_a_part
            r29_all_starts_at_work_are_asked_to_stop
            r29_a_wish_to_stop_is_about_one_round
            r30_what_an_operator_asks_for_is_followed
            r33_whoever_looks_at_a_run_sees_all_of_it
            r33_a_run_that_somebody_works_on_says_so
            r33_a_run_is_found_by_its_job_and_its_key
            r33_a_run_says_what_was_left_out_in_it
            r33_the_end_of_a_run_says_what_was_done_in_it
            r33_a_start_that_was_refused_is_no_work_on_a_run
            r33_the_database_says_what_time_it_is
            r37_a_run_whose_starts_came_to_nothing_is_given_up
            r40_an_operator_sees_every_run_as_it_is
            r40_an_operator_changes_what_the_commands_say
            r33_old_runs_are_deleted_and_forgotten
            r33_no_run_has_the_number_of_a_deleted_one
            r38_what_each_start_has_done_is_kept
            r38_only_a_start_that_is_at_work_is_written_about
        }
    };
    ($database:path: $($check:ident)*) => {
        $(
            #[test]
            fn $check() {
                $crate::conformance::run($database(), async |database| {
                    $crate::conformance::$check(database).await
                });
            }
        )*
    };
}

/// The address of a server, from a variable of the environment. Without it the tests are skipped.
pub fn server(variable: &str) -> Option<String> {
    static SAID: Once = Once::new();
    let address = std::env::var(variable).ok();
    if address.is_none() {
        // `eprintln!` is not shown for a test that passes.
        SAID.call_once(|| {
            let _ = writeln!(stderr(), "All of these are skipped: {variable} is not set");
        });
    }
    address
}

/// A name for a database that nobody else has, and no other process either that was started at the same moment.
pub fn new_name() -> String {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    let now = now.unwrap_or_default().as_micros();
    let process = std::process::id();
    format!("conformance_{now}_{process}_{}", i64::MAX - number())
}

/// How long one check may take. On a slow machine some of them need a minute.
const LIMIT: Duration = Duration::from_secs(100);

/// Runs a check, and removes the database after it, also if the check failed.
pub fn run<D: Database>(database: impl Future<Output = Option<D>>, check: impl AsyncFnOnce(&D)) {
    run_for(LIMIT, database, check);
}

/// The same for a check that lets time go by without waiting for it.
pub fn run_for<D: Database>(
    limit: Duration,
    database: impl Future<Output = Option<D>>,
    check: impl AsyncFnOnce(&D),
) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("no runtime");
    runtime.block_on(async {
        let Some(database) = database.await else {
            return;
        };
        let checked = AssertUnwindSafe(timeout(limit, check(&database))).catch_unwind();
        let checked = checked.await;
        database.remove().await;
        match checked {
            Ok(Ok(())) => {}
            Ok(Err(_)) => panic!("the check did not come to an end within {limit:?}"),
            Err(panic) => resume_unwind(panic),
        }
    });
}

// ---------------------------------------------------------------- what the checks are made of

/// The job of all runs in here, unless a check is about names.
const JOB: &str = "job";
/// A lease that does not run out during a check.
const LONG: Duration = Duration::from_secs(60);
/// A lease that is meant to run out.
const SHORT: Duration = Duration::from_millis(100);
/// A lease that is long enough to look at what happens before it runs out.
const LEASE: Duration = Duration::from_secs(1);

/// A number for a start or an owner that nobody else has, as large as those of the engine.
fn number() -> i64 {
    static NEXT: AtomicI64 = AtomicI64::new(i64::MAX);
    NEXT.fetch_sub(1, Relaxed)
}

/// Waits until the lease of an owner that is not heard of has run out.
async fn run_out(claim: &Claim) {
    sleep(claim.lease + Duration::from_millis(50)).await;
}

/// Makes a call again after a passing error, as the engine does (R19).
async fn insist<S: Store, T>(store: &S, call: impl AsyncFn() -> Result<T>) -> Result<T> {
    let since = Instant::now();
    let answer = async {
        loop {
            match call().await {
                Err(e)
                    if store.cause(&*e) == Some(Cause::Passing) && since.elapsed() < PATIENCE =>
                {
                    sleep(Duration::from_millis(5)).await;
                }
                answer => return answer,
            }
        }
    };
    let late = |_| Err(format!("no answer in {PATIENCE:?}").into());
    timeout(PATIENCE + LEASE, answer).await.unwrap_or_else(late)
}

/// How long the checks try again.
const PATIENCE: Duration = Duration::from_secs(10);

/// A new start of a run.
async fn open<S: Store>(store: &S, key: &str, params: &Value) -> Opened {
    let start = number();
    insist(store, || store.open(JOB, key, params, start, LONG, false))
        .await
        .expect("the run cannot be opened")
}

/// A start that works on a run, with the calls the engine makes.
struct Start<'a, D: Database> {
    db: &'a D,
    store: D::Store,
    key: String,
    /// The number of the start.
    id: i64,
    run: i64,
}

impl<'a, D: Database> Start<'a, D> {
    /// The run `key`, started by one more process.
    async fn new(db: &'a D, key: &str) -> Self {
        Self::by(db, db.process().await, key).await
    }

    async fn by(db: &'a D, store: D::Store, key: &str) -> Self {
        let id = number();
        let run = insist(&store, || {
            store.open(JOB, key, &Value::Null, id, LONG, false)
        });
        let run = run.await.expect("the run cannot be opened").run;
        let key = key.to_owned();
        Start {
            db,
            store,
            key,
            id,
            run,
        }
    }

    fn at(&self, step: &str) -> StepId {
        StepId {
            run: self.run,
            step: step.into(),
        }
    }

    /// Splits a step. The input of each part is its number.
    async fn split(&self, step: &str, parts: i32) -> StepId {
        let inputs: Vec<_> = (0..parts).map(Value::from).collect();
        self.split_into(step, &inputs).await
    }

    async fn split_into(&self, step: &str, inputs: &[Value]) -> StepId {
        let lost = self.split_with(step, inputs, None, &[]).await;
        assert_eq!(lost, [""; 0], "this start has seen no step");
        self.at(step)
    }

    /// Splits a step that is inside of the part `around`, or comes after those in `seen`.
    async fn split_with(
        &self,
        step: &str,
        inputs: &[Value],
        around: Option<&Claim>,
        seen: &[&str],
    ) -> Vec<String> {
        let (at, seen) = (self.at(step), texts(seen));
        insist(&self.store, || {
            self.store.split(&at, self.id, inputs, around, &seen, &[])
        })
        .await
        .expect("the step cannot be split")
    }

    async fn take(&self, at: &StepId, owner: i64, lease: Duration, except: &[i32]) -> Take {
        insist(&self.store, || {
            self.store.take(at, self.id, owner, lease, except, &[])
        })
        .await
        .expect("`take` failed")
    }

    /// What a new owner is told that has seen these steps done.
    async fn look_after(&self, at: &StepId, seen: &[&str]) -> Take {
        let (owner, seen) = (number(), texts(seen));
        insist(&self.store, || {
            self.store.take(at, self.id, owner, LONG, &[], &seen)
        })
        .await
        .expect("`take` failed")
    }

    /// What a new owner is told.
    async fn look(&self, at: &StepId) -> Take {
        self.take(at, number(), LONG, &[]).await
    }

    /// The same once nobody has anything left to do with the step before that.
    async fn settled(&self, at: &StepId) -> Take {
        let settled = async {
            loop {
                match self.look(at).await {
                    Take::Wait => sleep(SHORT / 20).await,
                    take => return take,
                }
            }
        };
        let settled = timeout(PATIENCE, settled).await;
        settled.expect("somebody has the step for ever")
    }

    /// Takes a part that has to be there, as a new owner.
    async fn own(&self, at: &StepId, lease: Duration) -> Claim {
        match self.take(at, number(), lease, &[]).await {
            Take::Part(claim) => claim,
            other => panic!("there has to be a free part, but `take` says {other:?}"),
        }
    }

    /// A part of a new step that has only this one.
    async fn own_step(&self, step: &str, lease: Duration) -> Claim {
        let at = self.split(step, 1).await;
        self.own(&at, lease).await
    }

    /// The part as it is stored, for the owner that has it.
    async fn reread(&self, claim: &Claim) -> Claim {
        match self.take(&claim.at, claim.owner, LONG, &[]).await {
            Take::Part(claim) => claim,
            other => panic!("the owner has a part, but `take` says {other:?}"),
        }
    }

    /// A transaction with a row in it.
    async fn begin(&self, claim: &Claim, row: i64) -> Result<Tx<D>> {
        let mut tx = self.store.begin(claim).await?;
        self.db.put(&mut tx, row).await?;
        Ok(tx)
    }

    /// One try to save, together with a row.
    async fn try_save(&self, claim: &Claim, row: i64, save: &Save) -> Result<(), CommitError> {
        match self.begin(claim, row).await {
            Ok(tx) => self.store.commit(tx, claim, save).await,
            // A store may say here already that the part has another owner.
            Err(e) if is(&e, ErrorKind::Lost) => Err(CommitError::NotOwner),
            Err(e) => Err(CommitError::Refused(e)),
        }
    }

    fn is_passing(&self, answer: &Result<(), CommitError>) -> bool {
        matches!(answer, Err(CommitError::Refused(e)) if self.store.cause(&**e) == Some(Cause::Passing))
    }

    /// The answer to a save, together with a row, that is not only passing.
    async fn insist_to_save(
        &self,
        claim: &Claim,
        row: i64,
        save: &Save,
    ) -> Result<(), CommitError> {
        loop {
            let answer = self.try_save(claim, row, save).await;
            if !self.is_passing(&answer) {
                return answer;
            }
        }
    }

    /// Saves for an owner that may, together with a row.
    async fn save(&self, claim: &mut Claim, row: i64, save: Save) {
        let save = Save {
            seq: claim.seq + 1,
            ..save
        };
        let answer = self.insist_to_save(claim, row, &save).await;
        answer.expect("the owner cannot save");
        claim.seq += 1;
        claim.saves += 1;
    }

    /// Makes sure that this owner cannot save. The first answer can be that two transactions met.
    /// The next try has to tell why.
    async fn assert_lost(&self, tx: Tx<D>, claim: &Claim, row: i64, save: &Save, who: &str) {
        let mut answer = self.store.commit(tx, claim, save).await;
        if self.is_passing(&answer) {
            answer = self.try_save(claim, row, save).await;
        }
        assert!(
            matches!(answer, Err(CommitError::NotOwner)),
            "{who} must not save, but the answer is {answer:?}"
        );
    }

    async fn finish(&self, ending: &Ending) -> Vec<String> {
        self.finish_after(&[], ending)
            .await
            .expect("the end of the start cannot be noted")
    }

    /// Ends the start after the program has come to these steps.
    async fn finish_after(&self, begun: &[&str], ending: &Ending) -> Result<Vec<String>> {
        Ok(undone(self.end(begun, ending).await?))
    }

    /// The same with all that the store says about it.
    async fn end(&self, begun: &[&str], ending: &Ending) -> Result<Finished> {
        let begun = texts(begun);
        let end = || self.store.finish(self.run, self.id, ending, &begun);
        insist(&self.store, end).await
    }

    async fn unfinished(&self, within: &str) -> Vec<Unfinished> {
        self.unfinished_of(within, &[]).await
    }

    /// The same if the program has come to these steps.
    async fn unfinished_of(&self, within: &str, begun: &[String]) -> Vec<Unfinished> {
        let unfinished = || self.store.unfinished(self.run, within, begun);
        let unfinished = insist(&self.store, unfinished).await;
        unfinished.expect("`unfinished` failed")
    }

    async fn begun(&self, within: &str) -> BTreeSet<String> {
        insist(&self.store, || self.store.begun(self.run, within))
            .await
            .expect("`begun` failed")
            .into_iter()
            .collect()
    }

    async fn beat(&self, owners: &[(i64, Duration)]) -> BTreeSet<i64> {
        self.beat_for(LONG, owners).await.lost.into_iter().collect()
    }

    /// The same if the start has a lease of its own.
    async fn beat_for(&self, lease: Duration, owners: &[(i64, Duration)]) -> Beat {
        let beat = insist(&self.store, || self.store.beat(self.id, lease, owners)).await;
        beat.expect("`beat` failed")
    }

    /// Writes down what the start has done for its steps.
    async fn note(&self, work: &[Work]) {
        let noted = insist(&self.store, || self.store.note(self.run, self.id, work)).await;
        noted.expect("`note` failed");
    }

    /// Ends a step because the job goes on without it.
    async fn fail(&self, at: &StepId, failure: &str) {
        self.fail_formerly(at, failure, &[]).await;
    }

    /// The same for one that has these names in older versions of the program.
    async fn fail_formerly(&self, at: &StepId, failure: &str, formerly: &[String]) {
        let failed = insist(&self.store, || {
            self.store.fail(at, self.id, failure, formerly)
        });
        failed.await.expect("the step cannot be ended");
    }

    async fn step_done(&self, at: &StepId) -> Option<Done> {
        let done = insist(&self.store, || self.store.done(at)).await;
        done.expect("`done` failed")
    }

    async fn release(&self, claim: &Claim) {
        insist(&self.store, || self.store.release(claim.owner))
            .await
            .expect("the part cannot be given back");
    }

    async fn settle(&self, claim: &Claim, seq: i64) -> Settled {
        insist(&self.store, || self.store.settle(claim, seq))
            .await
            .expect("`settle` failed")
    }
}

/// The names of the steps that are not done, if this is why a start has not ended.
pub fn undone(finished: Finished) -> Vec<String> {
    match finished {
        Finished::Undone(steps) => steps,
        Finished::Ended | Finished::Completed(_) => vec![],
    }
}

fn texts(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| (*name).to_owned()).collect()
}

fn is(error: &BoxError, kind: ErrorKind) -> bool {
    error
        .downcast_ref::<Error>()
        .is_some_and(|own| own.kind() == kind)
}

/// The first save of a part, which also ends it.
fn done() -> Save {
    Save {
        seq: 1,
        done: true,
        ..Save::default()
    }
}

/// The first save of a part that goes on.
fn chunk() -> Save {
    Save {
        seq: 1,
        ..Save::default()
    }
}

fn counts(read: u64, written: u64, rejected: u64, in_doubt: u64) -> Counts {
    let mut counts = Counts::default();
    (counts.read, counts.written) = (read, written);
    (counts.rejected, counts.in_doubt) = (rejected, in_doubt);
    counts
}

/// Everything that is easily lost on the way into a database and back.
fn nasty() -> Value {
    let deep = (0..100).fold(json!("the bottom"), |inside, i| match i % 2 {
        0 => json!([inside]),
        _ => json!({ "in": inside }),
    });
    json!({
        "floats": [
            0.1, -0.0, 1.0, 1e300, 5e-324, f64::MAX, 0.30000000000000004, 123456789.12345679,
            14432721.714285715, 102674031.85714285,
        ],
        "integers": [u64::MAX, i64::MIN, 9_007_199_254_740_993_u64, 0],
        "texts": ["", "\"quotes\" 'and' \\", "\u{0}\u{1}\r\n\t\u{7f}\u{2028}", "\u{e9}\u{d55c}\u{1f980}", "$set %s _"],
        "$set": { "a.b": null, "": [], "\u{0}": {} },
        "deep": deep,
    })
}

/// Compares the text as well, because -0.0 is equal to 0.0.
fn assert_same(found: &Value, sent: &Value, what: &str) {
    assert_eq!(found, sent, "{what} did not come back as it was stored");
    assert_eq!(
        found["floats"].to_string(),
        sent["floats"].to_string(),
        "{what} did not come back as it was stored"
    );
}

// ---------------------------------------------------------------- runs

/// A start that wants to be alone, and what is in its way.
async fn open_alone<S: Store>(store: &S, key: &str, start: i64, lease: Duration) -> Option<Other> {
    let opened = insist(store, || {
        store.open(JOB, key, &Value::Null, start, lease, true)
    })
    .await;
    opened.expect("the run cannot be opened").other
}

/// The number of starts that are written down.
async fn starts<D: Database>(db: &D) -> usize {
    db.table("start").await.len()
}

/// Such a start is told how the other one is called and when it was heard of, as often as it asks. It is written down once the
/// other one has ended. One that does not want to be alone can join it.
pub async fn r2_a_start_that_wants_to_be_alone_hears_who_is_in_its_way<D: Database>(db: &D) {
    let store = db.process().await;
    let first = Start::new(db, "key").await;
    let me = number();
    let other = open_alone(&store, "key", me, LONG)
        .await
        .expect("there is another one");
    assert!(!other.host.is_empty(), "nobody knows which one it is");
    let left = LONG - Duration::from_secs(20)..=LONG;
    assert!(
        left.contains(&other.left),
        "it is alive for {:?}",
        other.left
    );
    let again = open_alone(&store, "key", me, LONG)
        .await
        .expect("it is still there");
    assert_eq!(again.heard, other.heard, "nobody has heard of it since");
    assert_eq!(
        starts(db).await,
        1,
        "a start was written down that is refused"
    );

    sleep(Duration::from_millis(20)).await;
    first.beat(&[]).await;
    let again = open_alone(&store, "key", me, LONG)
        .await
        .expect("it is still there");
    assert!(
        again.heard > other.heard,
        "it was heard of, and nobody notices"
    );

    // Of two others it is the one that was heard of last.
    sleep(Duration::from_millis(20)).await;
    let second = Start::new(db, "key").await;
    let again = open_alone(&store, "key", me, LONG)
        .await
        .expect("both are there");
    assert!(again.heard > other.heard);
    second.finish(&Ending::Stopped(None)).await;
    let left = open_alone(&store, "key", me, LONG)
        .await
        .expect("one is still there");
    assert!(left.heard < again.heard, "it is not the one that has ended");

    first.finish(&Ending::Failed("broken".into())).await;
    assert_eq!(open_alone(&store, "key", me, LONG).await, None);
    assert_eq!(
        open_alone(&store, "key", me, LONG).await,
        None,
        "it is not in its own way"
    );
    assert_eq!(starts(db).await, 3);
    Start::new(db, "key").await;
    assert_eq!(starts(db).await, 4, "others can join it");
    // Another run has nothing to do with it.
    assert_eq!(open_alone(&store, "other", number(), LONG).await, None);
}

/// A start counts as alive for one lease of its own after it was heard of last, and so does one that wanted to be alone.
pub async fn r2_a_start_that_wants_to_be_alone_does_not_wait_for_a_dead_one<D: Database>(db: &D) {
    let store = db.process().await;
    let dead = number();
    assert_eq!(open_alone(&store, "key", dead, SHORT).await, None);
    let other = open_alone(&store, "key", number(), LONG).await;
    let left = other.map_or(Duration::ZERO, |other| other.left);
    assert!(
        left <= SHORT,
        "it is alive for {left:?}, and not for its lease"
    );
    sleep(SHORT + Duration::from_millis(50)).await;
    let me = number();
    assert_eq!(open_alone(&store, "key", me, LONG).await, None);
    // One heartbeat, and then nothing.
    let me = Start {
        db,
        store: store.clone(),
        key: "key".into(),
        id: me,
        run: 0,
    };
    me.beat_for(SHORT, &[]).await;
    sleep(SHORT + Duration::from_millis(50)).await;
    assert_eq!(open_alone(&store, "key", number(), LONG).await, None);
}

/// Many of them at the same moment, for a run that is there or not.
pub async fn r2_one_of_many_that_want_to_be_alone_is_written_down<D: Database>(db: &D) {
    let stores = [db.process().await, db.process().await];
    for key in 0..20 {
        let key = key.to_string();
        if key.len() == 1 {
            Start::new(db, &key)
                .await
                .finish(&Ending::Stopped(None))
                .await;
        }
        let all = (0..5).map(|i| open_alone(&stores[i % 2], &key, number(), LONG));
        let all = join_all(all).await;
        let alone = all.iter().filter(|other| other.is_none()).count();
        assert_eq!(alone, 1, "{alone} starts are alone in the run {key}");
    }
}

/// The answer to the first call was lost, and the start only asks again after the end of its lease. Another one can be at work by then,
/// and is in its way as in that of any other. Once nobody is any more, it counts as alive again.
pub async fn r2_a_start_that_asks_again_after_its_lease_can_be_refused<D: Database>(db: &D) {
    let store = db.process().await;
    // Others can have begun without that wish.
    let first = number();
    assert_eq!(open_alone(&store, "another key", first, SHORT).await, None);
    sleep(SHORT + Duration::from_millis(50)).await;
    open(&store, "another key", &Value::Null).await;
    let other = open_alone(&store, "another key", first, SHORT).await;
    assert!(other.is_some(), "it is not alone in the run any more");

    let (first, second) = (number(), number());
    assert_eq!(open_alone(&store, "key", first, SHORT).await, None);
    sleep(SHORT + Duration::from_millis(50)).await;
    assert_eq!(open_alone(&store, "key", second, LONG).await, None);
    let other = open_alone(&store, "key", first, SHORT).await;
    assert!(other.is_some(), "both are at work in the same run");
    let run = open(&store, "key", &Value::Null).await.run;
    let ended = async |start| {
        let ending = Ending::Stopped(None);
        insist(&store, || store.finish(run, start, &ending, &[])).await
    };
    ended(second).await.expect("the start is known");
    // Also the one that has only looked for the number of the run.
    let rows = db.table("start").await;
    for row in rows.iter().filter(|row| row["ending"].is_null()) {
        let start = row["start"].as_i64().expect("it is a number");
        if start != first {
            ended(start).await.expect("the start is known");
        }
    }
    assert_eq!(open_alone(&store, "key", first, LONG).await, None);
    let other = open_alone(&store, "key", number(), LONG).await;
    assert!(other.is_some(), "it does not count as alive again");
}

/// One that wants to be alone stands still at one request after another, for longer than its lease, and another one with the same
/// wish begins meanwhile. It asks for the first time, or once more because its answer was lost.
pub async fn r2_two_that_want_to_be_alone_never_both_work<D: Remote>(db: &D) {
    let near = db.process().await;
    let both = [false, true].map(async |asks_again| {
        let stands_still = async |after: usize| {
            let when = format!("asks again: {asks_again}, stands still at request {after}");
            let (far, line) = db.remote().await;
            let late = number();
            if asks_again {
                assert_eq!(open_alone(&far, &when, late, SHORT).await, None);
                sleep(SHORT + Duration::from_millis(50)).await;
            }
            line.end_after(after, End::Frozen);
            let mut asks = std::pin::pin!(open_alone(&far, &when, late, SHORT));
            tokio::select! {
                _ = &mut asks => return false,
                () = line.frozen() => {}
            }
            sleep(SHORT + Duration::from_millis(50)).await;
            let other = open_alone(&near, &when, number(), LONG).await;
            assert_eq!(other, None, "{when}: its lease is over");
            line.thaw();
            assert!(asks.await.is_some(), "{when}: both of them work");
            true
        };
        for first in (0..).step_by(4) {
            let some = (first..first + 4).map(stands_still);
            if join_all(some).await.contains(&false) {
                break;
            }
        }
    });
    join_all(both).await;
}

/// Names that a database could take for the same one, or for something else.
const ALIKE: [&str; 18] = [
    "a",
    "A",
    "a ",
    "a%",
    "a_",
    "a'",
    "a\"",
    "a\\",
    "$a",
    "a.b",
    "a/b",
    "\u{e9}",
    "e\u{301}",
    "\u{ff41}",
    "ss",
    "\u{df}",
    "\u{d55c}",
    "\u{1f980}",
];

/// Two runs are the same if job and key are the same, letter for letter.
pub async fn r1_every_job_and_key_is_a_run_of_its_own<D: Database>(db: &D) {
    let store = db.process().await;
    let long = "k".repeat(200);
    let names: Vec<_> = ALIKE.into_iter().chain([&*long]).collect();
    let pairs: BTreeSet<_> = names.iter().flat_map(|n| [(*n, "a"), ("a", *n)]).collect();
    let runs = async || {
        let runs = pairs.iter().map(async |(job, key)| {
            let start = number();
            let opened = insist(&store, || {
                store.open(job, key, &Value::Null, start, LONG, false)
            });
            opened.await.expect("the run cannot be opened").run
        });
        join_all(runs).await
    };
    let first = runs().await;
    let different: BTreeSet<_> = first.iter().collect();
    assert_eq!(
        different.len(),
        pairs.len(),
        "runs with different names got the same number"
    );
    assert_eq!(first, runs().await, "a run was not found again by its name");
}

/// Processes that start at the same time work on one run, with the parameters of one of them.
pub async fn r2_starts_at_the_same_time_make_one_run<D: Database>(db: &D) {
    let stores = [db.process().await, db.process().await];
    for (key, starts) in (0..40).map(|key| (key.to_string(), if key == 0 { 16 } else { 3 })) {
        let params: Vec<_> = (0..starts).map(Value::from).collect();
        let opened = params.iter().enumerate();
        let opened = opened.map(|(i, params)| open(&stores[i % 2], &key, params));
        let opened = join_all(opened).await;
        for other in &opened {
            assert_eq!(
                other, &opened[0],
                "starts at the same time found different runs"
            );
        }
        assert_eq!(opened[0].state, RunState::Open);
        let given = params.contains(&opened[0].params);
        assert!(given, "nobody gave the parameters {}", opened[0].params);
    }
}

/// A completed run returns the value of the first process that completed it.
pub async fn r2_a_completed_run_keeps_its_value<D: Database>(db: &D) {
    let store = db.process().await;
    let first = open(&store, "key", &json!("first")).await;
    let (one, two) = (Start::new(db, "key").await, Start::new(db, "key").await);
    let late = json!("of a process that came to its end later");
    for (start, value) in [(one, nasty()), (two, late)] {
        assert_eq!(
            start.finish(&Ending::Completed(value)).await,
            [""; 0],
            "a run without steps has nothing left to do"
        );
    }
    let found = open(&store, "key", &json!("later")).await;
    assert_eq!(found.run, first.run, "a completed run was begun anew");
    assert_eq!(
        found.params,
        json!("first"),
        "a completed run has to keep its parameters"
    );
    let RunState::Completed(value) = found.state else {
        panic!("a completed run was found as {:?}", found.state);
    };
    assert_same(&value, &nasty(), "the value of the run");
}

/// Parameters come back exactly, whatever later starts say.
pub async fn r3_the_parameters_are_those_of_the_first_start<D: Database>(db: &D) {
    let store = db.process().await;
    let first = open(&store, "key", &nasty()).await;
    assert_same(&first.params, &nasty(), "the parameters");
    let later = open(&db.process().await, "key", &json!("other")).await;
    assert_eq!(
        later, first,
        "a later start has to see the first parameters"
    );
    let found = open(&store, "order", &json!({ "b": 1, "a": 2 })).await;
    assert_eq!(
        found.params,
        json!({ "a": 2, "b": 1 }),
        "the order of the names must not matter"
    );
}

/// The highest round of a run counts, with the parameters of the first start after `again`.
pub async fn r5_the_highest_round_counts<D: Database>(db: &D) {
    let store = db.process().await;
    let mut runs = BTreeSet::new();
    for round in 0..4 {
        let (one, two) = (json!([round, 1]), json!([round, 2]));
        let (one, two) = join(open(&store, "key", &one), open(&store, "key", &two)).await;
        assert_eq!(one, two, "both starts have to see the same round");
        assert_eq!(one.state, RunState::Open, "`again` has to open the run");
        assert_eq!(
            one.params[0], round,
            "a new round has to take the parameters of its first start"
        );
        assert!(
            runs.insert(one.run),
            "a new round has to be a run of its own"
        );
        let ended = if round % 2 == 0 {
            let start = Start::by(db, store.clone(), "key").await;
            let left = start.finish(&Ending::Completed(json!(round))).await;
            assert!(left.is_empty(), "the new round has steps of the old one");
            RunState::Completed(json!(round))
        } else {
            let abandoned = store.abandon(JOB, "key").await;
            abandoned.expect("an open run cannot be given up");
            RunState::Abandoned
        };
        let found = open(&store, "key", &Value::Null).await;
        assert_eq!((found.run, found.state), (one.run, ended));
        let again = store.again(JOB, "key").await;
        again.expect("a run that has ended cannot be begun anew");
    }
}

/// A start that meets `again` works on the old round, or on the new one with the parameters that
/// every other start sees.
pub async fn r5_a_start_can_meet_the_beginning_of_a_round<D: Remote>(db: &D) {
    let near = db.process().await;
    let rounds = (0..16).map(async |round| {
        let old = Start::by(db, near.clone(), &round.to_string()).await;
        old.finish(&Ending::Completed(json!("old"))).await;
        let (far, line) = db.remote().await;
        // Connects before the line gets slow.
        open(&far, &old.key, &Value::Null).await;
        sleep(SHORT).await;
        line.delay(Duration::from_millis(10));
        let begin = async {
            sleep(Duration::from_millis(5 * round)).await;
            let again = near.again(JOB, &old.key).await;
            again.expect("the run cannot be begun anew");
            // Long enough for a request of the other one to come in between.
            sleep(Duration::from_millis(15)).await;
            open(&near, &old.key, &json!("near")).await
        };
        let (start, params) = (number(), json!("far"));
        let (found, new) = join(far.open(JOB, &old.key, &params, start, LONG, false), begin).await;
        let is_old = |found: &Opened| {
            found.run == old.run && found.state == RunState::Completed(json!("old"))
        };
        let fits = match &found {
            Ok(found) => is_old(found) || *found == new,
            Err(_) => false,
        };
        let later = open(&near, &old.key, &Value::Null).await;
        (!fits || later != new).then(|| format!("{found:?}, {new:?}, and later {later:?}"))
    });
    let wrong: Vec<_> = join_all(rounds).await.into_iter().flatten().collect();
    assert!(
        wrong.is_empty(),
        "in {} of 16 runs two starts found neither the old round nor the same new one: {}",
        wrong.len(),
        wrong[0]
    );
}

/// Only an open run can be given up, only one that has ended begun anew, and none that is not
/// there.
pub async fn r5_what_does_not_fit_the_run_is_refused<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let store = &start.store;
    let again = store.again(JOB, "key").await;
    let again = again.expect_err("an open run was begun anew").to_string();
    // Whoever has made the call twice must not take it for something to repair.
    assert!(again.contains("is open"), "{again}");
    assert_eq!(open(store, "key", &Value::Null).await.run, start.run);

    start.finish(&Ending::Completed(json!(1))).await;
    let abandoned = store.abandon(JOB, "key").await;
    assert!(abandoned.is_err(), "a completed run was given up");
    let found = open(store, "key", &Value::Null).await;
    assert_eq!(found.state, RunState::Completed(json!(1)));

    for (what, answer) in [
        ("given up", store.abandon(JOB, "none").await),
        ("begun anew", store.again(JOB, "none").await),
        ("unblocked", store.unblock(JOB, "none").await),
    ] {
        assert!(answer.is_err(), "a run that is not there was {what}");
    }
}

/// A run that failed or was stopped is open, and its parts are where they were. The same after a start that was refused, and if one says
/// that it has found the run completed, because a failover can have opened it again since then.
pub async fn r5_a_failed_or_stopped_run_is_carried_on<D: Database>(db: &D) {
    let failure = "$set: \"it\" 'failed' \u{d55c}";
    let endings = [
        (Ending::Stopped(None), "stopped", Value::Null),
        (
            Ending::Stopped(Some(failure.into())),
            "stopped",
            json!(failure),
        ),
        (Ending::Failed(failure.into()), "failed", json!(failure)),
        (Ending::Refused(failure.into()), "refused", json!(failure)),
        (Ending::AlreadyCompleted, "completed", Value::Null),
    ];
    let first = Start::new(db, "key").await;
    let mut claim = first.own_step("step", LONG).await;
    first.save(&mut claim, 1, chunk()).await;
    first.release(&claim).await;
    for (ending, name, failure) in endings {
        let start = Start::new(db, "key").await;
        assert_eq!(start.run, first.run, "the run was begun anew");
        let claim = start.own(&claim.at, LONG).await;
        assert_eq!(claim.seq, 1, "what was saved before is gone");
        start.release(&claim).await;
        for _ in 0..2 {
            assert_eq!(start.finish(&ending).await, [""; 0], "{name}");
        }
        let starts = db.table("start").await;
        let noted = starts.iter().find(|row| row["start"] == start.id);
        let noted = noted.expect("the start is not in the list of starts");
        assert_eq!(
            (&noted["ending"], &noted["failure"]),
            (&json!(name), &failure)
        );
    }
    let found = open(&first.store, "key", &Value::Null).await;
    assert_eq!(found.state, RunState::Open);
}

/// Tables that are missing, older or newer are refused, and left as they are.
pub async fn r6_tables_of_another_version_are_refused<D: Database>(db: &D) {
    let store = db.process().await;
    for version in [Some(0), Some(999), None] {
        db.set_version(version).await;
        for _ in 0..2 {
            let opened = store
                .open(JOB, "key", &Value::Null, number(), LONG, false)
                .await;
            let error = opened.expect_err("a start has to refuse tables it does not know");
            assert!(
                is(&error, ErrorKind::Tables),
                "tables of version {version:?} have to give an error of the kind `Tables`, not {error:?}"
            );
        }
    }
}

/// What the calls of an operator say about tables that they refuse. Those that do not are in the list.
async fn not_refused<S: Store>(store: &S, run: i64) -> Vec<String> {
    let refused = |what: &str, answer: Option<Error>| match answer {
        Some(error) if error.kind() == ErrorKind::Tables => None,
        Some(error) => Some(format!("{what}: {error}")),
        None => Some(format!("{what} does its work")),
    };
    let answers = [
        refused("runs", store.runs(&RunQuery::new()).await.err()),
        refused("find", store.find(JOB, "key").await.err()),
        refused("starts", store.starts(run, 10).await.err()),
        refused("steps", store.steps(run).await.err()),
        refused("rejects", store.rejects(run, 0, 10).await.err()),
        refused("stop", store.stop(JOB, "key").await.err()),
        refused("drop_step", store.drop_step(JOB, "key", "step").await.err()),
        refused("abandon", store.abandon(JOB, "key").await.err()),
        refused("again", store.again(JOB, "key").await.err()),
        refused("unblock", store.unblock(JOB, "key").await.err()),
        refused("delete", store.delete(Duration::ZERO).await.err()),
    ];
    answers.into_iter().flatten().collect()
}

/// An operator with a program that is too old for the tables changes nothing in them, and is told so.
pub async fn r6_nobody_changes_a_run_in_tables_of_another_version<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    start.split("step", 1).await;
    start.finish(&Ending::Stopped(None)).await;
    db.set_version(Some(3)).await;
    // A program that begins after that.
    let store = db.process().await;
    assert_none(not_refused(&store, start.run).await);
}

/// The tables are those of 0.1.0. A program that needs more does nothing in them, but says what to call, also to an operator. Once
/// somebody has called it, the same program goes on, and `prepare` can be called again.
pub async fn r6_a_program_that_misses_something_in_the_tables_says_so<D: Database>(db: &D) {
    db.make_older().await;
    let (store, other) = (db.process().await, db.process().await);
    for _ in 0..2 {
        let opened = store
            .open(JOB, "key", &Value::Null, number(), LONG, false)
            .await;
        let error = opened.expect_err("something is missing");
        assert!(is(&error, ErrorKind::Tables), "{error:?}");
        assert!(error.to_string().contains("prepare"), "{error}");
        assert_none(not_refused(&store, 1).await);
    }
    for _ in 0..2 {
        let prepared = other.prepare().await;
        prepared.expect("it adds what is missing");
    }
    let start = Start::by(db, store, "key").await;
    let mut claim = start.own_step("step", LONG).await;
    start.save(&mut claim, 1, done()).await;
    start.finish(&Ending::Completed(Value::Null)).await;
    let found = start.store.find(JOB, "key").await;
    assert!(found.expect("nothing is missing").is_some());
}

/// A newer program has added something, and its number is another one. Who does not know it goes on, and leaves it as it is.
pub async fn r6_more_than_a_program_knows_is_in_nobodys_way<D: Database>(db: &D) {
    let before = Start::new(db, "key").await;
    db.set_additions(99).await;
    let store = db.process().await;
    for _ in 0..2 {
        let prepared = store.prepare().await;
        prepared.expect("nothing is missing");
    }
    let version = db.table("version").await;
    assert_eq!(version.len(), 1, "{version:?}");
    assert_eq!(version[0]["additions"], 99, "the number is another one now");
    let start = Start::by(db, store, "key").await;
    assert_eq!(start.run, before.run);
    let mut claim = start.own_step("step", LONG).await;
    start.save(&mut claim, 1, done()).await;
    start.finish(&Ending::Completed(Value::Null)).await;
    for store in [&start.store, &before.store] {
        let found = store.find(JOB, "key").await;
        assert!(found.expect("nothing is missing").is_some());
    }
}

/// Every process calls it before its first start, and many begin at the same moment, in an empty database and in one with the tables of
/// 0.1.0.
pub async fn r6_twenty_processes_prepare_at_once<D: Database>(db: &D) {
    for is_empty in [true, false] {
        db.make_older().await;
        if is_empty {
            db.set_version(None).await;
        }
        let begins = (0..20).map(async |process: i32| {
            let store = db.process().await;
            let prepared = store.prepare().await;
            prepared.map_err(|e| format!("empty: {is_empty}, process {process}: {e:?}"))?;
            let start = Start::by(db, store, "key").await;
            start.finish(&Ending::Stopped(None)).await;
            Ok(())
        });
        let wrong = join_all(begins).await.into_iter();
        assert_none(wrong.filter_map(Result::<(), String>::err).collect());
        assert_eq!(db.table("version").await.len(), 1);
        assert_eq!(starts(db).await, 20);
    }
}

/// A newer version can have states that this one does not know, and nobody can tell what it may do with such a run. It is shown as it is.
pub async fn r6_a_run_in_a_state_that_nobody_knows_is_left_alone<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let mut claim = start.own_step("step", LONG).await;
    start.save(&mut claim, 1, done()).await;
    db.set_state(start.run, "paused").await;
    let before = db.table("run").await;
    let store = &start.store;
    let opened = store
        .open(JOB, "key", &Value::Null, number(), LONG, false)
        .await;
    let ended = start
        .finish_after(&[], &Ending::Completed(Value::Null))
        .await;
    let refused = |what: &str, answer: Option<BoxError>| match answer {
        Some(error) if is(&error, ErrorKind::Tables) && error.to_string().contains("`paused`") => {
            None
        }
        answer => Some(format!("{what}: {answer:?}")),
    };
    let of = |answer: Result<(), Error>| answer.err().map(Into::into);
    let answers = [
        refused("open", opened.err()),
        refused("finish", ended.err()),
        refused("stop", of(store.stop(JOB, "key").await.map(drop))),
        refused("drop_step", of(store.drop_step(JOB, "key", "step").await)),
        refused("abandon", of(store.abandon(JOB, "key").await)),
        refused("again", of(store.again(JOB, "key").await)),
        refused("unblock", of(store.unblock(JOB, "key").await)),
    ];
    assert_none(answers.into_iter().flatten().collect());
    assert_eq!(db.table("run").await, before, "something has changed");
    let found = store.find(JOB, "key").await.expect("anybody can look");
    assert_eq!(found.expect("it is there").state, "paused");
    start.finish(&Ending::Stopped(None)).await;
}

/// A newer version can note more about the items on their way out. Whoever ends the step without them would have to know what became of
/// them. So nobody does it who does not know it, and the part stays as it is.
pub async fn r6_a_note_with_something_new_in_it_is_left_alone<D: Database>(db: &D) {
    for way in Without::ALL {
        let start = Start::new(db, way.reason()).await;
        let files = start.split("files", 2).await;
        let inside = "files[0] > send";
        let mut part = start.own(&files, LONG).await;
        start.save(&mut part, number(), chunk()).await;
        start
            .split_with(inside, &[Value::Null], Some(&part), &[])
            .await;
        let mut inner = start.own(&start.at(inside), LONG).await;
        let note = Some(json!({ "maybe": [1], "later": [2] }));
        let sends = Save {
            sending: note.clone(),
            ..chunk()
        };
        start.save(&mut inner, number(), sends).await;
        for claim in [&part, &inner] {
            start.release(claim).await;
        }
        for _ in 0..2 {
            let ended = insist(&start.store, || way.end(&start)).await;
            let error = ended.expect_err("nobody knows what this means");
            assert!(is(&error, ErrorKind::Tables), "{way:?}: {error:?}");
            assert!(error.to_string().contains("`later`"), "{error}");
        }
        assert_eq!(rejects_of(&start).await, [], "{way:?}");
        assert_eq!(start.step_done(&files).await, None, "{way:?}");
        // Whoever knows it goes on there.
        let again = start.own(&start.at(inside), LONG).await;
        assert_eq!((again.seq, again.sending), (1, note), "{way:?}");
        let Take::Part(other) = start.take(&files, number(), LONG, &[0]).await else {
            panic!("{way:?}: the other part is free");
        };
        assert_eq!(other.part, 1);
    }
}

// ---------------------------------------------------------------- the end of a run

/// A run is completed only if every part of every step is done. Else nothing changes.
pub async fn r4_a_run_is_completed_when_every_step_is_done<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let completed = Ending::Completed(json!("all done"));
    let half = start.split("half", 2).await;
    let whole = start.split("not begun", 1).await;
    start.split("no parts", 0).await;
    let mut first = start.own(&half, LONG).await;
    start.save(&mut first, 1, done()).await;

    let left = |names: Vec<String>| names.into_iter().collect::<BTreeSet<_>>();
    let undone = left(vec!["half".into(), "not begun".into()]);
    for _ in 0..2 {
        assert_eq!(
            left(start.finish(&completed).await),
            undone,
            "`finish` has to name the steps that are not done"
        );
        let found = open(&start.store, "key", &Value::Null).await;
        assert_eq!(found.state, RunState::Open, "a run with undone steps ended");
    }
    for (row, at) in [(2, &half), (3, &whole)] {
        let mut claim = start.own(at, LONG).await;
        start.save(&mut claim, row, done()).await;
    }
    for _ in 0..2 {
        assert_eq!(start.finish(&completed).await, [""; 0]);
    }
    let found = open(&start.store, "key", &Value::Null).await;
    assert_eq!(found.state, RunState::Completed(json!("all done")));
}

/// A step that the program has come to and that is not there is not done. It failed before it was
/// split, or the database has lost it.
pub async fn r4_a_step_that_is_not_there_is_not_done<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let mut claim = start.own_step("there", LONG).await;
    start.save(&mut claim, 1, done()).await;
    let begun = ["gone", "there"];
    let completed = Ending::Completed(json!("all done"));
    for _ in 0..2 {
        let left = start.finish_after(&begun, &completed).await;
        assert_eq!(left.expect("no answer"), ["gone"]);
        let found = open(&start.store, "key", &Value::Null).await;
        assert_eq!(found.state, RunState::Open, "a run without a step ended");
    }
    let left = start.finish_after(&begun, &Ending::Stopped(None)).await;
    let message = "a start can end before its steps are done";
    assert_eq!(left.expect("no answer"), [""; 0], "{message}");
}

/// A part is not done before the steps inside of it. Until then nothing of its last chunk is
/// saved.
pub async fn r4_a_part_is_not_done_before_the_steps_inside_of_it<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let at = start.split("files", 12).await;
    let mut claim = start.own(&at, LONG).await;
    let (load, check) = ("files[0] > load", "files[0] > check");
    start.split(load, 1).await;
    start.split(check, 2).await;
    // This one is inside of another part, and is not asked for.
    start.split("files[1] > load", 1).await;
    let last = |begun: &[&str]| Save {
        inside: Some(Inside {
            within: "files[0] > ".into(),
            begun: texts(begun),
        }),
        ..done()
    };
    let undone = async |begun: &[&str]| {
        let answer = start.insist_to_save(&claim, 1, &last(begun)).await;
        let Err(CommitError::Undone(undone)) = answer else {
            panic!("there are steps to do, but the answer is {answer:?}");
        };
        undone.into_iter().collect::<BTreeSet<_>>()
    };
    let set = |names: &[&str]| texts(names).into_iter().collect::<BTreeSet<_>>();
    assert_eq!(undone(&[load, check]).await, set(&[load, check]));
    let gone = "files[0] > gone";
    for (row, step) in [(2, load), (3, check), (4, check)] {
        let mut inside = start.own(&start.at(step), LONG).await;
        start.save(&mut inside, row, done()).await;
    }
    assert_eq!(undone(&[load, gone]).await, set(&[gone]));
    assert_eq!(db.rows().await, [2, 3, 4], "the last chunk came too early");
    assert_eq!(start.reread(&claim).await.seq, 0);
    start.save(&mut claim, 5, last(&[load, check])).await;
    assert_eq!(db.rows().await, [2, 3, 4, 5]);
}

/// Processes that worked on a run together come to its end at about the same time. Each of them is
/// told that the run is completed.
pub async fn r4_processes_can_complete_a_run_together<D: Database>(db: &D) {
    let stores = [db.process().await, db.process().await];
    let mut wrong = vec![];
    for run in 0..30 {
        let key = run.to_string();
        let starts = (0..6).map(|start| Start::by(db, stores[start % 2].clone(), &key));
        let starts = join_all(starts).await;
        let ending = Ending::Completed(json!(run));
        let complete = async |start: &Start<'_, D>| {
            loop {
                match start.store.finish(start.run, start.id, &ending, &[]).await {
                    // Without a pause, so that somebody asks at every moment.
                    Err(e) if start.store.cause(&*e) == Some(Cause::Passing) => {}
                    end => return end,
                }
            }
        };
        let ends = join_all(starts.iter().map(complete)).await;
        let state = open(&stores[0], &key, &Value::Null).await.state;
        assert_eq!(state, RunState::Completed(json!(run)));
        wrong.extend(
            ends.into_iter()
                .filter(|end| !matches!(end, Ok(Finished::Completed(_)))),
        );
    }
    assert!(
        wrong.is_empty(),
        "{} of 180 processes were not told that the run is completed: {:?}",
        wrong.len(),
        wrong[0]
    );
}

/// Either the split comes first and the run stays open, or the run ends and is not split.
pub async fn r4_a_split_and_the_end_of_the_run_cannot_pass_each_other<D: Database>(db: &D) {
    split_at_the_end(db, &db.process().await, Duration::from_micros(200), || ()).await;
}

/// The same if there is time between the requests of the process that ends the run.
pub async fn r4_a_split_does_not_come_in_while_the_run_ends<D: Remote>(db: &D) {
    let (far, line) = db.remote().await;
    let slow = || line.delay(Duration::from_millis(5));
    split_at_the_end(db, &far, Duration::from_millis(2), slow).await;
}

/// Ends one run after another, and splits a step of it: first before that, then later and later by
/// `apart`.
async fn split_at_the_end<D: Database>(db: &D, ends: &D::Store, apart: Duration, slow: impl Fn()) {
    let near = db.process().await;
    let mut starts = vec![];
    for round in 0..24 {
        let key = round.to_string();
        let end = Start::by(db, ends.clone(), &key).await;
        starts.push((end, Start::by(db, near.clone(), &key).await));
    }
    slow();
    let ending = Ending::Completed(json!(1));
    for (round, (end, split)) in (0..).zip(&starts) {
        let end = async {
            sleep(apart * 4).await;
            end.finish(&ending).await
        };
        let late = async {
            sleep(apart * round).await;
            split.split("late", 2).await
        };
        let (left, at) = join(end, late).await;
        let state = open(&near, &split.key, &Value::Null).await.state;
        let taken = split.look(&at).await;
        match (&state, &taken) {
            (RunState::Open, Take::Part(_)) => assert_eq!(left, ["late"]),
            (RunState::Completed(_), Take::Closed) => {
                assert_eq!(left, [""; 0]);
                assert_eq!(split.unfinished("").await, []);
                let parts = db.table("part").await;
                let is_left = |part: &&Value| part["run"] == split.run && part["done"] == false;
                let undone = parts.iter().find(is_left);
                assert_eq!(undone, None, "the run is completed, but this is not done");
            }
            _ => panic!("the run is {state:?}, and its step {taken:?}"),
        }
    }
}

/// After a run was given up, its owners cannot save, and nobody can take, split or finish.
pub async fn r5_nobody_can_save_in_a_run_that_was_given_up<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let mut kept = start.own_step("done", LONG).await;
    start.save(&mut kept, 1, done()).await;
    let at = start.split("step", 4).await;
    let claims = [0; 3].map(|_| start.own(&at, LONG));
    let claims = join_all(claims).await;
    let begun = start.begin(&claims[0], 2).await;
    let begun = begun.expect("the owner cannot begin a transaction");
    // Nothing was done in this one yet.
    let mut empty = start.store.begin(&claims[1]).await.expect("no transaction");

    for _ in 0..2 {
        let abandoned = start.store.abandon(JOB, "key").await;
        abandoned.expect("the run cannot be given up");
    }
    let who = "an owner in a run that was given up";
    start.assert_lost(begun, &claims[0], 2, &chunk(), who).await;
    if db.put(&mut empty, 3).await.is_ok() {
        start.assert_lost(empty, &claims[1], 3, &chunk(), who).await;
    }
    let answer = start.try_save(&claims[2], 4, &chunk()).await;
    assert!(
        matches!(answer, Err(CommitError::NotOwner)),
        "{who} must not save: {answer:?}"
    );
    assert_eq!(db.rows().await, [1], "a row of a run that was given up");

    let owners: Vec<_> = claims.iter().map(|claim| (claim.owner, LONG)).collect();
    assert_eq!(
        start.beat(&owners).await,
        claims.iter().map(|claim| claim.owner).collect(),
        "{who} has to hear that it lost its part"
    );
    assert_eq!(start.look(&at).await, Take::Closed);
    let late = start.split("late", 1).await;
    assert_eq!(
        start.look(&late).await,
        Take::Closed,
        "a run that was given up was split"
    );
    assert!(
        matches!(start.look(&kept.at).await, Take::Done(_)),
        "what is done stays done"
    );
    let completed = start.finish_after(&[], &Ending::Completed(Value::Null));
    let refused = completed
        .await
        .expect_err("a run that was given up ended well");
    assert!(is(&refused, ErrorKind::Abandoned), "{refused}");
    let found = open(&start.store, "key", &Value::Null).await;
    assert_eq!(found.state, RunState::Abandoned);
}

/// `abandon` does not come back before a commit that is under way has ended.
pub async fn r5_nothing_is_saved_after_a_run_was_given_up<D: Remote>(db: &D) {
    let (store, line) = db.remote().await;
    let (far, near) = (
        Start::by(db, store, "key").await,
        Start::new(db, "key").await,
    );
    let claim = far.own_step("step", LONG).await;
    let begun = far.begin(&claim, 1).await.expect("no transaction");
    line.hold();
    let save = chunk();
    let commit = far.store.commit(begun, &claim, &save);
    let abandon = async {
        sleep(SHORT).await;
        let abandoned = near.store.abandon(JOB, "key").await;
        abandoned.expect("the run cannot be given up");
        db.rows().await
    };
    let go = async {
        sleep(SHORT * 4).await;
        line.go();
    };
    let ((saved, then), ()) = join(join(commit, abandon), go).await;
    assert_eq!(
        db.rows().await,
        then,
        "a chunk was saved after `abandon` had returned"
    );
    let is_true = is_true(&saved, then == [1]);
    assert!(
        is_true,
        "the rows are {then:?}, the owner was told {saved:?}"
    );
}

/// An owner that hangs while it saves holds up an operator for no longer than a lease.
pub async fn r5_a_run_can_be_given_up_although_an_owner_hangs<D: Remote>(db: &D) {
    let (store, line) = db.remote().await;
    let (far, near) = (
        Start::by(db, store, "key").await,
        Start::new(db, "key").await,
    );
    let claim = far.own_step("step", LEASE).await;
    let begun = far.begin(&claim, 1).await.expect("no transaction");
    line.hold();
    let save = chunk();
    let commit = far.store.commit(begun, &claim, &save);
    let abandon = async {
        sleep(SHORT).await;
        let abandoned = timeout(LEASE * 3, near.store.abandon(JOB, "key")).await;
        line.cut();
        abandoned
    };
    let (saved, abandoned) = join(commit, abandon).await;
    assert!(saved.is_err(), "the commit cannot have come through");
    let abandoned = abandoned.expect("`abandon` waits for an owner that has hung for three leases");
    abandoned.expect("the run cannot be given up");
    assert_eq!(db.rows().await, [0; 0]);
}

/// Whoever gives up a run or unblocks it is not refused because others are busy with it.
pub async fn r5_a_run_can_be_given_up_while_others_work_on_it<D: Database>(db: &D) {
    let (operator, workers) = (db.process().await, db.process().await);
    let runs = (0..4).map(async |run| {
        let key = run.to_string();
        let start = Start::by(db, workers.clone(), &key).await;
        let at = start.split("step", 50).await;
        let over = Cell::new(false);
        let work = async |_| {
            while !over.get() {
                match start.look(&at).await {
                    Take::Part(claim) => {
                        start.beat(&[(claim.owner, LONG)]).await;
                        start.release(&claim).await;
                    }
                    // All parts are locked while the run is given up.
                    Take::Wait | Take::Closed => {}
                    other => panic!("there are free parts, but `take` says {other:?}"),
                }
            }
        };
        let operate = async {
            sleep(SHORT).await;
            let unblocked = operator.unblock(JOB, &key).await;
            sleep(SHORT).await;
            let abandoned = operator.abandon(JOB, &key).await;
            over.set(true);
            (unblocked, abandoned)
        };
        join(operate, join_all((0..4).map(work))).await.0
    });
    for (unblocked, abandoned) in join_all(runs).await {
        unblocked.expect("a run cannot be unblocked while others work on it");
        abandoned.expect("a run cannot be given up while others work on it");
    }
}

/// A process works on two runs. Somebody gives the first one up, or takes its part, and what the process
/// does for the second one goes on.
pub async fn r5_what_happens_to_a_run_is_nothing_to_another_one<D: Database>(db: &D) {
    let store = db.process().await;
    for is_taken in [false, true] {
        let [first, second] = ["first", "second"].map(|run| format!("{run} {is_taken}"));
        let (one, two) = (
            Start::by(db, store.clone(), &first).await,
            Start::by(db, store.clone(), &second).await,
        );
        let mut old = one.own_step("step", SHORT).await;
        let claim = two.own_step("step", LONG).await;
        one.save(&mut old, number(), chunk()).await;
        let row = number();
        let begun = two.begin(&claim, row).await.expect("no transaction");
        if is_taken {
            run_out(&old).await;
            one.own(&old.at, LONG).await;
        } else {
            let abandoned = one.store.abandon(JOB, &first).await;
            abandoned.expect("the run cannot be given up");
        }
        let saved = two.store.commit(begun, &claim, &chunk()).await;
        assert!(
            saved.is_ok() && db.rows().await.contains(&row),
            "the chunk of another run was not saved (the part was taken: {is_taken}): {saved:?}"
        );
    }
}

// ---------------------------------------------------------------- unfinished steps

/// What its function returned is the result of a step. With several parts nobody could tell whose it
/// is.
pub async fn r7_only_a_step_with_one_part_has_a_result<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    for (parts, output) in [(1, json!("the result")), (2, Value::Null)] {
        let at = start.split(&format!("{parts} parts"), parts).await;
        for _ in 0..parts {
            let mut claim = start.own(&at, LONG).await;
            let save = Save {
                output: Some(json!("the result")),
                counts: counts(1, 1, 0, 0),
                ..done()
            };
            start.save(&mut claim, number(), save).await;
        }
        let counts = counts(parts as u64, parts as u64, 0, 0);
        assert_eq!(
            start.look(&at).await,
            Take::Done(Done {
                output,
                counts,
                failure: None,
                renamed_to: None,
            }),
            "a step with {parts} part(s)"
        );
    }
}

/// Two steps are the same if their names are the same, letter for letter, and so are two inside of a part.
pub async fn r7_every_name_is_a_step_of_its_own<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let files = start.own_step("files", LONG).await;
    let at_the_top = ALIKE.map(|name| (name.to_owned(), None));
    let inside = ALIKE.map(|name| (format!("files[0] > {name}"), Some(&files)));
    let steps: Vec<_> = at_the_top.into_iter().chain(inside).collect();
    for (name, around) in &steps {
        let lost = start.split_with(name, &[json!(name)], *around, &[]).await;
        assert_eq!(lost, [""; 0], "this start has seen no step");
    }
    for (name, _) in &steps {
        let mut claim = start.own(&start.at(name), LONG).await;
        assert_eq!(claim.input, json!(name), "it is the part of another step");
        let save = Save {
            output: Some(json!(name)),
            ..done()
        };
        start.save(&mut claim, number(), save).await;
    }
    for (name, _) in &steps {
        let done = start.step_done(&start.at(name)).await;
        let done = done.unwrap_or_else(|| panic!("`{name}` is not done"));
        assert_eq!(done.output, json!(name), "it is the result of another step");
    }
}

/// Names that a database could take for something else.
const NAMES: [&str; 14] = [
    "z first",
    "a%",
    "a_",
    "ab",
    "A",
    "a > ",
    "a'",
    "a\"",
    "a\\",
    "$a",
    "a.b/c",
    "\u{d55c}\u{1f980}",
    "[0]",
    "a last",
];

/// The steps that are not done come in the order they were begun, and nothing else does.
pub async fn r8_unfinished_steps_come_in_the_order_they_were_begun<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let long = "n".repeat(200);
    let mut names: Vec<_> = NAMES.iter().map(|name| name.trim_end()).collect();
    names.insert(3, &long);
    for (row, name) in names.iter().enumerate() {
        start.split(name, 1).await;
        // Those between them do not count: they are done, or have no parts.
        start.split(&format!("nothing {row}"), 0).await;
        let mut over = start.own_step(&format!("done {row}"), LONG).await;
        start.save(&mut over, row as i64, done()).await;
        sleep(Duration::from_millis(2)).await;
    }
    let owned = start.own(&start.at(names[1]), LONG).await;
    let gone = start.own(&start.at(names[2]), SHORT).await;
    run_out(&gone).await;
    let expected = names.iter().map(|name| Unfinished {
        step: (*name).into(),
        owned: owned.at.step.as_ref() == *name,
    });
    assert_eq!(
        start.unfinished("").await,
        expected.collect::<Vec<_>>(),
        "`unfinished` has to name the steps that are not done, in the order they were begun"
    );
}

/// Steps inside of a part are found by the name of the part, but not those further inside.
pub async fn r8_unfinished_steps_inside_of_a_part_are_found<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let parts = NAMES.map(|outer| format!("{}[1] > ", outer.trim_end()));
    let deeper = parts.clone().map(|part| format!("{part}files%_[0] > "));
    let within = parts.iter().chain(&deeper).map(String::as_str);
    let mut all = vec![];
    for outer in NAMES {
        let outer = outer.trim_end();
        all.push(outer.to_owned());
        for part in ["[1] > ", "[11] > "] {
            all.push(format!("{outer}{part}load"));
            all.push(format!("{outer}{part}files%_"));
            all.push(format!("{outer}{part}files%_[0] > load"));
        }
    }
    for name in &all {
        start.split(name, 1).await;
    }
    let mut wrong = vec![];
    for within in within.chain(["", "nobody[1] > "]) {
        let found = start.unfinished(within).await;
        let found: BTreeSet<_> = found.into_iter().map(|open| open.step).collect();
        let is_here = |name: &&String| {
            let rest = name.strip_prefix(within);
            rest.is_some_and(|rest| !rest.contains(" > "))
        };
        let expected: BTreeSet<_> = all.iter().filter(is_here).cloned().collect();
        if found != expected {
            wrong.push(format!(
                "within {within:?}: {found:?} instead of {expected:?}"
            ));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Splits a step that has these names in older versions of the program.
async fn split_formerly<D: Database>(
    start: &Start<'_, D>,
    at: &StepId,
    around: Option<&Claim>,
    formerly: &[String],
) {
    let inputs = [Value::Null];
    let split = insist(&start.store, || {
        start
            .store
            .split(at, start.id, &inputs, around, &[], formerly)
    });
    let lost = split.await.expect("the step cannot be split");
    assert_eq!(lost, [""; 0], "this start has seen no step");
}

/// Whether there is no step for this name, because the run knows the step by another one.
fn is_elsewhere(take: &Take, its: &str) -> bool {
    match take {
        Take::NotSplit => true,
        Take::Done(done) => done.renamed_to.as_deref() == Some(its),
        _ => false,
    }
}

/// A step has another name in every version of the program. The one that comes to it first gives it its name. The others do not begin it
/// under theirs, and the older ones hear how it is called.
pub async fn r8_a_step_is_begun_under_one_of_its_names<D: Database>(db: &D) {
    let store = db.process().await;
    let ways = [false, true].map(async |is_inside| {
        let start = Start::by(db, store.clone(), &format!("inside: {is_inside}")).await;
        let around = match is_inside {
            true => Some(start.own_step("files", LONG).await),
            false => None,
        };
        let within = if is_inside { "files[0] > " } else { "" };
        let name = |step: &str| format!("{within}{step}");
        let split = async |step: &str, formerly: &[&str]| {
            let at = start.at(&name(step));
            let formerly: Vec<_> = formerly.iter().map(|step| name(step)).collect();
            split_formerly(&start, &at, around.as_ref(), &formerly).await;
            at
        };
        let end = async |at: &StepId| {
            let mut claim = start.own(at, LONG).await;
            start.save(&mut claim, number(), done()).await;
        };

        // The oldest one is first. It does not matter how far it has come.
        let oldest = split("a", &[]).await;
        for is_done in [false, true] {
            if is_done {
                end(&oldest).await;
            }
            let newer = split("a2", &["a"]).await;
            let found = start.look(&newer).await;
            assert!(is_elsewhere(&found, &name("a")), "{is_done}: {found:?}");
        }
        // Or it has failed without having been split, and the job has gone on without it.
        let oldest = start.at(&name("b"));
        start.fail(&oldest, "it is broken").await;
        let newer = split("b2", &["b"]).await;
        let found = start.look(&newer).await;
        assert!(is_elsewhere(&found, &name("b")), "{found:?}");

        // A job goes on without a step that it could not even split. That goes for the older one as well, unless that has begun it.
        for (older, newer) in [("d", "d2"), ("e", "e2")] {
            let at = start.at(&name(newer));
            let is_begun = older == "d";
            let before = match is_begun {
                true => Some(split(older, &[]).await),
                false => None,
            };
            start
                .fail_formerly(&at, "it is broken", &[name(older)])
                .await;
            let found = start.look(&at).await;
            if let Some(before) = before {
                assert!(is_elsewhere(&found, &name(older)), "{found:?}");
                end(&before).await;
            } else {
                let expected = failed(Counts::default(), "it is broken");
                assert_eq!(found, Take::Done(expected));
                let late = split(older, &[]).await;
                assert_eq!(start.look(&late).await, called(&name(newer)));
            }
        }

        // The second one is first. It comes back, and so do an older one and a newer one.
        let second = split("c3", &["c", "c2", "c"]).await;
        split("c3", &["c", "c2", "c"]).await;
        for step in ["c", "c2"] {
            let older = split(step, &[]).await;
            assert_eq!(start.look(&older).await, called(&second.step));
            let done = start.step_done(&older).await.map(Take::Done);
            assert_eq!(done, Some(called(&second.step)));
            start.fail(&older, "it is broken").await;
            assert_eq!(start.look(&older).await, called(&second.step));
            assert_ne!(start.finish(&Ending::Completed(json!(1))).await, [""; 0]);
        }
        let newest = split("c4", &["c", "c2", "c3"]).await;
        let found = start.look(&newest).await;
        assert!(is_elsewhere(&found, &second.step), "{found:?}");
        // This one does not know the name that the run has for the step now.
        let newest = split("c5", &["c"]).await;
        let found = start.look(&newest).await;
        assert!(is_elsewhere(&found, &second.step), "{found:?}");
        let left = start.unfinished(within).await;
        let left: Vec<_> = left.into_iter().map(|step| step.step).collect();
        assert_eq!(left, [&*second.step], "the old names are left over");
        end(&second).await;

        // A start that has done the step under its old name has lost it in a failover. What comes after it cannot be begun.
        let seen = [&*name("c")];
        let (after, inputs) = (name("after"), [Value::Null]);
        let lost = start.split_with(&after, &inputs, around.as_ref(), &seen);
        assert_eq!(lost.await, seen);
        if !is_inside {
            let ending = Ending::Completed(json!(1));
            let left = start.finish_after(&seen, &ending).await;
            assert_eq!(left.expect("no answer"), seen, "it has not done that step");
        }

        let steps = insist(&start.store, async || {
            Ok(start.store.steps(start.run).await?)
        });
        let steps = steps.await.expect("the steps cannot be read").into_iter();
        let steps: Vec<_> = steps.map(|step| step.step).collect();
        let mut expected = ["a", "b", "d", "e2", "c3"].map(name).to_vec();
        expected.splice(..0, is_inside.then(|| "files".to_owned()));
        assert_eq!(steps, expected, "nobody has to know the old names");
        if let Some(mut around) = around {
            let last = |begun: &str| Save {
                seq: 1,
                inside: Some(Inside {
                    within: within.into(),
                    begun: vec![name(begun)],
                }),
                ..done()
            };
            let saved = start.insist_to_save(&around, number(), &last("c")).await;
            let is_undone =
                matches!(&saved, Err(CommitError::Undone(left)) if *left == [name("c")]);
            assert!(is_undone, "it has not done that step: {saved:?}");
            start.save(&mut around, number(), last("c3")).await;
        }
        assert_eq!(start.finish(&Ending::Completed(json!(1))).await, [""; 0]);
    });
    join_all(ways).await;
}

/// What the older name of a step comes to.
fn called(its: &str) -> Take {
    Take::Done(Done {
        renamed_to: Some(its.into()),
        ..Done::default()
    })
}

/// Splits a step as a program does that calls it like this, and once more as long as there is nothing. Returns whether there is a part to
/// take then. If not, the run knows the step by another name.
async fn begin_as<D: Database>(start: &Start<'_, D>, name: &str, formerly: &[String]) -> bool {
    let at = start.at(name);
    let is_free = async |at: &StepId| match start.settled(at).await {
        Take::Part(claim) => {
            start.release(&claim).await;
            Some(true)
        }
        Take::Done(done) if done.renamed_to.is_some() => Some(false),
        Take::NotSplit => None,
        other => panic!("nobody has done anything with the step: {other:?}"),
    };
    let begun = async {
        loop {
            split_formerly(start, &at, None, formerly).await;
            if let Some(is_begun) = is_free(&at).await {
                return is_begun;
            }
            // Not every store notes that this is another name for one of these.
            for name in formerly {
                if is_free(&start.at(name)).await.is_some() {
                    return false;
                }
            }
        }
    };
    let begun = timeout(PATIENCE, begun).await;
    begun.unwrap_or_else(|_| {
        panic!(
            "nobody can begin `{name}`, formerly {formerly:?}, in the run `{}`",
            start.key
        )
    })
}

/// Two versions of a program come to a step at the same moment. One knows how the other one calls it, or each of them does, because it has
/// got an old name back, or both know the same older names. One of them stands still at one request after another, or dies there, and
/// the other one does everything after that. Then the step is there under one of the names, whoever comes next.
pub async fn r8_two_versions_of_a_program_do_not_both_begin_a_step<D: Remote>(db: &D) {
    let near = db.process().await;
    let versions: [(&str, &[&str]); 5] = [
        ("a", &[]),
        ("a", &["b"]),
        ("b", &["a"]),
        ("a", &["x", "y"]),
        ("b", &["y", "x"]),
    ];
    let pairs = [(0, 2), (2, 0), (1, 2), (2, 1), (3, 4), (4, 3)];
    // One after the other, because each of these needs many connections.
    let ways = pairs.iter().flat_map(|pair| [(pair, false), (pair, true)]);
    for ((late, next), dies) in ways {
        let (late, next) = (versions[*late], versions[*next]);
        let stands_still = async |after: usize| {
            let when = format!("{late:?} stops at request {after}, dies: {dies}, and {next:?}");
            let (store, line) = db.remote().await;
            let far = Start::by(db, store, &when).await;
            let near = Start::by(db, near.clone(), &when).await;
            let (old, new) = (texts(late.1), texts(next.1));
            line.end_after(after, End::Frozen);
            let at = far.at(late.0);
            let mut stands = std::pin::pin!(split_formerly(&far, &at, None, &old));
            let is_late = tokio::select! {
                () = &mut stands => false,
                () = line.frozen() => true,
            };
            if dies {
                line.cut();
            }
            split_formerly(&near, &near.at(next.0), None, &new).await;
            if is_late && !dies {
                line.thaw();
                stands.await;
            }
            // Both come again, as after a restart.
            let mut found = vec![];
            for (name, formerly) in [(next.0, &new), (late.0, &old)] {
                found.push(begin_as(&near, name, formerly).await);
            }
            let begun = found.iter().filter(|begun| **begun).count();
            assert_eq!(begun, 1, "{when}: {found:?}");
            is_late
        };
        for first in (0..).step_by(4) {
            let some = (first..first + 4).map(stands_still);
            if join_all(some).await.contains(&false) {
                break;
            }
        }
    }
}

// ---------------------------------------------------------------- splits

/// Before the split there is nothing to take, and after it every part with its own input.
pub async fn r10_a_split_is_stored_as_it_was_given<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let at = start.at("step");
    assert_eq!(start.look(&at).await, Take::NotSplit);
    let inputs = [nasty(), Value::Null, json!("two")];
    start.split_into("step", &inputs).await;
    for (part, input) in inputs.iter().enumerate() {
        let claim = start.own(&at, LEASE).await;
        assert_same(&claim.input, input, "the input of a part");
        let mut fresh = Claim::new(at.clone(), part as i32, claim.owner);
        (fresh.input, fresh.lease, fresh.parts) = (input.clone(), LEASE, 3);
        assert_eq!(claim, fresh, "a part that nobody has worked on");
    }
}

/// Of several splits at the same time one is stored, and it stays.
pub async fn r10_the_first_split_wins<D: Database>(db: &D) {
    let one = Start::new(db, "key").await;
    let two = Start::new(db, "key").await;
    let splits = (1..=12).map(async |parts| {
        let start = if parts % 2 == 0 { &one } else { &two };
        start.split_into("step", &vec![json!(parts); parts]).await
    });
    let at = join_all(splits).await.remove(0);
    one.split("step", 20).await;
    let mut inputs = vec![];
    while let Take::Part(claim) = one.look(&at).await {
        inputs.push(claim.input);
    }
    let first = inputs[0].clone();
    assert_eq!(
        inputs,
        vec![first.clone(); first.as_u64().unwrap_or(0) as usize],
        "the parts have to be those of one split"
    );
}

/// Whoever is told that the step is split finds its parts, also if another process split it.
pub async fn r10_the_parts_are_there_after_a_split<D: Database>(db: &D) {
    let (one, two) = (Start::new(db, "key").await, Start::new(db, "key").await);
    let mut not_there = 0;
    for step in 0..100 {
        let at = one.at(&step.to_string());
        let split = async |start: &Start<'_, D>| {
            loop {
                let split = start
                    .store
                    .split(&at, start.id, &[Value::Null], None, &[], &[]);
                match split.await {
                    Ok(_) => return start.look(&at).await == Take::NotSplit,
                    // Without a pause, so that somebody asks at every moment.
                    Err(e) if start.store.cause(&*e) == Some(Cause::Passing) => {}
                    Err(e) => panic!("the step cannot be split: {e}"),
                }
            }
        };
        let ends = join(split(&one), split(&two)).await;
        not_there += i32::from(ends.0) + i32::from(ends.1);
    }
    assert_eq!(
        not_there, 0,
        "of 200 callers were told that the step is split, and then that it is not"
    );
}

/// A step that was split into nothing is done.
pub async fn r10_a_step_without_parts_is_done<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let at = start.split("step", 0).await;
    assert_eq!(start.look(&at).await, Take::Done(Done::default()));
    start.split("step", 3).await;
    assert_eq!(
        start.look(&at).await,
        Take::Done(Done::default()),
        "a step was split a second time, because the first split had no parts"
    );
}

/// A step can have thousands of parts.
pub async fn r10_five_thousand_parts_are_split_at_once<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let inputs: Vec<_> = (0..5_000).map(|i| json!({ "file": i })).collect();
    let at = start.split_into("step", &inputs).await;
    let mut stored = db.table("part").await;
    stored.sort_by_key(|row| row["part"].as_i64());
    let stored = stored.iter().map(|row| match &row["input"] {
        Value::String(text) => serde_json::from_str(text).expect("the input is no JSON"),
        input => input.clone(),
    });
    assert!(stored.eq(inputs), "the parts are not those of the split");

    let wanted = [0, 1, 2_499, 4_999];
    let mut except: Vec<_> = (0..5_000).filter(|part| !wanted.contains(part)).collect();
    for part in wanted {
        match start.take(&at, number(), LONG, &except).await {
            Take::Part(claim) => {
                assert_eq!((claim.part, claim.input), (part, json!({ "file": part })))
            }
            other => panic!("part {part} is free, but `take` says {other:?}"),
        }
    }
    except.extend(&wanted[1..]);
    assert_eq!(start.take(&at, number(), LONG, &except).await, Take::Wait);
}

/// In a run that was completed nothing new begins.
pub async fn r10_a_run_that_has_ended_is_not_split<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    start.finish(&Ending::Completed(Value::Null)).await;
    let at = start.split("step", 2).await;
    assert_eq!(start.look(&at).await, Take::Closed);
    assert_eq!(start.unfinished("").await, []);
    let found = open(&start.store, "key", &Value::Null).await;
    assert_eq!(found.state, RunState::Completed(Value::Null));
}

// ---------------------------------------------------------------- parts and owners

/// Sixteen callers get every part once, whatever they do at the same time.
pub async fn r11_a_part_is_given_to_one_owner_only<D: Database>(db: &D) {
    let one = Start::new(db, "key").await;
    let two = Start::new(db, "key").await;
    let at = one.split("step", 100).await;
    let given = RefCell::new(vec![]);
    let caller = async |start: &Start<'_, D>| {
        while let Take::Part(claim) = start.look(&at).await {
            given.borrow_mut().push(claim.part);
        }
    };
    join_all((0..16).map(|i| caller(if i % 2 == 0 { &one } else { &two }))).await;
    let mut given = given.into_inner();
    given.sort_unstable();
    assert!(
        given.iter().copied().eq(0..100),
        "every part has to be given once, but these were: {given:?}"
    );
}

/// Before the lease has run out others wait, after it the part belongs to the next one.
pub async fn r11_a_part_is_free_when_its_lease_has_run_out<D: Database>(db: &D) {
    let (one, two) = (Start::new(db, "key").await, Start::new(db, "key").await);
    let at = one.split("step", 1).await;
    let since = Instant::now();
    let old = one.own(&at, LEASE).await;
    while since.elapsed() < LEASE * 8 / 10 {
        let answer = two.look(&at).await;
        // Whatever the answer is, it was asked for before the lease could run out.
        if since.elapsed() < LEASE {
            assert_eq!(
                answer,
                Take::Wait,
                "a part was taken from an owner that is alive"
            );
        }
        sleep(SHORT).await;
    }
    run_out(&old).await;
    let new = two.own(&at, LEASE).await;
    assert_eq!(
        (new.part, new.again),
        (old.part, true),
        "the part had an owner before"
    );
}

/// If the answer to `take` was lost, the next call with the same number gets the same part.
pub async fn r11_the_same_owner_number_gets_the_same_part<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let at = start.split("step", 3).await;
    let first = start.own(&at, SHORT).await;
    let again = start.take(&at, first.owner, SHORT, &[]).await;
    assert_eq!(again, Take::Part(first.clone()), "the same owner number");
    run_out(&first).await;
    let again = start.take(&at, first.owner, SHORT, &[]).await;
    assert_eq!(
        again,
        Take::Part(first.clone()),
        "the same owner number, after its lease ran out"
    );
    let other = start.own(&at, LONG).await;
    assert_ne!(
        other.part, first.part,
        "another owner number needs another part"
    );
}

/// A call that did not answer in time is made again. The first one may come to its end after that.
pub async fn r11_the_same_owner_number_gets_one_part_at_the_same_time<D: Database>(db: &D) {
    let one = Start::new(db, "key").await;
    let two = Start::new(db, "key").await;
    let at = one.split("step", 80).await;
    let mut wrong = vec![];
    for _ in 0..40 {
        let owner = number();
        let take = async |start: &Start<'_, D>| {
            let take = || start.store.take(&at, start.id, owner, LONG, &[], &[]);
            insist(&start.store, take).await
        };
        match join(take(&one), take(&two)).await {
            (Ok(Take::Part(first)), Ok(Take::Part(second))) if first.part == second.part => {}
            (Ok(first), Ok(second)) => wrong.push(format!("{first:?} and {second:?}")),
            (Err(e), _) | (_, Err(e)) => {
                wrong.push(format!("{e}, which is {:?}", one.store.cause(&*e)));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} of 40 owner numbers did not get one part from two calls: {}",
        wrong.len(),
        wrong[0]
    );
}

/// `take` tells apart that others work on the rest, that nobody can, that all is done, and that
/// the run has ended.
pub async fn r11_take_says_what_is_left<D: Database>(db: &D) {
    let (start, other) = (Start::new(db, "key").await, Start::new(db, "key").await);
    let at = start.split("step", 3).await;
    let take = async |except: &[i32]| start.take(&at, number(), LONG, except).await;
    assert_eq!(
        take(&[0, 1, 2]).await,
        Take::Left(vec![]),
        "nobody works on any part"
    );
    let mut claims = [
        start.own(&at, LONG).await,
        start.own(&at, LONG).await,
        start.own(&at, LONG).await,
    ];
    assert_eq!(take(&[]).await, Take::Wait, "others work on every part");
    start.release(&claims[2]).await;
    assert_eq!(take(&[2]).await, Take::Wait, "others work on two parts");
    assert_eq!(
        take(&[0, 2]).await,
        Take::Wait,
        "others work on two parts, one of them unwanted"
    );
    let mut row = 0;
    for claim in &mut claims[..2] {
        row += 1;
        let sum = Save {
            counts: counts(5, 3, 1, 1),
            ..done()
        };
        start.save(claim, row, sum).await;
    }
    assert_eq!(
        take(&[2]).await,
        Take::Left(vec![]),
        "only an unwanted part is left"
    );
    let Take::Part(mut last) = take(&[]).await else {
        panic!("the last part is free");
    };
    assert_eq!(last.part, 2);
    start.save(&mut last, 3, done()).await;
    let all = Done {
        output: Value::Null,
        counts: counts(10, 6, 2, 2),
        failure: None,
        renamed_to: None,
    };
    assert_eq!(
        take(&[]).await,
        Take::Done(all.clone()),
        "every part is done"
    );
    assert_eq!(
        take(&[1]).await,
        Take::Done(all.clone()),
        "every part is done"
    );
    start.finish(&Ending::Completed(Value::Null)).await;
    assert_eq!(
        other.look(&at).await,
        Take::Done(all),
        "the step is done, and the run has ended"
    );
    assert_eq!(take(&[]).await, Take::Closed, "the start has ended");
}

/// A call of a start can be on its way for so long that the start has ended. Nobody would work on
/// what it gets.
pub async fn r11_a_start_that_has_ended_gets_nothing<D: Database>(db: &D) {
    let (one, two) = (Start::new(db, "key").await, Start::new(db, "key").await);
    let at = one.split("step", 2).await;
    one.finish(&Ending::Stopped(None)).await;
    let late = one.split("late", 1).await;
    for _ in 0..2 {
        assert_eq!(one.look(&at).await, Take::Closed);
        assert_eq!(one.look(&late).await, Take::Closed);
    }
    let next = [two.own(&at, LONG).await, two.own(&at, LONG).await];
    let next = next.map(|claim| (claim.part, claim.again));
    assert_eq!(next, [(0, false), (1, false)], "nobody had them before");
    assert_eq!(two.look(&late).await, Take::NotSplit);
}

/// A start ends while it still takes a part, because nobody waits for the answer any more. The
/// next one does not have to wait for its lease.
pub async fn r11_the_end_of_a_start_and_its_last_take_can_pass_each_other<D: Remote>(db: &D) {
    let near = db.process().await;
    let (far, line) = db.remote().await;
    // If `take` asks the database more than once, the end can come in between.
    let ends = (0..24).map(async |round: u32| {
        let start = Start::by(db, near.clone(), &round.to_string()).await;
        let at = start.split("step", 1).await;
        let take = far.take(&at, start.id, number(), LONG, &[], &[]);
        let end = async {
            sleep(Duration::from_millis(5) * round).await;
            start.finish(&Ending::Stopped(None)).await;
        };
        let _ = join(take, end).await;
        let next = Start::by(db, near.clone(), &start.key).await;
        let next = next.look(&at).await;
        (!matches!(next, Take::Part(_))).then(|| format!("round {round}: {next:?}"))
    });
    line.delay(Duration::from_millis(10));
    let kept = join_all(ends).await;
    assert_none(kept.into_iter().flatten().collect());
}

/// The answer to a `take` is so slow that the lease has run out before. By then the part belongs
/// to somebody else, who keeps it.
pub async fn r12_a_take_that_is_too_slow_takes_nothing_from_the_next_owner<D: Remote>(db: &D) {
    let near = Start::new(db, "key").await;
    let (store, line) = db.remote().await;
    let far = Start::by(db, store, "key").await;
    let at = near.split("step", 1).await;
    line.delay(SHORT * 3);
    let is_over = Cell::new(false);
    let slow = async {
        let _ = far.store.take(&at, far.id, number(), SHORT, &[], &[]).await;
        is_over.set(true);
    };
    let next = async {
        let had_owner = |row: &Value| row["taken"] != json!(0);
        while !db.table("lease").await.iter().any(had_owner) {
            sleep(SHORT / 20).await;
        }
        sleep(SHORT * 3 / 2).await;
        let mut claim = near.own(&at, LONG).await;
        let mut row = 0;
        while !is_over.get() || row < 3 {
            row += 1;
            let save = Save {
                seq: claim.seq + 1,
                ..chunk()
            };
            let saved = near.insist_to_save(&claim, row, &save).await;
            saved.expect("the owner lost its part to somebody whose lease had run out");
            claim.seq += 1;
            sleep(SHORT / 5).await;
        }
        assert_eq!(near.beat(&[(claim.owner, LONG)]).await, BTreeSet::new());
    };
    join(slow, next).await;
}

/// Who asks at the moment the last part is done is told to wait, or that the step is done.
pub async fn r11_who_waits_for_the_last_part_sees_the_step_done<D: Remote>(db: &D) {
    let near = Start::new(db, "key").await;
    let lines = (0..4).map(async |line| {
        let (store, wire) = db.remote().await;
        let far = Start::by(db, store, "key").await;
        // If `take` asks the database more than once, a lot can happen in between.
        wire.delay(Duration::from_millis(30));
        let steps = (0..10).map(async |i| {
            let mut claim = near.own_step(&format!("step {line} {i}"), LONG).await;
            let at = claim.at.clone();
            let wait = async {
                loop {
                    match far.look(&at).await {
                        Take::Wait => {}
                        Take::Done(_) => return None,
                        other => return Some(other),
                    }
                }
            };
            let work = async {
                sleep(Duration::from_millis(100 + 10 * i)).await;
                near.save(&mut claim, number(), done()).await;
            };
            join(wait, work).await.0
        });
        join_all(steps).await
    });
    let ends = join_all(lines).await.concat();
    let wrong: Vec<_> = ends.into_iter().flatten().collect();
    assert!(
        wrong.is_empty(),
        "{} of 40 callers were told that nobody works on the step, when its last part was done: {:?}",
        wrong.len(),
        wrong[0]
    );
}

/// A take can ask several questions. Between any two of them somebody else splits the step, takes its only part and is done with it. What the
/// take has seen of that can be old. But nobody has vanished, so it never says that the step is given up, or anything else that ends a start.
pub async fn r11_a_take_is_right_whatever_happens_between_its_questions<D: Remote>(db: &D) {
    const MOST: usize = 4;
    let near = Start::new(db, "key").await;
    let whens = (0..=MOST).flat_map(|split| (split..=MOST).map(move |taken| (split, taken)));
    let whens =
        whens.flat_map(|(split, taken)| (taken..=MOST).map(move |done| [split, taken, done]));
    let whens: Vec<_> = whens.collect();
    let mut wrong = vec![];
    for some in whens.chunks(6) {
        let answers = some.iter().map(|when| between_questions(&near, *when));
        let answers = join_all(answers).await.into_iter().zip(some);
        wrong.extend(answers.filter_map(|(answer, when)| {
            let is_right = matches!(
                answer,
                Take::NotSplit | Take::Part(_) | Take::Wait | Take::Done(_)
            );
            (!is_right)
                .then(|| format!("split, taken and done after {when:?} questions: {answer:?}"))
        }));
    }
    assert_none(wrong);
}

/// What a take says if the only part of a new step is made, taken and done after so many of its questions.
async fn between_questions<D: Remote>(near: &Start<'_, D>, when: [usize; 3]) -> Take {
    for round in 0..10 {
        let (store, line) = near.db.remote().await;
        let far = Start::by(near.db, store, &near.key).await;
        let at = near.at(&format!("{when:?} {round}"));
        line.end_after(0, End::Frozen);
        let mut take = far.store.take(&at, far.id, number(), LONG, &[], &[]);
        let (mut passed, mut claim, mut answer) = (0, None, None);
        for (what, when) in ["split", "take", "done"].into_iter().zip(when) {
            if when > passed {
                line.go_on(when - passed);
                passed = when;
            }
            tokio::select! {
                early = &mut take => answer = Some(early),
                () = line.frozen() => {}
            }
            if answer.is_some() {
                break;
            }
            match (what, &mut claim) {
                ("split", _) => drop(near.split(&at.step, 1).await),
                ("take", _) => {
                    if let Take::Part(new) = near.look(&at).await {
                        claim = Some(new);
                    }
                }
                (_, Some(claim)) => near.save(claim, number(), done()).await,
                // The other one was faster.
                _ => {}
            }
        }
        line.thaw();
        let answer = match answer {
            Some(answer) => answer,
            None => take.await,
        };
        match answer {
            Ok(answer) => return answer,
            // The database does not wait without an end for a process that says nothing.
            Err(e) if far.store.cause(&*e) == Some(Cause::Passing) => {}
            Err(e) => panic!("`take` failed: {e}"),
        }
    }
    panic!("no answer in ten tries");
}

/// A lease is renewed by the clock of the database, for the time asked for, and no other one.
pub async fn r11_a_beat_renews_every_lease_for_its_own_time<D: Database>(db: &D) {
    let (one, two) = (Start::new(db, "key").await, Start::new(db, "key").await);
    let at = one.split("step", 3).await;
    let short = one.own(&at, LEASE).await;
    let long = one.own(&at, LEASE).await;
    let other = two.own(&at, LEASE).await;
    let mut taken = vec![];
    for _ in 0..8 {
        sleep(LEASE / 5).await;
        let owners = [(short.owner, LEASE), (long.owner, LEASE * 4)];
        assert_eq!(
            one.beat(&owners).await,
            BTreeSet::new(),
            "these owners are alive"
        );
        if let Take::Part(claim) = two.look(&at).await {
            taken.push(claim.part);
        }
    }
    assert_eq!(
        taken,
        [other.part],
        "only the owner that was not heard of loses its part"
    );
    run_out(&short).await;
    let next = two.look(&at).await;
    assert!(
        matches!(&next, Take::Part(claim) if claim.part == short.part),
        "a lease lasts as long as it was renewed for: {next:?}"
    );
    assert_eq!(
        two.look(&at).await,
        Take::Wait,
        "a lease lasts as long as it was renewed for"
    );

    let seen = async || {
        let starts = db.table("start").await;
        let noted = starts.iter().find(|row| row["start"] == one.id);
        noted.expect("the start is not in the list of starts")["seen_at"].clone()
    };
    let before = seen().await;
    assert_eq!(one.beat(&[]).await, BTreeSet::new());
    let message = "`beat` does not say that the start is alive";
    assert_ne!(seen().await, before, "{message}");
}

/// `beat` returns the numbers that do not own a part any more, all of them and no others.
pub async fn r11_a_beat_returns_the_owners_that_lost_their_part<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let at = start.split("step", 5).await;
    let held = start.own(&at, LONG).await;
    let mut ended = start.own(&at, LONG).await;
    start.save(&mut ended, 1, done()).await;
    let freed = start.own(&at, LONG).await;
    // The part that was given back comes first again, so another one has to have it.
    let late = start.own(&at, SHORT).await;
    let taken = start.own(&at, SHORT).await;
    start.release(&freed).await;
    run_out(&taken).await;
    let except = [freed.part, late.part];
    let next = start.take(&at, number(), LONG, &except).await;
    assert!(matches!(next, Take::Part(next) if next.part == taken.part));

    let nobody = number();
    let owners = [
        held.owner,
        ended.owner,
        freed.owner,
        late.owner,
        taken.owner,
        nobody,
    ];
    let lost = BTreeSet::from([ended.owner, freed.owner, taken.owner, nobody]);
    for _ in 0..2 {
        assert_eq!(
            start.beat(&owners.map(|owner| (owner, LONG))).await,
            lost,
            "lost are those whose part is done, was given back or was taken, and one that is not there"
        );
    }
    let answer = start.take(&at, number(), LONG, &[freed.part]).await;
    assert_eq!(
        answer,
        Take::Wait,
        "a lease that ran out and was not taken can still be renewed"
    );
    assert_eq!(start.beat(&[]).await, BTreeSet::new());
}

/// An owner that is heard of too late keeps its part, or is told that it is lost.
pub async fn r11_a_lease_that_was_renewed_is_not_taken<D: Remote>(db: &D) {
    let near = Start::new(db, "key").await;
    let (store, line) = db.remote().await;
    let far = Start::by(db, store, "key").await;
    let late = (0..12).map(async |step: i32| near.own_step(&step.to_string(), SHORT).await);
    let late = join_all(late).await;
    run_out(&late[0]).await;
    // If `take` asks the database more than once, the beat can come in between.
    line.delay(Duration::from_millis(10));
    let mut both = 0;
    for (i, claim) in (0..).zip(&late) {
        let beat = async {
            sleep(Duration::from_millis(5 * i)).await;
            near.beat(&[(claim.owner, LONG)]).await
        };
        let (taken, lost) = join(far.look(&claim.at), beat).await;
        both += i32::from(matches!(taken, Take::Part(_)) && lost.is_empty());
    }
    assert_eq!(
        both, 0,
        "of 12 parts got a new owner, while the old one was told that it still has it"
    );
}

/// A job that uses all of its connections keeps its parts.
pub async fn r11_a_beat_needs_no_connection_of_the_job<D: Remote>(db: &D) {
    let start = Start::new(db, "key").await;
    let claim = start.own_step("step", LEASE).await;
    let (store, _busy) = db.busy().await;
    let other = timeout(SHORT, store.unfinished(start.run, "", &[])).await;
    assert!(
        other.is_err(),
        "the check is of no use: there is a free connection"
    );
    for _ in 0..4 {
        let beat = timeout(
            LEASE / 2,
            store.beat(start.id, LONG, &[(claim.owner, LEASE)]),
        )
        .await;
        let beat = beat.expect("`beat` waits for a connection that the job uses");
        assert_eq!(beat.expect("`beat` failed").lost, [0; 0]);
        sleep(LEASE / 3).await;
    }
    assert_eq!(
        start.look(&claim.at).await,
        Take::Wait,
        "the lease was not renewed"
    );
}

/// The history is written beside the heartbeat, so it does not wait for the job either.
pub async fn r38_a_note_needs_no_connection_of_the_job<D: Remote>(db: &D) {
    let (store, connections) = db.busy().await;
    let start = Start::new(db, "key").await;
    let work = [work("step", SHORT)];
    let noted = timeout(LEASE, store.note(start.run, start.id, &work));
    let noted = noted.await.expect("it waits for a connection of the job");
    noted.expect("`note` failed");
    drop(connections);
    assert_eq!(db.table("work").await.len(), 1);
}

/// Leases are rows of their own, so that renewing them never waits for the transaction of a chunk.
pub async fn r11_a_beat_does_not_wait_for_a_commit<D: Remote>(db: &D) {
    let mut slow = vec![];
    for save in [chunk(), done()] {
        let key = if save.done {
            "the last chunk"
        } else {
            "a chunk"
        };
        let (store, line) = db.remote().await;
        let (far, near) = (Start::by(db, store, key).await, Start::new(db, key).await);
        let at = far.split("step", 2).await;
        let (claim, other) = (far.own(&at, LONG).await, far.own(&at, LEASE).await);
        let begun = far.begin(&claim, number()).await.expect("no transaction");
        line.hold();
        let commit = far.store.commit(begun, &claim, &save);
        let beat = async {
            line.holds().await;
            let owners = [(claim.owner, LONG), (other.owner, LEASE)];
            let beat = timeout(PATIENCE, near.store.beat(far.id, LONG, &owners)).await;
            line.go();
            beat.is_err()
        };
        if join(commit, beat).await.1 {
            slow.push(key);
        }
    }
    assert!(
        slow.is_empty(),
        "no lease of the process is renewed while {} is being committed",
        slow.join(" and ")
    );
}

/// An owner whose lease has run out while it commits keeps nobody from the other parts.
pub async fn r11_a_take_does_not_wait_for_a_commit<D: Remote>(db: &D) {
    let (store, line) = db.remote().await;
    let (far, near) = (
        Start::by(db, store, "key").await,
        Start::new(db, "key").await,
    );
    let at = far.split("step", 2).await;
    let mut old = far.own(&at, LEASE).await;
    // An owner that has saved something is not counted, so its part comes first.
    far.save(&mut old, 1, chunk()).await;
    // The transaction begins late, so that it lasts longer than the lease.
    sleep(LEASE * 8 / 10).await;
    let begun = far.begin(&old, 2).await.expect("no transaction");
    line.hold();
    let save = Save { seq: 2, ..chunk() };
    let commit = far.store.commit(begun, &old, &save);
    let take = async {
        sleep(LEASE * 3 / 10).await;
        // The server ends the transaction after a lease.
        let taken = timeout(LEASE / 2, near.own(&at, LONG)).await;
        line.cut();
        taken
    };
    let (_, taken) = join(commit, take).await;
    taken.expect("there is a free part, but `take` waits for the commit of another one");
}

/// Two calls with the same owner number, as after one that did not answer in time. The quick one takes a
/// part while the slow one is still looking for one.
pub async fn r11_a_slow_take_gets_the_part_of_a_quick_one<D: Remote>(db: &D) {
    let (far, line) = db.remote().await;
    let (slow, quick) = (Start::by(db, far, "key").await, Start::new(db, "key").await);
    let at = quick.split("step", 80).await;
    // The first call opens the connections.
    slow.own(&at, LONG).await;
    line.delay(Duration::from_millis(10));
    let mut wrong = vec![];
    for round in 0..30 {
        let owner = number();
        let take = async |start: &Start<'_, D>| {
            let take = || start.store.take(&at, start.id, owner, LONG, &[], &[]);
            insist(&start.store, take).await
        };
        let later = async {
            sleep(Duration::from_millis(2) * round).await;
            take(&quick).await
        };
        match join(take(&slow), later).await {
            (Ok(Take::Part(slow)), Ok(Take::Part(quick))) if slow.part == quick.part => {}
            both => wrong.push(format!("{} ms later: {both:?}", 2 * round)),
        }
    }
    assert_none(wrong);
}

/// A step can have thousands of parts, and every one of them is taken.
pub async fn r11_a_take_is_quick_although_there_are_many_parts<D: Remote>(db: &D) {
    let start = Start::new(db, "key").await;
    let at = start.split("step", 20_000).await;
    let mut times = vec![];
    for _ in 0..10 {
        let since = Instant::now();
        start.own(&at, LONG).await;
        times.push(since.elapsed());
    }
    times.sort_unstable();
    let quick = Duration::from_millis(100);
    assert!(
        times[5] < quick,
        "one of 20,000 parts was taken in {times:?}"
    );
}

/// `release` gives back a part of this owner, and never one of another.
pub async fn r11_a_part_that_was_given_back_is_free_at_once<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let at = start.split("step", 1).await;
    let old = start.own(&at, SHORT).await;
    run_out(&old).await;
    let new = start.own(&at, LONG).await;
    start.release(&old).await;
    assert_eq!(
        start.look(&at).await,
        Take::Wait,
        "an old owner gave away a part of the new one"
    );
    for _ in 0..2 {
        start.release(&new).await;
    }
    let next = start.own(&at, LONG).await;
    assert!(next.again, "the part had an owner before");
}

/// The transaction of a process that hangs ends with its lease, and with it the locks on the
/// rows of the user.
pub async fn r11_a_frozen_owner_is_in_nobodys_way<D: Database>(db: &D) {
    let (frozen, next) = (Start::new(db, "key").await, Start::new(db, "key").await);
    let old = frozen.own_step("step", LEASE).await;
    let begun = frozen.begin(&old, 1).await.expect("no transaction");
    run_out(&old).await;
    let mut new = next.own(&old.at, LEASE * 5).await;
    let save = timeout(LEASE, next.save(&mut new, 1, chunk())).await;
    save.expect("the next owner waits for the transaction of one that is frozen");

    let answer = frozen.store.commit(begun, &old, &chunk()).await;
    assert!(answer.is_err(), "an owner that woke up too late has saved");
    assert_eq!(db.rows().await, [1]);
    assert_eq!(next.reread(&new).await.seq, 1);
}

/// What is inside of a part belongs to the owner of the part. One that lost it begins nothing there.
pub async fn r11_only_the_owner_of_a_part_splits_a_step_inside_of_it<D: Database>(db: &D) {
    let (one, two) = (Start::new(db, "key").await, Start::new(db, "key").await);
    let at = one.split("files", 1).await;
    let old = one.own(&at, SHORT).await;
    run_out(&old).await;
    let new = two.own(&at, LONG).await;
    let (load, check) = (one.at("files[0] > load"), one.at("files[0] > check"));
    let split = async |start: &Start<'_, D>, at: &StepId, by: &str, around: &Claim| {
        let inputs = [json!(by)];
        let lost = start.split_with(&at.step, &inputs, Some(around), &[]);
        assert_eq!(lost.await, [""; 0], "no step was seen before");
    };
    split(&one, &load, "the old owner", &old).await;
    let found = two.look(&load).await;
    assert_eq!(
        found,
        Take::NotSplit,
        "an owner that lost its part split it"
    );
    split(&two, &load, "the new owner", &new).await;
    assert_eq!(two.own(&load, LONG).await.input, json!("the new owner"));

    two.release(&new).await;
    split(&two, &check, "an owner that gave it back", &new).await;
    assert_eq!(two.look(&check).await, Take::NotSplit);
}

/// The steps the program has come to that are not in the database come after the others.
pub async fn r28_steps_that_are_not_there_are_unfinished<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    for within in ["", "files[0] > "] {
        let begun = ["gone", "done", "open", "a gone one"].map(|step| format!("{within}{step}"));
        let [gone, done_already, open, other] = &begun;
        let mut over = start.own_step(done_already, LONG).await;
        start.save(&mut over, number(), done()).await;
        start.own_step(open, LONG).await;
        let found = start.unfinished_of(within, &begun).await;
        let found: Vec<_> = found.iter().map(|step| (&*step.step, step.owned)).collect();
        assert_eq!(found.first(), Some(&(&**open, true)), "{found:?}");
        assert_eq!(
            found[1..].iter().copied().collect::<BTreeSet<_>>(),
            BTreeSet::from([(&**gone, false), (&**other, false)])
        );
        // They are nothing to somebody who does not ask for them.
        assert_eq!(start.unfinished(within).await.len(), 1);
        assert_eq!(start.unfinished_of(within, &begun[1..3]).await.len(), 1);
    }
}

/// Whether they are done or not, but not those further inside, and not those of another run.
pub async fn r28_what_was_begun_inside_of_a_part_is_found<D: Database>(db: &D) {
    let (start, other) = (Start::new(db, "key").await, Start::new(db, "other").await);
    let outer = NAMES.map(str::trim_end);
    for (start, part) in [(&start, "[1]"), (&start, "[11]"), (&other, "[0]")] {
        for outer in outer {
            for (step, parts) in [("open", 1), ("open[0] > deeper", 1), ("no parts", 0)] {
                start.split(&format!("{outer}{part} > {step}"), parts).await;
            }
            let over = format!("{outer}{part} > done");
            let mut over = start.own_step(&over, LONG).await;
            start.save(&mut over, number(), done()).await;
        }
    }
    let mut wrong = vec![];
    for outer in outer {
        for (part, steps) in [
            ("[1]", &["done", "no parts", "open"][..]),
            ("[1] > open[0]", &["deeper"]),
            ("[1] > done[0]", &[]),
            ("[0]", &[]),
            ("[2]", &[]),
        ] {
            let within = format!("{outer}{part} > ");
            let found = start.begun(&within).await;
            let expected = steps.iter().map(|step| format!("{within}{step}"));
            if found != expected.collect() {
                wrong.push(format!("within {within:?}: {found:?}"));
            }
        }
    }
    assert_none(wrong);
    for n in 0..30 {
        start.split(&format!("many[0] > {n}"), 1).await;
    }
    assert!(!start.begun("many[0] > ").await.is_empty());
}

/// A start that was asked to stop takes no part any more. But it wants to know whether its last one was the last of all.
pub async fn r29_whether_a_step_is_done_is_told_without_taking_a_part<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let done_by_now = async |step: &str| {
        let at = start.at(step);
        let done_by_now = insist(&start.store, || start.store.done(&at)).await;
        done_by_now.expect("`done` failed")
    };
    let ends = |output: Value| Save {
        output: Some(output),
        counts: counts(3, 2, 1, 0),
        ..done()
    };
    assert_eq!(done_by_now("step").await, None, "it was never split");
    let at = start.split("step", 2).await;
    assert_eq!(done_by_now("step").await, None, "no part has an owner");
    let mut first = start.own(&at, LONG).await;
    assert_eq!(done_by_now("step").await, None, "one part has an owner");
    start.save(&mut first, number(), ends(json!(1))).await;
    assert_eq!(done_by_now("step").await, None, "one part of two is done");
    let mut second = start.own(&at, LONG).await;
    assert!(!second.again, "somebody had this part before: {second:?}");
    start.save(&mut second, number(), ends(json!(2))).await;
    let mut only = start.own_step("one part", LONG).await;
    start
        .save(&mut only, number(), ends(json!("the result")))
        .await;
    start.split("no parts", 0).await;
    let done = |output, counts| {
        Some(Done {
            output,
            counts,
            failure: None,
            renamed_to: None,
        })
    };
    for (step, expected) in [
        ("step", done(Value::Null, counts(6, 4, 2, 0))),
        ("one part", done(json!("the result"), counts(3, 2, 1, 0))),
        ("no parts", Some(Done::default())),
    ] {
        assert_eq!(done_by_now(step).await, expected, "{step}");
    }
}

// ---------------------------------------------------------------- owners that vanish

/// The part whose owners vanished least often is taken first, then the one with the lowest
/// number.
pub async fn r13_parts_that_lost_fewer_owners_come_first<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let at = start.split("step", 4).await;
    let mut order = vec![];
    for lease in [SHORT, LONG, SHORT, LONG] {
        // Twice for part 0, once for part 2.
        let claim = start.own(&at, lease).await;
        order.push(claim.part);
        if lease == SHORT {
            run_out(&claim).await;
        }
    }
    assert_eq!(
        order,
        [0, 1, 2, 3],
        "parts that lost no owner come before those that did"
    );
    let first = start.own(&at, SHORT).await;
    assert_eq!(
        first.part, 0,
        "of two parts that lost one owner each the lower number comes first"
    );
    run_out(&first).await;
    let last = [
        start.own(&at, LONG).await.part,
        start.own(&at, LONG).await.part,
    ];
    assert_eq!(
        last,
        [2, 0],
        "a part that lost two owners comes after one that lost one"
    );
}

/// The order does not depend on how many parts there are.
pub async fn r13_the_order_holds_among_many_parts<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let at = start.split("step", 120).await;
    for part in 0..120 {
        let claim = start.own(&at, Duration::from_millis(1)).await;
        assert_eq!(
            claim.part,
            part,
            "part {} has lost {} owner(s) and part {part} none, so it is the turn of {part}",
            claim.part,
            claim.lease.as_millis().ilog2()
        );
        sleep(Duration::from_millis(1)).await;
    }
}

/// Two processes come for a part at the same moment. The one that is slower takes another part that
/// lost nobody, too.
pub async fn r13_the_order_holds_when_two_come_at_once<D: Remote>(db: &D) {
    let (store, line) = db.remote().await;
    let steps = (0..12).map(async |run: i32| {
        let start = Start::by(db, store.clone(), &run.to_string()).await;
        let at = start.split("step", 3).await;
        let vanished = start.own(&at, SHORT).await;
        assert_eq!(vanished.part, 0);
        run_out(&vanished).await;
        (start, at)
    });
    let steps = join_all(steps).await;
    line.delay(Duration::from_millis(5));
    let races = steps.iter().map(async |(start, at)| {
        let (one, two) = join(start.own(at, LONG), start.own(at, LONG)).await;
        BTreeSet::from([one.part, two.part])
    });
    for parts in join_all(races).await {
        let what = "part 0 has lost an owner, and the others have lost none";
        assert_eq!(parts, BTreeSet::from([1, 2]), "{what}");
    }
}

/// After five owners in a row a part is left alone until `unblock`. Each lease is twice as long
/// as the one before.
pub async fn r13_a_part_is_given_up_after_five_owners<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let at = start.split("step", 2).await;
    let lease = SHORT / 2;
    for owner in 0..VANISHED_LIMIT {
        let since = Instant::now();
        let Take::Part(claim) = start.take(&at, number(), lease, &[1]).await else {
            panic!("the part was given up after {owner} owners");
        };
        assert_eq!(
            (claim.lease, claim.again),
            (lease * 2_u32.pow(owner as u32), owner > 0),
            "the lease of owner {owner}"
        );
        sleep(claim.lease * 3 / 4).await;
        let owned = start.unfinished("").await[0].owned;
        if since.elapsed() < claim.lease {
            assert!(owned, "the lease is shorter than the claim says");
        }
        run_out(&claim).await;
    }
    let given_up = Take::Left(vec![0]);
    assert_eq!(start.take(&at, number(), lease, &[1]).await, given_up);
    let mut other = start.own(&at, LONG).await;
    assert_eq!(other.part, 1, "the other parts are finished");
    assert_eq!(
        start.look(&at).await,
        Take::Wait,
        "somebody works on the other part"
    );
    start.save(&mut other, 1, done()).await;
    assert_eq!(start.look(&at).await, given_up);
    assert_eq!(
        Start::new(db, "key").await.look(&at).await,
        given_up,
        "for a later start, too"
    );
    assert_eq!(
        start.finish(&Ending::Completed(Value::Null)).await,
        ["step"]
    );

    for _ in 0..2 {
        let unblocked = start.store.unblock(JOB, "key").await;
        unblocked.expect("the run cannot be unblocked");
    }
    let claim = start.own(&at, LONG).await;
    assert_eq!(
        (claim.part, claim.lease, claim.again),
        (0, LONG, true),
        "after `unblock`"
    );
    let unblocked = start.store.unblock(JOB, "key").await;
    unblocked.expect("the run cannot be unblocked");
    let owned = start.beat(&[(claim.owner, LONG)]).await;
    assert_eq!(
        owned,
        BTreeSet::new(),
        "`unblock` took a part from an owner that is alive"
    );
}

/// Who asks how often a run has failed in a row begins to count anew after that, so it has to be written down.
pub async fn r13_whoever_looks_at_a_run_sees_when_it_was_unblocked<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let other = Start::new(db, "other").await;
    let unblocked_at = async |run: i64| {
        let rows = db.table("run").await;
        let row = rows.into_iter().find(|row| row["run"] == run);
        row.expect("the run is there")["unblocked_at"].clone()
    };
    let told = async |key: &str| {
        let run = start.store.find(JOB, key).await.expect("no answer");
        let run: RunInfo = run.expect("the run is there");
        run.unblocked_at
    };
    assert_eq!(unblocked_at(start.run).await, Value::Null);
    assert_eq!(told("key").await, None);
    let (mut last, mut last_told) = (Value::Null, None);
    for _ in 0..2 {
        sleep(Duration::from_millis(20)).await;
        let unblocked = start.store.unblock(JOB, "key").await;
        unblocked.expect("the run cannot be unblocked");
        let now = unblocked_at(start.run).await;
        assert_ne!(now, last, "it was unblocked once more");
        last = now;
        let now = told("key").await;
        assert!(now > last_told, "{now:?} is not after {last_told:?}");
        last_told = now;
    }
    assert_eq!(unblocked_at(other.run).await, Value::Null);
    assert_eq!(told("other").await, None);
}

/// What is given back does not count as vanished, and anything saved sets the count back.
pub async fn r13_only_owners_that_saved_nothing_are_counted<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let at = start.split("step", 1).await;
    let own = async |vanished: u32, why: &str| {
        let claim = start.own(&at, SHORT).await;
        assert_eq!(claim.lease, SHORT * 2_u32.pow(vanished), "{why}");
        claim
    };
    for _ in 0..VANISHED_LIMIT + 1 {
        let claim = own(0, "a part that is given back has lost nobody").await;
        start.release(&claim).await;
    }
    let vanished = own(0, "a part that is given back has lost nobody").await;
    run_out(&vanished).await;
    let given_back = own(1, "one owner vanished").await;
    start.release(&given_back).await;
    let mut saved = own(1, "to give a part back is no progress").await;
    start.save(&mut saved, 1, chunk()).await;
    run_out(&saved).await;
    let mut saved = own(0, "an owner that saved something vanished").await;
    start.save(&mut saved, 2, chunk()).await;
    start.release(&saved).await;
    let vanished = own(0, "an owner saved something and gave the part back").await;
    run_out(&vanished).await;
    own(1, "one owner vanished after the last save").await;
}

/// The same for what is saved by a step inside of the part. What is saved inside of another part
/// does not count.
pub async fn r13_what_is_saved_inside_of_a_part_counts<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let at = start.split("files", 12).await;
    let own = async |vanished: u32, saves: i64, why: &str| {
        let others: Vec<_> = (1..12).collect();
        let Take::Part(claim) = start.take(&at, number(), SHORT, &others).await else {
            panic!("the part is free");
        };
        let expected = (SHORT * 2_u32.pow(vanished), saves);
        assert_eq!((claim.lease, claim.saves), expected, "{why}");
        claim
    };
    let mut inside = start.own_step("files[0] > load", LONG).await;
    let mut other = start.own_step("files[1] > load", LONG).await;
    let first = own(0, 0, "nobody had it before").await;
    start.save(&mut other, 1, chunk()).await;
    run_out(&first).await;
    let second = own(1, 0, "nothing was saved in this part").await;
    start.save(&mut inside, 2, chunk()).await;
    run_out(&second).await;
    let third = own(0, 1, "a step inside of the part got on").await;
    run_out(&third).await;
    own(1, 1, "nothing was saved since then").await;
}

/// The parts of a start are free as soon as it has ended, and the others keep theirs.
pub async fn r14_a_start_that_ended_has_no_parts<D: Database>(db: &D) {
    let (one, two) = (Start::new(db, "key").await, Start::new(db, "key").await);
    let at = one.split("step", 3).await;
    let first = one.own(&at, LONG).await;
    let other = two.own(&at, LONG).await;
    let last = one.own(&at, LONG).await;
    one.finish(&Ending::Failed("it failed".into())).await;
    let owners = [first.owner, last.owner];
    let lost = one.beat(&owners.map(|owner| (owner, LONG))).await;
    assert_eq!(lost, BTreeSet::from(owners));
    let mut free = vec![];
    while let Take::Part(claim) = two.look(&at).await {
        assert!(claim.again, "the part had an owner before");
        free.push(claim.part);
    }
    assert_eq!(
        free,
        [first.part, last.part],
        "part {} has an owner",
        other.part
    );
}

// ---------------------------------------------------------------- saving

/// An owner that lost its part cannot save, whether its transaction began before that or after.
pub async fn r12_only_the_owner_saves<D: Database>(db: &D) {
    let (one, two) = (Start::new(db, "key").await, Start::new(db, "key").await);
    let mut old = one.own_step("step", LEASE).await;
    one.save(&mut old, 1, chunk()).await;
    let begun = one.begin(&old, 2).await.expect("no transaction");
    let owner = number();
    run_out(&old).await;
    let Take::Part(mut new) = two.take(&old.at, owner, LONG, &[]).await else {
        panic!("the lease of the old owner has run out");
    };
    let save = Save { seq: 2, ..chunk() };
    one.assert_lost(begun, &old, 2, &save, "an owner that lost its part")
        .await;
    let answer = one.try_save(&old, 2, &save).await;
    assert!(
        matches!(answer, Err(CommitError::NotOwner)),
        "an owner that lost its part before it began must not save: {answer:?}"
    );
    let stranger = Claim {
        owner: number(),
        ..new.clone()
    };
    let answer = two.try_save(&stranger, 2, &save).await;
    assert!(
        matches!(answer, Err(CommitError::NotOwner)),
        "a stranger saved: {answer:?}"
    );
    assert_eq!(
        db.rows().await,
        [1],
        "there are rows of somebody who does not own the part"
    );

    two.save(&mut new, 3, chunk()).await;
    assert_eq!(db.rows().await, [1, 3]);
}

/// A save is the one after the last, or it is refused.
pub async fn r12_only_the_next_save_is_accepted<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let mut claim = start.own_step("step", LONG).await;
    let numbered = |seq| Save {
        seq,
        position: Some(json!(seq)),
        ..chunk()
    };
    for seq in [0, 2, 3] {
        let answer = start.try_save(&claim, 9, &numbered(seq)).await;
        assert!(
            matches!(answer, Err(CommitError::NotOwner)),
            "save {seq} came first: {answer:?}"
        );
    }
    for seq in 1..=2 {
        start.save(&mut claim, seq, numbered(seq)).await;
        for wrong in [seq - 1, seq, seq + 2] {
            let answer = start.try_save(&claim, 9, &numbered(wrong)).await;
            assert!(
                matches!(answer, Err(CommitError::NotOwner)),
                "save {wrong} came after {seq}: {answer:?}"
            );
        }
        let stored = start.reread(&claim).await;
        assert_eq!((stored.seq, stored.position), (seq, Some(json!(seq))));
    }
    assert_eq!(db.rows().await, [1, 2], "a refused save has left its rows");
}

/// In a failover a database can lose what it has saved last, and with it the note about a start.
/// Whatever such a start asks for does not happen.
pub async fn r12_a_start_that_is_not_known_does_nothing<D: Database>(db: &D) {
    let known = Start::new(db, "key").await;
    let other = Start::new(db, "other").await;
    for id in [number(), other.id] {
        let step = format!("step of {id}");
        let lost = Start {
            db,
            store: db.process().await,
            key: "key".into(),
            id,
            run: known.run,
        };
        let at = lost.split(&step, 2).await;
        let found = known.look(&at).await;
        assert_eq!(
            found,
            Take::NotSplit,
            "a start that is not known split a step"
        );
        let mut claim = known.own_step(&step, LONG).await;
        assert_eq!(lost.look(&at).await, Take::Closed);
        known.save(&mut claim, number(), done()).await;
        assert_eq!(
            lost.look(&at).await,
            Take::Closed,
            "also if the step is done"
        );

        let completed = lost.finish_after(&[], &Ending::Completed(Value::Null));
        let refused = completed.await.expect_err("it completed the run");
        assert!(is(&refused, ErrorKind::Database), "{refused}");
        assert_eq!(lost.finish(&Ending::Stopped(None)).await, [""; 0]);
        let starts = db.table("start").await;
        let ended = |row: &&Value| !row["ending"].is_null();
        assert_eq!(starts.iter().find(ended), None, "nobody has ended yet");
    }
    let found = open(&known.store, "key", &Value::Null).await;
    assert_eq!(found.state, RunState::Open);
}

/// If a step that the start has seen done is not done any more, the next one would work on what is
/// missing. So it is not begun.
pub async fn r12_no_step_begins_if_one_before_it_got_lost<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    start.split("no parts", 0).await;
    let half = start.split("half", 2).await;
    for (row, at) in [(1, start.split("whole", 1).await), (2, half)] {
        let mut claim = start.own(&at, LONG).await;
        start.save(&mut claim, row, done()).await;
    }
    let next = start.at("next");
    for _ in 0..2 {
        let seen = ["whole", "gone", "no parts", "half"];
        let lost = start.split_with("next", &[Value::Null], None, &seen).await;
        assert_eq!(
            lost.into_iter().collect::<BTreeSet<_>>(),
            BTreeSet::from(["gone".into(), "half".into()])
        );
        assert_eq!(start.look(&next).await, Take::NotSplit);
    }
    let seen = ["whole", "no parts"];
    let lost = start.split_with("next", &[Value::Null], None, &seen).await;
    assert_eq!(lost, [""; 0], "both of them are done");
    start.own(&next, LONG).await;
}

/// The next step can be split already, by an earlier start. Nobody works on it either, and its parts
/// stay as they are.
pub async fn r12_no_part_is_taken_if_a_step_before_it_got_lost<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    start.split("no parts", 0).await;
    let half = start.split("half", 2).await;
    for (row, at) in [(1, start.split("whole", 1).await), (2, half)] {
        let mut claim = start.own(&at, LONG).await;
        start.save(&mut claim, row, done()).await;
    }
    // The steps of another run have the same names, and are done if these are not.
    let other = Start::new(db, "other").await;
    let gone = other.split("gone", 1).await;
    let mut gone = other.own(&gone, LONG).await;
    other.save(&mut gone, 5, done()).await;
    for step in ["whole", "no parts"] {
        other.split(step, 1).await;
    }
    let next = start.at("next");
    let is_lost = async |what: &str| {
        let seen = ["whole", "gone", "no parts", "half"];
        let taken = start.look_after(&next, &seen).await;
        let Take::Undone(lost) = taken else {
            panic!("{what}: two steps got lost, but `take` says {taken:?}");
        };
        let lost: BTreeSet<_> = lost.into_iter().collect();
        assert_eq!(lost, BTreeSet::from(["gone".into(), "half".into()]));
    };
    let all_done = ["whole", "no parts"];
    let taken = start.look_after(&next, &["gone"]).await;
    assert_eq!(taken, Take::NotSplit, "there is nothing to take yet");
    start.split("next", 2).await;

    for _ in 0..2 {
        is_lost("both parts are new").await;
    }
    let Take::Part(mut first) = start.look_after(&next, &all_done).await else {
        panic!("there is a part, and all steps before it are done");
    };
    assert_eq!((first.part, first.again), (0, false), "nobody has had it");
    is_lost("one part has an owner").await;
    // Long enough for the two questions after it, also on a busy computer.
    let vanished = start.own(&next, SHORT * 10).await;
    is_lost("both parts have an owner").await;
    assert_eq!(start.look_after(&next, &all_done).await, Take::Wait);
    run_out(&vanished).await;
    for _ in 0..VANISHED_LIMIT {
        is_lost("an owner has vanished").await;
    }
    let mut second = start.own(&next, LONG).await;
    assert_eq!(second.lease, LONG * 2, "it has lost one owner");

    for (row, claim) in [(3, &mut first), (4, &mut second)] {
        start.save(claim, row, done()).await;
    }
    let taken = start.look_after(&next, &["gone"]).await;
    assert!(matches!(taken, Take::Done(_)), "it is done: {taken:?}");
}

/// Somebody wants the part of an owner whose lease has run out, and must not have it. The owner was only
/// slow, and goes on.
pub async fn r12_an_owner_keeps_its_part_if_a_step_before_it_got_lost<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let mut slow = start.own_step("step", SHORT).await;
    start.save(&mut slow, 1, chunk()).await;
    run_out(&slow).await;
    for (row, save) in [(2, chunk()), (3, done())] {
        let taken = start.look_after(&slow.at, &["gone"]).await;
        assert_eq!(taken, Take::Undone(texts(&["gone"])));
        let lost = start.beat(&[(slow.owner, SHORT)]).await;
        assert_eq!(lost, BTreeSet::new(), "nobody else has the part");
        run_out(&slow).await;
        start.save(&mut slow, row, save).await;
    }
}

/// A transaction can still be open when the part is given back, or when the start ends. Whether it
/// comes in or not, the next owner knows. Once there is one, it does not come in any more.
pub async fn r12_a_commit_after_the_part_was_given_back_is_seen_by_the_next_owner<D: Database>(
    db: &D,
) {
    for (has_ended, is_taken) in [(false, false), (false, true), (true, false), (true, true)] {
        let what = format!("ended: {has_ended}, taken: {is_taken}");
        let (one, two) = (Start::new(db, &what).await, Start::new(db, &what).await);
        let old = one.own_step("step", LONG).await;
        let row = number();
        let begun = one.begin(&old, row).await.expect("no transaction");
        if has_ended {
            one.finish(&Ending::Stopped(None)).await;
        } else {
            one.release(&old).await;
        }
        let early = match is_taken {
            true => Some(two.own(&old.at, LONG).await),
            false => None,
        };
        let saved = one.store.commit(begun, &old, &chunk()).await;
        let there = db.rows().await.contains(&row);
        assert!(is_true(&saved, there), "{what}: it was told {saved:?}");
        assert!(!(there && is_taken), "{what}: the part has another owner");
        let mut new = match early {
            Some(new) => new,
            None => two.own(&old.at, LONG).await,
        };
        assert_eq!(new.seq, i64::from(there), "{what}");
        two.save(&mut new, number(), chunk()).await;
    }
}

/// Whoever takes a part while its old owner is committing knows whether that worked.
pub async fn r12_a_commit_under_way_is_seen_by_the_next_owner<D: Remote>(db: &D) {
    // The transaction begins just before the lease runs out, and may last as long as a lease. So one
    // commit arrives in time, and one too late. Each can be that of the last chunk.
    let cases = [(4, false), (15, false), (4, true), (15, true)];
    let cases = cases.map(async |(held, last)| {
        let (store, line) = db.remote().await;
        let key = format!("{held} {last}");
        let (far, near) = (Start::by(db, store, &key).await, Start::new(db, &key).await);
        let old = far.own_step("step", LEASE).await;
        sleep(LEASE * 9 / 10).await;
        let row = number();
        let begun = far.begin(&old, row).await.expect("no transaction");
        line.hold();
        let save = Save {
            position: Some(json!("there")),
            done: last,
            ..chunk()
        };
        let commit = far.store.commit(begun, &old, &save);
        let take = async {
            sleep(LEASE / 10).await;
            loop {
                match near.look(&old.at).await {
                    Take::Wait => sleep(Duration::from_millis(5)).await,
                    taken => return taken,
                }
            }
        };
        let go = async {
            sleep(LEASE * held / 10).await;
            line.go();
        };
        let ((saved, taken), ()) = join(join(commit, take), go).await;
        let there = db.rows().await.contains(&row);
        assert!(
            there || saved.is_err(),
            "the old owner was told that its chunk is saved"
        );
        match taken {
            Take::Done(_) if there && last => {}
            Take::Part(mut new) if !(there && last) => {
                let position = there.then(|| json!("there"));
                assert_eq!(
                    (new.seq, &new.position),
                    (i64::from(there), &position),
                    "the next owner does not know of the last chunk"
                );
                near.save(&mut new, number(), chunk()).await;
            }
            other => panic!("the last chunk is there: {there}, but `take` says {other:?}"),
        }
        assert_eq!(
            db.rows().await.contains(&row),
            there,
            "a chunk was saved too late"
        );
    });
    join_all(cases).await;
}

/// The last commit of an owner whose lease has run out can come while the part is being taken.
pub async fn r12_a_part_that_is_done_is_not_given_away<D: Remote>(db: &D) {
    let (store, near_line) = db.remote().await;
    let near = Start::by(db, store, "key").await;
    let (store, far_line) = db.remote().await;
    let far = Start::by(db, store, "key").await;
    let late = (0..12).map(async |step: i32| near.own_step(&step.to_string(), SHORT).await);
    let late = join_all(late).await;
    run_out(&late[0]).await;
    // If `take` asks the database more than once, the commit can come in between. And if the owner has to say
    // more after its commit, the part can be taken before that.
    near_line.delay(Duration::from_millis(10));
    far_line.delay(Duration::from_millis(10));
    for (i, claim) in (0..).zip(&late) {
        let row = number();
        let commit = async {
            sleep(Duration::from_millis(5 * i)).await;
            near.try_save(claim, row, &done()).await
        };
        let (taken, saved) = join(far.look(&claim.at), commit).await;
        let there = db.rows().await.contains(&row);
        assert!(is_true(&saved, there), "the old owner was told {saved:?}");
        if there {
            // It may not have heard of that, and ask (R18).
            let settled = near.settle(claim, 1).await;
            assert_eq!(settled, Settled::Saved, "the last owner of a part");
        }
        assert_eq!(
            matches!(taken, Take::Part(_)),
            !there,
            "the part is done: {there}, but `take` says {taken:?}"
        );
    }
}

/// The rows of the user and the state of the part are saved together or not at all.
pub async fn r16_rows_and_state_are_saved_together<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let mut claim = start.own_step("step", LONG).await;
    let undone = start.begin(&claim, 1).await.expect("no transaction");
    start.store.rollback(undone).await;
    let dropped = start.begin(&claim, 1).await.expect("no transaction");
    drop(dropped);
    let wrong = Save {
        seq: 5,
        position: Some(json!(5)),
        ..chunk()
    };
    let refused = start.try_save(&claim, 1, &wrong).await;
    assert!(refused.is_err(), "save 5 came first");
    assert_eq!(
        db.rows().await,
        [0; 0],
        "rows of a transaction that was undone"
    );
    assert_eq!(start.reread(&claim).await.seq, 0, "a save that was undone");

    let begun = start.begin(&claim, 2).await.expect("no transaction");
    assert_eq!(
        db.rows().await,
        [0; 0],
        "rows can be seen before the commit"
    );
    start.store.rollback(begun).await;
    let mut other = start.own_step("other", LONG).await;
    start.save(&mut claim, 3, chunk()).await;
    start.save(&mut other, 4, chunk()).await;
    assert_eq!(db.rows().await, [3, 4]);
    assert_eq!(start.reread(&claim).await.seq, 1);
}

/// `None` leaves what is there, except for the note about items on their way out. Counts add up.
pub async fn r16_every_field_of_a_save_comes_back<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let mut claim = start.own_step("step", LONG).await;
    let all = Save {
        position: Some(nasty()),
        source: Some(json!({ "of": nasty() })),
        settings: Some(json!({ "how": nasty() })),
        sending: Some(json!({ "maybe": [nasty()] })),
        counts: counts(1, 20, 300, 4_000),
        ..chunk()
    };
    start.save(&mut claim, 1, all.clone()).await;
    let mut stored = start.reread(&claim).await;
    let expected = Claim {
        position: all.position,
        source: all.source,
        settings: all.settings,
        sending: all.sending,
        counts: all.counts,
        ..claim.clone()
    };
    assert_eq!(stored, expected, "after a save with every field");
    let position = stored.position.clone().unwrap_or_default();
    assert_same(&position, &nasty(), "the position");

    let few = Save {
        counts: counts(1, 0, 1, 0),
        ..chunk()
    };
    start.save(&mut stored, 2, few).await;
    let left = Claim {
        sending: None,
        counts: counts(2, 20, 301, 4_000),
        seq: 2,
        saves: 2,
        ..expected
    };
    assert_eq!(
        start.reread(&stored).await,
        left,
        "after a save with nothing but counts"
    );

    let nothing = Some(Value::Null);
    let null = Save {
        position: nothing.clone(),
        sending: nothing.clone(),
        ..chunk()
    };
    start.save(&mut stored, 3, null).await;
    let found = start.reread(&stored).await;
    assert_eq!(
        (found.position, found.sending, found.source, found.settings),
        (nothing.clone(), nothing, left.source, left.settings),
        "a position can be null, which is not the same as none"
    );
    let last = Save {
        output: Some(nasty()),
        counts: counts(0, 0, 0, 1),
        ..done()
    };
    start.save(&mut stored, 4, last).await;
    let Take::Done(done) = start.look(&claim.at).await else {
        panic!("the only part is done");
    };
    assert_same(&done.output, &nasty(), "the result of the step");
    assert_eq!(done.counts, counts(2, 20, 301, 4_001));
    let lost = start.beat(&[(claim.owner, LONG)]).await;
    assert_eq!(
        lost,
        BTreeSet::from([claim.owner]),
        "a part that is done has no lease"
    );
}

/// Items that were set aside are recorded in the transaction of their chunk, and only then.
pub async fn r16_rejects_are_saved_with_their_chunk<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let mut claim = start.own_step("step", LONG).await;
    let reason = "\u{d55c}".repeat(4_000);
    let reject = |kind, position, reason: &str, item: Option<&str>| Reject {
        position,
        kind,
        reason: reason.into(),
        item: item.map(Into::into),
    };
    let rejects = vec![
        reject(
            "read",
            json!(1),
            "$no 'number'",
            Some("1;$x;'y';\"z\"\r\n\t\\"),
        ),
        reject("work", nasty(), &reason, Some(&reason)),
        reject("write", json!(null), "", Some("")),
        reject("doubt", json!([4]), "\"\\", None),
    ];
    let save = Save {
        rejects: rejects.clone(),
        ..chunk()
    };
    let wrong = Save {
        seq: 2,
        ..save.clone()
    };
    let refused = start.try_save(&claim, 1, &wrong).await;
    assert!(refused.is_err());
    let none = db.table("reject").await.is_empty();
    assert!(none, "there are rejects of a chunk that was refused");

    start.save(&mut claim, 1, save).await;
    let found = db.table("reject").await;
    assert_eq!(found.len(), rejects.len(), "every item is recorded once");
    for reject in rejects {
        let row = found.iter().find(|row| row["kind"] == reject.kind);
        let row = row.unwrap_or_else(|| panic!("no reject of the kind {}", reject.kind));
        let position = match &row["position"] {
            Value::String(text) => serde_json::from_str(text).expect("the position is JSON"),
            position => position.clone(),
        };
        assert_eq!(
            (&position, &row["reason"]),
            (&reject.position, &json!(reject.reason))
        );
        assert_eq!((&row["step"], &row["part"]), (&json!("step"), &json!(0)));
        assert_eq!(row["item"], json!(reject.item), "{}", reject.kind);
    }
}

/// An owner loses its part while it splits a step inside of it, and the next one finishes the part.
/// If the step comes in after that, it does not keep the run from its end.
pub async fn r4_a_split_that_is_too_slow_does_not_keep_the_run_open<D: Remote>(db: &D) {
    let near = db.process().await;
    let (far, line) = db.remote().await;
    line.delay(SHORT * 2);
    let runs = (1..=16).map(async |run: u32| {
        let start = async || Start::by(db, near.clone(), &run.to_string()).await;
        let (old, new) = (start().await, start().await);
        let files = new.split("files", 1).await;
        let around = old.own(&files, SHORT * run).await;
        let (rows, inputs) = (old.at("files[0] > rows"), [json!(1)]);
        let split = far.split(&rows, old.id, &inputs, Some(&around), &[], &[]);
        let next = async {
            run_out(&around).await;
            let claim = new.own(&files, LONG).await;
            let save = Save {
                inside: Some(Inside {
                    within: "files[0] > ".into(),
                    begun: vec![],
                }),
                ..done()
            };
            let mut saved = new.insist_to_save(&claim, number(), &save).await;
            if let Err(CommitError::Undone(_)) = &saved {
                let mut inside = new.own(&rows, LONG).await;
                new.save(&mut inside, number(), done()).await;
                saved = new.insist_to_save(&claim, number(), &save).await;
            }
            saved.expect("the part cannot be finished");
        };
        let _ = join(split, next).await;
        let left = new.finish(&Ending::Completed(Value::Null)).await;
        let wrong = || format!("the old lease was {:?}: {left:?} not done", around.lease);
        (!left.is_empty()).then(wrong)
    });
    let wrong = join_all(runs).await;
    assert_none(wrong.into_iter().flatten().collect());
}

/// If the user ended the transaction, nothing of the engine is saved, and it says so.
pub async fn r20_a_transaction_that_the_user_ended_is_noticed<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let mut claim = start.own_step("step", LONG).await;
    for (row, commit) in [(1, true), (2, false)] {
        let mut begun = start.begin(&claim, row).await.expect("no transaction");
        db.end(&mut begun, commit).await;
        let answer = start.store.commit(begun, &claim, &done()).await;
        assert!(
            matches!(answer, Err(CommitError::Ended)),
            "the user has ended the transaction (commit: {commit}), but the answer is {answer:?}"
        );
        assert_eq!(
            start.reread(&claim).await.seq,
            0,
            "something was saved outside of it"
        );
    }
    assert_eq!(
        db.rows().await,
        [1],
        "only what the user committed is there"
    );
    start.save(&mut claim, 3, done()).await;
}

/// `check` notices it as well, so that no item is blamed for what comes after that.
pub async fn r20_check_notices_a_transaction_that_the_user_ended<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let claim = start.own_step("step", LONG).await;
    for (row, commit) in [(1, true), (2, false)] {
        let mut begun = start.begin(&claim, row).await.expect("no transaction");
        let checked = start.store.check(&mut begun, &claim).await;
        checked.expect("it is the transaction that was begun");
        db.end(&mut begun, commit).await;
        let checked = start.store.check(&mut begun, &claim).await;
        assert!(
            matches!(checked, Err(CommitError::Ended)),
            "the user has ended the transaction (commit: {commit}), but the answer is {checked:?}"
        );
        start.store.rollback(begun).await;
    }
}

/// What the user has committed stays, whoever has the part by now. So it counts more than that the part is lost.
pub async fn r20_such_a_transaction_is_noticed_even_if_the_part_has_another_owner<D: Database>(
    db: &D,
) {
    let start = Start::new(db, "key").await;
    let at = start.split("step", 1).await;
    for (row, call) in [(1, "check"), (2, "commit")] {
        let claim = start.own(&at, LEASE).await;
        let mut begun = start.begin(&claim, row).await.expect("no transaction");
        db.end(&mut begun, true).await;
        run_out(&claim).await;
        let next = start.own(&at, LONG).await;
        let answer = match call {
            "check" => start.store.check(&mut begun, &claim).await,
            _ => start.store.commit(begun, &claim, &chunk()).await,
        };
        assert!(
            matches!(answer, Err(CommitError::Ended)),
            "`{call}` says {answer:?}"
        );
        start.release(&next).await;
    }
}

/// A constraint that is checked at the end is found by `check`, and refuses the commit.
pub async fn r21_a_constraint_at_the_end_blames_the_data<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let claim = start.own_step("step", LONG).await;
    let broken = async || {
        let mut begun = start.begin(&claim, 1).await.expect("no transaction");
        let late = db.put_late(&mut begun).await;
        let late = late.expect("the constraint was checked before the end");
        (begun, late)
    };
    let (mut begun, late) = broken().await;
    let checked = start.store.check(&mut begun, &claim).await;
    start.store.rollback(begun).await;
    if !late {
        // This database checks everything at once.
        return checked.expect("there is nothing to complain about");
    }
    let Err(CommitError::Refused(error)) = checked else {
        panic!("`check` has not found the broken constraint: {checked:?}");
    };
    assert_eq!(start.store.cause(&*error), Some(Cause::Data), "{error}");

    let (begun, _) = broken().await;
    match start.store.commit(begun, &claim, &done()).await {
        Err(CommitError::Refused(e)) => {
            assert_eq!(start.store.cause(&*e), Some(Cause::Data), "{e}")
        }
        other => panic!("the constraint is broken, but the answer is {other:?}"),
    }
    assert_eq!(db.rows().await, [0; 0], "rows of a chunk that was refused");
    assert_eq!(start.reread(&claim).await.seq, 0);
}

/// What another owner has written can be why a function fails, and a failover can take back both. So `check` tells whoever
/// has lost its part, also after an error.
pub async fn r21_check_notices_that_the_part_has_another_owner<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    for (step, fails) in [("one", false), ("other", true)] {
        let claim = start.own_step(step, LEASE).await;
        let mut begun = start.begin(&claim, 1).await.expect("no transaction");
        let checked = start.store.check(&mut begun, &claim).await;
        checked.expect("the part belongs to it");
        // The database ends a transaction that is silent for as long as a lease.
        sleep(LEASE / 2).await;
        let put = db.put(&mut begun, 2).await;
        put.expect("the transaction has not come to its end");
        sleep(LEASE / 2 + Duration::from_millis(50)).await;
        start.own(&claim.at, LONG).await;
        if fails {
            let twice = db.put(&mut begun, 1).await;
            twice.expect_err("the number is there already");
        }
        let checked = start.store.check(&mut begun, &claim).await;
        assert!(
            matches!(checked, Err(CommitError::NotOwner)),
            "the part has another owner (after an error: {fails}), but the answer is {checked:?}"
        );
        start.store.rollback(begun).await;
    }
}

/// What was done since the savepoint is gone, also after an error, and however often somebody goes back. What was done before that stays. So
/// the transaction is as good as any other after that. A database without savepoints says that it has none.
pub async fn r21_a_transaction_goes_back_to_its_savepoint<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let mut claim = start.own_step("step", LONG).await;
    start.save(&mut claim, 1, chunk()).await;
    let store = &start.store;
    if !store.has_savepoints() {
        let mut tx = store.begin(&claim).await.expect("no transaction");
        let answers = [
            store.savepoint(&mut tx).await,
            store.back_to_savepoint(&mut tx, &claim).await,
        ];
        let is_refused = |answer: &_| matches!(answer, Err(CommitError::Refused(_)));
        assert!(answers.iter().all(is_refused), "{answers:?}");
        return store.rollback(tx).await;
    }
    for first in [10, 20] {
        let put = async |tx: &mut Tx<D>, row: i64| {
            let put = db.put(tx, first + row).await;
            put.unwrap_or_else(|e| panic!("the row {} cannot be written: {e}", first + row));
        };
        // The savepoint is there from the beginning, or comes later and takes the place of that one.
        let mut tx = match first {
            10 => store.begin(&claim).await.expect("no transaction"),
            _ => {
                let begun = store.begin_with_savepoint(&claim).await;
                let mut tx = begun.expect("no transaction with a savepoint");
                put(&mut tx, 1).await;
                let back = store.back_to_savepoint(&mut tx, &claim).await;
                back.expect("it cannot go back to its beginning");
                tx
            }
        };
        put(&mut tx, 1).await;
        let set = store.savepoint(&mut tx).await;
        set.expect("the savepoint cannot be set");
        for time in 1..=3 {
            put(&mut tx, 2).await;
            let twice = db.put(&mut tx, 1).await;
            twice.expect_err("there cannot be two rows with the same number");
            let back = store.back_to_savepoint(&mut tx, &claim).await;
            back.unwrap_or_else(|e| panic!("it cannot go back for the time number {time}: {e:?}"));
        }
        put(&mut tx, 3).await;
        let moved = store.savepoint(&mut tx).await;
        moved.expect("the savepoint cannot be set once more");
        put(&mut tx, 4).await;
        let back = store.back_to_savepoint(&mut tx, &claim).await;
        back.expect("it cannot go back to the second savepoint");
        let save = Save {
            seq: claim.seq + 1,
            ..chunk()
        };
        let saved = store.commit(tx, &claim, &save).await;
        saved.expect("the transaction cannot be committed after all that");
        claim.seq += 1;
    }
    assert_eq!(db.rows().await, [1, 11, 13, 21, 23]);
    assert_eq!(start.reread(&claim).await.seq, 3);

    // It is no save either: with the transaction all of it goes away.
    for is_dropped in [false, true] {
        let begun = store.begin_with_savepoint(&claim).await;
        let mut tx = begun.expect("no transaction with a savepoint");
        db.put(&mut tx, 31).await.expect("the row is not there");
        let set = store.savepoint(&mut tx).await;
        set.expect("the savepoint cannot be set");
        match is_dropped {
            true => drop(tx),
            false => store.rollback(tx).await,
        }
    }
    start.save(&mut claim, 41, chunk()).await;
    assert_eq!(db.rows().await, [1, 11, 13, 21, 23, 41]);
}

/// A function has failed when the engine goes back, and what another owner has written can be why. So this tells whoever has lost its part, as
/// `check` does.
pub async fn r21_going_back_notices_that_the_part_has_another_owner<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let store = &start.store;
    if !store.has_savepoints() {
        return;
    }
    let claim = start.own_step("step", LEASE).await;
    let begun = store.begin_with_savepoint(&claim).await;
    let mut tx = begun.expect("no transaction with a savepoint");
    let back = store.back_to_savepoint(&mut tx, &claim).await;
    back.expect("the part belongs to it");
    // The database ends a transaction that is silent for as long as a lease.
    sleep(LEASE / 2).await;
    let put = db.put(&mut tx, 1).await;
    put.expect("the transaction has not come to its end");
    sleep(LEASE / 2 + Duration::from_millis(50)).await;
    start.own(&claim.at, LONG).await;
    let back = store.back_to_savepoint(&mut tx, &claim).await;
    assert!(
        matches!(back, Err(CommitError::NotOwner)),
        "the part has another owner, but the answer is {back:?}"
    );
    store.rollback(tx).await;
    assert_eq!(db.rows().await, [0; 0]);
}

/// What the user has committed stays, and a savepoint ends with its transaction. So nobody goes back to one that is gone, also if the part
/// has another owner by now.
pub async fn r20_such_a_transaction_does_not_go_back_to_a_savepoint<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let store = &start.store;
    if !store.has_savepoints() {
        return;
    }
    let at = start.split("step", 1).await;
    let cases = [(1, true, false), (2, false, false), (3, true, true)];
    for (row, commit, is_lost) in cases {
        let claim = start.own(&at, LEASE).await;
        let begun = store.begin_with_savepoint(&claim).await;
        let mut tx = begun.expect("no transaction with a savepoint");
        let put = db.put(&mut tx, row).await;
        put.expect("the row is not there");
        db.end(&mut tx, commit).await;
        let next = match is_lost {
            true => {
                run_out(&claim).await;
                start.own(&at, LONG).await
            }
            false => claim.clone(),
        };
        let back = store.back_to_savepoint(&mut tx, &claim).await;
        assert!(
            matches!(back, Err(CommitError::Ended)),
            "the user has ended the transaction (commit: {commit}, lost: {is_lost}), but the answer is {back:?}"
        );
        store.rollback(tx).await;
        start.release(&next).await;
    }
    assert_eq!(
        db.rows().await,
        [1, 3],
        "only what the user committed is there"
    );
}

/// If a statement of the user failed and the user went on, the chunk is refused. No item is to
/// blame, because nobody knows which one it was. A database in which only the statement is undone saves everything else.
pub async fn r21_an_error_that_was_swallowed_is_no_success<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let mut claim = start.own_step("step", LONG).await;
    start.save(&mut claim, 1, chunk()).await;
    let mut begun = start.begin(&claim, 2).await.expect("no transaction");
    let twice = db.put(&mut begun, 1).await;
    let twice = twice.expect_err("there cannot be two rows with the same number");
    assert_eq!(start.store.cause(&*twice), Some(Cause::Data), "{twice}");
    let save = Save { seq: 2, ..chunk() };
    let saved = start.store.commit(begun, &claim, &save).await;
    if !db.an_error_ends_the_transaction() {
        saved.expect("the transaction goes on");
        assert_eq!(db.rows().await, [1, 2], "only the statement is undone");
        assert_eq!(start.reread(&claim).await.seq, 2);
        return;
    }
    match saved {
        Err(CommitError::Refused(e)) => {
            let cause = start.store.cause(&*e);
            let cause = cause.expect("the database has refused it");
            assert_ne!(cause, Cause::Data, "{e}");
        }
        other => panic!("a statement in the transaction failed, but the answer is {other:?}"),
    }
    assert_eq!(db.rows().await, [1], "half of a chunk was saved");
    assert_eq!(start.reread(&claim).await.seq, 1);
    start.save(&mut claim, 3, chunk()).await;
}

// ---------------------------------------------------------------- commits without an answer

/// `settle` comes back when the outcome is certain, and tells it.
pub async fn r18_settle_waits_for_a_commit_under_way<D: Remote>(db: &D) {
    let cases = [true, false].map(async |commits| {
        let (store, line) = db.remote().await;
        let key = commits.to_string();
        let (far, near) = (Start::by(db, store, &key).await, Start::new(db, &key).await);
        let (claim, row) = (far.own_step("step", LEASE * 2).await, number());
        let begun = far.begin(&claim, row).await.expect("no transaction");
        line.hold();
        let save = chunk();
        let commit = far.store.commit(begun, &claim, &save);
        let settle = async {
            sleep(SHORT).await;
            let settled = near.settle(&claim, 1).await;
            (settled, db.rows().await.contains(&row))
        };
        let end = async {
            sleep(SHORT * 4).await;
            if commits { line.go() } else { line.cut() }
        };
        let ((_, (settled, then)), ()) = join(join(commit, settle), end).await;
        sleep(SHORT).await;
        let there = db.rows().await.contains(&row);
        assert_eq!(
            then, there,
            "`settle` came back before the transaction had ended"
        );
        let expected = if there {
            Settled::Saved
        } else {
            Settled::NotSaved
        };
        assert_eq!(settled, expected, "the rows are there: {there}");
        assert_eq!(near.settle(&claim, 1).await, expected, "a second answer");
    });
    join_all(cases).await;
}

/// `settle` tells apart that the save is there, that it is not, and that the part has another
/// owner or got lost.
pub async fn r18_settle_knows_the_owner<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let at = start.split("step", 1).await;
    let mut old = start.own(&at, LEASE).await;
    assert_eq!(start.settle(&old, 1).await, Settled::NotSaved);
    start.save(&mut old, 1, chunk()).await;
    let answers = [start.settle(&old, 1).await, start.settle(&old, 2).await];
    assert_eq!(answers, [Settled::Saved, Settled::NotSaved]);
    run_out(&old).await;
    let mut new = start.own(&at, LONG).await;
    let answers = [start.settle(&old, 1).await, start.settle(&old, 2).await];
    assert_eq!(
        answers,
        [Settled::NotOwner; 2],
        "the part has another owner"
    );
    start.save(&mut new, 2, done()).await;
    assert_eq!(
        start.settle(&new, 2).await,
        Settled::Saved,
        "the last save of a part"
    );
    let gone = Claim::new(start.at("gone"), 0, new.owner);
    assert_eq!(start.settle(&gone, 1).await, Settled::NotOwner);
}

/// Another process can look up what became of a commit while the owner is at work.
pub async fn r18_settle_takes_nothing_from_the_owner<D: Database>(db: &D) {
    let (start, other) = (Start::new(db, "key").await, Start::new(db, "key").await);
    let mut claim = start.own_step("step", LONG).await;
    start.save(&mut claim, 1, chunk()).await;
    assert_eq!(other.settle(&claim, 1).await, Settled::Saved);
    start.save(&mut claim, 2, done()).await;
}

/// Where a call was cut off.
#[derive(Debug, Clone, Copy)]
struct Cut {
    /// How many requests came through.
    after: usize,
    /// What became of the next one.
    end: End,
}

const DIED: &[End] = &[End::Lost, End::Unanswered];

/// Makes a call over a line that ends at one request after another, each time in a run of its own.
/// `after` gets the same start with other connections, and what the call answered. It returns what
/// is wrong.
async fn cut_off<D: Remote, T, A>(
    db: &D,
    ends: &[End],
    before: impl AsyncFn(&Start<'_, D>) -> T,
    call: impl AsyncFn(&Start<'_, D>, &T) -> A,
    after: impl AsyncFn(&Start<'_, D>, T, Option<A>, Cut) -> Option<String>,
) {
    let near = db.process().await;
    // Four at a time, which is fast enough and needs few connections.
    let requests = 4 / ends.len();
    for first in (0..).step_by(requests) {
        let cuts = (first..first + requests)
            .flat_map(|after| ends.iter().map(move |end| Cut { after, end: *end }));
        let calls = cuts.map(async |cut| {
            let (store, line) = db.remote().await;
            let far = Start::by(db, store, &format!("{cut:?} {}", number())).await;
            let things = before(&far).await;
            line.end_after(cut.after, cut.end);
            let answer = tokio::select! {
                answer = timeout(PATIENCE, call(&far, &things)) => answer.ok(),
                () = line.frozen() => None,
            };
            let has_ended = line.has_ended();
            if cut.end != End::Frozen {
                line.cut();
            }
            let near = Start {
                store: near.clone(),
                ..far
            };
            (has_ended, after(&near, things, answer, cut).await)
        });
        let (ended, wrong): (Vec<_>, Vec<_>) = join_all(calls).await.into_iter().unzip();
        assert_none(wrong.into_iter().flatten().collect());
        if ended.contains(&false) {
            return; // The call has fewer requests, so it was cut off at each of them.
        }
    }
}

/// Whether an owner was told the truth about its chunk. It can be told that this is not known: whoever
/// takes its part may end its session, also while it waits for the answer to its commit.
fn is_true(saved: &Result<(), CommitError>, there: bool) -> bool {
    match saved {
        Ok(()) => there,
        Err(CommitError::Unknown(_)) => true,
        Err(_) => !there,
    }
}

fn assert_none(wrong: Vec<String>) {
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Wherever a commit loses its connection, it does not say anything wrong, and `settle` finds out.
pub async fn r18_a_commit_that_was_cut_off_is_settled<D: Remote>(db: &D) {
    let save = Save {
        output: Some(json!("the result")),
        rejects: vec![Reject {
            position: json!(1),
            kind: "read",
            reason: "bad".into(),
            item: None,
        }],
        ..done()
    };
    let commit = async |far: &Start<'_, D>, (claim, row): &(Claim, i64)| {
        far.try_save(claim, *row, &save).await
    };
    type Answer = Option<Result<(), CommitError>>;
    let settle = async |near: &Start<'_, D>, (claim, row): (Claim, i64), answer: Answer, cut| {
        let settled = near.settle(&claim, 1).await;
        let there = db.rows().await.contains(&row);
        let expected = if there {
            Settled::Saved
        } else {
            Settled::NotSaved
        };
        assert_eq!(
            settled, expected,
            "{cut:?}: the rows are there: {there}, `commit` said {answer:?}"
        );
        let rejects = db.table("reject").await;
        let noted = rejects.iter().any(|row| row["run"] == near.run);
        assert_eq!(
            noted, there,
            "{cut:?}: the rejects do not belong to the chunk"
        );
        let is_true = answer.as_ref().is_none_or(|saved| is_true(saved, there));
        assert!(
            is_true,
            "{cut:?}: the rows are there: {there}, `commit` said {answer:?}"
        );
        let found = near.take(&claim.at, claim.owner, LONG, &[]).await;
        match found {
            Take::Done(done) if there => assert_eq!(done.output, json!("the result")),
            Take::Part(claim) if !there => assert_eq!(claim.seq, 0),
            other => panic!("{cut:?}: the rows are there: {there}, but `take` says {other:?}"),
        }
        None
    };
    let own = async |far: &Start<'_, D>| (far.own_step("step", LONG).await, number());
    cut_off(db, DIED, own, commit, settle).await;
}

/// Wherever a split was cut off, the next process finds all of it or nothing.
pub async fn r10_a_split_that_was_cut_off_is_whole_or_not_there<D: Remote>(db: &D) {
    let split = async |far: &Start<'_, D>, _: &()| {
        let inputs = ["a", "b", "c"].map(Value::from);
        far.store
            .split(&far.at("step"), far.id, &inputs, None, &[], &[])
            .await
            .is_ok()
    };
    let look = async |dead: &Start<'_, D>, (), split: Option<bool>, cut| {
        let near = Start::by(db, dead.store.clone(), &dead.key).await;
        let at = near.at("step");
        let unfinished: Vec<_> = near.unfinished("").await;
        let mut found = vec![];
        let end = loop {
            match near.look(&at).await {
                Take::Part(claim) => found.push(claim.input),
                end => break end,
            }
        };
        if end == Take::NotSplit {
            assert_eq!(
                split,
                Some(false),
                "{cut:?}: `split` said that it is stored"
            );
            assert_eq!(unfinished, [], "{cut:?}: a step that was not split");
            return None;
        }
        assert_eq!(end, Take::Wait, "{cut:?}");
        assert_eq!(found, ["a", "b", "c"], "{cut:?}: half of a split was left");
        assert_eq!(unfinished.len(), 1, "{cut:?}: the step is not done");
        None
    };
    cut_off(db, DIED, async |_: &Start<'_, D>| (), split, look).await;
}

/// The engine gives every call the time of a lease. If the parts cannot be stored in that time, each
/// call has to go on where the last one was cut off, or all of them would end at the same place.
pub async fn r10_a_split_that_takes_longer_than_a_lease_comes_to_its_end<D: Remote>(db: &D) {
    let (store, line) = db.remote().await;
    let start = Start::by(db, store, "key").await;
    let (at, inputs) = (start.at("step"), vec![Value::Null; 10_000]);
    line.delay(SHORT / 5);
    for _ in 0..20 {
        let take = start.store.take(&at, start.id, number(), LONG, &[], &[]);
        match timeout(LEASE, take).await {
            Ok(Ok(Take::Part(_))) => return,
            Ok(Ok(Take::NotSplit)) => {
                let split = start.store.split(&at, start.id, &inputs, None, &[], &[]);
                let _ = timeout(LEASE, split).await;
            }
            _ => {}
        }
    }
    panic!("the parts are not there, no matter how often it is tried");
}

/// Wherever `take` was cut off, the same owner number gets one part, and the others get the rest.
pub async fn r11_a_take_that_was_cut_off_loses_no_part<D: Remote>(db: &D) {
    let split = async |far: &Start<'_, D>| (far.split("step", 2).await, number());
    let take = async |far: &Start<'_, D>, (at, owner): &(StepId, i64)| {
        let _ = far.store.take(at, far.id, *owner, LONG, &[], &[]).await;
    };
    let again = async |near: &Start<'_, D>, (at, owner): (StepId, i64), _, cut| {
        let Take::Part(mut first) = near.take(&at, owner, LONG, &[]).await else {
            panic!("{cut:?}: the owner has to get its part");
        };
        assert_eq!(
            (first.seq, first.again),
            (0, false),
            "{cut:?}: nobody else had it"
        );
        let Take::Part(second) = near.look(&at).await else {
            panic!("{cut:?}: one part got lost");
        };
        assert_ne!(first.part, second.part, "{cut:?}");
        assert_eq!(near.look(&at).await, Take::Wait, "{cut:?}");
        near.save(&mut first, number(), chunk()).await;
        None
    };
    cut_off(db, DIED, split, take, again).await;
}

/// All other calls can be made twice, also at the same time, and come to the same end.
pub async fn r19_a_call_can_be_made_twice<D: Database>(db: &D) {
    let calls = [
        "open", "stop", "finish", "complete", "split", "release", "beat", "abandon", "unblock",
    ];
    join_all(calls.map(|name| twice(db, name))).await;
}

/// The same wherever the first one was cut off.
pub async fn r19_a_call_can_be_made_again_wherever_it_was_cut_off<D: Remote>(db: &D) {
    let calls = ["open", "stop", "release", "beat", "abandon", "unblock"];
    join_all(calls.map(|name| again_after_a_cut(db, name, DIED))).await;
}

/// A function is cut off when its transaction is [`gone`](Store::gone). One that is there is not, however long the
/// function takes. If the function has ended it itself, the store says so later (R20).
pub async fn r15_a_transaction_that_is_there_is_not_gone<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let claim = start.own_step("step", LEASE).await;
    let mut tx = start.begin(&claim, 1).await.expect("no transaction");
    let gone = start.store.gone(&tx);
    let work = async {
        for row in 2..=7 {
            sleep(LEASE / 3).await;
            let put = db.put(&mut tx, row).await;
            put.expect("the transaction has ended");
        }
        db.end(&mut tx, true).await;
        sleep(LEASE).await;
    };
    tokio::select! {
        why = gone => panic!("a transaction that is there is said to be gone: {why}"),
        () = work => {}
    }
}

/// A function that does not let go of its thread is still in its transaction when the part is given back or the start ends.
/// The next owner does not wait for it for longer than a lease either.
pub async fn r15_a_transaction_that_was_left_open_is_in_nobodys_way<D: Database>(db: &D) {
    for (row, end) in [(1, "release"), (2, "finish")] {
        let (left, next) = (Start::new(db, end).await, Start::new(db, end).await);
        let old = left.own_step("step", LEASE).await;
        let begun = left.begin(&old, row).await.expect("no transaction");
        match end {
            "release" => left.release(&old).await,
            _ => {
                let ended = left.finish_after(&[], &Ending::Stopped(None)).await;
                assert_eq!(ended.expect("the start cannot end"), [""; 0]);
            }
        }
        let mut new = next.own(&old.at, LONG).await;
        let save = timeout(LEASE * 3, next.save(&mut new, row, chunk())).await;
        save.unwrap_or_else(|_| {
            panic!("after `{end}` the next owner waits for a transaction that was left open")
        });
        let answer = left.store.commit(begun, &old, &chunk()).await;
        assert!(answer.is_err(), "after `{end}` two owners have saved");
    }
    assert_eq!(db.rows().await, [1, 2]);
}

/// The same for calls that a store may need a transaction for. What a dead process has left open
/// must not hold up the next one for longer than ten seconds.
pub async fn r15_a_process_that_died_is_in_nobodys_way<D: Remote>(db: &D) {
    let calls = ["finish", "complete", "split"];
    join_all(calls.map(|name| again_after_a_cut(db, name, DIED))).await;
}

/// A call about a savepoint has no answer yet when nobody waits for it any more. The connection still has the transaction, so it is not for
/// anybody else.
pub async fn r15_a_transaction_that_was_cut_off_while_it_goes_back_is_not_used_again<D: Remote>(
    db: &D,
) {
    let (store, line) = db.remote().await;
    if !store.has_savepoints() {
        return;
    }
    let start = Start::by(db, store, "key").await;
    let mut claim = start.own_step("step", LONG).await;
    for (row, goes_back) in [(1, true), (2, false)] {
        let begun = start.store.begin_with_savepoint(&claim).await;
        let mut tx = begun.expect("no transaction with a savepoint");
        let put = db.put(&mut tx, row).await;
        put.expect("the row is not there");
        line.silence();
        let call = async {
            match goes_back {
                true => start.store.back_to_savepoint(&mut tx, &claim).await,
                false => start.store.savepoint(&mut tx).await,
            }
        };
        let cut_off = timeout(SHORT, call).await;
        cut_off.expect_err("there is an answer although the line is silent");
        drop(tx);
        // What was on its way arrives.
        line.go();
        for next in [10 * row, 10 * row + 1] {
            start.save(&mut claim, next, chunk()).await;
        }
    }
    assert_eq!(db.rows().await, [10, 11, 20, 21]);
}

/// The same if the process is frozen. It keeps its connections, and what it has locked.
pub async fn r15_a_process_that_is_frozen_is_in_nobodys_way<D: Remote>(db: &D) {
    let ends: &[&str] = &["finish", "complete", "split", "abandon", "unblock"];
    let others: &[&str] = &["open", "stop", "release", "beat"];
    // Not all at once, because every line has connections of its own.
    for calls in [ends, others] {
        let again = calls
            .iter()
            .map(|name| again_after_a_cut(db, name, &[End::Frozen]));
        join_all(again).await;
    }
}

/// Whoever calls `again` twice, because the first answer did not come, has one new round. The second
/// call may say that the run is open.
pub async fn r5_a_run_is_begun_anew_once<D: Database>(db: &D) {
    twice(db, "again").await;
}

/// Wherever the program of an operator died that gave a run up: if the run can be begun anew, the
/// owners of the old round cannot save any more.
pub async fn r5_a_run_that_was_begun_anew_has_no_old_owners<D: Remote>(db: &D) {
    // They have nothing to do with that program, and know nothing of all this.
    let at_work = db.process().await;
    let own = async |far: &Start<'_, D>| {
        let old = Start::by(db, at_work.clone(), &far.key).await;
        let claim = old.own_step("step", LONG).await;
        (old, claim)
    };
    let abandon = async |far: &Start<'_, D>, _: &(Start<'_, D>, Claim)| {
        let _ = far.store.abandon(JOB, &far.key).await;
    };
    let save = async |near: &Start<'_, D>, (old, claim): (Start<'_, D>, Claim), _, cut| {
        let again = async || Ok(near.store.again(JOB, &near.key).await?);
        let is_anew = insist(&near.store, again).await.is_ok();
        let saved = old.insist_to_save(&claim, number(), &chunk()).await;
        let wrong = || format!("{cut:?}: anew: {is_anew}, and the old owner saves: {saved:?}");
        (is_anew == saved.is_ok()).then(wrong)
    };
    cut_off(db, DIED, own, abandon, save).await;
}

/// The same wherever the first one was cut off.
pub async fn r5_a_run_is_begun_anew_once_wherever_it_was_cut_off<D: Remote>(db: &D) {
    again_after_a_cut(db, "again", DIED).await;
}

/// The answer to the first call of a start is lost. The others complete the run and begin it anew, and then it asks again. Now it
/// belongs to the new round. It hears of those who are at work there, can end that one, and nobody has asked it to stop there.
pub async fn r5_a_start_that_asks_again_works_in_the_next_round<D: Database>(db: &D) {
    let store = db.process().await;
    let ways = [false, true].map(async |alone| {
        let key = format!("alone: {alone}");
        let late = number();
        let ask = async || {
            let opened = insist(&store, || {
                store.open(JOB, &key, &Value::Null, late, LONG, alone)
            });
            opened.await.expect("the run cannot be opened")
        };
        let first = ask().await;
        let asked = insist(&store, async || Ok(store.stop(JOB, &key).await?));
        assert_eq!(asked.await.expect("it is open"), 1);
        let other = Start::by(db, store.clone(), &key).await;
        let ending = Ending::Completed(json!(1));
        assert_eq!(other.finish(&ending).await, [""; 0]);
        let begun = insist(&store, async || Ok(store.again(JOB, &key).await?));
        begun.await.expect("it is completed");

        let next = Start::by(db, store.clone(), &key).await;
        let second = ask().await;
        assert_eq!(second.run, next.run);
        assert_ne!(second.run, first.run);
        assert_eq!(second.other.is_some(), alone, "{second:?}");
        assert_eq!(next.finish(&Ending::Stopped(None)).await, [""; 0]);
        assert_eq!(ask().await.other, None);
        let late = Start { id: late, ..next };
        let beat = insist(&store, || store.beat(late.id, LONG, &[])).await;
        assert!(!beat.expect("no answer").stop, "that was the round before");
        let mut claim = late.own_step("step", LONG).await;
        late.save(&mut claim, number(), done()).await;
        assert_eq!(late.finish(&ending).await, [""; 0]);
        let end = open(&store, &key, &Value::Null).await;
        assert_eq!(
            (end.run, end.state),
            (second.run, RunState::Completed(json!(1)))
        );
    });
    join_all(ways).await;
}

/// Several begin a completed run anew, delete it and start it at the same time. Whatever comes first, there is one open
/// round at most after that, and the next start goes on with it.
pub async fn r5_there_are_never_two_open_rounds<D: Database>(db: &D) {
    let stores = [db.process().await, db.process().await];
    for i in 0..15 {
        let keys = (0..4).map(|run| format!("{i} {run}"));
        let runs = keys.map(async |key| {
            let start = Start::by(db, stores[0].clone(), &key).await;
            start.finish(&Ending::Completed(Value::Null)).await;
            let [one, two] = &stores;
            let again = async |store: &D::Store, late: u64| {
                sleep(Duration::from_micros(300 * late)).await;
                // Only what is there counts.
                let _ = insist(store, async || Ok(store.again(JOB, &key).await?)).await;
            };
            let delete = async {
                sleep(Duration::from_micros(300 * (i % 5))).await;
                let deleted = insist(two, async || Ok(two.delete(Duration::ZERO).await?)).await;
                deleted.expect("the old runs cannot be deleted");
            };
            let begin = async {
                sleep(Duration::from_micros(300 * (i % 3))).await;
                open(one, &key, &Value::Null).await
            };
            join(
                join(again(one, i % 4), again(two, i % 2)),
                join(delete, begin),
            )
            .await;

            let query = RunQuery::new().open().limit(1000);
            let open_runs = one.runs(&query).await.expect("the runs cannot be read");
            let open_runs = open_runs.into_iter().filter(|run| run.key == key);
            let open_runs: Vec<_> = open_runs.map(|run| (run.run, run.round)).collect();
            assert!(open_runs.len() < 2, "open are {open_runs:?}");
            let next = open(one, &key, &Value::Null).await;
            if let [(run, _)] = open_runs[..] {
                assert_eq!((next.run, next.state), (run, RunState::Open));
            }
        });
        join_all(runs).await;
    }
}

/// What a call answers, and what it leaves behind.
type Outcome = (String, String);

/// The outcome if the call is made once.
async fn once<D: Database>(db: &D, name: &str) -> Outcome {
    let start = Start::new(db, &format!("{name} once")).await;
    let with = before_call(&start, name).await;
    (make(&start, name, &with).await, picture(&start).await)
}

async fn make<D: Database>(start: &Start<'_, D>, name: &str, with: &With) -> String {
    let made = insist(&start.store, async || call(start, name, with).await).await;
    made.unwrap_or_else(|e| format!("failed with {:.100}", e.to_string()))
}

fn compare(name: &str, when: &str, found: Outcome, expected: &Outcome) -> Option<String> {
    let wrong = || format!("`{name}` made again {when}: {found:?} instead of {expected:?}");
    (found != *expected).then(wrong)
}

async fn twice<D: Database>(db: &D, name: &str) {
    let expected = once(db, name).await;
    let stores = [db.process().await, db.process().await];
    for round in 0..5 {
        let key = format!("{name} {round}");
        let one = Start::by(db, stores[0].clone(), &key).await;
        let with = before_call(&one, name).await;
        let two = Start {
            store: stores[1].clone(),
            key,
            ..one
        };
        let (first, second) = (make(&one, name, &with), make(&two, name, &with));
        let (when, answers) = if round == 0 {
            ("after the answer", (first.await, second.await))
        } else {
            ("while the first one runs", join(first, second).await)
        };
        let left = picture(&two).await;
        let found = [(answers.0, left.clone()), (answers.1, left)];
        let wrong = found.map(|found| compare(name, when, found, &expected));
        assert_none(wrong.into_iter().flatten().collect());
    }
}

async fn again_after_a_cut<D: Remote>(db: &D, name: &str, ends: &[End]) {
    let expected = once(db, name).await;
    let before = async |start: &Start<'_, D>| before_call(start, name).await;
    let cut_call = async |far: &Start<'_, D>, with: &With| {
        let _ = call(far, name, with).await;
    };
    let again = async |near: &Start<'_, D>, with: With, _, cut| {
        let answer = make(near, name, &with).await;
        let left = match answer.starts_with("failed") {
            true => String::new(), // The next calls would wait for the same thing.
            false => picture(near).await,
        };
        compare(name, &format!("after {cut:?}"), (answer, left), &expected)
    };
    cut_off(db, ends, before, cut_call, again).await;
}

/// A part with an owner, and a number that nobody has.
type With = (Claim, i64);

/// A run in which one part is done, one has an owner and one was given up. Or one without steps, if
/// the call is about its end.
async fn before_call<D: Database>(start: &Start<'_, D>, name: &str) -> With {
    let at = start.at("step");
    if name == "complete" {
        return (Claim::new(at, 0, 0), number());
    }
    if name == "again" {
        start.finish(&Ending::Completed(Value::Null)).await;
        return (Claim::new(at, 0, 0), number());
    }
    start.split("step", 3).await;
    let mut over = start.own(&at, LONG).await;
    start.save(&mut over, number(), done()).await;
    let lease = Duration::from_millis(1);
    while let Take::Part(claim) = start.take(&at, number(), lease, &[2]).await {
        sleep(claim.lease + lease).await;
    }
    let lease = if name == "beat" { SHORT } else { LONG };
    (start.own(&at, lease).await, number())
}

async fn call<D: Database>(
    start: &Start<'_, D>,
    name: &str,
    (claim, new): &With,
) -> Result<String> {
    let (store, run, key) = (&start.store, start.run, &*start.key);
    let completed = Ending::Completed(json!("the value"));
    Ok(match name {
        "open" => {
            let opened = store
                .open(JOB, key, &json!("later"), *new, LONG, false)
                .await?;
            format!("{:?}", (opened.run == run, opened.state, opened.params))
        }
        "stop" => {
            let stopped = store
                .finish(run, start.id, &Ending::Stopped(None), &[])
                .await?;
            format!("{stopped:?}")
        }
        "finish" | "complete" => {
            let left = store.finish(run, start.id, &completed, &[]).await?;
            format!("{left:?}")
        }
        "split" => {
            let (late, inputs) = (start.at("late"), [json!(1)]);
            let split = store
                .split(&late, start.id, &inputs, None, &[], &[])
                .await?;
            format!("{split:?}")
        }
        "release" => format!("{:?}", store.release(claim.owner).await?),
        "beat" => {
            let beat = store
                .beat(start.id, LONG, &[(claim.owner, LONG), (*new, LONG)])
                .await?;
            sleep(SHORT).await;
            format!("{}", beat.lost == [*new])
        }
        "abandon" => format!("{:?}", store.abandon(JOB, key).await?),
        "unblock" => format!("{:?}", store.unblock(JOB, key).await?),
        "again" => match store.again(JOB, key).await {
            Err(e) if store.cause(&e) == Some(Cause::Passing) => return Err(e.into()),
            // What counts is that there is one new round after it.
            _ => String::new(),
        },
        _ => unreachable!(),
    })
}

/// What the next process finds, without the numbers that are different each time.
async fn picture<D: Database>(start: &Start<'_, D>) -> String {
    let found = open(&start.store, &start.key, &json!("next")).await;
    let next = Start::by(start.db, start.store.clone(), &start.key).await;
    let mut parts = vec![];
    let end = loop {
        match next.look(&next.at("step")).await {
            Take::Part(claim) => parts.push((claim.part, claim.seq, claim.lease, claim.again)),
            end => break end,
        }
    };
    let rounds = start.db.table("run").await;
    let rounds = rounds.iter().filter(|row| row["key"] == *start.key).count();
    let unfinished = next.unfinished("").await;
    format!(
        "{rounds} {:?} {:?} {parts:?} {end:?} {unfinished:?}",
        found.state, found.params
    )
}

// ---------------------------------------------------------------- causes of errors

/// A connection to somebody else can be lost as well. The store has to say that this is no error of its own, because the
/// engine judges those by itself.
pub async fn r19_a_store_judges_no_errors_but_its_own<D: Database>(db: &D) {
    let store = db.process().await;
    let lost = || io::Error::from(io::ErrorKind::ConnectionReset);
    let others: [BoxError; 5] = [
        "the file is empty".into(),
        lost().into(),
        Own(lost()).into(),
        Error::new(ErrorKind::Function, "no answer from the shop").into(),
        Error::new(ErrorKind::Database, "the run is not there").into(),
    ];
    for error in others {
        assert_eq!(store.cause(&*error), None, "{error}");
    }
}

/// An error of a job with that of the database as its source, like one with `#[source]`.
#[derive(Debug)]
struct Own<E>(E);

/// An error of a job that only shows what is in it, like one with `#[error(transparent)]`.
#[derive(Debug)]
struct Transparent<E>(E);

impl<E> Display for Own<E> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("the orders cannot be saved")
    }
}

impl<E: Display> Display for Transparent<E> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl<E: StdError + 'static> StdError for Own<E> {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        Some(&self.0)
    }
}

impl<E: StdError> StdError for Transparent<E> {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        self.0.source()
    }
}

/// Checks what a store says about real errors of its driver, in the ways a job can hand them on.
/// `with_context` is one more of them, for the crate that most people use for this.
pub fn assert_causes<E: StdError + 'static>(
    store: &impl Store,
    expected: Cause,
    errors: Vec<(&str, E)>,
    with_context: impl Fn(E) -> BoxError,
) {
    let mut wrong = vec![];
    for (what, error) in errors {
        let text = error.to_string();
        let mut check = |way: &str, error: &(dyn StdError + 'static)| {
            let cause = store.cause(error);
            if cause != Some(expected) {
                wrong.push(format!("{what}, {way}: {cause:?} ({text})"));
            }
        };
        check("as it is", &error);
        let error = Own(error);
        check("as the source of another error", &error);
        check("with a context", &*with_context(error.0));
    }
    let wrong = wrong.join("\n");
    assert!(
        wrong.is_empty(),
        "the cause of these has to be {expected:?}:\n{wrong}"
    );
}

/// Checks that an error means the same if a job hands it on inside of a transparent one.
pub fn assert_seen_through<E: StdError + 'static>(store: &impl Store, errors: Vec<(&str, E)>) {
    let mut wrong = vec![];
    for (what, error) in errors {
        let expected = store.cause(&error);
        let found = store.cause(&Transparent(error));
        if found != expected {
            wrong.push(format!("{what}: {found:?} instead of {expected:?}"));
        }
    }
    let wrong = wrong.join("\n");
    assert!(
        wrong.is_empty(),
        "inside of a transparent error the cause is not known:\n{wrong}"
    );
}

// ---------------------------------------------------------------- the line

/// The line between one process and the database, for a store that connects to its
/// [`port`](Self::port). What the process sends at once counts as one request.
pub struct Line {
    /// Where it listens on this machine.
    pub port: u16,
    wire: Arc<Wire>,
}

/// What becomes of the request at which a line ends.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum End {
    /// It does not arrive, and all connections are closed.
    Lost,
    /// It arrives, but its answer does not, and all connections are closed.
    Unanswered,
    /// It does not arrive, and the server does not notice: the connections stay open. This is a
    /// process that is frozen, or a machine without its network.
    Frozen,
}

struct Wire {
    /// What a request that ends a transaction has in it.
    commit: &'static str,
    state: Mutex<State>,
    changed: Condvar,
}

#[derive(Default)]
struct State {
    held: bool,
    /// The connection of the last one that has come since then.
    waits: Option<usize>,
    /// One in which nothing goes on, although the others do.
    late: Option<usize>,
    lost: bool,
    cut: bool,
    delay: Duration,
    /// How many connections were made.
    made: usize,
    /// How many of them have gone silent, counting from the first one.
    silent: usize,
    /// How many requests still come through, and what becomes of the one after them.
    left: Option<(usize, End)>,
    /// The connection with that request, once it was made.
    last: Option<usize>,
    /// How often one that stood still was let go on.
    turns: usize,
    open: Vec<Arc<TcpStream>>,
}

impl Line {
    /// A line to this server. A request with the word `commit` in it ends a transaction.
    pub fn new(host: &str, port: u16, commit: &'static str) -> Self {
        let server = (host.to_owned(), port);
        let listener = TcpListener::bind("127.0.0.1:0").expect("no free port");
        let port = listener.local_addr().expect("no address").port();
        let wire = Arc::new(Wire {
            commit,
            state: Mutex::default(),
            changed: Condvar::new(),
        });
        let line = Arc::clone(&wire);
        // The port stays taken after the line was cut, so that it cannot become that of another one.
        thread::spawn(move || {
            for (number, client) in listener.incoming().flatten().enumerate() {
                if line.lock().cut {
                    continue;
                }
                if let Ok(server) = TcpStream::connect((&*server.0, server.1)) {
                    line.join(number, client, server);
                }
            }
        });
        Line { port, wire }
    }

    /// Commits wait on the line from now on.
    pub fn hold(&self) {
        let mut state = self.wire.lock();
        (state.held, state.waits) = (true, None);
    }

    /// Comes back as soon as one waits there.
    pub async fn holds(&self) {
        let holds = async {
            while self.wire.lock().waits.is_none() {
                sleep(SHORT / 10).await;
            }
        };
        let holds = timeout(PATIENCE, holds).await;
        holds.expect("nothing has come to the line that it holds");
    }

    /// Commits get lost from now on, each with its connection. Everything else comes through.
    pub fn lose(&self) {
        self.wire.lock().lost = true;
    }

    /// Commits go on, but the one that waits there stays until `go`, and is late then.
    pub fn go_past(&self) {
        let mut state = self.wire.lock();
        (state.held, state.late) = (false, state.waits);
        self.wire.changed.notify_all();
    }

    /// Commits go on, and so does what waits in connections that went silent.
    pub fn go(&self) {
        let mut state = self.wire.lock();
        (state.held, state.lost) = (false, false);
        (state.late, state.silent) = (None, 0);
        self.wire.changed.notify_all();
    }

    /// Every request takes this much longer from now on.
    pub fn delay(&self, time: Duration) {
        self.wire.lock().delay = time;
    }

    /// Nothing comes through the connections any more that are there now, and they do not end. New ones
    /// work. This is a server that has vanished, with another one in its place.
    pub fn silence(&self) {
        let mut state = self.wire.lock();
        state.silent = state.made;
    }

    /// Cuts the line for good, as if the process had died.
    pub fn cut(&self) {
        self.wire.lock().cut();
        self.wire.changed.notify_all();
    }

    /// Lets so many requests through, and then ends. If it stands still ([`End::Frozen`]), it goes on with those that wait there.
    pub fn end_after(&self, requests: usize, end: End) {
        let mut state = self.wire.lock();
        let left = Some((requests, end));
        // If it stands still already, that is where it has come to.
        if state.left != left || requests > 0 {
            state.last = None;
        }
        state.left = left;
        self.wire.changed.notify_all();
    }

    /// Goes on with the request at which it stands still ([`End::Frozen`]), and then so many less one that come after it. Then it stands still
    /// again.
    fn go_on(&self, requests: usize) {
        let mut state = self.wire.lock();
        (state.left, state.last) = (Some((requests - 1, End::Frozen)), None);
        state.turns += 1;
        self.wire.changed.notify_all();
    }

    /// Whether it came to that end. Nothing else comes through then.
    pub fn has_ended(&self) -> bool {
        self.wire.lock().last.is_some()
    }

    /// Goes on after it stood still ([`End::Frozen`]), with the requests that wait there first.
    pub fn thaw(&self) {
        self.thaw_until(None);
    }

    /// The same, and then so many more requests come through. The one after them ends the line.
    fn thaw_until(&self, left: Option<(usize, End)>) {
        self.wire.lock().left = left;
        self.wire.changed.notify_all();
    }

    /// Comes back when it is frozen.
    pub async fn frozen(&self) {
        let is_frozen = || matches!(self.wire.lock().left, Some((0, End::Frozen)));
        while !(is_frozen() && self.has_ended()) {
            sleep(SHORT / 10).await;
        }
    }
}

impl Drop for Line {
    fn drop(&mut self) {
        self.cut();
    }
}

impl State {
    fn cut(&mut self) {
        self.cut = true;
        for stream in self.open.drain(..) {
            let _ = stream.shutdown(Shutdown::Both);
        }
    }
}

impl Wire {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn join(self: &Arc<Self>, number: usize, client: TcpStream, server: TcpStream) {
        let (client, server) = (Arc::new(client), Arc::new(server));
        self.lock().made = number + 1;
        for stream in [&client, &server] {
            let _ = stream.set_nodelay(true);
            self.lock().open.push(Arc::clone(stream));
        }
        let (up, down) = (Arc::clone(self), Arc::clone(self));
        let (from, to) = (Arc::clone(&client), Arc::clone(&server));
        thread::spawn(move || pass_on(&from, &to, |request| up.lets_through(number, request)));
        thread::spawn(move || pass_on(&server, &client, |_| down.answers(number)));
    }

    fn lets_through(&self, connection: usize, request: &[u8]) -> bool {
        let delay = self.lock().delay;
        thread::sleep(delay);
        let commit = self.commit.as_bytes();
        let ends = request.windows(commit.len()).any(|word| word == commit);
        let mut state = self.wait_while(|state| {
            let is_held = state.held && ends;
            if is_held {
                state.waits = Some(connection);
            }
            let is_silent = connection < state.silent || state.late == Some(connection);
            (is_held || is_silent) && !state.cut
        });
        match state.left {
            _ if state.cut || state.lost && ends => return false,
            Some((0, End::Unanswered)) if state.last.is_some() => {
                return state.last == Some(connection);
            }
            Some((0, end)) => {
                state.last = Some(connection);
                if end == End::Lost {
                    state.cut();
                }
                if end == End::Frozen {
                    let turn = state.turns;
                    drop(state);
                    let is_frozen =
                        |state: &State| state.left == Some((0, End::Frozen)) && state.turns == turn;
                    state = self.wait_while(|state| is_frozen(state) && !state.cut);
                }
            }
            Some((left, end)) => state.left = Some((left - 1, end)),
            None => {}
        }
        !state.cut
    }

    fn wait_while(&self, wait: impl FnMut(&mut State) -> bool) -> MutexGuard<'_, State> {
        let state = self.changed.wait_while(self.lock(), wait);
        state.unwrap_or_else(PoisonError::into_inner)
    }

    fn answers(&self, connection: usize) -> bool {
        let mut state = self.lock();
        if state.left == Some((0, End::Unanswered)) && state.last == Some(connection) {
            state.cut();
        }
        !state.cut
    }
}

fn pass_on(mut from: &TcpStream, mut to: &TcpStream, passes: impl Fn(&[u8]) -> bool) {
    let mut bytes = vec![0; 1 << 16];
    while let Ok(n @ 1..) = from.read(&mut bytes) {
        if !passes(&bytes[..n]) || to.write_all(&bytes[..n]).is_err() {
            break;
        }
    }
    let _ = (from.shutdown(Shutdown::Both), to.shutdown(Shutdown::Both));
}

// ---------------------------------------------------------------- steps without a result

/// A slow process splits a step, and at some moment an operator takes it out of the run, or a job goes on without it. Either there is
/// nothing to end yet, or the step is over then: nobody gets a part of it, and it does not keep the run from its end.
pub async fn r4_a_step_that_was_ended_during_its_split_stays_so<D: Remote>(db: &D) {
    let near = db.process().await;
    let (far, line) = db.remote().await;
    line.delay(SHORT);
    let runs = (1..=60).map(async |run: u32| {
        let start = async || Start::by(db, near.clone(), &run.to_string()).await;
        let (old, new) = (start().await, start().await);
        let files = old.at("files");
        let inputs: Vec<_> = (0..5).map(|n| json!(n)).collect();
        let split = far.split(&files, old.id, &inputs, None, &[], &[]);
        let after = SHORT / 4 * run;
        let ended = async {
            sleep(after).await;
            match run % 2 {
                0 => near.drop_step(JOB, &run.to_string(), "files").await.is_ok(),
                _ => {
                    let ended = near.fail(&files, new.id, "it is broken", &[]).await;
                    ended.expect("no answer");
                    near.done(&files).await.expect("no answer").is_some()
                }
            }
        };
        let (_, ended) = join(split, ended).await;
        if !ended {
            return None;
        }
        let taken = new.take(&files, number(), LONG, &[]).await;
        let left = new.finish(&Ending::Completed(Value::Null)).await;
        let is_over = matches!(&taken, Take::Done(done) if done.failure.is_some());
        let wrong = || format!("ended after {after:?}: {taken:?}, and {left:?} not done");
        (!is_over || !left.is_empty()).then(wrong)
    });
    let wrong = join_all(runs).await;
    assert_none(wrong.into_iter().flatten().collect());
}

/// Who comes to a step at the same time as somebody who does something else with it.
#[derive(Debug, Clone, Copy)]
enum Comes {
    ToEnd(Without),
    ToTake,
}

/// A process has died while it split a step, at one request after another. Then one comes to end the step without a result, and one to
/// take a part of it. One of the two stands still, also at one request after another, and the other one does everything in
/// between. If the step has ended after that, it has no result, and nobody can save anything for it. If not, somebody can.
///
/// A store that makes a step and its parts in one transaction leaves nothing behind that this could be about.
pub async fn r4_a_step_whose_split_was_cut_off_ends_or_goes_on<D: Remote>(db: &D) {
    let near = db.process().await;
    let comes = [
        Comes::ToEnd(Without::Operator),
        Comes::ToEnd(Without::Job),
        Comes::ToTake,
    ];
    let all = comes.map(async |late| {
        // Used again and again, because every one of these needs several connections.
        let lines = join_all((0..6).map(async |_| db.remote().await)).await;
        // `None` if the split was not cut off, or has left nothing behind.
        let stands_still = async |cut: usize, after: usize| -> (bool, Option<bool>) {
            let when = format!("split cut off at {cut}, and {late:?} stands still at {after}");
            let (store, line) = db.remote().await;
            let dies = Start::by(db, store, &when).await;
            let files = dies.at("files");
            // Its request gets lost with the process.
            line.end_after(cut, End::Frozen);
            let inputs = [json!(1)];
            let split = dies.store.split(&files, dies.id, &inputs, None, &[], &[]);
            let was_cut = tokio::select! {
                _ = split => false,
                () = line.frozen() => true,
            };
            line.cut();
            if !was_cut || db.table_of("step", dies.run).await.is_empty() {
                return (was_cut, None);
            }

            let (store, line) = &lines[after % 6];
            let far = Start::by(db, store.clone(), &when).await;
            let near = Start::by(db, near.clone(), &when).await;
            let owner = number();
            // Whether the step was ended, or what was taken.
            let come = async |start: &Start<'_, D>, comes: Comes| match comes {
                Comes::ToEnd(way) => {
                    let ended = insist(&start.store, || way.end(start)).await;
                    (ended.is_ok().then_some(way), None)
                }
                Comes::ToTake => (None, Some(start.take(&files, owner, LONG, &[]).await)),
            };
            let other = match late {
                Comes::ToEnd(_) => Comes::ToTake,
                Comes::ToTake => Comes::ToEnd(Without::ALL[after % 2]),
            };
            line.end_after(after, End::Frozen);
            let mut stands = std::pin::pin!(come(&far, late));
            let (first, is_late) = tokio::select! {
                come = &mut stands => (Some(come), false),
                () = line.frozen() => (None, true),
            };
            let second = come(&near, other).await;
            line.thaw();
            let first = match first {
                Some(first) => first,
                None => stands.await,
            };
            let (ended, taken) = (first.0.or(second.0), first.1.or(second.1));
            let failure = near.step_done(&files).await.map(|done| done.failure);
            let when = format!("{when}: {ended:?}, and {taken:?}");
            if let Some(way) = ended {
                assert_eq!(failure, Some(Some(way.reason().into())), "{when}");
            } else {
                assert_eq!(failure, None, "{when}");
            }
            if let Some(Take::Part(mut claim)) = taken {
                match ended {
                    None => near.save(&mut claim, number(), done()).await,
                    Some(_) => {
                        let saved = near.insist_to_save(&claim, number(), &done()).await;
                        assert!(matches!(saved, Err(CommitError::NotOwner)), "{when}");
                    }
                }
            } else if ended.is_none() && near.look(&files).await != Take::NotSplit {
                panic!("{when}: nobody has it, and nobody can take it");
            }
            // The end of the run would take away what is left of it.
            if ended.is_some() {
                for (table, rows) in rows_of(&near).await {
                    let is_open = |row: &Value| row.get("done") == Some(&json!(false));
                    let is_left = table == "lease" || rows.iter().any(is_open);
                    assert!(rows.is_empty() || !is_left, "{when}: {rows:?} in {table}");
                }
            }
            let left = near.finish(&Ending::Completed(Value::Null)).await;
            assert_eq!(left, [""; 0], "{when}");
            (was_cut, Some(is_late))
        };
        for cut in 0.. {
            let (was_cut, mut goes_on) = stands_still(cut, 0).await;
            for first in (1..).step_by(6) {
                if goes_on != Some(true) {
                    break;
                }
                let some = (first..first + 6).map(|after| stands_still(cut, after));
                let some = join_all(some).await;
                goes_on = Some(some.iter().all(|(_, is_late)| *is_late == Some(true)));
            }
            if !was_cut {
                break;
            }
        }
    });
    join_all(all).await;
}

/// An owner loses its part while it splits a step inside of it, and an operator takes the step around it out of the run. If the split
/// comes in after that, it does not keep the run from its end.
pub async fn r4_a_split_that_comes_after_its_step_was_taken_out_does_not_keep_the_run_open<
    D: Remote,
>(
    db: &D,
) {
    let near = db.process().await;
    let (far, line) = db.remote().await;
    line.delay(SHORT * 2);
    let runs = (1..=40).map(async |run: u32| {
        let start = async || Start::by(db, near.clone(), &run.to_string()).await;
        let (old, new) = (start().await, start().await);
        let files = new.split("files", 1).await;
        let around = old.own(&files, SHORT * run).await;
        let (rows, inputs) = (old.at("files[0] > rows"), [json!(1)]);
        let split = far.split(&rows, old.id, &inputs, Some(&around), &[], &[]);
        let taken_out = async {
            run_out(&around).await;
            let taken_out = near.drop_step(JOB, &run.to_string(), "files").await;
            taken_out.expect("nobody works on it");
        };
        let _ = join(split, taken_out).await;
        let left = new.finish(&Ending::Completed(Value::Null)).await;
        let wrong = || format!("the old lease was {:?}: {left:?} not done", around.lease);
        (!left.is_empty()).then(wrong)
    });
    let wrong = join_all(runs).await;
    assert_none(wrong.into_iter().flatten().collect());
}

/// What a step came to that has failed.
fn failed(counts: Counts, failure: &str) -> Done {
    let mut done = Done::default();
    (done.counts, done.failure) = (counts, Some(failure.into()));
    done
}

/// One part is saved, one is at work, and one was not begun. Nobody can go on with them, and the run can be completed. The first
/// reason counts.
pub async fn r4_a_step_that_has_failed_counts_as_done<D: Database>(db: &D) {
    let (start, other) = (Start::new(db, "key").await, Start::new(db, "key").await);
    let at = start.split("step", 3).await;
    let mut saved = start.own(&at, LONG).await;
    let save = Save {
        counts: counts(5, 4, 1, 0),
        ..Save::default()
    };
    start.save(&mut saved, 1, save).await;
    let owned = other.own(&at, LONG).await;
    let tx = other.begin(&owned, 2).await.expect("the owner can work");
    start.fail(&at, "it is broken").await;
    other
        .assert_lost(
            tx,
            &owned,
            2,
            &done(),
            "the owner of a part of a failed step",
        )
        .await;
    let next = Save {
        seq: 2,
        ..Save::default()
    };
    let answer = start.insist_to_save(&saved, 3, &next).await;
    assert!(matches!(answer, Err(CommitError::NotOwner)), "{answer:?}");
    let expected = failed(counts(5, 4, 1, 0), "it is broken");
    assert_eq!(other.look(&at).await, Take::Done(expected.clone()));
    assert_eq!(start.step_done(&at).await, Some(expected.clone()));
    assert_eq!(db.rows().await, [1]);

    start.fail(&at, "it is broken in another way").await;
    assert_eq!(start.step_done(&at).await, Some(expected));

    // One that was never split, because that is what has failed.
    let new = start.at("new");
    assert_eq!(start.unfinished_of("", &texts(&["new"])).await.len(), 1);
    start.fail(&new, "there is no directory").await;
    let expected = failed(Counts::default(), "there is no directory");
    assert_eq!(start.look(&new).await, Take::Done(expected.clone()));
    start.split("new", 2).await;
    assert_eq!(
        start.look(&new).await,
        Take::Done(expected),
        "it was split after that"
    );

    assert_eq!(start.unfinished_of("", &texts(&["new"])).await, []);
    let ending = Ending::Completed(Value::Null);
    let undone = start.finish_after(&["step", "new"], &ending).await;
    assert_eq!(undone.expect("the run can be completed"), [""; 0]);
}

/// The steps inside of its parts end with it, those that are done stay as they are, and those whose names only look like it have
/// nothing to do with it.
pub async fn r4_nobody_works_inside_of_a_step_that_has_failed<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let others = ["files2", "file", "files 0", "files\\0"];
    for step in others {
        start.split(step, 1).await;
    }
    let files = start.split("files", 2).await;
    let part = start.own(&files, LONG).await;
    let within = "files[0] > ";
    let mut inside = vec![];
    for (step, parts) in [("load", 2), ("check", 1), ("send", 1)] {
        let step = format!("{within}{step}");
        let inputs = vec![Value::Null; parts];
        let lost = start.split_with(&step, &inputs, Some(&part), &[]).await;
        assert_eq!(lost, [""; 0]);
        inside.push(start.at(&step));
    }
    let [load, check, send] = &inside[..] else {
        panic!("there are three");
    };
    let owned = start.own(load, LONG).await;
    let mut checked = start.own(check, LONG).await;
    start.save(&mut checked, 1, done()).await;

    start.fail(&files, "it is broken").await;
    let answer = start.insist_to_save(&owned, 2, &done()).await;
    assert!(matches!(answer, Err(CommitError::NotOwner)), "{answer:?}");
    let expected = failed(Counts::default(), "it is broken");
    for step in [load, send] {
        assert_eq!(
            start.look(step).await,
            Take::Done(expected.clone()),
            "{}",
            step.step
        );
    }
    let checked = start.step_done(check).await.expect("it was done before");
    assert_eq!(checked.failure, None);
    let unfinished = start.unfinished("").await.into_iter().map(|step| step.step);
    let unfinished: BTreeSet<_> = unfinished.collect();
    assert_eq!(unfinished, others.map(String::from).into());
    for step in others {
        start.own(&start.at(step), LONG).await;
    }
    // The owner of the part around it does not have that any more.
    start
        .split_with(&format!("{within}new"), &[Value::Null], Some(&part), &[])
        .await;
    assert_eq!(
        start.look(&start.at(&format!("{within}new"))).await,
        Take::NotSplit
    );
}

/// Neither a step that is done, nor one of a run that is not open, nor one for a start that has ended or that nobody knows.
pub async fn r4_a_step_that_is_done_does_not_fail_any_more<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let mut claim = start.own_step("done", LONG).await;
    let save = Save {
        output: Some(json!("a result")),
        ..done()
    };
    start.save(&mut claim, 1, save).await;
    start.fail(&claim.at, "too late").await;
    let expected = Done {
        output: json!("a result"),
        ..Done::default()
    };
    assert_eq!(start.step_done(&claim.at).await, Some(expected));

    let (open, new) = (start.split("open", 1).await, start.at("new"));
    let ended = Start::new(db, "key").await;
    ended.finish(&Ending::Stopped(None)).await;
    let unknown = Start {
        id: number(),
        key: "key".into(),
        store: start.store.clone(),
        ..start
    };
    for start in [&ended, &unknown] {
        start.fail(&open, "nobody knows this start").await;
        start.fail(&new, "nobody knows this start").await;
    }
    let start = Start::new(db, "key").await;
    assert_eq!(start.step_done(&open).await, None);
    assert_eq!(start.look(&new).await, Take::NotSplit);
    start
        .store
        .abandon(JOB, "key")
        .await
        .expect("the run is open");
    start.fail(&open, "the run was given up").await;
    start.fail(&new, "the run was given up").await;
    assert_eq!(start.step_done(&open).await, None);
    assert_eq!(start.step_done(&new).await, None);
}

/// The owner of the last part saves it at the same moment. Whoever comes first, everybody sees the same from the moment on when
/// the step has ended.
pub async fn r4_a_step_fails_or_is_done_but_not_both<D: Database>(db: &D) {
    save_while_it_ends(db, Without::Job, false).await;
}

/// The part was given back while its last chunk was on its way. So nobody seems to work on the step, and the chunk still
/// counts if it is there first.
pub async fn r4_a_step_is_taken_out_or_done_but_not_both<D: Database>(db: &D) {
    save_while_it_ends(db, Without::Operator, false).await;
}

/// The same for the only part of a step inside of the one that ends.
pub async fn r4_what_is_inside_of_a_step_fails_with_it_or_is_done_but_not_both<D: Database>(
    db: &D,
) {
    for way in Without::ALL {
        save_while_it_ends(db, way, true).await;
    }
}

/// The last chunk of a step, or of one inside of it, is saved while somebody ends the step, each time at another moment, and
/// once before that. If the chunk is there, no failure is beside it, whatever its owner was told. If it is not there, there
/// is one.
async fn save_while_it_ends<D: Database>(db: &D, way: Without, is_inside: bool) {
    const RUNS: u32 = 4;
    const STEPS: u32 = 12;
    let stores = [db.process().await, db.process().await, db.process().await];
    let runs = (0..RUNS).map(async |run| {
        let key = format!("{way:?} {is_inside} {run}");
        let by = async |store: &D::Store| Start::by(db, store.clone(), &key).await;
        let (start, other, third) = (
            by(&stores[0]).await,
            by(&stores[1]).await,
            by(&stores[2]).await,
        );
        let mut takes = Duration::ZERO;
        for i in 0..STEPS {
            let step = format!("step {i}");
            let around = other.own_step(&step, LONG).await;
            let mut claim = around.clone();
            if is_inside {
                let inner = format!("{step}[0] > inner");
                let lost = other.split_with(&inner, &[Value::Null], Some(&around), &[]);
                assert_eq!(lost.await, [""; 0]);
                claim = other.own(&other.at(&inner), LONG).await;
            }
            let row = number();
            let tx = other.begin(&claim, row).await.expect("the owner can work");
            if let Without::Operator = way {
                other.release(&claim).await;
                other.release(&around).await;
            }
            let save = done();
            let is_over = Cell::new(false);
            let save = async {
                sleep(takes * (i * RUNS + run) / (STEPS * RUNS)).await;
                let saved = other.store.commit(tx, &claim, &save).await;
                is_over.set(true);
                saved
            };
            let end = async {
                while i == 0 && !is_over.get() {
                    sleep(Duration::from_millis(1)).await;
                }
                let since = Instant::now();
                let ended = insist(&start.store, || way.end_step(&start, &step)).await;
                (since.elapsed(), ended)
            };
            let look = async {
                loop {
                    if let Some(done) = third.step_done(&claim.at).await {
                        return done;
                    }
                }
            };
            let (saved, (took, ended), first) = join3(save, end, look).await;
            // The next chunk comes at some moment of the time that it took now.
            takes = took;

            let there = db.rows().await.contains(&row);
            let when = format!("{key}, saved: {saved:?}, and then {ended:?}");
            assert!(is_true(&saved, there), "the row is there: {there}. {when}");
            let seen = start.step_done(&claim.at).await.expect("it has ended");
            let failure = (!there).then(|| way.reason().to_owned());
            assert_eq!(seen.failure, failure, "{when}");
            assert_eq!(first, seen, "somebody has seen another end of the step");
            assert_eq!(other.look(&claim.at).await, Take::Done(seen.clone()));
            // An operator hears that it is done. What is around a step cannot be done here.
            let is_refused = matches!(way, Without::Operator) && there && !is_inside;
            assert_eq!(ended.is_err(), is_refused, "{when}");
            let _ = way.end_step(&start, &step).await;
            assert_eq!(start.step_done(&claim.at).await, Some(seen), "ended again");
        }
    });
    join_all(runs).await;
}

/// An operator takes a step out with everything inside of it, but not one that is done or on which somebody works. It counts
/// as done then, with what it has saved, and whoever comes to it hears why.
pub async fn r4_a_step_that_nobody_needs_is_taken_out<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let store = &start.store;
    let mut finished = start.own_step("done", LONG).await;
    start.save(&mut finished, 1, done()).await;
    let files = start.split("files", 2).await;
    let mut part = start.own(&files, LONG).await;
    let reject = Save {
        counts: counts(2, 1, 1, 0),
        rejects: vec![Reject {
            position: json!(7),
            kind: "work",
            reason: "it is broken".into(),
            item: None,
        }],
        ..Save::default()
    };
    start.save(&mut part, 2, reject).await;
    let inside = "files[0] > load";
    start
        .split_with(inside, &[Value::Null], Some(&part), &[])
        .await;
    start.split("files2", 1).await;
    let refused = async |key: &str, step: &str, why: &str| {
        let refused = store.drop_step(JOB, key, step).await;
        let refused = refused.expect_err("the step has to stay");
        assert_eq!(refused.kind(), ErrorKind::Misuse, "{refused}");
        assert!(refused.to_string().contains(why), "{refused}");
    };
    refused("key", "done", "is done").await;
    refused("key", "files", "somebody works").await;
    refused("key", "nothing", "is not one of them").await;
    refused("nothing", "files", "there is no run").await;
    // Somebody works inside of it only.
    let inner = start.own(&start.at(inside), LONG).await;
    start.release(&part).await;
    refused("key", "files", "somebody works").await;
    start.release(&inner).await;

    store
        .drop_step(JOB, "key", "files")
        .await
        .expect("nobody works on it");
    let expected = failed(counts(2, 1, 1, 0), TAKEN_OUT);
    assert_eq!(start.look(&files).await, Take::Done(expected.clone()));
    let inner_done = start.step_done(&start.at(inside)).await;
    assert_eq!(inner_done, Some(failed(Counts::default(), TAKEN_OUT)));
    for claim in [&part, &inner] {
        let next = Save {
            seq: claim.seq + 1,
            ..Save::default()
        };
        let answer = start.insist_to_save(claim, 3, &next).await;
        assert!(matches!(answer, Err(CommitError::NotOwner)), "{answer:?}");
    }
    start.split("files", 3).await;
    assert_eq!(
        start.step_done(&files).await,
        Some(expected),
        "it was begun once more"
    );
    let unfinished = start.unfinished("").await;
    assert_eq!(unfinished.len(), 1, "{unfinished:?}");
    assert_eq!(unfinished[0].step, "files2");
    let rejects = db.table("reject").await.len();
    assert_eq!(rejects, 1, "what was set aside is still known");
    refused("key", "files", "is done").await;

    store
        .drop_step(JOB, "key", "files2")
        .await
        .expect("nobody works on it");
    let ending = Ending::Completed(Value::Null);
    let undone = start.finish_after(&["done", "files", "files2"], &ending);
    let undone = undone.await.expect("the run can be completed");
    assert_eq!(undone, [""; 0]);
    refused("key", "files2", "is not open").await;
    Start::new(db, "other").await.split("files", 1).await;
    store.abandon(JOB, "other").await.expect("the run is open");
    refused("other", "files", "is not open").await;
}

/// The items of a run that were set aside, without the time.
async fn rejects_of<D: Database>(
    start: &Start<'_, D>,
) -> Vec<(String, usize, Value, String, String)> {
    let rejects = insist(&start.store, async || {
        Ok(start.store.rejects(start.run, 0, 100).await?)
    });
    let rejects = rejects.await.expect("the rejects cannot be read");
    let rejects = rejects.into_iter();
    rejects
        .map(|r| (r.step, r.part, r.position, r.kind, r.reason))
        .collect()
}

/// What `rejects_of` says about an item that was left in doubt.
fn left_behind(step: &str, part: usize, position: Value) -> (String, usize, Value, String, String) {
    (
        step.into(),
        part,
        position,
        "doubt".into(),
        LEFT_IN_DOUBT.into(),
    )
}

/// Items were on their way out when their step has ended without a result. They may have been sent, and nobody comes to them
/// any more. So each of them is recorded once, also those of the steps inside. Those that are settled are not in doubt, and
/// neither are those of a part whose note is gone.
pub async fn r22_items_in_doubt_are_recorded_when_their_step_ends<D: Database>(db: &D) {
    for way in Without::ALL {
        let start = Start::new(db, way.reason()).await;
        let files = start.split("files", 4).await;
        let mut parts = vec![];
        for _ in 0..3 {
            parts.push(start.own(&files, LONG).await);
        }
        let note = |note| Save {
            counts: counts(5, 4, 1, 0),
            sending: note,
            ..Save::default()
        };
        let sent = json!({ "maybe": [6, { "row": 7 }], "settled": [8, 9] });
        start.save(&mut parts[0], number(), note(Some(sent))).await;
        start
            .save(&mut parts[1], number(), note(Some(json!({ "maybe": [1] }))))
            .await;
        start.save(&mut parts[1], number(), note(None)).await;
        let settled = json!({ "maybe": [], "settled": [2] });
        start
            .save(&mut parts[2], number(), note(Some(settled)))
            .await;
        let inside = "files[0] > send";
        start
            .split_with(inside, &[Value::Null], Some(&parts[0]), &[])
            .await;
        let mut inner = start.own(&start.at(inside), LONG).await;
        let sent = json!({ "maybe": [nasty()] });
        start.save(&mut inner, number(), note(Some(sent))).await;
        for claim in parts.iter().chain([&inner]) {
            start.release(claim).await;
        }

        let ended = insist(&start.store, || way.end(&start)).await;
        ended.expect("nobody works on it");
        let expected = [
            left_behind("files", 0, json!(6)),
            left_behind("files", 0, json!({ "row": 7 })),
            left_behind(inside, 0, nasty()),
        ];
        assert_eq!(rejects_of(&start).await, expected, "{way:?}");
        let done = start.step_done(&files).await.expect("it is over");
        assert_eq!(done, failed(counts(20, 16, 4, 2), way.reason()));
        let done = start.step_done(&inner.at).await.expect("it is over");
        assert_eq!(done, failed(counts(5, 4, 1, 1), way.reason()));
        let rejected = insist(&start.store, || start.store.rejected(&files)).await;
        assert_eq!(
            rejected.expect("no answer"),
            4,
            "those in doubt do not count"
        );
        for row in db.table("part").await {
            assert!(row["sending"].is_null(), "a note was left behind: {row}");
        }

        let _ = insist(&start.store, || way.end(&start)).await;
        assert_eq!(rejects_of(&start).await, expected, "{way:?}, once more");
    }
}

/// A part has written a file when its step ends without a result. The next owner would have got the note about it as it was. Now nobody needs
/// it any more, and no item is in doubt, other than those that the other part has sent.
pub async fn r34_a_file_that_was_begun_leaves_no_item_in_doubt<D: Database>(db: &D) {
    for way in Without::ALL {
        let start = Start::new(db, way.reason()).await;
        let files = start.split("files", 2).await;
        let (mut writes, mut sends) =
            (start.own(&files, LONG).await, start.own(&files, LONG).await);
        let file = json!({ "name": ".주문 \"1\".csv.7-0-1", "bytes": 7, "fingerprint": "0f", "whole": true });
        let noted = json!({ "file": file });
        let save = |sending: &Value| Save {
            counts: counts(3, 3, 0, 0),
            sending: Some(sending.clone()),
            ..Save::default()
        };
        start.save(&mut writes, number(), save(&noted)).await;
        let sent = json!({ "maybe": [4] });
        start.save(&mut sends, number(), save(&sent)).await;
        start.release(&writes).await;
        let next = start.own(&files, LONG).await;
        assert_eq!((next.part, next.sending.as_ref()), (0, Some(&noted)));
        for claim in [&next, &sends] {
            start.release(claim).await;
        }

        let ended = insist(&start.store, || way.end(&start)).await;
        ended.expect("nobody works on it");
        let expected = [left_behind("files", 1, json!(4))];
        assert_eq!(rejects_of(&start).await, expected, "{way:?}");
        let done = start.step_done(&files).await.expect("it is over");
        assert_eq!(done, failed(counts(6, 6, 0, 1), way.reason()));
        for row in db.table("part").await {
            assert!(row["sending"].is_null(), "a note was left behind: {row}");
        }
    }
}

/// Four parts have noted something: one how much of its file is written, one that only the name of it is missing, one that somebody else
/// writes the same file, and one which items it sends. Nobody works on the first one any more, and the files of a part that is done are of
/// no interest. Another step has none.
pub async fn r34_an_operator_sees_how_far_a_file_is<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let (files, other) = (start.split("files", 6).await, start.split("other", 1).await);
    let note = |name: &str, more: Value| {
        let mut file = json!({ "name": name, "bytes": 1, "fingerprint": "0f" });
        let more = more.as_object().cloned().unwrap_or_default();
        file.as_object_mut().expect("it is one").extend(more);
        json!({ "file": file })
    };
    let large = 7_u64 << 40;
    let notes = [
        note(".주문 \"1\".csv.7-0-1", json!({ "bytes": large })),
        note(".b.csv.7-1-2", json!({ "whole": true, "packed": true })),
        note(
            ".a.csv.7-2-3",
            json!({ "bytes": 0, "same_as": "step `other`" }),
        ),
        json!({ "maybe": [4] }),
        note(".c.csv.7-4-5", json!({})),
    ];
    let save = |sending: &Value| Save {
        sending: Some(sending.clone()),
        ..Save::default()
    };
    let mut claims = vec![];
    for noted in &notes {
        let mut claim = start.own(&files, LONG).await;
        assert_eq!(claim.part as usize, claims.len());
        start.save(&mut claim, number(), save(noted)).await;
        claims.push(claim);
    }
    start.release(&claims[0]).await;
    start.save(&mut claims[4], number(), done()).await;
    start.own(&other, LONG).await;
    let steps = insist(&start.store, async || {
        Ok(start.store.steps(start.run).await?)
    });
    let steps = steps.await.expect("the steps cannot be read");
    let seen = steps[0].files.iter();
    let seen: Vec<_> = seen
        .map(|file| (file.part, &*file.name, file.bytes, file.whole))
        .collect();
    let expected = [
        (0, ".주문 \"1\".csv.7-0-1", large, false),
        (1, ".b.csv.7-1-2", 1, true),
    ];
    assert_eq!(seen, expected);
    assert_eq!((&*steps[1].step, &*steps[1].files), ("other", &[][..]));
}

/// Names with characters that mean something else in a pattern or in a query, and a simple one.
const PATTERNS: [&str; 19] = [
    "a\\Eb", "files", "a.c", "a+b", "a*?", "(a", "a|b", "^a$", "{2}", "[a]", "a\\b", "\\d", "100%",
    "a_b", "$set", "$$NOW", "'a\"", "a/b", "파일",
];

/// What a step at the top can be called as well, behind the name of another one. None of these is inside of that one.
const NEIGHBOURS: [&str; 8] = ["[backup]", "[3]", "[0] >", "[0", "[]", "[-1]", "\\", "2"];

/// A step ends without a result, and with it what is inside of its parts, however deep. Those beside it go on, although the
/// names of all of them begin with the same, and so do the steps inside of them. Whoever works on one of those is in
/// nobody's way.
pub async fn r4_only_what_is_inside_of_a_step_ends_with_it<D: Database>(db: &D) {
    let store = db.process().await;
    let all = Without::ALL
        .iter()
        .flat_map(|way| PATTERNS.map(|name| (*way, name)));
    let all = all.map(async |(way, name)| {
        let start = Start::by(db, store.clone(), &format!("{way:?} {name}")).await;
        let own = async |step: &str, around: Option<&Claim>| {
            start.split_with(step, &[Value::Null], around, &[]).await;
            start.own(&start.at(step), LONG).await
        };
        let step = own(name, None).await;
        let inner = own(&format!("{name}[0] > {name}"), Some(&step)).await;
        let innermost = own(&format!("{name}[0] > {name}[0] > load"), Some(&inner)).await;
        let inside = [&step, &inner, &innermost];
        let mut beside = vec![];
        for end in NEIGHBOURS {
            beside.push(own(&format!("{name}{end}"), None).await);
        }
        for i in [1, 2] {
            let load = format!("{}[0] > load", beside[i].at.step);
            beside.push(own(&load, Some(&beside[i])).await);
        }
        if let Without::Operator = way {
            for claim in inside {
                let refused = way.end_step(&start, name).await;
                refused.expect_err("somebody works on it or inside of it");
                start.release(claim).await;
            }
        }
        let ended = insist(&start.store, || way.end_step(&start, name)).await;
        ended.unwrap_or_else(|e| panic!("{name:?} cannot be ended ({way:?}): {e}"));

        let steps = insist(&start.store, async || {
            Ok(start.store.steps(start.run).await?)
        });
        let steps = steps.await.expect("the steps cannot be read").into_iter();
        let ended: Vec<_> = steps.filter(|step| step.failure.is_some()).collect();
        let ended: BTreeSet<_> = ended.iter().map(|step| step.step.as_str()).collect();
        let expected: BTreeSet<_> = inside.iter().map(|claim| &*claim.at.step).collect();
        assert_eq!(ended, expected, "{way:?}");
        for claim in &mut beside {
            start.save(claim, number(), chunk()).await;
        }
        for claim in inside {
            let answer = start.insist_to_save(claim, number(), &done()).await;
            assert!(matches!(answer, Err(CommitError::NotOwner)), "{answer:?}");
        }
    });
    join_all(all).await;
}

/// Who ends a step without a result.
#[derive(Debug, Clone, Copy)]
enum Without {
    Job,
    Operator,
}

impl Without {
    const ALL: [Self; 2] = [Without::Job, Without::Operator];

    fn reason(self) -> &'static str {
        match self {
            Without::Job => "it is broken",
            Without::Operator => TAKEN_OUT,
        }
    }

    /// Ends the step `files`.
    async fn end<D: Database>(self, start: &Start<'_, D>) -> Result<()> {
        self.end_step(start, "files").await
    }

    async fn end_step<D: Database>(self, start: &Start<'_, D>, step: &str) -> Result<()> {
        match self {
            Without::Job => {
                let step = start.at(step);
                start.store.fail(&step, start.id, self.reason(), &[]).await
            }
            Without::Operator => Ok(start.store.drop_step(JOB, &start.key, step).await?),
        }
    }
}

/// An owner that hangs while it saves, for the step or inside of it, holds nobody up for longer than a lease. What it saves
/// gets lost.
pub async fn r4_a_step_can_be_ended_although_an_owner_hangs<D: Remote>(db: &D) {
    let near = db.process().await;
    let ends = Without::ALL
        .iter()
        .flat_map(|way| [(*way, false), (*way, true)]);
    let ends = ends.map(async |(way, is_inside)| {
        let when = format!("{way:?}, inside: {is_inside}");
        let (store, line) = db.remote().await;
        let far = Start::by(db, store, &when).await;
        let mut claim = far.own_step("files", LEASE).await;
        if is_inside {
            let inner = far.split_with(INNER[0].0, &[Value::Null], Some(&claim), &[]);
            assert_eq!(inner.await, [""; 0]);
            far.release(&claim).await;
            claim = far.own(&far.at(INNER[0].0), LEASE).await;
        }
        let row = number();
        let begun = far.begin(&claim, row).await.expect("no transaction");
        line.hold();
        let save = done();
        let commit = far.store.commit(begun, &claim, &save);
        let near = Start::by(db, near.clone(), &when).await;
        let end = async {
            line.holds().await;
            if let Without::Operator = way {
                run_out(&claim).await;
            }
            let ended = timeout(LEASE * 3, way.end(&near)).await;
            line.cut();
            ended
        };
        let (saved, ended) = join(commit, end).await;
        assert!(
            saved.is_err(),
            "{when}: the commit cannot have come through"
        );
        let ended = ended.unwrap_or_else(|_| panic!("{when}: an owner that hangs is waited for"));
        ended.unwrap_or_else(|e| panic!("{when}: {e}"));
        for at in [&near.at("files"), &claim.at] {
            let done = near.step_done(at).await.expect("it is over");
            assert_eq!(done.failure.as_deref(), Some(way.reason()), "{when}");
        }
        assert!(!db.rows().await.contains(&row), "{when}");
    });
    join_all(ends).await;
}

/// What [`half_way`] has made: the transaction that hangs, and who has begun it.
struct HalfWay<'a, D: Database> {
    hung: Start<'a, D>,
    claim: Claim,
    tx: Tx<D>,
}

/// The steps inside of `files`, and whether they were done before it was ended.
const INNER: [(&str, bool); 3] = [
    ("files[0] > load", false),
    ("files[0] > check", true),
    ("files[0] > send", false),
];

/// A step `files` that has come half way, and beside it one that has nothing to do with it. The first part has sent
/// something and has steps inside of it, the second one is done, and nobody has begun the third one. A process hangs in a
/// transaction inside of the first one, and its lease has run out. It has sent something, too.
async fn half_way<'a, D: Database>(
    db: &'a D,
    start: &Start<'_, D>,
    process: &D::Store,
) -> HalfWay<'a, D> {
    let hung = Start::by(db, process.clone(), &start.key).await;
    start.split("beside", 1).await;
    let files = start.split("files", 3).await;
    let mut first = start.own(&files, LONG).await;
    let mut second = start.own(&files, LONG).await;
    let some = |save| Save {
        counts: counts(2, 2, 0, 0),
        ..save
    };
    let sent = |note| Save {
        sending: Some(note),
        ..some(chunk())
    };
    let note = json!({ "maybe": [3, 4], "settled": [5] });
    start.save(&mut first, number(), sent(note)).await;
    start.save(&mut second, number(), some(done())).await;
    for (step, is_done) in INNER {
        let lost = start.split_with(step, &[Value::Null], Some(&first), &[]);
        assert_eq!(lost.await, [""; 0]);
        if is_done {
            let mut claim = start.own(&start.at(step), LONG).await;
            start.save(&mut claim, number(), some(done())).await;
        }
    }
    let mut claim = hung.own(&hung.at(INNER[0].0), SHORT).await;
    let note = json!({ "maybe": [6] });
    hung.save(&mut claim, number(), sent(note)).await;
    let tx = hung.begin(&claim, number()).await;
    let tx = tx.expect("the owner can work");
    start.release(&first).await;
    run_out(&claim).await;
    HalfWay { hung, claim, tx }
}

/// Waits until everybody who comes to a step hears that it is over, or that there is work in it. Nobody waits for ever.
async fn come_to<D: Database>(start: &Start<'_, D>, step: &str) -> Take {
    let (at, since) = (start.at(step), Instant::now());
    loop {
        match start.look(&at).await {
            Take::Wait if since.elapsed() < PATIENCE => sleep(SHORT / 20).await,
            Take::Wait => panic!("whoever comes to `{step}` waits for ever"),
            Take::Part(claim) => {
                start.release(&claim).await;
                return Take::Part(claim);
            }
            found => return found,
        }
    }
}

/// What [`half_way`] has sent is recorded, each item once.
async fn assert_recorded<D: Database>(start: &Start<'_, D>, when: &str) {
    let expected = [
        left_behind("files", 0, json!(3)),
        left_behind("files", 0, json!(4)),
        left_behind(INNER[0].0, 0, json!(6)),
    ];
    assert_eq!(rejects_of(start).await, expected, "{when}");
}

/// `files` has ended for this reason, and what is inside of it as well, unless it was done before. The one that hangs has
/// lost its part, the step beside it has nothing to do with this, and the run can be completed.
async fn assert_ended<D: Database>(
    start: &Start<'_, D>,
    HalfWay { hung, claim, tx }: HalfWay<'_, D>,
    reason: &str,
    when: &str,
) {
    let next = Save {
        seq: claim.seq + 1,
        ..done()
    };
    let saved = hung.store.commit(tx, &claim, &next).await;
    assert!(saved.is_err(), "{when}: an old owner has saved");
    let expected = failed(counts(4, 4, 0, 2), reason);
    let found = come_to(start, "files").await;
    assert_eq!(found, Take::Done(expected), "{when}");
    assert_recorded(start, when).await;
    for (step, is_done) in INNER {
        let Take::Done(found) = come_to(start, step).await else {
            panic!("{when}: `{step}` is not over");
        };
        let expected = (!is_done).then(|| reason.to_owned());
        assert_eq!(found.failure, expected, "{when}: `{step}`");
    }
    let rows = rows_of(start).await;
    let of_files = |row: &&Value| row["step"].as_str().is_some_and(|s| s.starts_with("files"));
    let is_open =
        |row: &Value| row.get("done") == Some(&json!(false)) || row.get("closing").is_some();
    for (table, rows) in &rows {
        let mut of_files = rows.iter().filter(of_files);
        let is_left = of_files.any(|row| *table == "lease" || is_open(row));
        assert!(!is_left, "{when}: something is left in {table}: {rows:?}");
    }

    let mut beside = start.own(&start.at("beside"), LONG).await;
    start.save(&mut beside, number(), done()).await;
    let ending = Ending::Completed(Value::Null);
    let undone = start.finish_after(&["files", "beside"], &ending).await;
    let undone = undone.unwrap_or_else(|e| panic!("{when}: the run is not completed: {e}"));
    assert_eq!(undone, [""; 0], "{when}");
}

/// All that is stored for the steps of a run.
async fn rows_of<D: Database>(start: &Start<'_, D>) -> Vec<(&'static str, Vec<Value>)> {
    let mut all = vec![];
    for table in ["step", "part", "lease", "reject"] {
        let mut rows = start.db.table_of(table, start.run).await;
        rows.sort_by_key(Value::to_string);
        all.push((table, rows));
    }
    all
}

/// Wherever somebody died who was ending a step, all of it is still there, or the next ones who come to it bring this to its
/// end: those who want a part of it, or who end it once more. Two do so at the same time.
pub async fn r4_the_end_of_a_step_that_was_cut_off_is_brought_to_its_end<D: Remote>(db: &D) {
    // Both ways do the same to the step. So one of them loses its requests, and the other one the answers.
    let ways = Without::ALL.into_iter().zip(DIED.chunks(1));
    let ways = ways.map(async |(way, ends)| {
        let hung = db.process().await;
        let before = async |far: &Start<'_, D>| half_way(db, far, &hung).await;
        let end = async |far: &Start<'_, D>, _: &HalfWay<'_, D>| {
            let _ = way.end(far).await;
        };
        let next = async |near: &Start<'_, D>, left: HalfWay<'_, D>, _, cut: Cut| {
            let when = format!("{way:?}, {cut:?}");
            // Whoever sees that the step has failed can rely on what is inside of it, and on what was sent.
            if let Some(done) = near.step_done(&near.at("files")).await {
                assert_eq!(done.counts, counts(4, 4, 0, 2), "{when}");
                assert_recorded(near, &when).await;
                for (step, _) in INNER {
                    let done = near.step_done(&near.at(step)).await;
                    assert!(done.is_some(), "{when}: `{step}` is still open");
                }
            }
            // An operator can hear that it is over.
            let end = async || drop(insist(&near.store, || way.end(near)).await);
            // A request without an answer leaves behind the same as the loss of the next one. So all of it is met both ways.
            let come = async || match cut.end {
                End::Lost => end().await,
                _ => drop(come_to(near, "files").await),
            };
            join(come(), come()).await;
            if near.step_done(&near.at("files")).await.is_none() {
                assert_ne!(cut.end, End::Lost, "{when}: it is not over");
                end().await;
            }
            assert_ended(near, left, way.reason(), &when).await;
            None
        };
        cut_off(db, ends, before, end, next).await;
    });
    join_all(ways).await;
}

/// Somebody who ends a step stands still at one request after another, and others bring it to its end. If the late one goes
/// on after the run is completed, it changes nothing. If it goes on before that and dies at the request after the next one,
/// whoever comes to one of the steps is not held up by what it leaves behind.
pub async fn r4_who_ends_a_step_too_late_changes_nothing<D: Remote>(db: &D) {
    // Both ways do the same to the step. So one of them goes on, and the other one dies.
    let ways = Without::ALL.into_iter().zip([false, true]);
    let ways = ways.map(async |(way, dies)| {
        let (near, hung) = (&db.process().await, &db.process().await);
        let is_too_late = async |after: usize| {
            let when = format!("{way:?}, late at request {after}, and dies: {dies}");
            let (store, line) = db.remote().await;
            let far = Start::by(db, store, &when).await;
            let left = half_way(db, &far, hung).await;
            line.end_after(after, End::Frozen);
            let mut late = std::pin::pin!(way.end(&far));
            tokio::select! {
                _ = &mut late => return false,
                () = line.frozen() => {}
            }
            let near = Start::by(db, near.clone(), &when).await;
            let _ = insist(&near.store, || way.end(&near)).await;
            let go_on = async || {
                line.thaw_until(dies.then_some((0, End::Lost)));
                let _ = timeout(PATIENCE, late).await.expect("it waits for ever");
                line.cut();
            };
            if dies {
                go_on().await;
                assert_ended(&near, left, way.reason(), &when).await;
            } else {
                assert_ended(&near, left, way.reason(), &when).await;
                let before = rows_of(&near).await;
                go_on().await;
                assert_eq!(rows_of(&near).await, before, "{when}");
            }
            true
        };
        for first in (0..).step_by(4) {
            let some = (first..first + 4).map(&is_too_late);
            if join_all(some).await.contains(&false) {
                break;
            }
        }
    });
    join_all(ways).await;
}

/// Those of all parts together, but not what is in doubt.
pub async fn r21_the_items_that_a_step_has_set_aside_are_counted<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let count = async |at: &StepId| {
        let rejected = insist(&start.store, || start.store.rejected(at)).await;
        rejected.expect("`rejected` failed")
    };
    assert_eq!(count(&start.at("nothing")).await, 0);
    let (at, other) = (
        start.split("step", 3).await,
        start.own_step("other", LONG).await,
    );
    assert_eq!(count(&at).await, 0);
    for (row, rejected) in [(1, 2), (2, 3)] {
        let mut claim = start.own(&at, LONG).await;
        let save = Save {
            counts: counts(9, 1, rejected, 4),
            ..Save::default()
        };
        start.save(&mut claim, row, save).await;
    }
    assert_eq!(count(&at).await, 5);
    assert_eq!(count(&other.at).await, 0);
}

// ---------------------------------------------------------------- operators

/// Two starts are at work, one is dead, and one has ended. A start that comes later was not asked.
pub async fn r29_all_starts_at_work_are_asked_to_stop<D: Database>(db: &D) {
    let store = db.process().await;
    let (a, b) = (Start::new(db, "key").await, Start::new(db, "key").await);
    let (dead, ended) = (Start::new(db, "key").await, Start::new(db, "key").await);
    dead.beat_for(SHORT, &[]).await;
    ended.finish(&Ending::Stopped(None)).await;
    let other = Start::new(db, "other").await;
    sleep(SHORT + Duration::from_millis(50)).await;
    assert!(!a.beat_for(LONG, &[]).await.stop, "nobody has asked it");
    let claim = a.own_step("step", LONG).await;
    assert_eq!(store.stop(JOB, "key").await.expect("the run is open"), 2);
    let beat = a.beat_for(LONG, &[(claim.owner, LONG)]).await;
    assert!(beat.stop && beat.lost.is_empty(), "{beat:?}");
    for (start, stop) in [(&a, true), (&b, true), (&other, false)] {
        assert_eq!(start.beat_for(LONG, &[]).await.stop, stop);
    }
    let later = Start::new(db, "key").await;
    assert!(
        !later.beat_for(LONG, &[]).await.stop,
        "it has begun after that"
    );

    let refused = store
        .stop(JOB, "nothing")
        .await
        .expect_err("there is no such run");
    assert_eq!(refused.kind(), ErrorKind::Misuse, "{refused}");
    store.abandon(JOB, "key").await.expect("the run is open");
    let refused = store
        .stop(JOB, "key")
        .await
        .expect_err("nobody works on it");
    assert_eq!(refused.kind(), ErrorKind::Misuse, "{refused}");
}

/// Somebody asks a start to stop that has got no answer to its first call. Before it asks again others complete the run and begin it
/// anew. In that round nobody has asked it to stop.
pub async fn r29_a_wish_to_stop_is_about_one_round<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let stops = async || start.beat_for(LONG, &[]).await.stop;
    let asked = start.store.stop(JOB, "key").await;
    assert_eq!(asked.expect("the run is open"), 1);
    assert!(stops().await);
    let other = Start::new(db, "key").await;
    other.finish(&Ending::Completed(Value::Null)).await;
    let again = async || Ok(start.store.again(JOB, "key").await?);
    let again = insist(&start.store, again).await;
    again.expect("the run is completed");
    let opened = insist(&start.store, || {
        let null = &Value::Null;
        start.store.open(JOB, "key", null, start.id, LONG, false)
    });
    assert_ne!(opened.await.expect("it is open").run, start.run);
    assert!(!stops().await, "that was about the round before");
}

/// The keys of these runs.
async fn keys<S: Store>(store: &S, query: RunQuery) -> Vec<String> {
    let runs = store.runs(&query).await.expect("the runs cannot be read");
    runs.into_iter().map(|run| run.key).collect()
}

/// Everything that a query says holds, each by itself and all of it together. One run is clean. In another one an item was set aside, in
/// the next one an item is in doubt, and one has gone on without a step. Two were given up. Somebody works on one, and nobody on the
/// others: one was stopped, the process of another one has died, and one was begun anew and never started.
pub async fn r30_what_an_operator_asks_for_is_followed<D: Database>(db: &D) {
    let store = db.process().await;
    for key in [
        "clean", "rejected", "doubt", "left out", "given up", "broken", "at work", "stopped",
        "dead", "anew",
    ] {
        let start = Start::new(db, key).await;
        let reject = match key {
            "rejected" | "broken" => Some("work"),
            "doubt" => Some("doubt"),
            _ => None,
        };
        let mut claim = start.own_step("step", LONG).await;
        let save = Save {
            rejects: reject.into_iter().map(|kind| set_aside(kind, 1)).collect(),
            ..done()
        };
        start.save(&mut claim, start.run, save).await;
        match key {
            "left out" => start.fail(&start.at("prices"), "there is no file").await,
            "dead" => drop(start.beat_for(SHORT, &[]).await),
            _ => {}
        }
        match key {
            "at work" | "dead" => {}
            "stopped" => drop(start.finish(&Ending::Stopped(None)).await),
            "given up" | "broken" => store.abandon(JOB, key).await.expect("it is open"),
            _ => assert_eq!(start.finish(&Ending::Completed(Value::Null)).await, [""; 0]),
        }
    }
    store.again(JOB, "anew").await.expect("it is completed");
    sleep(SHORT * 2).await;

    let query = RunQuery::new;
    let (now, long) = (Duration::ZERO, LONG);
    let completed = ["anew", "left out", "doubt", "rejected", "clean"];
    let queries: [(RunQuery, &[&str]); 27] = [
        (
            query(),
            &[
                "anew", "anew", "dead", "stopped", "at work", "broken", "given up", "left out",
                "doubt", "rejected", "clean",
            ],
        ),
        (query().limit(3), &["anew", "anew", "dead"]),
        (query().limit(0), &[]),
        (query().open(), &["anew", "dead", "stopped", "at work"]),
        (query().open().limit(2), &["anew", "dead"]),
        (query().key("clean"), &["clean"]),
        (query().key("anew"), &["anew", "anew"]),
        (query().key("anew").open(), &["anew"]),
        (query().key("nothing"), &[]),
        (query().job(JOB).key("clean"), &["clean"]),
        (query().job("another job"), &[]),
        (query().job("another job").key("clean"), &[]),
        (query().idle(now), &["anew", "dead", "stopped"]),
        (query().idle(now).limit(1), &["anew"]),
        (query().idle(long), &[]),
        (query().unclean(), &["left out", "doubt", "rejected"]),
        (query().unclean().limit(1), &["left out"]),
        (query().unclean().open(), &[]),
        (
            query().ended_before(now),
            &[
                "anew", "broken", "given up", "left out", "doubt", "rejected", "clean",
            ],
        ),
        (query().ended_before(now).unclean().key("doubt"), &["doubt"]),
        (query().ended_before(long), &[]),
        (query().completed_within(long), &completed),
        (query().completed_within(Duration::MAX), &completed),
        (query().completed_within(now), &[]),
        (query().completed_within(long).unclean(), &completed[1..4]),
        (
            query().completed_within(long).ended_before(now).limit(1),
            &["anew"],
        ),
        (query().completed_within(long).open(), &[]),
    ];
    for (query, expected) in queries {
        assert_eq!(keys(&store, query.clone()).await, expected, "{query:?}");
    }

    // For so long nobody has worked on them: the one that died was heard of, the other one was begun anew just now.
    sleep(LEASE).await;
    let stopped = Start::new(db, "stopped").await;
    stopped.finish(&Ending::Stopped(None)).await;
    store.abandon(JOB, "anew").await.expect("it is open");
    store.again(JOB, "anew").await.expect("it was given up");
    assert_eq!(keys(&store, query().idle(LEASE)).await, ["dead"]);
    let completed = query().completed_within(LEASE);
    assert_eq!(keys(&store, completed).await, [""; 0], "that was before");
    let idle = ["anew", "dead", "stopped"];
    assert_eq!(keys(&store, query().idle(now)).await, idle);
    let ended = keys(&store, query().ended_before(LEASE)).await;
    assert_eq!(
        ended.len(),
        7,
        "the one that was given up just now: {ended:?}"
    );
}

/// An item that was set aside, with its number as the position.
fn set_aside(kind: &'static str, position: i64) -> Reject {
    Reject {
        position: json!(position),
        kind,
        reason: format!("{kind} {position}"),
        item: None,
    }
}

/// The runs, the last start of each, the steps of one and the items that were set aside, with all that the tables say.
pub async fn r33_whoever_looks_at_a_run_sees_all_of_it<D: Database>(db: &D) {
    let store = db.process().await;
    let since = SystemTime::now();
    let runs = async |query: RunQuery| store.runs(&query).await.expect("the runs cannot be read");
    assert_eq!(runs(RunQuery::new()).await, []);

    let nasty = nasty();
    let stops = number();
    let first = insist(&store, || {
        store.open(JOB, "first", &nasty, stops, LONG, false)
    });
    let first = first.await.expect("the run cannot be opened");
    // Otherwise it would be the one that is at work.
    let stopped = insist(&store, || {
        store.finish(first.run, stops, &Ending::Stopped(None), &[])
    });
    stopped.await.expect("the start cannot end");
    let completes = Start::new(db, "first").await;
    completes.finish(&Ending::Completed(nasty.clone())).await;
    let start = Start::new(db, "second").await;
    let files = start.split("files", 4).await;
    let mut claim = start.own(&files, LONG).await;
    let set_aside = |n: i64| Reject {
        position: nasty.clone(),
        kind: ["read", "work", "write", "send", "doubt"][n as usize],
        reason: format!("reason {n}"),
        item: (n < 2).then(|| format!("item {n}")),
    };
    let save = Save {
        counts: counts(9, 4, 4, 1),
        rejects: (0..5).map(set_aside).collect(),
        ..done()
    };
    start.save(&mut claim, 1, save).await;
    // The second part belongs to somebody, and the third one kills whoever takes it.
    start.own(&files, LONG).await;
    for _ in 0..VANISHED_LIMIT {
        let claim = match start.take(&files, number(), SHORT / 16, &[3]).await {
            Take::Part(claim) => claim,
            other => panic!("{other:?}"),
        };
        run_out(&claim).await;
    }
    let step = start.split("empty", 0).await;
    start.fail(&start.at("prices"), "there is no file").await;

    let everything = async || {
        let mut rows = vec![];
        for name in ["run", "start", "step", "part", "lease", "reject", "work"] {
            rows.push(db.table(name).await);
        }
        rows
    };
    start.note(&[work("files", LEASE)]).await;
    let before = everything().await;
    let all = runs(RunQuery::new()).await;
    for run in &all {
        let steps = store.steps(run.run).await;
        steps.expect("the steps cannot be read");
        let rejects = store.rejects(run.run, 0, 100).await;
        rejects.expect("the items cannot be read");
        let starts = store.starts(run.run, 100).await;
        starts.expect("the starts cannot be read");
        let found = store.find(JOB, &run.key).await;
        assert_eq!(found.expect("no answer").as_ref(), Some(run));
    }
    assert!(
        everything().await == before,
        "whoever looks changes something"
    );
    let keys: Vec<_> = all
        .iter()
        .map(|run| (&*run.key, &*run.state, run.round))
        .collect();
    assert_eq!(keys, [("second", "open", 1), ("first", "completed", 1)]);
    let [second, completed] = &all[..] else {
        panic!("there are two runs");
    };
    assert_eq!((completed.run, &*completed.job), (first.run, JOB));
    assert_same(
        completed.params.as_ref().expect("it has some"),
        &nasty,
        "the parameters",
    );
    assert_same(
        completed.value.as_ref().expect("it has one"),
        &nasty,
        "the value",
    );
    let last = completed.last_start.as_ref().expect("it was started");
    assert_eq!(
        (last.ending.as_deref(), last.is_alive),
        (Some("completed"), false)
    );
    assert_eq!((completed.at_work, completed.starts), (0, 2));
    assert!(completed.is_clean(), "{completed:?}");
    let last = second.last_start.as_ref().expect("it was started");
    assert_eq!((last.ending.as_deref(), last.is_alive), (None, true));
    assert_eq!((last.start, &*last.steps), (start.id, &[][..]));
    assert_eq!((second.value.as_ref(), second.ended_at), (None, None));
    assert_eq!((second.at_work, second.starts), (1, 1));
    assert_eq!((second.counts, second.left_out), (counts(9, 4, 4, 1), 1));
    // The clock of the server can be another one, but not by much.
    let minute = Duration::from_secs(60);
    let is_now = |time: SystemTime| time > since - minute && time < SystemTime::now() + minute;
    let times = [
        completed.created_at,
        completed.ended_at.expect("it has ended"),
        last.began_at,
        last.seen_at,
    ];
    if !db.has_a_clock_of_its_own() {
        assert!(times.into_iter().all(is_now), "{times:?}");
    }
    assert!(times[0] <= times[1] && times[2] <= times[3], "{times:?}");

    let of = |job: &str| RunQuery::new().job(job);
    assert_eq!(runs(RunQuery::new().open()).await, all[..1]);
    assert_eq!(runs(RunQuery::new().limit(1)).await, all[..1]);
    assert_eq!(runs(of(JOB)).await, all);
    assert_eq!(runs(of("another job")).await, []);

    let steps = store
        .steps(start.run)
        .await
        .expect("the steps cannot be read");
    let names: Vec<_> = steps
        .iter()
        .map(|step| (&*step.step, step.parts, step.done, step.owned))
        .collect();
    assert_eq!(
        names,
        [
            ("files", 4, 1, 1),
            (&*step.step, 0, 0, 0),
            ("prices", 0, 0, 0)
        ]
    );
    assert_eq!(
        (steps[0].counts, &*steps[0].given_up),
        (counts(9, 4, 4, 1), &[2][..])
    );
    assert!(steps[0].saved_at.is_some() && steps[1].saved_at.is_none());
    assert!(
        steps[0].created_at <= steps[1].created_at && steps[1].created_at <= steps[2].created_at
    );
    let failures: Vec<_> = steps.iter().map(|step| step.failure.as_deref()).collect();
    assert_eq!(failures, [None, None, Some("there is no file")]);

    let rejects = async |skip, limit| {
        let rejects = store.rejects(start.run, skip, limit).await;
        rejects.expect("the items cannot be read")
    };
    let all = rejects(0, 100).await;
    let kinds: Vec<_> = all
        .iter()
        .map(|reject| (&*reject.kind, &*reject.reason))
        .collect();
    let expected = ["read", "work", "write", "send", "doubt"];
    let expected = expected
        .iter()
        .enumerate()
        .map(|(n, kind)| (*kind, format!("reason {n}")));
    let expected: Vec<_> = expected.collect();
    assert_eq!(
        kinds,
        expected
            .iter()
            .map(|(kind, why)| (*kind, &**why))
            .collect::<Vec<_>>()
    );
    let items: Vec<_> = all.iter().map(|reject| reject.item.as_deref()).collect();
    assert_eq!(items, [Some("item 0"), Some("item 1"), None, None, None]);
    assert_eq!((&*all[0].step, all[0].part), ("files", 0));
    assert_same(
        &all[0].position,
        &nasty,
        "the position of an item that was set aside",
    );
    assert_eq!(rejects(1, 2).await, all[1..3]);
    assert_eq!(rejects(5, 2).await, []);
    assert_eq!(
        store
            .rejects(first.run, 0, 9)
            .await
            .expect("there are none"),
        []
    );

    // Its process has died, and nobody has noted that.
    let dead = Start::new(db, "third").await;
    dead.beat_for(SHORT, &[]).await;
    sleep(SHORT + Duration::from_millis(50)).await;
    let last = runs(RunQuery::new().limit(1)).await[0].last_start.clone();
    let last = last.expect("it was started");
    assert_eq!(
        (last.is_alive, last.ending, last.ended_at),
        (false, None, None)
    );

    // A run that was begun anew has no parameters yet.
    store.again(JOB, "first").await.expect("it is completed");
    let new = &runs(RunQuery::new().limit(1)).await[0];
    assert_eq!((&*new.key, new.round, &*new.state), ("first", 2, "open"));
    assert_eq!((&new.params, &new.last_start), (&None, &None));
    assert_eq!(
        (new.at_work, new.starts, new.counts),
        (0, 0, Counts::default())
    );
}

/// A process works on a run, and the next start is refused or fails at once. Whoever looks sees the one that works, and not the one that
/// began last. If there are several, it is the one that was heard of last, and if there is none the one that began last.
pub async fn r33_a_run_that_somebody_works_on_says_so<D: Database>(db: &D) {
    let store = db.process().await;
    let look = async || {
        let runs = store.runs(&RunQuery::new()).await;
        let [run] = &runs.expect("the runs cannot be read")[..] else {
            panic!("there is one run");
        };
        let last = run.last_start.as_ref().expect("it was started");
        (last.start, last.is_alive, run.at_work, run.starts)
    };
    // The clock of a database can have a hundredth of a second between two times.
    let soon = || sleep(Duration::from_millis(20));
    let first = Start::new(db, "key").await;
    soon().await;
    let refused = Start::new(db, "key").await;
    refused
        .finish(&Ending::Refused("other parameters".into()))
        .await;
    assert_eq!(look().await, (first.id, true, 1, 2));
    soon().await;
    let second = Start::new(db, "key").await;
    assert_eq!(look().await, (second.id, true, 2, 3));
    soon().await;
    first.beat(&[]).await;
    assert_eq!(look().await, (first.id, true, 2, 3));

    // It has died, and nobody has noted that.
    first.beat_for(SHORT, &[]).await;
    sleep(SHORT * 2).await;
    assert_eq!(look().await, (second.id, true, 1, 3));
    second.finish(&Ending::Failed("it is broken".into())).await;
    assert_eq!(look().await, (second.id, false, 0, 3));
    soon().await;
    let last = Start::new(db, "key").await;
    last.finish(&Ending::Refused("other parameters".into()))
        .await;
    let run = store.find(JOB, "key").await.expect("no answer");
    let run = run
        .expect("it is there")
        .last_start
        .expect("it was started");
    assert_eq!((run.start, run.is_alive), (last.id, false));
    assert_eq!(run.ending.as_deref(), Some("refused"));
    assert_eq!(run.failure.as_deref(), Some("other parameters"));
}

/// Two jobs with the same keys. The last round is the one that counts.
pub async fn r33_a_run_is_found_by_its_job_and_its_key<D: Database>(db: &D) {
    let store = db.process().await;
    let find = async |job: &str, key: &str| {
        let found = store.find(job, key).await;
        found.expect("no answer")
    };
    assert_eq!(find(JOB, "key").await, None);
    let first = Start::new(db, "key").await;
    let params = json!({ "of": "another job" });
    let other = insist(&store, || {
        store.open("another job", "key", &params, number(), LONG, false)
    });
    let other = other.await.expect("the run cannot be opened").run;
    first.finish(&Ending::Completed(json!(1))).await;
    store.again(JOB, "key").await.expect("it is completed");

    let found = find(JOB, "key").await.expect("it is there");
    assert_eq!((found.round, &*found.state), (2, "open"));
    assert_ne!(found.run, first.run);
    let listed = store.runs(&RunQuery::new().job(JOB)).await;
    assert_eq!(listed.expect("no answer")[0], found);
    let found = find("another job", "key").await.expect("it is there");
    assert_eq!((found.run, found.round), (other, 1));
    assert_eq!(found.params, Some(params));
    for (job, key) in [(JOB, "KEY"), (JOB, ""), ("nothing", "key"), (JOB, "key ")] {
        assert_eq!(find(job, key).await, None, "{job}/{key}");
    }
}

/// A job goes on without a split step. In its parts are steps that have set something aside, which is not among the counts of the step
/// around them, and one of them was left out before. All of it was left out in the run, and everything is counted once. It is the same
/// before the run is completed and after that, also if 0.1.0 has completed it, which writes no numbers.
pub async fn r33_a_run_says_what_was_left_out_in_it<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let store = &start.store;
    let numbers = async || {
        let run = store.find(JOB, "key").await.expect("no answer");
        let run: RunInfo = run.expect("it is there");
        let listed = store.runs(&RunQuery::new()).await.expect("no answer");
        assert_eq!(listed, std::slice::from_ref(&run));
        (run.counts, run.left_out, run.is_clean())
    };
    assert_eq!(numbers().await, (Counts::default(), 0, true));
    let mut load = start.own_step("load", LONG).await;
    let first = Save {
        counts: counts(10, 9, 1, 0),
        rejects: vec![set_aside("read", 1)],
        ..done()
    };
    start.save(&mut load, 1, first).await;
    // The name only begins like that of a step inside of a part.
    let mut beside = start.own_step("files[old]", LONG).await;
    let sent = Save {
        counts: counts(5, 3, 0, 2),
        rejects: vec![set_aside("doubt", 2), set_aside("doubt", 3)],
        ..done()
    };
    start.save(&mut beside, 2, sent).await;
    assert_eq!(numbers().await, (counts(15, 12, 1, 2), 0, false));

    let files = start.split("files", 2).await;
    let part = start.own(&files, LONG).await;
    for (step, left_out) in [("files[0] > rows", false), ("files[0] > prices", true)] {
        start
            .split_with(step, &[Value::Null], Some(&part), &[])
            .await;
        let at = start.at(step);
        let mut inner = start.own(&at, LONG).await;
        let inside = Save {
            counts: counts(100, 98, 2, 0),
            rejects: vec![set_aside("work", 4), set_aside("write", 5)],
            done: !left_out,
            ..chunk()
        };
        start.save(&mut inner, number(), inside).await;
        if left_out {
            start.fail(&at, "there are no prices").await;
        }
    }
    assert_eq!(numbers().await, (counts(15, 12, 5, 2), 1, false));
    start.fail(&files, "the files are broken").await;
    let expected = (counts(15, 12, 5, 2), 2, false);
    assert_eq!(numbers().await, expected);

    assert_eq!(start.finish(&Ending::Completed(json!(1))).await, [""; 0]);
    assert_eq!(numbers().await, expected);
    // Nobody has to add them up again, however many parts there are.
    let run = &db.table_of("run", start.run).await[0];
    let names = ["read", "written", "rejected", "in_doubt", "left_out"];
    let stored = names.map(|name| run[name].as_u64());
    assert_eq!(stored, [15, 12, 5, 2, 2].map(Some), "{run}");
    db.forget_totals(start.run).await;
    assert_eq!(numbers().await, expected, "0.1.0 has completed it");
    let unclean = RunQuery::new().unclean();
    assert_eq!(keys(store, unclean.clone()).await, ["key"]);

    // The other way round: nothing was left out, whoever has completed it.
    let clean = Start::new(db, "clean").await;
    let mut claim = clean.own_step("step", LONG).await;
    clean.save(&mut claim, 9, done()).await;
    clean.finish(&Ending::Completed(json!(1))).await;
    for _ in 0..2 {
        assert_eq!(keys(store, unclean.clone()).await, ["key"]);
        db.forget_totals(clean.run).await;
    }
}

/// Whoever brings the end of a run to the store hears what was done in all of it, also a start that comes to the end later, and one that finds
/// the run completed. Nobody has to ask for it once more. If 0.1.0 has completed the run it is added up.
pub async fn r33_the_end_of_a_run_says_what_was_done_in_it<D: Database>(db: &D) {
    let (first, second) = (Start::new(db, "key").await, Start::new(db, "key").await);
    let late = Start::new(db, "key").await;
    let completed = Ending::Completed(json!(1));
    let end = async |start: &Start<'_, D>, begun: &[&str], ending: &Ending| {
        let ended = start.end(begun, ending).await;
        ended.expect("the end of the start cannot be noted")
    };
    let asks = async || open(&first.store, "key", &Value::Null).await;
    let at = first.split("load", 2).await;
    for (row, start) in [&first, &second].into_iter().enumerate() {
        let mut claim = start.own(&at, LONG).await;
        let save = Save {
            counts: counts(10, 9, 1, 0),
            rejects: vec![set_aside("work", 1)],
            ..done()
        };
        if row == 1 {
            let undone = Finished::Undone(texts(&["load", "prices"]));
            assert_eq!(end(start, &["load", "prices"], &completed).await, undone);
        }
        start.save(&mut claim, row as i64, save).await;
    }
    first.fail(&first.at("prices"), "there is no file").await;
    assert_eq!(asks().await.totals, Totals::default(), "it is open");

    let totals = Totals {
        counts: counts(20, 18, 2, 0),
        left_out: 1,
    };
    for start in [&first, &second] {
        let ended = end(start, &["load", "prices"], &completed).await;
        assert_eq!(ended, Finished::Completed(totals));
    }
    assert_eq!(asks().await.totals, totals);
    db.forget_totals(first.run).await;
    assert_eq!(asks().await.totals, totals, "0.1.0 has completed it");
    let ended = end(&late, &[], &completed).await;
    assert_eq!(ended, Finished::Completed(totals), "0.1.0 has completed it");

    let other = Start::new(db, "other").await;
    for ending in [
        Ending::AlreadyCompleted,
        Ending::Stopped(None),
        Ending::Failed("it is broken".into()),
        Ending::Refused("other parameters".into()),
    ] {
        assert_eq!(end(&other, &[], &ending).await, Finished::Ended);
    }
}

/// A scheduler starts a run again and again that was given up, and is refused each time. Nobody works on the run because of that, and whoever
/// looks for such runs finds it.
pub async fn r33_a_start_that_was_refused_is_no_work_on_a_run<D: Database>(db: &D) {
    let store = db.process().await;
    for key in ["refused", "failed"] {
        let start = Start::new(db, key).await;
        start.finish(&Ending::Failed("it is broken".into())).await;
    }
    let since = Instant::now();
    // On which has nobody worked since then?
    let idle = async || keys(&store, RunQuery::new().idle(since.elapsed())).await;
    sleep(SHORT * 3).await;
    assert_eq!(idle().await, ["failed", "refused"]);
    for (key, ending) in [
        ("refused", Ending::Refused("it was given up".into())),
        ("failed", Ending::Failed("it is broken".into())),
    ] {
        Start::new(db, key).await.finish(&ending).await;
    }
    assert_eq!(idle().await, ["refused"]);
    let works = Start::new(db, "refused").await;
    assert_eq!(idle().await, [""; 0], "somebody works on it");
    works.finish(&Ending::Stopped(None)).await;
    assert_eq!(idle().await, [""; 0], "somebody has worked on it");
}

/// All times in the tables go by the clock of the database. So whoever says how long ago something was needs to know what time it is there.
pub async fn r33_the_database_says_what_time_it_is<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let began = async || {
        let run = start.store.find(JOB, "key").await.expect("no answer");
        run.and_then(|run| run.last_start).expect("it was started")
    };
    let began = began().await.began_at;
    for _ in 0..2 {
        sleep(SHORT).await;
        let now = start.store.now().await.expect("no answer");
        let ago = now.duration_since(began).expect("the start was before");
        assert!(ago >= SHORT - Duration::from_millis(10), "{ago:?}");
        assert!(ago < LONG, "{ago:?}");
    }
}

/// What the store keeps of starts, of saves and of `unblock` decides whether another one begins. One has failed and one has vanished. Those
/// that are refused after them do not count. After an `unblock` the count begins anew, and so it does after something was saved.
pub async fn r37_a_run_whose_starts_came_to_nothing_is_given_up<D: Database>(db: &D) {
    let store = db.process().await;
    // A start that can begin comes to nothing as well. The clock of a database can have a hundredth of a second between two times.
    let begins = async |most: u32| {
        sleep(Duration::from_millis(20)).await;
        let job = Job::new(JOB, "key").max_starts(most);
        let work = async |_: Cx<Tx<D>>| Err::<(), _>("it has begun".into());
        let ended = job.run(&store, work).await;
        match ended.expect_err("it never completes the run").kind() {
            ErrorKind::Function => true,
            ErrorKind::GivenUp => false,
            other => panic!("{other:?}"),
        }
    };
    assert!(begins(1).await, "there was none before it");
    let vanished = Start::new(db, "key").await;
    assert!(!begins(1).await);
    assert!(begins(2).await, "the second one still counts as alive");
    vanished.beat_for(SHORT, &[]).await;
    sleep(SHORT * 2).await;
    for _ in 0..2 {
        assert!(!begins(3).await);
    }
    assert!(begins(4).await);
    assert!(!begins(4).await);

    store.unblock(JOB, "key").await.expect("it is open");
    assert!(begins(1).await);
    assert!(!begins(1).await);
    let saves = Start::new(db, "key").await;
    let mut claim = saves.own_step("step", LONG).await;
    assert!(!begins(1).await, "nothing is saved yet");
    saves.save(&mut claim, 1, chunk()).await;
    saves.finish(&Ending::Failed("it is broken".into())).await;
    assert!(begins(1).await, "the last one has saved something");
    assert!(!begins(1).await);
    let starts = store.starts(saves.run, 100).await.expect("no answer");
    let refused = starts
        .iter()
        .filter(|start| start.ending.as_deref() == Some("refused"));
    assert_eq!((starts.len(), refused.count()), (14, 7));
}

/// The code and the output of a command, which has nothing to complain about.
async fn says<S: Store>(store: &S, args: &[&str]) -> (u8, String) {
    let words = args.iter().map(ToString::to_string).collect();
    let (mut out, mut errors) = (vec![], vec![]);
    let code = operate_into(store, words, &mut out, &mut errors).await;
    let [out, errors] = [out, errors].map(|text| String::from_utf8(text).expect("it is UTF-8"));
    assert_eq!(errors, "", "{args:?}");
    (code, out)
}

/// A run for everything that can become of one, with the name of that as its key. In each of them an item was set aside.
async fn all_kinds<D: Database>(db: &D) -> Vec<Start<'_, D>> {
    let (store, mut all) = (db.process().await, vec![]);
    for (row, key) in (1..).zip([
        "works",
        "failed",
        "stopped",
        "vanished",
        "refused",
        "lost",
        "abandoned",
        "completed",
        "older",
        "anew",
    ]) {
        let start = Start::new(db, key).await;
        let mut claim = start.own_step("load", LONG).await;
        let save = Save {
            counts: counts(10, 9, 1, 0),
            rejects: vec![set_aside("work", 1)],
            done: !["works", "lost"].contains(&key),
            ..chunk()
        };
        start.save(&mut claim, row, save).await;
        start.note(&[work("load", SHORT)]).await;
        let failed = Ending::Failed("it is broken".into());
        match key {
            "works" => {}
            "vanished" => drop(start.beat_for(SHORT / 2, &[]).await),
            "stopped" => drop(start.finish(&Ending::Stopped(None)).await),
            "lost" => {
                start.finish(&Ending::Stopped(None)).await;
                let dies = Start::new(db, key).await;
                for _ in 0..VANISHED_LIMIT {
                    run_out(&dies.own(&claim.at, SHORT / 16).await).await;
                }
                dies.beat_for(SHORT / 2, &[]).await;
                sleep(Duration::from_millis(20)).await;
                Start::new(db, key).await.finish(&failed).await;
            }
            "completed" | "older" | "anew" => {
                let completed = Ending::Completed(json!(row));
                assert_eq!(start.finish(&completed).await, [""; 0]);
            }
            _ => drop(start.finish(&failed).await),
        }
        match key {
            "refused" => {
                let last = Start::new(db, key).await;
                last.finish(&Ending::Refused("call `unblock`".into())).await;
            }
            "abandoned" => store.abandon(JOB, key).await.expect("it is open"),
            "older" => db.forget_totals(start.run).await,
            "anew" => store.again(JOB, key).await.expect("it is completed"),
            _ => {}
        }
        all.push(start);
    }
    all
}

/// The words come from the same answers in every database, and the numbers are those of the calls. The one that `older` stands for was
/// completed by 0.1.0.
pub async fn r40_an_operator_sees_every_run_as_it_is<D: Database>(db: &D) {
    let all = all_kinds(db).await;
    sleep(SHORT).await;
    let store = db.process().await;
    let (code, out) = says(&store, &["runs"]).await;
    let lines: Vec<_> = out.lines().filter(|line| !line.starts_with(' ')).collect();
    let stands = [
        ("anew", "waits for its first start, round 2", ""),
        ("anew", "completed ", "9 written, 1 set aside"),
        ("older", "completed ", "9 written, 1 set aside"),
        ("completed", "completed ", "9 written, 1 set aside"),
        ("abandoned", "abandoned ", "9 written, 1 set aside"),
        ("lost", "failed ", "9 written, 1 set aside"),
        ("refused", "refused ", "9 written, 1 set aside"),
        ("vanished", "vanished ", "9 written, 1 set aside"),
        ("stopped", "stopped ", "9 written, 1 set aside"),
        ("failed", "failed ", "9 written, 1 set aside"),
        ("works", "at work for ", "9 written, 1 set aside"),
    ];
    assert_eq!((code, lines.len()), (0, stands.len()), "{out}");
    for (line, (key, state, became)) in lines.iter().zip(stands) {
        let rest = line
            .strip_prefix(JOB)
            .expect("it begins with the job")
            .trim_start();
        let rest = rest
            .strip_prefix(key)
            .unwrap_or_else(|| panic!("{key}: {line}"));
        assert!(
            rest.trim_start().starts_with(state) && line.ends_with(became),
            "{key}: {line}"
        );
    }

    for start in &all {
        let (run, key) = (start.run, &*start.key);
        let text = says(&store, &["show", JOB, key]).await.1;
        // A line can end anywhere.
        let text = text.split_whitespace().collect::<Vec<_>>().join(" ");
        let json = says(&store, &["show", JOB, key, "--json"]).await.1;
        let shown: Value = serde_json::from_str(&json).expect("it is JSON");
        if key == "anew" {
            assert!(text.contains("Start the job with this key."), "{text}");
            assert_eq!((&shown["round"], &shown["starts"]), (&json!(2), &json!(0)));
            continue;
        }
        assert_eq!(
            (&shown["run"], &shown["read"]),
            (&json!(run.to_string()), &json!(10))
        );
        assert_eq!(
            (&shown["written"], &shown["rejected"]),
            (&json!(9), &json!(1))
        );
        let steps = store.steps(run).await.expect("no answer");
        assert_eq!(shown["steps"][0]["step"], steps[0].step);
        assert_eq!(shown["steps"][0]["given_up"], json!(steps[0].given_up));
        let starts = store.starts(run, 9).await.expect("no answer");
        let history = shown["history"].as_array().expect("it is a list");
        let numbers: Vec<_> = history.iter().map(|start| &start["start"]).collect();
        let known: Vec<_> = starts
            .iter()
            .map(|start| json!(start.start.to_string()))
            .collect();
        assert_eq!(numbers, known.iter().collect::<Vec<_>>());
        let first = history.last().expect("it was started");
        assert_eq!(
            (&first["steps"][0]["step"], &first["steps"][0]["write_ms"]),
            (&json!("load"), &json!(13))
        );
        for (is, wants) in [
            (key == "lost", "that have worked on it vanished"),
            (["refused", "lost"].contains(&key), "call `unblock job "),
            (
                ["failed", "refused", "lost"].contains(&key),
                ": it is broken",
            ),
            (key == "vanished", "It was in the step `load`"),
            (key == "abandoned", "`again job abandoned --yes`"),
        ] {
            assert_eq!(text.contains(wants), is, "{key}, {wants}:\n{text}");
        }
    }
    let (code, out) = says(&store, &["rejects", JOB, "lost"]).await;
    assert!(code == 0 && out.starts_with("load[0] at 1, "), "{out}");
    let (code, out) = says(
        &store,
        &["check", "--idle", "0s", "--unclean", "--late", "job=1h"],
    )
    .await;
    let problems = out.lines().map(|line| {
        let (problem, run) = line.split_once(": ").expect("it says what it is");
        let run = run.split_once(',').expect("it names the run").0;
        (problem, run.rsplit_once(' ').expect("it has a key").1)
    });
    let idle = ["anew", "lost", "refused", "vanished", "stopped", "failed"];
    let unclean = ["anew", "older", "completed"];
    let idle = idle.map(|key| ("idle", key)).into_iter();
    let expected: Vec<_> = idle.chain(unclean.map(|key| ("unclean", key))).collect();
    assert_eq!((code, problems.collect::<Vec<_>>()), (2, expected), "{out}");
}

/// Each command does what the call of that name does, and says it.
pub async fn r40_an_operator_changes_what_the_commands_say<D: Database>(db: &D) {
    let all = all_kinds(db).await;
    sleep(SHORT).await;
    let store = db.process().await;
    let state = async |key: &str| {
        let run = store.find(JOB, key).await.expect("no answer");
        let run: RunInfo = run.expect("it is there");
        (run.round, run.state)
    };
    let ok = async |args: &[&str]| {
        let (code, out) = says(&store, args).await;
        assert_eq!(code, 0, "{args:?}: {out}");
        out
    };
    assert!(ok(&["prepare"]).await.starts_with("the tables have all"));
    let works = &all[0];
    assert!(
        ok(&["stop", JOB, "works"])
            .await
            .starts_with("asked one process to stop.")
    );
    assert!(works.beat_for(LONG, &[]).await.stop);
    let lost = ok(&["unblock", JOB, "lost"]).await;
    assert!(
        lost.starts_with("the part that was given up can be taken again"),
        "{lost}"
    );
    let next = Start::new(db, "lost").await;
    assert!(matches!(next.look(&next.at("load")).await, Take::Part(_)));
    ok(&["abandon", JOB, "works", "--yes"]).await;
    assert_eq!(state("works").await, (1, "abandoned".into()));
    ok(&["again", JOB, "completed", "--yes"]).await;
    assert_eq!(state("completed").await, (2, "open".into()));
    let failed = Start::new(db, "failed").await;
    failed.split("mails", 2).await;
    failed.finish(&Ending::Stopped(None)).await;
    ok(&["drop-step", JOB, "failed", "mails", "--yes"]).await;
    let steps = store.steps(failed.run).await.expect("no answer");
    assert_eq!(steps[1].failure.as_deref(), Some(TAKEN_OUT));
    sleep(Duration::from_millis(20)).await;
    let deleted = ok(&["delete", "0s", "--yes"]).await;
    // Of `works`, `abandoned`, `completed`, `older` and `anew` the rounds that have ended.
    assert_eq!(deleted, "deleted 5 runs\n");
    assert_eq!(ok(&["check", "--unclean"]).await, "all is well\n");
}

/// What a start has done for a step that it came to so long ago, with other numbers in every field.
fn work(step: &str, began: Duration) -> Work {
    let millis = Duration::from_millis;
    let mut times = Times::default();
    (times.read, times.work, times.write) = (millis(11), millis(12_000), millis(13));
    (times.save, times.wait) = (millis(14), millis(15));
    (times.chunks, times.tries) = (16, 17);
    Work {
        step: step.into(),
        began,
        ended: None,
        ending: None,
        failure: None,
        parts: 2,
        counts: counts(1, 20, 300, 4_000),
        times,
    }
}

/// Each start writes down what it has done for its steps, again and again. The last numbers count, and the time at which it came to a step
/// stays. Whoever asks for the starts gets this with each of them, and the last start first.
pub async fn r38_what_each_start_has_done_is_kept<D: Database>(db: &D) {
    let store = db.process().await;
    let starts = async |run, limit| -> Vec<StartInfo> {
        let starts = store.starts(run, limit).await;
        starts.expect("the starts cannot be read")
    };
    let first = Start::new(db, "key").await;
    assert_eq!(starts(first.run, 9).await[0].steps, []);
    let (load, mail) = ("$load 'it' > \"now\"", "mail");
    // The clock of the simulation begins with the check.
    sleep(SHORT * 3).await;
    // The one that it has come to first is the last one in the call.
    first
        .note(&[work(mail, SHORT), work(load, SHORT * 3)])
        .await;
    let [start] = &starts(first.run, 9).await[..] else {
        panic!("there is one start");
    };
    assert_eq!((start.start, start.is_alive), (first.id, true));
    let steps: Vec<_> = start.steps.iter().map(|work| &*work.step).collect();
    assert_eq!(steps, [load, mail]);
    let before = start.steps[0].clone();
    let sent = work(load, SHORT);
    assert_eq!((before.parts, before.counts), (sent.parts, sent.counts));
    assert_eq!(before.times, sent.times);
    assert_eq!((&before.ending, &before.failure), (&None, &None));
    assert_eq!(before.ended_at, None);
    let ago = before.seen_at.duration_since(before.began_at);
    let ago = ago.expect("it has come to the step before that");
    assert!(ago >= SHORT * 3 - Duration::from_millis(1), "{ago:?}");

    sleep(Duration::from_millis(20)).await;
    let failure = "$set: \"it\" 'failed' \u{d55c}".repeat(150);
    let mut now = work(load, SHORT);
    (now.parts, now.counts) = (3, counts(5, 60, 700, 8_000));
    (now.times.chunks, now.times.read) = (99, Duration::from_secs(3));
    (now.ended, now.ending) = (Some(SHORT / 10), Some("failed"));
    now.failure = Some(failure.clone());
    first.note(&[now.clone()]).await;
    let start = &starts(first.run, 9).await[0];
    assert_eq!(start.steps.len(), 2, "{:?}", start.steps);
    let after = &start.steps[0];
    assert_eq!((&*after.step, after.began_at), (load, before.began_at));
    assert_eq!((after.parts, after.counts), (now.parts, now.counts));
    assert_eq!(after.times, now.times);
    assert_eq!(after.ending.as_deref(), Some("failed"));
    assert_eq!(after.failure.as_deref(), Some(&*failure));
    assert!(after.seen_at > before.seen_at);
    let ended_at = after.ended_at.expect("it has ended");
    assert!(ended_at < after.seen_at, "{after:?}");
    // The job has come to it once more.
    first.note(&[work(load, SHORT)]).await;
    let once_more = &starts(first.run, 9).await[0].steps[0];
    assert_eq!((&once_more.ending, &once_more.failure), (&None, &None));
    assert_eq!(once_more.ended_at, None);
    first.finish(&Ending::Failed(failure.clone())).await;

    sleep(Duration::from_millis(20)).await;
    let second = Start::new(db, "key").await;
    second.note(&[work(mail, SHORT)]).await;
    let other = Start::new(db, "other").await;
    other.note(&[work("other", SHORT)]).await;
    let all = starts(first.run, 9).await;
    let names = |start: &StartInfo| {
        let steps = start.steps.iter().map(|work| work.step.clone());
        (start.start, steps.collect::<Vec<_>>())
    };
    let expected = [
        (second.id, texts(&[mail])),
        (first.id, texts(&[load, mail])),
    ];
    assert_eq!(all.iter().map(names).collect::<Vec<_>>(), expected);
    assert_eq!(all[1].ending.as_deref(), Some("failed"));
    assert_eq!(all[1].failure.as_deref(), Some(&*failure));
    assert_eq!(starts(first.run, 1).await, all[..1]);
    assert_eq!(starts(first.run, 0).await, []);
    assert_eq!(starts(-1, 9).await, []);
}

/// A call can arrive when its start has ended, or not know that the run was deleted since. Nothing comes of it then, and nothing of one
/// that says nothing.
pub async fn r38_only_a_start_that_is_at_work_is_written_about<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    start.note(&[]).await;
    start.note(&[work("step", LEASE)]).await;
    let mut late = [work("step", LEASE), work("another step", LEASE)];
    late[0].counts = counts(9, 9, 9, 9);
    for (run, id) in [(start.run, number()), (number(), start.id)] {
        let noted = insist(&start.store, || start.store.note(run, id, &late)).await;
        noted.expect("that is no error");
    }
    start.finish(&Ending::Completed(Value::Null)).await;
    start.note(&late).await;
    let works = db.table("work").await;
    assert_eq!(works.len(), 1, "{works:?}");
    let starts = start.store.starts(start.run, 9).await;
    let steps = &starts.expect("no answer")[0].steps;
    assert_eq!(steps[0].counts, work("step", LEASE).counts);
    assert_eq!(
        (works[0]["run"].as_i64(), works[0]["start"].as_i64()),
        (Some(start.run), Some(start.id))
    );
}

/// Those that ended long enough ago, with everything about them. A run that is open stays, however old it is.
pub async fn r33_old_runs_are_deleted_and_forgotten<D: Database>(db: &D) {
    let store = db.process().await;
    let delete = async |ended| {
        let deleted = insist(&store, || {
            Box::pin(async { Ok(store.delete(ended).await?) })
        })
        .await;
        deleted.expect("the runs cannot be deleted")
    };
    let mut old = vec![];
    for key in ["completed", "given up", "open"] {
        let start = Start::new(db, key).await;
        let mut claim = start.own_step("step", LONG).await;
        let save = Save {
            rejects: vec![Reject {
                position: json!(key),
                kind: "work",
                reason: "it is broken".into(),
                item: None,
            }],
            ..done()
        };
        start.save(&mut claim, start.run, save).await;
        start
            .note(&[work("step", LEASE), work("rest", LEASE)])
            .await;
        match key {
            "completed" => drop(start.finish(&Ending::Completed(Value::Null)).await),
            "given up" => {
                start.split("rest", 2).await;
                store.abandon(JOB, key).await.expect("it is open");
            }
            _ => {}
        }
        old.push(start);
    }
    let [completed, given_up, open] = &old[..] else {
        panic!("there are three");
    };
    let tables = ["run", "start", "step", "part", "lease", "reject", "work"];
    let rows = async |start: &Start<'_, D>| {
        let mut rows = vec![];
        for name in tables {
            let table = db.table(name).await;
            rows.push(table.iter().filter(|row| row["run"] == start.run).count());
        }
        rows
    };
    assert_eq!(
        delete(Duration::from_secs(3600)).await,
        0,
        "none of them is that old"
    );
    assert_eq!(delete(Duration::MAX).await, 0, "nothing is that old");
    assert_eq!(rows(completed).await, [1, 1, 1, 1, 0, 1, 2]);
    assert_eq!(rows(given_up).await, [1, 1, 2, 3, 2, 1, 2]);
    sleep(Duration::from_millis(20)).await;
    assert_eq!(delete(Duration::ZERO).await, 2);
    assert_eq!(rows(completed).await, [0; 7]);
    assert_eq!(rows(given_up).await, [0; 7]);
    assert_eq!(rows(open).await, [1, 1, 1, 1, 0, 1, 2]);
    assert_eq!(delete(Duration::ZERO).await, 0);
    // Nobody remembers that it was completed, so it is another run.
    let again = Start::new(db, "completed").await;
    assert_ne!(again.run, completed.run);
    assert_eq!(again.look(&again.at("step")).await, Take::NotSplit);
    assert_eq!(db.rows().await.len(), 3, "what the runs have written stays");
}

/// A start has made a run and never got an answer. Others complete the run and delete it, and then the start asks again. What is still on
/// its way to the old run does not reach the new one, because that has another number.
pub async fn r33_no_run_has_the_number_of_a_deleted_one<D: Database>(db: &D) {
    let store = db.process().await;
    let late = number();
    let ask = async || {
        let opened = insist(&store, || {
            store.open(JOB, "key", &Value::Null, late, LONG, false)
        });
        opened.await.expect("the run cannot be opened").run
    };
    let first = ask().await;
    let other = Start::by(db, store.clone(), "key").await;
    let ending = Ending::Completed(Value::Null);
    assert_eq!(other.finish(&ending).await, [""; 0]);
    sleep(Duration::from_millis(20)).await;
    let deleted = insist(&store, || {
        Box::pin(async { Ok(store.delete(Duration::ZERO).await?) })
    });
    assert_eq!(deleted.await.expect("the run cannot be deleted"), 1);
    assert_ne!(ask().await, first);
}
