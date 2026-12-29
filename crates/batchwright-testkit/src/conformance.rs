//! Checks that a [`Store`] does what its documentation and the rules say, for any database.
//!
//! The tests of a database crate implement [`Database`] and let [`conformance!`](crate::conformance!)
//! make a test of every check. The checks are written from `docs/rules.md`, `docs/tables.md` and
//! the documentation of the trait, not from a store. A name begins with the rule that is checked.

use batchwright::store::{
    Cause, Claim, CommitError, Counts, Done, Ending, Inside, Opened, Reject, RunState, Save,
    Settled, StepId, Store, Take, Unfinished, VANISHED_LIMIT,
};
use batchwright::{BoxError, Error, ErrorKind, Result};
use futures_util::FutureExt;
use futures_util::future::{join, join_all};
use serde_json::{Value, json};
use std::any::Any;
use std::cell::{Cell, RefCell};
use std::collections::BTreeSet;
use std::error::Error as StdError;
use std::fmt::{self, Display, Formatter};
use std::io::{Read, Write, stderr};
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

    /// Writes a row of the user. There cannot be two with the same number.
    fn put(&self, tx: &mut Tx<Self>, row: i64) -> impl Future<Output = Result<()>>;

    /// Breaks a constraint that is not checked before the end of the transaction. False if the
    /// database has none.
    fn put_late(&self, tx: &mut Tx<Self>) -> impl Future<Output = Result<bool>>;

    /// Ends the transaction behind the back of the engine.
    fn end(&self, tx: &mut Tx<Self>, commit: bool) -> impl Future<Output = ()>;

    /// The rows of the user that were committed, in order.
    fn rows(&self) -> impl Future<Output = Vec<i64>>;

    /// The rows of one of the tables in `docs/tables.md`, with the names of their columns.
    fn table(&self, name: &str) -> impl Future<Output = Vec<Value>>;

    /// Gives the tables another version, or takes all of them away.
    fn set_version(&self, version: Option<i32>) -> impl Future<Output = ()>;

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

/// Makes a test of every check. `$database` is an async function that makes a new [`Database`],
/// or returns `None` if there is no server to make it on. A database that is not [`Remote`] leaves
/// out some checks with `conformance!(database, without a network)`.
#[macro_export]
macro_rules! conformance {
    ($database:path) => {
        $crate::conformance!($database, without a network);
        $crate::conformance! { $database:
            r4_a_split_does_not_come_in_while_the_run_ends
            r4_a_split_that_is_too_slow_does_not_keep_the_run_open
            r5_a_start_can_meet_the_beginning_of_a_round
            r5_nothing_is_saved_after_a_run_was_given_up
            r5_a_run_can_be_given_up_although_an_owner_hangs
            r5_a_run_is_begun_anew_once_wherever_it_was_cut_off
            r5_a_run_that_was_begun_anew_has_no_old_owners
            r10_a_split_that_was_cut_off_is_whole_or_not_there
            r10_a_split_that_takes_longer_than_a_lease_comes_to_its_end
            r11_a_take_that_was_cut_off_loses_no_part
            r11_a_slow_take_gets_the_part_of_a_quick_one
            r11_who_waits_for_the_last_part_sees_the_step_done
            r11_a_lease_that_was_renewed_is_not_taken
            r11_a_beat_needs_no_connection_of_the_job
            r11_a_beat_does_not_wait_for_a_commit
            r11_a_take_does_not_wait_for_a_commit
            r11_a_take_is_quick_although_there_are_many_parts
            r11_the_end_of_a_start_and_its_last_take_can_pass_each_other
            r12_a_commit_under_way_is_seen_by_the_next_owner
            r12_a_part_that_is_done_is_not_given_away
            r12_a_take_that_is_too_slow_takes_nothing_from_the_next_owner
            r13_the_order_holds_when_two_come_at_once
            r15_a_process_that_died_is_in_nobodys_way
            r15_a_process_that_is_frozen_is_in_nobodys_way
            r18_settle_waits_for_a_commit_under_way
            r18_a_commit_that_was_cut_off_is_settled
            r19_a_call_can_be_made_again_wherever_it_was_cut_off
        }
    };
    ($database:path, without a network) => {
        $crate::conformance! { $database:
            r1_every_job_and_key_is_a_run_of_its_own
            r2_starts_at_the_same_time_make_one_run
            r2_a_completed_run_keeps_its_value
            r3_the_parameters_are_those_of_the_first_start
            r4_a_run_is_completed_when_every_step_is_done
            r4_a_step_that_is_not_there_is_not_done
            r4_a_part_is_not_done_before_the_steps_inside_of_it
            r4_processes_can_complete_a_run_together
            r4_a_split_and_the_end_of_the_run_cannot_pass_each_other
            r5_a_failed_or_stopped_run_is_carried_on
            r5_the_highest_round_counts
            r5_nobody_can_save_in_a_run_that_was_given_up
            r5_a_run_can_be_given_up_while_others_work_on_it
            r5_what_happens_to_a_run_is_nothing_to_another_one
            r5_what_does_not_fit_the_run_is_refused
            r5_a_run_is_begun_anew_once
            r6_tables_of_another_version_are_refused
            r7_only_a_step_with_one_part_has_a_result
            r8_unfinished_steps_come_in_the_order_they_were_begun
            r8_unfinished_steps_inside_of_a_part_are_found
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
            r14_a_start_that_ended_has_no_parts
            r15_a_transaction_that_is_there_is_not_gone
            r15_a_transaction_that_was_left_open_is_in_nobodys_way
            r16_rows_and_state_are_saved_together
            r16_every_field_of_a_save_comes_back
            r16_rejects_are_saved_with_their_chunk
            r18_settle_knows_the_owner
            r18_settle_takes_nothing_from_the_owner
            r19_a_call_can_be_made_twice
            r20_a_transaction_that_the_user_ended_is_noticed
            r20_check_notices_a_transaction_that_the_user_ended
            r20_such_a_transaction_is_noticed_even_if_the_part_has_another_owner
            r21_a_constraint_at_the_end_blames_the_data
            r21_an_error_that_was_swallowed_is_no_success
            r21_check_notices_that_the_part_has_another_owner
            r28_steps_that_are_not_there_are_unfinished
            r28_what_was_begun_inside_of_a_part_is_found
            r29_whether_a_step_is_done_is_told_without_taking_a_part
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

/// A name for a database that nobody else has.
pub fn new_name() -> String {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    let now = now.unwrap_or_default().as_micros();
    format!("conformance_{now}_{}", i64::MAX - number())
}

/// How long one check may take.
const LIMIT: Duration = Duration::from_secs(50);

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
                Err(e) if store.cause(&*e) == Cause::Passing && since.elapsed() < PATIENCE => {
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
    insist(store, || store.open(JOB, key, params, start))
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
        let run = insist(&store, || store.open(JOB, key, &Value::Null, id));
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
            self.store.split(&at, self.id, inputs, around, &seen)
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
        matches!(answer, Err(CommitError::Refused(e)) if self.store.cause(&**e) == Cause::Passing)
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
        let begun = texts(begun);
        insist(&self.store, || {
            self.store.finish(self.run, self.id, ending, &begun)
        })
        .await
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
        insist(&self.store, || self.store.beat(self.id, owners))
            .await
            .expect("`beat` failed")
            .into_iter()
            .collect()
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

/// Two runs are the same if job and key are the same, letter for letter.
pub async fn r1_every_job_and_key_is_a_run_of_its_own<D: Database>(db: &D) {
    let store = db.process().await;
    let long = "k".repeat(200);
    let names = [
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
        "\u{d55c}",
        "\u{1f980}",
        &long,
    ];
    let pairs: BTreeSet<_> = names.iter().flat_map(|n| [(*n, "a"), ("a", *n)]).collect();
    let runs = async || {
        let runs = pairs.iter().map(async |(job, key)| {
            let start = number();
            let opened = insist(&store, || store.open(job, key, &Value::Null, start));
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
        let (found, new) = join(far.open(JOB, &old.key, &params, start), begin).await;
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

/// A run that failed or was stopped is open, and its parts are where they were.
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
            let opened = store.open(JOB, "key", &Value::Null, number()).await;
            let error = opened.expect_err("a start has to refuse tables it does not know");
            assert!(
                is(&error, ErrorKind::Tables),
                "tables of version {version:?} have to give an error of the kind `Tables`, not {error:?}"
            );
        }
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
                    Err(e) if start.store.cause(&*e) == Cause::Passing => {}
                    end => return end,
                }
            }
        };
        let ends = join_all(starts.iter().map(complete)).await;
        let state = open(&stores[0], &key, &Value::Null).await.state;
        assert_eq!(state, RunState::Completed(json!(run)));
        wrong.extend(
            ends.into_iter()
                .filter(|end| !matches!(end, Ok(left) if left.is_empty())),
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
            Take::Done(Done { output, counts }),
            "a step with {parts} part(s)"
        );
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
                let split = start.store.split(&at, start.id, &[Value::Null], None, &[]);
                match split.await {
                    Ok(_) => return start.look(&at).await == Take::NotSplit,
                    // Without a pause, so that somebody asks at every moment.
                    Err(e) if start.store.cause(&*e) == Cause::Passing => {}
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
        let beat = timeout(LEASE / 2, store.beat(start.id, &[(claim.owner, LEASE)])).await;
        let beat = beat.expect("`beat` waits for a connection that the job uses");
        assert_eq!(beat.expect("`beat` failed"), [0; 0]);
        sleep(LEASE / 3).await;
    }
    assert_eq!(
        start.look(&claim.at).await,
        Take::Wait,
        "the lease was not renewed"
    );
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
            let beat = timeout(PATIENCE, near.store.beat(far.id, &owners)).await;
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
    let done = |output, counts| Some(Done { output, counts });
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
    let vanished = start.own(&next, SHORT).await;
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
        sending: Some(json!({ "maybe": [nasty()] })),
        counts: counts(1, 20, 300, 4_000),
        ..chunk()
    };
    start.save(&mut claim, 1, all.clone()).await;
    let mut stored = start.reread(&claim).await;
    let expected = Claim {
        position: all.position,
        source: all.source,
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
        (found.position, found.sending, found.source),
        (nothing.clone(), nothing, left.source),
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
    let reject = |kind, position, reason: &str| Reject {
        position,
        kind,
        reason: reason.into(),
    };
    let rejects = vec![
        reject("read", json!(1), "$no 'number'"),
        reject("work", nasty(), &reason),
        reject("write", json!(null), ""),
        reject("doubt", json!([4]), "\"\\"),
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
        let split = far.split(&rows, old.id, &inputs, Some(&around), &[]);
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
    assert_eq!(start.store.cause(&*error), Cause::Data, "{error}");

    let (begun, _) = broken().await;
    match start.store.commit(begun, &claim, &done()).await {
        Err(CommitError::Refused(e)) => assert_eq!(start.store.cause(&*e), Cause::Data, "{e}"),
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

/// If a statement of the user failed and the user went on, the chunk is refused. No item is to
/// blame, because nobody knows which one it was.
pub async fn r21_an_error_that_was_swallowed_is_no_success<D: Database>(db: &D) {
    let start = Start::new(db, "key").await;
    let mut claim = start.own_step("step", LONG).await;
    start.save(&mut claim, 1, chunk()).await;
    let mut begun = start.begin(&claim, 2).await.expect("no transaction");
    let twice = db.put(&mut begun, 1).await;
    twice.expect_err("there cannot be two rows with the same number");
    let save = Save { seq: 2, ..chunk() };
    match start.store.commit(begun, &claim, &save).await {
        Err(CommitError::Refused(e)) => assert_ne!(start.store.cause(&*e), Cause::Data, "{e}"),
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
            .split(&far.at("step"), far.id, &inputs, None, &[])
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
                let split = start.store.split(&at, start.id, &inputs, None, &[]);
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
            let opened = store.open(JOB, key, &json!("later"), *new).await?;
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
            let split = store.split(&late, start.id, &inputs, None, &[]).await?;
            format!("{split:?}")
        }
        "release" => format!("{:?}", store.release(claim.owner).await?),
        "beat" => {
            let lost = store
                .beat(start.id, &[(claim.owner, LONG), (*new, LONG)])
                .await?;
            sleep(SHORT).await;
            format!("{}", lost == [*new])
        }
        "abandon" => format!("{:?}", store.abandon(JOB, key).await?),
        "unblock" => format!("{:?}", store.unblock(JOB, key).await?),
        "again" => match store.again(JOB, key).await {
            Err(e) if store.cause(&e) == Cause::Passing => return Err(e.into()),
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
            if cause != expected {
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

    /// Lets so many requests through, and then ends.
    pub fn end_after(&self, requests: usize, end: End) {
        self.wire.lock().left = Some((requests, end));
    }

    /// Whether it came to that end. Nothing else comes through then.
    pub fn has_ended(&self) -> bool {
        self.wire.lock().last.is_some()
    }

    /// Comes back when it is frozen.
    async fn frozen(&self) {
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
                    drop(state);
                    state = self.wait_while(|state| !state.cut);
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
