//! Tests of the test kit: that its database behaves like one, that its processes die and freeze
//! like real ones, and that the explorer sees the mistakes of an engine.

use batchwright::Result;
use batchwright::store::{
    Cause, Claim, CommitError, Ending, RunState, Save, Settled, StepId, Store, Take,
};
use batchwright_testkit::conformance::undone;
use batchwright_testkit::explore::{Case, Explorer, Found};
use batchwright_testkit::process::{Fault, Process};
use batchwright_testkit::sim::{Sim, SimTx};
use futures_util::FutureExt;
use serde_json::Value;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;
use tokio::time::{sleep, timeout};

const LEASE: Duration = Duration::from_secs(30);

/// A number that nobody had before.
fn number() -> i64 {
    static LAST: AtomicI64 = AtomicI64::new(0);
    LAST.fetch_add(1, Ordering::Relaxed) + 1
}

/// A part of a run that was just begun.
async fn part(sim: &Sim) -> Claim {
    let start = number();
    let run = sim
        .open("job", "1", &Value::Null, start, LEASE, false)
        .await
        .unwrap()
        .run;
    let step = "step".into();
    let at = StepId { run, step };
    let input = [Value::Null];
    let lost = sim.split(&at, start, &input, None, &[], &[]).await.unwrap();
    assert!(lost.is_empty());
    take(sim, &at).await.expect("nobody has it")
}

async fn take(sim: &Sim, at: &StepId) -> Option<Claim> {
    let start = sim.starts()[0].start;
    match sim
        .take(at, start, number(), LEASE, &[], &[])
        .await
        .unwrap()
    {
        Take::Part(claim) => Some(claim),
        _ => None,
    }
}

/// The next save of a part.
fn save(claim: &Claim) -> Save {
    Save {
        seq: claim.seq + 1,
        ..Save::default()
    }
}

fn cause(error: batchwright::BoxError) -> Cause {
    let cause = Sim::new(0).cause(&*error);
    cause.expect("an error of the database")
}

// ----- the database -----

#[tokio::test(start_paused = true)]
async fn a_transaction_is_committed_whole_or_not_at_all() {
    let sim = Sim::new(1);
    let claim = part(&sim).await;
    let (mut a, mut b) = (
        sim.begin(&claim).await.unwrap(),
        sim.begin(&claim).await.unwrap(),
    );
    a.insert("t", 1, "one").await.unwrap();
    a.upsert("t", 2, "two").await.unwrap();
    b.insert("t", 3, "three").await.unwrap();
    assert_eq!(a.get("t", 1).await.unwrap().as_deref(), Some("one"));
    assert_eq!(b.get("t", 1).await.unwrap(), None);
    assert!(sim.keys("t").is_empty());

    sim.rollback(b).await;
    sim.commit(a, &claim, &save(&claim)).await.unwrap();
    assert_eq!(sim.keys("t"), [1, 2]);
    assert_eq!(sim.rows("t")[0].commit, sim.rows("t")[1].commit);
    assert_eq!(sim.parts()[0].seq, 1);
}

/// It keeps the text of a value, as the others do. If they could not read it back, this one says so.
#[tokio::test(start_paused = true)]
#[should_panic(expected = "no store could read this back")]
async fn a_value_that_cannot_be_read_back_is_noticed() {
    let deep = (0..200).fold(Value::Null, |inner, _| Value::Array(vec![inner]));
    let _ = Sim::new(1)
        .open("job", "1", &deep, number(), LEASE, false)
        .await;
}

#[tokio::test(start_paused = true)]
async fn a_changed_row_is_locked_until_the_transaction_ends() {
    let sim = Sim::new(1);
    let claim = part(&sim).await;
    let mut a = sim.begin(&claim).await.unwrap();
    let mut b = sim.begin(&claim).await.unwrap();
    let mut c = sim.begin(&claim).await.unwrap();
    a.insert("t", 1, "").await.unwrap();
    let wait = Duration::from_secs(5);
    assert!(timeout(wait, b.insert("t", 1, "")).await.is_err());

    let (inserted, ()) = tokio::join!(b.insert("t", 1, ""), sim.rollback(a));
    inserted.unwrap();
    let save = save(&claim);
    let (refused, saved) = tokio::join!(c.insert("t", 1, ""), sim.commit(b, &claim, &save));
    saved.unwrap();
    assert_eq!(cause(refused.unwrap_err()), Cause::Data);
}

#[tokio::test(start_paused = true)]
async fn one_of_two_that_wait_for_each_other_loses() {
    let sim = Sim::new(1);
    let claim = part(&sim).await;
    let (mut a, mut b) = (
        sim.begin(&claim).await.unwrap(),
        sim.begin(&claim).await.unwrap(),
    );
    a.insert("t", 1, "").await.unwrap();
    b.insert("t", 2, "").await.unwrap();
    let second = async |mut tx: SimTx, key| tx.insert("t", key, "").await;
    let (a, b) = tokio::join!(second(a, 2), second(b, 1));
    assert!(a.is_ok() != b.is_ok());
    assert_eq!(cause(a.and(b).unwrap_err()), Cause::Passing);
}

#[tokio::test(start_paused = true)]
async fn a_deferred_key_is_seen_by_the_check_and_by_the_commit() {
    let sim = Sim::new(1);
    sim.put("t", 1, "old");
    let claim = part(&sim).await;
    let mut tx = sim.begin(&claim).await.unwrap();
    tx.insert_deferred("t", 2, "").await.unwrap();
    sim.check(&mut tx, &claim).await.unwrap();
    tx.insert_deferred("t", 1, "").await.unwrap();
    match sim.check(&mut tx, &claim).await {
        Err(CommitError::Refused(error)) => assert_eq!(cause(error), Cause::Data),
        other => panic!("{other:?}"),
    }

    let mut tx = sim.begin(&claim).await.unwrap();
    tx.insert_deferred("t", 1, "").await.unwrap();
    match sim.commit(tx, &claim, &save(&claim)).await {
        Err(CommitError::Refused(error)) => assert_eq!(cause(error), Cause::Data),
        other => panic!("{other:?}"),
    }
    assert_eq!(sim.rows("t")[0].value, "old");
    assert_eq!(sim.keys("t"), [1]);
}

#[tokio::test(start_paused = true)]
async fn after_an_error_nothing_works_in_the_transaction() {
    let sim = Sim::new(1);
    let claim = part(&sim).await;
    for failing in [Cause::Passing, Cause::Data, Cause::Other] {
        let mut tx = sim.begin(&claim).await.unwrap();
        tx.insert("t", 1, "").await.unwrap();
        assert_eq!(cause(tx.fail(failing).await.unwrap_err()), failing);
        assert_eq!(
            cause(tx.insert("t", 2, "").await.unwrap_err()),
            Cause::Other
        );
        let result = sim.commit(tx, &claim, &save(&claim)).await;
        assert!(matches!(result, Err(CommitError::Refused(_))), "{result:?}");
    }
    assert!(sim.keys("t").is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_transaction_that_the_job_ended_cannot_be_saved() {
    let sim = Sim::new(1);
    let claim = part(&sim).await;
    let mut tx = sim.begin(&claim).await.unwrap();
    tx.insert("t", 1, "").await.unwrap();
    tx.commit().await.unwrap();
    let result = sim.commit(tx, &claim, &save(&claim)).await;
    assert!(matches!(result, Err(CommitError::Ended)), "{result:?}");

    let mut tx = sim.begin(&claim).await.unwrap();
    tx.insert("t", 2, "").await.unwrap();
    tx.rollback().await.unwrap();
    // It is outside of the transaction now.
    tx.insert("t", 3, "").await.unwrap();
    let result = sim.commit(tx, &claim, &save(&claim)).await;
    assert!(matches!(result, Err(CommitError::Ended)), "{result:?}");
    assert_eq!(sim.keys("t"), [1, 3]);
    assert_eq!(sim.parts()[0].seq, 0);
}

#[tokio::test(start_paused = true)]
async fn a_silent_transaction_is_ended_after_a_lease() {
    let sim = Sim::new(1);
    let claim = part(&sim).await;
    let (mut a, mut b) = (
        sim.begin(&claim).await.unwrap(),
        sim.begin(&claim).await.unwrap(),
    );
    a.insert("t", 1, "").await.unwrap();
    let began = sim.elapsed();
    b.insert("t", 1, "").await.unwrap();
    assert!(sim.elapsed() - began > LEASE - Duration::from_secs(1));
    assert_eq!(
        cause(a.insert("t", 2, "").await.unwrap_err()),
        Cause::Passing
    );
}

#[tokio::test(start_paused = true)]
async fn only_the_owner_saves_and_only_the_next_one() {
    let sim = Sim::new(1);
    let old = part(&sim).await;
    sleep(LEASE).await;
    let start = sim.starts()[0].start;
    let same = sim.take(&old.at, start, old.owner, LEASE, &[], &[]).await;
    assert_eq!(same.unwrap(), Take::Part(old.clone()));
    assert_eq!(take(&sim, &old.at).await, None);
    sleep(LEASE).await;
    let new = take(&sim, &old.at).await.expect("the lease ran out");
    assert!(new.again);
    assert_eq!(new.lease, 2 * LEASE);

    let commit = async |claim: &Claim, seq| {
        let mut tx = sim.begin(claim).await.unwrap();
        tx.upsert("t", claim.owner, "").await.unwrap();
        let save = Save {
            seq,
            ..Save::default()
        };
        sim.commit(tx, claim, &save).await
    };
    assert!(matches!(commit(&old, 1).await, Err(CommitError::NotOwner)));
    assert!(matches!(commit(&new, 2).await, Err(CommitError::NotOwner)));
    assert!(sim.keys("t").is_empty());
    commit(&new, 1).await.unwrap();
    assert_eq!(sim.keys("t"), [new.owner]);
    assert_eq!(sim.settle(&old, 1).await.unwrap(), Settled::NotOwner);
}

#[tokio::test(start_paused = true)]
async fn a_failover_loses_the_last_commits_and_what_was_open() {
    let sim = Sim::new(1);
    let mut claim = part(&sim).await;
    for key in 1..=3 {
        let mut tx = sim.begin(&claim).await.unwrap();
        tx.insert("t", key, "").await.unwrap();
        sim.commit(tx, &claim, &save(&claim)).await.unwrap();
        claim.seq += 1;
    }
    let mut open = sim.begin(&claim).await.unwrap();
    sim.failover(2);
    assert_eq!(sim.keys("t"), [1]);
    assert_eq!(sim.parts()[0].seq, 1);
    assert_eq!(
        cause(open.insert("t", 4, "").await.unwrap_err()),
        Cause::Passing
    );
    let tx = sim.begin(&claim).await.unwrap();
    let result = sim.commit(tx, &claim, &save(&claim)).await;
    assert!(matches!(result, Err(CommitError::NotOwner)), "{result:?}");
}

// ----- the processes -----

#[tokio::test(start_paused = true)]
async fn a_commit_in_flight_keeps_its_rows_until_it_lands() {
    for lands in [true, false] {
        let sim = Sim::new(1);
        let claim = part(&sim).await;
        let (secs, error) = (40, true);
        let fault = Fault::InFlight { secs, lands, error };
        let p = sim.process("p").on("commit", 1, fault);
        let end = p.start(async |p| {
            let mut tx = p.begin(&claim).await?;
            tx.insert("t", 1, "").await?;
            let result = p.commit(tx, &claim, &save(&claim)).await;
            assert!(matches!(result, Err(CommitError::Unknown(_))), "{result:?}");
            Ok::<_, batchwright::BoxError>(())
        });
        end.await.ok();
        assert!(sim.keys("t").is_empty());

        // The lease runs out before the commit lands, but the part is not free yet.
        sleep(LEASE + Duration::from_secs(1)).await;
        assert_eq!(take(&sim, &claim.at).await, None);
        let settled = sim.settle(&claim, 1).await.unwrap();
        assert!(sim.elapsed() > Duration::from_secs(40));
        let expected = if lands {
            Settled::Saved
        } else {
            Settled::NotSaved
        };
        assert_eq!(settled, expected);
        assert_eq!(sim.keys("t").len(), usize::from(lands));
        assert_eq!(take(&sim, &claim.at).await.unwrap().seq, i64::from(lands));
    }
}

/// The last part of a step is being saved when the step is ended without a result. It is not over before it is certain what
/// comes of that: a step that is done does not fail any more.
#[tokio::test(start_paused = true)]
async fn r4_a_step_does_not_fail_while_a_commit_is_in_flight() {
    for (lands, by_operator) in [(true, false), (false, false), (true, true), (false, true)] {
        let sim = Sim::new(1);
        let claim = part(&sim).await;
        let start = sim.starts()[0].start;
        let (secs, error) = (40, true);
        let fault = Fault::InFlight { secs, lands, error };
        let p = sim.process("p").on("commit", 1, fault);
        let end = p.start(async |p| {
            let mut tx = p.begin(&claim).await?;
            tx.insert("t", 1, "").await?;
            let save = Save {
                done: true,
                ..save(&claim)
            };
            p.commit(tx, &claim, &save).await.unwrap_err();
            Ok::<_, batchwright::BoxError>(())
        });
        end.await.ok();
        sim.release(claim.owner).await.unwrap();
        let is_refused = match by_operator {
            true => sim.drop_step("job", "1", "step").await.is_err(),
            false => sim.fail(&claim.at, start, "broken", &[]).await.is_err(),
        };
        assert!(sim.elapsed() > Duration::from_secs(40));
        assert_eq!(is_refused, by_operator && lands);
        let done = sim.done(&claim.at).await.unwrap().expect("it is over");
        assert_eq!(done.failure.is_none(), lands);
        assert_eq!(sim.keys("t").len(), usize::from(lands));
        assert_eq!(sim.parts()[0].seq, i64::from(lands));
    }
}

/// Gives the part back when it is dropped, in a task of its own.
struct Guard(Process, Claim);

impl Drop for Guard {
    fn drop(&mut self) {
        let (process, claim) = (self.0.clone(), self.1.clone());
        tokio::spawn(async move { process.release(claim.owner).await });
    }
}

#[tokio::test(start_paused = true)]
async fn nothing_of_a_killed_process_reaches_the_database() {
    let sim = Sim::new(1);
    let claim = part(&sim).await;
    let p = sim.process("p").on("last", 1, Fault::DieBefore);
    let end = p.start(async |p: Process| {
        let _guard = Guard(p.clone(), claim.clone());
        let (beating, owner) = (p.clone(), claim.owner);
        tokio::spawn(async move {
            loop {
                sleep(Duration::from_secs(1)).await;
                let _ = beating.beat(1, LEASE, &[(owner, LEASE)]).await;
            }
        });
        let mut tx = p.begin(&claim).await?;
        tx.insert("t", 1, "").await?;
        sleep(Duration::from_secs(10)).await;
        p.point("last").await
    });
    assert!(end.await.died());
    let until = sim.leases()[0].until;
    sleep(LEASE * 2).await;
    assert_eq!(sim.leases()[0].until, until, "the heart has stopped");
    assert_eq!(
        sim.leases()[0].owner,
        claim.owner,
        "nobody gave the part back"
    );
    // The row of the open transaction is free.
    let mut tx = sim.begin(&claim).await.unwrap();
    tx.insert("t", 1, "").await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_frozen_process_does_nothing_and_then_goes_on() {
    let sim = Sim::new(1);
    let claim = part(&sim).await;
    let p = sim.process("p").on("begin", 1, Fault::FreezeAfter(100));
    let end = p.start(async |p: Process| {
        let (beating, owner) = (p.clone(), claim.owner);
        tokio::spawn(async move {
            loop {
                let _ = beating.beat(1, LEASE, &[(owner, LEASE)]).await;
                sleep(Duration::from_secs(5)).await;
            }
        });
        // Two things at the same time: none of them goes on.
        let working = async {
            for _ in 0..5 {
                sleep(Duration::from_secs(1)).await;
                p.point("working").await?;
            }
            Ok::<_, batchwright::BoxError>(sim.elapsed())
        };
        let (worked, tx) = tokio::join!(working, p.begin(&claim));
        // The database has ended the transaction, because it was silent for so long.
        let gone = tx?.insert("t", 1, "").await.unwrap_err();
        assert_eq!(cause(gone), Cause::Passing);
        worked
    });
    let watching = async {
        sleep(Duration::from_secs(90)).await;
        (sim.leases()[0].until, sim.log().contains("working"))
    };
    let (end, (until, worked)) = tokio::join!(end, watching);
    assert!(until < Duration::from_secs(31), "{until:?}");
    assert!(!worked);
    assert!(end.ok() > Duration::from_secs(104));
    assert!(sim.leases()[0].until > Duration::from_secs(130));
}

#[tokio::test(start_paused = true)]
async fn a_call_can_have_an_effect_without_an_answer() {
    let faults = [
        (Fault::FailBefore(Cause::Other), false),
        (Fault::HangBefore, false),
        (Fault::FailAfter(Cause::Other), true),
        (Fault::HangAfter, true),
    ];
    for (fault, effect) in faults {
        let sim = Sim::new(1);
        let claim = part(&sim).await;
        let p = sim.process("p").on("release", 1, fault.clone());
        let end = p.start(async |p| timeout(LEASE, p.release(claim.owner)).await);
        match (end.await, fault) {
            (end, Fault::HangBefore | Fault::HangAfter) => drop(end.error()),
            (end, _) => drop(end.ok().unwrap_err()),
        }
        assert_eq!(sim.leases()[0].owner == 0, effect);
    }
}

#[tokio::test(start_paused = true)]
async fn a_late_answer_holds_nothing_else_up() {
    let sim = Sim::new(1);
    let claim = part(&sim).await;
    let p = sim.process("p").on("release", 1, Fault::Late(20));
    let end = p.start(async |p| {
        let release = async {
            p.release(claim.owner).await?;
            Ok::<_, batchwright::BoxError>(sim.elapsed())
        };
        let meanwhile = async {
            sleep(Duration::from_secs(1)).await;
            p.point("meanwhile").await?;
            Ok((sim.elapsed(), sim.leases()[0].owner))
        };
        tokio::try_join!(release, meanwhile)
    });
    let (answered, (looked, owner)) = end.await.ok();
    assert!(answered > Duration::from_secs(20), "{answered:?}");
    assert!(looked < Duration::from_secs(2), "{looked:?}");
    assert_eq!(owner, 0);
}

#[tokio::test(start_paused = true)]
async fn an_outage_ends_transactions_and_then_the_database_is_back() {
    let sim = Sim::new(1);
    let claim = part(&sim).await;
    let p = sim.process("p").on("written", 1, Fault::Outage(20));
    let end = p.start(async |p: Process| {
        let mut tx = p.begin(&claim).await?;
        tx.insert("t", 1, "").await?;
        p.point("written").await?;
        match p.commit(tx, &claim, &save(&claim)).await {
            Err(CommitError::Refused(error)) => assert_eq!(cause(error), Cause::Passing),
            other => panic!("{other:?}"),
        }
        assert_eq!(cause(p.begin(&claim).await.unwrap_err()), Cause::Passing);
        sleep(Duration::from_secs(20)).await;
        p.begin(&claim).await?.insert("t", 1, "").await
    });
    end.await.ok();
}

#[tokio::test(start_paused = true)]
async fn a_stop_is_a_signal_and_nothing_else() {
    let p = Sim::new(1).process("p").on("work", 2, Fault::Stop);
    let end = p.start(async |p: Process| {
        let mut stopped = Box::pin(p.stopped());
        p.point("work").await?;
        assert!((&mut stopped).now_or_never().is_none());
        p.point("work").await?;
        stopped.await;
        p.point("work").await
    });
    end.await.ok();
    assert_eq!(p.points().len(), 3);
}

#[tokio::test(start_paused = true)]
#[should_panic(expected = "this fault never happened")]
async fn a_planned_fault_has_to_happen() {
    let p = Sim::new(1).process("p").on("commit", 1, Fault::DieAfter);
    let end = p.start(async |p| p.point("other").await);
    end.await.ok();
}

// ----- the explorer -----

/// A small engine that copies the numbers 1 to 7 in chunks of 3. All but the first two make one
/// mistake.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Engine {
    Right,
    /// The same with a unique key, so that rows written twice are an error.
    RightUnique,
    /// Saves the position, and then writes the rows in another transaction.
    PositionFirst,
    /// Saves how far it has read, not how far it has written.
    ReadsAhead,
    /// Goes on with the next chunk after a commit was refused.
    SkipsRefused,
    /// Writes the chunk again after a commit without an answer, and does not ask first.
    RepeatsUnknown,
    /// Writes its rows also when the part has another owner.
    IgnoresOwner,
    /// Does not look whether the run was completed.
    IgnoresUndone,
}

async fn copy(p: Process, engine: Engine) -> Result<()> {
    let start = number();
    let opened = insist(&p, async || {
        p.open("copy", "1", &Value::Null, start, LEASE, false).await
    })
    .await?;
    let run = opened.run;
    let step = "copy".into();
    let at = StepId { run, step };
    if opened.state == RunState::Open {
        copy_parts(&p, &at, start, engine).await?;
    }
    let (ending, begun) = (Ending::Completed(Value::Null), [at.step.to_string()]);
    let finished = insist(&p, async || p.finish(run, start, &ending, &begun).await).await;
    // Also if others have completed the run, because this start has a row if the answer to an
    // earlier call of `open` was lost. If not, the run does not know it.
    let left = match finished {
        Err(_) if opened.state != RunState::Open => vec![],
        finished => undone(finished?),
    };
    if !left.is_empty() && engine != Engine::IgnoresUndone {
        Err("the run is not done")?;
    }
    Ok(())
}

/// Works on parts until all of them are done.
async fn copy_parts(p: &Process, at: &StepId, start: i64, engine: Engine) -> Result<()> {
    loop {
        let owner = number();
        match insist(p, async || p.take(at, start, owner, LEASE, &[], &[]).await).await? {
            Take::NotSplit => {
                let split = async || p.split(at, start, &[Value::Null], None, &[], &[]).await;
                insist(p, split).await?;
            }
            Take::Part(claim) => work(p, claim, start, engine).await?,
            Take::Wait if engine == Engine::IgnoresUndone => return Ok(()),
            Take::Wait => sleep(Duration::from_secs(1)).await,
            Take::Done(_) => return Ok(()),
            other => Err(format!("{other:?}"))?,
        }
    }
}

/// Repeats a call until it has an answer.
async fn insist<T>(p: &Process, call: impl AsyncFn() -> Result<T>) -> Result<T> {
    for _ in 0..100 {
        match timeout(LEASE, call()).await {
            Ok(Ok(answer)) => return Ok(answer),
            Ok(Err(error)) if p.cause(&*error) != Some(Cause::Passing) => return Err(error),
            _ => sleep(Duration::from_secs(1)).await,
        }
    }
    Err("the database does not answer")?
}

/// Works on a part until it is done or lost.
async fn work(p: &Process, mut claim: Claim, start: i64, engine: Engine) -> Result<()> {
    let mut position = claim.position.as_ref().and_then(Value::as_i64).unwrap_or(0);
    loop {
        let items: Vec<i64> = (position + 1..=7).take(3).collect();
        let last = items.last().copied().unwrap_or(position);
        let read = if engine == Engine::ReadsAhead {
            last + 1
        } else {
            last
        };
        let save = Save {
            seq: claim.seq + 1,
            position: Some(read.into()),
            done: items.is_empty(),
            ..Save::default()
        };
        let written = timeout(LEASE, write(p, &claim, &save, &items, engine)).await;
        let saved = match written.unwrap_or_else(|late| Err(CommitError::Unknown(late.into()))) {
            Ok(()) => true,
            Err(CommitError::Ended) => Err("the transaction has ended")?,
            Err(CommitError::Undone(steps)) => Err(format!("not done: {steps:?}"))?,
            Err(CommitError::NotOwner) if engine == Engine::IgnoresOwner => {
                let mut tx = p.begin(&claim).await?;
                for item in &items {
                    tx.upsert("copy", *item, "").await?;
                }
                return tx.commit().await;
            }
            Err(CommitError::NotOwner) => return Ok(()),
            Err(CommitError::Refused(error)) if p.cause(&*error) == Some(Cause::Passing) => {
                sleep(Duration::from_secs(1)).await;
                if engine == Engine::SkipsRefused {
                    position = last;
                }
                false
            }
            Err(CommitError::Refused(error)) => {
                // Maybe the part has a new owner, and that one wrote the same rows.
                match insist(p, async || p.settle(&claim, save.seq).await).await? {
                    Settled::NotOwner => return Ok(()),
                    _ => return Err(error),
                }
            }
            Err(CommitError::Unknown(_)) if engine == Engine::RepeatsUnknown => {
                let again = async || p.take(&claim.at, start, claim.owner, LEASE, &[], &[]).await;
                if let Take::Part(now) = insist(p, again).await? {
                    claim.seq = now.seq;
                }
                false
            }
            Err(CommitError::Unknown(_)) => {
                match insist(p, async || p.settle(&claim, save.seq).await).await? {
                    Settled::Saved => true,
                    Settled::NotSaved => false,
                    Settled::NotOwner => return Ok(()),
                }
            }
        };
        if saved && save.done {
            return Ok(());
        }
        if saved {
            claim.seq += 1;
            position = last;
        }
    }
}

/// Writes one chunk.
async fn write(
    p: &Process,
    claim: &Claim,
    save: &Save,
    items: &[i64],
    engine: Engine,
) -> Result<(), CommitError> {
    let refused = CommitError::Refused;
    let mut tx = p.begin(claim).await.map_err(refused)?;
    if engine == Engine::PositionFirst {
        p.commit(tx, claim, save).await?;
        tx = p.begin(claim).await.map_err(refused)?;
    }
    for item in items {
        let written = match engine {
            Engine::RightUnique => tx.insert("copy", *item, "").await,
            _ => tx.upsert("copy", *item, "").await,
        };
        written.map_err(refused)?;
    }
    if engine == Engine::PositionFirst {
        return tx.commit().await.map_err(refused);
    }
    p.commit(tx, claim, save).await
}

/// Explores an engine, and checks that every number was copied exactly once.
fn explore(engine: Engine, processes: usize, faults: Vec<Fault>) -> Found {
    let program = async move |p: Process| copy(p, engine).await;
    let explorer = Explorer::new(program, |sim: &Sim, _: &Case| {
        assert_eq!(sim.keys("copy"), [1, 2, 3, 4, 5, 6, 7]);
        assert!(sim.rows("copy").iter().all(|row| row.writes == 1));
    });
    let explorer = explorer.processes(processes).faults(faults);
    let found = explorer.pairs(500).find();
    println!("{engine:?} with {processes}: {found}");
    if let Some(first) = found.failures.first() {
        println!("{}: {}\n{}", first.case, first.what, first.log);
    }
    found
}

/// The last fault takes away everything about the step, also that it was split. The run is not
/// completed then, because `finish` is told which steps were begun.
#[test]
fn a_right_engine_passes() {
    let faults = [Fault::all(), vec![Fault::Failover(6)]].concat();
    for engine in [Engine::Right, Engine::RightUnique] {
        for processes in 1..=3 {
            let found = explore(engine, processes, faults.clone());
            assert_eq!((found.failed, found.missed), (0, 0));
            assert!(found.singles > 150 && found.pairs > 450);
        }
    }
}

#[test]
fn the_mistakes_of_an_engine_are_found() {
    let mistakes = [
        Engine::PositionFirst,
        Engine::ReadsAhead,
        Engine::SkipsRefused,
        Engine::RepeatsUnknown,
        Engine::IgnoresUndone,
    ];
    for engine in mistakes {
        let found = explore(engine, 1, Fault::all());
        assert!(found.failed > 0, "{engine:?}");
        assert_eq!(found.failures[0].case.faults.len(), 1, "{engine:?}");
    }
}

#[test]
fn a_missing_check_of_the_owner_is_found_with_a_second_process() {
    let frozen = || vec![Fault::FreezeBefore(50), Fault::FreezeAfter(50)];
    assert_eq!(explore(Engine::IgnoresOwner, 1, frozen()).failed, 0);
    assert!(explore(Engine::IgnoresOwner, 2, frozen()).failed > 0);
}

/// A job without a database that only succeeds if `works`.
fn explore_job(works: bool) -> Found {
    let program = async move |p: Process| -> Result<()> {
        timeout(LEASE, p.point("work")).await??;
        if works {
            Ok(())
        } else {
            Err("it never works")?
        }
    };
    Explorer::new(program, |_: &Sim, _: &Case| {})
        .fails()
        .find()
}

#[test]
fn a_job_that_has_to_fail_must_not_succeed() {
    let found = explore_job(false);
    assert_eq!((found.points, found.failed), (1, 0));
    assert!(found.pairs > 50);
    let found = explore_job(true);
    assert!(found.failed > 0);
    assert_eq!(found.failures[0].what, "start 1 did not fail");
}

#[test]
fn a_case_comes_out_the_same_way_again() {
    let [a, b] = [1, 2].map(|_| explore(Engine::RepeatsUnknown, 2, Fault::all()));
    assert_eq!((a.failed, a.failures.len()), (b.failed, b.failures.len()));
    for (a, b) in a.failures.iter().zip(&b.failures) {
        assert_eq!((&a.case, &a.what, &a.log), (&b.case, &b.what, &b.log));
    }
}
