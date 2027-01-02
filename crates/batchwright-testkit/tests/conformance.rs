//! The checks of `batchwright_testkit::conformance` on the database in memory. What it does in
//! other ways than the real ones would not be found by the tests that use it.

use batchwright::store::Counts;
use batchwright::{Error, Result};
use batchwright_testkit::conformance;
use batchwright_testkit::conformance::Database;
use batchwright_testkit::process::Process;
use batchwright_testkit::random::faulty::Faulty;
use batchwright_testkit::random::{self, Setting};
use batchwright_testkit::sim::{Sim, SimTx};
use serde_json::{Value, json};

struct Memory(Sim);

async fn database() -> Option<Memory> {
    tokio::time::pause();
    Some(Memory(Sim::new(1)))
}

impl Database for Memory {
    type Store = Process;

    async fn process(&self) -> Process {
        self.0.process("p")
    }

    async fn put(&self, tx: &mut SimTx, row: i64) -> Result<()> {
        tx.insert("rows", row, "").await
    }

    async fn put_late(&self, tx: &mut SimTx) -> Result<bool> {
        tx.insert_deferred("late", 1, "").await?;
        tx.insert_deferred("late", 1, "").await?;
        Ok(true)
    }

    async fn end(&self, tx: &mut SimTx, commit: bool) {
        let ended = if commit {
            tx.commit().await
        } else {
            tx.rollback().await
        };
        ended.expect("the transaction cannot be ended");
    }

    async fn rows(&self) -> Vec<i64> {
        let mut rows = self.0.keys("rows");
        rows.sort_unstable();
        rows
    }

    async fn table(&self, name: &str) -> Vec<Value> {
        let sim = &self.0;
        match name {
            "version" => vec![json!({ "additions": sim.additions() })],
            "run" => sim
                .runs()
                .iter()
                .map(|r| {
                    let counts = |one: fn(&Counts) -> u64| r.totals.map(|(counts, _)| one(&counts));
                    json!({
                        "run": r.run, "key": r.key, "state": r.state, "unblocked_at": r.unblocked_at.map(|at| at.as_secs_f64()),
                        "read": counts(|its| its.read), "written": counts(|its| its.written),
                        "rejected": counts(|its| its.rejected), "in_doubt": counts(|its| its.in_doubt),
                        "left_out": r.totals.map(|(_, left_out)| left_out),
                    })
                })
                .collect(),
            "start" => sim
                .starts()
                .iter()
                .map(|s| {
                    json!({
                        "run": s.run, "start": s.start, "seen_at": s.seen_at.as_secs_f64(), "ending": s.ending, "failure": s.failure,
                    })
                })
                .collect(),
            "part" => sim
                .parts()
                .iter()
                .map(|p| json!({ "run": p.run, "part": p.part, "input": p.input, "done": p.done, "sending": p.sending }))
                .collect(),
            "step" => sim.steps().iter().map(|s| json!({ "run": s.run })).collect(),
            "lease" => sim.leases().iter().map(|l| json!({ "run": l.run })).collect(),
            "reject" => sim
                .rejects()
                .iter()
                .map(|r| {
                    json!({
                        "run": r.run, "step": r.step, "part": r.part, "position": r.position, "kind": r.kind, "reason": r.reason,
                        "item": r.item,
                    })
                })
                .collect(),
            "work" => sim.works().iter().map(|w| json!({ "run": w.run, "start": w.start, "step": w.step })).collect(),
            _ => panic!("no check asks for the table {name}"),
        }
    }

    async fn set_version(&self, version: Option<i32>) {
        self.0.set_version(version);
    }

    async fn set_additions(&self, additions: i32) {
        self.0.set_additions(additions);
    }

    async fn make_older(&self) {
        self.0.make_older();
    }

    async fn prepare(store: &Process) -> Result<(), Error> {
        store.sim().prepare()
    }

    async fn set_state(&self, run: i64, state: &'static str) {
        self.0.set_state(run, state);
    }

    async fn forget_totals(&self, run: i64) {
        self.0.forget_totals(run);
    }

    fn has_a_clock_of_its_own(&self) -> bool {
        true
    }

    async fn remove(self) {}
}

conformance!(database, without a network);

/// Random jobs, whose processes die or lose an answer somewhere. See `batchwright_testkit::random` for how to run more of them.
#[tokio::test(start_paused = true)]
async fn r16_random_jobs_write_every_item_once_whatever_happens() {
    let database = async |seed| Some(Faulty::new(seed, true));
    random::write::write(random::seeds(200), &Setting::with_faults(), database).await;
}

/// The same for jobs that send.
#[tokio::test(start_paused = true)]
async fn r22_random_jobs_send_every_item_as_they_say_whatever_happens() {
    let database = async |seed| Some(Faulty::new(seed, true));
    random::send::send(random::seeds(200), &Setting::with_faults(), database).await;
}

/// The same for both, with several processes at the same time.
#[tokio::test(start_paused = true)]
async fn r11_random_jobs_are_done_by_processes_beside_each_other() {
    let database = async |seed| Faulty::new(seed, seed.is_multiple_of(2));
    random::many::side_by_side(random::seeds(200), &Setting::with_faults(), database).await;
}
