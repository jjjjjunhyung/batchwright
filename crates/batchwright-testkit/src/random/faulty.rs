//! The simulated database, with processes that have bad luck: a call fails, its answer gets lost, or the process dies in the middle.

use super::{Random, lock};
use crate::conformance::Database;
use crate::process::{Fault, Process};
use crate::sim::{Sim, SimTx};
use batchwright::store::Cause;
use batchwright::{Error, Result};
use serde_json::Value;
use std::sync::Mutex;

/// A [`Sim`] for one case.
#[allow(missing_debug_implementations)]
pub struct Faulty {
    sim: Sim,
    random: Mutex<Random>,
    faults: Vec<Fault>,
}

impl Faulty {
    /// The seed is for the time that everything takes, and for the faults. Two of four seeds have a database without savepoints.
    pub fn new(seed: u64, can_freeze: bool) -> Self {
        // A failover can take back what was done, and no rule promises anything then. And who is frozen in the middle of
        // sending goes on when it wakes up, although others may have sent the same.
        let can_happen = |fault: &Fault| match fault {
            Fault::Failover(_) => false,
            Fault::FreezeBefore(_) | Fault::FreezeAfter(_) => can_freeze,
            _ => true,
        };
        let sim = Sim::new(seed);
        sim.set_savepoints(seed % 4 < 2);
        Faulty {
            sim,
            random: Mutex::new(Random(seed)),
            faults: Fault::all().into_iter().filter(can_happen).collect(),
        }
    }
}

impl Database for Faulty {
    type Store = Process;

    async fn process(&self) -> Process {
        self.sim.process("lucky")
    }

    async fn unlucky(&self) -> Process {
        let process = self.sim.process("unlucky");
        let mut random = lock(&self.random);
        match random.one_in(3) {
            true => process,
            false => process.at(1 + random.below(50) as usize, random.pick(&self.faults)),
        }
    }

    fn had_luck(&self, store: &Process) -> bool {
        store.points().iter().all(|point| point.fault.is_none())
    }

    async fn live<T>(&self, store: &Process, work: impl Future<Output = T>) -> Option<T> {
        store.live(work).await
    }

    async fn put(&self, tx: &mut SimTx, row: i64) -> Result<()> {
        tx.insert("rows", row, "").await
    }

    async fn put_late(&self, tx: &mut SimTx) -> Result<bool> {
        tx.insert_deferred("late", 1, "").await?;
        tx.insert_deferred("late", 1, "").await?;
        Ok(true)
    }

    async fn put_behind(&self, tx: &mut SimTx, row: i64, other: i64) -> Result<bool> {
        if tx.get("rows", other).await?.is_none() {
            tx.fail(Cause::Data).await?;
        }
        self.put(tx, row).await?;
        Ok(true)
    }

    async fn isolate(&self, tx: &mut SimTx) -> Result<()> {
        tx.isolate().await
    }

    async fn end(&self, _: &mut SimTx, _: bool) {
        unreachable!("no random job ends its transaction")
    }

    async fn rows(&self) -> Vec<i64> {
        let mut rows = self.sim.keys("rows");
        rows.sort_unstable();
        rows
    }

    async fn table(&self, name: &str) -> Vec<Value> {
        unreachable!("no random job asks for the table {name}")
    }

    async fn set_version(&self, _: Option<i32>) {
        unreachable!("no random job changes the version")
    }

    async fn set_additions(&self, _: i32) {
        unreachable!("no random job changes the version")
    }

    async fn make_older(&self) {
        unreachable!("no random job changes the version")
    }

    async fn prepare(_: &Process) -> Result<(), Error> {
        unreachable!("no random job makes the tables")
    }

    async fn set_state(&self, _: i64, _: &'static str) {
        unreachable!("no random job changes a run")
    }

    async fn forget_totals(&self, _: i64) {
        unreachable!("no random job changes a run")
    }

    async fn remove(self) {}
}
