//! Processes of both versions share their runs and are killed, and nothing is lost or done twice. With more cases than here it is
//! the program of this crate.
//!
//! `BATCHWRIGHT_PG` and `BATCHWRIGHT_MONGODB` are the addresses of servers on which this makes databases of its own.

use batchwright_upgrade::{Mongodb, Postgres, Server, play_all};
use std::thread::available_parallelism;

/// The same cases each time. They take about a minute.
const CASES: u64 = 150;

fn play<S: Server>(variable: &str) {
    let Ok(address) = std::env::var(variable) else {
        eprintln!("left out: {variable} is not set");
        return;
    };
    let program = env!("CARGO_BIN_EXE_batchwright-upgrade").into();
    // Most of the time a case waits until the lease of a dead process is over.
    let side_by_side = available_parallelism().map_or(4, |cores| cores.get().clamp(4, 8));
    let runtime = tokio::runtime::Runtime::new().expect("a runtime");
    let played = play_all::<S>(&address, program, 0..CASES, side_by_side);
    let total = runtime.block_on(played).expect("they can be played");
    total.print();
    assert!(total.wrong.is_empty(), "wrong: {:?}", total.wrong);
}

#[test]
fn r6_both_versions_share_their_runs_in_postgresql() {
    play::<Postgres>("BATCHWRIGHT_PG");
}

#[test]
fn r6_both_versions_share_their_runs_in_mongodb() {
    play::<Mongodb>("BATCHWRIGHT_MONGODB");
}
