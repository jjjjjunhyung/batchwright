//! What the chaos has found, each as a small test that does not depend on chance.
//!
//! They need the databases of the other tests, in `BATCHWRIGHT_PG` and `BATCHWRIGHT_MONGODB`. Those on MySQL and MariaDB are skipped without
//! `BATCHWRIGHT_MYSQL` and `BATCHWRIGHT_MARIADB`.

use crate::db::Db;
use crate::mongo::Mongodb;
use crate::mysql::MySql;
use crate::plan::{Case, Cut, Into, Kind};
use crate::postgres::Postgres;
use crate::relay::{Protocol, Relay};
use crate::scene::server;
use crate::trace::now;
use batchwright::{Cx, ErrorKind, Job, Report, Result};
use futures_util::future::join_all;
use mongodb::Client;
use mongodb::bson::{Document, doc};
use std::collections::BTreeMap;
use std::future::pending;
use std::mem::forget;
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::thread;
use std::time::Duration;
use tokio::runtime::Builder;
use tokio::sync::Notify;
use tokio::time::{sleep, timeout};

/// Runs a test on all databases.
macro_rules! on_all {
    ($($test:ident)*) => { $(
        mod $test {
            use super::*;

            #[tokio::test(flavor = "multi_thread")]
            async fn postgres() {
                super::$test::<Postgres>("BATCHWRIGHT_PG").await.unwrap();
            }

            #[tokio::test(flavor = "multi_thread")]
            async fn mongodb() {
                super::$test::<Mongodb>("BATCHWRIGHT_MONGODB").await.unwrap();
            }

            #[tokio::test(flavor = "multi_thread")]
            async fn mysql() {
                if has("BATCHWRIGHT_MYSQL") {
                    super::$test::<MySql>("BATCHWRIGHT_MYSQL").await.unwrap();
                }
            }

            #[tokio::test(flavor = "multi_thread")]
            async fn mariadb() {
                if has("BATCHWRIGHT_MARIADB") {
                    super::$test::<MySql>("BATCHWRIGHT_MARIADB").await.unwrap();
                }
            }
        }
    )* };
}

/// Whether there is such a server.
fn has(variable: &str) -> bool {
    std::env::var_os(variable).is_some()
}

on_all! {
    r02_two_starts_at_once_both_end_well
    r13_steps_inside_of_a_part_set_the_count_back
    r14_a_part_that_failed_is_not_taken_again
    r15_a_lost_split_holds_nobody_up
    r15_a_lost_end_holds_nobody_up
    r15_an_end_that_stops_half_way_holds_nobody_up
    r15_a_first_statement_without_an_answer_holds_nobody_up
    r15_a_lost_rollback_holds_nobody_up
    r15_a_first_statement_that_arrives_late_holds_nobody_up
    r15_connections_without_an_answer_are_replaced
    r15_connections_that_are_never_ready_hold_nobody_up
    the_lease_of_a_done_part_goes_away
}

struct Place<D> {
    url: String,
    /// Straight to the database.
    db: D,
    /// The way that is hurt, and its address.
    far: D,
    through: String,
    relay: Relay,
    case: Case,
}

impl<D: Db> Place<D> {
    async fn new(variable: &str, name: &str) -> Result<Self> {
        let url = std::env::var(variable).map_err(|_| format!("{variable} is not set"))?;
        // The tests for MongoDB have no database in their address.
        let url = D::for_tests(&url.replace("/?", "/chaos?")).await?;
        let case = Case {
            name: format!("{name}_{}", now().replace('.', "_")),
            seed: 0,
            kind: Kind::Steps,
            rows: 0,
            parts: 1,
            unique: true,
            each: false,
            into: Into::Table,
            lease: 1000,
        };
        let db = D::connect(&url, "found").await?;
        db.prepare().await?;
        db.make_tables(&case).await?;
        let relay = Relay::open(server(&url), Protocol::of(&url), BTreeMap::new()).await?;
        let through = url.replacen(server(&url), &format!("127.0.0.1:{}", relay.port), 1);
        let far = D::connect(&through, "found").await?;
        Ok(Place {
            url,
            db,
            far,
            through,
            relay,
            case,
        })
    }

    fn job(&self) -> Job {
        job(&self.case.name)
    }

    async fn end(self) -> Result<()> {
        // A transaction that is still open would hold the tables.
        self.relay.away(true);
        self.db.drop_tables(&self.case).await
    }
}

fn job(key: &str) -> Job {
    Job::new("chaos", key)
        .lease(Duration::from_secs(1))
        .patience(Duration::from_secs(10))
        .stall_limit(Duration::from_secs(3))
}

/// Runs a start on a runtime of its own, as in a process of its own.
fn alone<T>(start: impl Future<Output = Result<T>>) -> Result<T> {
    let runtime = Builder::new_current_thread().enable_all().build()?;
    runtime.block_on(start)
}

/// Two processes often do the same thing at the same moment. Then one of them must not fail.
async fn r02_two_starts_at_once_both_end_well<D: Db>(variable: &str) -> Result<()> {
    let place = Place::<D>::new(variable, "r02").await?;
    async fn steps<D: Db>(cx: Cx<D::Tx>) -> Result<i64> {
        let mut sum = 0;
        for i in 0..5 {
            sum += cx.step(format!("step {i}")).run(async |_| Ok(i)).await?;
        }
        Ok(sum)
    }
    let start = async |key: String| job(&key).run(place.db.store(), steps::<D>).await;
    let keys = (0..40).map(|i| format!("{}_{}", place.case.name, i / 2));
    let ended: Vec<Result<Report<i64>, _>> = join_all(keys.map(start)).await;
    let failed: Vec<_> = ended
        .iter()
        .filter_map(|ended| ended.as_ref().err())
        .collect();
    assert!(
        failed.is_empty(),
        "{} of 40 failed: {failed:?}",
        failed.len()
    );
    place.end().await
}

/// Each start saves one step inside of the part, and then it vanishes.
async fn r13_steps_inside_of_a_part_set_the_count_back<D: Db>(variable: &str) -> Result<()> {
    let place = Place::<D>::new(variable, "r13").await?;
    let start = async |life: i32| {
        let db = D::connect(&place.url, "found").await?;
        let vanish = Notify::new();
        let ended = place.job().run(db.store(), async |cx| {
            let parts = cx.step("parts").parts(async || Ok(vec![0]));
            let parts = parts.each(1, async |part, _: i64| {
                for i in 0..8 {
                    let step = part.step(format!("step {i}"));
                    let work = step.run(async |_| {
                        if i > life {
                            vanish.notify_one();
                            pending::<()>().await;
                        }
                        Ok(())
                    });
                    work.await?;
                }
                Ok(())
            });
            parts.await?;
            Ok(())
        });
        tokio::select! {
            ended = ended => Ok(ended.map(|_| ())?),
            () = vanish.notified() => Ok(()),
        }
    };
    for life in 0..8 {
        // Nothing is given back, because the runtime ends together with the start.
        let lived = thread::scope(|scope| scope.spawn(|| alone(start(life))).join().unwrap());
        lived.map_err(|e| format!("after {life} starts that saved something: {e}"))?;
    }
    place.end().await
}

/// Many at once, because it also depends on which answer of the database comes first.
async fn r14_a_part_that_failed_is_not_taken_again<D: Db>(variable: &str) -> Result<()> {
    let place = Place::<D>::new(variable, "r14").await?;
    let calls = AtomicU32::new(0);
    let start = async |i: i32| {
        let job = job(&format!("{}_{i}", place.case.name));
        let ended = job.run(place.db.store(), async |cx| {
            let parts = cx.step("parts").parts(async || Ok(vec![0]));
            // The second loop finds no part, and waits for the one of the first.
            parts
                .each(2, async |_, _: i64| {
                    calls.fetch_add(1, Relaxed);
                    sleep(Duration::from_millis(300)).await;
                    Err("it does not work".into())
                })
                .await?;
            Ok(())
        });
        ended.await.unwrap_err().kind()
    };
    assert_eq!(
        join_all((0..20).map(start)).await,
        [ErrorKind::Function; 20]
    );
    assert_eq!(calls.load(Relaxed), 20);
    place.end().await
}

/// The commit that saves the split never arrives.
async fn r15_a_lost_split_holds_nobody_up<D: Db>(variable: &str) -> Result<()> {
    let place = Place::<D>::new(variable, "r15a").await?;
    let ended = place.job().run(place.far.store(), async |cx| {
        let parts = cx.step("parts").parts(async || {
            place.relay.cut_next(Cut::Before);
            Ok(vec![0])
        });
        parts
            .each(1, async |part, _: i64| {
                part.run(async |_| Ok(())).await?;
                Ok(())
            })
            .await?;
        Ok(())
    });
    let _ = ended.await?;
    place.end().await
}

/// The commit that completes the run never arrives.
async fn r15_a_lost_end_holds_nobody_up<D: Db>(variable: &str) -> Result<()> {
    end_with(Cut::Before, Place::<D>::new(variable, "r15b").await?).await
}

/// The same, but the database is not told that the connection is lost. This is what happens when
/// the network or the machine of the process fails.
async fn r15_an_end_that_stops_half_way_holds_nobody_up<D: Db>(variable: &str) -> Result<()> {
    end_with(Cut::Deaf, Place::<D>::new(variable, "r15f").await?).await
}

async fn end_with<D: Db>(cut: Cut, place: Place<D>) -> Result<()> {
    let ended = place.job().run(place.far.store(), async |cx| {
        cx.step("one").run(async |_| Ok(())).await?;
        place.relay.cut_next(cut);
        Ok(())
    });
    let _ = ended.await?;
    place.end().await
}

/// The first start never hears whether its insert worked, and fails after its stall limit. The next
/// one inserts the same row.
async fn r15_a_first_statement_without_an_answer_holds_nobody_up<D: Db>(
    variable: &str,
) -> Result<()> {
    let place = Place::<D>::new(variable, "r15c").await?;
    let table = place.case.table("out");
    let start = async |db: &D, hurt: bool| {
        let started = place.job().run(db.store(), async |cx| {
            let step = cx.step("one").tx(async |tx| {
                if hurt {
                    place.relay.mute();
                }
                db.insert(tx, &table, &[(1, 1)]).await
            });
            Ok(step.await?)
        });
        started.await
    };
    let first = start(&place.far, true).await;
    assert_eq!(first.unwrap_err().kind(), ErrorKind::Stalled);
    let _ = start(&place.db, false).await?;
    assert_eq!(place.db.rows(&table).await?, [(1, 1)]);
    place.end().await
}

/// The connections break in the middle of a transaction, for longer than a lease. So the rollback
/// is given up, and the next try inserts the same row.
async fn r15_a_lost_rollback_holds_nobody_up<D: Db>(variable: &str) -> Result<()> {
    let place = Place::<D>::new(variable, "r15d").await?;
    let (table, tries, sent) = (place.case.table("out"), AtomicU32::new(0), Notify::new());
    let job = place.job().stall_limit(Duration::from_secs(20));
    let ended = job.run(place.far.store(), async |cx| {
        let step = cx.step("one").tx(async |tx| {
            place.far.insert(tx, &table, &[(1, 1)]).await?;
            if tries.fetch_add(1, Relaxed) == 0 {
                // Without an answer, the next insert is under way when the connection breaks.
                place.relay.mute();
                sent.notify_one();
            }
            place.far.insert(tx, &table, &[(2, 2)]).await
        });
        Ok(step.await?)
    });
    let outage = async {
        sent.notified().await;
        sleep(Duration::from_millis(100)).await;
        place.relay.away(true);
        sleep(Duration::from_millis(2500)).await;
        place.relay.away(false);
    };
    let _ = tokio::join!(ended, outage).0?;
    assert_eq!(place.db.rows(&table).await?, [(1, 1), (2, 2)]);
    place.end().await
}

/// The first statement of a function arrives when the part has a new owner already, and its process
/// was frozen meanwhile. Then nobody is there to end the transaction.
async fn r15_a_first_statement_that_arrives_late_holds_nobody_up<D: Db>(
    variable: &str,
) -> Result<()> {
    let place = Place::<D>::new(variable, "r15h").await?;
    let table = place.case.table("out");
    let freeze = async || -> Result<()> {
        let (db, sent) = (D::connect(&place.through, "found").await?, Notify::new());
        let ended = place.job().run(db.store(), async |cx| {
            let step = cx.step("one").tx(async |tx| {
                place.relay.silence(true);
                sent.notify_one();
                db.insert(tx, &table, &[(1, 1)]).await
            });
            Ok(step.await?)
        });
        let on_its_way = async {
            sent.notified().await;
            sleep(Duration::from_millis(100)).await;
        };
        let mut ended = Box::pin(ended);
        tokio::select! {
            ended = &mut ended => panic!("it should not end: {ended:?}"),
            () = on_its_way => {}
        }
        // Its connections stay open, and nobody listens to them any more.
        forget(ended);
        Ok(())
    };
    let process = || {
        let runtime = Builder::new_current_thread().enable_all().build()?;
        let frozen = runtime.block_on(freeze());
        forget(runtime);
        frozen
    };
    thread::scope(|scope| scope.spawn(process).join().unwrap())?;

    let new = place.job().run(place.db.store(), async |cx| {
        let step = cx.step("one").tx(async |tx| {
            place.relay.silence(false);
            sleep(Duration::from_millis(200)).await;
            place.db.insert(tx, &table, &[(1, 1)]).await
        });
        Ok(step.await?)
    });
    let _ = new.await?;
    assert_eq!(place.db.rows(&table).await?, [(1, 1)]);
    place.end().await
}

/// Again and again all open connections are lost without a word. New ones work.
async fn r15_connections_without_an_answer_are_replaced<D: Db>(variable: &str) -> Result<()> {
    let place = Place::<D>::new(variable, "r15e").await?;
    let ended = place.job().run(place.far.store(), async |cx| {
        for i in 0..12 {
            place.relay.deafen();
            cx.step(format!("step {i}")).run(async |_| Ok(())).await?;
        }
        Ok(())
    });
    let _ = ended.await?;
    place.end().await
}

/// Connections are lost, and new ones are accepted but never get an answer. The driver of MongoDB
/// waits for these without end, and makes no others if there are two of them. The start has to end
/// all the same, so that somebody else can go on.
async fn r15_connections_that_are_never_ready_hold_nobody_up<D: Db>(variable: &str) -> Result<()> {
    let place = Place::<D>::new(variable, "r15f").await?;
    let start = async |db: &D, hurt: bool| {
        let job = place.job().patience(Duration::from_secs(2));
        let started = job.run(db.store(), async |cx| {
            for i in 0..8 {
                let work = cx.step(format!("step {i}")).run(async |_| {
                    // The first steps give the heartbeat the time to make its own connection.
                    if hurt && i >= 4 {
                        place.relay.cut_next(Cut::Stall);
                    }
                    sleep(Duration::from_millis(200)).await;
                    Ok(())
                });
                work.await?;
            }
            Ok(())
        });
        started.await
    };
    let first = timeout(Duration::from_secs(60), start(&place.far, true)).await;
    assert!(first.is_ok(), "it still waits after 60 s");
    let _ = start(&place.db, false).await?;
    place.end().await
}

/// Two processes come to a new step at once, and both make its part. One is slow: when its lease
/// arrives, the other one is done with the part and has removed the lease. In PostgreSQL all of this
/// is one transaction.
#[tokio::test(flavor = "multi_thread")]
async fn the_lease_of_a_done_part_is_not_made_again() -> Result<()> {
    let place = Place::<Mongodb>::new("BATCHWRIGHT_MONGODB", "again").await?;
    let start = async |db: &Mongodb| {
        let started = place.job().run(db.store(), async |cx| {
            Ok(cx.step("one").run(async |_| Ok(())).await?) //
        });
        started.await
    };
    place
        .relay
        .hold(b"\x02insert\0\x12\0\0\0batchwright_lease\0");
    let fast = async {
        place.relay.holds().await;
        let ended = start(&place.db).await;
        place.relay.let_go();
        ended
    };
    let (slow, fast) = tokio::join!(start(&place.far), fast);
    let _ = (slow?, fast?);
    assert_eq!(place.db.kept(&place.case.name).await?.leases, 0);
    place.end().await
}

/// A process was killed when its first statement was about to arrive, and the part had a new owner already. The chaos took
/// the transaction for one that is in the way of others.
#[tokio::test(flavor = "multi_thread")]
async fn a_transaction_is_not_left_open_if_it_has_only_begun() -> Result<()> {
    let place = Place::<Mongodb>::new("BATCHWRIGHT_MONGODB", "begun").await?;
    let db = Mongodb::connect(&place.url, &format!("{}-0", place.case.name)).await?;
    let table = place.case.table("out");
    let open = async || -> Result<Vec<bool>> {
        let left = place.db.left_open(&place.case).await?;
        Ok(left.values().map(|left| left.may_have_only_begun).collect())
    };
    // From 7.0 on the server does not say what was done in a transaction. So these can all have only begun, and the log of the process says
    // whether it was like that.
    let (begun, more) = match place.db.version().await? {
        ..=6 => (vec![], vec![false]),
        _ => (vec![true], vec![true]),
    };
    let ended = place.job().run(db.store(), async |cx| {
        let step = cx.step("one").tx(async |tx| {
            let begun = open().await?;
            db.insert(tx, &table, &[(1, 1)]).await?;
            Ok((begun, open().await?))
        });
        Ok(step.await?)
    });
    assert_eq!(ended.await?.value, (begun.clone(), more.clone()));

    // With a client of its own the session is new, so the server does not know it before the first one of these.
    let address = format!("{}&appName={}-1", place.url, place.case.name);
    let client = Client::with_uri_str(address).await?;
    let rows = client.database("chaos").collection::<Document>(&table);
    let mut session = client.start_session().await?;
    for id in 2..5 {
        session.start_transaction().await?;
        let mut seen = vec![open().await?];
        rows.find_one(doc! {}).session(&mut session).await?;
        seen.push(open().await?);
        rows.find_one(doc! {}).session(&mut session).await?;
        seen.push(open().await?);
        let row = doc! { "id": id, "n": 1 };
        rows.insert_one(row).session(&mut session).await?;
        seen.push(open().await?);
        session.abort_transaction().await?;
        seen.push(open().await?);
        let none = || vec![];
        let expected = [none(), begun.clone(), more.clone(), more.clone(), none()];
        assert_eq!(seen, expected, "{id}");
    }
    place.end().await
}

/// The commit that ends a part arrives, but its answer does not.
async fn the_lease_of_a_done_part_goes_away<D: Db>(variable: &str) -> Result<()> {
    let place = Place::<D>::new(variable, "lease").await?;
    let ended = place.job().run(place.far.store(), async |cx| {
        let parts = cx.step("parts").parts(async || Ok(vec![1, 2]));
        parts
            .each(1, async |part, i: i64| {
                let work = part.run(async |_| {
                    if i == 2 {
                        place.relay.cut_next(Cut::After);
                    }
                    Ok(i)
                });
                work.await?;
                Ok(())
            })
            .await?;
        Ok(())
    });
    let _ = ended.await?;
    assert_eq!(place.db.kept(&place.case.name).await?.leases, 0);
    place.end().await
}
