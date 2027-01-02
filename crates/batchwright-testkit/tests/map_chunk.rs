//! A function that works on all items of a chunk at once: what R17, R19, R21 and R30 of docs/rules.md mean for it.

use batchwright::store::Cause;
use batchwright::{
    Counts, Doubt, Error, ErrorKind, Job, Report, Result, Step, fatal, not_sent, passing,
};
use batchwright_testkit::explore::{Case, Explorer};
use batchwright_testkit::process::{End, Fault, Process};
use batchwright_testkit::records::records;
use batchwright_testkit::sim::{Sim, SimTx};
use std::cell::{Cell, RefCell};
use std::time::Duration;
use tokio::time::sleep;

/// Runs a job with the one step `prices`.
async fn one_step(
    p: &Process,
    work: impl AsyncFnOnce(Step<SimTx>) -> Result<Counts, Error>,
) -> Result<Report<()>, Error> {
    p.job(Job::new("job", "1"), async |cx| {
        work(cx.step("prices")).await?;
        Ok(())
    })
    .await
}

/// The same as the only thing a process does.
async fn start(
    p: Process,
    work: impl AsyncFnOnce(Step<SimTx>) -> Result<Counts, Error>,
) -> End<Report<()>> {
    p.start(async |p| one_step(&p, work).await).await
}

async fn insert(tx: &mut SimTx, items: &[i64]) -> Result<()> {
    for n in items {
        tx.insert("rows", *n, "").await?;
    }
    Ok(())
}

/// The positions and the kinds of the items that were set aside.
fn rejects(sim: &Sim) -> Vec<(i64, &'static str)> {
    let rejects = sim.rejects().into_iter();
    let rejects = rejects.map(|r| (r.position.as_i64().unwrap(), r.kind));
    rejects.collect()
}

/// The counts of the step: read, written, rejected and in doubt.
fn counts(sim: &Sim) -> [u64; 4] {
    let counts = sim.parts()[0].counts;
    [
        counts.read,
        counts.written,
        counts.rejected,
        counts.in_doubt,
    ]
}

/// A good result for each of them.
fn all_good(items: Vec<i64>) -> Result<Vec<Result<i64>>> {
    Ok(items.into_iter().map(Ok).collect())
}

/// 3 is left out, and 6 is not wanted. So the function for the chunk does not get these, and it is called once for what is left
/// of each chunk. It does not like 8, and that one is set aside.
#[tokio::test(start_paused = true)]
async fn r17_the_function_for_a_chunk_gets_what_the_others_have_made() {
    let sim = Sim::new(1);
    let calls = RefCell::new(vec![]);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(1..=13)).chunks(4).at_once(3);
        let items = items.max_rejects(2).filter_map(async |n| {
            sleep(Duration::from_millis(n as u64 % 3)).await;
            match n {
                3 => Ok(None),
                6 => Err("not wanted")?,
                n => Ok(Some(n * 10)),
            }
        });
        let items = items.map_chunk(async |items| {
            calls.borrow_mut().push(items.clone());
            let price = |n: i64| match n {
                80 => Err("it has no price".into()),
                n => Ok(n + 1),
            };
            Ok(items.into_iter().map(price).collect())
        });
        items.write(insert).await
    });
    end.await.completed();
    let expected = [
        vec![10, 20, 40],
        vec![50, 70, 80],
        vec![90, 100, 110, 120],
        vec![130],
    ];
    assert_eq!(calls.into_inner(), expected);
    assert_eq!(
        sim.keys("rows"),
        [11, 21, 41, 51, 71, 91, 101, 111, 121, 131]
    );
    assert_eq!(rejects(&sim), [(6, "work"), (8, "work")]);
    assert_eq!(sim.rejects()[1].reason, "it has no price");
    assert_eq!(counts(&sim), [13, 10, 2, 0]);
}

/// The service has no time for 2 and 5, twice. So only these two are asked about again, and only for them the function in front
/// is called again.
#[tokio::test(start_paused = true)]
async fn r19_only_the_items_that_were_busy_are_given_to_the_function_again() {
    let sim = Sim::new(1);
    let (single, together) = (RefCell::new(vec![]), RefCell::new(vec![]));
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(1..=6));
        let items = items.map(async |n| {
            single.borrow_mut().push(n);
            Ok(n)
        });
        let items = items.map_chunk(async |items| {
            together.borrow_mut().push((sim.elapsed(), items.clone()));
            let is_busy = together.borrow().len() < 3;
            let price = |n| match is_busy && [2, 5].contains(&n) {
                true => Err(passing("busy")),
                false => Ok(n),
            };
            Ok(items.into_iter().map(price).collect())
        });
        items.write(insert).await
    });
    end.await.completed();
    let together = together.into_inner();
    let calls: Vec<_> = together.iter().map(|(_, items)| items.clone()).collect();
    assert_eq!(calls, [(1..=6).collect(), vec![2, 5], vec![2, 5]]);
    assert!(together[1].0 - together[0].0 >= Duration::from_millis(200));
    assert!(together[2].0 - together[1].0 >= Duration::from_millis(800));
    assert_eq!(single.into_inner(), [1, 2, 3, 4, 5, 6, 2, 5, 2, 5]);
    assert_eq!(sim.keys("rows"), (1..=6).collect::<Vec<_>>());
}

/// 2 is always busy. With so many tries it is set aside, and the function for the chunk is called so often for it. An error of
/// the function itself is none of the tries: it says nothing about an item.
#[tokio::test(start_paused = true)]
async fn r21_an_item_of_a_chunk_has_so_many_tries() {
    for failing in [0, 4] {
        let sim = Sim::new(1);
        let (calls, left) = (RefCell::new(vec![]), Cell::new(failing));
        let end = start(sim.process("a"), async |step| {
            let items = step.read(records(1..=3)).tries(3).max_rejects(1);
            let items = items.map_chunk(async |items| {
                if left.get() > 0 {
                    left.set(left.get() - 1);
                    return Err(passing("the service is away"));
                }
                calls.borrow_mut().push(items.clone());
                let price = |n| match n {
                    2 => Err(passing("busy")),
                    n => Ok(n),
                };
                Ok(items.into_iter().map(price).collect())
            });
            items.write(insert).await
        });
        end.await.completed();
        assert_eq!(calls.into_inner(), [vec![1, 2, 3], vec![2], vec![2]]);
        assert_eq!(rejects(&sim), [(2, "work")]);
        assert_eq!(sim.rejects()[0].reason, "it was tried 3 times: busy");
    }
}

/// The function itself fails. That is about the whole chunk, so no item is set aside, whatever the limits say. What was done
/// before is saved, and the next start goes on there.
#[tokio::test(start_paused = true)]
async fn r21_an_error_for_the_whole_chunk_blames_no_item() {
    for passes in [false, true] {
        let sim = Sim::new(1);
        let (is_away, calls) = (Cell::new(true), Cell::new(0));
        let load = async |p: Process| {
            start(p, async |step| {
                let items = step
                    .read(records(1..=10))
                    .chunks(4)
                    .max_rejects(10)
                    .tries(2);
                let items = items.map_chunk(async |items| {
                    calls.set(calls.get() + 1);
                    match (items.contains(&6) && is_away.get(), passes) {
                        (true, true) => Err(passing("the service is away")),
                        (true, false) => Err("the service does not know us".into()),
                        _ => all_good(items),
                    }
                });
                items.write(insert).await
            })
            .await
        };
        let error = load(sim.process("a")).await.error();
        assert_eq!(error.kind(), ErrorKind::Function, "{error:?}");
        let text = format!("{error:?}");
        assert!(
            text.contains("cannot work on the chunk from 5 to 8: the service"),
            "{text}"
        );
        assert!(sim.rejects().is_empty());
        assert_eq!(sim.keys("rows"), [1, 2, 3, 4]);
        if passes {
            // For as long as the patience says, which is two minutes.
            assert!(sim.elapsed() > Duration::from_secs(120));
            assert!((6..=10).contains(&calls.get()), "{}", calls.get());
        } else {
            assert_eq!(calls.get(), 2);
        }
        is_away.set(false);
        load(sim.process("b")).await.completed();
        assert_eq!(sim.keys("rows"), (1..=10).collect::<Vec<_>>());
        assert!(sim.rows("rows").iter().all(|row| row.writes == 1));
    }
}

/// 7 ends the step, because no item may be set aside. What is in front of it still goes through the function for the chunk, and
/// is saved. The same is true for a fatal error, which nobody waits for.
#[tokio::test(start_paused = true)]
async fn r19_what_is_in_front_of_the_end_of_the_step_is_saved() {
    for is_fatal in [false, true] {
        for at_once in [1, 4] {
            let sim = Sim::new(1);
            let calls = RefCell::new(vec![]);
            let is_bad = Cell::new(true);
            let load = async |p: Process| {
                start(p, async |step| {
                    let items = step.read(records(1..=20)).at_once(at_once);
                    // While it works, what is behind 7 is read as well.
                    let items = items.map(async |n| {
                        sleep(Duration::from_millis(1)).await;
                        match n == 7 && is_bad.get() {
                            true if is_fatal => Err(fatal("the password is wrong")),
                            true => Err("bad")?,
                            false => Ok(n),
                        }
                    });
                    let items = items.map_chunk(async |items| {
                        calls.borrow_mut().push(items.clone());
                        all_good(items)
                    });
                    items.write(insert).await
                })
                .await
            };
            let error = load(sim.process("a")).await.error();
            assert!(
                format!("{error:?}").contains("the item at 7 failed"),
                "{error:?}"
            );
            assert_eq!(sim.keys("rows"), (1..=6).collect::<Vec<_>>());
            is_bad.set(false);
            load(sim.process("b")).await.completed();
            assert_eq!(
                calls.into_inner(),
                [(1..=6).collect::<Vec<_>>(), (7..=20).collect()]
            );
            assert_eq!(sim.keys("rows"), (1..=20).collect::<Vec<_>>());
        }
    }
}

/// A record is slow, and the chunk ends after its time. So the function for the chunk gets what is there.
#[tokio::test(start_paused = true)]
async fn r17_the_function_for_a_chunk_gets_what_is_ready_after_its_time() {
    let sim = Sim::new(1);
    let calls = RefCell::new(vec![]);
    let end = start(sim.process("a"), async |step| {
        let items = step
            .read(records(1..=9))
            .or_after(Duration::from_secs(3))
            .at_once(2);
        let items = items.map(async |n| {
            sleep(Duration::from_secs(1)).await;
            // 4 has to be tried again, and its pause ends after the time of the chunk.
            match n == 4 && sim.elapsed() < Duration::from_secs(3) {
                true => Err(passing("busy")),
                false => Ok(n),
            }
        });
        let items = items.map_chunk(async |items| {
            calls.borrow_mut().push(items.clone());
            all_good(items)
        });
        items.write(insert).await
    });
    end.await.completed();
    let calls = calls.into_inner();
    assert_eq!(calls.concat(), (1..=9).collect::<Vec<_>>());
    assert_eq!(calls[0], [1, 2, 3]);
    assert!(calls.len() < 5, "{calls:?}");
}

/// The list has to have one result for each item, in the same order. Another one would be about other items.
#[tokio::test(start_paused = true)]
async fn r30_the_function_for_a_chunk_has_to_return_one_result_for_each_item() {
    for more in [-1, 1] {
        let sim = Sim::new(1);
        let end = start(sim.process("a"), async |step| {
            let items = step.read(records(1..=3)).max_rejects(9);
            let items = items.map_chunk(async |items| {
                let results = items.len() as i64 + more;
                Ok((0..results).map(Ok).collect())
            });
            items.write(insert).await
        });
        let error = end.await.error();
        assert_eq!(error.kind(), ErrorKind::Misuse, "{error:?}");
        let what = format!(
            "the function for the chunk returned {} results for 3 items",
            3 + more
        );
        assert!(format!("{error:?}").contains(&what), "{error:?}");
        assert!(sim.rejects().is_empty() && sim.rows("rows").is_empty());
    }
}

/// There is one call for a chunk, so nothing could work at the same time. With a function for single items in front of it, or
/// behind it one that sends them, this is about those.
#[tokio::test(start_paused = true)]
async fn r30_at_once_is_refused_if_the_only_function_is_for_the_chunk() {
    for way in 0..4 {
        let sim = Sim::new(1);
        let end = start(sim.process("a"), async |step| {
            let items = step.read(records(1..=3)).at_once(2).tries(2);
            match way {
                0 => {
                    items
                        .map_chunk(async |items| all_good(items))
                        .write(insert)
                        .await
                }
                1 => {
                    let items = items.map(async |n| Ok(n));
                    items
                        .map_chunk(async |items| all_good(items))
                        .write(insert)
                        .await
                }
                2 => {
                    let items = items.map_chunk(async |items| all_good(items));
                    items.send_one(Doubt::Resend, async |_, _| Ok(())).await
                }
                _ => {
                    let items = items.map_chunk(async |items| all_good(items));
                    items.send(Doubt::Resend, async |_, _| Ok(())).await
                }
            }
        });
        let end = end.await;
        if [1, 2].contains(&way) {
            end.completed();
            continue;
        }
        let error = end.error();
        assert_eq!(error.kind(), ErrorKind::Misuse, "{error:?}");
        assert!(format!("{error:?}").contains("`at_once`"), "{error:?}");
        assert!(sim.parts().is_empty());
    }
}

/// The first start dies while 1 to 4 are on their way. So the next one begins with a chunk of these, and the function works on
/// them again.
#[tokio::test(start_paused = true)]
async fn r22_the_function_for_a_chunk_works_on_items_in_doubt_again() {
    for doubt in [Doubt::Resend, Doubt::Record] {
        let sim = Sim::new(1);
        let calls = RefCell::new(vec![]);
        let mail = async |p: Process| {
            start(p.clone(), async |step| {
                let items = step.read(records(1..=9)).chunks(4).max_rejects(1);
                let items = items.map_chunk(async |items| {
                    calls.borrow_mut().push(items.clone());
                    let price = |n| match n {
                        // It had a price when it went out.
                        3 if calls.borrow().len() > 1 => Err("it has no price".into()),
                        n => Ok(n),
                    };
                    Ok(items.into_iter().map(price).collect())
                });
                let send = async |n: &i64, again| {
                    p.deliver(&[*n], again).await.map_err(passing)?;
                    match n {
                        8 => Err(not_sent("no address")),
                        _ => Ok(()),
                    }
                };
                items.at_once(4).send_one(doubt, send).await
            })
            .await
        };
        let a = sim.process("a").on("deliver", 4, Fault::DieAfter);
        assert!(mail(a).await.died());
        let b = mail(sim.process("b")).await;
        let all = [
            vec![1, 2, 3, 4],
            vec![1, 2, 3, 4],
            vec![5, 6, 7, 8],
            vec![9],
        ];
        if doubt == Doubt::Resend {
            // 3 is a bad one now, and 8 is one too many.
            b.error();
            assert_eq!(calls.into_inner(), all[..3]);
            assert_eq!(rejects(&sim), [(3, "work")]);
        } else {
            b.completed();
            assert_eq!(calls.into_inner(), all);
            let mut rejects = rejects(&sim);
            rejects.sort();
            let doubts = [1, 2, 3, 4].map(|n| (n, "doubt"));
            assert_eq!(rejects, [&doubts[..], &[(8, "send")]].concat());
        }
    }
}

/// The service for the chunk can fail as a whole, and is busy for 3 and 10 once in every start. 5 is a bad one. Whatever
/// happens, each of the others is written once.
#[test]
fn r19_every_item_of_a_chunk_has_one_end_whatever_happens() {
    for (at_once, time) in [(1, None), (3, None), (3, Some(10))] {
        let program = move |p: Process| async move {
            let busy = RefCell::new(vec![3, 10]);
            one_step(&p, async |step| {
                let items = step.read(p.numbers(1..=12)).chunks(5).at_once(at_once);
                let items = match time {
                    Some(time) => items.or_after(Duration::from_millis(time)),
                    None => items,
                };
                let items = items.max_rejects(1).map(async |n| {
                    sleep(Duration::from_millis(n as u64 % 3)).await;
                    Ok(n)
                });
                let items = items.map_chunk(async |items| {
                    p.point("prices").await.map_err(passing)?;
                    let price = |n| {
                        let mut busy = busy.borrow_mut();
                        if let Some(at) = busy.iter().position(|m| *m == n) {
                            busy.remove(at);
                            return Err(passing("busy"));
                        }
                        match n {
                            5 => Err("it has no price".into()),
                            n => Ok(n),
                        }
                    };
                    Ok(items.into_iter().map(price).collect())
                });
                items.write(insert).await
            })
            .await
        };
        let explorer = Explorer::new(program, |sim: &Sim, _: &Case| {
            assert!(sim.rows("rows").iter().all(|row| row.writes == 1));
            assert_eq!(sim.keys("rows"), [1, 2, 3, 4, 6, 7, 8, 9, 10, 11, 12]);
            assert_eq!(rejects(sim), [(5, "work")]);
            assert_eq!(counts(sim), [12, 11, 1, 0]);
        });
        explorer.pairs(300).run();
    }
}

/// The database refuses one of the items that the function has made. It is looked for as always, and the function is not called
/// again for that.
#[tokio::test(start_paused = true)]
async fn r21_a_bad_item_is_looked_for_without_calling_the_function_again() {
    let sim = Sim::new(1);
    let calls = Cell::new(0);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(1..=20)).max_rejects(1);
        let items = items.map_chunk(async |items| {
            calls.set(calls.get() + 1);
            all_good(items)
        });
        let write = async |tx: &mut SimTx, items: &[i64]| {
            if items.contains(&13) {
                tx.fail(Cause::Data).await?;
            }
            insert(tx, items).await
        };
        items.write(write).await
    });
    end.await.completed();
    assert_eq!(calls.get(), 1);
    assert_eq!(rejects(&sim), [(13, "write")]);
    assert_eq!(counts(&sim), [20, 19, 1, 0]);
}

/// The same with a database that has no savepoints, such as MongoDB.
mod without_savepoints {
    batchwright_testkit::without_savepoints! { "map_chunk.rs":
        r21_an_item_of_a_chunk_has_so_many_tries
        r21_an_error_for_the_whole_chunk_blames_no_item
        r21_a_bad_item_is_looked_for_without_calling_the_function_again
    }
}
