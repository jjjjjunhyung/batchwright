//! One call for each item, and items that get no answer: R22 to R24 of docs/rules.md, and what R17, R19, R21 and R30 mean for them.

use batchwright::store::Cause;
use batchwright::{
    Counts, Cx, Doubt, Error, ErrorKind, Job, Part, Report, Result, Step, not_sent, passing,
};
use batchwright_testkit::explore::{Case, Explorer};
use batchwright_testkit::process::{End, Fault, Process};
use batchwright_testkit::records::records;
use batchwright_testkit::sim::{Sim, SimTx};
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;
use tokio::time::sleep;

/// Runs a job with the one step `mails`.
async fn one_step(
    p: &Process,
    work: impl AsyncFnOnce(Step<SimTx>) -> Result<Counts, Error>,
) -> Result<Report<()>, Error> {
    p.job(Job::new("mail", "1"), async |cx| {
        work(cx.step("mails")).await?;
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

/// The items that a process has sent, in their order.
fn sent_by(sim: &Sim, process: &str) -> Vec<i64> {
    let sent = sim.sent().into_iter().filter(|s| s.process == process);
    let mut sent: Vec<_> = sent.map(|s| s.item).collect();
    sent.sort();
    sent
}

/// The positions and kinds of what is in the table of rejects, in their order.
fn rejects(sim: &Sim) -> Vec<(i64, &'static str)> {
    let rejects = sim.rejects().into_iter();
    let rejects = rejects.map(|r| (r.position.as_i64().unwrap(), r.kind));
    let mut rejects: Vec<_> = rejects.collect();
    rejects.sort();
    rejects
}

fn doubts(items: impl IntoIterator<Item = i64>) -> Vec<(i64, &'static str)> {
    items.into_iter().map(|n| (n, "doubt")).collect()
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

/// How many items were noted as on their way out, at most.
fn noted(sim: &Sim) -> usize {
    let note = sim.parts()[0].sending.clone().unwrap_or_default();
    note["maybe"].as_array().map_or(0, Vec::len)
}

// ----- one call for each item -----

/// Unless `chunks` says something else, a chunk has as many items as go out at the same time. So after a crash no more than
/// these are in doubt, and all items go out with calls that never are more than `at_once`.
#[tokio::test(start_paused = true)]
async fn r22_a_crash_leaves_no_more_in_doubt_than_what_goes_out_at_once() {
    for (chunks, in_doubt) in [(None, 5), (Some(12), 12)] {
        let sim = Sim::new(1);
        let (now, most) = (Cell::new(0), Cell::new(0));
        let mail = async |p: Process| {
            let send = async |n: &i64, _| {
                now.set(now.get() + 1);
                most.set(most.get().max(now.get()));
                let sent = p.deliver(&[*n], false).await;
                now.set(now.get() - 1);
                sent
            };
            one_step(&p, async |step| {
                let items = step.read(records(1..=30)).at_once(5);
                let items = match chunks {
                    Some(chunks) => items.chunks(chunks),
                    None => items,
                };
                items.send_one(Doubt::Record, send).await
            })
            .await
        };
        let a = sim.process("a").on("deliver", 13, Fault::DieBefore);
        assert!(a.start(mail).await.died());
        assert_eq!((noted(&sim), most.get()), (in_doubt, 5), "{chunks:?}");
        now.set(0);
        sim.process("b").start(mail).await.completed();
        let doubtful = rejects(&sim);
        assert_eq!(doubtful.len(), in_doubt);
        // Nothing went out twice, and what did not go out for certain is recorded.
        let sent: Vec<_> = sim.sent().iter().map(|sent| sent.item).collect();
        assert_eq!(sent.len(), sent.iter().collect::<BTreeSet<_>>().len());
        let all = sent.into_iter().chain(doubtful.into_iter().map(|(n, _)| n));
        assert_eq!(all.collect::<BTreeSet<_>>(), (1..=30).collect());
        let written = 30 - in_doubt as u64;
        assert_eq!(counts(&sim), [30, written, 0, in_doubt as u64]);
    }
}

/// One in twenty calls takes 200 ms and the others 5. In a chunk of 20 all of them wait for that one. In one of 400 the places
/// are free again as soon as a call has its answer.
#[tokio::test(start_paused = true)]
async fn r17_a_place_is_free_again_as_soon_as_its_call_has_an_answer() {
    let mut times = vec![];
    for chunks in [20, 400] {
        let sim = Sim::new(1);
        let end = start(sim.process("a"), async |step| {
            let send = async |n: &i64, _| {
                sleep(Duration::from_millis(if n % 20 == 3 { 200 } else { 5 })).await;
                Ok(())
            };
            let items = step.read(records(1..=400)).at_once(20).chunks(chunks);
            items.send_one(Doubt::Resend, send).await
        });
        end.await.completed();
        assert_eq!(counts(&sim), [400, 400, 0, 0]);
        times.push(sim.elapsed().as_millis());
    }
    assert!(times[0] > 4000, "{times:?}");
    assert!(times[1] < 500, "{times:?}");
}

/// The service is away for three seconds. Once as many calls in a row have failed as go out at the same time, the others are
/// left alone.
#[tokio::test(start_paused = true)]
async fn r19_no_other_item_goes_out_while_the_service_is_away() {
    let sim = Sim::new(1);
    let calls = RefCell::new(BTreeMap::<i64, u32>::new());
    let end = start(sim.process("a"), async |step| {
        let send = async |n: &i64, again: bool| {
            assert!(!again);
            *calls.borrow_mut().entry(*n).or_default() += 1;
            sleep(Duration::from_millis(10)).await;
            match sim.elapsed() < Duration::from_secs(3) {
                true => Err(passing(not_sent("away"))),
                false => Ok(()),
            }
        };
        let items = step.read(records(1..=100)).at_once(5).chunks(50);
        items.send_one(Doubt::Record, send).await
    });
    end.await.completed();
    let calls = calls.into_inner();
    assert_eq!(calls.len(), 100);
    // There are three rounds while it is away. In each of them five calls have failed before the last four end that were begun
    // meanwhile.
    let more: u32 = calls.values().map(|calls| calls - 1).sum();
    assert!(more <= 3 * 9, "{more}");
    assert!(calls.range(10..).all(|(_, calls)| *calls == 1), "{calls:?}");
    assert_eq!(counts(&sim), [100, 100, 0, 0]);
}

/// 6 has no address, and no item may be set aside. 3 is busy twice. So what is behind 6 does not go out, also not while 3 is
/// tried again.
#[tokio::test(start_paused = true)]
async fn r19_behind_an_item_that_ends_the_step_no_other_one_goes_out() {
    let sim = Sim::new(1);
    let (busy, has_address) = (Cell::new(2), Cell::new(false));
    let mail = async |p: Process| {
        let send = async |n: &i64, again| match n {
            6 if !has_address.get() => Err(not_sent("no address"))?,
            3 if busy.replace(busy.get() - 1) > 0 => Err(passing(not_sent("busy")))?,
            n => p.deliver(&[*n], again).await,
        };
        one_step(&p, async |step| {
            let items = step.read(records(1..=20)).at_once(1).chunks(10);
            items.send_one(Doubt::Record, send).await
        })
        .await
    };
    for name in ["a", "b"] {
        let error = sim.process(name).start(mail).await.error();
        let text = format!("{error:?}");
        assert!(
            text.contains("the item at 6 cannot be sent: no address"),
            "{text}"
        );
        assert_eq!(sent_by(&sim, "a"), [1, 2, 3, 4, 5]);
        assert!(sent_by(&sim, "b").is_empty());
        assert_eq!(counts(&sim), [5, 5, 0, 0]);
        assert!(sim.rejects().is_empty());
    }
    has_address.set(true);
    sim.process("c").start(mail).await.completed();
    assert_eq!(sent_by(&sim, "c"), (6..=20).collect::<Vec<_>>());
    assert_eq!(counts(&sim), [20, 20, 0, 0]);
}

/// The functions of items work in front of the calls, and `at_once` is the number for both. 4 is left out, 5 is not wanted, and
/// 7 has no address.
#[tokio::test(start_paused = true)]
async fn r17_functions_and_calls_share_the_number_of_what_works_at_once() {
    let sim = Sim::new(1);
    let most = [Cell::new(0), Cell::new(0)];
    let now = [Cell::new(0), Cell::new(0)];
    let count = async |which: usize| {
        now[which].set(now[which].get() + 1);
        most[which].set(most[which].get().max(now[which].get()));
        // Nothing goes out while a function works on an item of the same step.
        assert_eq!(now[1 - which].get(), 0);
        sleep(Duration::from_millis(5)).await;
        now[which].set(now[which].get() - 1);
    };
    let end = start(sim.process("a"), async |step| {
        let items = step
            .read(records(1..=30))
            .at_once(4)
            .chunks(10)
            .max_rejects(2);
        let items = items.filter_map(async |n| {
            count(0).await;
            match n {
                4 => Ok(None),
                5 => Err("not wanted")?,
                n => Ok(Some(n * 10)),
            }
        });
        let send = async |n: &i64, _| {
            count(1).await;
            match n {
                70 => Err(not_sent("no address")),
                _ => Ok(format!("number {n}")),
            }
        };
        let then = async |tx: &mut SimTx, items: &[(i64, Option<String>)]| {
            for (n, answer) in items {
                let answer = answer.as_deref().unwrap_or("in doubt");
                assert_eq!(answer, format!("number {n}"));
                tx.insert("mails", *n, answer).await?;
            }
            Ok(())
        };
        items.send_one_then(Doubt::Record, send, then).await
    });
    end.await.completed();
    assert_eq!(most.map(Cell::into_inner), [4, 4]);
    let expected = (1..=30).filter(|n| ![4, 5, 7].contains(n)).map(|n| n * 10);
    assert_eq!(sim.keys("mails"), expected.collect::<Vec<_>>());
    assert_eq!(rejects(&sim), [(5, "work"), (7, "send")]);
    assert_eq!(counts(&sim), [30, 27, 2, 0]);
}

// ----- items without an answer -----

/// Sends the numbers 1 to 20 with one call for each, five at the same time. There is no answer for the `silent` ones, and every
/// start may have so many of these. What is known of each item is written down.
#[derive(Debug, Clone)]
struct Mail {
    silent: Vec<i64>,
    max_in_doubt: Option<u64>,
    chunks: usize,
}

impl Mail {
    fn new(silent: &[i64], max_in_doubt: Option<u64>) -> Self {
        Mail {
            silent: silent.to_vec(),
            max_in_doubt,
            chunks: 5,
        }
    }

    async fn run(&self, p: Process) -> Result<Report<()>, Error> {
        one_step(&p, async |step| {
            let items = step.read(p.numbers(1..=20)).at_once(5).chunks(self.chunks);
            let items = match self.max_in_doubt {
                Some(max_in_doubt) => items.max_in_doubt(max_in_doubt),
                None => items,
            };
            let send = async |n: &i64, again: bool| {
                assert!(!again);
                p.deliver(&[*n], again).await.map_err(passing)?;
                match self.silent.contains(n) {
                    true => Err(passing("no answer")),
                    false => Ok(*n),
                }
            };
            let then = async |tx: &mut SimTx, items: &[(i64, Option<i64>)]| {
                for (n, answer) in items {
                    let what = if answer.is_some() { "sent" } else { "in doubt" };
                    tx.insert("mails", *n, what).await?;
                }
                Ok(())
            };
            items.send_one_then(Doubt::Record, send, then).await
        })
        .await
    }

    async fn start(&self, p: Process) -> End<Report<()>> {
        p.start(async |p| self.run(p).await).await
    }
}

/// What the job has written about the items agrees with what the engine knows.
fn agree(sim: &Sim) {
    let rows = sim.rows("mails").into_iter();
    let rows: BTreeMap<_, _> = rows.map(|r| (r.key, r.value)).collect();
    let in_doubt = rows.iter().filter(|(_, what)| *what == "in doubt");
    let in_doubt: Vec<_> = in_doubt.map(|(n, _)| *n).collect();
    assert_eq!(rejects(sim), doubts(in_doubt));
    let [read, written, rejected, in_doubt] = counts(sim);
    assert_eq!((rejected, in_doubt as usize), (0, rejects(sim).len()));
    assert_eq!((read, written + in_doubt), (read, rows.len() as u64));
}

/// Three items get no answer. If so many may stay in doubt, the job goes on. Each of them is recorded with the reason.
#[tokio::test(start_paused = true)]
async fn r23_so_many_items_may_stay_without_an_answer() {
    for more in [0, 1] {
        let sim = Sim::new(1);
        let mail = Mail::new(&[3, 4, 11], Some(3 + more));
        mail.start(sim.process("a")).await.completed();
        assert_eq!(rejects(&sim), doubts([3, 4, 11]));
        for reject in sim.rejects() {
            assert_eq!(reject.reason, "it may have been sent: no answer");
        }
        assert_eq!(counts(&sim), [20, 17, 0, 3]);
        assert_eq!(sent_by(&sim, "a"), (1..=20).collect::<Vec<_>>());
        assert_eq!(sim.keys("mails"), (1..=20).collect::<Vec<_>>());
        agree(&sim);
    }
}

/// 11 is the third one, and only two are allowed. So each item without an answer ends the start from there on, and the next one
/// goes on behind it. What went out beside it counts.
#[tokio::test(start_paused = true)]
async fn r23_one_item_too_many_in_doubt_ends_each_start() {
    let sim = Sim::new(1);
    let mail = Mail::new(&[3, 4, 11, 17], Some(2));
    for (name, item, read) in [("a", 11, 15), ("b", 17, 20)] {
        let error = mail.start(sim.process(name)).await.error();
        let text = format!("{error:?}");
        assert_eq!(error.kind(), ErrorKind::Function, "{text}");
        assert!(
            text.contains(&format!(
                "the item at {item} may have been sent. It is recorded"
            )),
            "{text}"
        );
        let part = sim.parts()[0].clone();
        assert_eq!((part.position, part.sending), (Some(read.into()), None));
        assert!(!part.done && !sim.completed());
        assert!(rejects(&sim).contains(&(item, "doubt")));
        assert_eq!(counts(&sim)[0], read as u64);
        agree(&sim);
    }
    assert_eq!(sent_by(&sim, "b"), [16, 17, 18, 19, 20]);
    // The last item was one of them, and nothing is left to do.
    mail.start(sim.process("c")).await.completed();
    assert!(sent_by(&sim, "c").is_empty());
    assert_eq!(rejects(&sim), doubts([3, 4, 11, 17]));
    assert_eq!(counts(&sim), [20, 16, 0, 4]);
}

/// Unless it is set, the first one ends the start. That is so for one call for all items and for one for the whole chunk as well.
#[tokio::test(start_paused = true)]
async fn r23_unless_it_is_allowed_no_item_may_stay_without_an_answer() {
    let sim = Sim::new(1);
    let mail = Mail::new(&[7], None);
    mail.start(sim.process("a")).await.error();
    assert_eq!((rejects(&sim), counts(&sim)[0]), (doubts([7]), 10));
    mail.start(sim.process("b")).await.completed();
    assert_eq!(sent_by(&sim, "b"), (11..=20).collect::<Vec<_>>());

    // A chunk counts with all of its items.
    for (max, ends) in [(None, true), (Some(2), true), (Some(3), false)] {
        for each in [false, true] {
            let sim = Sim::new(1);
            let mail = async |p: Process| {
                one_step(&p, async |step| {
                    let items = step.read(records(1..=7)).chunks(3);
                    let items = match max {
                        Some(max) => items.max_in_doubt(max),
                        None => items,
                    };
                    let silent = async |items: &[i64]| match items.contains(&5) {
                        true => Err(passing("no answer")),
                        false => Ok(items.iter().map(|_| Ok(())).collect::<Vec<Result<()>>>()),
                    };
                    match each {
                        true => {
                            let send = async |items: &[i64], _| silent(items).await;
                            items.send_each(Doubt::Record, send).await
                        }
                        false => {
                            let send = async |items: &[i64], _| silent(items).await.map(|_| ());
                            items.send(Doubt::Record, send).await
                        }
                    }
                })
                .await
            };
            let first = sim.process("a").start(mail).await;
            assert_eq!(rejects(&sim), doubts([4, 5, 6]));
            if ends {
                let error = first.error();
                assert!(format!("{error:?}").contains("from 4 to 6"), "{error:?}");
                assert_eq!(counts(&sim), [6, 3, 0, 3]);
                sim.process("b").start(mail).await.completed();
            } else {
                first.completed();
            }
            assert_eq!(counts(&sim), [7, 4, 0, 3]);
        }
    }
}

/// The first start dies while five items are on their way. None may stay without an answer, but these were not asked about. So
/// the next start records them and comes to the end. If one more gets no answer, they count.
#[tokio::test(start_paused = true)]
async fn r23_items_that_a_crash_has_left_in_doubt_end_no_start() {
    for (silent, max) in [(vec![], None), (vec![12], Some(6)), (vec![12], Some(5))] {
        let sim = Sim::new(1);
        let mail = Mail::new(&silent, max);
        let a = sim.process("a").on("deliver", 8, Fault::DieAfter);
        assert!(mail.start(a).await.died());
        let b = mail.start(sim.process("b")).await;
        assert_eq!(rejects(&sim)[..5], doubts(6..=10));
        match max {
            Some(5) => {
                let error = b.error();
                assert!(
                    format!("{error:?}").contains("the item at 12 may have been sent"),
                    "{error:?}"
                );
                mail.start(sim.process("c")).await.completed();
            }
            _ => b.completed(),
        }
        let in_doubt = 5 + silent.len() as u64;
        assert_eq!(counts(&sim), [20, 20 - in_doubt, 0, in_doubt]);
        agree(&sim);
    }
}

/// Each part may have two. The first one has three of them, and the other one comes to its end all the same.
#[tokio::test(start_paused = true)]
async fn r23_each_part_has_its_own_number_of_items_without_an_answer() {
    let sim = Sim::new(1);
    let mail = async |p: Process| {
        p.job(Job::new("mail", "1"), async |cx| {
            let lists = cx.step("lists").parts(async || Ok(vec![0, 100]));
            let each = async |part: Part<SimTx>, first: i64| {
                let items = part.read(records(first + 1..=first + 10)).max_in_doubt(2);
                let send = async |n: &i64, again| {
                    p.deliver(&[*n], again).await?;
                    match [2, 5, 8, 103, 104].contains(n) {
                        true => Err(passing("no answer")),
                        false => Ok(()),
                    }
                };
                items.send_one(Doubt::Record, send).await?;
                Ok(())
            };
            lists.each(2, each).await?;
            Ok(())
        })
        .await
    };
    let error = sim.process("a").start(mail).await.error();
    assert!(
        format!("{error:?}").contains("the item at 8 may have been sent"),
        "{error:?}"
    );
    let parts = sim.parts();
    let of = |n: usize| {
        (
            parts[n].counts.read,
            parts[n].counts.in_doubt,
            parts[n].done,
        )
    };
    assert_eq!([of(0), of(1)], [(8, 3, false), (10, 2, true)]);
    sim.process("b").start(mail).await.completed();
    assert_eq!(sent_by(&sim, "b"), [9, 10]);
    assert_eq!(rejects(&sim), doubts([2, 5, 8, 103, 104]));
}

/// The start is asked to stop while five items are on their way, and two of them get no answer. They are recorded like any others. The
/// start ends as stopped, and as failed if that is one too many. The next one goes on behind them.
#[tokio::test(start_paused = true)]
async fn r29_items_without_an_answer_are_recorded_after_the_wish_to_stop() {
    for (max, kind) in [(2, ErrorKind::Stopped), (1, ErrorKind::Function)] {
        let sim = Sim::new(1);
        let mail = Mail::new(&[7, 9], Some(max));
        let a = sim.process("a").on("deliver", 8, Fault::Stop);
        let error = mail.start(a).await.error();
        assert_eq!(error.kind(), kind, "{error:?}");
        assert_eq!(rejects(&sim), doubts([7, 9]));
        assert_eq!(counts(&sim), [10, 8, 0, 2]);
        mail.start(sim.process("b")).await.completed();
        assert_eq!(sent_by(&sim, "b"), (11..=20).collect::<Vec<_>>());
        assert_eq!(counts(&sim), [20, 18, 0, 2]);
    }
}

/// The function looks whether to stop, and gives up an item that is on its way. So that is in doubt, but the wish to stop is to blame.
#[tokio::test(start_paused = true)]
async fn r29_an_item_that_was_given_up_because_of_a_stop_is_recorded() {
    let sim = Sim::new(1);
    let mail = async |p: Process| {
        p.job(Job::new("mail", "1"), async |cx| {
            let items = cx.step("mails").read(records(1..=9)).at_once(3);
            let send = async |n: &i64, again| {
                p.deliver(&[*n], again).await?;
                sleep(Duration::from_millis(50)).await;
                match *n == 5 && cx.stopping() {
                    true => Err("given up")?,
                    false => Ok(()),
                }
            };
            items.max_rejects(9).send_one(Doubt::Record, send).await?;
            Ok(())
        })
        .await
    };
    let a = sim.process("a").on("deliver", 5, Fault::Stop);
    let error = a.start(mail).await.error();
    assert_eq!(error.kind(), ErrorKind::Stopped, "{error:?}");
    assert_eq!(rejects(&sim), doubts([5]));
    assert_eq!(counts(&sim), [6, 5, 0, 1]);
    sim.process("b").start(mail).await.completed();
    assert_eq!(sent_by(&sim, "b"), [7, 8, 9]);
}

/// What the second function writes is refused once. So nothing of the round is saved, and the items stay in doubt as after a
/// crash, with the answers they had. The next start records all of them.
#[tokio::test(start_paused = true)]
async fn r24_what_cannot_be_written_about_items_without_an_answer_leaves_all_in_doubt() {
    let sim = Sim::new(1);
    let is_refused = Cell::new(true);
    let mail = async |p: Process| {
        one_step(&p, async |step| {
            let items = step.read(records(1..=10)).at_once(5).max_in_doubt(5);
            let send = async |n: &i64, again| {
                p.deliver(&[*n], again).await?;
                match n {
                    3 => Err(passing("no answer")),
                    n => Ok(*n),
                }
            };
            let then = async |tx: &mut SimTx, items: &[(i64, Option<i64>)]| {
                for (n, answer) in items {
                    if *n == 3 && is_refused.replace(false) {
                        tx.fail(Cause::Other).await?;
                    }
                    tx.insert("mails", *n, answer.is_some()).await?;
                }
                Ok(())
            };
            items.send_one_then(Doubt::Record, send, then).await
        })
        .await
    };
    sim.process("a").start(mail).await.error();
    assert_eq!((noted(&sim), sim.rejects().len()), (5, 0));
    sim.process("b").start(mail).await.completed();
    assert_eq!(sent_by(&sim, "b"), [6, 7, 8, 9, 10]);
    assert_eq!(rejects(&sim), doubts(1..=5));
    assert_eq!(sim.keys("mails"), (1..=10).collect::<Vec<_>>());
    assert_eq!(counts(&sim), [10, 5, 0, 5]);
}

/// A setting that cannot be followed is refused before anything goes out.
#[tokio::test(start_paused = true)]
async fn r30_max_in_doubt_is_refused_where_no_item_can_stay_without_an_answer() {
    for way in 0..6 {
        let sim = Sim::new(1);
        let end = start(sim.process("a"), async |step| {
            let items = step.read(records(1..=3)).max_in_doubt(1);
            let doubt = Doubt::Resend;
            let results = |items: &[i64]| items.iter().map(|_| Ok(())).collect::<Vec<Result<()>>>();
            match way {
                0 => items.send(doubt, async |_, _| Ok(())).await,
                1 => {
                    items
                        .send_each(doubt, async |items, _| Ok(results(items)))
                        .await
                }
                2 => items.send_one(doubt, async |_, _| Ok(())).await,
                3 => items.write(async |_, _| Ok(())).await,
                4 => items.write_each(async |_, items| Ok(results(items))).await,
                _ => items.send_one(Doubt::Record, async |_, _| Ok(())).await,
            }
        });
        let end = end.await;
        if way == 5 {
            end.completed();
            continue;
        }
        let error = end.error();
        assert_eq!(error.kind(), ErrorKind::Misuse, "{way}: {error:?}");
        assert!(
            format!("{error:?}").contains("`max_in_doubt`"),
            "{way}: {error:?}"
        );
        assert!(sim.parts().is_empty(), "{way}");
    }
}

/// A failover can lose the note about items that went out. No rule promises anything then.
fn without_failover() -> impl Iterator<Item = Fault> {
    let all = Fault::all().into_iter();
    all.filter(|fault| !matches!(fault, Fault::Failover(_)))
}

/// Whatever happens: no item goes out twice, each has one end, and that is the one which was written. All of it is known in the
/// end, also with two processes, and if one item more than allowed gets no answer in the first start.
#[test]
fn r22_every_item_has_one_end_with_one_call_for_each_whatever_happens() {
    for (processes, silent, max, chunks) in [
        (1, vec![2, 9], 20, 5),
        (1, vec![2, 9], 20, 12),
        (2, vec![2, 9], 20, 5),
    ] {
        let program = {
            let silent = silent.clone();
            move |p: Process| {
                let mut mail = Mail::new(&silent, Some(max));
                mail.chunks = chunks;
                async move { mail.run(p).await }
            }
        };
        let explorer = Explorer::new(program, move |sim: &Sim, _: &Case| {
            let mut sent: Vec<_> = sim.sent().iter().map(|sent| sent.item).collect();
            sent.sort();
            let all: BTreeSet<_> = sent.iter().copied().collect();
            assert_eq!(sent.len(), all.len(), "something went out twice: {sent:?}");
            let rows = sim.rows("mails").into_iter();
            let rows: BTreeMap<_, _> = rows.map(|r| (r.key, r.value)).collect();
            assert_eq!(
                rows.keys().copied().collect::<Vec<_>>(),
                (1..=20).collect::<Vec<_>>()
            );
            for (n, what) in rows {
                let is_silent = silent.contains(&n);
                assert!(what != "sent" || all.contains(&n) && !is_silent, "{n}");
            }
            agree(sim);
            assert_eq!(counts(sim)[0], 20);
        });
        let explorer = explorer.faults(without_failover()).processes(processes);
        explorer.pairs(400).run();
    }
}

/// The same if none may stay without an answer, and one never gets one. The start that sends it ends, and no other one does.
#[test]
fn r23_an_item_without_an_answer_ends_one_start_whatever_happens() {
    let program = |p: Process| {
        let sim = p.sim().clone();
        async move {
            let mail = Mail::new(&[9], None);
            let before = rejects(&sim).len();
            let ended = mail.run(p).await;
            let reasons = sim.rejects().into_iter().skip(before);
            let silent = reasons
                .filter(|r| r.reason == "it may have been sent: no answer")
                .count();
            // The run is completed by the next start, which has nothing left to send of these.
            match ended {
                Err(e) if silent > 0 && e.kind() == ErrorKind::Function => {
                    sim.put("ended", sim.starts().len() as i64, "");
                    mail.run(sim.process("next")).await
                }
                ended => ended,
            }
        }
    };
    let explorer = Explorer::new(program, |sim: &Sim, _: &Case| {
        let sent: Vec<_> = sim.sent().iter().map(|sent| sent.item).collect();
        assert_eq!(sent.len(), sent.iter().collect::<BTreeSet<_>>().len());
        assert!(rejects(sim).contains(&(9, "doubt")));
        assert!(sim.keys("ended").len() <= 1);
        agree(sim);
        assert_eq!(counts(sim)[0], 20);
    });
    explorer.faults(without_failover()).pairs(300).run();
}

/// A job can look at the number after the step, and decide what to do about it.
#[tokio::test(start_paused = true)]
async fn r23_the_step_says_how_many_got_no_answer() {
    let sim = Sim::new(1);
    let mail = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let items = cx.step("mails").read(records(1..=9)).max_in_doubt(1);
            let sent = items.send_one(Doubt::Record, async |n: &i64, _| match n {
                4 => Err(passing("no answer")),
                _ => Ok(()),
            });
            Ok(sent.await?.in_doubt)
        };
        p.job(Job::new("mail", "1"), work).await
    };
    let report = sim.process("a").start(mail).await.ok();
    assert_eq!(report.value, 1);
}
