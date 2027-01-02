//! Sending: R22 to R25 of docs/rules.md, and what R17 means for it.

use batchwright::store::Cause;
use batchwright::{
    BoxError, Counts, Cx, Doubt, Error, ErrorKind, Job, Part, Report, Result, Step, fatal,
    not_sent, pages, passing,
};
use batchwright_testkit::explore::{Case, Explorer};
use batchwright_testkit::process::{End, Fault, Process};
use batchwright_testkit::records::{Records, records};
use batchwright_testkit::sim::{Sim, SimError, SimTx};
use serde_json::{Value, json};
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::error::Error as StdError;
use std::fmt;
use std::rc::Rc;
use std::time::Duration;
use tokio::time::{sleep, timeout};

const BOTH: [Doubt; 2] = [Doubt::Resend, Doubt::Record];

/// Runs a job with the one step `send`.
async fn one_step(
    p: &Process,
    work: impl AsyncFnOnce(Step<SimTx>) -> Result<Counts, Error>,
) -> Result<Report<()>, Error> {
    p.job(Job::new("mail", "1"), async |cx| {
        work(cx.step("send")).await?;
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

/// A job that sends numbers in chunks. A test changes what it is about.
#[derive(Debug, Clone)]
struct Mail {
    doubt: Doubt,
    source: Records,
    chunks: usize,
    max_rejects: u64,
    /// The function of these items fails.
    failing: Vec<i64>,
    /// What it says then.
    why: String,
    /// The function of these items leaves them out.
    left_out: Vec<i64>,
}

impl Mail {
    /// Sends 1 to 7 in chunks of 3.
    fn new(doubt: Doubt) -> Self {
        Mail {
            doubt,
            source: records(1..=7),
            chunks: 3,
            max_rejects: 0,
            failing: vec![],
            why: "is not wanted".into(),
            left_out: vec![],
        }
    }

    async fn run(&self, p: Process) -> Result<Report<()>, Error> {
        one_step(&p, async |step| {
            let items = step.read(self.source.clone()).chunks(self.chunks);
            let items = items.max_rejects(self.max_rejects);
            let items = items.filter_map(async |n| {
                if self.failing.contains(&n) {
                    Err(format!("{n} {}", self.why))?;
                }
                Ok((!self.left_out.contains(&n)).then_some(n))
            });
            let send = async |items: &[i64], again| {
                assert!(!items.is_empty());
                p.deliver(items, again).await
            };
            items.send(self.doubt, send).await
        })
        .await
    }

    async fn start(&self, p: Process) -> End<Report<()>> {
        p.start(async |p| self.run(p).await).await
    }
}

/// The items that a process has sent, and whether they may have been sent before.
fn sent_by(sim: &Sim, process: &str) -> Vec<(i64, bool)> {
    let sent = sim.sent().into_iter().filter(|s| s.process == process);
    sent.map(|s| (s.item, s.again)).collect()
}

/// The positions and kinds of the items that were set aside.
fn rejects(sim: &Sim) -> Vec<(i64, &'static str)> {
    let rejects = sim.rejects().into_iter();
    let rejects = rejects.map(|r| (r.position.as_i64().unwrap(), r.kind));
    rejects.collect()
}

fn doubts(items: &[i64]) -> Vec<(i64, &'static str)> {
    items.iter().map(|n| (*n, "doubt")).collect()
}

/// Checks that no item was sent as if it was new when it had been sent before.
fn is_told_the_truth(sim: &Sim) {
    let mut before = vec![];
    for sent in sim.sent() {
        let is_new = !before.contains(&sent.item);
        assert!(
            sent.again || is_new,
            "{} was sent again as if it was new",
            sent.item
        );
        before.push(sent.item);
    }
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

/// The first start is killed when 4, 5 and 6 went out, and nobody has noted that.
async fn killed_while_sending(doubt: Doubt) -> Sim {
    let sim = Sim::new(1);
    let a = sim.process("a").on("deliver", 2, Fault::DieAfter);
    assert!(Mail::new(doubt).start(a).await.died());
    assert_eq!(sim.parts()[0].position, Some(3.into()));
    sim
}

// ----- R17 -----

/// The rule speaks of the writer, and the same is true for both functions here. 1 to 3 are left
/// out, and the source ends with a full chunk.
#[tokio::test(start_paused = true)]
async fn r17_a_chunk_without_items_is_not_sent() {
    let sim = Sim::new(1);
    let (sent, saved) = (RefCell::new(vec![]), RefCell::new(vec![]));
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(1..=6)).chunks(3);
        let items = items.filter_map(async |n| Ok((n > 3).then_some(n)));
        let send = async |items: &[i64], _| {
            sent.borrow_mut().push(items.to_vec());
            Ok(())
        };
        let then = async |_: &mut SimTx, items: &[i64], _: Option<&()>| {
            saved.borrow_mut().push(items.to_vec());
            Ok(())
        };
        items.send_then(Doubt::Resend, send, then).await
    });
    end.await.completed();
    assert_eq!(*sent.borrow(), [[4, 5, 6]]);
    assert_eq!(*saved.borrow(), [[4, 5, 6]]);
    assert_eq!(counts(&sim), [6, 3, 0, 0]);
}

// ----- R22 -----

/// Before the first chunk the engine asks whether the part is still its own, and this fails. The note
/// must not be there yet, because nothing went out.
#[tokio::test(start_paused = true)]
async fn r22_items_that_never_went_out_are_not_in_doubt() {
    for fault in [Fault::FailBefore(Cause::Other), Fault::Outage(125)] {
        let sim = Sim::new(1);
        let mail = Mail::new(Doubt::Record);
        let a = sim.process("a").on("beat", 2, fault);
        mail.start(a).await.error();
        assert!(sim.sent().is_empty());
        mail.start(sim.process("b")).await.completed();
        let all = (1..=7).map(|n| (n, false));
        assert_eq!(sent_by(&sim, "b"), all.collect::<Vec<_>>());
        assert!(rejects(&sim).is_empty());
    }
}

/// The next start knows an item in doubt by its position. The keys were whole numbers, and now they
/// are ones that can have a fraction.
#[tokio::test(start_paused = true)]
async fn r22_a_note_whose_positions_have_another_form_now_is_refused() {
    let sim = Sim::new(1);
    let send_pages = async |p: Process, version: i64| {
        let send = async |items: &[i64], again| p.deliver(items, again).await;
        one_step(&p, async |step| match version {
            1 => {
                let fetch = async |after: Option<i64>| {
                    let all = after.unwrap_or(0) + 1..=7;
                    Ok(all.collect::<Vec<_>>())
                };
                let items = step.read(pages("id", fetch, |n| *n)).chunks(3);
                items.send(Doubt::Record, send).await
            }
            _ => {
                let fetch = async |after: Option<f64>| {
                    let all = after.unwrap_or(0.0) as i64 + 1..=7;
                    Ok(all.collect::<Vec<_>>())
                };
                let items = step.read(pages("id", fetch, |n| *n as f64)).chunks(3);
                items.send(Doubt::Record, send).await
            }
        })
        .await
    };
    let a = sim.process("a").on("deliver", 1, Fault::DieAfter);
    assert!(a.start(async |p| send_pages(p, 1).await).await.died());
    let b = sim.process("b");
    let error = b.start(async |p| send_pages(p, 2).await).await.error();
    assert_eq!(error.kind(), ErrorKind::Changed, "{error}");
    assert!(
        error
            .to_string()
            .contains("the item at 1 may have been sent")
    );
    assert!(sent_by(&sim, "b").is_empty());
}

/// The keys are objects, and at the second start their fields come in another order. They are other
/// texts then if `serde_json` keeps the order, which the driver of MongoDB asks it to.
#[tokio::test(start_paused = true)]
async fn r22_an_item_in_doubt_is_found_whatever_order_its_fields_have() {
    fn key((n, turned): &(i64, bool)) -> Value {
        match turned {
            false => json!({ "id": n, "of": [{ "day": 1, "kind": 2 }] }),
            true => json!({ "of": [{ "kind": 2, "day": 1 }], "id": n }),
        }
    }
    assert_eq!(key(&(1, false)), key(&(1, true)));
    assert_ne!(key(&(1, false)).to_string(), key(&(1, true)).to_string());
    for doubt in BOTH {
        let mail = async |p: Process, turned: bool| {
            one_step(&p, async |step| {
                let fetch = |after: Option<Value>| async move {
                    let after = after.map_or(0, |key| key["id"].as_i64().unwrap());
                    Ok((after + 1..=7).map(|n| (n, turned)).collect::<Vec<_>>())
                };
                let items = step.read(pages("id", fetch, key)).chunks(3);
                let items = items.map(async |(n, _)| Ok(n));
                let send = async |items: &[i64], again| p.deliver(items, again).await;
                items.send(doubt, send).await
            })
            .await
        };
        let sim = Sim::new(1);
        let a = sim.process("a").on("deliver", 2, Fault::DieAfter);
        assert!(a.start(async |p| mail(p, false).await).await.died());
        let b = sim.process("b");
        b.start(async |p| mail(p, true).await).await.completed();
        is_told_the_truth(&sim);
        let (again, aside): (&[i64], &[i64]) = match doubt {
            Doubt::Resend => (&[4, 5, 6], &[]),
            Doubt::Record => (&[], &[4, 5, 6]),
            _ => unreachable!("there are two kinds"),
        };
        let again = again.iter().map(|n| (*n, true));
        assert_eq!(
            sent_by(&sim, "b"),
            again.chain([(7, false)]).collect::<Vec<_>>()
        );
        let rejects = sim.rejects().into_iter();
        let rejects = rejects.map(|r| (r.position["id"].as_i64().unwrap(), r.kind));
        assert_eq!(rejects.collect::<Vec<_>>(), doubts(aside));
    }
}

/// The note has two more levels than the positions in it, and JSON is read down to level 127.
#[tokio::test(start_paused = true)]
async fn r22_the_note_can_be_read_whatever_the_positions_are() {
    fn nested((n, levels): &(i64, usize)) -> Value {
        (0..*levels).fold(json!(n), |inner, _| json!([inner]))
    }
    for levels in [1, 100, 101, 126, 127, 128, 200] {
        let mail = async |p: Process| {
            one_step(&p, async |step| {
                let fetch = |after: Option<Value>| async move {
                    let mut after = after.unwrap_or_default();
                    while after.is_array() {
                        after = after[0].take();
                    }
                    let all = after.as_i64().unwrap_or(0) + 1..=4;
                    Ok(all.map(|n| (n, levels)).collect::<Vec<_>>())
                };
                let items = step.read(pages("id", fetch, nested)).chunks(3);
                let items = items.map(async |(n, _)| Ok(n));
                let send = async |items: &[i64], again| p.deliver(items, again).await;
                items.send(Doubt::Record, send).await
            })
            .await
        };
        let sim = Sim::new(1);
        if levels > 100 {
            let error = sim.process("a").start(mail).await.error();
            assert_eq!(error.kind(), ErrorKind::Misuse, "{levels}: {error}");
            assert!(sim.sent().is_empty(), "{levels}");
            continue;
        }
        let a = sim.process("a").on("deliver", 1, Fault::DieAfter);
        assert!(a.start(mail).await.died(), "{levels}");
        sim.process("b").start(mail).await.completed();
        assert_eq!(sent_by(&sim, "b"), [(4, false)], "{levels}");
        assert_eq!(sim.rejects().len(), 3, "{levels}");
    }
}

/// 2 is left out and 6 is set aside, so nothing can be in doubt about them.
#[tokio::test(start_paused = true)]
async fn r22_the_note_has_the_items_that_go_out_and_is_saved_before() {
    let sim = Sim::new(1);
    let calls = RefCell::new(vec![]);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(1..=7)).chunks(3).at_once(7);
        let items = items.max_rejects(1).filter_map(async |n| match n {
            2 => Ok(None),
            6 => Err("not wanted")?,
            n => Ok(Some(n)),
        });
        let send = async |items: &[i64], _| {
            let note = sim.parts()[0].sending.clone();
            assert_eq!(note, Some(json!({ "maybe": items })));
            calls.borrow_mut().push(items.to_vec());
            Ok(())
        };
        items.send(Doubt::Resend, send).await
    });
    end.await.completed();
    assert_eq!(*calls.borrow(), [vec![1, 3], vec![4, 5], vec![7]]);
    assert_eq!(rejects(&sim), [(6, "work")]);
    assert_eq!(counts(&sim), [7, 5, 1, 0]);
    let part = &sim.parts()[0];
    assert_eq!((&part.sending, part.done), (&None, true));
}

/// Where the first start is killed, and whether 4, 5 and 6 are in doubt then. The second chunk is
/// noted by the third commit, and marked as sent by the fourth one.
const CRASHES: [(&str, usize, Fault, bool); 6] = [
    ("commit", 3, Fault::DieBefore, false),
    ("commit", 3, Fault::DieAfter, true),
    ("deliver", 2, Fault::DieBefore, true),
    ("deliver", 2, Fault::DieAfter, true),
    ("commit", 4, Fault::DieBefore, true),
    ("commit", 4, Fault::DieAfter, false),
];

#[tokio::test(start_paused = true)]
async fn r22_resend_sends_exactly_the_noted_items_again_and_says_so() {
    for (point, nth, fault, in_doubt) in CRASHES {
        let sim = Sim::new(1);
        let mail = Mail::new(Doubt::Resend);
        let a = sim.process("a").on(point, nth, fault.clone());
        assert!(mail.start(a).await.died());
        let was_marked = sim.parts()[0].position == Some(6.into());
        mail.start(sim.process("b")).await.completed();
        let expected = match (in_doubt, was_marked) {
            (true, _) => vec![(4, true), (5, true), (6, true), (7, false)],
            (false, false) => vec![(4, false), (5, false), (6, false), (7, false)],
            (false, true) => vec![(7, false)],
        };
        assert_eq!(sent_by(&sim, "b"), expected, "{fault} at {point} {nth}");
        assert_eq!(counts(&sim), [7, 7, 0, 0]);
        assert!(sim.rejects().is_empty());
    }
}

/// The limit for rejects is 0, so an item in doubt does not count towards it.
#[tokio::test(start_paused = true)]
async fn r22_record_leaves_exactly_the_noted_items_out_and_records_them() {
    for (point, nth, fault, in_doubt) in CRASHES {
        let sim = Sim::new(1);
        let mail = Mail::new(Doubt::Record);
        let a = sim.process("a").on(point, nth, fault.clone());
        assert!(mail.start(a).await.died());
        let was_marked = sim.parts()[0].position == Some(6.into());
        mail.start(sim.process("b")).await.completed();
        let mut expected = vec![(4, false), (5, false), (6, false), (7, false)];
        if in_doubt || was_marked {
            expected.drain(..3);
        }
        assert_eq!(sent_by(&sim, "b"), expected, "{fault} at {point} {nth}");
        if in_doubt {
            assert_eq!(rejects(&sim), doubts(&[4, 5, 6]));
            assert_eq!(counts(&sim), [7, 4, 0, 3]);
        } else {
            assert!(sim.rejects().is_empty());
            assert_eq!(counts(&sim), [7, 7, 0, 0]);
        }
    }
}

/// The three items in doubt and the one that fails are more than the limit together.
#[tokio::test(start_paused = true)]
async fn r22_items_in_doubt_do_not_count_towards_the_limit() {
    let sim = killed_while_sending(Doubt::Record).await;
    let next = Mail {
        max_rejects: 1,
        failing: vec![7],
        ..Mail::new(Doubt::Record)
    };
    next.start(sim.process("b")).await.completed();
    let expected = [doubts(&[4, 5, 6]), vec![(7, "work")]].concat();
    assert_eq!(rejects(&sim), expected);
    assert_eq!(counts(&sim), [7, 3, 1, 3]);
}

/// 5 was in doubt and does not come through any more. Checks that it is recorded as such, and only
/// once.
async fn is_5_recorded(next: Mail) {
    let sim = killed_while_sending(next.doubt).await;
    next.start(sim.process("b")).await.completed();
    let (sent, recorded) = match next.doubt {
        Doubt::Resend => (vec![(4, true), (6, true), (7, false)], vec![5]),
        Doubt::Record => (vec![(7, false)], vec![4, 5, 6]),
        _ => unreachable!("there are two kinds"),
    };
    assert_eq!(sent_by(&sim, "b"), sent, "{next:?}");
    let mut rejects = rejects(&sim);
    rejects.sort();
    assert_eq!(rejects, doubts(&recorded), "{next:?}");
    let in_doubt = recorded.len() as u64;
    assert_eq!(counts(&sim), [7, 7 - in_doubt, 0, in_doubt], "{next:?}");
}

#[tokio::test(start_paused = true)]
async fn r22_an_item_in_doubt_that_is_left_out_now_is_recorded() {
    for doubt in BOTH {
        let left_out = vec![5];
        let next = Mail::new(doubt);
        is_5_recorded(Mail { left_out, ..next }).await;
    }
}

/// Two ways in which 5 fails: its function returns an error, or the record cannot be read.
fn failing_5(doubt: Doubt) -> [(Mail, &'static str); 2] {
    let next = Mail::new(doubt);
    let works = Mail {
        failing: vec![5],
        ..next.clone()
    };
    let source = records(1..=7).broken([5]);
    [(works, "work"), (Mail { source, ..next }, "read")]
}

/// The limit for rejects is 0.
#[tokio::test(start_paused = true)]
async fn r22_an_item_in_doubt_that_is_not_sent_again_and_fails_now_is_recorded() {
    for (next, _) in failing_5(Doubt::Record) {
        is_5_recorded(next).await;
    }
}

/// It would have been sent again. So it is a bad item like any other, and the limit counts it. But
/// whoever looks at it has to know that it may have arrived.
#[tokio::test(start_paused = true)]
async fn r22_an_item_in_doubt_that_is_sent_again_and_fails_now_is_a_bad_one() {
    for (next, kind) in failing_5(Doubt::Resend) {
        let sim = killed_while_sending(Doubt::Resend).await;
        let error = next.start(sim.process("b")).await.error();
        assert_eq!(error.kind(), ErrorKind::Function, "{error}");
        let message = error.to_string();
        assert!(message.contains("may have been sent"), "{message}");
        assert!(sim.rejects().is_empty());
        assert_eq!(sent_by(&sim, "b"), [(4, true)]);

        let next = Mail {
            max_rejects: 1,
            ..next
        };
        next.start(sim.process("c")).await.completed();
        assert_eq!(sent_by(&sim, "c"), [(6, true), (7, false)]);
        assert_eq!(rejects(&sim), [(5, kind)]);
        let reason = &sim.rejects()[0].reason;
        assert!(reason.contains("may have been sent"), "{reason}");
        assert_eq!(counts(&sim), [7, 6, 1, 0]);
    }
}

/// Together with what is said about the doubt.
#[tokio::test(start_paused = true)]
async fn r21_the_reason_of_an_item_in_doubt_has_at_most_4000_characters() {
    for doubt in BOTH {
        let sim = killed_while_sending(doubt).await;
        let next = Mail {
            failing: vec![5],
            why: "\u{e9}".repeat(5000),
            max_rejects: 1,
            ..Mail::new(doubt)
        };
        next.start(sim.process("b")).await.completed();
        let rejects = sim.rejects();
        let reason = rejects.iter().map(|reject| &reject.reason);
        let reason = reason.max_by_key(|reason| reason.len()).unwrap();
        assert!(reason.contains("may have been sent"), "{reason}");
        assert!((3900..=4000).contains(&reason.chars().count()), "{doubt:?}");
    }
}

/// A lost connection says nothing about the item, so R19 comes first.
#[tokio::test(start_paused = true)]
async fn r22_an_item_in_doubt_is_not_recorded_because_of_a_passing_error() {
    let sim = killed_while_sending(Doubt::Resend).await;
    let calls = Cell::new(0);
    let b = sim.process("b");
    let end = start(b.clone(), async |step| {
        let items = step.read(records(1..=7)).chunks(3).map(async |n| {
            calls.set(calls.get() + usize::from(n == 5));
            if n == 5 && calls.get() == 1 {
                Err(SimError::new(Cause::Passing, "no connection"))?;
            }
            Ok(n)
        });
        let send = async |items: &[i64], again| b.deliver(items, again).await;
        items.send(Doubt::Resend, send).await
    });
    end.await.completed();
    let expected = [(4, true), (5, true), (6, true), (7, false)];
    assert_eq!(sent_by(&sim, "b"), expected);
    assert!(sim.rejects().is_empty());
}

/// Now the chunks have another size, and 8 is new between the items in doubt.
#[tokio::test(start_paused = true)]
async fn r22_a_chunk_has_only_items_that_are_in_doubt_or_none() {
    for chunks in [1, 2, 3, 4, 10] {
        let sim = killed_while_sending(Doubt::Resend).await;
        let next = Mail {
            source: records([1, 2, 3, 4, 8, 5, 6, 7]),
            chunks,
            ..Mail::new(Doubt::Resend)
        };
        next.start(sim.process("b")).await.completed();
        let expected = [(4, true), (8, false), (5, true), (6, true), (7, false)];
        assert_eq!(sent_by(&sim, "b"), expected, "in chunks of {chunks}");
        assert_eq!(counts(&sim), [8, 8, 0, 0]);
    }
}

/// The second start is frozen before it sends 4, 5 and 6 again, and the third one does it meanwhile.
#[tokio::test(start_paused = true)]
async fn r22_a_process_that_lost_its_part_does_not_send_what_is_in_doubt() {
    let sim = killed_while_sending(Doubt::Resend).await;
    // The lease is twice as long after a crash.
    let b = sim.process("b").on("work", 1, Fault::FreezeBefore(100));
    let c = sim.process("c");
    let program = async |p: Process| {
        one_step(&p, async |step| {
            let items = step.read(records(1..=7)).chunks(3).map(async |n| {
                p.point("work").await?;
                Ok(n)
            });
            let send = async |items: &[i64], again| p.deliver(items, again).await;
            items.send(Doubt::Resend, send).await
        })
        .await
    };
    let later = async {
        sleep(Duration::from_secs(1)).await;
        c.start(program).await
    };
    let (b, c) = tokio::join!(b.start(program), later);
    b.completed();
    c.completed();
    assert_eq!(sent_by(&sim, "b"), []);
    let expected = [(4, true), (5, true), (6, true), (7, false)];
    assert_eq!(sent_by(&sim, "c"), expected);
}

/// The second start sends 4 and 5 again, and is killed before it comes to 6.
#[tokio::test(start_paused = true)]
async fn r22_an_item_stays_in_doubt_until_its_chunk_went_out() {
    let sim = killed_while_sending(Doubt::Resend).await;
    let next = Mail {
        chunks: 2,
        ..Mail::new(Doubt::Resend)
    };
    let b = sim.process("b").on("deliver", 2, Fault::DieBefore);
    assert!(next.start(b).await.died());
    assert_eq!(sent_by(&sim, "b"), [(4, true), (5, true)]);
    next.start(sim.process("c")).await.completed();
    assert_eq!(sent_by(&sim, "c"), [(6, true), (7, false)]);
}

/// 8 is new and comes first. It is noted and sent while 4, 5 and 6 are still in doubt.
#[tokio::test(start_paused = true)]
async fn r22_a_new_chunk_does_not_end_the_doubt_about_older_ones() {
    let sim = killed_while_sending(Doubt::Resend).await;
    let next = Mail {
        source: records([1, 2, 3, 8, 4, 5, 6, 7]),
        ..Mail::new(Doubt::Resend)
    };
    let b = sim.process("b").on("deliver", 1, Fault::DieAfter);
    assert!(next.start(b).await.died());
    assert_eq!(sent_by(&sim, "b"), [(8, false)]);
    next.start(sim.process("c")).await.completed();
    let expected = [(8, true), (4, true), (5, true), (6, true), (7, false)];
    assert_eq!(sent_by(&sim, "c"), expected);
}

/// Starts `a`, and `b` a second later. Both come to their end.
async fn with_b(mail: &Mail, sim: &Sim, a: Process) {
    let b = async {
        sleep(Duration::from_secs(1)).await;
        mail.start(sim.process("b")).await
    };
    let (a, b) = tokio::join!(mail.start(a), b);
    a.completed();
    b.completed();
}

/// A process is frozen while it sends 4, 5 and 6, and the other one takes over.
#[tokio::test(start_paused = true)]
async fn r22_the_items_of_a_frozen_process_are_in_doubt_for_the_next_one() {
    for doubt in BOTH {
        for fault in [Fault::FreezeBefore(50), Fault::FreezeAfter(50)] {
            let sim = Sim::new(1);
            let a = sim.process("a").on("deliver", 2, fault);
            with_b(&Mail::new(doubt), &sim, a).await;
            match doubt {
                Doubt::Resend => {
                    let expected = [(4, true), (5, true), (6, true), (7, false)];
                    assert_eq!(sent_by(&sim, "b"), expected);
                    assert_eq!(counts(&sim), [7, 7, 0, 0]);
                }
                Doubt::Record => {
                    assert_eq!(sent_by(&sim, "b"), [(7, false)]);
                    assert_eq!(rejects(&sim), doubts(&[4, 5, 6]));
                    assert_eq!(counts(&sim), [7, 4, 0, 3]);
                }
                _ => unreachable!("there are two kinds"),
            }
        }
    }
}

/// A process is frozen when it has noted 4, 5 and 6, and the other one takes over. When the first
/// one wakes up, it would send them as if they were new.
#[tokio::test(start_paused = true)]
async fn r22_a_process_that_lost_its_part_after_the_note_sends_nothing() {
    for doubt in BOTH {
        let sim = Sim::new(1);
        let a = sim.process("a").on("commit", 3, Fault::FreezeAfter(50));
        with_b(&Mail::new(doubt), &sim, a).await;
        assert_eq!(sent_by(&sim, "a"), [1, 2, 3].map(|n| (n, false)));
    }
}

/// The answer about the note comes so late that the part belongs to the other process by then. The first one has heard
/// this from its heartbeat in the meantime, so it does not even call the function.
#[tokio::test(start_paused = true)]
async fn r22_a_process_that_hears_during_the_note_that_it_lost_its_part_sends_nothing() {
    let sim = Sim::new(1);
    let a = sim.process("a").on("commit", 3, Fault::Late(25));
    let a = [3, 4]
        .into_iter()
        .fold(a, |a, nth| a.on("beat", nth, Fault::HangBefore));
    let calls = RefCell::new(vec![]);
    let program = async |p: Process, is_slow: bool| {
        one_step(&p, async |step| {
            let items = step.read(records(1..=7)).chunks(3).map(async |n| {
                if is_slow && n == 4 {
                    sleep(Duration::from_secs(14)).await;
                }
                Ok(n)
            });
            let send = async |items: &[i64], again| {
                calls.borrow_mut().push((is_slow, items.to_vec(), again));
                Ok(())
            };
            items.send(Doubt::Resend, send).await
        })
        .await
    };
    let b = async {
        sleep(Duration::from_secs(1)).await;
        sim.process("b")
            .start(async |p| program(p, false).await)
            .await
    };
    let (a, b) = tokio::join!(a.start(async |p| program(p, true).await), b);
    a.completed();
    b.completed();
    let expected = [
        (true, vec![1, 2, 3], false),
        (false, vec![4, 5, 6], true),
        (false, vec![7], false),
    ];
    assert_eq!(*calls.borrow(), expected, "{}", sim.log());
}

/// A failover can lose the note about a chunk that went out. No rule promises anything then.
fn without_failover() -> impl Iterator<Item = Fault> {
    let all = Fault::all().into_iter();
    all.filter(|fault| !matches!(fault, Fault::Failover(_)))
}

/// Two parts at the same time, and each sends 4 items in chunks of 2.
async fn mail_in_parts(p: Process, doubt: Doubt) -> Result<Report<()>, Error> {
    p.job(Job::new("mail", "1"), async |cx| {
        let lists = cx.step("lists").parts(async || Ok(vec![10, 20]));
        lists
            .each(2, async |part, list: i64| {
                let items = part.read(records(list..list + 4)).chunks(2);
                let send = async |items: &[i64], again| p.deliver(items, again).await;
                items.send(doubt, send).await?;
                Ok(())
            })
            .await?;
        Ok(())
    })
    .await
}

const IN_PARTS: [i64; 8] = [10, 11, 12, 13, 20, 21, 22, 23];

/// Here an item can go out as new after another process has sent it again. The first process was
/// frozen in the middle of sending then, and nobody can hold that back.
#[test]
fn r22_resend_leaves_out_no_item_of_a_part_whatever_happens() {
    let program = async |p| mail_in_parts(p, Doubt::Resend).await;
    let explorer = Explorer::new(program, |sim: &Sim, _: &Case| {
        for n in IN_PARTS {
            let sent: Vec<_> = sim.sent().into_iter().filter(|s| s.item == n).collect();
            let new = sent.iter().filter(|s| !s.again).count();
            assert!(!sent.is_empty(), "{n} was not sent");
            assert!(new <= 1, "{n} was sent twice as if it was new");
        }
        assert!(sim.rejects().is_empty());
    });
    let explorer = explorer.faults(without_failover());
    explorer.processes(2).pairs(300).run();
}

/// One fault can only bring one chunk of each part into doubt.
#[test]
fn r22_record_sends_no_item_of_a_part_twice_whatever_happens() {
    let program = async |p| mail_in_parts(p, Doubt::Record).await;
    let explorer = Explorer::new(program, |sim: &Sim, case: &Case| {
        let recorded = rejects(sim);
        for n in IN_PARTS {
            let sent = sim.sent().iter().filter(|s| s.item == n).count();
            assert!(sent <= 1, "{n} was sent twice");
            assert!(sent == 1 || recorded.contains(&(n, "doubt")), "{n} is lost");
        }
        assert!(sim.sent().iter().all(|s| !s.again));
        assert!(recorded.len() <= 2 * 2 * case.faults.len());
    });
    let explorer = explorer.faults(without_failover());
    explorer.processes(2).pairs(300).run();
}

/// The function of a part returns while the note about its first chunk is on its way, and the job goes on with the rest
/// later. It has come to the step once more by then, and has sent the chunk that was in doubt.
#[tokio::test(start_paused = true)]
async fn r22_a_chunk_is_not_sent_for_a_part_that_was_given_back() {
    let sim = Sim::new(1);
    let a = sim.process("a").on("commit", 1, Fault::Late(3));
    let calls = Rc::new(RefCell::new(vec![]));
    let program = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let left_behind = RefCell::new(None);
            for is_first in [true, false] {
                let each = async |part: Part<SimTx>, _: i64| {
                    let calls = Rc::clone(&calls);
                    let mut own = Box::pin(async move {
                        let send = async |_: &[i64], again| {
                            calls.borrow_mut().push(again);
                            Ok(())
                        };
                        part.read(records(1..=1)).send(Doubt::Resend, send).await
                    });
                    if is_first {
                        let done = timeout(Duration::from_secs(1), &mut own).await;
                        *left_behind.borrow_mut() = Some(own);
                        done??;
                    } else {
                        own.await?;
                    }
                    Ok(())
                };
                let parts = cx.step("send").parts(async || Ok(vec![1]));
                let _ = parts.each(1, each).await;
            }
            sleep(Duration::from_secs(5)).await;
            let own = left_behind.take().expect("the function was not called");
            own.await.unwrap_err();
            Ok(())
        };
        p.job(Job::new("mail", "1"), work).await
    };
    a.start(program).await.completed();
    assert_eq!(*calls.borrow(), [true], "{}", sim.log());
}

// ----- R23 -----

/// The function cannot tell whether anything went out, and this time nothing did. If the items may go out twice, the next start sends
/// them again. If not, they are recorded at once, and nothing is in doubt any more.
#[tokio::test(start_paused = true)]
async fn r23_after_an_error_from_sending_the_chunk_goes_out_again_or_is_recorded_at_once() {
    for doubt in BOTH {
        let sim = Sim::new(1);
        let failed = Fault::FailBefore(Cause::Other);
        let mail = Mail::new(doubt);
        let error = mail.start(sim.process("a").on("deliver", 2, failed)).await;
        let error = error.error();
        let text = format!("{error:?}");
        assert_eq!(error.kind(), ErrorKind::Function, "{text}");
        assert!(text.contains("send"), "{text}");
        assert!(text.contains("the call failed"), "{text}");
        assert_eq!(sent_by(&sim, "a"), [(1, false), (2, false), (3, false)]);
        let part = sim.parts()[0].clone();
        match doubt {
            Doubt::Resend => {
                assert_eq!(part.position, Some(3.into()));
                assert_eq!(part.sending, Some(json!({ "maybe": [4, 5, 6] })));
                assert!(sim.rejects().is_empty());
            }
            _ => {
                assert_eq!((part.position, part.sending), (Some(6.into()), None));
                assert_eq!(rejects(&sim), doubts(&[4, 5, 6]));
                for reject in sim.rejects() {
                    assert_eq!(
                        reject.reason,
                        "it may have been sent: the call failed (Other)"
                    );
                }
                assert_eq!(counts(&sim), [6, 3, 0, 3]);
            }
        }

        mail.start(sim.process("b")).await.completed();
        match doubt {
            Doubt::Resend => {
                let expected = [(4, true), (5, true), (6, true), (7, false)];
                assert_eq!(sent_by(&sim, "b"), expected);
                assert_eq!(counts(&sim), [7, 7, 0, 0]);
            }
            _ => {
                assert_eq!(sent_by(&sim, "b"), [(7, false)]);
                assert_eq!(rejects(&sim), doubts(&[4, 5, 6]));
                assert_eq!(counts(&sim), [7, 4, 0, 3]);
            }
        }
    }
}

/// Sends 1 to 7 in chunks of 3. Without a connection it says that nothing went out.
async fn mail_with_connection(p: Process, doubt: Doubt) -> Result<Report<()>, Error> {
    one_step(&p, async |step| {
        let send = async |items: &[i64], again| {
            p.point("connect").await.map_err(not_sent)?;
            p.deliver(items, again).await
        };
        step.read(records(1..=7)).chunks(3).send(doubt, send).await
    })
    .await
}

#[tokio::test(start_paused = true)]
async fn r23_a_chunk_that_was_not_sent_is_not_in_doubt() {
    for doubt in BOTH {
        let sim = Sim::new(1);
        let mail = async |p| mail_with_connection(p, doubt).await;
        let failed = Fault::FailBefore(Cause::Other);
        let a = sim.process("a").on("connect", 2, failed);
        let error = a.start(mail).await.error();
        assert_eq!(error.kind(), ErrorKind::Function, "{error:?}");
        assert_eq!(sim.parts()[0].sending, None);

        sim.process("b").start(mail).await.completed();
        let expected = [4, 5, 6, 7].map(|n| (n, false));
        assert_eq!(sent_by(&sim, "b"), expected);
        assert!(sim.rejects().is_empty());
        assert_eq!(counts(&sim), [7, 7, 0, 0]);
    }
}

/// The function looks whether to stop before it sends anything.
#[tokio::test(start_paused = true)]
async fn r23_a_chunk_that_was_not_sent_because_of_a_stop_is_not_in_doubt() {
    for doubt in BOTH {
        let sim = Sim::new(1);
        let mail = async |p: Process| {
            p.job(Job::new("mail", "1"), async |cx| {
                let send = async |items: &[i64], again| {
                    p.point("connect").await?;
                    if cx.stopping() {
                        let stopped = Error::new(ErrorKind::Stopped, "asked to stop");
                        return Err(not_sent(stopped));
                    }
                    p.deliver(items, again).await
                };
                let items = cx.step("send").read(records(1..=7)).chunks(3);
                items.send(doubt, send).await?;
                Ok(())
            })
            .await
        };
        let a = sim.process("a").on("connect", 2, Fault::Stop);
        let error = a.start(mail).await.error();
        assert_eq!(error.kind(), ErrorKind::Stopped, "{error:?}");
        assert_eq!(sim.starts()[0].ending, Some("stopped"));

        sim.process("b").start(mail).await.completed();
        assert_eq!(sent_by(&sim, "b"), [4, 5, 6, 7].map(|n| (n, false)));
        assert_eq!(counts(&sim), [7, 7, 0, 0]);
    }
}

/// The first start may have sent the chunk. That the second one did not says nothing about it.
#[tokio::test(start_paused = true)]
async fn r23_a_chunk_that_was_in_doubt_before_stays_in_doubt() {
    let sim = Sim::new(1);
    let mail = async |p| mail_with_connection(p, Doubt::Resend).await;
    let a = sim.process("a").on("deliver", 2, Fault::DieAfter);
    assert!(a.start(mail).await.died());
    let failed = Fault::FailBefore(Cause::Other);
    let b = sim.process("b").on("connect", 1, failed);
    b.start(mail).await.error();
    assert!(sent_by(&sim, "b").is_empty());

    sim.process("c").start(mail).await.completed();
    let expected = [(4, true), (5, true), (6, true), (7, false)];
    assert_eq!(sent_by(&sim, "c"), expected);
}

/// 8 is new, and comes before the items in doubt. Nothing goes out, so its note is taken back.
#[tokio::test(start_paused = true)]
async fn r23_older_doubts_stay_when_a_chunk_was_not_sent() {
    let sim = killed_while_sending(Doubt::Resend).await;
    let b = sim.process("b");
    let end = start(b, async |step| {
        let items = step.read(records([1, 2, 3, 8, 4, 5, 6, 7]));
        let closed = async |_: &[i64], _| Err(not_sent("no connection"));
        items.chunks(3).send(Doubt::Resend, closed).await
    });
    end.await.error();
    let next = Mail {
        source: records([1, 2, 3, 8, 4, 5, 6, 7]),
        ..Mail::new(Doubt::Resend)
    };
    next.start(sim.process("c")).await.completed();
    let expected = [(8, false), (4, true), (5, true), (6, true), (7, false)];
    assert_eq!(sent_by(&sim, "c"), expected);
}

/// An error type of the job itself. What happened is in its `source`.
#[derive(Debug)]
struct MailError(BoxError);

impl fmt::Display for MailError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the mails cannot be sent")
    }
}

impl StdError for MailError {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        Some(&*self.0)
    }
}

#[tokio::test(start_paused = true)]
async fn r23_not_sent_is_found_inside_of_an_error_of_the_job() {
    let sim = Sim::new(1);
    let end = start(sim.process("a"), async |step| {
        let closed = async |_: &[i64], _| Err(MailError(not_sent("no connection")).into());
        let items = step.read(records(1..=7)).chunks(3);
        items.send(Doubt::Resend, closed).await
    });
    end.await.error();
    assert_eq!(sim.parts()[0].sending, None);
    Mail::new(Doubt::Resend)
        .start(sim.process("b"))
        .await
        .completed();
    let expected: Vec<_> = (1..=7).map(|n| (n, false)).collect();
    assert_eq!(sent_by(&sim, "b"), expected);
}

#[test]
fn r23_not_sent_takes_nothing_back_that_went_out_whatever_happens() {
    for doubt in BOTH {
        let mail = async move |p| mail_with_connection(p, doubt).await;
        let explorer = Explorer::new(mail, |sim: &Sim, _: &Case| {
            is_told_the_truth(sim);
            for n in 1..=7 {
                let sent = sim.sent().iter().any(|s| s.item == n);
                assert!(sent || rejects(sim).contains(&(n, "doubt")), "{n} is lost");
            }
        });
        let explorer = explorer.faults(without_failover());
        explorer.pairs(300).run();
    }
}

// ----- R24 -----

/// Sends 1 to 7 in chunks of 3, and writes a row for each of them with what it was told.
async fn mail_with_rows(p: Process, doubt: Doubt) -> Result<Report<()>, Error> {
    one_step(&p, async |step| {
        let send = async |items: &[i64], again| p.deliver(items, again).await;
        let then = async |tx: &mut SimTx, items: &[i64], sent: Option<&()>| {
            assert!(!items.is_empty());
            for n in items {
                tx.insert("mails", *n, sent.is_some()).await?;
            }
            p.point("then").await
        };
        let items = step.read(records(1..=7)).chunks(3);
        items.send_then(doubt, send, then).await
    })
    .await
}

/// The items with a row that says that they were sent, and those with one that says they were not.
fn mails(sim: &Sim) -> [Vec<i64>; 2] {
    ["true", "false"].map(|sent| {
        let rows = sim
            .rows("mails")
            .into_iter()
            .filter(|row| row.value == sent);
        rows.map(|row| row.key).collect()
    })
}

/// Checks that the rows belong to the position and to the items that were recorded.
fn agree(sim: &Sim) {
    let position = sim.parts()[0].position.clone();
    let last = position.map_or(0, |position| position.as_i64().unwrap());
    let recorded: Vec<i64> = rejects(sim).into_iter().map(|(n, _)| n).collect();
    let sent = (1..=last).filter(|n| !recorded.contains(n)).collect();
    assert_eq!(mails(sim), [sent, recorded]);
    assert!(sim.rows("mails").iter().all(|row| row.writes == 1));
}

/// 4 to 6 were in doubt. Takes one commit back after another, to see what each of them had left.
#[tokio::test(start_paused = true)]
async fn r24_the_rows_are_saved_in_the_transaction_that_marks_the_chunk() {
    for doubt in BOTH {
        let sim = Sim::new(1);
        let mail = async |p| mail_with_rows(p, doubt).await;
        let a = sim.process("a").on("then", 2, Fault::DieBefore);
        assert!(a.start(mail).await.died());
        sim.process("b").start(mail).await.completed();
        let expected = match doubt {
            Doubt::Resend => [vec![1, 2, 3, 4, 5, 6, 7], vec![]],
            Doubt::Record => [vec![1, 2, 3, 7], vec![4, 5, 6]],
            _ => unreachable!("there are two kinds"),
        };
        assert_eq!(mails(&sim), expected);
        while !sim.parts().is_empty() {
            agree(&sim);
            sim.failover(1);
        }
    }
}

#[test]
fn r24_every_item_has_one_row_that_tells_what_became_of_it_whatever_happens() {
    for doubt in BOTH {
        let mail = async move |p| mail_with_rows(p, doubt).await;
        let explorer = Explorer::new(mail, |sim: &Sim, _: &Case| {
            assert_eq!(sim.parts()[0].position, Some(7.into()));
            agree(sim);
            is_told_the_truth(sim);
        });
        let explorer = explorer.faults(without_failover());
        explorer.pairs(300).run();
    }
}

/// A function of another step has all the room there is for ten minutes. What is written about the mails does not wait for that, only
/// for others that write about theirs. That does not end with the wish to stop, because the mails are out.
#[tokio::test(start_paused = true)]
async fn r24_what_is_written_about_sent_items_does_not_wait_for_long_functions() {
    for (stops, by_item) in [(false, false), (true, false), (false, true), (true, true)] {
        let sim = Sim::new(1);
        sim.set_rooms(1);
        let a = sim.process("a");
        let took = Cell::new(Duration::ZERO);
        let program = async |p: Process| {
            let long = async |tx: &mut SimTx| {
                for _ in 0..60 {
                    sleep(Duration::from_secs(10)).await;
                    tx.get("rows", 0).await?;
                }
                Ok(())
            };
            let each = async |part: Part<SimTx>, n: i64| {
                let send = async |items: &[i64], again| p.deliver(items, again).await;
                let then = async |tx: &mut SimTx, items: &[i64], _: Option<&()>| {
                    sleep(Duration::from_secs(20)).await;
                    tx.insert("mails", items[0], "").await
                };
                let send_each = async |items: &[i64], again| {
                    send(items, again).await?;
                    Ok(vec![Ok(())])
                };
                let then_each = async |tx: &mut SimTx, items: &[(i64, Option<()>)]| {
                    then(tx, &[items[0].0], None).await
                };
                let items = part.read(records([n]));
                let _ = match by_item {
                    false => items.send_then(Doubt::Resend, send, then).await?,
                    true => {
                        let both = items.send_each_then(Doubt::Resend, send_each, then_each);
                        both.await?
                    }
                };
                took.set(sim.elapsed());
                Ok(())
            };
            let work = async |cx: Cx<SimTx>| {
                let mails = cx.step("mails").parts(async || Ok(vec![1, 2, 3]));
                tokio::try_join!(cx.step("long").tx(long), mails.each(3, each))?;
                Ok(())
            };
            p.job(Job::new("job", "1"), work).await
        };
        let asked = async {
            sleep(Duration::from_secs(10)).await;
            if stops {
                a.stop();
            }
        };
        let (end, ()) = tokio::join!(a.start(program), asked);
        end.completed();
        assert_eq!(took.get().as_secs(), 60, "stops: {stops}");
        let sent = sim.sent().iter().map(|sent| sent.item).collect();
        for mut mails in [sim.keys("mails"), sent] {
            mails.sort_unstable();
            assert_eq!(mails, [1, 2, 3], "stops: {stops}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn r24_the_chunk_is_not_sent_again_when_its_rows_are_tried_again() {
    let places = [("then", 2), ("commit", 4)];
    for (point, nth) in places {
        let sim = Sim::new(1);
        let mail = async |p| mail_with_rows(p, Doubt::Resend).await;
        let lost = Fault::FailBefore(Cause::Passing);
        sim.process("a")
            .on(point, nth, lost)
            .start(mail)
            .await
            .completed();
        let once = [1, 2, 3, 4, 5, 6, 7].map(|n| (n, false));
        assert_eq!(sent_by(&sim, "a"), once, "{point}");
        assert_eq!(sim.keys("mails"), [1, 2, 3, 4, 5, 6, 7]);
    }
}

/// The chunk went out, but this could not be saved.
#[tokio::test(start_paused = true)]
async fn r24_a_chunk_whose_rows_fail_is_in_doubt() {
    for doubt in BOTH {
        let sim = Sim::new(1);
        let mail = async |p| mail_with_rows(p, doubt).await;
        let failed = Fault::FailBefore(Cause::Other);
        let a = sim.process("a").on("then", 2, failed);
        let error = a.start(mail).await.error();
        assert_eq!(error.kind(), ErrorKind::Function, "{error:?}");
        assert_eq!(sim.keys("mails"), [1, 2, 3]);

        sim.process("b").start(mail).await.completed();
        agree(&sim);
        let in_doubt = [(4, true), (5, true), (6, true)];
        match doubt {
            Doubt::Resend => assert_eq!(sent_by(&sim, "b")[..3], in_doubt),
            Doubt::Record => assert_eq!(rejects(&sim), doubts(&[4, 5, 6])),
            _ => unreachable!("there are two kinds"),
        }
    }
}

/// R20 for the function that writes the rows. The chunk went out before.
#[tokio::test(start_paused = true)]
async fn r24_the_second_function_must_not_end_the_transaction() {
    let sim = Sim::new(1);
    let a = sim.process("a");
    let end = start(a.clone(), async |step| {
        let send = async |items: &[i64], again| a.deliver(items, again).await;
        let then = async |tx: &mut SimTx, _: &[i64], _: Option<&()>| tx.commit().await;
        let items = step.read(records(1..=7)).chunks(3);
        items.send_then(Doubt::Resend, send, then).await
    });
    let error = end.await.error();
    let text = format!("{error:?}");
    assert_eq!(error.kind(), ErrorKind::Misuse, "{text}");
    assert!(text.contains("transaction"), "{text}");
    assert_eq!(sim.parts()[0].position, None);

    let mail = Mail::new(Doubt::Resend);
    mail.start(sim.process("b")).await.completed();
    let again = [(1, true), (2, true), (3, true)];
    assert_eq!(sent_by(&sim, "b")[..3], again);
}

/// The job comes to the step once more. The chunk is in doubt, but this start could not note it as sent the next time
/// either, so it does not send it again.
#[tokio::test(start_paused = true)]
async fn r24_nothing_is_sent_again_if_the_second_function_is_not_called_again() {
    let sim = Sim::new(1);
    let program = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            for _ in 0..3 {
                let send = async |items: &[i64], again| p.deliver(items, again).await;
                let then = async |tx: &mut SimTx, _: &[i64], _: Option<&()>| tx.commit().await;
                let items = cx.step("send").read(records(1..=7)).chunks(3);
                let sent = items.send_then(Doubt::Resend, send, then).await;
                sent.unwrap_err();
            }
            Ok(())
        };
        p.job(Job::new("mail", "1"), work).await
    };
    sim.process("a").start(program).await.error();
    assert_eq!(sent_by(&sim, "a"), [(1, false), (2, false), (3, false)]);
}

// ----- R25 -----

/// 5 is gone, or its place is before the position now. 7 fails and is recorded in its own chunk, so
/// the order of the records shows when 5 was.
#[tokio::test(start_paused = true)]
async fn r25_an_item_in_doubt_that_is_gone_is_recorded_at_the_end() {
    for doubt in BOTH {
        for numbers in [vec![1, 2, 3, 4, 6, 7, 8], vec![1, 5, 2, 3, 4, 6, 7, 8]] {
            let sim = killed_while_sending(doubt).await;
            let next = Mail {
                source: records(numbers),
                failing: vec![7],
                max_rejects: 1,
                ..Mail::new(doubt)
            };
            next.start(sim.process("b")).await.completed();
            match doubt {
                Doubt::Resend => {
                    let sent = [(4, true), (6, true), (8, false)];
                    assert_eq!(sent_by(&sim, "b"), sent);
                    assert_eq!(rejects(&sim), [(7, "work"), (5, "doubt")]);
                    assert_eq!(counts(&sim), [7, 6, 1, 1]);
                }
                Doubt::Record => {
                    assert_eq!(sent_by(&sim, "b"), [(8, false)]);
                    let last = [(7, "work"), (5, "doubt")];
                    let expected = [&doubts(&[4, 6])[..], &last].concat();
                    assert_eq!(rejects(&sim), expected);
                    assert_eq!(counts(&sim), [7, 4, 1, 3]);
                }
                _ => unreachable!("there are two kinds"),
            }
        }
    }
}

/// The source ends where the first start came to, so nothing is read any more.
#[tokio::test(start_paused = true)]
async fn r25_items_in_doubt_are_recorded_when_nothing_is_left_to_read() {
    for doubt in BOTH {
        let sim = killed_while_sending(doubt).await;
        let next = Mail {
            source: records(1..=3),
            ..Mail::new(doubt)
        };
        next.start(sim.process("b")).await.completed();
        assert!(sent_by(&sim, "b").is_empty());
        assert_eq!(rejects(&sim), doubts(&[4, 5, 6]));
        assert_eq!(counts(&sim), [3, 3, 0, 3]);
        assert!(sim.parts()[0].done);
    }
}

/// Every record has changed: it is ten times as much now.
#[tokio::test(start_paused = true)]
async fn r25_an_item_in_doubt_goes_out_the_way_it_is_now() {
    let sim = killed_while_sending(Doubt::Resend).await;
    let b = sim.process("b");
    let end = start(b.clone(), async |step| {
        let items = step.read(records(1..=7)).chunks(3);
        let items = items.map(async |n| Ok(10 * n));
        let send = async |items: &[i64], again| b.deliver(items, again).await;
        items.send(Doubt::Resend, send).await
    });
    end.await.completed();
    let expected = [(40, true), (50, true), (60, true), (70, false)];
    assert_eq!(sent_by(&sim, "b"), expected);
}

/// The items in doubt come in another order, with a new one before them.
#[tokio::test(start_paused = true)]
async fn r25_an_item_in_doubt_is_known_at_another_place() {
    for doubt in BOTH {
        let sim = killed_while_sending(doubt).await;
        let next = Mail {
            source: records([1, 2, 3, 7, 6, 5, 4]),
            ..Mail::new(doubt)
        };
        next.start(sim.process("b")).await.completed();
        let mut sent = sent_by(&sim, "b");
        sent.sort();
        match doubt {
            Doubt::Resend => {
                let expected = [(4, true), (5, true), (6, true), (7, false)];
                assert_eq!(sent, expected);
                assert!(sim.rejects().is_empty());
            }
            Doubt::Record => {
                assert_eq!(sent, [(7, false)]);
                let mut recorded = rejects(&sim);
                recorded.sort();
                assert_eq!(recorded, doubts(&[4, 5, 6]));
            }
            _ => unreachable!("there are two kinds"),
        }
    }
}

/// The first start sends 1 to 8 in chunks of 3, where 2 is set aside. After that the source has
/// changed: 4 and 7 are gone, 9 and 10 are new, 5 is not wanted, 6 is left out, and the chunks have
/// 2 items. The function of each item writes down what is in doubt: nothing goes out meanwhile.
async fn changing_mail(p: Process, doubt: Doubt) -> Result<Report<()>, Error> {
    let sim = p.sim();
    let is_first = sim.starts().is_empty();
    let (source, chunks) = match is_first {
        true => (records(1..=8), 3),
        false => (records([1, 2, 3, 9, 5, 6, 8, 10]), 2),
    };
    one_step(&p, async |step| {
        let items = step.read(source).chunks(chunks).max_rejects(2);
        let items = items.filter_map(async |n| {
            let note = sim.parts()[0].sending.clone().unwrap_or_default();
            for n in note["maybe"].as_array().into_iter().flatten() {
                sim.put("in doubt", n.as_i64().unwrap(), "");
            }
            match n {
                2 => Err("2 is not wanted")?,
                5 if !is_first => Err("5 is not wanted any more")?,
                6 if !is_first => Ok(None),
                n => Ok(Some(n)),
            }
        });
        let send = async |items: &[i64], again| p.deliver(items, again).await;
        items.send(doubt, send).await
    })
    .await
}

/// An item that would be sent again and fails now is a bad one.
#[test]
fn r25_no_item_in_doubt_disappears_whatever_happens() {
    for doubt in BOTH {
        let mail = async move |p| changing_mail(p, doubt).await;
        let explorer = Explorer::new(mail, move |sim: &Sim, _: &Case| {
            let recorded = rejects(sim);
            let in_doubt = sim.keys("in doubt");
            let kind_of = |n| match (n, doubt) {
                (5, Doubt::Resend) => "work",
                _ => "doubt",
            };
            for n in &in_doubt {
                // The first start can have tried again, too, and then it is still in doubt.
                let mut sent = sim.sent().into_iter();
                let resent = sent.any(|s| s.item == *n && s.again && s.process != "1");
                let is_recorded = recorded.contains(&(*n, kind_of(*n)));
                assert!(resent != is_recorded, "{n} is lost");
            }
            // Those that got no answer are recorded at once, and no function has read of them in a note.
            let at_once = sim.rejects().into_iter();
            let at_once = at_once.filter(|r| r.reason.starts_with("it may have been sent: "));
            let at_once: Vec<_> = at_once.map(|r| r.position.as_i64().unwrap()).collect();
            assert!(at_once.is_empty() || doubt == Doubt::Record, "{at_once:?}");
            for (n, kind) in &recorded {
                let expected = match n {
                    _ if in_doubt.contains(n) => kind_of(*n),
                    _ if at_once.contains(n) => "doubt",
                    2 | 5 => "work",
                    _ => panic!("{n} was recorded for no reason"),
                };
                assert_eq!(*kind, expected);
                let times = recorded.iter().filter(|(other, _)| other == n).count();
                assert_eq!(times, 1, "{n} was recorded twice");
            }
            is_told_the_truth(sim);
            let [_, _, rejected, doubtful] = counts(sim);
            let is_doubt = |(_, kind): &&(i64, &str)| *kind == "doubt";
            assert_eq!(doubtful as usize, recorded.iter().filter(is_doubt).count());
            assert_eq!((rejected + doubtful) as usize, recorded.len());
        });
        let explorer = explorer.faults(without_failover());
        explorer.pairs(500).run();
    }
}

// ----- sending with a result for each item -----

/// What the receiver says to an item.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Says {
    Yes,
    /// It does not take this one, and says so before it does anything.
    No,
    /// It is busy, for so many calls.
    Busy(u32),
    /// There is no answer, for so many calls. The item has arrived.
    Nothing(u32),
    /// Something is wrong with all of them.
    Closed,
}

/// Sends the numbers 1 to 7 in chunks of 4, and writes in the same transaction which ones were sent.
#[derive(Debug, Clone)]
struct Post {
    /// Whether there is a call for each item, all of a chunk at the same time.
    one: bool,
    doubt: Doubt,
    chunks: usize,
    max_rejects: u64,
    max_in_doubt: Option<u64>,
    tries: Option<u32>,
    says: Vec<(i64, Says)>,
}

impl Post {
    fn new(doubt: Doubt, says: &[(i64, Says)]) -> Self {
        Post {
            one: false,
            doubt,
            chunks: 4,
            max_rejects: 0,
            max_in_doubt: None,
            tries: None,
            says: says.to_vec(),
        }
    }

    /// With one call for the whole chunk, and with one for each item.
    fn both(doubt: Doubt, says: &[(i64, Says)]) -> [Self; 2] {
        [false, true].map(|one| Post {
            one,
            ..Post::new(doubt, says)
        })
    }

    /// The calls count from the beginning in every process, as those of a service that nobody else uses would not.
    async fn run(&self, p: Process) -> Result<Report<()>, Error> {
        let calls = RefCell::new(BTreeMap::<i64, u32>::new());
        one_step(&p, async |step| {
            let items = step.read(p.numbers(1..=7)).chunks(self.chunks);
            let mut items = items.max_rejects(self.max_rejects);
            if let Some(tries) = self.tries {
                items = items.tries(tries);
            }
            if let Some(items_in_doubt) = self.max_in_doubt {
                items = items.max_in_doubt(items_in_doubt);
            }
            // What the receiver says to an item, and whether that has arrived.
            let says = |n: &i64| {
                let mut calls = calls.borrow_mut();
                let call = *calls.entry(*n).and_modify(|n| *n += 1).or_insert(1);
                let says = self.says.iter().find(|(m, _)| m == n);
                match says.map_or(Says::Yes, |(_, says)| *says) {
                    Says::No => (Err(not_sent("no such address")), false),
                    Says::Busy(times) if call <= times => (Err(passing(not_sent("busy"))), false),
                    Says::Nothing(times) if call <= times => (Err(passing("no answer")), true),
                    Says::Closed => (Err(fatal(not_sent("the password is wrong"))), false),
                    _ => (Ok(format!("number {n}")), true),
                }
            };
            let send = async |items: &[i64], again: bool| {
                assert!(!items.is_empty());
                let (results, has_arrived): (Vec<_>, Vec<_>) = items.iter().map(says).unzip();
                let arrived = items.iter().zip(has_arrived).filter(|(_, has)| *has);
                let arrived: Vec<_> = arrived.map(|(n, _)| *n).collect();
                p.deliver(&arrived, again).await?;
                Ok(results)
            };
            let send_one = async |n: &i64, again: bool| {
                let (result, has_arrived) = says(n);
                let arrived: Vec<_> = has_arrived.then_some(*n).into_iter().collect();
                // An error of the connection says nothing about the item.
                p.deliver(&arrived, again).await.map_err(passing)?;
                result
            };
            let then = async |tx: &mut SimTx, items: &[(i64, Option<String>)]| {
                assert!(!items.is_empty());
                for (n, answer) in items {
                    let answer = answer.as_deref().unwrap_or("in doubt");
                    tx.insert("mails", *n, answer).await?;
                }
                Ok(())
            };
            match self.one {
                false => items.send_each_then(self.doubt, send, then).await,
                true => {
                    let items = items.at_once(self.chunks);
                    items.send_one_then(self.doubt, send_one, then).await
                }
            }
        })
        .await
    }

    async fn start(&self, p: Process) -> End<Report<()>> {
        p.start(async |p| self.run(p).await).await
    }
}

/// The same as `sent_by`, in the order of the items. Calls that are under way at the same time can arrive in any order.
fn arrived_from(sim: &Sim, process: &str) -> Vec<(i64, bool)> {
    let mut sent = sent_by(sim, process);
    sent.sort();
    sent
}

/// What the job has written about the items, in the order of the items.
fn noted(sim: &Sim) -> Vec<(i64, String)> {
    let mut rows: Vec<_> = sim
        .rows("mails")
        .into_iter()
        .map(|r| (r.key, r.value))
        .collect();
    rows.sort();
    rows
}

fn numbers(items: impl IntoIterator<Item = i64>) -> Vec<(i64, String)> {
    items
        .into_iter()
        .map(|n| (n, format!("number {n}")))
        .collect()
}

/// One bad item in each chunk. The others are sent once, and the bad ones are set aside.
#[tokio::test(start_paused = true)]
async fn r21_an_item_that_cannot_be_sent_is_set_aside_and_the_others_are_sent() {
    let all = BOTH.map(|doubt| Post::both(doubt, &[(2, Says::No), (7, Says::No)]));
    for mut post in all.concat() {
        let sim = Sim::new(1);
        post.max_rejects = 2;
        post.start(sim.process("a")).await.completed();
        assert_eq!(arrived_from(&sim, "a"), [1, 3, 4, 5, 6].map(|n| (n, false)));
        assert_eq!(noted(&sim), numbers([1, 3, 4, 5, 6]));
        assert_eq!(rejects(&sim), [(2, "send"), (7, "send")]);
        assert_eq!(sim.rejects()[0].reason, "no such address");
        assert_eq!(counts(&sim), [7, 5, 2, 0]);
    }
}

/// The limit is one, and there are two in the first chunk. What went out with them is noted, also behind the one that is
/// too many. The next start tries that one again, together with two more, and the one after it has nothing else to send.
#[tokio::test(start_paused = true)]
async fn r21_what_was_sent_beside_one_too_many_is_not_sent_again() {
    let all = BOTH.map(|doubt| Post::both(doubt, &[(1, Says::No), (3, Says::No)]));
    for mut post in all.concat() {
        let sim = Sim::new(1);
        post.max_rejects = 1;
        for (name, sent) in [("a", vec![2, 4]), ("b", vec![5, 6]), ("c", vec![])] {
            let error = post.start(sim.process(name)).await.error();
            let text = format!("{error:?}");
            assert_eq!(error.kind(), ErrorKind::Function, "{text}");
            assert!(
                text.contains("the item at 3 cannot be sent, and 1 were set aside"),
                "{text}"
            );
            let sent: Vec<_> = sent.into_iter().map(|n| (n, false)).collect();
            assert_eq!(arrived_from(&sim, name), sent);
            assert_eq!(sim.parts()[0].position, Some(2.into()));
        }
        post.max_rejects = 2;
        post.start(sim.process("d")).await.completed();
        assert_eq!(noted(&sim), numbers([2, 4, 5, 6, 7]));
        assert_eq!(rejects(&sim), [(1, "send"), (3, "send")]);
        assert_eq!(counts(&sim), [7, 5, 2, 0]);
        let sent = sim.sent().into_iter().map(|sent| (sent.item, sent.again));
        let sent: BTreeMap<_, _> = sent.collect();
        assert_eq!(sent, [2, 4, 5, 6, 7].map(|n| (n, false)).into());
        assert_eq!(sim.sent().len(), 5);
    }
}

/// The receiver is busy for some. Only those go out again, and none of them was sent before.
#[tokio::test(start_paused = true)]
async fn r23_only_the_items_that_did_not_go_out_go_out_again() {
    let all = BOTH.map(|doubt| Post::both(doubt, &[(2, Says::Busy(3)), (4, Says::Busy(1))]));
    for post in all.concat() {
        let sim = Sim::new(1);
        post.start(sim.process("a")).await.completed();
        let sent = sent_by(&sim, "a");
        assert_eq!(
            arrived_from(&sim, "a"),
            (1..=7).map(|n| (n, false)).collect::<Vec<_>>()
        );
        // 4 goes out in the second round, and 2 in the fourth. Nothing of the next chunk does before that.
        assert_eq!(sent[2..4], [(4, false), (2, false)], "{sent:?}");
        assert_eq!(noted(&sim), numbers(1..=7));
        assert_eq!(counts(&sim), [7, 7, 0, 0]);
    }
}

/// 3 has arrived, but the sender does not know. With `Resend` it goes out again and the function is told. With `Record` it is written
/// down at once that it is in doubt, and the step ends. What the others got as an answer counts, and the next start goes on behind them.
#[tokio::test(start_paused = true)]
async fn r23_only_the_item_without_an_answer_is_in_doubt() {
    for post in Post::both(Doubt::Resend, &[(3, Says::Nothing(1))]) {
        let sim = Sim::new(1);
        post.start(sim.process("a")).await.completed();
        let sent = sent_by(&sim, "a");
        let first: BTreeMap<_, _> = sent[..4].iter().copied().collect();
        assert_eq!(first, [1, 2, 3, 4].map(|n| (n, false)).into());
        assert_eq!(sent[4], (3, true));
        assert_eq!(noted(&sim), numbers(1..=7));
        assert_eq!(counts(&sim), [7, 7, 0, 0]);
    }
    for post in Post::both(Doubt::Record, &[(3, Says::Nothing(1))]) {
        only_3_is_recorded(post).await;
    }
}

async fn only_3_is_recorded(post: Post) {
    let sim = Sim::new(1);
    let error = post.start(sim.process("a")).await.error();
    let text = "the item at 3 may have been sent. It is recorded as in doubt";
    assert!(format!("{error:?}").contains(text), "{error:?}");
    let mut expected = numbers(1..=7);
    expected[2].1 = "in doubt".into();
    assert_eq!(noted(&sim), expected[..4]);
    assert_eq!(rejects(&sim), doubts(&[3]));
    assert_eq!(sim.rejects()[0].reason, "it may have been sent: no answer");
    assert_eq!(counts(&sim), [4, 3, 0, 1]);
    let part = sim.parts()[0].clone();
    assert_eq!((part.position, part.sending), (Some(4.into()), None));

    post.start(sim.process("b")).await.completed();
    assert_eq!(arrived_from(&sim, "b"), [5, 6, 7].map(|n| (n, false)));
    assert_eq!(noted(&sim), expected);
    assert_eq!(rejects(&sim), doubts(&[3]));
    assert_eq!(counts(&sim), [7, 6, 0, 1]);
}

/// Something is wrong with all of them, so no item is to blame. Nothing went out, and the next start sends them as if for the
/// first time.
#[tokio::test(start_paused = true)]
async fn r23_an_error_that_is_not_about_the_item_ends_the_step() {
    let all = BOTH.map(|doubt| Post::both(doubt, &[(2, Says::Closed), (3, Says::Closed)]));
    for mut post in all.concat() {
        let sim = Sim::new(1);
        post.max_rejects = 7;
        let error = post.start(sim.process("a")).await.error();
        assert!(
            format!("{error:?}").contains("the password is wrong"),
            "{error:?}"
        );
        assert!(sim.rejects().is_empty());
        assert_eq!(noted(&sim), numbers([1, 4]));
        post.says.clear();
        post.start(sim.process("b")).await.completed();
        assert_eq!(arrived_from(&sim, "b"), [2, 3, 5, 6, 7].map(|n| (n, false)));
        assert_eq!(noted(&sim), numbers(1..=7));
        assert_eq!(counts(&sim), [7, 7, 0, 0]);
    }
}

/// The receiver is always busy for 2, and never answers for 6. After three tries each they are bad items.
#[tokio::test(start_paused = true)]
async fn r23_an_item_that_was_sent_often_enough_is_to_blame() {
    let says = [(2, Says::Busy(99)), (6, Says::Nothing(99))];
    for post in Post::both(Doubt::Resend, &says) {
        often_enough(post).await;
    }
}

async fn often_enough(mut post: Post) {
    let sim = Sim::new(1);
    (post.max_rejects, post.tries) = (2, Some(3));
    post.start(sim.process("a")).await.completed();
    assert_eq!(noted(&sim), numbers([1, 3, 4, 5, 7]));
    let reasons: Vec<_> = sim
        .rejects()
        .into_iter()
        .map(|r| (r.kind, r.reason))
        .collect();
    let busy = "it was tried 3 times: busy";
    let lost = "it may have been sent, and fails now: it was tried 3 times: no answer";
    assert_eq!(reasons, [("send", busy.into()), ("send", lost.into())]);
    let again = sent_by(&sim, "a").into_iter().filter(|(n, _)| *n == 6);
    assert_eq!(
        again.collect::<Vec<_>>(),
        [(6, false), (6, true), (6, true)]
    );
}

/// Whoever reads the error of a start wants to know whether something may have arrived, and what becomes of it. That is another sentence than
/// for what has not gone out.
#[tokio::test(start_paused = true)]
async fn r23_an_error_says_whether_something_may_have_arrived() {
    /// What goes out, and whether each item has a result of its own.
    #[derive(Debug, Clone, Copy)]
    enum Goes {
        Together,
        TogetherForEach,
        InAList,
        Alone,
    }
    use Goes::*;
    let all = [
        (
            Together,
            "the chunk from 1 to 3",
            "cannot send the chunk from 1 to 3",
        ),
        (
            TogetherForEach,
            "the chunk from 1 to 3",
            "cannot send the items from 1 to 3",
        ),
        (InAList, "the item at 2", "the item at 2 cannot be sent"),
        (Alone, "the item at 2", "the item at 2 cannot be sent"),
    ];
    for (goes, which, not_gone) in all {
        for (doubt, next) in [
            (Doubt::Resend, ", and goes out again."),
            (
                Doubt::Record,
                ". It is recorded as in doubt, and the next start goes on behind it.",
            ),
        ] {
            for went_out in [false, true] {
                let silent = |n: &i64| match (n, went_out) {
                    (2, true) => Err(passing("no answer")),
                    (2, false) => Err(passing(not_sent("no answer"))),
                    _ => Ok(()),
                };
                let mail = async |step: Step<SimTx>| {
                    let items = step.read(records(1..=3)).chunks(3);
                    match goes {
                        Together => items.send(doubt, async |_, _| silent(&2)).await,
                        TogetherForEach => {
                            let none =
                                async |_: &[i64], _| silent(&2).map(|()| Vec::<Result<()>>::new());
                            items.send_each(doubt, none).await
                        }
                        InAList => {
                            let each =
                                async |items: &[i64], _| Ok(items.iter().map(silent).collect());
                            items.send_each(doubt, each).await
                        }
                        Alone => items.send_one(doubt, async |n: &i64, _| silent(n)).await,
                    }
                };
                let sim = Sim::new(1);
                let error = start(sim.process("a"), mail).await.error();
                let text = match went_out {
                    true => format!(
                        "step `send`: {which} may have been sent{next} The function has failed: no answer"
                    ),
                    false => format!("step `send`: {not_gone}: no answer"),
                };
                assert_eq!(format!("{error:?}"), text, "{goes:?}");
                // What was said about the next start is so.
                let next = start(sim.process("b"), mail).await;
                match went_out && doubt == Doubt::Record {
                    true => next.completed(),
                    false => drop(next.error()),
                }
            }
        }
    }
}

/// The function returns too few results. Nobody knows what they are about, so all items are in doubt, and recorded at once.
#[tokio::test(start_paused = true)]
async fn r30_a_function_has_to_return_one_result_for_each_item() {
    let sim = Sim::new(1);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(1..=3));
        let send = async |_: &[i64], _| Ok(vec![Ok(()), Ok(())]);
        items.send_each(Doubt::Record, send).await
    });
    let error = end.await.error();
    assert_eq!(error.kind(), ErrorKind::Misuse, "{error:?}");
    assert_eq!(rejects(&sim), doubts(&[1, 2, 3]));
    let reason = &sim.rejects()[0].reason;
    assert!(
        reason.contains("returned 2 results for 3 items"),
        "{reason}"
    );
    assert_eq!(sim.parts()[0].sending, None);
}

/// Whatever happens, each item is sent at least once with `Resend` and at most once with `Record`, the function is told the
/// truth, and what the job writes agrees with it.
#[test]
fn r22_every_item_has_one_end_whatever_happens() {
    for (doubt, one) in BOTH
        .into_iter()
        .flat_map(|doubt| [(doubt, false), (doubt, true)])
    {
        let mut says = vec![(2, Says::No), (3, Says::Busy(1)), (6, Says::Busy(2))];
        // With `Record` it is in doubt then, and with two more after a fault the start ends.
        says.push((4, Says::Nothing(1)));
        let mut post = Post::new(doubt, &says);
        (post.one, post.max_rejects, post.chunks) = (one, 1, 5);
        post.max_in_doubt = (doubt == Doubt::Record).then_some(2);
        let post = Rc::new(post);
        let program = move |p| {
            let post = Rc::clone(&post);
            async move { post.run(p).await }
        };
        let explorer = Explorer::new(program, move |sim: &Sim, _: &Case| {
            is_told_the_truth(sim);
            let times = |n: i64| sim.sent().iter().filter(|sent| sent.item == n).count();
            let is = |n: i64, kind: &str| rejects(sim).contains(&(n, kind));
            let noted: Vec<_> = noted(sim).into_iter().map(|(n, _)| n).collect();
            // It never arrives. After a crash nobody knows that, and then it is in doubt like the others of its chunk.
            assert!(is(2, "send") != is(2, "doubt"));
            let expected: Vec<_> = (1..=7).filter(|n| !is(*n, "send")).collect();
            assert_eq!(noted, expected);
            for n in noted {
                match doubt {
                    Doubt::Resend => assert!(times(n) >= 1, "{n} was not sent"),
                    _ => assert!(times(n) <= 1, "{n} was sent twice"),
                }
                assert!(is(n, "doubt") || times(n) >= 1, "{n} got lost");
            }
            let [read, written, rejected, in_doubt] = counts(sim);
            assert_eq!(rejected, u64::from(is(2, "send")));
            assert_eq!((read, written + rejected + in_doubt), (7, 7));
            let doubts = rejects(sim)
                .iter()
                .filter(|(_, kind)| *kind == "doubt")
                .count();
            assert_eq!(in_doubt, doubts as u64);
            assert_eq!(is(4, "doubt"), doubt == Doubt::Record);
        });
        let explorer = explorer.faults(without_failover());
        explorer.pairs(600).run();
    }
}

/// The first start sends 1 to 5 as one chunk, and all but 2 go out. The second one reads 1 to 7 in one chunk, and `work` is what it
/// does with each item before that goes out.
async fn behind_items_that_were_sent(
    tries: Option<u32>,
    work: impl AsyncFn(i64) -> Result<i64>,
) -> (Sim, End<Report<()>>, Duration) {
    let sim = Sim::new(1);
    let mut post = Post::new(Doubt::Resend, &[(2, Says::Closed)]);
    post.chunks = 5;
    post.start(sim.process("a")).await.error();
    let sending = json!({ "maybe": [], "settled": [3, 4, 5] });
    assert_eq!(sim.parts()[0].sending, Some(sending));

    let (b, began) = (sim.process("b"), sim.elapsed());
    let end = start(b.clone(), async |step| {
        let items = step.read(b.numbers(1..=7)).at_once(7).max_rejects(7);
        let items = match tries {
            Some(tries) => items.tries(tries),
            None => items,
        };
        let send =
            async |items: &[i64], _| Ok(items.iter().map(|_| Ok(())).collect::<Vec<Result<()>>>());
        items.map(work).send_each(Doubt::Resend, send).await
    });
    let end = end.await;
    let took = sim.elapsed() - began;
    (sim, end, took)
}

/// The function of 2 is busy three times. Those of 6 and 7 have done their work the first time, and what they have returned is kept.
#[tokio::test(start_paused = true)]
async fn r19_what_is_ready_is_kept_behind_items_that_were_sent() {
    let calls = RefCell::new(vec![]);
    let work = async |n: i64| {
        calls.borrow_mut().push(n);
        let times = calls.borrow().iter().filter(|m| **m == n).count();
        sleep(Duration::from_millis(10)).await;
        match n == 2 && times <= 3 {
            true => Err(passing("busy")),
            false => Ok(n),
        }
    };
    let (_, end, _) = behind_items_that_were_sent(None, work).await;
    end.completed();
    assert_eq!(*calls.borrow(), [2, 6, 7, 2, 2, 2]);
}

/// The functions of 2 and 6 are always busy, and each may be tried three times.
#[tokio::test(start_paused = true)]
async fn r21_the_tries_are_counted_behind_items_that_were_sent() {
    let calls = RefCell::new(vec![]);
    let work = async |n: i64| {
        calls.borrow_mut().push(n);
        sleep(Duration::from_millis(10)).await;
        match n == 2 || n == 6 {
            true => Err(passing("busy")),
            false => Ok(n),
        }
    };
    let (sim, end, _) = behind_items_that_were_sent(Some(3), work).await;
    end.completed();
    assert_eq!(rejects(&sim), [(2, "work"), (6, "work")]);
    let times = |n: i64| calls.borrow().iter().filter(|m| **m == n).count();
    assert_eq!((times(2), times(6)), (3, 3), "{calls:?}");
}

/// The function of 2 is always busy, and that of 6 every second time. The step has two minutes for this.
#[tokio::test(start_paused = true)]
async fn r19_the_time_for_tries_ends_behind_items_that_were_sent() {
    let calls = Cell::new(0);
    let work = async |n: i64| {
        sleep(Duration::from_millis(10)).await;
        calls.set(calls.get() + usize::from(n == 6));
        match n == 2 || n == 6 && calls.get().is_multiple_of(2) {
            true => Err(passing("busy")),
            false => Ok(n),
        }
    };
    let (_, end, took) = behind_items_that_were_sent(None, work).await;
    let error = end.error();
    assert_eq!(
        error.kind(),
        ErrorKind::Function,
        "after {took:?}: {error:?}"
    );
    assert!(took < Duration::from_secs(180), "{took:?}");
}

/// 1 is busy once, and 3 has no address. The start is asked to stop while 1 goes out again, and it does. Then the question how many items
/// all parts have set aside is lost once. What has become of them is noted all the same, so nothing is in doubt.
#[tokio::test(start_paused = true)]
async fn r29_items_with_an_answer_are_noted_after_the_wish_to_stop() {
    let sim = Sim::new(1);
    let is_busy = Cell::new(true);
    let mail = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let lists = cx.step("lists").parts(async || Ok(vec![0]));
            let each = async |part: Part<SimTx>, _: i64| {
                let send = async |items: &[i64], again| {
                    let (busy, sent): (Vec<_>, _) = items
                        .iter()
                        .partition(|n| **n == 3 || **n == 1 && is_busy.replace(false));
                    p.deliver(&sent, again).await?;
                    let result = |n: &i64| match (busy.contains(n), n) {
                        (false, _) => Ok(()),
                        (true, 3) => Err(not_sent("no address")),
                        (true, _) => Err(passing(not_sent("busy"))),
                    };
                    Ok(items.iter().map(result).collect::<Vec<Result<()>>>())
                };
                let items = part.read(records(1..=6)).chunks(3).max_rejects(1);
                items.send_each(Doubt::Record, send).await?;
                Ok(())
            };
            lists.max_rejects(5).each(1, each).await?;
            Ok(())
        };
        p.job(Job::new("mail", "1"), work).await
    };
    let a = sim.process("a").on("deliver", 2, Fault::Stop);
    let a = a.on("rejected", 1, Fault::FailBefore(Cause::Passing));
    let error = a.start(mail).await.error();
    assert_eq!(error.kind(), ErrorKind::Stopped, "{error:?}");
    assert_eq!(
        (rejects(&sim), counts(&sim)),
        (vec![(3, "send")], [3, 2, 1, 0])
    );
    sim.process("b").start(mail).await.completed();
    assert_eq!(rejects(&sim), [(3, "send")], "{}", sim.log());
    assert_eq!(counts(&sim), [6, 5, 1, 0]);
}

/// The function has started another job for 2, and that has ended with an error of the kind `Lost`, as `go_on_without` returns one. No other
/// process has the part. So the step ends, and does not send 2 again and again.
#[tokio::test(start_paused = true)]
async fn r15_an_error_of_another_job_does_not_make_a_step_go_on_for_ever() {
    let sim = Sim::new(1);
    let calls = Cell::new(0);
    let end = start(sim.process("a"), async |step| {
        let send = async |items: &[i64], _| {
            calls.set(calls.get() + 1);
            let result = |n: &i64| match n {
                2 => Err(Error::new(ErrorKind::Lost, "another process has done it").into()),
                _ => Ok(()),
            };
            Ok(items.iter().map(result).collect::<Vec<_>>())
        };
        step.read(records(1..=3))
            .send_each(Doubt::Resend, send)
            .await
    });
    let end = timeout(Duration::from_secs(60), end).await;
    assert!(end.is_ok(), "it still goes on after {} calls", calls.get());
}

/// 2 may be tried three times. The receiver is busy twice, and then the item goes out, but there is no answer. So it may have arrived,
/// and whoever reads why it was set aside has to know that. If it must not go out again, the step ends there instead, and the next start
/// records it as one in doubt (R23).
#[tokio::test(start_paused = true)]
async fn r22_the_record_of_an_item_without_an_answer_says_that_it_may_have_been_sent() {
    for doubt in BOTH {
        let sim = Sim::new(1);
        let calls = Cell::new(0);
        let mail = async |p: Process| {
            let send = async |items: &[i64], _| {
                let result = |n: &i64| {
                    if *n != 2 {
                        return Ok(());
                    }
                    calls.set(calls.get() + 1);
                    match calls.get() {
                        1 | 2 => Err(passing(not_sent("busy"))),
                        _ => Err(passing("no answer")),
                    }
                };
                Ok(items.iter().map(result).collect::<Vec<_>>())
            };
            let send = &send;
            let mail = async move |step: Step<SimTx>| {
                let items = step.read(records(1..=3)).max_rejects(1).tries(3);
                items.send_each(doubt, send).await
            };
            start(p, mail).await
        };
        let first = mail(sim.process("a")).await;
        let kind = match doubt {
            Doubt::Record => {
                assert_eq!(first.error().kind(), ErrorKind::Function);
                mail(sim.process("b")).await.completed();
                "doubt"
            }
            _ => {
                first.completed();
                "send"
            }
        };
        assert_eq!((rejects(&sim), calls.get()), (vec![(2, kind)], 3));
        let reason = &sim.rejects()[0].reason;
        assert!(reason.contains("may have been sent"), "{doubt:?}: {reason}");
    }
}

/// 2 is busy the whole time, and nobody knows whether 4 has arrived. Both may go out again, and nothing is in the way of 4.
#[tokio::test(start_paused = true)]
async fn r23_an_item_without_an_answer_goes_out_again_although_another_one_is_busy() {
    let sim = Sim::new(1);
    let post = Post::new(
        Doubt::Resend,
        &[(2, Says::Busy(9999)), (4, Says::Nothing(1))],
    );
    post.start(sim.process("a")).await.error();
    let sent = sent_by(&sim, "a");
    assert!(
        sent.contains(&(4, true)),
        "{sent:?}, {:?}",
        sim.parts()[0].sending
    );
}

/// The service takes five items of each call and is too busy for the others. The pauses between the tries of an item begin with 0.2
/// seconds and get four times as long each time, so that it is not one that is set aside after a moment.
#[tokio::test(start_paused = true)]
async fn r21_the_pauses_between_the_tries_of_an_item_get_longer() {
    let sim = Sim::new(1);
    let tried = RefCell::new(vec![]);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(1..=100)).max_rejects(100).tries(8);
        let send = async |items: &[i64], _| {
            if items.contains(&100) {
                tried.borrow_mut().push(sim.elapsed());
            }
            let result = |(at, _)| match at < 5 {
                true => Ok(()),
                false => Err(passing(not_sent("too many requests"))),
            };
            Ok(items.iter().enumerate().map(result).collect::<Vec<_>>())
        };
        items.send_each(Doubt::Record, send).await
    });
    end.await.completed();
    let tried = tried.into_inner();
    assert_eq!(tried.len(), 8);
    let took = *tried.last().unwrap() - tried[0];
    // 0.2, 0.8, 3.2, 12.8 and three times 30.
    assert!(
        took >= Duration::from_secs(107),
        "{took:?} for 8 tries, {} set aside",
        sim.rejects().len()
    );
}

/// 2 cannot be sent, and the step ends. 1, 3 and 4 were sent. An item counts as read once something has become of it, so whoever looks at
/// the run then does not see more items that were sent than items that were read.
#[tokio::test(start_paused = true)]
async fn r16_no_more_items_are_sent_than_read() {
    let sim = Sim::new(1);
    let post = Post::new(Doubt::Resend, &[(2, Says::Closed)]);
    let report = post.start(sim.process("a")).await.error().steps()[0].counts;
    assert_eq!((report.read, report.written), (3, 3), "the report");
    assert_eq!(counts(&sim), [3, 3, 0, 0]);
}

/// One item at a time goes out, as the documentation says for a function that makes one call for each. 3 has no address, and the function
/// says that this item is a bad one. Up to five of them may be set aside.
#[tokio::test(start_paused = true)]
async fn r21_an_item_that_is_sent_alone_can_be_a_bad_one() {
    let sim = Sim::new(1);
    let end = start(sim.process("a"), async |step| {
        let send = async |items: &[i64], _| match items {
            [3] => Err(batchwright::bad(not_sent("no such address"))),
            _ => Ok(()),
        };
        let items = step.read(records(1..=5)).chunks(1).max_rejects(5);
        items.send(Doubt::Record, send).await
    });
    end.await.completed();
    assert_eq!(rejects(&sim), [(3, "send")]);
}

/// Only one item of the chunk is left to send, and the function says that it is a bad one. 1 was left out, and 2 and 4 cannot be worked
/// on. They are recorded in the order of the source, and the last one is the first that is too many.
#[tokio::test(start_paused = true)]
async fn r21_the_only_item_that_is_left_of_a_chunk_can_be_a_bad_one() {
    let bad_ones = [(2, "work"), (3, "send"), (4, "work")];
    let too_many = [
        (0, 4, "the item at 2 failed: "),
        (
            1,
            3,
            "the item at 3 cannot be sent, and 1 were set aside before",
        ),
        (
            1,
            4,
            "the item at 3 cannot be sent, and 1 were set aside before",
        ),
        (2, 4, "the item at 4 failed, and 2 were set aside before"),
    ];
    for (most, last, says) in too_many.into_iter().chain([(3, 4, "")]) {
        let sim = Sim::new(1);
        let end = start(sim.process("a"), async |step| {
            let items = step.read(records(1..=last)).chunks(4).max_rejects(most);
            let items = items.filter_map(async |n| match n {
                1 => Ok(None),
                2 | 4 => Err("it is even")?,
                n => Ok(Some(n)),
            });
            let send = async |items: &[i64], _| {
                assert_eq!(items, [3]);
                Err::<(), _>(batchwright::bad(not_sent("no such address")))
            };
            items.send(Doubt::Record, send).await
        });
        if says.is_empty() {
            end.await.completed();
            assert_eq!(rejects(&sim), bad_ones);
            assert_eq!(counts(&sim), [4, 0, 3, 0]);
        } else {
            let text = format!("{:?}", end.await.error());
            assert!(text.contains(says), "{most} of {last}: {text}");
            assert_eq!(rejects(&sim), []);
        }
    }
}

/// Two items may be set aside in all parts together. The first part has two bad ones behind the only item that goes out. While that is on its
/// way, the second part sets one aside. Then this one cannot be sent either, so by the order of the source the second one is too many.
#[tokio::test(start_paused = true)]
async fn r21_the_first_one_too_many_counts_although_another_part_was_faster() {
    let sim = Sim::new(1);
    let program = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let each = async |part: Part<SimTx>, first: i64| {
                let items = part.read(records(first..=first + 2)).chunks(3);
                let items = items.max_rejects(2).filter_map(async |n| match n {
                    2 | 3 => Err(format!("{n} is not worked on"))?,
                    12 | 13 => Ok(None),
                    n => Ok(Some(n)),
                });
                let send = async |_: &[i64], _| {
                    sleep(Duration::from_secs(if first == 1 { 5 } else { 1 })).await;
                    Err::<(), _>(batchwright::bad(not_sent("no such address")))
                };
                items.send(Doubt::Record, send).await?;
                Ok(())
            };
            let files = cx.step("files").parts(async || Ok(vec![1, 11]));
            files.max_rejects(2).each(2, each).await?;
            Ok(())
        };
        p.job(Job::new("job", "1"), work).await
    };
    let text = format!("{:?}", sim.process("a").start(program).await.error());
    let says = "the item at 2 failed, and 2 were set aside in all parts of the step before";
    assert!(text.contains(says), "{text}");
    assert_eq!(rejects(&sim), [(11, "send")]);
}

/// There is no answer for the first item, so the step ends. The password is wrong for the second one, and would be for all others. So no
/// other part is begun, although this is not the first error.
#[tokio::test(start_paused = true)]
async fn r21_no_part_is_begun_after_a_fatal_error_behind_another_one() {
    let sim = Sim::new(1);
    let begun = Cell::new(0);
    let program = async |p: Process| {
        let work = async |cx: Cx<SimTx>| {
            let each = async |part: Part<SimTx>, _: i64| {
                begun.set(begun.get() + 1);
                let send = async |items: &[i64], _| {
                    let result = |n: &i64| match n {
                        1 => Err(passing("no answer")),
                        _ => Err(fatal(not_sent("the password is wrong"))),
                    };
                    Ok(items.iter().map(result).collect::<Vec<Result<()>>>())
                };
                part.read(records(1..=2))
                    .send_each(Doubt::Record, send)
                    .await?;
                Ok(())
            };
            let files = cx.step("files").parts(async || Ok(vec![0, 1]));
            files.each(1, each).await?;
            Ok(())
        };
        p.job(Job::new("job", "1"), work).await
    };
    let error = sim.process("a").start(program).await.error();
    assert!(format!("{error:?}").contains("no answer"), "{error:?}");
    assert_eq!(begun.get(), 1);
}

/// The password is wrong for the function that works on 3, and would be for all others. 1 and 2 come before it, and with them the step
/// ends for another reason. No other part is begun all the same.
#[tokio::test(start_paused = true)]
async fn r21_no_part_is_begun_after_a_fatal_error_behind_items_that_fail() {
    for way in ["write", "send", "send each"] {
        let sim = Sim::new(1);
        let begun = Cell::new(0);
        let program = async |p: Process| {
            let work = async |cx: Cx<SimTx>| {
                let each = async |part: Part<SimTx>, _: i64| {
                    begun.set(begun.get() + 1);
                    let items = part.read(records(1..=3)).map(async |n| match n {
                        3 => Err(fatal("the password is wrong")),
                        n => Ok(n),
                    });
                    match way {
                        "write" => {
                            let write = async |_: &mut SimTx, _: &[i64]| Err("it is full".into());
                            items.write(write).await?
                        }
                        "send" => {
                            let send =
                                async |_: &[i64], _| Err::<(), BoxError>("it is full".into());
                            items.send(Doubt::Record, send).await?
                        }
                        _ => {
                            let send = async |items: &[i64], _| {
                                let full = |_: &i64| Err::<(), _>("it is full".into());
                                Ok(items.iter().map(full).collect())
                            };
                            items.send_each(Doubt::Record, send).await?
                        }
                    };
                    Ok(())
                };
                let files = cx.step("files").parts(async || Ok(vec![0, 1]));
                files.each(1, each).await?;
                Ok(())
            };
            p.job(Job::new("job", "1"), work).await
        };
        let error = sim.process("a").start(program).await.error();
        assert!(format!("{error:?}").contains("it is full"), "{error:?}");
        assert_eq!(begun.get(), 1, "{way}");
    }
}

/// The function sends an item, and then runs a job for its receipt. That one has no connection the first time, and says of the receipt that
/// it did not go out. The item did. So it is in doubt, and does not go out again as if it was new.
#[tokio::test(start_paused = true)]
async fn r22_what_another_job_says_about_its_items_is_not_said_about_this_one() {
    for doubt in BOTH {
        let sim = Sim::new(1);
        for (name, is_connected) in [("a", false), ("b", true)] {
            let p = sim.process(name);
            let one = async |n: i64, again: bool| -> Result<()> {
                p.deliver(&[n], again).await?;
                let receipt = async |cx: Cx<SimTx>| {
                    let send = async |_: &[i64], _| match is_connected {
                        true => Ok(()),
                        false => Err(not_sent("no connection")),
                    };
                    let receipts = cx.step("receipts").read(records([n]));
                    receipts.send(Doubt::Resend, send).await?;
                    Ok(())
                };
                let job = Job::new("receipt", n).run(&p, receipt);
                let _: Report<()> = Box::pin(job).await?;
                Ok(())
            };
            let end = start(p.clone(), async |step| {
                let send = async |items: &[i64], again| Ok(vec![one(items[0], again).await]);
                let items = step.read(records(1..=2)).chunks(1);
                items.send_each(doubt, send).await
            });
            match (is_connected, end.await) {
                (false, end) => assert!(format!("{:?}", end.error()).contains("no connection")),
                (true, end) => end.completed(),
            }
        }
        is_told_the_truth(&sim);
    }
}

/// The first start has a result for each item. 2 cannot be sent, and 1, 3 and 4 were. The next one sends whole chunks. Every record counts
/// once, whichever of them has settled it.
#[tokio::test(start_paused = true)]
async fn r16_a_record_counts_once_although_the_way_of_sending_changes() {
    let sim = Sim::new(1);
    let post = Post::new(Doubt::Resend, &[(2, Says::Closed)]);
    post.start(sim.process("a")).await.error();
    assert_eq!(counts(&sim), [3, 3, 0, 0]);
    let b = sim.process("b");
    let end = start(b.clone(), async |step| {
        let send = async |_: &[i64], _| Ok(());
        step.read(b.numbers(1..=7)).send(Doubt::Resend, send).await
    });
    end.await.completed();
    assert_eq!(counts(&sim), [7, 7, 0, 0]);
}

/// Everything was sent, and then the second function of the step fails for a reason that would pass. The step does not want to wait for
/// such a thing, so it ends at once. But if the database is away for a while, that is no matter of the step: without the note about it
/// nobody would know that the items were sent.
#[tokio::test(start_paused = true)]
async fn r19_the_second_function_is_tried_for_as_long_as_the_step_says() {
    for each in [false, true] {
        for is_function in [false, true] {
            let sim = Sim::new(1);
            let calls = Cell::new(0);
            let then = async || {
                calls.set(calls.get() + 1);
                match is_function {
                    true => Err(passing("a lock")),
                    false => Ok(()),
                }
            };
            let mut a = sim.process("a");
            if !is_function {
                // The first one is the note that the items go out.
                a = a.on("commit", 2, Fault::FailBefore(Cause::Passing));
            }
            let end = start(a, async |step| {
                let items = step.patience(Duration::ZERO).read(records(1..=3));
                if each {
                    let send = async |items: &[i64], _| {
                        Ok(items.iter().map(|_| Ok(())).collect::<Vec<Result<()>>>())
                    };
                    let then = async |_: &mut SimTx, _: &[(i64, Option<()>)]| then().await;
                    return items.send_each_then(Doubt::Record, send, then).await;
                }
                let send = async |_: &[i64], _| Ok(());
                let then = async |_: &mut SimTx, _: &[i64], _: Option<&()>| then().await;
                items.send_then(Doubt::Record, send, then).await
            });
            let end = end.await;
            if !is_function {
                end.completed();
                assert_eq!(
                    (calls.get(), counts(&sim)),
                    (2, [3, 3, 0, 0]),
                    "each: {each}"
                );
                continue;
            }
            let error = end.error();
            assert_eq!(error.kind(), ErrorKind::Function, "each: {each}: {error:?}");
            assert_eq!(calls.get(), 1, "each: {each}");
        }
    }
}

/// 2 fails while it is worked on, and 1 cannot be sent, which is known later. One item may be set aside. That is 1, because it comes first
/// in the source, and 2 is the one too many.
#[tokio::test(start_paused = true)]
async fn r21_the_limit_counts_in_the_order_of_the_source_and_not_of_the_errors() {
    let sim = Sim::new(1);
    let end = start(sim.process("a"), async |step| {
        let items = step.read(records(1..=3)).max_rejects(1);
        let items = items.map(async |n| match n {
            2 => Err("it is broken")?,
            n => Ok(n),
        });
        let send = async |items: &[i64], _| {
            let result = |n: &i64| match n {
                1 => Err(not_sent("no address")),
                _ => Ok(()),
            };
            Ok(items.iter().map(result).collect::<Vec<Result<()>>>())
        };
        items.send_each(Doubt::Record, send).await
    });
    let error = end.await.error();
    assert!(error.to_string().contains("the item at 2"), "{error:?}");
    assert!(format!("{error:?}").contains("it is broken"), "{error:?}");
    assert_eq!(rejects(&sim), [(1, "send")]);
    // 3 was sent, and does not go out again.
    let part = &sim.parts()[0];
    assert_eq!(part.position, Some(json!(1)));
    assert_eq!(part.sending, Some(json!({ "maybe": [], "settled": [3] })));
}

/// There is no answer for 5 and 6. The job has said that such items are recorded, and goes on without the step.
async fn mail_without_an_answer(p: Process) -> Result<Report<()>, Error> {
    let work = async |cx: Cx<SimTx>| {
        let send = async |items: &[i64], again| {
            p.deliver(items, again).await?;
            let result = |n: &i64| match n {
                5 | 6 => Err(passing("no answer")),
                _ => Ok(()),
            };
            Ok(items.iter().map(result).collect::<Vec<_>>())
        };
        let items = cx.step("mails").read(records(1..=6)).chunks(3);
        if let Err(error) = items.send_each(Doubt::Record, send).await {
            cx.go_on_without(error).await?;
        }
        Ok(())
    };
    p.job(Job::new("mail", "1"), work).await
}

/// 5 and 6 may have arrived. The run is completed, and no later start comes to them.
#[tokio::test(start_paused = true)]
async fn r22_items_in_doubt_are_recorded_if_the_job_goes_on_without_the_step() {
    let sim = Sim::new(1);
    let a = sim.process("a");
    a.start(mail_without_an_answer).await.completed();
    assert!(sim.completed());
    assert_eq!(rejects(&sim), doubts(&[5, 6]));
    assert_eq!(counts(&sim)[3], 2);
}

/// Whatever happens to such a job, no item is sent twice, and each one that was sent counts as written or as in doubt. It
/// can go on without the step before all of them are sent.
#[test]
fn r22_every_item_has_one_end_if_the_job_goes_on_without_the_step() {
    let explorer = Explorer::new(mail_without_an_answer, |sim: &Sim, _: &Case| {
        let sent: Vec<_> = sim.sent().iter().map(|sent| sent.item).collect();
        let different: BTreeSet<_> = sent.iter().copied().collect();
        assert_eq!(different.len(), sent.len(), "sent twice: {sent:?}");
        let all = rejects(sim);
        let in_doubt: BTreeSet<_> = all.iter().map(|(n, _)| *n).collect();
        assert_eq!(all, doubts(&in_doubt.iter().copied().collect::<Vec<_>>()));
        let is_known = !different.contains(&5) || in_doubt.contains(&5);
        assert!(is_known, "5 was sent, and there was no answer");
        let written = different.difference(&in_doubt).count() as u64;
        let [_, found, rejected, doubts] = counts(sim);
        assert_eq!((found, rejected, doubts), (written, 0, all.len() as u64));
        assert_eq!(sim.parts()[0].sending, None);
    });
    explorer.faults(without_failover()).pairs(300).run();
}
