//! Sending: R22 to R25 of docs/rules.md, and what R17 means for it.

use batchwright::store::Cause;
use batchwright::{
    BoxError, Counts, Cx, Doubt, Error, ErrorKind, Job, Part, Report, Result, Step, not_sent, pages,
};
use batchwright_testkit::explore::{Case, Explorer};
use batchwright_testkit::process::{End, Fault, Process};
use batchwright_testkit::records::{Records, records};
use batchwright_testkit::sim::{Sim, SimError, SimTx};
use serde_json::{Value, json};
use std::cell::{Cell, RefCell};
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

/// The function cannot tell whether anything went out, and this time nothing did.
#[tokio::test(start_paused = true)]
async fn r23_an_error_from_sending_leaves_the_chunk_in_doubt() {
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
        assert_eq!(sim.parts()[0].position, Some(3.into()));

        mail.start(sim.process("b")).await.completed();
        match doubt {
            Doubt::Resend => {
                let expected = [(4, true), (5, true), (6, true), (7, false)];
                assert_eq!(sent_by(&sim, "b"), expected);
            }
            Doubt::Record => {
                assert_eq!(sent_by(&sim, "b"), [(7, false)]);
                assert_eq!(rejects(&sim), doubts(&[4, 5, 6]));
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
    for stops in [false, true] {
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
                let items = part.read(records([n]));
                items.send_then(Doubt::Resend, send, then).await?;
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
            for (n, kind) in &recorded {
                let expected = match n {
                    _ if in_doubt.contains(n) => kind_of(*n),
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
