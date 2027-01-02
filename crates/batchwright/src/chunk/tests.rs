//! What only this crate can see of a chunk: where its time goes, and what is said about a position that nobody may see.

use super::*;
use crate::error::{BoxError, OfWork, not_sent, passing, raw};
use crate::memory::{Memory, MemoryTx};
use crate::progress::{Numbers, Times};
use crate::shared::{Dice, Mask, Pauses, Shared};
use crate::source::{Reader, Record};
use crate::step::{Cx, Step};
use crate::store::Store;
use serde_json::Value;
use std::cell::Cell;
use std::ops::RangeInclusive;
use std::sync::Arc;
use tokio::time::sleep;

const fn millis(time: u64) -> Duration {
    Duration::from_millis(time)
}

/// A start of a run, as far as a step needs one.
async fn begin(store: &Memory, mask_data: Option<Mask>) -> Cx<MemoryTx> {
    let settings = Settings {
        lease: Duration::from_secs(30),
        patience: Duration::from_secs(120),
        pauses: Pauses::USUAL,
        stall_limit: Duration::from_secs(3600),
    };
    let mut shared = Shared::new(Arc::new(store.clone()), "job", "1", settings);
    let start = shared.start;
    let opened = store.open("job", "1", &Value::Null, start, settings.lease, false);
    shared.run = opened.await.unwrap().run;
    (shared.mask_data, shared.dice) = (mask_data, Dice::new(Some(1)));
    Cx(Arc::new(shared))
}

/// Numbers whose positions are texts, such as the addresses of customers.
struct Letters {
    all: RangeInclusive<i64>,
    /// How long it takes to read one.
    pause: Duration,
    /// Whether the last two have the same position.
    twins: bool,
    /// One that cannot be read.
    broken: i64,
}

impl Letters {
    fn new(last: i64) -> Self {
        Letters {
            all: 1..=last,
            pause: Duration::ZERO,
            twins: false,
            broken: 0,
        }
    }
}

impl<'a> Source for &'a Letters {
    type Item = i64;
    type Position = String;
    type Reader = LettersReader<'a>;

    async fn describe(&self) -> Result<Value> {
        Ok("letters".into())
    }

    async fn open(&self, after: Option<String>) -> Result<LettersReader<'a>> {
        let last = after.map(|after| after.trim_start_matches("secret ").parse::<i64>());
        let last = last.transpose()?.unwrap_or(0);
        Ok(LettersReader { its: self, last })
    }
}

struct LettersReader<'a> {
    its: &'a Letters,
    last: i64,
}

impl Reader for LettersReader<'_> {
    type Item = i64;
    type Position = String;

    async fn next(&mut self) -> Result<Option<Record<i64, String>>> {
        let (n, last) = (self.last + 1, *self.its.all.end());
        if n > last {
            return Ok(None);
        }
        sleep(self.its.pause).await;
        self.last = n;
        let item = match n == self.its.broken {
            true => Err(raw(format!("secret line {n}"), "not a number")),
            false => Ok(n),
        };
        let at = if self.its.twins && n == last {
            n - 1
        } else {
            n
        };
        Ok(Some((item, format!("secret {at}"))))
    }
}

fn all_good(items: &[i64]) -> Vec<Result<()>> {
    items.iter().map(|_| Ok(())).collect()
}

/// What a step for ten numbers in chunks of five has done.
async fn numbers_of(
    source: &Letters,
    work: impl AsyncFnOnce(Reading<MemoryTx, &Letters, Keep>) -> Result<Counts, Error>,
) -> Numbers {
    let cx = begin(&Memory::new(), None).await;
    let items = cx.step("step").read(source).chunks(5);
    work(items).await.unwrap();
    cx.0.steps.numbers("step")
}

/// The clock only goes on while something sleeps, so the times are exact. Each of them is only spent on one thing.
#[tokio::test(start_paused = true)]
async fn the_time_of_a_step_goes_where_it_is_spent() {
    let (fast, mut slow) = (Letters::new(10), Letters::new(10));
    slow.pause = millis(10);
    let doubt = Doubt::Record;
    let nothing = async |_: &mut MemoryTx, _: &[i64]| Ok(());

    let all = numbers_of(&slow, async |items| items.write(nothing).await).await;
    let mut expected = Times::default();
    (expected.read, expected.chunks) = (millis(100), 2);
    assert_eq!(all.times, expected);

    // Five at the same time, and then five more.
    let works = async |n| {
        sleep(millis(30)).await;
        Ok(n)
    };
    let all = numbers_of(&fast, async |items| {
        items.at_once(5).map(works).write(nothing).await
    });
    (expected.read, expected.work) = (Duration::ZERO, millis(60));
    assert_eq!(all.await.times, expected);

    let together = async |items: Vec<i64>| {
        sleep(millis(40)).await;
        Ok(items.into_iter().map(Ok).collect())
    };
    let all = numbers_of(&fast, async |items| {
        items.map_chunk(together).write(nothing).await
    });
    expected.work = millis(80);
    assert_eq!(all.await.times, expected);

    // Whoever writes or sends.
    let writes = async |_: &mut MemoryTx, _: &[i64]| {
        sleep(millis(70)).await;
        Ok(())
    };
    let sends = async |_: &[i64], _| {
        sleep(millis(70)).await;
        Ok(())
    };
    let sends_each = async |items: &[i64], _| {
        sleep(millis(70)).await;
        Ok(all_good(items))
    };
    let sends_one = async |_: &i64, _| {
        sleep(millis(70)).await;
        Ok(())
    };
    (expected.work, expected.write) = (Duration::ZERO, millis(140));
    for way in 0..4 {
        let all = numbers_of(&fast, async |items| match way {
            0 => items.write(writes).await,
            1 => items.send(doubt, sends).await,
            2 => items.send_each(doubt, sends_each).await,
            _ => items.at_once(5).send_one(doubt, sends_one).await,
        });
        assert_eq!(all.await.times, expected, "{way}");
    }

    // 3 is busy twice, which takes two pauses of 0.2 and 0.8 seconds, or a little more.
    for way in 0..3 {
        let calls = Cell::new(0);
        let busy = |n: i64| match n == 3 && calls.replace(calls.get() + 1) < 2 {
            true => Err(passing(not_sent("busy"))),
            false => Ok(n),
        };
        let all = numbers_of(&fast, async |items| match way {
            0 => items.map(async |n| busy(n)).write(nothing).await,
            1 => items.send_one(doubt, async |n, _| busy(*n)).await,
            _ => {
                let send = async |items: &[i64], _| Ok(items.iter().map(|n| busy(*n)).collect());
                items.send_each(doubt, send).await
            }
        });
        let Numbers { times, .. } = all.await;
        assert!(
            (millis(1000)..=millis(1250)).contains(&times.wait),
            "{way}: {times:?}"
        );
        let rest = [times.read, times.work, times.write, times.save];
        assert_eq!((rest, times.tries), ([Duration::ZERO; 4], 2), "{way}");
    }
}

/// What is told of a step are the counts of its saves, whatever became of the items.
#[tokio::test(start_paused = true)]
async fn the_counts_of_a_step_are_those_of_its_saves() {
    let mut source = Letters::new(10);
    source.broken = 2;
    let all = numbers_of(&source, async |items| {
        let items = items.max_rejects(3).max_in_doubt(1).at_once(5);
        let items = items.filter_map(async |n| match n {
            4 => Err("bad")?,
            5 => Ok(None),
            n => Ok(Some(n)),
        });
        let send = async |n: &i64, _| match n {
            7 => Err(not_sent("no address")),
            8 => Err(passing("no answer")),
            _ => Ok(()),
        };
        items.send_one(Doubt::Record, send).await
    });
    let all = all.await;
    let expected = Counts {
        read: 10,
        written: 5,
        rejected: 3,
        in_doubt: 1,
    };
    assert_eq!((all.counts, all.times.chunks), (expected, 2));
}

/// A source with a function of its own, which has no time for 2, and does not like 3.
struct Computes(Letters);

struct ComputesReader<'a>(LettersReader<'a>);

impl<'a> Source for &'a Computes {
    type Item = i64;
    type Position = String;
    type Reader = ComputesReader<'a>;
    const WORKS: bool = true;

    async fn describe(&self) -> Result<Value> {
        Ok("computes".into())
    }

    async fn open(&self, after: Option<String>) -> Result<ComputesReader<'a>> {
        (&self.0).open(after).await.map(ComputesReader)
    }
}

impl Reader for ComputesReader<'_> {
    type Item = i64;
    type Position = String;

    async fn next(&mut self) -> Result<Option<Record<i64, String>>> {
        let next = self.0.next().await?;
        Ok(next.map(|(item, position)| {
            let item = match item {
                Ok(2) => Err(OfWork(passing("busy")).into()),
                Ok(3) => Err(OfWork(raw("number 3", "it is not wanted")).into()),
                item => item,
            };
            (item, position)
        }))
    }
}

/// The function of such a source has as many tries as any other one, also if the step has none. Its errors are none of reading.
#[tokio::test(start_paused = true)]
async fn the_function_of_a_source_has_its_tries() {
    let store = Memory::new();
    let cx = begin(&store, None).await;
    let source = Computes(Letters::new(5));
    let items = cx.step("step").read(&source).with_position();
    let items = items.keep_rejected(|(n, _)| format!("number {n}"));
    let written = items.tries(3).max_rejects(2).write(async |_, _| Ok(()));
    let written = written.await.unwrap();
    assert_eq!((written.written, written.rejected), (3, 2));
    let rejects = store.rejects(cx.0.run, 0, 100).await.unwrap();
    let rejects = rejects.into_iter().map(|r| (r.kind, r.reason, r.item));
    let expected = [
        ("work", "it was tried 3 times: busy", None),
        ("work", "it is not wanted", Some("number 3")),
    ];
    let expected =
        expected.map(|(kind, reason, item)| (kind.into(), reason.into(), item.map(Into::into)));
    assert_eq!(rejects.collect::<Vec<_>>(), expected);
}

/// Loads or sends the numbers 1 to 9 in chunks of 4. What happens to 6 or to its chunk is up to the test.
async fn load(
    step: Step<MemoryTx>,
    source: &Letters,
    way: &str,
    max_rejects: u64,
) -> Result<Counts, Error> {
    let items = step.read(source).chunks(4).max_rejects(max_rejects);
    let items = items.keep_rejected(|n| format!("number {n}"));
    let is_6 = |place: &str, n: &i64| way == place && *n == 6;
    let bad = || -> BoxError { "it is not wanted".into() };
    let items = items.map(async |n| match is_6("work", &n) {
        true => Err(bad()),
        false => Ok(n),
    });
    let items = items.map_chunk(async |items| match items.iter().any(|n| is_6("chunk", n)) {
        true => Err(bad()),
        false => Ok(items.into_iter().map(Ok).collect()),
    });
    let results = |place: &str, items: &[i64]| {
        let result = |n: &i64| match is_6(place, n) {
            true => Err(not_sent(bad())),
            false => Ok(()),
        };
        items.iter().map(result).collect::<Vec<_>>()
    };
    let doubt = Doubt::Record;
    match way {
        "write" => {
            let write = async |_: &mut MemoryTx, items: &[i64]| match items.contains(&6) {
                true => Err(bad()),
                false => Ok(()),
            };
            items.write(write).await
        }
        "send" => {
            let send = async |items: &[i64], _| match items.contains(&6) {
                true => Err(bad()),
                false => Ok(()),
            };
            items.send(doubt, send).await
        }
        "send each" | "all sent" => {
            let send = async |items: &[i64], _| Ok(results("send each", items));
            items.send_each(doubt, send).await
        }
        "no answer" => {
            let send = async |n: &i64, _| match is_6(way, n) {
                true => Err(passing("no answer")),
                false => Ok(()),
            };
            items.send_one(doubt, send).await
        }
        _ => {
            let write = async |_: &mut MemoryTx, items: &[i64]| Ok(results("write each", items));
            items.write_each(write).await
        }
    }
}

/// The position of an item can be the name of a customer. What the engine says about it, in an error or in the table of what
/// was set aside, has what the job makes of it. What is needed to go on stays as it is, and so does the text that the job has
/// made for an item.
#[tokio::test(start_paused = true)]
async fn nobody_sees_the_position_of_an_item() {
    let ways = [
        "read",
        "twins",
        "work",
        "chunk",
        "write",
        "write each",
        "send",
        "send each",
        "no answer",
    ];
    for (way, max_rejects) in ways.into_iter().flat_map(|way| [(way, 0), (way, 5)]) {
        let text = format!("{way} with {max_rejects}");
        let store = Memory::new();
        let mask: Mask = Arc::new(|text| text.replace("secret", "***"));
        let cx = begin(&store, Some(mask)).await;
        let mut source = Letters::new(9);
        (source.broken, source.twins) = (if way == "read" { 6 } else { 0 }, way == "twins");
        let ended = load(cx.step("step"), &source, way, max_rejects).await;
        let sets_aside = ["read", "work", "write each", "send each"].contains(&way);
        match ended {
            Ok(_) => assert!(sets_aside && max_rejects > 0, "{text}"),
            Err(error) => {
                assert!(!sets_aside || max_rejects == 0, "{text}: {error:?}");
                let said = format!("{error:?}");
                assert!(
                    !said.contains("secret") && said.contains("***"),
                    "{text}: {said}"
                );
            }
        }
        let rejects = store.rejects(cx.0.run, 0, 100).await.unwrap();
        for reject in &rejects {
            assert!(
                reject.position.as_str().unwrap().starts_with("*** "),
                "{text}: {reject:?}"
            );
            assert!(
                !format!("{reject:?}").contains("secret"),
                "{text}: {reject:?}"
            );
            let item = reject.item.as_deref();
            let expected = match way {
                "read" => "*** line 6".to_string(),
                _ => format!("number {}", &reject.position.as_str().unwrap()[4..]),
            };
            assert_eq!(item, Some(&*expected), "{text}");
        }
        let count = match (way, max_rejects) {
            ("send", _) => 4,
            ("no answer", _) => 1,
            (_, 5) if sets_aside => 1,
            _ => 0,
        };
        assert_eq!(rejects.len(), count, "{text}");
        // Whoever goes on needs the real one, and finds it. Nothing is wrong with 6 any more.
        let cx = begin(&store, None).await;
        let sends = ["send", "send each", "no answer"].contains(&way);
        let good = if sends { "all sent" } else { "all written" };
        let all = load(cx.step("step"), &Letters::new(9), good, 5).await;
        let all = all.unwrap_or_else(|e| panic!("{text}: {e:?}"));
        let of_6 = (all.rejected + all.in_doubt) as usize;
        assert_eq!(
            (all.read, all.written, of_6),
            (9, 9 - count as u64, count),
            "{text}"
        );
    }
}
