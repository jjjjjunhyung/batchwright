//! Sources that are read page after page: R27 of docs/rules.md, over several starts and with several processes.

use batchwright::{
    Cx, Doubt, ErrorKind, Job, Part, Reader, Report, Result, Source, pages, passing,
};
use batchwright_testkit::explore::{Case, Explorer};
use batchwright_testkit::process::{End, Fault, Process};
use batchwright_testkit::sim::{Sim, SimTx};
use serde_json::{Value, json};
use std::cell::Cell;
use std::collections::BTreeMap;
use std::future::pending;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};

/// A row of a table: its key, and the number that the job writes for it.
type Row = (Value, i64);

/// How a program makes a key of a number. Numbers are put in order here. Of the others only the database knows the order.
type Kind = fn(i64) -> Value;

const KINDS: [Kind; 4] = [
    |n| json!(n),
    |n| json!(format!("no. {n:03}")),
    |n| json!([format!("day {:02}", n / 7), n]),
    |n| json!({ "$oid": format!("{n:024x}") }),
];

/// What a query asks for.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Query {
    /// `where key > $1 order by key limit ..`
    Right,
    /// The same without `order by`: the rows come as they are stored.
    NoOrder,
    /// `order by key desc`
    Descending,
    /// `where key >= $1`
    AtLeast,
    /// `order by key limit ..`, without a word about where to go on.
    NotTheKey,
    /// `where not done order by key limit ..`. What is done says the job itself.
    NotDone,
}

/// Rows in the order in which they are stored. The numbers have the order of the keys.
#[derive(Clone)]
struct Table {
    sim: Sim,
    rows: Arc<Vec<Row>>,
    query: Query,
    limit: usize,
    queries: Arc<AtomicUsize>,
    /// Rows that others write meanwhile, and the number of the first query that sees each of them.
    late: Arc<BTreeMap<i64, usize>>,
}

impl Table {
    fn new(sim: &Sim, rows: Vec<Row>, query: Query, limit: usize) -> Self {
        Table {
            sim: sim.clone(),
            rows: Arc::new(rows),
            query,
            limit,
            queries: Arc::default(),
            late: Arc::default(),
        }
    }

    fn with_late(self, late: impl IntoIterator<Item = (i64, usize)>) -> Self {
        Table {
            late: Arc::new(late.into_iter().collect()),
            ..self
        }
    }

    /// The rows after this key. Keys that are equal have the order in which their rows are stored.
    fn page(&self, after: Option<&Value>) -> Vec<Row> {
        let query = 1 + self.queries.fetch_add(1, Relaxed);
        let place = |key: &Value| {
            let of = self.rows.iter().find(|(its, _)| its == key);
            of.expect("there is no such key").1
        };
        let after = after.map(place);
        let done = match self.query {
            Query::NotDone => self.sim.keys("rows"),
            _ => vec![],
        };
        let is_wanted = |(key, n): &&Row| match self.query {
            Query::Right | Query::NoOrder | Query::Descending => {
                after.is_none_or(|after| place(key) > after)
            }
            Query::AtLeast => after.is_none_or(|after| place(key) >= after),
            Query::NotTheKey => true,
            Query::NotDone => !done.contains(n),
        };
        let is_there = |(_, n): &&Row| self.late.get(n).is_none_or(|first| query >= *first);
        let rows = self.rows.iter().filter(is_there).filter(is_wanted);
        let mut rows: Vec<Row> = rows.cloned().collect();
        match self.query {
            Query::NoOrder => {}
            Query::Descending => rows.sort_by_key(|(key, _)| -place(key)),
            _ => rows.sort_by_key(|(key, _)| place(key)),
        }
        rows.truncate(self.limit);
        rows
    }

    fn source(&self) -> impl Source<Item = Row, Position = Value> + use<> {
        let table = self.clone();
        let fetch = move |after: Option<Value>| {
            let page = table.page(after.as_ref());
            async move { Ok(page) }
        };
        pages("key", fetch, |row: &Row| row.0.clone())
    }
}

/// These numbers as rows, in this order.
fn rows(numbers: impl IntoIterator<Item = i64>, kind: Kind) -> Vec<Row> {
    numbers.into_iter().map(|n| (kind(n), n)).collect()
}

async fn insert(tx: &mut SimTx, rows: &[Row]) -> Result<()> {
    for (_, n) in rows {
        tx.upsert("rows", *n, "").await?;
    }
    Ok(())
}

/// One start that copies the table.
async fn copy(table: &Table, chunk: usize) -> End<Report<()>> {
    let work = async |p: Process| {
        p.job(Job::new("copy", "1"), async |cx| {
            let rows = cx.step("copy").read(table.source()).chunks(chunk);
            rows.write(insert).await?;
            Ok(())
        })
        .await
    };
    table.sim.process("a").start(work).await
}

/// The error of a start that has seen that a key does not come after the one before it.
#[track_caller]
fn is_noticed(end: End<Report<()>>, what: &str) -> String {
    let error = match end {
        End::Returned(Err(error)) => error,
        end => panic!("{what}: {end:?}"),
    };
    let text = format!("{error:?}");
    assert_eq!(error.kind(), ErrorKind::Misuse, "{what}: {text}");
    for part in ["step `copy`", "`key`", "the smallest first"] {
        assert!(text.contains(part), "{what}: {text}");
    }
    text
}

/// Numbers that only look as if they came in any order, always the same ones.
struct Random(u64);

impl Random {
    fn below(&mut self, limit: usize) -> usize {
        let next = self.0.wrapping_mul(6_364_136_223_846_793_005);
        self.0 = next.wrapping_add(1);
        (self.0 >> 33) as usize % limit
    }
}

/// Every third row was updated, so it is stored behind the others, as in PostgreSQL. 0.1.0 has ended the first start with an error and
/// gone on behind it in the second one.
#[tokio::test(start_paused = true)]
async fn r27_a_query_without_an_order_ends_every_start() {
    for (of, kind) in KINDS.into_iter().enumerate() {
        for (limit, chunk) in [(10, 10), (10, 4), (10, 100), (17, 5), (50, 7), (7, 1)] {
            let what = format!("kind {of}, pages of {limit}, chunks of {chunk}");
            let sim = Sim::new(1);
            let (others, third): (Vec<_>, Vec<_>) = (1..=50).partition(|n| n % 3 != 0);
            let stored = rows(others.into_iter().chain(third), kind);
            let table = Table::new(&sim, stored, Query::NoOrder, limit);
            let mut first = None;
            for start in 1..=4 {
                let what = format!("{what}, start {start}");
                let said = is_noticed(copy(&table, chunk).await, &what);
                let said = (said, sim.keys("rows"));
                assert_eq!(*first.get_or_insert(said.clone()), said, "{what}");
            }
        }
    }
}

/// A part with a mistake in its query, which the next process gets. In 0.1.0 both have ended without an error, and a third of the rows
/// was missing.
#[tokio::test(start_paused = true)]
async fn r27_a_mistake_ends_every_process_that_works_on_the_step() {
    for seed in 1..=5 {
        for query in [Query::NoOrder, Query::Descending, Query::AtLeast] {
            let sim = Sim::new(seed);
            let work = async |p: Process| {
                let work = async |cx: Cx<SimTx>| {
                    let parts = cx.step("copy").parts(async || Ok((0..6).collect()));
                    let each = async |part: Part<SimTx>, number: i64| {
                        // Every second part has a query that is right.
                        let query = if number % 2 == 0 { query } else { Query::Right };
                        let (from, to) = (100 * number + 1, 100 * number + 30);
                        let (others, third): (Vec<_>, Vec<_>) =
                            (from..=to).partition(|n| n % 3 != 0);
                        let stored = rows(others.into_iter().chain(third), |n| json!(n));
                        let table = Table::new(&sim, stored, query, 10);
                        part.read(table.source()).chunks(4).write(insert).await?;
                        Ok(())
                    };
                    parts.each(2, each).await?;
                    Ok(())
                };
                p.job(Job::new("copy", "1"), work).await
            };
            for _ in 0..3 {
                let (a, b) = (sim.process("a"), sim.process("b"));
                let (a, b) = tokio::join!(a.start(work), b.start(work));
                let said = [a, b].map(|end| format!("{:?}", end.error()));
                // One of them can have left the last part with a mistake to the other one.
                let has_said = said.iter().any(|text| text.contains("the smallest first"));
                assert!(has_said, "{query:?}: {said:?}");
                assert!(!sim.completed(), "{query:?}");
            }
            let right = sim.keys("rows").into_iter().filter(|n| n / 100 % 2 == 1);
            assert_eq!(right.count(), 3 * 30, "the other parts are done");
        }
    }
}

/// Two rows have the same key, wherever they are and wherever a page ends. Only what comes before them is written.
#[tokio::test(start_paused = true)]
async fn r27_two_rows_with_the_same_key_end_every_start() {
    for (of, kind) in KINDS.into_iter().enumerate() {
        for twin in 1..=12 {
            for (limit, chunk) in [(2, 1), (2, 5), (3, 1), (3, 3), (4, 3), (5, 100), (100, 2)] {
                let what = format!("kind {of}, {twin} twice, pages of {limit}, chunks of {chunk}");
                let sim = Sim::new(1);
                let mut stored = rows(1..=12, kind);
                stored.insert(twin, (kind(twin as i64), 100));
                let table = Table::new(&sim, stored, Query::Right, limit);
                for start in 1..=3 {
                    let what = format!("{what}, start {start}");
                    let said = is_noticed(copy(&table, chunk).await, &what);
                    let key = kind(twin as i64);
                    assert!(said.contains(&format!("{key} came after {key}")), "{said}");
                    let written = sim.keys("rows");
                    assert!(written.len() < twin, "{what}: {written:?}");
                    assert!((1..).zip(&written).all(|(n, row)| n == *row), "{what}");
                }
            }
        }
    }
}

/// Rows in any order, and pages, chunks and deaths in any place. Not every mistake can be seen. But once a start has said that there is one,
/// none completes the run.
#[tokio::test(start_paused = true)]
async fn r27_a_mistake_that_was_noticed_once_is_noticed_by_every_later_start() {
    let mut random = Random(1);
    let (mut noticed, mut others) = (0, 0);
    for _ in 0..1_500 {
        let count = 5 + random.below(12) as i64;
        let mut numbers: Vec<_> = (1..=count).collect();
        for _ in 0..=random.below(3) {
            // It was updated.
            let updated = numbers.remove(random.below(numbers.len()));
            numbers.insert(random.below(numbers.len() + 1), updated);
        }
        let kind = KINDS[random.below(KINDS.len())];
        let query = [Query::NoOrder, Query::AtLeast, Query::Descending][random.below(3)];
        let (limit, chunk) = (1 + random.below(6), 1 + random.below(7));
        let sim = Sim::new(1);
        let table = Table::new(&sim, rows(numbers.clone(), kind), query, limit);
        let what = format!("{numbers:?} with {query:?}, pages of {limit}, chunks of {chunk}");
        // It can also have come to its end before that.
        let chunks = Cell::new(random.below(4));
        let dies = async |p: Process| {
            p.job(Job::new("copy", "1"), async |cx| {
                let rows = cx.step("copy").read(table.source()).chunks(chunk);
                let write = async |tx: &mut SimTx, rows: &[Row]| {
                    if chunks.replace(chunks.get().wrapping_sub(1)) == 0 {
                        p.kill();
                        pending::<()>().await;
                    }
                    insert(tx, rows).await
                };
                Ok(rows.write(write).await.map(drop)?)
            })
            .await
        };
        drop(sim.process("a").start(dies).await);
        let mut before: Option<String> = None;
        for start in 1..=3 {
            if sim.completed() {
                break;
            }
            match copy(&table, chunk).await {
                End::Returned(Ok(_)) => {
                    assert_eq!(before, None, "{what}: start {start} has completed the run");
                }
                end => before = Some(is_noticed(end, &what)),
            }
        }
        match before {
            Some(_) => noticed += 1,
            None => others += 1,
        }
    }
    assert!(noticed > 500 && others > 100, "{noticed} and {others}");
}

/// A query for what is not done yet does not look at the key. What is not saved yet comes again, so the chunk ends with the page.
#[tokio::test(start_paused = true)]
async fn r27_a_query_for_what_is_not_done_yet_comes_to_its_end() {
    for (of, kind) in KINDS.into_iter().enumerate() {
        for limit in [1, 2, 3, 4, 5, 10, 23, 24, 100] {
            for chunk in [1, 2, 3, 4, 7, 10, 23, 1000] {
                let what = format!("kind {of}, pages of {limit}, chunks of {chunk}");
                let sim = Sim::new(1);
                let table = Table::new(&sim, rows(1..=23, kind), Query::NotDone, limit);
                copy(&table, chunk).await.completed();
                let written = sim.rows("rows");
                assert_eq!(written.len(), 23, "{what}");
                assert!(written.iter().all(|row| row.writes == 1), "{what}");
                assert_eq!(sim.parts()[0].counts.read, 23, "{what}");
            }
        }
    }
}

/// An earlier start has done all but a few. Whoever goes on sees no more than these, perhaps only one.
#[tokio::test(start_paused = true)]
async fn r27_a_few_rows_that_are_not_done_yet_are_found() {
    for kind in KINDS {
        for left in 0..=3 {
            for limit in [1, 2, 10] {
                let sim = Sim::new(1);
                (1..=23 - left).for_each(|n| sim.put("rows", n, ""));
                let table = Table::new(&sim, rows(1..=23, kind), Query::NotDone, limit);
                copy(&table, 5).await.completed();
                assert_eq!(sim.parts()[0].counts.written, left as u64);
                assert_eq!(sim.keys("rows").len(), 23);
            }
        }
    }
}

/// The same with an error that passes here and there. Reading begins again after an item that is not saved yet, and this one comes again.
#[tokio::test(start_paused = true)]
async fn r27_a_query_for_what_is_not_done_yet_can_be_read_again() {
    for kind in KINDS {
        for (limit, chunk) in [(10, 10), (10, 7), (3, 100), (23, 5), (100, 100)] {
            // With a function for all items of a chunk, those in front of a busy one wait for it, and are not saved.
            for (at_once, together) in [(1, false), (4, false), (1, true), (4, true)] {
                let sim = Sim::new(1);
                let table = Table::new(&sim, rows(1..=23, kind), Query::NotDone, limit);
                let busy = Cell::new(1);
                let work = async |p: Process| {
                    let work = async |cx: Cx<SimTx>| {
                        let rows = cx.step("copy").read(table.source()).chunks(chunk);
                        let rows = rows.at_once(at_once).map(async |row: Row| {
                            // Every fourth one is busy once.
                            match row.1 == busy.get() {
                                true => {
                                    busy.set(row.1 + 4);
                                    Err(passing("the service is busy"))
                                }
                                false => Ok(row),
                            }
                        });
                        if together {
                            let all = async |rows: Vec<Row>| Ok(rows.into_iter().map(Ok).collect());
                            return Ok(rows.map_chunk(all).write(insert).await.map(drop)?);
                        }
                        Ok(rows.write(insert).await.map(drop)?)
                    };
                    p.job(Job::new("copy", "1"), work).await
                };
                sim.process("a").start(work).await.completed();
                assert_eq!(sim.keys("rows"), (1..=23).collect::<Vec<_>>());
                assert!(sim.rows("rows").iter().all(|row| row.writes == 1));
            }
        }
    }
}

/// Two of them are busy, and while the engine waits, somebody else does the second one. So whoever reads them once more does not find it.
#[tokio::test(start_paused = true)]
async fn r27_a_row_that_somebody_else_has_done_meanwhile_is_left_out() {
    for kind in KINDS {
        for (limit, chunk) in [(10, 10), (3, 100), (10, 4), (7, 7)] {
            for gone in [6, 7] {
                let sim = Sim::new(1);
                let table = Table::new(&sim, rows(1..=7, kind), Query::NotDone, limit);
                let [fifth, other] = [(); 2].map(|()| Cell::new(true));
                let work = async |p: Process| {
                    p.job(Job::new("copy", "1"), async |cx| {
                        let rows = cx.step("copy").read(table.source()).chunks(chunk);
                        let rows = rows.at_once(7).map(async |row: Row| {
                            if row.1 == gone && other.replace(false) {
                                sim.put("rows", gone, "");
                                return Err(passing("the service is busy"));
                            }
                            match row.1 == 5 && fifth.replace(false) {
                                true => Err(passing("the service is busy")),
                                false => Ok(row),
                            }
                        });
                        Ok(rows.write(insert).await.map(drop)?)
                    })
                    .await
                };
                sim.process("a").start(work).await.completed();
                let written = sim.rows("rows");
                let what = format!("pages of {limit}, chunks of {chunk}, without {gone}");
                assert_eq!(written.len(), 7, "{what}");
                assert!(written.iter().all(|row| row.writes == 1), "{what}");
            }
        }
    }
}

/// The same with every fault at every point, and with items that go out.
#[test]
fn r27_a_query_for_what_is_not_done_yet_gives_every_row_once_whatever_happens() {
    for sends in [false, true] {
        let program = async |p: Process| {
            let work = async |cx: Cx<SimTx>| {
                let rows = rows(1..=7, |n| json!(n));
                let table = Table::new(p.sim(), rows, Query::NotDone, 3);
                let rows = cx.step("copy").read(table.source()).chunks(5);
                if !sends {
                    return Ok(rows.write(insert).await.map(drop)?);
                }
                let send = async |rows: &[Row], again: bool| {
                    let numbers: Vec<_> = rows.iter().map(|(_, n)| *n).collect();
                    p.deliver(&numbers, again).await
                };
                let then =
                    async |tx: &mut SimTx, rows: &[Row], _: Option<&()>| insert(tx, rows).await;
                Ok(rows.send_then(Doubt::Resend, send, then).await.map(drop)?)
            };
            p.job(Job::new("copy", "1"), work).await
        };
        let explorer = Explorer::new(program, |sim: &Sim, _: &Case| {
            assert_eq!(sim.keys("rows"), [1, 2, 3, 4, 5, 6, 7]);
            let counts = sim.parts()[0].counts;
            assert_eq!((counts.read, counts.written), (7, 7));
        });
        explorer.pairs(200).run();
    }
}

/// Other processes write rows while the job runs, also with smaller keys than it has come to: their number was drawn early, and they were
/// committed late. They are not done either, so they are read as well, also by a start that goes on after another one has died.
#[tokio::test(start_paused = true)]
async fn r27_a_row_that_comes_late_is_read_by_a_query_for_what_is_not_done_yet() {
    let mut random = Random(1);
    let mut behind = 0;
    for case in 0..600 {
        let kind = KINDS[case % KINDS.len()];
        // Each of them comes with one of the first queries. If whole pages of them come between two queries, nobody can tell what
        // kind of query it is.
        let late: BTreeMap<i64, usize> = (0..random.below(9))
            .map(|_| (1 + random.below(23) as i64, 1 + random.below(9)))
            .collect();
        let (limit, chunk) = (1 + late.len() + random.below(4), 1 + random.below(10));
        let what = format!("case {case}, pages of {limit}, chunks of {chunk}, {late:?}");
        let sim = Sim::new(1);
        let table = Table::new(&sim, rows(1..=23, kind), Query::NotDone, limit);
        let table = table.with_late(late.clone());
        let fault = match random.below(2) {
            0 => Fault::DieBefore,
            _ => Fault::DieAfter,
        };
        // If it has come to its end before that, nobody has to go on.
        let dies = sim.process("a").at(3 + random.below(30), fault);
        let work = async |p: Process| {
            p.job(Job::new("copy", "1"), async |cx| {
                let rows = cx.step("copy").read(table.source()).chunks(chunk);
                Ok(rows.write(insert).await.map(drop)?)
            })
            .await
        };
        let _ = dies.live(work(dies.clone())).await;
        if !sim.completed() {
            copy(&table, chunk).await.completed();
        }
        // The job has ended with the first query that has found nothing, so a few can have come after that.
        let asked = table.queries.load(Relaxed);
        let written: BTreeMap<_, _> = sim.rows("rows").iter().map(|r| (r.key, r.writes)).collect();
        for n in 1..=23 {
            let writes = written.get(&n).copied().unwrap_or(0);
            match late.get(&n).is_some_and(|first| *first >= asked) {
                true => assert!(writes <= 1, "{what}: {n} was written {writes} times"),
                false => assert_eq!(writes, 1, "{what}: {n}"),
            }
        }
        // Only these show something: another one had been written before they came.
        let order: Vec<_> = sim.rows("rows").iter().map(|row| row.key).collect();
        behind += usize::from(!order.is_sorted());
    }
    assert!(behind > 100, "only {behind} had a late one");
}

/// An item that was set aside and is not marked as done comes again, and would be set aside for ever. The error says what to do.
#[tokio::test(start_paused = true)]
async fn r27_a_row_that_is_set_aside_has_to_be_marked_as_done() {
    for kind in KINDS {
        for (limit, chunk) in [(10, 10), (3, 100), (10, 4), (100, 100)] {
            let sim = Sim::new(1);
            let table = Table::new(&sim, rows(1..=23, kind), Query::NotDone, limit);
            let start = async |p: Process| {
                p.job(Job::new("copy", "1"), async |cx| {
                    let rows = cx.step("copy").read(table.source()).chunks(chunk);
                    let rows = rows.max_rejects(10).map(async |row: Row| match row.1 {
                        2 => Err("this one is bad".into()),
                        _ => Ok(row),
                    });
                    Ok(rows.write(insert).await.map(drop)?)
                })
                .await
            };
            for _ in 0..3 {
                let ended = sim.process("a").start(start).await;
                let End::Returned(Err(error)) = ended else {
                    panic!("{ended:?}");
                };
                assert_eq!(error.kind(), ErrorKind::Misuse, "{error:?}");
                let text = format!("{error:?}");
                assert!(text.contains("came once more after it was saved"), "{text}");
                assert!(text.contains("also one that is set aside"), "{text}");
            }
            assert!(sim.rows("rows").iter().all(|row| row.writes == 1));
        }
    }
}

/// The same if a row comes late, so that a page has no room for the one that is not marked. It is known all the same.
#[tokio::test(start_paused = true)]
async fn r27_a_row_that_is_not_marked_is_known_behind_one_that_comes_late() {
    for (limit, first) in (1..=3).flat_map(|limit| (1..=12).map(move |first| (limit, first))) {
        let sim = Sim::new(1);
        let all = rows(1..=9, KINDS[0]);
        let late = (1..=limit as i64).map(|n| (n, first));
        let table = Table::new(&sim, all, Query::NotDone, limit).with_late(late);
        let (bad, calls) = (limit as i64 + 1, Cell::new(0));
        let start = async |p: Process| {
            p.job(Job::new("copy", "1"), async |cx| {
                let rows = cx.step("copy").read(table.source()).chunks(1);
                let rows = rows.max_rejects(10).map(async |row: Row| {
                    if row.1 != bad {
                        return Ok(row);
                    }
                    calls.set(calls.get() + 1);
                    Err("this one is bad".into())
                });
                Ok(rows.write(insert).await.map(drop)?)
            })
            .await
        };
        let ended = sim.process("a").start(start).await;
        let what = format!("pages of {limit}, late from query {first} on: {ended:?}");
        assert!(matches!(ended, End::Returned(Err(_))), "{what}");
        assert_eq!(calls.get(), 1, "{what}");
    }
}

/// It gives all rows again although they are done. That is no reason to go on for ever, or to complete the run.
#[tokio::test(start_paused = true)]
async fn r27_a_query_that_never_looks_at_the_key_ends_every_start() {
    for query in [Query::NotTheKey, Query::AtLeast] {
        for (of, kind) in KINDS.into_iter().enumerate() {
            for (limit, chunk) in [(1, 1), (1, 3), (2, 1), (2, 5), (5, 2), (5, 100), (100, 7)] {
                let what = format!("{query:?}, kind {of}, pages of {limit}, chunks of {chunk}");
                let sim = Sim::new(1);
                let table = Table::new(&sim, rows(1..=23, kind), query, limit);
                let mut first = None;
                for start in 1..=3 {
                    let what = format!("{what}, start {start}");
                    let said = is_noticed(copy(&table, chunk).await, &what);
                    let rows: Vec<_> = sim.rows("rows").iter().map(|row| row.writes).collect();
                    assert!(rows.iter().all(|writes| *writes == 1), "{what}");
                    let said = (start > 1).then_some((said, rows));
                    if let Some(said) = said {
                        assert_eq!(*first.get_or_insert(said.clone()), said, "{what}");
                    }
                }
            }
        }
    }
}

/// Every row comes once, in the order of the keys, whatever the sizes are.
#[tokio::test(start_paused = true)]
async fn r27_every_row_is_read_once_with_all_sizes_of_pages_and_chunks() {
    for kind in KINDS {
        for count in [0, 1, 2, 3, 7, 12] {
            for limit in 1..=8 {
                for chunk in [1, 2, 3, 5, 100] {
                    let sim = Sim::new(1);
                    let mut numbers: Vec<_> = (1..=count).collect();
                    numbers.reverse();
                    let table = Table::new(&sim, rows(numbers, kind), Query::Right, limit);
                    copy(&table, chunk).await.completed();
                    let written = sim.rows("rows");
                    let mut order: Vec<_> =
                        written.iter().map(|row| (row.commit, row.key)).collect();
                    order.sort_unstable();
                    let order = order.into_iter().map(|(_, n)| n);
                    assert!(order.eq(1..=count), "pages of {limit}, chunks of {chunk}");
                    assert!(written.iter().all(|row| row.writes == 1));
                }
            }
        }
    }
}

/// How many queries a source makes that is read to its end.
async fn queries(table: &Table) -> usize {
    let mut reader = table.source().open(None).await.unwrap();
    while reader.next().await.unwrap().is_some() {}
    table.queries.swap(0, Relaxed)
}

/// Each page has one row of the one before it, and two queries show that there is nothing more.
#[tokio::test]
async fn r27_the_pages_overlap_by_one_row() {
    for (of, kind) in KINDS.into_iter().enumerate() {
        for (count, limit, expected) in [
            (0, 100, 1),
            (1, 100, 2),
            (50, 100, 3),
            (100, 100, 3),
            (101, 100, 4),
            (1000, 100, 13),
            (7, 1, 8),
        ] {
            let table = Table::new(&Sim::new(1), rows(1..=count, kind), Query::Right, limit);
            let what = format!("kind {of}, {count} rows, pages of {limit}");
            assert_eq!(queries(&table).await, expected, "{what}");
        }
    }
}

/// Something else than a table, which gives every item once and then forgets it. Nothing that it has given gets lost.
#[tokio::test]
async fn r27_an_item_that_does_not_come_again_is_given_out_all_the_same() {
    for limit in 1..=5 {
        let left = Arc::new(Mutex::new(1..=23_i64));
        let fetch = |_: Option<i64>| {
            let page: Vec<_> = left.lock().unwrap().by_ref().take(limit).collect();
            async move { Ok(page) }
        };
        let mut reader = pages("n", fetch, |n| *n).open(None).await.unwrap();
        let mut all = vec![];
        while let Some((item, _)) = reader.next().await.unwrap() {
            all.push(item.unwrap());
        }
        assert_eq!(all, (1..=23).collect::<Vec<_>>(), "pages of {limit}");
    }
}

/// Other processes write into the table while it is read: new rows, and some are gone. What was there all the time is read once.
#[tokio::test]
async fn r27_rows_that_come_and_go_are_no_mistake() {
    let mut random = Random(1);
    for kind in KINDS {
        for _ in 0..200 {
            let count = 30;
            // The even numbers stay. The others come and go.
            let there: BTreeMap<i64, Value> = (1..=count).map(|n| (2 * n, kind(2 * n))).collect();
            let (table, limit) = (Mutex::new(there), 2 + random.below(6));
            let (random, all) = (Mutex::new(&mut random), 2 * count as usize);
            let fetch = |after: Option<Value>| {
                let mut table = table.lock().unwrap();
                let after = after.map(|key| (1..=2 * count).find(|n| kind(*n) == key).unwrap());
                let rows = table
                    .iter()
                    .filter(|(n, _)| after.is_none_or(|after| **n > after));
                let page: Vec<Value> = rows.take(limit).map(|(_, key)| key.clone()).collect();
                for _ in 0..4 {
                    let n = 1 + 2 * random.lock().unwrap().below(all / 2) as i64;
                    if table.remove(&n).is_none() {
                        table.insert(n, kind(n));
                    }
                }
                async move { Ok(page) }
            };
            let source = pages("key", fetch, |key: &Value| key.clone());
            let mut reader = source.open(None).await.unwrap();
            let mut read = vec![];
            while let Some((key, _)) = reader.next().await.unwrap() {
                let key = key.unwrap();
                read.push((1..=2 * count).find(|n| kind(*n) == key).unwrap());
            }
            assert!(read.is_sorted_by(|a, b| a < b), "{read:?}");
            let even = read.iter().filter(|n| *n % 2 == 0).count();
            assert_eq!(even, count as usize, "{read:?}");
        }
    }
}

/// A `where` with another value would give a mix of both.
#[tokio::test(start_paused = true)]
async fn r28_pages_can_say_what_their_query_asks_for() {
    let load = async |p: Process, of: Option<&str>| {
        p.job(Job::new("copy", "1"), async |cx| {
            let fetch = async |after: Option<i64>| Ok((after.unwrap_or(0) + 1..=7).collect());
            let numbers = pages("n", fetch, |n| *n);
            let numbers = match of {
                Some(of) => numbers.of(of),
                None => numbers,
            };
            let numbers = cx.step("copy").read(numbers).chunks(2);
            let numbers = numbers.map(async |n| Ok((json!(n), n)));
            numbers.write(insert).await?;
            Ok(())
        })
        .await
    };
    for first in [None, Some("orders of 2026-12-27")] {
        let sim = Sim::new(1);
        let a = sim.process("a").on("commit", 1, Fault::DieAfter);
        assert!(a.start(async |p| load(p, first).await).await.died());
        assert_eq!(sim.parts()[0].source, Some(json!({ "key": "n" })));
        let settings = first.map(|first| json!({ "of": first }));
        assert_eq!(sim.parts()[0].settings, settings);

        let other = Some("orders of 2026-12-28");
        let b = sim.process("b").start(async |p| load(p, other).await).await;
        if first.is_none() {
            // The first start has not said anything, as one of 0.1.0.
            b.completed();
            continue;
        }
        let error = b.error();
        assert_eq!(error.kind(), ErrorKind::Changed, "{error:?}");
        for part in ["orders of 2026-12-27", "orders of 2026-12-28"] {
            assert!(format!("{error:?}").contains(part), "{error:?}");
        }
        assert_eq!(sim.keys("rows"), [1, 2]);
        let c = sim.process("c");
        c.start(async |p| load(p, first).await).await.completed();
        assert_eq!(sim.keys("rows"), [1, 2, 3, 4, 5, 6, 7]);
    }
}
