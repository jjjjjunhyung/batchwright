//! Sources: R26 to R28 of docs/rules.md.

use batchwright::store::Cause;
use batchwright::{
    Csv, Doubt, Error, ErrorKind, Job, Part, Reader, Record, Report, Result, Source, csv, pages,
};
use batchwright_testkit::explore::{Case, Explorer};
use batchwright_testkit::process::{Fault, Process};
use batchwright_testkit::records::{RecordsReader, records};
use batchwright_testkit::sim::{Sim, SimTx};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::fmt::Debug;
use std::fs::{self, File};
#[cfg(unix)]
use std::io::Write as _;
use std::ops::Bound;
#[cfg(unix)]
use std::os::fd::AsRawFd as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

async fn insert(tx: &mut SimTx, items: &[i64]) -> Result<()> {
    for n in items {
        tx.insert("rows", *n, "").await?;
    }
    Ok(())
}

/// Reads a source to its end. `None` is a record that could not be read. The position goes through
/// a text, as it does in a database.
async fn rest<S: Source>(source: &S, after: Option<&Value>) -> Vec<(Option<S::Item>, Value)> {
    let after = after.map(|p| serde_json::from_str(&p.to_string()).unwrap());
    let mut reader = source.open(after).await.unwrap();
    let mut all = vec![];
    while let Some((item, position)) = reader.next().await.unwrap() {
        all.push((item.ok(), serde_json::to_value(position).unwrap()));
    }
    all
}

/// Checks that whoever goes on after any of the records gets exactly the ones behind it. Returns
/// all of them.
async fn goes_on_after_each<S>(source: &S) -> Vec<Option<S::Item>>
where
    S: Source<Item: PartialEq + Debug>,
{
    let all = rest(source, None).await;
    for (n, (_, position)) in all.iter().enumerate() {
        assert_eq!(rest(source, Some(position)).await, all[n + 1..]);
    }
    all.into_iter().map(|(item, _)| item).collect()
}

/// A file for one test.
fn file(name: &str, content: impl AsRef<[u8]>) -> PathBuf {
    let path = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    fs::write(&path, content).unwrap();
    path
}

type Row = (i64, String);

// ----- R26 -----

#[tokio::test]
async fn r26_reading_goes_on_after_every_row_of_a_file() {
    let row = |id: i64, name: &str| Some((id, name.to_string()));
    let cases: [(&[u8], &[Option<Row>]); 7] = [
        (
            b"id,name\n1,a\n2,b\n3,c\n",
            &[row(1, "a"), row(2, "b"), row(3, "c")],
        ),
        // From Windows, and without a newline at the end.
        (
            b"\xef\xbb\xbfid,name\r\n1,a\r\n2,b",
            &[row(1, "a"), row(2, "b")],
        ),
        // A field with a newline, one with quotes, and one with a comma.
        (
            b"id,name\n1,\"a\nb\"\n\"2\",\"say \"\"c\"\"\"\n3,\"d,e\"\n4,f\n",
            &[
                row(1, "a\nb"),
                row(2, "say \"c\""),
                row(3, "d,e"),
                row(4, "f"),
            ],
        ),
        // Blank lines are no rows.
        (
            b"\nid,name\n\n1,a\n\n\n2,b\n\n",
            &[row(1, "a"), row(2, "b")],
        ),
        // Not a number, a field too few, a field too many, and a text that is not UTF-8.
        (
            b"id,name\n1,a\nx,b\n3\n4,d,d\n5,\xff\n6,f\ny,g\n",
            &[row(1, "a"), None, None, None, None, row(6, "f"), None],
        ),
        (b"id,name\n", &[]),
        (b"", &[]),
    ];
    for (content, expected) in cases {
        let path = file("r26_rows.csv", content);
        let rows = goes_on_after_each(&csv::<Row>(&path)).await;
        assert_eq!(rows, expected, "{}", String::from_utf8_lossy(content));
    }
}

/// Two exports with a byte order mark each, one behind the other. Only the first mark is none of the
/// text.
#[tokio::test]
async fn r26_a_byte_order_mark_is_only_left_out_at_the_beginning() {
    let path = file("r26_marks.csv", "\u{feff}1,a\n\u{feff}2,b\n\u{feff}\n3,c\n");
    let rows = csv::<(String, String)>(&path).header(false);
    let row = |id: &str, name: &str| Some((id.to_string(), name.to_string()));
    let expected = [row("1", "a"), row("\u{feff}2", "b"), None, row("3", "c")];
    assert_eq!(goes_on_after_each(&rows).await, expected);
}

/// The second row has a field too few, so it cannot say how many the others have.
#[tokio::test]
async fn r26_the_settings_of_a_file_hold_after_every_row() {
    let path = file("r26_settings.csv", "1;a,b\n2\n3;c\n");
    let rows = csv::<Row>(&path).delimiter(b';').header(false);
    let expected = [
        Some((1, "a,b".to_string())),
        None,
        Some((3, "c".to_string())),
    ];
    assert_eq!(goes_on_after_each(&rows).await, expected);
}

/// The fields of a struct are found by the names in the first row, also after a restart.
#[tokio::test]
async fn r26_the_names_of_the_fields_are_known_after_every_row() {
    #[derive(Debug, PartialEq, Deserialize)]
    struct Order {
        id: i64,
        amount: i64,
    }
    let path = file("r26_names.csv", "amount,note,id\n10,x,1\n20,y,2\n30,z,3\n");
    let orders = [1, 2, 3].map(|id| {
        Some(Order {
            id,
            amount: 10 * id,
        })
    });
    assert_eq!(goes_on_after_each(&csv::<Order>(&path)).await, orders);
}

/// 3 is the last record of its chunk and 7 the last one of the source. Both cannot be read. The
/// first start is killed at a commit, before or after it took effect.
#[tokio::test(start_paused = true)]
async fn r26_a_broken_record_moves_the_position_like_any_other() {
    let crashes = [
        (1, Fault::DieBefore, None),
        (1, Fault::DieAfter, Some(3)),
        (3, Fault::DieBefore, Some(6)),
        (3, Fault::DieAfter, Some(7)),
    ];
    for (nth, fault, position) in crashes {
        let sim = Sim::new(1);
        let load = async |p: Process| {
            p.job(Job::new("job", "1"), async |cx| {
                let items = cx.step("load").read(records(1..=7).broken([3, 7]));
                items.chunks(3).max_rejects(2).write(insert).await?;
                Ok(())
            })
            .await
        };
        let a = sim.process("a").on("commit", nth, fault);
        assert!(a.start(load).await.died());
        assert_eq!(sim.parts()[0].position, position.map(Value::from));
        sim.process("b").start(load).await.completed();
        assert_eq!(sim.keys("rows"), [1, 2, 4, 5, 6]);
        let rejects = sim.rejects().into_iter().map(|r| (r.position, r.kind));
        assert!(rejects.eq([3, 7].map(|n| (n.into(), "read"))));
        assert_eq!(sim.parts()[0].position, Some(7.into()));
        assert!(sim.parts()[0].done);
    }
}

/// Loads the first fields of a file. As many rows as there are can be set aside.
async fn load_file(p: Process, rows: Csv<Row>) -> Result<Report<()>, Error> {
    p.job(Job::new("job", "1"), async |cx| {
        let items = cx.step("load").read(rows).chunks(2).max_rejects(100);
        items.map(async |(id, _)| Ok(id)).write(insert).await?;
        Ok(())
    })
    .await
}

/// The rows on the lines 3 to 5 are broken, and the first start is killed when it has set aside
/// the first of them.
#[tokio::test(start_paused = true)]
async fn r26_a_row_that_is_not_valid_is_set_aside_with_its_line() {
    let sim = Sim::new(1);
    let path = file("r26_broken.csv", "id,name\n1,a\nx,b\n3\n4,d,d\n5,e\n6,f\n");
    let load = async |p| load_file(p, csv(&path)).await;
    let a = sim.process("a").on("commit", 1, Fault::DieAfter);
    assert!(a.start(load).await.died());
    assert_eq!(sim.rejects().len(), 1);
    sim.process("b").start(load).await.completed();
    assert_eq!(sim.keys("rows"), [1, 5, 6]);
    let rejects = sim.rejects();
    let lines: Vec<&Value> = rejects.iter().map(|r| &r.position["line"]).collect();
    assert_eq!(lines, [3, 4, 5]);
    assert!(rejects.iter().all(|r| r.kind == "read"));
    let reasons: Vec<&str> = rejects.iter().map(|r| r.reason.as_str()).collect();
    assert!(reasons[0].contains("invalid digit"), "{reasons:?}");
    assert!(reasons[1].contains("1 fields"), "{reasons:?}");
    assert!(reasons[2].contains("3 fields"), "{reasons:?}");
    let counts = sim.parts()[0].counts;
    assert_eq!((counts.read, counts.written, counts.rejected), (6, 3, 3));
}

/// The same row in a file from Windows, and after a blank line.
#[tokio::test]
async fn r26_the_line_of_a_row_is_the_one_it_begins_on() {
    for (content, line) in [
        ("id,name\r\n1,a\r\nx,b\r\n", 3),
        ("id,name\n1,a\n\nx,b\n", 4),
    ] {
        let path = file("r26_lines.csv", content);
        let rows = rest(&csv::<Row>(&path), None).await;
        let (item, position) = &rows[1];
        assert_eq!((item, &position["line"]), (&None, &line.into()));
    }
}

/// The rest of the file is inside of the quote. This must not end like a file that was read to its end,
/// nor as one bad row.
#[tokio::test(start_paused = true)]
async fn r26_a_quote_that_is_never_closed_ends_the_step() {
    let cases = [
        ("id,name\n1,a\n2,\"b\n3,c\n4,d\n", "line 3", vec![1]),
        ("id,name\r\n1,a\r\n2,\"b\"\"", "line 3", vec![1]),
        ("id,\"name\n1,a\n2,b\n", "first row", vec![]),
        ("id\n1\n\"", "line 3", vec![1]),
    ];
    for (content, place, rows) in cases {
        let sim = Sim::new(1);
        let path = file("r26_quote.csv", content);
        let load = async |p: Process| {
            p.job(Job::new("job", "1"), async |cx| {
                let items = cx.step("load").read(csv::<Vec<String>>(&path));
                let items = items.chunks(1).max_rejects(100);
                let items = items.map(async |row: Vec<String>| Ok(row[0].parse()?));
                items.write(insert).await?;
                Ok(())
            })
            .await
        };
        let error = sim.process("a").start(load).await.error();
        let text = format!("{error:?}");
        assert_eq!(error.kind(), ErrorKind::Function, "{text}");
        for part in ["r26_quote.csv", place, "quote", "never closed"] {
            assert!(text.contains(part), "{text}");
        }
        assert_eq!(sim.keys("rows"), rows);
        assert!(sim.rejects().is_empty());
    }
}

/// A quote was forgotten in a large file, and all of the rest would have to fit in memory.
#[tokio::test(start_paused = true)]
async fn r26_a_row_that_never_ends_does_not_fill_the_memory() {
    let rows = "3,cccccccccccc\n".repeat(5_000_000);
    let path = file("r26_long.csv", format!("id,name\n1,a\n2,\"b\n{rows}"));
    let sim = Sim::new(1);
    let a = sim.process("a");
    let error = a.start(async |p| load_file(p, csv(&path)).await).await;
    let text = format!("{:?}", error.error());
    fs::remove_file(&path).unwrap();
    for part in ["r26_long.csv", "a row after line 2", "64 MiB", "quote"] {
        assert!(text.contains(part), "{text}");
    }
}

/// Setting aside is for records. An error that is about none of them cannot be passed over.
#[tokio::test(start_paused = true)]
async fn r26_an_error_without_a_position_ends_the_step() {
    let sim = Sim::new(1);
    let load = async |p: Process| {
        p.job(Job::new("job", "1"), async |cx| {
            let items = cx.step("load").read(p.numbers(1..=7)).chunks(3);
            items.max_rejects(100).write(insert).await?;
            Ok(())
        })
        .await
    };
    let failed = Fault::FailBefore(Cause::Other);
    let a = sim.process("a").on("page", 2, failed);
    let error = a.start(load).await.error();
    let text = format!("{error:?}");
    assert_eq!(error.kind(), ErrorKind::Function, "{text}");
    assert!(text.contains("load"), "{text}");
    assert!(text.contains("the call failed"), "{text}");
    assert_eq!(sim.parts()[0].position, Some(4.into()));
    sim.process("b").start(load).await.completed();
    assert_eq!(sim.keys("rows"), [1, 2, 3, 4, 5, 6, 7]);
    assert!(sim.rejects().is_empty());
}

/// JSON has no infinite numbers. If one were stored as the position, no later start could go on.
#[tokio::test(start_paused = true)]
async fn r26_a_position_that_json_cannot_bring_back_is_not_saved() {
    let sim = Sim::new(1);
    let load = async |p: Process, last: f64| {
        p.job(Job::new("job", "1"), async |cx| {
            let fetch = |after: Option<f64>| async move {
                let all = [1.5, 2.5, last].into_iter();
                Ok(all
                    .filter(|key| after.is_none_or(|after| *key > after))
                    .collect())
            };
            let items = cx
                .step("load")
                .read(pages("score", fetch, |key| *key))
                .chunks(1);
            items.map(async |key| Ok(key as i64)).write(insert).await?;
            Ok(())
        })
        .await
    };
    let a = sim.process("a");
    let error = a
        .start(async |p| load(p, f64::INFINITY).await)
        .await
        .error();
    assert_eq!(error.kind(), ErrorKind::Misuse, "{error:?}");
    assert!(format!("{error:?}").contains("load"), "{error:?}");
    assert_eq!(sim.keys("rows"), [1, 2]);

    let b = sim.process("b");
    b.start(async |p| load(p, 3.5).await).await.completed();
    assert_eq!(sim.keys("rows"), [1, 2, 3]);
}

/// The items 1, 2 and 3 at these positions.
struct At<P>([P; 3]);

struct AtReader<P> {
    left: Vec<(i64, P)>,
}

impl<P> Source for At<P>
where
    P: Serialize + DeserializeOwned + PartialEq + Clone + Send + Sync,
{
    type Item = i64;
    type Position = P;
    type Reader = AtReader<P>;

    async fn describe(&self) -> Result<Value> {
        Ok("three items".into())
    }

    async fn open(&self, after: Option<P>) -> Result<AtReader<P>> {
        let done = after.and_then(|after| self.0.iter().position(|at| *at == after));
        let left = (1..).zip(self.0.clone());
        let left = left.skip(done.map_or(0, |n| n + 1));
        let mut left: Vec<_> = left.collect();
        left.reverse();
        Ok(AtReader { left })
    }
}

impl<P: Send> Reader for AtReader<P> {
    type Item = i64;
    type Position = P;

    async fn next(&mut self) -> Result<Option<Record<i64, P>>> {
        let next = self.left.pop();
        Ok(next.map(|(item, position)| (Ok(item), position)))
    }
}

/// JSON has numbers of any length, but the engine keeps a position as a `Value`, and that has none above 64 bits.
/// In the middle of a chunk it is only needed if its item is set aside or sent. The step ends all the same, and
/// not only on the day on which that happens.
#[tokio::test(start_paused = true)]
async fn r26_a_position_that_is_too_large_ends_the_step_wherever_it_is() {
    for wrong in 0..3 {
        let sim = Sim::new(1);
        let load = async |p: Process, keys: [u128; 3]| {
            p.job(Job::new("job", "1"), async |cx| {
                cx.step("load").read(At(keys)).write(insert).await?;
                Ok(())
            })
            .await
        };
        let mut keys = [1, 2, 3];
        keys[wrong] = u128::MAX;
        let a = sim.process("a");
        let error = a.start(async |p| load(p, keys).await).await.error();
        assert_eq!(error.kind(), ErrorKind::Misuse, "{wrong}: {error:?}");
        assert_eq!(sim.keys("rows"), [1, 2, 3][..wrong]);
        let b = sim.process("b");
        b.start(async |p| load(p, [1, 2, 3]).await)
            .await
            .completed();
        assert_eq!(sim.keys("rows"), [1, 2, 3]);
    }
}

/// A time that is stored in whole seconds.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(from = "u64", into = "u64")]
struct Seconds(Duration);

impl From<u64> for Seconds {
    fn from(seconds: u64) -> Self {
        Seconds(Duration::from_secs(seconds))
    }
}

impl From<Seconds> for u64 {
    fn from(time: Seconds) -> Self {
        time.0.as_secs()
    }
}

/// It can be read back, but as another one. The next start would go on somewhere else, and do some items twice
/// or not at all.
#[tokio::test(start_paused = true)]
async fn r26_a_position_that_comes_back_as_another_one_ends_the_step_wherever_it_is() {
    for wrong in 0..3 {
        let sim = Sim::new(1);
        let load = async |p: Process, positions: [Seconds; 3]| {
            p.job(Job::new("job", "1"), async |cx| {
                let items = cx.step("load").read(At(positions));
                items.write(insert).await?;
                Ok(())
            })
            .await
        };
        let whole = [1, 2, 3].map(Seconds::from);
        let mut positions = whole.clone();
        positions[wrong].0 += Duration::from_millis(500);
        let a = sim.process("a");
        let error = a.start(async |p| load(p, positions).await).await.error();
        assert_eq!(error.kind(), ErrorKind::Misuse, "{wrong}: {error:?}");
        assert_eq!(sim.keys("rows"), [1, 2, 3][..wrong]);
        let b = sim.process("b");
        b.start(async |p| load(p, whole).await).await.completed();
        assert_eq!(sim.keys("rows"), [1, 2, 3]);
    }
}

/// A name that wants to borrow from the text it is read from. What comes out of a database is no text any more.
#[derive(Clone, PartialEq, Serialize)]
struct Borrowed(&'static str);

impl<'de> Deserialize<'de> for Borrowed {
    fn deserialize<D: Deserializer<'de>>(from: D) -> Result<Self, D::Error> {
        let name = <&str>::deserialize(from)?;
        let same = ["a", "b", "c"].into_iter().find(|n| *n == name);
        Ok(Borrowed(same.unwrap_or_default()))
    }
}

/// The run could be done in one go, but not be carried on.
#[tokio::test(start_paused = true)]
async fn r26_a_position_that_the_next_start_could_not_read_ends_the_step() {
    let sim = Sim::new(1);
    let load = async |p: Process| {
        p.job(Job::new("job", "1"), async |cx| {
            let items = cx.step("load").read(At(["a", "b", "c"].map(Borrowed)));
            items.write(insert).await?;
            Ok(())
        })
        .await
    };
    let error = sim.process("a").start(load).await.error();
    assert_eq!(error.kind(), ErrorKind::Misuse, "{error:?}");
    assert!(sim.keys("rows").is_empty());
}

/// The position is in the middle of a chunk. The items before it are saved. Its own one is bad as
/// well, but it cannot be set aside at a place that nobody can write down.
#[tokio::test(start_paused = true)]
async fn r26_a_position_that_json_cannot_bring_back_ends_the_step_wherever_it_is() {
    for wrong in [f64::INFINITY, f64::NAN] {
        let sim = Sim::new(1);
        let load = async |p: Process| {
            p.job(Job::new("job", "1"), async |cx| {
                let fetch = |after: Option<f64>| async move {
                    let all = [1.5, 2.5, wrong, 4.5];
                    let after = after.map(|after| all.iter().position(|key| *key == after));
                    let from = after.map_or(0, |at| at.map_or(all.len(), |at| at + 1));
                    Ok(all[from..].to_vec())
                };
                let items = cx.step("load").read(pages("score", fetch, |key| *key));
                let items = items.max_rejects(5).map(async |key| match key.is_finite() {
                    true => Ok(key as i64),
                    false => Err("no number")?,
                });
                items.write(insert).await?;
                Ok(())
            })
            .await
        };
        let error = sim.process("a").start(load).await.error();
        assert_eq!(error.kind(), ErrorKind::Misuse, "{error:?}");
        assert_eq!(sim.keys("rows"), [1, 2]);
        assert!(sim.rejects().is_empty());
        assert_eq!(sim.parts()[0].position, Some(2.5.into()));
    }
}

/// What a source says about itself is stored as well.
#[tokio::test(start_paused = true)]
async fn r26_a_description_that_json_cannot_bring_back_ends_the_step() {
    struct Deep(usize);

    impl Source for Deep {
        type Item = i64;
        type Position = i64;
        type Reader = RecordsReader;

        async fn describe(&self) -> Result<Value> {
            Ok((0..self.0).fold(json!(1), |inner, _| json!({ "of": inner })))
        }

        async fn open(&self, after: Option<i64>) -> Result<RecordsReader> {
            records(1..=7).open(after).await
        }
    }

    for levels in [100, 101, 200] {
        let sim = Sim::new(1);
        let load = async |p: Process| {
            p.job(Job::new("job", "1"), async |cx| {
                let items = cx.step("load").read(Deep(levels)).chunks(3);
                items.write(insert).await?;
                Ok(())
            })
            .await
        };
        if levels > 100 {
            let error = sim.process("a").start(load).await.error();
            assert_eq!(error.kind(), ErrorKind::Misuse, "{error:?}");
            assert!(sim.keys("rows").is_empty());
            continue;
        }
        let a = sim.process("a").on("commit", 2, Fault::DieAfter);
        assert!(a.start(load).await.died());
        sim.process("b").start(load).await.completed();
        assert_eq!(sim.keys("rows"), [1, 2, 3, 4, 5, 6, 7]);
    }
}

/// Behind a file comes a row of its own, the word `end`. Its letters can stand between fields as well.
#[tokio::test]
async fn r26_the_end_of_a_file_is_found_whatever_is_between_its_fields() {
    let row = |id: i64, name: &str| Some((id, name.to_string()));
    for between in ['e', 'n', 'd', ';', '\t'] {
        for last in ["", "\n"] {
            let content = format!("1{between}a\n2{between}\"b\"{last}");
            let path = file("r26_letters.csv", content);
            let rows = csv::<Row>(&path).delimiter(between as u8).header(false);
            let rows = goes_on_after_each(&rows).await;
            assert_eq!(rows, [row(1, "a"), row(2, "b")], "{between:?}");
        }
        let path = file("r26_letters.csv", format!("1{between}a\n2{between}\"b\n"));
        let rows = csv::<Row>(&path).delimiter(between as u8).header(false);
        let mut reader = rows.open(None).await.unwrap();
        let (first, _) = reader.next().await.unwrap().unwrap();
        assert_eq!(first.ok(), row(1, "a"));
        let error = reader.next().await.expect_err("the quote is open");
        assert!(format!("{error:?}").contains("never closed"), "{error:?}");
        // The same in the first row, and a file without any.
        let path = file("r26_letters.csv", format!("\"1{between}a\n"));
        let rows = csv::<Row>(&path).delimiter(between as u8).header(false);
        rows.open(None).await.expect_err("the quote is open");
        let path = file("r26_letters.csv", "");
        let rows = csv::<Row>(&path).delimiter(between as u8);
        assert_eq!(goes_on_after_each(&rows).await, []);
    }
}

#[tokio::test(start_paused = true)]
async fn r26_a_file_that_is_not_there_ends_the_step_and_is_named() {
    let sim = Sim::new(1);
    let missing = Path::new(env!("CARGO_TARGET_TMPDIR")).join("r26_missing.csv");
    let load = async |p| load_file(p, csv(&missing)).await;
    let error = sim.process("a").start(load).await.error();
    let text = format!("{error:?}");
    assert_eq!(error.kind(), ErrorKind::Function, "{text}");
    assert!(text.contains("r26_missing.csv"), "{text}");
    assert!(sim.rejects().is_empty());
}

/// The rows of a file with a random mix of quotes, line ends and marks. Whoever goes on after any
/// row gets the ones behind it, or the same error.
#[tokio::test]
async fn r26_reading_goes_on_after_every_row_of_a_broken_file() {
    const PIECES: [&str; 10] = [
        "a", "1", " ", ",", "\"", "\n", "\n", "\r", "\r\n", "\u{feff}",
    ];
    let all = async |source: &Csv<(String, String)>, after: Option<&Value>| {
        let after = after.map(|p| serde_json::from_str(&p.to_string()).unwrap());
        let mut reader = source.open(after).await.unwrap();
        let mut all = vec![];
        loop {
            match reader.next().await {
                Ok(None) => return all,
                Ok(Some((row, at))) => all.push((row.ok(), serde_json::to_value(at).unwrap())),
                Err(error) => {
                    all.push((None, error.to_string().into()));
                    return all;
                }
            }
        }
    };
    let mut state = 1_u64;
    let mut random = |limit: usize| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        (state >> 33) as usize % limit
    };
    for _ in 0..2_000 {
        let mut content = "a,b\n".to_string();
        (0..random(24)).for_each(|_| content += PIECES[random(PIECES.len())]);
        let source = csv::<(String, String)>(file("r26_random.csv", &content));
        let rows = all(&source, None).await;
        for (n, (_, at)) in rows
            .iter()
            .enumerate()
            .filter(|(_, (_, at))| at.is_object())
        {
            let left = all(&source, Some(at)).await;
            assert_eq!(left, rows[n + 1..], "after row {n} of {content:?}");
        }
    }
}

/// `COPY` and `mysql -B` write a quote as it is.
#[tokio::test]
async fn r26_a_file_without_quotes_is_read_as_it_is() {
    let path = file("r26_plain.tsv", "id\tname\n1\t\"a\n2\tb\"\n3\t\"\n");
    let rows = csv::<Row>(&path).delimiter(b'\t').quotes(false);
    let names = [(1, "\"a"), (2, "b\""), (3, "\"")];
    let expected = names.map(|(id, name)| Some((id, name.to_string())));
    assert_eq!(goes_on_after_each(&rows).await, expected);
}

/// A job can read many files in many steps.
#[tokio::test(start_paused = true)]
async fn r26_an_error_of_a_source_names_the_step() {
    let missing = async |p| load_file(p, csv("missing.csv")).await;
    let error = Sim::new(1).process("a").start(missing).await.error();
    assert!(format!("{error:?}").contains("load"), "{error:?}");
}

// ----- R27 -----

/// Gives these keys to whoever asks for the ones after another one, or for the first ones.
fn scripted(
    all: Vec<(Option<&Value>, Vec<&Value>)>,
) -> impl Source<Item = Value, Position = Value> {
    let page = move |after: Option<Value>| {
        let page = all.iter().find(|(asked, _)| *asked == after.as_ref());
        let page = page.map(|(_, page)| page.iter().map(|key| Value::clone(key)).collect());
        async move { Ok(page.unwrap_or_default()) }
    };
    pages("key", page, |key: &Value| key.clone())
}

/// What a reader says about a key after another one: in the same page, in the next page, and in
/// the first page of a start that goes on after it.
async fn after(last: &Value, next: &Value) -> [Result<(), String>; 3] {
    let same = scripted(vec![(None, vec![last, next])]);
    let other = scripted(vec![(None, vec![last]), (Some(last), vec![next])]);
    let later = scripted(vec![(Some(last), vec![next])]);

    let mut said = vec![];
    for source in [same, other] {
        let mut reader = source.open(None).await.unwrap();
        said.push(match reader.next().await {
            Ok(first) => {
                assert_eq!(first.unwrap().0.unwrap(), *last);
                reader.next().await
            }
            // A text that is in the next page as well is not even used once.
            early => early,
        });
    }
    said.push(later.open(Some(last.clone())).await.unwrap().next().await);

    let said = said.into_iter().map(|said| match said {
        Ok(Some((item, _))) => {
            assert_eq!(item.unwrap(), *next);
            Ok(())
        }
        Ok(None) => panic!("the key was passed over"),
        Err(error) => Err(error.to_string()),
    });
    said.collect::<Vec<_>>().try_into().unwrap()
}

/// 2^53 and the number after it are the same as an `f64`.
#[tokio::test]
async fn r27_a_key_that_grows_or_is_another_text_is_fine() {
    #[derive(Serialize)]
    struct Key {
        priority: i64,
        id: i64,
    }
    let key = |priority, id| serde_json::to_value(Key { priority, id }).unwrap();
    let pairs = [
        (json!(1), json!(2)),
        (json!(-1), json!(0)),
        (json!(i64::MIN), json!(i64::MAX)),
        (json!(1_u64 << 53), json!((1_u64 << 53) + 1)),
        (json!(u64::MAX - 1), json!(u64::MAX)),
        (json!(1), json!(1.5)),
        (json!(0.1), json!(0.1 + f64::EPSILON)),
        (json!("b"), json!("a")),
        (json!("a"), json!("A")),
        (json!([1, 9]), json!([2, 1])),
        (json!([1, "b"]), json!([1, "a"])),
        (json!(["b", 2]), json!(["a", 1])),
        (key(1, 9), key(2, 1)),
    ];
    for (last, next) in pairs {
        assert_eq!(after(&last, &next).await, [Ok(()), Ok(()), Ok(())]);
    }
}

#[tokio::test]
async fn r27_a_key_that_does_not_grow_or_comes_twice_is_an_error() {
    let pairs = [
        (json!(1), json!(1)),
        (json!(2), json!(1)),
        (json!(0), json!(-1)),
        (json!((1_u64 << 53) + 1), json!(1_u64 << 53)),
        (json!(1.5), json!(1.5)),
        (json!(1.5), json!(1)),
        (json!("a"), json!("a")),
        (json!([1, 2]), json!([1, 2])),
        (json!([1, 2]), json!([1, 1])),
        (json!([2, 1]), json!([1, 9])),
        (json!(["a", 2]), json!(["a", 1])),
    ];
    for (last, next) in pairs {
        for said in after(&last, &next).await {
            let text = said.expect_err(&format!("{next} came after {last}"));
            for part in ["key", &last.to_string(), &next.to_string()] {
                assert!(text.contains(part), "{text}");
            }
        }
    }
}

/// Two mistakes in a query: it does not look at the key at all, or takes `>=` for `>`. The first
/// one would never come to an end.
#[tokio::test(start_paused = true)]
async fn r27_a_key_that_comes_twice_ends_the_step() {
    type Page = fn(Option<i64>) -> Vec<i64>;
    let cases: [(Page, i64); 2] = [
        (|_| vec![1, 2, 3, 4], 1),
        (|after| (after.unwrap_or(1)..=7).take(4).collect(), 4),
    ];
    for (page, twice) in cases {
        let sim = Sim::new(1);
        let a = sim.process("a");
        let end = a.start(async |p: Process| {
            p.job(Job::new("job", "1"), async |cx| {
                let fetch = |after| async move { Ok(page(after)) };
                let items = cx.step("load").read(pages("id", fetch, |n| *n));
                let items = items.chunks(3);
                items.max_rejects(100).write(insert).await?;
                Ok(())
            })
            .await
        });
        let error = end.await.error();
        let text = format!("{error:?}");
        assert_eq!(error.kind(), ErrorKind::Misuse, "{text}");
        assert!(
            text.contains(&format!("`id` {twice} came after 4")),
            "{text}"
        );
        assert_eq!(sim.keys("rows"), [1, 2, 3, 4]);
        assert!(sim.rejects().is_empty());
    }
}

/// The query has `>=`, and the keys are texts, or tuples with one. This is found before the first item
/// is used, however few there are in a page. For numbers no other page is needed.
#[tokio::test(start_paused = true)]
async fn r27_a_text_that_comes_twice_is_found_before_it_is_used() {
    fn number(n: &i64) -> Value {
        json!([n, { "$oid": format!("{n:024x}") }])
    }
    let keys: [fn(&i64) -> Value; 4] = [
        number,
        |n| json!(format!("word {n}")),
        |n| json!([n, "a"]),
        |n| json!([1, [n, null]]),
    ];
    for (of, key) in keys.into_iter().enumerate() {
        for size in 1..=3 {
            let sim = Sim::new(1);
            let pages_read = AtomicUsize::new(0);
            let a = sim.process("a");
            let end = a.start(async |p: Process| {
                p.job(Job::new("job", "1"), async |cx| {
                    let page = |after: Option<Value>| {
                        pages_read.fetch_add(1, Ordering::Relaxed);
                        let from = after.map_or(1, |k| (1..=7).find(|n| key(n) == k).unwrap());
                        async move { Ok((from..=7).take(size).collect::<Vec<i64>>()) }
                    };
                    let items = cx.step("load").read(pages("word", page, key)).chunks(1);
                    items.write(insert).await?;
                    Ok(())
                })
                .await
            });
            let error = end.await.error();
            let text = format!("{error:?}");
            assert_eq!(error.kind(), ErrorKind::Misuse, "{text}");
            assert!(text.contains("came after"), "{text}");
            let (used, read) = match of {
                0 => ((1..=size as i64).collect(), 2),
                _ => (vec![], 2),
            };
            assert_eq!(sim.keys("rows"), used, "{of}, {size}");
            assert_eq!(pages_read.into_inner(), read, "{of}, {size}");
        }
    }
}

/// The words are in the order of a dictionary. In Rust, all capital letters come first.
const WORDS: [&str; 7] = [
    "apple",
    "Banana",
    "cherry",
    "Date",
    "\u{e9}clair",
    "Fig",
    "grape",
];

#[test]
fn r27_texts_in_the_order_of_the_database_are_read_once_each_whatever_happens() {
    let program = async |p: Process| {
        p.job(Job::new("job", "1"), async |cx| {
            let page = |after: Option<String>| async move {
                let after = after.map(|w| WORDS.iter().position(|word| *word == w).unwrap());
                let from = after.map_or(0, |after| after + 1);
                Ok((from..WORDS.len()).take(2).collect::<Vec<usize>>())
            };
            let words = pages("word", page, |n| WORDS[*n].to_string());
            let items = cx.step("load").read(words).chunks(3);
            items.map(async |n| Ok(n as i64)).write(insert).await?;
            Ok(())
        })
        .await
    };
    let explorer = Explorer::new(program, |sim: &Sim, _: &Case| {
        assert_eq!(sim.keys("rows"), [0, 1, 2, 3, 4, 5, 6]);
        assert_eq!(sim.parts()[0].position, Some("grape".into()));
    });
    explorer.pairs(300).run();
}

/// The query has `desc`, or no `order by` at all. The step would come to its end after a few items.
/// This is found out before any of them is used, also by a start that goes on after a word.
#[tokio::test]
async fn r27_texts_that_are_not_sorted_are_refused_before_any_of_them_is_used() {
    let place = |word: &str| WORDS.iter().position(|w| *w == word).unwrap();
    let backwards = [6, 5, 4, 3, 2, 1, 0].map(|n| WORDS[n]);
    let mixed = [6, 2, 0, 5, 1, 4, 3].map(|n| WORDS[n]);
    for table in [backwards, mixed] {
        for size in [2, 3, 7] {
            for after in [None, Some("apple"), Some("Banana")] {
                let page = |after: Option<String>| async move {
                    let from = after.map_or(0, |word| place(&word) + 1);
                    let rows = table.iter().filter(|word| place(word) >= from);
                    Ok(rows.take(size).map(|word| word.to_string()).collect())
                };
                let words = pages("word", page, |word: &String| word.clone());
                let mut reader = words.open(after.map(String::from)).await.unwrap();
                let error = reader.next().await.expect_err("it was used");
                assert!(error.to_string().contains("the smallest first"), "{error}");
            }
        }
    }
}

/// Other processes write into the table while it is read, and every page is looked at again.
#[tokio::test]
async fn r27_a_table_that_changes_all_the_time_is_no_error() {
    let table = Mutex::new((0_u64, BTreeSet::new()));
    let page = |after: Option<String>| {
        let (calls, table) = &mut *table.lock().unwrap();
        let from = after.map_or(Bound::Unbounded, Bound::Excluded);
        let rows = table.range((from, Bound::Unbounded)).take(4);
        let page: Vec<String> = rows.cloned().collect();
        // A new row, and one that is gone.
        *calls += 1;
        table.insert(format!("{:02}", *calls * 37 % 100));
        if let Some(gone) = page.get(*calls as usize % 5) {
            table.remove(gone);
        }
        async move { Ok(page) }
    };
    table.lock().unwrap().1 = (0..50).map(|n| format!("{:02}", n * 2)).collect();
    let words = pages("word", page, |word: &String| word.clone());
    let mut reader = words.open(None).await.unwrap();
    let mut read = vec![];
    while let Some((word, _)) = reader.next().await.unwrap() {
        read.push(word.unwrap());
    }
    assert!(read.len() > 30, "{read:?}");
    assert!(read.is_sorted_by(|a, b| a < b), "{read:?}");
}

/// A fraction that has no short form, a text with a quote and a newline, and the largest number.
#[tokio::test(start_paused = true)]
async fn r27_a_key_comes_back_the_way_it_was() {
    type Key = (f64, String, i64);
    let keys: [Key; 2] = [
        (0.1 + 0.2, "\"\u{e9}\"\n".to_string(), i64::MAX),
        (f64::MAX, String::new(), i64::MIN),
    ];
    let sim = Sim::new(1);
    let asked = Arc::new(Mutex::new(vec![]));
    let load = async |p: Process| {
        p.job(Job::new("job", "1"), async |cx| {
            let page = |after: Option<Key>| {
                asked.lock().unwrap().push(after.clone());
                let from = after.map_or(0, |after| {
                    keys.iter().position(|k| *k == after).unwrap() + 1
                });
                let page = keys[from..].to_vec();
                async move { Ok(page) }
            };
            let items = cx.step("load").read(pages("key", page, Key::clone));
            let items = items.chunks(1).map(async |key: Key| Ok(key.2));
            items.write(insert).await?;
            Ok(())
        })
        .await
    };
    let a = sim.process("a").on("commit", 1, Fault::DieAfter);
    assert!(a.start(load).await.died());
    let position = sim.parts()[0].position.clone().unwrap();
    let as_text: Key = serde_json::from_str(&position.to_string()).unwrap();
    assert_eq!(as_text, keys[0]);
    asked.lock().unwrap().clear();
    sim.process("b").start(load).await.completed();
    assert_eq!(asked.lock().unwrap()[0].as_ref(), Some(&keys[0]));
    assert_eq!(sim.keys("rows"), [i64::MAX, i64::MIN]);
}

// ----- R28 -----

/// 1 to 7, read by a key with this name. Each page is a point.
fn by(p: &Process, name: &'static str) -> impl Source<Item = i64, Position = i64> + use<> {
    let p = p.clone();
    let page = move |after: Option<i64>| {
        let p = p.clone();
        async move {
            p.point("page").await?;
            Ok((after.unwrap_or(0) + 1..=7).take(4).collect())
        }
    };
    pages(name, page, |n| *n)
}

async fn load_by(p: Process, name: &'static str) -> Result<Report<()>, Error> {
    p.job(Job::new("job", "1"), async |cx| {
        let items = cx.step("load").read(by(&p, name)).chunks(3);
        items.write(insert).await?;
        Ok(())
    })
    .await
}

/// Checks that a start was refused because of its source, and that it read and wrote nothing.
fn is_refused(p: &Process, error: &Error, step: &str, both: [&str; 2]) {
    let text = format!("{error:?}");
    assert_eq!(error.kind(), ErrorKind::Changed, "{text}");
    for part in [step, both[0], both[1]] {
        assert!(text.contains(part), "{text}");
    }
    let names: Vec<_> = p.points().iter().map(|point| point.name).collect();
    for name in ["page", "begin", "deliver"] {
        assert!(!names.contains(&name), "{names:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn r28_the_description_is_saved_with_the_first_chunk() {
    let sim = Sim::new(1);
    let load = async |p| load_by(p, "id").await;
    sim.process("a").start(load).await.completed();
    let id = by(&sim.process("-"), "id").describe().await.unwrap();
    while let [part] = &sim.parts()[..] {
        let expected = part.position.is_some().then_some(&id);
        assert_eq!(part.source.as_ref(), expected);
        sim.failover(1);
    }
}

#[tokio::test(start_paused = true)]
async fn r28_another_source_is_refused_before_anything_is_read_or_written() {
    let sim = Sim::new(1);
    let old = async |p| load_by(p, "id").await;
    let new = async |p| load_by(p, "created_at").await;
    let a = sim.process("a").on("commit", 1, Fault::DieAfter);
    assert!(a.start(old).await.died());
    for name in ["b", "c"] {
        let p = sim.process(name);
        let error = p.start(new).await.error();
        is_refused(&p, &error, "load", ["\"id\"", "\"created_at\""]);
        let part = &sim.parts()[0];
        assert_eq!((part.seq, &part.position), (1, &Some(3.into())));
        assert_eq!(sim.keys("rows"), [1, 2, 3]);
    }
    sim.process("d").start(old).await.completed();
    assert_eq!(sim.keys("rows"), [1, 2, 3, 4, 5, 6, 7]);
}

/// A source that says its name. To open it is an error.
struct Closed(&'static str);

impl Source for Closed {
    type Item = i64;
    type Position = i64;
    type Reader = RecordsReader;

    async fn describe(&self) -> Result<Value> {
        Ok(self.0.into())
    }

    async fn open(&self, _: Option<i64>) -> Result<RecordsReader> {
        Err("it was opened")?
    }
}

#[tokio::test(start_paused = true)]
async fn r28_another_source_is_not_even_opened() {
    let sim = Sim::new(1);
    let a = sim.process("a").on("commit", 1, Fault::DieAfter);
    assert!(a.start(async |p| load_by(p, "id").await).await.died());
    let b = sim.process("b");
    let end = b.start(async |p: Process| {
        p.job(Job::new("job", "1"), async |cx| {
            let items = cx.step("load").read(Closed("another one"));
            items.write(insert).await?;
            Ok(())
        })
        .await
    });
    is_refused(&b, &end.await.error(), "load", ["\"id\"", "another one"]);
}

#[tokio::test(start_paused = true)]
async fn r28_the_source_can_be_another_one_as_long_as_no_chunk_is_saved() {
    let old = async |p| load_by(p, "id").await;
    let new = async |p| load_by(p, "created_at").await;
    for point in ["page", "commit"] {
        let sim = Sim::new(1);
        let a = sim.process("a").on(point, 1, Fault::DieBefore);
        assert!(a.start(old).await.died());
        sim.process("b").start(new).await.completed();
        assert_eq!(sim.keys("rows"), [1, 2, 3, 4, 5, 6, 7]);
    }
}

/// The first start does `load` and fails after it. By the next one the source has changed.
#[tokio::test(start_paused = true)]
async fn r28_the_source_of_a_step_that_is_done_can_be_another_one() {
    let sim = Sim::new(1);
    let program = async |p: Process, name| {
        p.job(Job::new("job", "1"), async |cx| {
            let items = cx.step("load").read(by(&p, name)).chunks(3);
            items.write(insert).await?;
            p.point("after").await
        })
        .await
    };
    let failed = Fault::FailBefore(Cause::Other);
    let a = sim.process("a").on("after", 1, failed);
    a.start(async |p| program(p, "id").await).await.error();
    let b = sim.process("b");
    b.start(async |p| program(p, "created_at").await)
        .await
        .completed();
    assert!(b.points().iter().all(|point| point.name != "page"));
    assert_eq!(sim.keys("rows"), [1, 2, 3, 4, 5, 6, 7]);
}

/// The first part has saved a chunk when the first start is killed, and the second one has not
/// begun. After that both read from something else. Each reads on its own, or in a step inside.
#[tokio::test(start_paused = true)]
async fn r28_each_part_remembers_its_own_source() {
    for (inside, step) in [(false, "files"), (true, "files[0] > load")] {
        let sim = Sim::new(1);
        let program = async |p: Process, name| {
            p.job(Job::new("job", "1"), async |cx| {
                let files = cx.step("files").parts(async || Ok(vec![0, 10]));
                let load = files.each(1, async |part, first: i64| {
                    let items = match inside {
                        true => part.step("load").read(by(&p, name)),
                        false => part.read(by(&p, name)),
                    };
                    let items = items.chunks(3).map(async |n| Ok(first + n));
                    items.write(insert).await?;
                    Ok(())
                });
                load.await?;
                Ok(())
            })
            .await
        };
        let old = async |p| program(p, "id").await;
        let new = async |p| program(p, "created_at").await;
        let a = sim.process("a").on("commit", 1, Fault::DieAfter);
        assert!(a.start(old).await.died());
        assert_eq!(sim.keys("rows"), [1, 2, 3]);

        let error = sim.process("b").start(new).await.error();
        let text = format!("{error:?}");
        for part in [step, "\"id\"", "\"created_at\""] {
            assert!(text.contains(part), "{text}");
        }
        let rows = [1, 2, 3, 11, 12, 13, 14, 15, 16, 17];
        assert_eq!(sim.keys("rows"), rows, "the other part is done");
        sim.process("c").start(old).await.completed();
        assert_eq!(sim.keys("rows").len(), 14);
    }
}

/// Without this, the note would have positions that mean something else in the new source.
#[tokio::test(start_paused = true)]
async fn r28_the_description_is_saved_with_the_first_note() {
    let sim = Sim::new(1);
    let mail = async |p: Process, name| {
        p.job(Job::new("job", "1"), async |cx| {
            let items = cx.step("mail").read(by(&p, name)).chunks(3);
            let send = async |items: &[i64], again| p.deliver(items, again).await;
            items.send(Doubt::Resend, send).await?;
            Ok(())
        })
        .await
    };
    let a = sim.process("a").on("deliver", 1, Fault::DieAfter);
    let end = a.start(async |p| mail(p, "id").await).await;
    assert!(end.died());
    assert_eq!(sim.parts()[0].position, None);
    let b = sim.process("b");
    let error = b.start(async |p| mail(p, "created_at").await).await.error();
    is_refused(&b, &error, "mail", ["\"id\"", "\"created_at\""]);
    let c = sim.process("c");
    c.start(async |p| mail(p, "id").await).await.completed();
    let sent = sim.sent().into_iter().filter(|s| s.process == "c");
    let again = sent.map(|s| (s.item, s.again));
    assert!(again.eq((1..=7).map(|n| (n, n <= 3))));
}

/// The step `load` as one that writes numbers, sends them, or has nothing to do with them.
async fn load_as(p: Process, kind: &str) -> Result<Report<()>, Error> {
    p.job(Job::new("job", "1"), async |cx| {
        let step = cx.step("load");
        match kind {
            "tx" => step.tx(async |tx| tx.insert("rows", 100, "").await).await?,
            "run" => {
                step.run(async |again| p.deliver(&[100], again).await)
                    .await?
            }
            "write" => {
                let numbers = step.read(p.numbers(1..=7)).chunks(3);
                numbers.write(insert).await?;
            }
            _ => {
                let numbers = step.read(p.numbers(1..=7)).chunks(3);
                let send = async |items: &[i64], again| p.deliver(items, again).await;
                numbers.send(Doubt::Resend, send).await?;
            }
        }
        Ok(())
    })
    .await
}

/// `a` has written or sent its first chunk. What the step does now would not go on from there.
#[tokio::test(start_paused = true)]
async fn r28_a_step_that_has_begun_with_items_cannot_do_something_else() {
    for (before, now) in [
        ("write", "tx"),
        ("write", "run"),
        ("send", "tx"),
        ("send", "run"),
        ("send", "write"),
    ] {
        let sim = Sim::new(1);
        let point = if before == "send" {
            "deliver"
        } else {
            "commit"
        };
        let a = sim.process("a").on(point, 1, Fault::DieAfter);
        let end = a.start(async |p| load_as(p, before).await).await;
        assert!(end.died());
        let done = (sim.keys("rows"), sim.sent().len());

        let b = sim.process("b");
        let error = b.start(async |p| load_as(p, now).await).await.error();
        assert_eq!(error.kind(), ErrorKind::Changed, "{before}, {now}: {error}");
        assert!(error.to_string().contains("`load`"), "{error}");
        assert_eq!((sim.keys("rows"), sim.sent().len()), done);
        let c = sim.process("c");
        let end = c.start(async |p| load_as(p, before).await).await;
        end.completed();
    }
}

/// The step `load` with one part, which has a step of its own or does something itself. A part without
/// an input looks like a step that is not split.
async fn load_part_as(p: Process, kind: &str, input: Option<i64>) -> Result<Report<()>, Error> {
    p.job(Job::new("job", "1"), async |cx| {
        let load = cx.step("load").parts(async || Ok(vec![input]));
        let each = async |part: Part<SimTx>, _: Option<i64>| {
            match kind {
                "tx" => part.tx(async |tx| tx.insert("rows", 100, "").await).await?,
                "run" => {
                    part.run(async |again| p.deliver(&[100], again).await)
                        .await?
                }
                "step" => {
                    let row = async |tx: &mut SimTx| tx.upsert("rows", 100, "").await;
                    part.step("row").tx(row).await?;
                }
                "steps" => {
                    let numbers = part.step("rows").read(p.numbers(1..=7)).chunks(3);
                    numbers.write(insert).await?;
                }
                "write" => {
                    let numbers = part.read(p.numbers(1..=7)).chunks(3);
                    numbers.write(insert).await?;
                }
                _ => {
                    let numbers = part.read(p.numbers(1..=7)).chunks(3);
                    let send = async |items: &[i64], again| p.deliver(items, again).await;
                    numbers.send(Doubt::Resend, send).await?;
                }
            }
            Ok(())
        };
        load.each(1, each).await?;
        Ok(())
    })
    .await
}

/// `a` was killed before it saved something for the step inside of the part, after its first chunks, or
/// before the part itself was done. Its rows would come a second time, or the step would stay the
/// way it is for ever.
#[tokio::test(start_paused = true)]
async fn r28_a_part_that_has_begun_with_steps_cannot_do_something_else() {
    for (input, is_split) in [(Some(1), true), (None, true), (None, false)] {
        for (chunks, now) in
            (0..=3).flat_map(|n| ["tx", "run", "write", "send"].map(|now| (n, now)))
        {
            let what = format!("{input:?}, {is_split}, {chunks} chunks, {now}");
            let sim = Sim::new(1);
            let a = sim.process("a");
            let a = a.on("commit", chunks + 1, Fault::DieBefore);
            let end = a
                .start(async |p| load_part_as(p, "steps", input).await)
                .await;
            assert!(end.died());
            let rows = sim.keys("rows");
            assert_eq!(rows.len(), [0, 3, 6, 7][chunks]);

            let b = sim.process("b");
            let end = match is_split {
                true => b.start(async |p| load_part_as(p, now, input).await).await,
                false => b.start(async |p| load_as(p, now).await).await,
            };
            let error = end.error();
            assert_eq!(error.kind(), ErrorKind::Changed, "{what}: {error}");
            assert!(error.to_string().contains("`load`"), "{what}: {error}");
            assert_eq!(sim.keys("rows"), rows, "{what}");
            assert!(sim.sent().is_empty(), "{what}");
            let leases = sim.leases();
            let load = leases.iter().find(|lease| &*lease.step == "load");
            assert_eq!(load.map(|lease| lease.owner), Some(0), "{what}");

            let c = sim.process("c");
            let end = c
                .start(async |p| load_part_as(p, "steps", input).await)
                .await;
            end.completed();
            assert_eq!(sim.keys("rows"), [1, 2, 3, 4, 5, 6, 7], "{what}");
        }
    }
}

/// `a` was killed while the only save of the step inside was on its way. It comes in after `b` has got the part
/// and before `b` has looked, so nothing was saved when the part changed hands and nothing is left to do now.
#[tokio::test(start_paused = true)]
async fn r28_a_step_inside_of_a_part_counts_although_it_was_done_late() {
    for now in ["tx", "run", "write", "send"] {
        let sim = Sim::new(1);
        let slow = Fault::InFlight {
            secs: 45,
            lands: true,
            error: false,
        };
        let a = sim.process("a").on("commit", 1, slow);
        let a = a.on("beat", 2, Fault::DieBefore);
        let end = a.start(async |p| load_part_as(p, "step", Some(1)).await);
        assert!(end.await.died());

        let b = sim.process("b").on("begun", 1, Fault::FreezeBefore(20));
        let end = b.start(async |p| load_part_as(p, now, Some(1)).await);
        let error = end.await.error();
        assert_eq!(error.kind(), ErrorKind::Changed, "{now}: {error}");
        assert_eq!(sim.keys("rows"), [100], "{now}");
        assert!(sim.sent().is_empty(), "{now}");
        let c = sim.process("c");
        let end = c.start(async |p| load_part_as(p, "step", Some(1)).await);
        end.await.completed();
        assert_eq!(sim.rows("rows")[0].writes, 1, "{now}");
    }
}

/// Nothing was saved, so there is nothing to go on from.
#[tokio::test(start_paused = true)]
async fn r28_a_step_without_saved_items_can_do_something_else() {
    for now in ["tx", "run", "send"] {
        let sim = Sim::new(1);
        let a = sim.process("a").on("commit", 1, Fault::DieBefore);
        let end = a.start(async |p| load_as(p, "write").await).await;
        assert!(end.died());
        let b = sim.process("b");
        b.start(async |p| load_as(p, now).await).await.completed();
    }
}

/// The key has the same name and is a text now. To begin again would write everything twice.
#[tokio::test(start_paused = true)]
async fn r28_a_position_that_does_not_fit_the_source_is_refused() {
    let sim = Sim::new(1);
    let a = sim.process("a").on("commit", 1, Fault::DieAfter);
    assert!(a.start(async |p| load_by(p, "id").await).await.died());
    let b = sim.process("b");
    let end = b.start(async |p: Process| {
        p.job(Job::new("job", "1"), async |cx| {
            let fetch = |_: Option<String>| async { Ok(vec![1]) };
            let items = cx.step("load").read(pages("id", fetch, |n| n.to_string()));
            items.write(insert).await?;
            Ok(())
        })
        .await
    });
    let error = end.await.error();
    assert_eq!(error.kind(), ErrorKind::Changed, "{error:?}");
    assert_eq!(sim.keys("rows"), [1, 2, 3]);
}

/// Loads two rows of a file, and goes on with another file. Returns the error of the second start.
async fn goes_on_with(name: &str, old: &[u8], new: &[u8]) -> Option<Error> {
    let sim = Sim::new(1);
    let load = async |p, path: PathBuf| load_file(p, csv(path)).await;
    let (old, new) = (
        file(&format!("{name}_old"), old),
        file(&format!("{name}_new"), new),
    );
    let a = sim.process("a").on("commit", 1, Fault::DieAfter);
    assert!(a.start(async |p| load(p, old).await).await.died());
    let b = sim.process("b");
    let end = b.start(async |p| load(p, new).await).await;
    if sim.completed() {
        end.completed();
        return None;
    }
    assert_eq!(sim.keys("rows"), [0, 1]);
    Some(end.error())
}

/// `rows` rows, all of the same length.
fn rows(rows: usize) -> Vec<u8> {
    let rows = (0..rows).map(|n| format!("{n:07},{n:07}\n"));
    format!("id,name\n{}", rows.collect::<String>()).into_bytes()
}

/// The same content is the same file, wherever it is.
#[tokio::test(start_paused = true)]
async fn r28_a_file_with_other_content_is_refused() {
    let old = rows(100);
    let same = goes_on_with("r28_same", &old, &old).await;
    assert!(same.is_none(), "{same:?}");

    let mut longer = old.clone();
    longer.extend_from_slice(b"0000100,0000100\n");
    let mut changed = vec![("longer".to_string(), longer)];
    // The last digit of the second field, in the first, a middle and the last row.
    for row in [1, 51, 100] {
        let mut new = old.clone();
        new[8 + row * 16 - 2] = b'x';
        changed.push((format!("row {row}"), new));
    }
    for (what, new) in changed {
        let error = goes_on_with("r28_changed", &old, &new).await;
        let error = error.unwrap_or_else(|| panic!("{what}: nobody noticed"));
        assert_eq!(error.kind(), ErrorKind::Changed, "{error:?}");
    }
}

/// Whether a file with 100,000 rows describes itself differently when this row has changed.
async fn is_noticed(row: usize) -> bool {
    let mut content = rows(100_000);
    let old = csv::<Row>(file(&format!("r28_large_{row}_old.csv"), &content));
    content[8 + row * 16 - 2] = b'x';
    let new = csv::<Row>(file(&format!("r28_large_{row}_new.csv"), &content));
    old.describe().await.unwrap() != new.describe().await.unwrap()
}

#[tokio::test]
async fn r28_a_change_at_the_beginning_or_the_end_of_a_large_file_is_noticed() {
    assert!(is_noticed(1).await);
    assert!(is_noticed(100_000).await);
}

/// A file of some GB takes a while. An item whose function has a passing error makes reading begin
/// again, and the file is the same one if its size and its time are. `None` stands for now: a file
/// that was written just now can be written again without getting another time.
#[tokio::test]
async fn r28_a_file_is_read_again_if_its_time_or_its_size_changed() {
    let hour = Duration::from_secs(3600);
    let old = SystemTime::now() - hour;
    let times = [
        (Some(old), Some(old), false),
        (Some(old), Some(old - hour), true),
        (Some(old), None, true),
        (None, None, true),
    ];
    for (first, second, is_read) in times {
        let path = file("r28_time.csv", "id,name\n1,one\n");
        let write = |content: &str, time: Option<SystemTime>| {
            fs::write(&path, content).unwrap();
            if let Some(time) = time {
                let file = File::options().write(true).open(&path).unwrap();
                file.set_modified(time).unwrap();
            }
        };
        write("id,name\n1,one\n", first);
        let source = csv::<Row>(&path);
        let before = source.describe().await.unwrap();
        assert_eq!(source.describe().await.unwrap(), before);
        write("id,name\n1,two\n", second);
        let after = source.describe().await.unwrap();
        assert_eq!(after != before, is_read, "{first:?} {second:?}");
        write("id,name\n1,three\n", second);
        assert_ne!(source.describe().await.unwrap(), before);
    }
}

/// While the first rows are worked on, the file gets another content of the same size.
#[tokio::test(start_paused = true)]
async fn r28_a_file_that_changes_while_it_is_read_is_noticed_at_the_end() {
    let path = file("r28_replaced.csv", "id,name\n1,one\n2,two\n3,six\n");
    let sim = Sim::new(1);
    let a = sim.process("a");
    let end = a.start(async |p: Process| {
        p.job(Job::new("job", "1"), async |cx| {
            let items = cx.step("load").read(csv::<Row>(&path)).chunks(2);
            let items = items.map(async |(id, _)| {
                if id == 1 {
                    fs::write(&path, "id,name\n1,ten\n2,two\n3,six\n")?;
                }
                Ok(id)
            });
            items.write(insert).await?;
            Ok(())
        })
        .await
    });
    assert_eq!(end.await.error().kind(), ErrorKind::Changed);
    assert_eq!(sim.keys("rows"), [1, 2]);
}

/// If nobody notices, half of the rows are from the old file and half of them from the new one.
#[tokio::test]
async fn r28_a_change_in_the_middle_of_a_large_file_is_noticed() {
    assert!(is_noticed(50_000).await);
}

/// Loads what is at this path, and returns the error and the rows. It does so in a thread of its own, because whoever
/// opens a pipe waits until somebody writes to it, and that would hold up the test for ever.
#[cfg(unix)]
fn load_within_a_minute(path: PathBuf) -> (Option<String>, Vec<i64>) {
    let (tell, told) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut runtime = tokio::runtime::Builder::new_current_thread();
        let runtime = runtime.enable_all().start_paused(true).build().unwrap();
        let sim = Sim::new(1);
        let a = sim.process("a");
        let end = runtime.block_on(a.start(async |p| load_file(p, csv(&path)).await));
        let error = (!sim.completed()).then(|| format!("{:?}", end.error()));
        tell.send((error, sim.keys("rows"))).unwrap();
    });
    let end = told.recv_timeout(Duration::from_secs(60));
    end.expect("the job waits for ever")
}

#[cfg(unix)]
fn is_no_file((error, rows): (Option<String>, Vec<i64>), path: &Path) {
    let error = error.expect("this can be read only once");
    for part in [&*path.to_string_lossy(), "write the input to a file"] {
        assert!(error.contains(part), "{error}");
    }
    assert!(rows.is_empty(), "{rows:?}");
}

/// Nobody writes to the first one. The second one has all rows, and the end of them.
#[cfg(unix)]
#[test]
fn r28_a_pipe_is_refused_before_anything_is_read() {
    let path = Path::new(env!("CARGO_TARGET_TMPDIR")).join("r28_pipe");
    let _ = fs::remove_file(&path);
    let made = std::process::Command::new("mkfifo").arg(&path).status();
    assert!(made.unwrap().success());
    let end = load_within_a_minute(path.clone());
    // `tools/sabotage.py` copies the folder it is in, and nobody can copy a pipe.
    fs::remove_file(&path).unwrap();
    is_no_file(end, &path);

    let (reader, mut writer) = std::io::pipe().unwrap();
    writer.write_all(b"id,name\n1,a\n2,b\n").unwrap();
    drop(writer);
    let path = PathBuf::from(format!("/dev/fd/{}", reader.as_raw_fd()));
    is_no_file(load_within_a_minute(path.clone()), &path);
}

/// `import /dev/stdin < orders.csv`. On macOS the file is read to its end for its description, and then there is
/// nothing left. On Linux it is opened once more, and is a file like any other.
#[cfg(unix)]
#[test]
fn r28_a_file_that_goes_on_where_another_one_stopped_is_refused() {
    let file = File::open(file("r28_shared.csv", "id,name\n1,a\n2,b\n")).unwrap();
    let path = PathBuf::from(format!("/dev/fd/{}", file.as_raw_fd()));
    let end = load_within_a_minute(path.clone());
    match cfg!(target_os = "linux") {
        true => assert_eq!(end, (None, vec![1, 2])),
        false => is_no_file(end, &path),
    }
}

/// While the first row is worked on, the file loses its end in the middle of a number, or a digit is added to its
/// last one. Every row is a chunk, so nothing that is read can be taken back at the end.
#[tokio::test(start_paused = true)]
async fn r28_a_row_at_an_end_that_is_somewhere_else_is_not_read() {
    let ids: Vec<i64> = (100_000..103_000).collect();
    let content = ids.iter().map(|id| format!("\n{id}")).collect::<String>();
    let content = format!("id{content}");
    for new in [&content[..content.len() - 3], &format!("{content}7")] {
        let path = file("r28_end.csv", &content);
        let sim = Sim::new(1);
        let a = sim.process("a");
        let end = a.start(async |p: Process| {
            p.job(Job::new("job", "1"), async |cx| {
                let items = cx.step("load").read(csv::<(i64,)>(&path)).chunks(1);
                let items = items.map(async |(id,)| {
                    if id == ids[0] {
                        fs::write(&path, new)?;
                    }
                    Ok(id)
                });
                items.write(insert).await?;
                Ok(())
            })
            .await
        });
        let error = end.await.error();
        assert_eq!(error.kind(), ErrorKind::Changed, "{error:?}");
        let there = sim.keys("rows");
        assert!(ids.starts_with(&there), "{there:?}");
        assert!(there.len() < ids.len());
    }
}

/// What the system says about the size and the time of a file is not always true. So the file is another one
/// for good, once a reader has found another end.
#[tokio::test]
async fn r28_a_file_that_ended_somewhere_else_is_another_one() {
    let old = SystemTime::now() - Duration::from_secs(3600);
    let path = Path::new(env!("CARGO_TARGET_TMPDIR")).join("r28_ended.csv");
    let write = |content: &str| {
        fs::write(&path, content).unwrap();
        let file = File::options().write(true).open(&path).unwrap();
        file.set_modified(old).unwrap();
    };
    let content = "id,name\n1,one\n2,two";
    for (n, other) in ["id,name\n1,one\n2,t", "id,name\n1,one\n2,two\n3,c"]
        .into_iter()
        .enumerate()
    {
        write(content);
        let source = csv::<Row>(&path);
        let first = source.describe().await.unwrap();
        let all = rest(&source, None).await;
        assert_eq!(all.len(), 2);
        // Whoever goes on after the last row begins behind a line end that is not there.
        assert_eq!(rest(&source, Some(&all[1].1)).await, []);
        assert_eq!(source.describe().await.unwrap(), first);

        let after = serde_json::from_str(&all[n].1.to_string()).unwrap();
        let mut reader = source.open(Some(after)).await.unwrap();
        write(other);
        assert!(reader.next().await.unwrap().is_none());
        write(content);
        assert_ne!(source.describe().await.unwrap(), first);
    }
}
