//! A list as a source: R26 and R28 of docs/rules.md.

use batchwright::{Cx, Error, ErrorKind, Job, Reader, Report, Result, Source, list};
use batchwright_testkit::explore::{Case, Explorer};
use batchwright_testkit::process::{Fault, Process};
use batchwright_testkit::sim::{Sim, SimTx};
use serde::Serialize;
use serde_json::json;
use std::collections::{BTreeMap, HashMap};

/// The positions are stored, so they keep this form.
#[tokio::test]
async fn r26_the_position_of_an_item_is_its_number() {
    let countries = list("countries", vec!["de", "fr", "kr"]);
    for after in [None, Some(0), Some(1), Some(2), Some(7), Some(u64::MAX)] {
        let mut reader = countries.open(after).await.unwrap();
        let mut read = vec![];
        while let Some((item, position)) = reader.next().await.unwrap() {
            read.push((item.unwrap(), json!(position).to_string()));
        }
        let all = [("de", "0"), ("fr", "1"), ("kr", "2")];
        let first = after.map_or(0, |after| after.saturating_add(1)).min(3) as usize;
        let expected = all[first..].iter();
        let expected: Vec<_> = expected.map(|(item, at)| (*item, at.to_string())).collect();
        assert_eq!(read, expected, "after {after:?}");
        // It stays at its end.
        assert!(reader.next().await.unwrap().is_none());
    }
}

#[test]
fn r26_the_items_of_a_list_are_read_once_each_whatever_happens() {
    let program = async |p: Process| {
        p.job(Job::new("job", "1"), async |cx: Cx<SimTx>| {
            let numbers = cx.step("load").read(list("numbers", vec![7, 3, 9, 1, 5]));
            let write = async |tx: &mut SimTx, numbers: &[i64]| {
                for n in numbers {
                    tx.insert("rows", *n, "").await?;
                }
                Ok(())
            };
            numbers.chunks(2).write(write).await?;
            Ok(())
        })
        .await
    };
    let explorer = Explorer::new(program, |sim: &Sim, _: &Case| {
        assert_eq!(sim.keys("rows"), [7, 3, 9, 1, 5]);
        assert_eq!(sim.parts()[0].position, Some(json!(4)));
    });
    explorer.pairs(200).run();
}

async fn description<T: Clone + Serialize + Send + Sync>(name: &str, items: Vec<T>) -> String {
    let list = list(name, items);
    let first = list.describe().await.unwrap();
    assert_eq!(list.clone().describe().await.unwrap(), first);
    first["list"]["fingerprint"].as_str().unwrap().to_owned()
}

/// This is stored, so it is the same in every version.
#[tokio::test]
async fn r28_a_list_says_its_name_its_length_and_a_fingerprint() {
    let countries = list("countries", vec!["de", "fr", "kr"]);
    let said =
        json!({ "list": { "name": "countries", "items": 3, "fingerprint": "82e6ce8932e9c5f8" } });
    assert_eq!(countries.describe().await.unwrap(), said);
    assert!(countries.settings().is_null());
}

/// The same letters in other items, and the same items in another order.
#[tokio::test]
async fn r28_every_other_list_has_another_fingerprint() {
    let lists = [
        vec![],
        vec![""],
        vec!["", ""],
        vec!["ab", "c"],
        vec!["a", "bc"],
        vec!["abc"],
        vec!["c", "ab"],
        vec!["ab", "c", ""],
        vec!["ab\0", "c"],
    ];
    let mut seen = BTreeMap::new();
    for list in lists {
        let fingerprint = description("list", list.clone()).await;
        assert_eq!(seen.insert(fingerprint, list.clone()), None, "{list:?}");
    }
    // The fingerprint takes eight digits at once.
    let one = description("list", vec![12_345_678_u64, 1_234_567_812_345_678]);
    let other = description("list", vec![1_234_567_812_345_678_u64, 12_345_678]);
    assert_ne!(one.await, other.await);
}

/// A `HashMap` has another order in every process, and here each of them has one of its own.
#[tokio::test]
async fn r28_the_order_of_fields_makes_no_other_list() {
    let fields = || (0..20).map(|n| (format!("field {n}"), n));
    let first = description("list", vec![fields().collect::<HashMap<_, _>>()]).await;
    for _ in 0..5 {
        let again = description("list", vec![fields().rev().collect::<HashMap<_, _>>()]).await;
        assert_eq!(again, first);
    }
}

async fn load(p: Process, name: &str, items: Vec<i64>) -> Result<Report<()>, Error> {
    p.job(Job::new("job", "1"), async |cx| {
        let items = cx.step("load").read(list(name, items)).chunks(2);
        let write = async |tx: &mut SimTx, items: &[i64]| {
            for n in items {
                tx.insert("rows", *n, "").await?;
            }
            Ok(())
        };
        items.write(write).await?;
        Ok(())
    })
    .await
}

#[tokio::test(start_paused = true)]
async fn r28_a_run_is_not_carried_on_with_another_list() {
    let sim = Sim::new(1);
    let first = vec![1, 2, 3, 4, 5];
    let a = sim.process("a").on("commit", 1, Fault::DieAfter);
    let died = a.start(async |p| load(p, "numbers", first.clone()).await);
    assert!(died.await.died());
    for (name, items) in [
        ("ids", first.clone()),
        ("numbers", vec![1, 2, 3, 5, 4]),
        ("numbers", vec![1, 2, 3, 4, 5, 6]),
        ("numbers", vec![1, 2, 3]),
    ] {
        let b = sim.process("b");
        let end = b.start(async |p| load(p, name, items).await).await;
        assert_eq!(end.error().kind(), ErrorKind::Changed);
        assert_eq!(sim.keys("rows"), [1, 2]);
    }
    let c = sim.process("c");
    let end = c.start(async |p| load(p, "numbers", first).await).await;
    end.completed();
    assert_eq!(sim.keys("rows"), [1, 2, 3, 4, 5]);
}

/// Nobody could tell it from another one.
#[tokio::test(start_paused = true)]
async fn r28_a_list_without_a_fingerprint_is_refused() {
    let items = vec![BTreeMap::new(), BTreeMap::from([((1, 2), 3)])];
    let sim = Sim::new(1);
    let a = sim.process("a");
    let end = a.start(async |p: Process| {
        p.job(Job::new("job", "1"), async |cx| {
            let items = cx.step("load").read(list("maps", items));
            items.write(async |_, _| Ok(())).await?;
            Ok(())
        })
        .await
    });
    let error = end.await.error();
    let text = format!("{error:?}");
    assert_eq!(error.kind(), ErrorKind::Misuse, "{text}");
    for part in ["`load`", "`maps`", "item 1", "JSON"] {
        assert!(text.contains(part), "{text}");
    }
}

#[tokio::test(start_paused = true)]
async fn r26_a_list_without_items_is_read_to_its_end() {
    let sim = Sim::new(1);
    let a = sim.process("a");
    a.start(async |p| load(p, "nothing", vec![]).await)
        .await
        .completed();
    assert!(sim.parts()[0].done);
}
