//! Needs PostgreSQL and a Pushgateway: `docker compose up -d --wait postgres pushgateway`. Other addresses go into `BATCHWRIGHT_PG` and
//! `PUSHGATEWAY`.

use kit::{Db, new_name, run, server, signal};
use std::fmt::Write;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::process::Command;

const ALL: i64 = 400_000;

/// The value of a metric. `labels` is what stands between its braces, in the order of their names.
fn value(text: &str, name: &str, labels: &str) -> Option<f64> {
    let line = text
        .lines()
        .find_map(|line| line.strip_prefix(&format!("{name}{{{labels}}} ")));
    Some(line?.parse().unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn the_numbers_are_there_after_the_job() {
    let db = Db::new(include_str!("../tables.sql")).await;
    let mut orders = "id,customer,amount\n".to_string();
    for id in 0..ALL {
        let amount = if id % 80_000 == 7 { "a lot" } else { "7" };
        writeln!(orders, "{id},C{},{amount}", id % 99).unwrap();
    }
    let folder = std::env::temp_dir();
    let (file, metrics) = (
        folder.join(new_name("orders")),
        folder.join(new_name("metrics")),
    );
    std::fs::write(&file, orders).unwrap();
    let gateway = server("PUSHGATEWAY", "http://127.0.0.1:9091");
    let load = |file: &str, key: &str| {
        let mut program = Command::new(env!("CARGO_BIN_EXE_watch-prometheus"));
        program.args([file, key]).env("DATABASE_URL", &db.url);
        program
            .env("METRICS_FILE", &metrics)
            .env("PUSHGATEWAY", &gateway);
        program
    };
    let path = file.to_str().unwrap();
    let there = async || db.number("select count(*) from orders").await;
    signal("KILL", &mut load(path, "1"), async || there().await > 0).await;
    let before = there().await;
    assert!(before < ALL - 5, "that was too late");
    assert!(!metrics.exists());

    run(&mut load(path, "1")).await.with(0);
    assert_eq!(there().await, ALL - 5);
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    // A start that fails has to say when the last good one was.
    for (path, code) in [(path, 0), ("no such file", 1)] {
        if code == 1 {
            run(&mut load(path, "2")).await.with(code);
        }
        let pushed = reqwest::get(format!("{gateway}/metrics"))
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        let in_file = std::fs::read_to_string(&metrics).unwrap();
        // The Pushgateway adds the group, and sorts the labels.
        let group = "instance=\"\",job=\"load-orders\"";
        for (text, group) in [(&in_file, ""), (&pushed, group)] {
            let labels = |rest: &str| {
                let mut all = format!("batch=\"load-orders\"{rest},{group}");
                all.truncate(all.trim_end_matches(',').len());
                all
            };
            let at =
                value(text, "batch_last_completed_timestamp_seconds", &labels("")).expect(text);
            assert!(
                now.as_secs_f64() - at < Duration::from_secs(60).as_secs_f64(),
                "{text}"
            );
            for (became, items) in [
                ("read", ALL),
                ("written", ALL - 5),
                ("rejected", 5),
                ("in_doubt", 0),
            ] {
                let labels = labels(&format!(",became=\"{became}\""));
                assert_eq!(
                    value(text, "batch_last_completed_items", &labels),
                    Some(items as f64),
                    "{text}"
                );
            }
        }
        // What this start itself has done: the second one the rest, and the one that has failed nothing.
        let written = if code == 0 { ALL - 5 - before } else { 0 };
        let labels = "batch=\"load-orders\",became=\"written\",step=\"load\"";
        let items = value(&in_file, "batch_items_total", labels);
        assert_eq!(items, Some(written as f64), "{in_file}");
    }
    std::fs::remove_file(file).unwrap();
    std::fs::remove_file(metrics).unwrap();
    db.remove().await;
}
