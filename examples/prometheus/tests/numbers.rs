//! Needs PostgreSQL and a Pushgateway: `docker compose up -d --wait postgres pushgateway`. Other addresses go into `BATCHWRIGHT_PG` and
//! `PUSHGATEWAY`.

use kit::{Db, new_name, run, server, signal};
use std::fmt::Write;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::process::Command;

const ALL: i64 = 400_000;

/// The value of a metric with these labels. The Pushgateway sorts them, and adds some of its own.
fn value(text: &str, name: &str, labels: &[&str]) -> f64 {
    let mut lines = text
        .lines()
        .filter(|line| line.split('{').next() == Some(name));
    let line = lines.find(|line| labels.iter().all(|label| line.contains(label)));
    let value = line.and_then(|line| line.rsplit(' ').next()?.parse().ok());
    value.unwrap_or_else(|| panic!("no {name} {labels:?} in {text}"))
}

/// What the run that was completed last has read, written, set aside and left in doubt.
fn completed(text: &str) -> [i64; 4] {
    ["read", "written", "rejected", "in_doubt"].map(|became| {
        let became = format!("became=\"{became}\"");
        value(text, "batch_last_completed_items", &[&became]) as i64
    })
}

/// What the last start has written.
fn written(text: &str) -> i64 {
    value(text, "batch_items_total", &["became=\"written\""]) as i64
}

#[tokio::test(flavor = "multi_thread")]
async fn the_numbers_are_there_after_the_job() {
    let db = Db::new(include_str!("../tables.sql")).await;
    let folder = std::env::temp_dir();
    let [orders, late, metrics] = ["orders", "late", "metrics"].map(|name| {
        let path = folder.join(new_name(name));
        path.to_str().unwrap().to_string()
    });
    let mut text = "id,customer,amount\n".to_string();
    for id in 0..ALL {
        let amount = if id % 80_000 == 7 { "a lot" } else { "7" };
        writeln!(text, "{id},C{},{amount}", id % 99).unwrap();
    }
    std::fs::write(&orders, text).unwrap();
    let gateway = server("PUSHGATEWAY", "http://127.0.0.1:9091");
    let load = |file: &str, key: &str| {
        let mut program = Command::new(env!("CARGO_BIN_EXE_watch-prometheus"));
        program
            .args([file, key])
            .env("DATABASE_URL", &db.url)
            .env("METRICS_FILE", &metrics)
            .env("PUSHGATEWAY", &gateway);
        program
    };
    // What is in both places after a start.
    let told = async || {
        let pushed = reqwest::get(format!("{gateway}/metrics")).await.unwrap();
        let both = [
            std::fs::read_to_string(&metrics).unwrap(),
            pushed.text().await.unwrap(),
        ];
        // The key of a run is no label, or each night would make new time series.
        assert!(both.iter().all(|text| !text.contains("night")), "{both:?}");
        both
    };
    // Without a completed run there is no time of one, and the alarm asks for that as well.
    run(&mut load(&late, "night 1")).await.with(1);
    for text in told().await {
        assert!(!text.contains("batch_last_completed"), "{text}");
    }

    let there = async || db.number("select count(*) from orders").await;
    signal("KILL", &mut load(&orders, "night 2"), async || {
        there().await > 0
    })
    .await;
    let before = there().await;
    assert!(before < ALL - 5, "that was too late");
    run(&mut load(&orders, "night 2")).await.with(0);
    assert_eq!(there().await, ALL - 5);
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    for text in told().await {
        assert_eq!(completed(&text), [ALL, ALL - 5, 5, 0]);
        let at = value(&text, "batch_last_completed_timestamp_seconds", &[]);
        assert!((now.as_secs_f64() - at).abs() < 60.0, "{text}");
        // This start has only done the rest.
        assert_eq!(written(&text), ALL - 5 - before);
    }

    // One that fails still has to say when the last good one was.
    run(&mut load("no such file", "night 3")).await.with(1);
    for text in told().await {
        assert_eq!(completed(&text), [ALL, ALL - 5, 5, 0]);
        assert_eq!(written(&text), 0);
    }

    // The first run has begun before the others, and is completed after them.
    std::fs::write(&late, "id,customer,amount\n-1,Kim,7\n").unwrap();
    run(&mut load(&late, "night 1")).await.with(0);
    for text in told().await {
        assert_eq!(completed(&text), [1, 1, 0, 0]);
    }
    for path in [orders, late, metrics] {
        std::fs::remove_file(path).unwrap();
    }
    db.remove().await;
}
