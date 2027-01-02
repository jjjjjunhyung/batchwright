//! Needs PostgreSQL: `docker compose up -d --wait postgres`. Another address goes into `BATCHWRIGHT_PG`.

use apache_avro::{Codec, DeflateSettings, Schema, Writer};
use kit::{Db, new_name, run, signal};
use serde::Serialize;
use std::path::{Path, PathBuf};
use tokio::process::Command;

const SCHEMA: &str = include_str!("../orders.avsc");
const ALL: i64 = 400_000;

#[derive(Serialize)]
struct Order<A> {
    id: i64,
    customer: String,
    amount: A,
}

fn orders(number: i64, schema: &str, amount: impl Clone + Serialize) -> Vec<u8> {
    let schema = Schema::parse_str(schema).unwrap();
    let codec = Codec::Deflate(DeflateSettings::default());
    let mut file = Writer::with_codec(&schema, vec![], codec).unwrap();
    for id in 0..number {
        let customer = format!("C{}", id % 99);
        file.append_ser(Order {
            id,
            customer,
            amount: amount.clone(),
        })
        .unwrap();
    }
    file.into_inner().unwrap()
}

fn file(bytes: &[u8]) -> PathBuf {
    let path = std::env::temp_dir().join(new_name("orders"));
    std::fs::write(&path, bytes).unwrap();
    path
}

fn load(db: &Db, file: &Path, key: &str) -> Command {
    let mut program = Command::new(env!("CARGO_BIN_EXE_avro-file"));
    program.arg(file).arg(key).env("DATABASE_URL", &db.url);
    program
}

#[tokio::test(flavor = "multi_thread")]
async fn a_killed_run_goes_on_in_the_middle_of_the_file() {
    let db = Db::new(include_str!("../tables.sql")).await;
    let bytes = orders(ALL, SCHEMA, 7_i64);
    let path = file(&bytes);
    let there = async || db.number("select count(*) from orders").await;
    signal("KILL", &mut load(&db, &path, "1"), async || {
        there().await > 0
    })
    .await;
    let before = there().await;
    assert!(before < ALL, "that was too late");

    // Another file under the same name. A copy is the same one.
    let (other, copy) = (file(&orders(ALL, SCHEMA, 8_i64)), file(&bytes));
    let refused = run(&mut load(&db, &other, "1")).await.with(78);
    assert!(refused.contains("and now the source is"), "{refused}");
    assert_eq!(there().await, before);
    run(&mut load(&db, &copy, "1")).await.with(0);
    assert_eq!(there().await, ALL);
    assert_eq!(
        db.number("select sum(amount)::bigint from orders").await,
        7 * ALL
    );

    // Somebody writes the amounts as texts now, and the schema in the file says so.
    let texts = SCHEMA.replace(
        "\"amount\", \"type\": \"long\"",
        "\"amount\", \"type\": \"string\"",
    );
    let texts = file(&orders(3, &texts, "a lot"));
    run(&mut load(&db, &texts, "2")).await.with(0);
    let set_aside =
        "select count(*) from batchwright_reject where item like '%\"amount\":\"a lot\"%'";
    assert_eq!((db.number(set_aside).await, there().await), (3, ALL));
    for path in [path, other, copy, texts] {
        std::fs::remove_file(path).unwrap();
    }
    db.remove().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_was_cut_off_does_not_complete_the_run() {
    let db = Db::new(include_str!("../tables.sql")).await;
    let bytes = orders(ALL, SCHEMA, 7_i64);
    let path = file(&bytes[..bytes.len() - 20]);
    for _ in 0..2 {
        run(&mut load(&db, &path, "1")).await.with(1);
    }
    assert_eq!(
        db.number("select count(*) from batchwright_run where state = 'completed'")
            .await,
        0
    );
    std::fs::remove_file(path).unwrap();
    db.remove().await;
}
