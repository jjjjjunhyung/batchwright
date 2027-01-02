//! Needs PostgreSQL: `docker compose up -d --wait postgres`. Another address goes into `BATCHWRIGHT_PG`.

use kit::{Db, new_name, run, signal};
use std::fmt::Write;
use std::path::{Path, PathBuf};
use tokio::process::Command;

const ALL: i64 = 400_000;

fn orders(amount: impl Fn(i64) -> String) -> String {
    let mut text = "<?xml version=\"1.0\"?>\n<orders>\n".to_string();
    for id in 0..ALL {
        let (customer, amount) = (id % 99, amount(id));
        writeln!(
            text,
            "<order id=\"{id}\"><customer>C{customer}</customer><amount>{amount}</amount></order>"
        )
        .unwrap();
    }
    text + "</orders>\n"
}

fn file(text: &str) -> PathBuf {
    let path = std::env::temp_dir().join(new_name("orders"));
    std::fs::write(&path, text).unwrap();
    path
}

fn load(db: &Db, file: &Path, key: &str) -> Command {
    let mut program = Command::new(env!("CARGO_BIN_EXE_xml-file"));
    program.arg(file).arg(key).env("DATABASE_URL", &db.url);
    program
}

#[tokio::test(flavor = "multi_thread")]
async fn a_killed_run_goes_on_in_the_middle_of_the_file() {
    let db = Db::new(include_str!("../tables.sql")).await;
    let text = orders(|id| {
        if id == ALL / 2 {
            "a lot".into()
        } else {
            "7".into()
        }
    });
    let orders = file(&text);
    let there = async || db.number("select count(*) from orders").await;
    signal("KILL", &mut load(&db, &orders, "1"), async || {
        there().await > 0
    })
    .await;
    let before = there().await;
    assert!(before < ALL - 1, "that was too late");

    // Another file under the same name. A copy is the same one.
    let (other, copy) = (file(&text.replace(">7<", ">8<")), file(&text));
    let refused = run(&mut load(&db, &other, "1")).await.with(78);
    assert!(refused.contains("and now the source is"), "{refused}");
    assert_eq!(there().await, before);
    run(&mut load(&db, &copy, "1")).await.with(0);
    assert_eq!(there().await, ALL - 1);
    assert_eq!(
        db.number("select sum(amount)::bigint from orders").await,
        7 * (ALL - 1)
    );
    let set_aside = "select count(*) from batchwright_reject where reason like '%a lot%' and item like '<order id=%'";
    assert_eq!(db.number(set_aside).await, 1);
    for path in [orders, other, copy] {
        std::fs::remove_file(path).unwrap();
    }
    db.remove().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_was_cut_off_does_not_complete_the_run() {
    let db = Db::new(include_str!("../tables.sql")).await;
    let text = orders(|_| "7".into());
    // Behind a whole record, where nothing looks wrong but the end, and in the middle of one.
    let end = text.rfind("</orders>").unwrap();
    for (key, end) in [("1", end), ("2", end - 20)] {
        let path = file(&text[..end]);
        for _ in 0..2 {
            let text = run(&mut load(&db, &path, key)).await.with(1);
            assert!(text.contains("cannot read on at byte"), "{text}");
        }
        std::fs::remove_file(path).unwrap();
        db.run("truncate orders").await;
    }
    assert_eq!(
        db.number("select count(*) from batchwright_run where state = 'completed'")
            .await,
        0
    );
    db.remove().await;
}
