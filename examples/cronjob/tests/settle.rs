//! Needs PostgreSQL: `docker compose up -d --wait postgres`. Another address goes into `BATCHWRIGHT_PG`.

/// The program is no crate that a test could use, so this takes the file with its job.
#[path = "../src/settle.rs"]
mod settle;

use batchwright::testing::at_every_crash;
use batchwright::{Job, postgres::Pg};
use kit::{Db, new_name, run, signal};
use serde_json::Value;
use std::fmt::Write;
use std::path::PathBuf;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};

const CUSTOMERS: i64 = 2_000;

struct Scene {
    db: Db,
    /// The address for the job, which has few rights.
    url: String,
    days: Vec<String>,
    folder: PathBuf,
    service: String,
    _service: Child,
    /// It is asked every few milliseconds, and a connection for each question would be too many.
    client: reqwest::Client,
}

impl Scene {
    async fn new() -> Scene {
        let db = Db::new("").await;
        let url = db.url_for("settle").await;
        let mut program = Command::new(env!("CARGO_BIN_EXE_service"));
        program
            .arg("127.0.0.1:0")
            .stdout(std::process::Stdio::piped())
            .kill_on_drop(true);
        let mut service = program.spawn().unwrap();
        let mut says = BufReader::new(service.stdout.take().unwrap()).lines();
        let says = says.next_line().await.unwrap().unwrap();
        let service_address = format!("http://{}", says.strip_prefix("listens on ").unwrap());

        let days = "select ((now() at time zone 'UTC')::date - back)::text from unnest(array[2, 1]) as back";
        let days: Vec<String> = sqlx::query_scalar(days).fetch_all(&db.pool).await.unwrap();
        let folder = std::env::temp_dir().join(new_name("orders"));
        std::fs::create_dir(&folder).unwrap();
        for day in &days {
            let mut text = "id,customer,amount\n".to_string();
            for id in 0..CUSTOMERS * 5 {
                writeln!(text, "{id},C{},{}", id % CUSTOMERS, id).unwrap();
            }
            writeln!(text, "{},C1,a lot", CUSTOMERS * 5).unwrap();
            std::fs::write(folder.join(format!("orders-{day}.csv")), text).unwrap();
        }
        let scene = Scene {
            db,
            url,
            days,
            folder,
            service: service_address,
            _service: service,
            client: reqwest::Client::new(),
        };
        let mut prepare = scene.settle();
        prepare.arg("prepare").env("DATABASE_URL", &scene.db.url);
        // Once more, as with each new version.
        run(&mut prepare).await.with(0);
        run(&mut prepare).await.with(0);
        scene
    }

    fn settle(&self) -> Command {
        let mut program = Command::new(env!("CARGO_BIN_EXE_settle"));
        program
            .env("DATABASE_URL", &self.url)
            .env("FIRST_DAY", &self.days[0])
            .env("ORDERS", &self.folder);
        program.env("SERVICE", format!("{}/invoices", self.service));
        program
    }

    /// What the service has taken.
    async fn taken(&self) -> Value {
        let answer = self.client.get(&self.service).send().await.unwrap();
        answer.json().await.unwrap()
    }

    async fn is_sending(&self, more: u64) -> bool {
        self.taken().await["calls"].as_u64().unwrap() > more
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn every_invoice_counts_once_whatever_happens() {
    let scene = Scene::new().await;
    let db = &scene.db;
    signal("KILL", &mut scene.settle(), async || {
        scene.is_sending(100).await
    })
    .await;
    let noted = async || {
        db.number("select count(*) from invoice where receipt is not null")
            .await
    };
    assert!(noted().await < CUSTOMERS, "that was too late");

    // A pod that is moved gets a signal, and the next one goes on at once. This one is in the second day.
    let more = CUSTOMERS as u64 + 150;
    signal("TERM", &mut scene.settle(), async || {
        scene.is_sending(more).await
    })
    .await
    .with(75);
    assert!(
        (CUSTOMERS..2 * CUSTOMERS).contains(&noted().await),
        "that was at the wrong time"
    );
    run(&mut scene.settle()).await.with(0);

    let taken = scene.taken().await;
    let amounts = taken["amounts"].as_object().unwrap();
    assert_eq!(amounts.len() as i64, 2 * CUSTOMERS);
    for (key, amount) in amounts {
        let (day, customer) = key.split_once("/C").unwrap();
        assert!(scene.days.iter().any(|it| it == day), "{key}");
        let expected = 10 * CUSTOMERS + 5 * customer.parse::<i64>().unwrap();
        assert_eq!(amount.as_i64(), Some(expected), "{key}");
    }
    // More calls than invoices: some were refused, and some had no answer. The key tells the service which ones it has.
    assert!(taken["calls"].as_i64().unwrap() > 2 * CUSTOMERS);
    let wrong = "select count(*) from invoice where receipt is distinct from 'receipt of ' || day || '/' || customer";
    assert_eq!(db.number(wrong).await, 0);
    assert_eq!(
        db.number("select count(*) from batchwright_reject where item like '%a lot%'")
            .await,
        2
    );

    // There is nothing left to do.
    run(&mut scene.settle()).await.with(0);
    assert_eq!(scene.taken().await["calls"], taken["calls"]);
    std::fs::remove_dir_all(&scene.folder).unwrap();
    scene.db.remove().await;
}

/// No kill from outside hits the moment at which the service has an invoice and nobody has noted it. This comes to all of them.
#[tokio::test(flavor = "multi_thread")]
async fn every_invoice_arrives_once_wherever_the_process_dies() {
    let scene = Scene::new().await;
    let store = Pg::connect(&scene.db.url).await.unwrap();
    let settings = settle::Settings {
        folder: scene.folder.to_str().unwrap().into(),
        service: format!("{}/invoices", scene.service),
    };
    let crashes = at_every_crash(async |crash| {
        // Another day each time.
        let day = "select (date '2000-01-01' + $1::int)::text";
        let day = sqlx::query_scalar(day).bind(crash.number() as i32);
        let day: String = day.fetch_one(store.pool()).await?;
        let orders = "id,customer,amount\n1,Kim,5\n2,Lee,7\n3,Kim,6\n4,Kim,a lot\n";
        std::fs::write(scene.folder.join(format!("orders-{day}.csv")), orders)?;
        let program = async || {
            let settle = async |cx| settle::settle(cx, &store, &day, &settings).await;
            Job::new("settle", &day).run(&store, settle).await
        };
        let report = crash.run(program).await?;
        assert_eq!((report.counts.rejected, report.counts.in_doubt), (1, 0));

        let taken = &scene.taken().await["amounts"];
        for (customer, amount) in [("Kim", 11), ("Lee", 7)] {
            let key = format!("{day}/{customer}");
            assert_eq!(taken[&key], amount, "{key}");
            let noted = format!(
                "select count(*) from invoice where day = '{day}' and receipt = 'receipt of {key}'"
            );
            assert_eq!(scene.db.number(&noted).await, 1, "{key}");
        }
        Ok(())
    });
    println!("{} crashes", crashes.await);
    std::fs::remove_dir_all(&scene.folder).unwrap();
    scene.db.remove().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_night_without_a_file_is_made_up_for() {
    let scene = Scene::new().await;
    let file = scene.folder.join(format!("orders-{}.csv", scene.days[0]));
    let late = file.with_extension("late");
    std::fs::rename(&file, &late).unwrap();
    // The first day has no file. The second one does not wait for it.
    run(&mut scene.settle()).await.with(1);
    let amounts = async || scene.taken().await["amounts"].as_object().unwrap().clone();
    let first = amounts().await;
    assert_eq!(first.len() as i64, CUSTOMERS);
    assert!(first.keys().all(|key| key.starts_with(&scene.days[1])));

    // What somebody sees in the morning, and what an alarm gets. Both have no more rights than the job.
    let batch = async |command: &[&str]| run(scene.settle().arg("batch").args(command)).await;
    let text = batch(&["show", "settle", &scene.days[0]]).await.with(0);
    assert!(text.contains("No such file"), "{text}");
    batch(&["check", "--late", "settle=26h"]).await.with(0);
    let check = "check --late settle=26h --idle 0s --unclean --since 1d";
    let text = batch(&Vec::from_iter(check.split(' '))).await.with(2);
    // Nobody works on the first day, and the second one is settled without one order.
    assert!(scene.days.iter().all(|day| text.contains(day)), "{text}");

    // A day that somebody has given up stays as it is, until somebody wants it again.
    let day = &*scene.days[0];
    batch(&["abandon", "settle", day, "--yes"]).await.with(0);
    run(&mut scene.settle()).await.with(0);
    batch(&["again", "settle", day, "--yes"]).await.with(0);

    // A file without orders is a mistake, and the next night takes the right one.
    std::fs::write(&file, "id,customer,amount\n").unwrap();
    run(&mut scene.settle()).await.with(1);
    std::fs::rename(&late, &file).unwrap();
    run(&mut scene.settle()).await.with(0);
    assert_eq!(amounts().await.len() as i64, 2 * CUSTOMERS);

    // Without tables somebody has to look at it first.
    scene.db.run("drop table batchwright_version").await;
    run(&mut scene.settle()).await.with(78);
    std::fs::remove_dir_all(&scene.folder).unwrap();
    scene.db.remove().await;
}
