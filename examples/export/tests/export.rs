//! Needs PostgreSQL: `docker compose up -d --wait postgres`. Another address goes into `BATCHWRIGHT_PG`.

/// The program is no crate that a test could use, so this takes the file with its job.
#[path = "../src/export.rs"]
mod export;

use batchwright::testing::at_every_crash;
use batchwright::{Job, postgres::Pg};
use flate2::read::MultiGzDecoder;
use kit::{Db, new_name, run, signal};
use std::ffi::OsString;
use std::fmt::Write;
use std::fs::{self, File};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};

const ALL: i64 = 400_000;
const DAY: &str = "2027-01-01";

struct Scene {
    db: Db,
    folder: PathBuf,
    /// Where the files arrive.
    archive: PathBuf,
    address: String,
    _archive: Child,
}

impl Scene {
    async fn new() -> Scene {
        let db = Db::new(include_str!("../tables.sql")).await;
        let folder = std::env::temp_dir().join(new_name("export"));
        let archive = folder.join("archive");
        fs::create_dir(&folder).unwrap();
        let mut program = Command::new(env!("CARGO_BIN_EXE_archive"));
        let program = program.arg(&archive).arg("127.0.0.1:0");
        let program = program.stdout(Stdio::piped()).kill_on_drop(true).spawn();
        let mut program = program.unwrap();
        let mut says = BufReader::new(program.stdout.take().unwrap()).lines();
        let says = says.next_line().await.unwrap().unwrap();
        Scene {
            db,
            folder,
            archive,
            address: format!("http://{}", says.strip_prefix("listens on ").unwrap()),
            _archive: program,
        }
    }

    fn export(&self, day: &str) -> Command {
        let mut program = Command::new(env!("CARGO_BIN_EXE_export-file"));
        program
            .arg(day)
            .arg(&self.folder)
            .env("DATABASE_URL", &self.db.url)
            .env("ARCHIVE", &self.address);
        program
    }

    fn arrived(&self, day: &str) -> PathBuf {
        self.archive.join(format!("orders-{day}.csv.gz"))
    }

    /// The pieces that are in the folder. They have a number in their name, and the whole file has none.
    fn pieces(&self) -> Vec<OsString> {
        let names = fs::read_dir(&self.folder).unwrap();
        let names = names.map(|it| it.unwrap().file_name());
        let pieces = names.filter(|name| {
            let name = name.to_string_lossy();
            name.starts_with("orders") && name.split('.').count() == 4
        });
        pieces.collect()
    }

    async fn end(self) {
        fs::remove_dir_all(&self.folder).unwrap();
        self.db.remove().await;
    }
}

fn unpacked(path: &Path) -> String {
    let (mut file, mut text) = (
        MultiGzDecoder::new(File::open(path).unwrap()),
        String::new(),
    );
    file.read_to_string(&mut text).unwrap();
    text
}

#[tokio::test(flavor = "multi_thread")]
async fn a_killed_run_goes_on_and_the_file_has_every_order_once() {
    let scene = Scene::new().await;
    let orders = "insert into orders select id, '2027-01-01', 'C' || id % 99, id % 1000 from generate_series(1, 400000) as id";
    scene.db.run(orders).await;
    // Some of the 16 pieces are whole.
    let some = async || !scene.pieces().is_empty();
    signal("KILL", &mut scene.export(DAY), some).await;
    assert!(scene.pieces().len() < 16, "that was too late");
    run(&mut scene.export(DAY)).await.with(0);

    let mut expected = "id,customer,amount\n".to_string();
    for id in 1..=ALL {
        writeln!(expected, "{id},C{},{}", id % 99, id % 1000).unwrap();
    }
    let arrived = unpacked(&scene.arrived(DAY));
    assert!(arrived == expected, "it is another one");
    assert_eq!(scene.pieces(), [OsString::new(); 0]);
    scene.end().await;
}

/// No kill from outside hits the moment at which the file has arrived and nobody has noted it. This comes to all of them.
#[tokio::test(flavor = "multi_thread")]
async fn the_file_arrives_once_wherever_the_process_dies() {
    let scene = Scene::new().await;
    let orders =
        "insert into orders select id, '2027-01-01', 'Kim', id from generate_series(1, 3) as id";
    scene.db.run(orders).await;
    let store = Pg::connect(&scene.db.url).await.unwrap();
    store.prepare().await.unwrap();
    let arrived = scene.arrived(DAY);
    let crashes = at_every_crash(async |crash| {
        let (folder, to) = (&scene.folder, &scene.address);
        let program = async || {
            let job = Job::new("export", crash.number());
            let export = async |cx| export::export(cx, &store, DAY, folder, to).await;
            job.run(&store, export).await
        };
        let _ = crash.run(program).await?;
        let expected = "id,customer,amount\n1,Kim,1\n2,Kim,2\n3,Kim,3\n";
        assert_eq!(unpacked(&arrived), expected);
        assert_eq!(scene.pieces(), [OsString::new(); 0]);
        Ok(fs::remove_file(&arrived)?)
    });
    println!("{} crashes", crashes.await);
    scene.end().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn nothing_takes_the_place_of_a_file_of_somebody_else() {
    let scene = Scene::new().await;
    // The archive has this one, and its answer says something else. So it is sent once more, and is there already.
    run(&mut scene.export(DAY)).await.with(0);
    assert_eq!(unpacked(&scene.arrived(DAY)), "id,customer,amount\n");

    let (day, other) = ("2027-01-02", "this is not from here");
    fs::write(scene.arrived(day), other).unwrap();
    let text = run(&mut scene.export(day)).await.with(1);
    assert!(text.contains("it is not from here"), "{text}");
    assert_eq!(fs::read_to_string(scene.arrived(day)).unwrap(), other);
    scene.end().await;
}
