//! Needs PostgreSQL: `docker compose up -d --wait postgres`. Another address goes into `BATCHWRIGHT_PG`.

use flate2::read::MultiGzDecoder;
use kit::{Db, new_name, run, signal};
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

    /// What is in the folder.
    fn names(&self) -> Vec<String> {
        let names = fs::read_dir(&self.folder).unwrap();
        let names = names.map(|it| it.unwrap().file_name().into_string().unwrap());
        let mut names: Vec<_> = names.collect();
        names.sort();
        names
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
async fn the_file_arrives_whole_whenever_the_process_is_killed() {
    let scene = Scene::new().await;
    let orders = "insert into orders select id, '2027-01-01', 'C' || id % 99, id % 1000 from generate_series(1, 400000) as id";
    scene.db.run(orders).await;
    // In the middle of the pieces.
    let some = async || scene.names().iter().any(|name| name.starts_with("orders"));
    signal("KILL", &mut scene.export(DAY), some).await;
    assert!(scene.names().len() < 16, "that was too late");

    // The file has arrived, and nobody has heard of it.
    let arrived = scene.arrived(DAY);
    signal("KILL", &mut scene.export(DAY), async || arrived.exists()).await;
    let since = fs::metadata(&arrived).unwrap().modified().unwrap();
    run(&mut scene.export(DAY)).await.with(0);

    let mut expected = "id,customer,amount\n".to_string();
    for id in 1..=ALL {
        writeln!(expected, "{id},C{},{}", id % 99, id % 1000).unwrap();
    }
    assert!(unpacked(&arrived) == expected, "it is another one");
    assert_eq!(fs::metadata(&arrived).unwrap().modified().unwrap(), since);
    // The pieces are gone, and so is what the processes that were killed have left.
    assert_eq!(scene.names(), ["archive", "orders-2027-01-01.csv.gz"]);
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
