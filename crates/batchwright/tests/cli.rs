//! The program `batchwright`, as somebody calls it: the rule R40.
//!
//! `BATCHWRIGHT_PG`, `BATCHWRIGHT_MYSQL`, `BATCHWRIGHT_MARIADB` and `BATCHWRIGHT_MONGODB` are the addresses of servers on which the tests make
//! databases of their own. Without one of them its tests are skipped.

use batchwright::mongodb::Mongo;
use batchwright::mysql::Mysql;
use batchwright::postgres::Pg;
use batchwright::store::Store;
use batchwright::{Cx, Job, list};
use batchwright_testkit::conformance::{new_name, server};
use mongodb::Client;
use serde_json::Value;
use sqlx::postgres::PgConnectOptions;
use sqlx::{AssertSqlSafe, ConnectOptions, Connection, MySqlConnection, PgConnection};
use std::io::{BufRead, BufReader, Read};
use std::process::{Command, Stdio};

/// What the program does with these arguments and this address in the environment.
fn command(address: &str, args: &[&str]) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_batchwright"));
    for (name, _) in std::env::vars().filter(|(name, _)| name.starts_with("PG")) {
        command.env_remove(name);
    }
    command.env_remove("DATABASE_URL").args(args);
    if !address.is_empty() {
        command.env("DATABASE_URL", address);
    }
    command
}

/// The code with which it ends, its output and its errors.
fn said(address: &str, args: &[&str]) -> (i32, String, String) {
    let output = command(address, args)
        .output()
        .expect("it cannot be called");
    let text = |bytes: Vec<u8>| String::from_utf8(bytes).expect("it is UTF-8");
    let code = output.status.code().expect("a signal has ended it");
    (code, text(output.stdout), text(output.stderr))
}

/// A run with the key `1` that is completed and one with the key `2` that has failed. In both an item was set aside.
async fn two_runs(store: &(impl Store + Clone)) {
    for key in 1..=2 {
        let work = async |cx: Cx<_>| {
            let items = cx
                .step("load")
                .read(list("items", vec![1, 2, 3]))
                .max_rejects(1);
            let items = items.map(async |n| match n {
                2 => Err("it is \u{1b}[31mbroken".into()),
                n => Ok(n),
            });
            items.write(async |_, _| Ok(())).await?;
            if key == 2 {
                cx.step("prices")
                    .run(async |_| Err::<(), _>("there is no file".into()))
                    .await?;
            }
            Ok(())
        };
        let ended = Job::new("import", key).run(store, work).await;
        assert_eq!(ended.is_ok(), key == 1, "{ended:?}");
    }
}

/// What every database has to say then.
fn shows_both(address: &str) {
    let (code, out, errors) = said(address, &["runs", "import"]);
    assert_eq!((code, &*errors), (0, ""), "{out}");
    let lines: Vec<_> = out.lines().collect();
    assert!(lines[0].starts_with("import  2  failed "), "{out}");
    assert!(
        lines[1].contains("step `prices` failed: there is no file"),
        "{out}"
    );
    assert!(lines[2].starts_with("import  1  completed "), "{out}");
    let (code, out, errors) = said(address, &["show", "import", "2", "--json"]);
    assert_eq!((code, &*errors), (0, ""), "{out}");
    let run: Value = serde_json::from_str(&out).expect("it is JSON");
    assert_eq!(
        (&run["state"], &run["rejected"]),
        (&"open".into(), &1.into())
    );
    assert_eq!(run["history"][0]["steps"][1]["step"], "prices");
    let (code, out, _) = said(address, &["rejects", "import", "1"]);
    assert!(
        code == 0 && out.contains(r"it is \u{1b}[31mbroken"),
        "{out}"
    );
    let late = ["check", "--late", "import=1h"];
    assert_eq!(
        said(address, &late),
        (0, "all is well\n".into(), String::new())
    );
    let (code, out, _) = said(address, &["check", "--idle", "0s", "--unclean"]);
    let problems: Vec<_> = out
        .lines()
        .filter_map(|line| line.split_once(','))
        .map(|(line, _)| line)
        .collect();
    assert_eq!(
        (code, problems),
        (
            2,
            vec!["idle: nobody works on import 2", "unclean: import 1"]
        )
    );
    let (code, _, errors) = said(address, &["show", "import", "3"]);
    assert_eq!((code, &*errors), (1, "there is no run import 3\n"));
}

/// Nobody has to know an address for that, and no server is asked.
#[test]
fn r40_wrong_arguments_need_no_database() {
    for args in [
        &["help"][..],
        &["runs", "--help"],
        &["--database", "x://y", "-h"],
    ] {
        let (code, out, errors) = said("", args);
        assert_eq!((code, &*errors), (0, ""));
        assert!(
            out.contains("--database <address>") && out.contains("drop-step"),
            "{out}"
        );
    }
    let version = format!("batchwright {}\n", env!("CARGO_PKG_VERSION"));
    assert_eq!(said("", &["--version"]), (0, version, String::new()));
    assert_eq!(said("", &[]).0, 64);

    let there = "postgres://db.example.org/shop";
    let wrong = [
        ("", &["runs"][..], "DATABASE_URL"),
        ("", &["shwo"], "there is no command `shwo`"),
        ("", &["runs", "--opne"], "no option `--opne`"),
        ("", &["runs", "--database"], "`--database` needs a value"),
        (
            "",
            &["runs", "--schema", "a", "--schema=b"],
            "`--schema` is there twice",
        ),
        (there, &["runs", "--schema", "batch"], "sslmode=verify-full"),
        (
            "mysql://db.example.org/shop",
            &["runs"],
            "ssl-mode=VERIFY_IDENTITY",
        ),
        (
            "mysql://localhost/shop",
            &["runs", "--schema", "batch"],
            "only PostgreSQL",
        ),
        ("mongodb://localhost", &["runs"], "in which database"),
        (
            "mongodb://localhost/shop",
            &["runs", "--schema", "batch"],
            "only PostgreSQL",
        ),
        (
            "redis://localhost",
            &["runs"],
            "has to begin with `postgres://`",
        ),
        (
            "app:s3cret@localhost/shop",
            &["runs"],
            "has to begin with `postgres://`",
        ),
        (
            "postgres://app:s3cr/et@localhost/shop",
            &["runs"],
            "cannot be read",
        ),
        (
            "mariadb://app:s3cr/et@localhost/shop",
            &["runs"],
            "cannot be read",
        ),
        (
            "mongodb://app:s3cr/et@localhost/shop",
            &["runs"],
            "cannot be read",
        ),
        (
            there,
            &["runs", "--database", "mongodb://app:12/s3cret@db/shop"],
            "cannot be read",
        ),
    ];
    for (address, args, what) in wrong {
        let (code, out, errors) = said(address, args);
        assert_eq!((code, &*out), (64, ""), "{args:?}: {errors}");
        assert!(
            errors.contains(what) && !errors.contains("s3c"),
            "{args:?}: {errors}"
        );
    }
}

/// No server is there, or it does not know the password.
#[test]
fn r40_an_error_of_the_server_does_not_show_the_password() {
    for address in [
        "postgres://app:s3cr%40t@127.0.0.1:1/shop",
        "mysql://app:s3cr%40t@127.0.0.1:1/shop",
        "mongodb://app:s3cr%40t@127.0.0.1:1/shop?serverSelectionTimeoutMS=300",
    ] {
        let (code, out, errors) = said(address, &["runs"]);
        assert_eq!((code, &*out), (1, ""), "{errors}");
        assert!(
            errors.contains("cannot ") && !errors.contains("s3cr"),
            "{errors}"
        );
    }
    let Some(address) = server("BATCHWRIGHT_PG") else {
        return;
    };
    let options: PgConnectOptions = address.parse().expect("no address");
    let (host, port) = (options.get_host(), options.get_port());
    let wrong = format!("postgres://postgres:s3cr%40t@{host}:{port}/postgres?sslmode=disable");
    let (code, _, errors) = said(&wrong, &["runs"]);
    assert!(
        code == 1 && errors.contains("password") && !errors.contains("s3cr"),
        "{errors}"
    );
}

/// The tables are in a schema of their own. A program that does not say so finds none, and is told what to do.
#[tokio::test]
async fn r40_the_program_shows_runs_in_postgresql() {
    let Some(address) = server("BATCHWRIGHT_PG") else {
        return;
    };
    let options: PgConnectOptions = address.parse().expect("no address");
    let mut server: PgConnection = options.connect().await.expect("no server");
    let name = new_name();
    let create = AssertSqlSafe(format!("create database {name}"));
    sqlx::query(create)
        .execute(&mut server)
        .await
        .expect("no database");
    let address = options.clone().database(&name).to_url_lossy().to_string();

    let (code, out, errors) = said(&address, &["runs"]);
    assert_eq!((code, &*out), (1, ""));
    assert!(
        errors.contains("there are no tables") && errors.contains("the command `prepare`"),
        "{errors}"
    );
    let in_schema = |args: &[&str]| said(&address, &[args, &["--schema", "batch"]].concat());
    for _ in 0..2 {
        let (code, out, errors) = in_schema(&["prepare"]);
        assert_eq!((code, &*errors), (0, ""), "{out}");
    }
    let store = Pg::connect(&address)
        .await
        .expect("no server")
        .schema("batch");
    two_runs(&store).await;
    assert_eq!(said(&address, &["runs"]).0, 1);
    let with_schema = format!("{address}&options[search_path]=batch");
    shows_both(&with_schema);
    let (code, out, _) = in_schema(&["show", "import"]);
    assert!(code == 0 && out.starts_with("import 2: failed "), "{out}");

    // Much more than a pipe has room for, and nobody reads it.
    let many = "insert into batch.batchwright_reject (run, step, part, position, kind, reason)
        select 1, 'load', 0, n::text::json, 'work', repeat('x', 200) from generate_series(1, 20000) as n";
    sqlx::query(many)
        .execute(store.pool())
        .await
        .expect("no rows");
    let mut reads = command(&with_schema, &["rejects", "import", "1"]);
    let reads = reads.stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut reads = reads.spawn().expect("it cannot be called");
    let mut first = String::new();
    let mut out = BufReader::new(reads.stdout.take().expect("there is a pipe"));
    out.read_line(&mut first).expect("there is a line");
    drop(out);
    let (ended, mut errors) = (reads.wait().expect("it ends"), String::new());
    let pipe = reads.stderr.take().expect("there is a pipe");
    BufReader::new(pipe)
        .read_to_string(&mut errors)
        .expect("it is UTF-8");
    assert_eq!((ended.code(), &*errors), (Some(0), ""));
    assert!(first.starts_with("load[0] at "), "{first}");

    store.pool().close().await;
    drop(store);
    let remove = AssertSqlSafe(format!("drop database {name} with (force)"));
    sqlx::query(remove)
        .execute(&mut server)
        .await
        .expect("it is there");
    server.close().await.expect("no answer");
}

/// The same program for both servers, whatever the address begins with.
#[tokio::test]
async fn r40_the_program_shows_runs_in_mysql_and_mariadb() {
    for (variable, scheme) in [
        ("BATCHWRIGHT_MYSQL", "mysql"),
        ("BATCHWRIGHT_MARIADB", "mariadb"),
    ] {
        let Some(address) = server(variable) else {
            continue;
        };
        let mut server = MySqlConnection::connect(&address).await.expect("no server");
        let name = new_name();
        let create = AssertSqlSafe(format!("create database {name}"));
        sqlx::query(create)
            .execute(&mut server)
            .await
            .expect("no database");
        let (_, rest) = address.split_once("://").expect("it is an address");
        let (host, _) = rest.split_once('/').expect("it names a database");
        let here = format!("{scheme}://{host}/{name}?ssl-mode=DISABLED");
        let (code, _, errors) = said(&here, &["runs"]);
        assert!(
            code == 1 && errors.contains("the command `prepare`"),
            "{errors}"
        );
        for _ in 0..2 {
            let (code, out, errors) = said(&here, &["prepare"]);
            assert_eq!((code, &*errors), (0, ""), "{out}");
        }
        let store = Mysql::connect(&here).await.expect("no server");
        two_runs(&store).await;
        shows_both(&here);
        store.pool().close().await;
        drop(store);
        let remove = AssertSqlSafe(format!("drop database {name}"));
        sqlx::query(remove)
            .execute(&mut server)
            .await
            .expect("it is there");
        server.close().await.expect("no answer");
    }
}

/// The name of the database is in the address.
#[tokio::test]
async fn r40_the_program_shows_runs_in_mongodb() {
    let Some(address) = server("BATCHWRIGHT_MONGODB") else {
        return;
    };
    let name = new_name();
    let (host, settings) = address.split_once("/?").expect("the address has settings");
    let here = format!("{host}/{name}?{settings}");
    let (code, _, errors) = said(&here, &["runs"]);
    assert!(
        code == 1 && errors.contains("the command `prepare`"),
        "{errors}"
    );
    let (code, out, errors) = said("", &["--database", &here, "prepare"]);
    assert_eq!((code, &*errors), (0, ""), "{out}");
    let store = Mongo::connect(&address, &name).await.expect("no server");
    two_runs(&store).await;
    shows_both(&here);
    let client = Client::with_uri_str(&address).await.expect("no server");
    client.database(&name).drop().await.expect("no answer");
}
