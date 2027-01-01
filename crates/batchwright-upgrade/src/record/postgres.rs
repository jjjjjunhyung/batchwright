//! As SQL.

use super::{start, stop_here};
use crate::old::recorded::Around;
use crate::work::Place;
use batchwright::Result;
use batchwright_old::postgres::{Pg, PgTx, SCHEMA};
use sqlx::postgres::{PgConnectOptions, PgPool};
use sqlx::{AssertSqlSafe as Sql, Connection, PgConnection};
use std::path::PathBuf;

/// The tables in the order in which their rows can be written. That with the version has its row from the schema.
const TABLES: [&str; 7] = [
    "batchwright_run",
    "batchwright_start",
    "batchwright_step",
    "batchwright_part",
    "batchwright_lease",
    "batchwright_reject",
    "rows",
];

const HEAD: &str = "\
-- A run of batchwright 0.1.0 whose process was killed in the middle, with the tables of that version. `job.rs` is the job.
-- What it has written is in the table `rows`, which has to be there. `batchwright-upgrade record` has made this file.
";

pub async fn make(place: &Place) -> Result<()> {
    let server = &mut PgConnection::connect(&place.server).await?;
    let create = Sql(format!("create database {}", place.database));
    sqlx::query(create).execute(server).await?;
    let pool = pool(place)?;
    Pg::new(pool.clone()).prepare().await?;
    let rows = sqlx::raw_sql("create table rows (id bigint primary key)");
    rows.execute(&pool).await?;
    Ok(())
}

fn pool(place: &Place) -> Result<PgPool> {
    let options: PgConnectOptions = place.server.parse()?;
    Ok(PgPool::connect_lazy_with(options.database(&place.database)))
}

struct Here(PathBuf);

impl Around for Here {
    type Tx = PgTx;

    async fn put(&self, tx: &mut PgTx, row: i64) -> Result<()> {
        let insert = sqlx::query("insert into rows values ($1)").bind(row);
        insert.execute(&mut **tx).await?;
        Ok(())
    }

    fn send(&self, _: &str, _: Vec<i64>, _: bool) {}

    async fn stop_here(&self, point: &str) {
        stop_here(point).await;
    }

    fn folder(&self) -> PathBuf {
        self.0.clone()
    }
}

pub async fn half(place: &Place, folder: PathBuf) -> Result<()> {
    start(&Pg::new(pool(place)?), &Here(folder)).await
}

/// The tables with all of their rows, and the database goes away.
pub async fn take(place: &Place) -> Result<String> {
    let pool = pool(place)?;
    let mut text = format!("{HEAD}\n{SCHEMA}\n");
    for table in TABLES {
        let columns: Vec<String> = sqlx::query_scalar(
            "select column_name::text from information_schema.columns where table_name = $1 order by ordinal_position",
        )
        .bind(table)
        .fetch_all(&pool)
        .await?;
        let values = columns
            .iter()
            .map(|name| format!("quote_nullable({name}::text)"));
        let values: Vec<_> = values.collect();
        let rows = Sql(format!(
            "select concat_ws(', ', {}) from {table} order by 1",
            values.join(", ")
        ));
        let rows: Vec<String> = sqlx::query_scalar(rows).fetch_all(&pool).await?;
        let (columns, rows) = (columns.join(", "), rows.join("),\n    ("));
        text += &format!(
            "insert into {table} ({columns}) overriding system value values\n    ({rows});\n"
        );
    }
    // As a dump does it, so that the next numbers are free.
    for (table, column) in [("run", "run"), ("reject", "id")] {
        text += &format!(
            "select setval(pg_get_serial_sequence('batchwright_{table}', '{column}'), max({column})) from batchwright_{table};\n"
        );
    }
    pool.close().await;
    let server = &mut PgConnection::connect(&place.server).await?;
    let drop = Sql(format!("drop database {} with (force)", place.database));
    sqlx::query(drop).execute(server).await?;
    Ok(text)
}
