//! Databases of PostgreSQL.

use super::{Part, Server, State};
use crate::old::program::REFUSED;
use crate::work::Place;
use batchwright::Result;
use sqlx::postgres::{PgConnectOptions, PgConnection, PgPool, PgPoolOptions};
use sqlx::{AssertSqlSafe as Sql, Connection};

/// A server of PostgreSQL.
pub struct Postgres {
    address: String,
    pool: PgPool,
}

impl Postgres {
    async fn open(&self, place: &Place) -> Result<PgConnection> {
        let options: PgConnectOptions = self.address.parse()?;
        let options = options.database(&place.database);
        Ok(PgConnection::connect_with(&options).await?)
    }
}

impl Server for Postgres {
    async fn connect(address: &str) -> Result<Self> {
        let pool = PgPoolOptions::new().max_connections(4);
        Ok(Postgres {
            address: address.into(),
            pool: pool.connect(address).await?,
        })
    }

    async fn make(&self, name: &str) -> Result<Place> {
        let sql = Sql(format!("create database {name}"));
        sqlx::query(sql).execute(&self.pool).await?;
        let place = Place {
            server: self.address.clone(),
            database: name.into(),
        };
        let mut connection = self.open(&place).await?;
        let sql = Sql(format!(
            "create table written (step text not null, id bigint not null, n bigint not null check (n <> {REFUSED}))"
        ));
        sqlx::raw_sql(sql).execute(&mut connection).await?;
        connection.close().await?;
        Ok(place)
    }

    /// The server ends them itself when their connections are gone.
    async fn end_all(&self, _: &Place) -> Result<()> {
        Ok(())
    }

    async fn empty(&self, place: &Place) -> Result<()> {
        let mut connection = self.open(place).await?;
        sqlx::raw_sql("truncate written")
            .execute(&mut connection)
            .await?;
        Ok(connection.close().await?)
    }

    async fn remove(&self, place: &Place) -> Result<()> {
        let sql = Sql(format!("drop database {} with (force)", place.database));
        sqlx::query(sql).execute(&self.pool).await?;
        Ok(())
    }

    async fn state(&self, place: &Place) -> Result<State> {
        let db = &mut self.open(place).await?;
        let last =
            "select run, state, value::text from batchwright_run order by round desc limit 1";
        let last: Option<(i64, String, Option<String>)> =
            sqlx::query_as(last).fetch_optional(&mut *db).await?;
        let run = last.as_ref().map_or(0, |last| last.0);
        let steps = sqlx::query_as(
            "select step, parts, renamed_to, failure is not null from batchwright_step where run = $1",
        );
        let parts = sqlx::query_as(
            "select step, part, input::text, position::text, sending::text, output::text, done,
                 array[read, written, rejected, in_doubt]
             from batchwright_part where run = $1",
        );
        type Row = (
            String,
            i32,
            String,
            Option<String>,
            Option<String>,
            Option<String>,
            bool,
            [i64; 4],
        );
        let parts: Vec<Row> = parts.bind(run).fetch_all(&mut *db).await?;
        let parts = parts.into_iter().map(
            |(step, part, input, position, sending, output, done, counts)| Part {
                step,
                part,
                input,
                position,
                sending,
                output,
                done,
                counts,
            },
        );
        let rejects = sqlx::query_as(
            "select step, part, position::text, kind from batchwright_reject where run = $1",
        );
        let leases =
            "select count(*) from batchwright_lease join batchwright_part using (run, step, part)
            where run = $1 and done";
        let leases: i64 = sqlx::query_scalar(leases)
            .bind(run)
            .fetch_one(&mut *db)
            .await?;
        let written = sqlx::query_as("select step, id, n from written");
        Ok(State {
            run: last.map(|(_, state, value)| (state, value)),
            steps: steps.bind(run).fetch_all(&mut *db).await?,
            parts: parts.collect(),
            rejects: rejects.bind(run).fetch_all(&mut *db).await?,
            leases: leases as u64,
            written: written.fetch_all(&mut *db).await?,
        })
    }

    async fn works(&self, place: &Place) -> Result<u64> {
        let works = sqlx::query_scalar("select count(*) from batchwright_work");
        let works: i64 = works.fetch_one(&mut self.open(place).await?).await?;
        Ok(works as u64)
    }
}
