//! What the job writes in PostgreSQL.

use super::batchwright::postgres::{Pg, PgTx, pool_options};
use super::batchwright::{Error, Result};
use super::{Db, Row};
use crate::work::Place;
use sqlx::postgres::PgConnectOptions;

#[derive(Clone)]
pub struct Postgres(Pg);

impl Db for Postgres {
    type Tx = PgTx;
    type Store = Pg;
    type Key = String;

    async fn connect(place: &Place) -> Result<Self> {
        let options: PgConnectOptions = place.server.parse()?;
        let options = options.database(&place.database);
        // There are many processes at the same time, and the server has only so many connections.
        let pool = pool_options().max_connections(4);
        Ok(Postgres(Pg::new(pool.connect_lazy_with(options))))
    }

    fn store(&self) -> &Pg {
        &self.0
    }

    async fn prepare(&self) -> Result<(), Error> {
        self.0.prepare().await
    }

    fn key(id: i64) -> String {
        format!("a7c81e0c-5d02-4f6e-9b11-{id:012}")
    }

    async fn write(&self, tx: &mut PgTx, step: &str, rows: &[Row]) -> Result<()> {
        let (ids, numbers): (Vec<_>, Vec<_>) = rows.iter().copied().unzip();
        sqlx::query("insert into written select $1, * from unnest($2::bigint[], $3::bigint[])")
            .bind(step)
            .bind(ids)
            .bind(numbers)
            .execute(&mut **tx)
            .await?;
        Ok(())
    }

    async fn total(&self, tx: &mut PgTx, steps: &[&str]) -> Result<Row> {
        let total =
            "select count(*), coalesce(sum(n), 0)::bigint from written where step = any($1)";
        let total = sqlx::query_as(total).bind(steps);
        Ok(total.fetch_one(&mut **tx).await?)
    }
}
