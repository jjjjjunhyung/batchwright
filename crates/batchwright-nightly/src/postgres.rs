//! PostgreSQL.

use crate::db::{Count, Db, Goes, Total};
use batchwright::Result;
use batchwright::postgres::{Pg, PgTx, pool_options};
use sqlx::postgres::PgPool;

#[derive(Clone)]
pub struct Postgres {
    store: Pg,
    pool: PgPool,
}

const TABLES: &str = "
    create table if not exists downloads (day text, version bigint, downloads bigint not null, primary key (day, version));
    create table if not exists sums (version bigint primary key, days bigint not null, downloads bigint not null);
    create table if not exists days (day text primary key, versions bigint not null, downloads bigint not null,
        at timestamptz not null default now(), is_gone bool not null default false)";

fn columns(rows: &[Count]) -> (Vec<i64>, Vec<i64>) {
    rows.iter().map(|row| (row.version, row.downloads)).unzip()
}

impl Db for Postgres {
    type Tx = PgTx;
    type Store = Pg;

    async fn connect(address: &str) -> Result<Self> {
        let pool = pool_options().max_connections(5).connect_lazy(address)?;
        Ok(Postgres {
            store: Pg::new(pool.clone()),
            pool,
        })
    }

    fn store(&self) -> &Pg {
        &self.store
    }

    async fn prepare(&self) -> Result<()> {
        self.store.prepare().await?;
        sqlx::raw_sql(TABLES).execute(&self.pool).await?;
        Ok(())
    }

    async fn insert(&self, tx: &mut PgTx, day: &str, rows: &[Count]) -> Result<()> {
        let (versions, downloads) = columns(rows);
        sqlx::query("insert into downloads select $1, * from unnest($2::bigint[], $3::bigint[])")
            .bind(day)
            .bind(versions)
            .bind(downloads)
            .execute(&mut **tx)
            .await?;
        Ok(())
    }

    async fn sum(&self, tx: &mut PgTx, rows: &[Count], goes: Goes) -> Result<()> {
        let (versions, downloads) = columns(rows);
        let sum = "insert into sums select version, $3, $3 * n from unnest($1::bigint[], $2::bigint[]) as row (version, n)
            on conflict (version) do update set days = sums.days + excluded.days, downloads = sums.downloads + excluded.downloads";
        sqlx::query(sum)
            .bind(&versions)
            .bind(downloads)
            .bind(goes.sign())
            .execute(&mut **tx)
            .await?;
        if let Goes::Out = goes {
            sqlx::query("delete from sums where version = any($1) and days = 0")
                .bind(versions)
                .execute(&mut **tx)
                .await?;
        }
        Ok(())
    }

    async fn remove(&self, tx: &mut PgTx, day: &str, rows: &[Count]) -> Result<()> {
        sqlx::query("delete from downloads where day = $1 and version = any($2)")
            .bind(day)
            .bind(columns(rows).0)
            .execute(&mut **tx)
            .await?;
        Ok(())
    }

    async fn page(&self, day: &str, after: Option<i64>) -> Result<Vec<Count>> {
        let page = "select version, downloads from downloads where day = $1 and ($2 is null or version > $2)
            order by version limit 2000";
        let page: Vec<(i64, i64)> = sqlx::query_as(page)
            .bind(day)
            .bind(after)
            .fetch_all(&self.pool)
            .await?;
        let count = |(version, downloads)| Count { version, downloads };
        Ok(page.into_iter().map(count).collect())
    }

    async fn too_old(&self, keep: u32) -> Result<Vec<String>> {
        let old = "select day from days where not is_gone order by at desc, day offset $1";
        let old = sqlx::query_scalar(old).bind(i64::from(keep));
        Ok(old.fetch_all(&self.pool).await?)
    }

    async fn total(&self, tx: &mut PgTx, day: &str) -> Result<Total> {
        let gone = "update days set is_gone = true
            where not is_gone and not exists (select from downloads where downloads.day = days.day)";
        sqlx::query(gone).execute(&mut **tx).await?;
        let total = "insert into days (day, versions, downloads)
            select $1, count(*), coalesce(sum(downloads), 0) from downloads where day = $1
            returning versions, downloads";
        let total = sqlx::query_as(total).bind(day);
        let (versions, downloads) = total.fetch_one(&mut **tx).await?;
        Ok(Total {
            versions,
            downloads,
        })
    }
}
