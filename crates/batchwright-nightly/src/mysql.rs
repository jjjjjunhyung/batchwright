//! MySQL and MariaDB.

use crate::db::{Count, Db, Goes, Total};
use batchwright::Result;
use batchwright::mysql::{Mysql, MysqlTx, pool_options};
use sqlx::QueryBuilder;
use sqlx::mysql::MySqlPool;

#[derive(Clone)]
pub struct MySql {
    store: Mysql,
    pool: MySqlPool,
}

const TABLES: &str = "
    create table if not exists downloads (day char(10), version bigint, downloads bigint not null, primary key (day, version));
    create table if not exists sums (version bigint primary key, days bigint not null, downloads bigint not null);
    create table if not exists days (day char(10) primary key, versions bigint not null, downloads bigint not null,
        at datetime(6) not null default now(6), is_gone bool not null default false)";

impl Db for MySql {
    type Tx = MysqlTx;
    type Store = Mysql;

    async fn connect(address: &str) -> Result<Self> {
        let pool = pool_options().max_connections(5).connect_lazy(address)?;
        Ok(MySql {
            store: Mysql::new(pool.clone()),
            pool,
        })
    }

    fn store(&self) -> &Mysql {
        &self.store
    }

    async fn prepare(&self) -> Result<()> {
        self.store.prepare().await?;
        sqlx::raw_sql(TABLES).execute(&self.pool).await?;
        Ok(())
    }

    async fn insert(&self, tx: &mut MysqlTx, day: &str, rows: &[Count]) -> Result<()> {
        let mut insert = QueryBuilder::new("insert into downloads (day, version, downloads) ");
        insert.push_values(rows, |mut values, row| {
            values.push_bind(day);
            values.push_bind(row.version).push_bind(row.downloads);
        });
        insert.build().execute(&mut **tx).await?;
        Ok(())
    }

    async fn sum(&self, tx: &mut MysqlTx, rows: &[Count], goes: Goes) -> Result<()> {
        let sign = goes.sign();
        let mut sum = QueryBuilder::new("insert into sums (version, days, downloads) ");
        sum.push_values(rows, |mut values, row| {
            values.push_bind(row.version).push_bind(sign);
            values.push_bind(sign * row.downloads);
        });
        sum.push(" on duplicate key update days = days + values(days), downloads = downloads + values(downloads)");
        sum.build().execute(&mut **tx).await?;
        if let Goes::Out = goes {
            let mut none = QueryBuilder::new("delete from sums where days = 0 and version in ");
            push_versions(&mut none, rows);
            none.build().execute(&mut **tx).await?;
        }
        Ok(())
    }

    async fn remove(&self, tx: &mut MysqlTx, day: &str, rows: &[Count]) -> Result<()> {
        let mut these = QueryBuilder::new("delete from downloads where day = ");
        these.push_bind(day).push(" and version in ");
        push_versions(&mut these, rows);
        these.build().execute(&mut **tx).await?;
        Ok(())
    }

    async fn page(&self, day: &str, after: Option<i64>) -> Result<Vec<Count>> {
        let page = "select version, downloads from downloads where day = ? and version > ? order by version limit 2000";
        let page: Vec<(i64, i64)> = sqlx::query_as(page)
            .bind(day)
            .bind(after.unwrap_or(i64::MIN))
            .fetch_all(&self.pool)
            .await?;
        let count = |(version, downloads)| Count { version, downloads };
        Ok(page.into_iter().map(count).collect())
    }

    async fn too_old(&self, keep: u32) -> Result<Vec<String>> {
        // There is no `offset` without a `limit`.
        let old =
            "select day from days where not is_gone order by at desc, day limit 1000 offset ?";
        Ok(sqlx::query_scalar(old)
            .bind(keep)
            .fetch_all(&self.pool)
            .await?)
    }

    async fn total(&self, tx: &mut MysqlTx, day: &str) -> Result<Total> {
        let gone = "update days set is_gone = true
            where not is_gone and not exists (select 1 from downloads where downloads.day = days.day)";
        sqlx::query(gone).execute(&mut **tx).await?;
        let total = "insert into days (day, versions, downloads)
            select ?, count(*), coalesce(sum(downloads), 0) from downloads where day = ?";
        let total = sqlx::query(total).bind(day).bind(day);
        total.execute(&mut **tx).await?;
        let total = sqlx::query_as("select versions, downloads from days where day = ?").bind(day);
        let (versions, downloads) = total.fetch_one(&mut **tx).await?;
        Ok(Total {
            versions,
            downloads,
        })
    }
}

/// The versions of these rows as a list. The servers know none that is bound as one value.
fn push_versions(sql: &mut QueryBuilder<sqlx::MySql>, rows: &[Count]) {
    sql.push_tuples(rows, |mut version, row| {
        version.push_bind(row.version);
    });
}
