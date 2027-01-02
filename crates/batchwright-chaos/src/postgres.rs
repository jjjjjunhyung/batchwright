//! The jobs and the checks in PostgreSQL.

use crate::db::{Db, Kept, Left, PartKept, RejectKept, SOURCE, TABLES, counts};
use crate::plan::{Case, REFUSED, Row, SOURCE_ROWS, number};
use crate::trace::Traced;
use batchwright::Result;
use batchwright::postgres::{Pg, PgTx, pool_options};
use sqlx::AssertSqlSafe as Sql;
use sqlx::postgres::{PgConnectOptions, PgPool, PgSslMode};
use std::collections::BTreeMap;

#[derive(Clone)]
pub struct Postgres {
    store: Traced<Pg>,
    pool: PgPool,
}

impl Postgres {
    async fn run(&self, sql: String) -> Result<()> {
        sqlx::raw_sql(Sql(sql)).execute(&self.pool).await?;
        Ok(())
    }
}

fn insert(table: &str) -> Sql<String> {
    Sql(format!(
        "insert into {table} select * from unnest($1::bigint[], $2::bigint[])"
    ))
}

fn columns(rows: &[Row]) -> (Vec<i64>, Vec<i64>) {
    rows.iter().copied().unzip()
}

impl Db for Postgres {
    type Tx = PgTx;
    type Store = Traced<Pg>;

    async fn connect(url: &str, name: &str) -> Result<Self> {
        let options = url.parse::<PgConnectOptions>()?.application_name(name);
        // With all features the driver would ask the server for TLS first, and the relay has to read what is said after that.
        let options = options.ssl_mode(PgSslMode::Disable);
        let pool = pool_options().max_connections(5).connect_lazy_with(options);
        Ok(Postgres {
            store: Traced(Pg::new(pool.clone())),
            pool,
        })
    }

    fn store(&self) -> &Self::Store {
        &self.store
    }

    async fn prepare(&self) -> Result<()> {
        self.store.0.prepare().await?;
        // Several tests can do this at the same time, and `if not exists` alone does not allow that.
        self.run(format!(
            "select pg_advisory_xact_lock(hashtext('{SOURCE}')); \
             create table if not exists {SOURCE} (id bigint primary key, n bigint)"
        ))
        .await?;
        let rows: Vec<_> = (1..=SOURCE_ROWS).map(|id| (id, number(id))).collect();
        let (ids, numbers) = columns(&rows);
        let fill = Sql(format!("{} on conflict do nothing", insert(SOURCE).0));
        sqlx::query(fill)
            .bind(ids)
            .bind(numbers)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn make_tables(&self, case: &Case) -> Result<()> {
        let mut sql = String::new();
        for name in TABLES {
            let table = case.table(name);
            sql += &format!("drop table if exists {table}; ");
            sql += &format!("create table {table} (id bigint not null, n bigint not null); ");
        }
        let out = case.table("out");
        sql += &format!("alter table {out} add check (n <> {REFUSED}); ");
        if case.unique {
            sql += &format!("create unique index on {out} (id); ");
        }
        self.run(sql).await
    }

    async fn drop_tables(&self, case: &Case) -> Result<()> {
        let names = TABLES.map(|name| case.table(name)).join(", ");
        self.run(format!("drop table if exists {names}")).await
    }

    async fn page(&self, after: i64, to: i64) -> Result<Vec<Row>> {
        let sql =
            format!("select id, n from {SOURCE} where id > $1 and id <= $2 order by id limit 200");
        Ok(sqlx::query_as(Sql(sql))
            .bind(after)
            .bind(to)
            .fetch_all(&self.pool)
            .await?)
    }

    async fn insert(&self, tx: &mut PgTx, table: &str, rows: &[Row]) -> Result<()> {
        let (ids, numbers) = columns(rows);
        sqlx::query(insert(table))
            .bind(ids)
            .bind(numbers)
            .execute(&mut **tx)
            .await?;
        Ok(())
    }

    async fn sum(&self, tx: &mut PgTx, table: &str) -> Result<i64> {
        let sql = format!("select coalesce(sum(n), 0)::bigint from {table}");
        Ok(sqlx::query_scalar(Sql(sql)).fetch_one(&mut **tx).await?)
    }

    async fn add(&self, table: &str, rows: &[Row]) -> Result<()> {
        let (ids, numbers) = columns(rows);
        sqlx::query(insert(table))
            .bind(ids)
            .bind(numbers)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    async fn rows(&self, table: &str) -> Result<Vec<Row>> {
        let sql = format!("select id, n from {table} order by id, n");
        Ok(sqlx::query_as(Sql(sql)).fetch_all(&self.pool).await?)
    }

    async fn kept(&self, key: &str) -> Result<Kept> {
        let run =
            "select run, state, value::text from batchwright_run where job = 'chaos' and key = $1";
        let (run, state, value): (i64, String, Option<String>) =
            sqlx::query_as(run).bind(key).fetch_one(&self.pool).await?;
        type Part = (String, i32, bool, Option<String>, i64, i64, i64, i64);
        let parts: Vec<Part> = sqlx::query_as(
            "select step, part, done, sending::text, read, written, rejected, in_doubt
             from batchwright_part where run = $1 order by step, part",
        )
        .bind(run)
        .fetch_all(&self.pool)
        .await?;
        let rejects: Vec<(String, i32, String, String)> = sqlx::query_as(
            "select step, part, kind, position::text from batchwright_reject where run = $1",
        )
        .bind(run)
        .fetch_all(&self.pool)
        .await?;
        let leases: i64 = sqlx::query_scalar(
            "select count(*) from batchwright_lease join batchwright_part using (run, step, part)
             where run = $1 and done",
        )
        .bind(run)
        .fetch_one(&self.pool)
        .await?;
        let endings = sqlx::query_scalar("select ending from batchwright_start where run = $1")
            .bind(run)
            .fetch_all(&self.pool)
            .await?;
        let part = |(step, part, done, sending, read, written, rejected, in_doubt): Part| {
            let counts = counts(read, written, rejected, in_doubt);
            PartKept {
                step,
                part,
                done,
                sending,
                counts,
            }
        };
        let reject = |(step, part, kind, position): (_, _, _, String)| {
            let position = serde_json::from_str(&position)?;
            Ok(RejectKept {
                step,
                part,
                kind,
                position,
            })
        };
        Ok(Kept {
            state,
            value,
            parts: parts.into_iter().map(part).collect(),
            rejects: rejects.into_iter().map(reject).collect::<Result<_>>()?,
            leases: leases as u64,
            endings,
        })
    }

    async fn left_open(&self, case: &Case) -> Result<BTreeMap<String, Left>> {
        let open = "select format('%s %s', pid, xact_start), application_name,
                 format('open for %s, %s', clock_timestamp() - xact_start, query)
             from pg_stat_activity where application_name like $1 and xact_start is not null";
        let open: Vec<(String, String, String)> = sqlx::query_as(open)
            .bind(format!("{}-%", case.name))
            .fetch_all(&self.pool)
            .await?;
        Ok(open.into_iter().map(Left::of).collect())
    }

    async fn end_connections(&self, name: Option<&str>) -> Result<()> {
        let sql = "select count(pg_terminate_backend(pid)) from pg_stat_activity
            where application_name = $1 or ($1 is null and application_name like 'c%-%')";
        sqlx::query(sql).bind(name).execute(&self.pool).await?;
        Ok(())
    }

    async fn look(&self, case: &Case) -> Result<String> {
        let activity: Vec<String> = sqlx::query_scalar(
            "select format('%s pid %s %s %s/%s blocked by %s, transaction for %s, state for %s: %s', application_name,
                 pid, state, wait_event_type, wait_event, pg_blocking_pids(pid), clock_timestamp() - xact_start,
                 clock_timestamp() - state_change, regexp_replace(left(query, 200), '\\s+', ' ', 'g'))
             from pg_stat_activity where application_name like $1 order by 1",
        )
        .bind(format!("{}-%", case.name))
        .fetch_all(&self.pool)
        .await?;
        let open: Vec<String> = sqlx::query_scalar(
            "select format('%s[%s] seq %s owner %s, lease of %s until %s, taken %s, vanished %s, sending %s', p.step,
                 p.part, p.seq, p.owner, l.owner, l.until - clock_timestamp(), taken, vanished, sending)
             from batchwright_part p left join batchwright_lease l using (run, step, part)
                 join batchwright_run r using (run)
             where job = 'chaos' and key = $1 and not done order by p.step, p.part",
        )
        .bind(&case.name)
        .fetch_all(&self.pool)
        .await?;
        Ok(format!(
            "connections:\n  {}\nparts that are not done:\n  {}",
            activity.join("\n  "),
            open.join("\n  ")
        ))
    }
}
