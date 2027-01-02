//! PostgreSQL.

use crate::db::{Db, Hand, REFUSED, Row};
use batchwright::postgres::{Pg, PgTx, pool_options, rows};
use batchwright::{Result, Source};
use sqlx::postgres::{PgConnection, PgPool, PgRow};
use sqlx::{AssertSqlSafe as Sql, Connection as _, FromRow, Row as _};

/// Everything is in a schema of its own, `bench`, so that nothing else in the database is touched.
#[derive(Clone)]
pub struct Postgres {
    address: String,
    store: Pg,
}

pub struct Connection(PgConnection);

impl Connection {
    async fn run(&mut self, sql: &'static str) -> Result<()> {
        sqlx::raw_sql(sql).execute(&mut self.0).await?;
        Ok(())
    }
}

impl Hand for Connection {
    type Link = PgConnection;

    async fn begin(&mut self) -> Result<()> {
        self.run("begin").await
    }

    async fn commit(&mut self) -> Result<()> {
        self.run("commit").await
    }

    fn link(&mut self) -> &mut PgConnection {
        &mut self.0
    }
}

impl Postgres {
    fn pool(&self) -> &PgPool {
        self.store.pool()
    }
}

fn columns(rows: &[Row]) -> (Vec<i64>, Vec<i64>) {
    rows.iter().map(|row| (row.id, row.amount)).unzip()
}

impl FromRow<'_, PgRow> for Row {
    fn from_row(row: &PgRow) -> Result<Self, sqlx::Error> {
        Ok(Row {
            id: row.try_get("id")?,
            amount: row.try_get("amount")?,
        })
    }
}

impl Db for Postgres {
    type Tx = PgTx;
    type Store = Pg;
    type Link = PgConnection;
    type Hand = Connection;

    const SCHEME: &str = "postgres";

    async fn connect(address: &str) -> Result<Self> {
        let pool = pool_options().max_connections(10).connect(address).await?;
        Ok(Postgres {
            address: address.into(),
            store: Pg::new(pool).schema("bench"),
        })
    }

    fn store(&self) -> &Pg {
        &self.store
    }

    fn link(tx: &mut PgTx) -> &mut PgConnection {
        tx
    }

    async fn hand(&self) -> Result<Connection> {
        Ok(Connection(PgConnection::connect(&self.address).await?))
    }

    async fn name(&self) -> Result<String> {
        let version = sqlx::query_scalar("show server_version");
        let version: String = version.fetch_one(self.pool()).await?;
        let version = version.split(' ').next().unwrap_or_default();
        Ok(format!("PostgreSQL {version}"))
    }

    async fn prepare(&self, source: &[Row]) -> Result<()> {
        self.store.prepare().await?;
        let tables = "drop table if exists bench.source;
            create table bench.source (id bigint primary key, amount bigint not null)";
        sqlx::raw_sql(tables).execute(self.pool()).await?;
        let (ids, amounts) = columns(source);
        sqlx::query("insert into bench.source select * from unnest($1::bigint[], $2::bigint[])")
            .bind(ids)
            .bind(amounts)
            .execute(self.pool())
            .await?;
        sqlx::raw_sql("vacuum analyze bench.source")
            .execute(self.pool())
            .await?;
        Ok(())
    }

    async fn clear(&self) -> Result<()> {
        let sql = format!(
            "drop table if exists bench.written, bench.place, bench.bad;
             create table bench.written (id bigint primary key, amount bigint not null check (amount <> {REFUSED}));
             create table bench.place (what text primary key, at bigint not null);
             create table bench.bad (id bigint primary key, reason text not null)"
        );
        sqlx::raw_sql(Sql(sql)).execute(self.pool()).await?;
        // Otherwise it does this when it wants to, and one of the two has to wait for it.
        sqlx::raw_sql("checkpoint").execute(self.pool()).await?;
        Ok(())
    }

    async fn written(&self) -> Result<(i64, i64)> {
        let written = "select count(*), coalesce(sum(amount), 0)::bigint from bench.written";
        Ok(sqlx::query_as(written).fetch_one(self.pool()).await?)
    }

    fn rows(&self) -> impl Source<Item = Row> {
        rows(&self.store, "select id, amount from bench.source").key("id")
    }

    async fn page(&self, after: i64, rows: usize) -> Result<Vec<Row>> {
        let page = "select id, amount from bench.source where id > $1 order by id limit $2";
        let page = sqlx::query_as(page).bind(after).bind(rows as i64);
        Ok(page.fetch_all(self.pool()).await?)
    }

    async fn insert(&self, link: &mut PgConnection, rows: &[Row]) -> Result<()> {
        let (ids, amounts) = columns(rows);
        sqlx::query("insert into bench.written select * from unnest($1::bigint[], $2::bigint[])")
            .bind(ids)
            .bind(amounts)
            .execute(link)
            .await?;
        Ok(())
    }

    async fn save(&self, link: &mut PgConnection, what: &str, at: i64) -> Result<()> {
        let save = "insert into bench.place values ($1, $2) on conflict (what) do update set at = excluded.at";
        sqlx::query(save).bind(what).bind(at).execute(link).await?;
        Ok(())
    }

    async fn saved(&self, link: &mut PgConnection, what: &str) -> Result<i64> {
        let saved = sqlx::query_scalar("select at from bench.place where what = $1").bind(what);
        Ok(saved.fetch_optional(link).await?.unwrap_or(0))
    }

    async fn insert_good(&self, hand: &mut Connection, rows: &[Row], at: i64) -> Result<()> {
        hand.begin().await?;
        let mut left = vec![rows];
        // After an error PostgreSQL takes nothing more in a transaction, unless it goes back to a savepoint.
        while let Some(rows) = left.pop() {
            hand.run("savepoint here").await?;
            let Err(reason) = self.insert(hand.link(), rows).await else {
                hand.run("release savepoint here").await?;
                continue;
            };
            hand.run("rollback to savepoint here").await?;
            if let [row] = rows {
                sqlx::query("insert into bench.bad values ($1, $2)")
                    .bind(row.id)
                    .bind(reason.to_string())
                    .execute(hand.link())
                    .await?;
            } else {
                let (first, rest) = rows.split_at(rows.len() / 2);
                left.extend([rest, first]);
            }
        }
        self.save(hand.link(), "bad", at).await?;
        hand.commit().await
    }
}
