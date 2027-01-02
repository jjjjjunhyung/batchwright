//! The jobs and the checks in MySQL and MariaDB.

use crate::db::{Db, Kept, Left, PartKept, RejectKept, SOURCE, TABLES, counts};
use crate::plan::{Case, REFUSED, Row, SOURCE_ROWS, number};
use crate::trace::Traced;
use batchwright::Result;
use batchwright::mysql::{Mysql, MysqlTx, pool_options};
use sqlx::mysql::{MySqlConnectOptions, MySqlPool, MySqlSslMode};
use sqlx::{AssertSqlSafe as Sql, MySqlConnection, QueryBuilder};
use std::collections::BTreeMap;

#[derive(Clone)]
pub struct MySql {
    store: Traced<Mysql>,
    pool: MySqlPool,
}

/// The sessions by the names of their processes. The server has no place for a name that others could see.
const SESSIONS: &str = "chaos_session";

impl MySql {
    async fn run(&self, sql: String) -> Result<()> {
        sqlx::raw_sql(Sql(sql)).execute(&self.pool).await?;
        Ok(())
    }

    /// The names of the sessions that are still there, with the number of each.
    async fn sessions(&self, like: &str) -> Result<Vec<(i64, String)>> {
        let sql = format!(
            "select s.id, s.name from {SESSIONS} s join information_schema.processlist p on p.id = s.id where s.name like ?"
        );
        Ok(sqlx::query_as(Sql(sql))
            .bind(like)
            .fetch_all(&self.pool)
            .await?)
    }
}

/// Writes down that this session belongs to somebody. The server gives no number twice until it starts again.
async fn write_down(connection: &mut MySqlConnection, name: &str) -> Result<(), sqlx::Error> {
    let sql = format!("replace into {SESSIONS} values (connection_id(), ?)");
    let written = sqlx::query(Sql(sql)).bind(name).execute(connection).await;
    match written {
        // The table is made over the first connection.
        Err(sqlx::Error::Database(e)) if e.message().contains("doesn't exist") => Ok(()),
        written => written.map(drop),
    }
}

async fn insert(connection: &mut MySqlConnection, sql: &str, rows: &[Row]) -> Result<()> {
    for some in rows.chunks(5_000) {
        let mut query = QueryBuilder::new(sql);
        query.push_values(some, |mut row, (id, n)| {
            row.push_bind(*id).push_bind(*n);
        });
        query.build().execute(&mut *connection).await?;
    }
    Ok(())
}

impl Db for MySql {
    type Tx = MysqlTx;
    type Store = Traced<Mysql>;

    async fn connect(url: &str, name: &str) -> Result<Self> {
        let name = name.to_owned();
        // With all features the driver would ask the server for TLS first, and the relay has to read what is said after that.
        let options = url
            .parse::<MySqlConnectOptions>()?
            .ssl_mode(MySqlSslMode::Disabled);
        let pool = pool_options()
            .max_connections(5)
            .after_connect(move |connection, _| {
                let name = name.clone();
                Box::pin(async move { write_down(connection, &name).await })
            })
            .connect_lazy_with(options);
        Ok(MySql {
            store: Traced(Mysql::new(pool.clone())),
            pool,
        })
    }

    fn store(&self) -> &Self::Store {
        &self.store
    }

    async fn prepare(&self) -> Result<()> {
        self.run(format!(
            "create table if not exists {SESSIONS} (id bigint primary key, name varchar(200) not null, key (name)) engine = innodb; \
             create table if not exists {SOURCE} (id bigint primary key, n bigint) engine = innodb"
        ))
        .await?;
        self.store.0.prepare().await?;
        let rows: Vec<_> = (1..=SOURCE_ROWS).map(|id| (id, number(id))).collect();
        let mut connection = self.pool.acquire().await?;
        insert(
            &mut connection,
            &format!("insert ignore into {SOURCE} (id, n) "),
            &rows,
        )
        .await
    }

    async fn make_tables(&self, case: &Case) -> Result<()> {
        let mut sql = String::new();
        for name in TABLES {
            let (table, mut more) = (case.table(name), String::new());
            if name == "out" {
                more += &format!(", constraint {table}_check check (n <> {REFUSED})");
                if case.unique {
                    more += ", unique key (id)";
                }
            }
            sql += &format!("drop table if exists {table}; ");
            sql += &format!(
                "create table {table} (id bigint not null, n bigint not null{more}) engine = innodb; "
            );
        }
        self.run(sql).await
    }

    async fn drop_tables(&self, case: &Case) -> Result<()> {
        let names = TABLES.map(|name| case.table(name)).join(", ");
        let sessions = format!("delete from {SESSIONS} where name like ?");
        sqlx::query(Sql(sessions))
            .bind(format!("{}-%", case.name))
            .execute(&self.pool)
            .await?;
        self.run(format!("drop table if exists {names}")).await
    }

    async fn page(&self, after: i64, to: i64) -> Result<Vec<Row>> {
        let sql =
            format!("select id, n from {SOURCE} where id > ? and id <= ? order by id limit 200");
        Ok(sqlx::query_as(Sql(sql))
            .bind(after)
            .bind(to)
            .fetch_all(&self.pool)
            .await?)
    }

    async fn insert(&self, tx: &mut MysqlTx, table: &str, rows: &[Row]) -> Result<()> {
        insert(tx, &format!("insert into {table} (id, n) "), rows).await
    }

    async fn sum(&self, tx: &mut MysqlTx, table: &str) -> Result<i64> {
        let sql = format!("select cast(coalesce(sum(n), 0) as signed) from {table}");
        Ok(sqlx::query_scalar(Sql(sql)).fetch_one(&mut **tx).await?)
    }

    async fn add(&self, table: &str, rows: &[Row]) -> Result<()> {
        let mut connection = self.pool.acquire().await?;
        let sql = format!("insert into {table} (id, n) ");
        insert(&mut connection, &sql, rows).await
    }

    async fn rows(&self, table: &str) -> Result<Vec<Row>> {
        let sql = format!("select id, n from {table} order by id, n");
        Ok(sqlx::query_as(Sql(sql)).fetch_all(&self.pool).await?)
    }

    async fn kept(&self, key: &str) -> Result<Kept> {
        let run = "select run, state, value from batchwright_run where job = 'chaos' and `key` = ?";
        let (run, state, value): (i64, String, Option<String>) =
            sqlx::query_as(run).bind(key).fetch_one(&self.pool).await?;
        type Part = (String, i32, bool, Option<String>, i64, i64, i64, i64);
        let parts: Vec<Part> = sqlx::query_as(
            "select step, part, done, sending, `read`, written, rejected, in_doubt
             from batchwright_part where run = ? order by step, part",
        )
        .bind(run)
        .fetch_all(&self.pool)
        .await?;
        let rejects: Vec<(String, i32, String, String)> = sqlx::query_as(
            "select step, part, kind, position from batchwright_reject where run = ?",
        )
        .bind(run)
        .fetch_all(&self.pool)
        .await?;
        let leases: i64 = sqlx::query_scalar(
            "select count(*) from batchwright_lease join batchwright_part using (run, step, part)
             where run = ? and done",
        )
        .bind(run)
        .fetch_one(&self.pool)
        .await?;
        let endings = sqlx::query_scalar("select ending from batchwright_start where run = ?")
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
        let open = format!(
            "select concat(s.id, ' ', t.trx_started), s.name, concat('open since ', t.trx_started, ', ', coalesce(t.trx_query, ''))
             from information_schema.innodb_trx t join {SESSIONS} s on s.id = t.trx_mysql_thread_id where s.name like ?"
        );
        let open: Vec<(String, String, String)> = sqlx::query_as(Sql(open))
            .bind(format!("{}-%", case.name))
            .fetch_all(&self.pool)
            .await?;
        Ok(open.into_iter().map(Left::of).collect())
    }

    async fn end_connections(&self, name: Option<&str>) -> Result<()> {
        for (session, _) in self.sessions(name.unwrap_or("c%-%")).await? {
            // It can have ended by itself since.
            let kill = Sql(format!("kill connection {session}"));
            let _ = sqlx::raw_sql(kill).execute(&self.pool).await;
        }
        Ok(())
    }

    async fn look(&self, case: &Case) -> Result<String> {
        let activity = format!(
            "select concat_ws(' ', s.name, 'session', p.id, p.command, p.state, 'for', p.time, 's, transaction', t.trx_state, 'since',
                 t.trx_started, 'rows locked', t.trx_rows_locked, left(replace(coalesce(p.info, ''), '\\n', ' '), 200))
             from {SESSIONS} s join information_schema.processlist p on p.id = s.id
                 left join information_schema.innodb_trx t on t.trx_mysql_thread_id = s.id
             where s.name like ? order by 1"
        );
        let activity: Vec<String> = sqlx::query_scalar(Sql(activity))
            .bind(format!("{}-%", case.name))
            .fetch_all(&self.pool)
            .await?;
        let open: Vec<String> = sqlx::query_scalar(
            "select concat_ws(' ', p.step, p.part, 'seq', p.seq, 'owner', p.owner, 'lease of', l.owner, 'for',
                 timestampdiff(microsecond, utc_timestamp(6), l.until) div 1000, 'ms, taken', taken, 'vanished', vanished, 'sending', sending)
             from batchwright_part p left join batchwright_lease l using (run, step, part)
                 join batchwright_run r using (run)
             where job = 'chaos' and `key` = ? and not done order by p.step, p.part",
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

    #[cfg(test)]
    async fn for_tests(server: &str) -> Result<String> {
        let (_, database) = server.rsplit_once('/').unwrap_or((server, ""));
        let name = database.split('?').next().unwrap_or(database);
        let pool = MySqlPool::connect(server).await?;
        sqlx::raw_sql("create database if not exists chaos")
            .execute(&pool)
            .await?;
        Ok(server.replacen(&format!("/{name}"), "/chaos", usize::from(!name.is_empty())))
    }
}
