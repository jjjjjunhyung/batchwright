//! MySQL and MariaDB.

use crate::db::{Db, Hand, REFUSED, Row};
use batchwright::mysql::{Mysql, MysqlTx, pool_options, rows};
use batchwright::{Result, Source};
use sqlx::mysql::{MySqlConnectOptions, MySqlConnection, MySqlPool, MySqlRow};
use sqlx::{AssertSqlSafe as Sql, Connection as _, FromRow, QueryBuilder, Row as _};

#[derive(Clone)]
pub struct MySql {
    options: MySqlConnectOptions,
    store: Mysql,
}

pub struct Connection(MySqlConnection);

impl Connection {
    async fn run(&mut self, sql: &'static str) -> Result<()> {
        sqlx::raw_sql(sql).execute(&mut self.0).await?;
        Ok(())
    }
}

impl Hand for Connection {
    type Link = MySqlConnection;

    async fn begin(&mut self) -> Result<()> {
        self.run("begin").await
    }

    async fn commit(&mut self) -> Result<()> {
        self.run("commit").await
    }

    fn link(&mut self) -> &mut MySqlConnection {
        &mut self.0
    }
}

impl MySql {
    fn pool(&self) -> &MySqlPool {
        self.store.pool()
    }
}

impl FromRow<'_, MySqlRow> for Row {
    fn from_row(row: &MySqlRow) -> Result<Self, sqlx::Error> {
        Ok(Row {
            id: row.try_get("id")?,
            amount: row.try_get("amount")?,
        })
    }
}

/// These servers know no lists that are bound as one value, so each value has a place of its own in the statement.
async fn insert(link: &mut MySqlConnection, into: &str, rows: &[Row]) -> Result<()> {
    let mut insert = QueryBuilder::new(into);
    insert.push_values(rows, |mut values, row| {
        values.push_bind(row.id).push_bind(row.amount);
    });
    insert.build().execute(link).await?;
    Ok(())
}

impl Db for MySql {
    type Tx = MysqlTx;
    type Store = Mysql;
    type Link = MySqlConnection;
    type Hand = Connection;

    const SCHEME: &str = "mysql";

    async fn connect(address: &str, name: &str) -> Result<Self> {
        let options: MySqlConnectOptions = address.parse()?;
        let mut server = MySqlConnection::connect_with(&options).await?;
        let create = Sql(format!("create database if not exists {name}"));
        sqlx::raw_sql(create).execute(&mut server).await?;
        let options = options.database(name);
        let pool = pool_options().max_connections(10);
        let pool = pool.connect_with(options.clone()).await?;
        Ok(MySql {
            options,
            store: Mysql::new(pool),
        })
    }

    #[cfg(test)]
    async fn remove(self) -> Result<()> {
        let name = self.options.get_database().expect("it has one");
        let drop = Sql(format!("drop database {name}"));
        sqlx::raw_sql(drop).execute(self.pool()).await?;
        Ok(())
    }

    fn store(&self) -> &Mysql {
        &self.store
    }

    fn link(tx: &mut MysqlTx) -> &mut MySqlConnection {
        tx
    }

    async fn hand(&self) -> Result<Connection> {
        let connection = MySqlConnection::connect_with(&self.options).await?;
        Ok(Connection(connection))
    }

    async fn name(&self) -> Result<String> {
        let version = sqlx::query_scalar("select version()");
        let version: String = version.fetch_one(self.pool()).await?;
        // Such as `8.4.3` and `11.8.2-MariaDB-ubu2404`.
        let name = match version.contains("MariaDB") {
            true => "MariaDB",
            false => "MySQL",
        };
        let number = version.split('-').next().unwrap_or_default();
        Ok(format!("{name} {number}"))
    }

    async fn prepare(&self, source: &[Row]) -> Result<()> {
        self.store.prepare().await?;
        let tables = "drop table if exists source;
            create table source (id bigint primary key, amount bigint not null) engine = innodb";
        sqlx::raw_sql(tables).execute(self.pool()).await?;
        let mut connection = self.pool().acquire().await?;
        for some in source.chunks(10_000) {
            insert(&mut connection, "insert into source (id, amount) ", some).await?;
        }
        sqlx::raw_sql("analyze table source")
            .execute(self.pool())
            .await?;
        Ok(())
    }

    /// There is no command with which these servers finish what they do later. They are at it all the time.
    async fn clear(&self) -> Result<()> {
        let sql = format!(
            "drop table if exists written, place, bad;
             create table written (id bigint primary key, amount bigint not null check (amount <> {REFUSED})) engine = innodb;
             create table place (what varchar(100) primary key, at bigint not null) engine = innodb;
             create table bad (id bigint primary key, reason text not null) engine = innodb"
        );
        sqlx::raw_sql(Sql(sql)).execute(self.pool()).await?;
        Ok(())
    }

    async fn written(&self) -> Result<(i64, i64)> {
        let written = "select count(*), cast(coalesce(sum(amount), 0) as signed) from written";
        Ok(sqlx::query_as(written).fetch_one(self.pool()).await?)
    }

    fn rows(&self) -> impl Source<Item = Row> {
        rows(&self.store, "select id, amount from source").key("id")
    }

    async fn page(&self, after: i64, rows: usize) -> Result<Vec<Row>> {
        let page = "select id, amount from source where id > ? order by id limit ?";
        let page = sqlx::query_as(page).bind(after).bind(rows as i64);
        Ok(page.fetch_all(self.pool()).await?)
    }

    async fn insert(&self, link: &mut MySqlConnection, rows: &[Row]) -> Result<()> {
        insert(link, "insert into written (id, amount) ", rows).await
    }

    async fn save(&self, link: &mut MySqlConnection, what: &str, at: i64) -> Result<()> {
        let save =
            "insert into place (what, at) values (?, ?) on duplicate key update at = values(at)";
        sqlx::query(save).bind(what).bind(at).execute(link).await?;
        Ok(())
    }

    async fn saved(&self, link: &mut MySqlConnection, what: &str) -> Result<i64> {
        let saved = sqlx::query_scalar("select at from place where what = ?").bind(what);
        Ok(saved.fetch_optional(link).await?.unwrap_or(0))
    }

    /// A statement that fails leaves nothing behind, and the transaction goes on without a savepoint.
    async fn insert_good(&self, hand: &mut Connection, rows: &[Row], at: i64) -> Result<()> {
        hand.begin().await?;
        let mut left = vec![rows];
        while let Some(rows) = left.pop() {
            let Err(reason) = self.insert(hand.link(), rows).await else {
                continue;
            };
            if let [row] = rows {
                sqlx::query("insert into bad (id, reason) values (?, ?)")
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
