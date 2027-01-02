//! Reads the rows of a query, in an order that the engine writes itself (R35).

use super::Pg;
use crate::error::{Error, ErrorKind, Result};
pub use crate::source::ordered::RowKey;
use crate::source::ordered::{Fetched, Ordered, Query, no_page};
use crate::source::sql::{Syntax, Text};
use crate::source::{Fingerprint, Reader, Record, Source};
use serde_json::{Value, json};
use sqlx::encode::IsNull;
use sqlx::postgres::{PgArgumentBuffer, PgArguments, PgPool, PgRow};
use sqlx::{Arguments, AssertSqlSafe, Encode, FromRow, Postgres, Row, SqlSafeStr, Type};
use std::fmt;
use std::marker::PhantomData;
use std::sync::Arc;

const SYNTAX: Syntax = Syntax {
    backslashes: false,
    in_double_quotes: false,
    dollars: true,
    nested_comments: true,
    as_in_mysql: false,
};

impl From<&Pg> for PgPool {
    fn from(store: &Pg) -> Self {
        store.pool().clone()
    }
}

impl From<Pg> for PgPool {
    fn from(store: Pg) -> Self {
        store.pool().clone()
    }
}

/// Reads the rows of a query, page after page. The engine writes the `order by` and where each page begins, so neither can be missing or
/// wrong, as it can in a query for [`pages`](crate::pages).
///
/// ```no_run
/// # use batchwright::{Cx, Result};
/// use batchwright::postgres::{Pg, PgTx, rows};
///
/// #[derive(sqlx::FromRow)]
/// struct Order { id: i64, amount: i64 }
///
/// # async fn job(cx: Cx<PgTx>, store: &Pg, day: &str) -> Result<()> {
/// let orders = rows::<Order>(store, "select id, amount from orders where day = $1::date").bind(day).key("id");
/// cx.step("copy").read(orders).write(async |tx, orders| Ok(())).await?;
/// # Ok(()) }
/// ```
///
/// `db` is the store of the job, or a pool (`pool.clone()`). Each page is a statement of its own, on a connection of the pool.
///
/// # The key
///
/// The rows are sorted by the columns that [`key`](Rows::key) names. Together they have to be another value in every row, such as the
/// primary key. Two rows with the same key, or one without a value there, end every start with an error before one of them is used.
///
/// The key needs an index. With one, each page goes straight to its first row, however many come before it. Without one, the database
/// reads and sorts all rows that are left, for every page.
///
/// No page would show a row without a value in its key. So the database looks for one before the first page and after the last one. With
/// an index for each column, or with `not null` from PostgreSQL 17 on, it knows at once that there is none. Otherwise it goes through
/// all rows for that, which takes about a second for every ten million.
///
/// # The query
///
/// It can be any `select`, also one with joins. The engine puts it into another one:
/// `select .. from (your query) where .. order by .. limit ..`. So leave out its own `order by`, which costs time and changes nothing.
/// A `limit` or a window function in it is computed anew for each page.
///
/// A query that is only known when the program runs has to be marked, as in sqlx itself. Values belong into [`bind`](Rows::bind):
///
/// ```no_run
/// # use batchwright::postgres::{Pg, Rows, rows};
/// # fn all(store: &Pg, table: &str) -> Rows<(i64, i64)> {
/// let sql = format!("select id, amount from {table} where amount > $1");
/// rows(store, sqlx::AssertSqlSafe(sql)).bind(100_i64).key("id")
/// # }
/// ```
///
/// A run remembers the query, its keys and a fingerprint of the values, and is not carried on with others (R28). Spaces and comments do
/// not count. A row that does not fit the type is a record that cannot be read, and is set aside up to the
/// [limit](crate::Reading::max_rejects).
///
/// # Rows that are written meanwhile
///
/// Each page shows the table as it is at that moment. A row that appears behind the place where the job is by then is passed over, and
/// nobody notices. This also happens with an `id` that the database counts up: it is drawn when the row is written, but the row is only
/// there for others once its transaction has ended. So give the query an upper limit below which nothing can appear any more. It has to
/// be the same in every start, so take it from the parameters or the key of the run, and not from the clock:
///
/// ```no_run
/// # use batchwright::{Cx, Result};
/// # use batchwright::postgres::{Pg, PgTx, rows};
/// # async fn job(cx: Cx<PgTx>, store: &Pg, day: &str) -> Result<()> {
/// // `day` is the key of the run, and the job begins an hour after its end.
/// let sql = "select id, amount from orders where at >= $1::date and at < $1::date + 1";
/// let orders = rows::<(i64, i64)>(store, sql).bind(day).key("id");
/// # cx.step("copy").read(orders).write(async |tx, orders| Ok(())).await?;
/// # Ok(()) }
/// ```
#[doc(alias("JdbcCursorItemReader", "JdbcPagingItemReader"))]
#[doc(alias("keyset", "query", "select"))]
pub fn rows<T>(db: impl Into<PgPool>, query: impl SqlSafeStr) -> Rows<T> {
    Rows {
        pool: db.into(),
        query: query.into_sql_str().as_str().into(),
        keys: vec![],
        values: Ok(PgArguments::default()),
        fingerprint: Fingerprint::default(),
        page: 1000,
        row: PhantomData,
    }
}

/// Made by [`rows`].
#[must_use = "nothing is read until a step gets it with `read`"]
pub struct Rows<T> {
    pool: PgPool,
    query: Arc<str>,
    /// The names of some of its columns.
    keys: Vec<String>,
    /// What is bound to the query, or why one of these values cannot be sent.
    values: Result<PgArguments, String>,
    /// That of the values.
    fingerprint: Fingerprint,
    page: u32,
    row: PhantomData<fn() -> T>,
}

impl<T> Rows<T> {
    /// The column that the rows are sorted by, as it is called in the result of the query. Capital letters count. There has to be one.
    ///
    /// If it has the same value in several rows, name another one behind it, and so on: `.key("at").key("id")`. The index then needs
    /// both, in this order.
    pub fn key(mut self, column: impl Into<String>) -> Self {
        self.keys.push(column.into());
        self
    }

    /// The value for `$1` in the query, then the one for `$2`, and so on. It is encoded at once, so it can be borrowed.
    pub fn bind<'q, V>(mut self, value: V) -> Self
    where
        V: Encode<'q, Postgres> + Type<Postgres>,
    {
        // What goes to the server tells one value from another. Not its type, because each version of the driver can call that differently.
        let mut sent = PgArgumentBuffer::default();
        let bound = value.encode_by_ref(&mut sent).and_then(|is_null| {
            self.fingerprint.add_piece(match is_null {
                IsNull::Yes => b"null",
                IsNull::No => b"value",
            });
            self.fingerprint.add_piece(&sent);
            self.values
                .as_mut()
                .map_or(Ok(()), |values| values.add(value))
        });
        if let (Err(error), Ok(_)) = (bound, &self.values) {
            self.values = Err(error.to_string());
        }
        self
    }

    /// How many rows are fetched at once. 1000 unless set.
    ///
    /// It has nothing to do with the size of a [chunk](crate::Reading::chunks), and can be another one in every start.
    pub fn page(mut self, rows: u32) -> Self {
        self.page = rows;
        self
    }

    /// Refuses what cannot work, however often it is tried.
    fn checked(&self) -> Result<(Text, PgArguments), Error> {
        if self.keys.is_empty() {
            let what =
                "`rows` needs a key that is another one in every row, such as `.key(\"id\")`";
            return Err(Error::new(ErrorKind::Misuse, what));
        }
        if self.page == 0 {
            return Err(no_page());
        }
        let values = self.values.clone().map_err(|why| {
            let what = format!("a value that is bound to the query cannot be sent: {why}");
            Error::new(ErrorKind::Misuse, what)
        })?;
        Ok((Text::new(&self.query, &SYNTAX)?, values))
    }
}

impl<T> Clone for Rows<T> {
    fn clone(&self) -> Self {
        Rows {
            pool: self.pool.clone(),
            query: Arc::clone(&self.query),
            keys: self.keys.clone(),
            values: self.values.clone(),
            fingerprint: self.fingerprint.clone(),
            page: self.page,
            row: PhantomData,
        }
    }
}

/// Without the values, because these can be personal data.
impl<T> fmt::Debug for Rows<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Rows")
            .field("query", &self.query)
            .field("keys", &self.keys)
            .field("page", &self.page)
            .finish_non_exhaustive()
    }
}

impl<T> Source for Rows<T>
where
    T: for<'r> FromRow<'r, PgRow> + Send,
{
    type Item = T;
    type Position = RowKey;
    type Reader = RowsReader<T>;
    const EXACT: bool = true;
    const SURE: bool = true;

    async fn describe(&self) -> Result<Value> {
        let (text, _) = self.checked()?;
        let (key, bound) = (&self.keys, self.fingerprint.text());
        Ok(json!({ "rows": { "query": text.words, "key": key, "bound": bound } }))
    }

    async fn open(&self, after: Option<RowKey>) -> Result<RowsReader<T>> {
        let (text, values) = self.checked()?;
        let select = Select::new(&self.pool, &text, &self.keys, values).await?;
        let after = after.map(|RowKey(key)| key);
        let ordered = Ordered::new(select, &self.keys, self.page, after);
        Ok(RowsReader(ordered))
    }
}

/// Reads [`Rows`].
pub struct RowsReader<T>(Ordered<Select, T>);

impl<T> fmt::Debug for RowsReader<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RowsReader").finish_non_exhaustive()
    }
}

impl<T> Reader for RowsReader<T>
where
    T: for<'r> FromRow<'r, PgRow> + Send,
{
    type Item = T;
    type Position = RowKey;

    async fn next(&mut self) -> Result<Option<Record<T, RowKey>>> {
        let next = self.0.next().await?;
        Ok(next.map(|(row, key)| (row, RowKey(key))))
    }
}

/// The query inside of one that puts its rows in order.
struct Select {
    pool: PgPool,
    values: PgArguments,
    /// `from (..) batchwright_rows`
    from: String,
    keys: Vec<Key>,
}

struct Key {
    /// As a column of `batchwright_rows`.
    column: String,
    /// The same as a text.
    text: String,
    /// What casts that back.
    kind: String,
}

/// The name of the type of a column, and that of the one it is made of if it is a domain.
const KIND: &str = "(select array[
        format('%I.%I', n.nspname, t.typname), format_type(coalesce(nullif(t.typbasetype, 0), t.oid), null)
    ] from pg_catalog.pg_type t join pg_catalog.pg_namespace n on n.oid = t.typnamespace where t.oid = pg_typeof(none.key_";

impl Select {
    async fn new(
        pool: &PgPool,
        query: &Text,
        keys: &[String],
        values: PgArguments,
    ) -> Result<Self> {
        // On lines of its own, because it can end with a comment.
        let from = format!("from (\n{}\n) batchwright_rows", query.inside);
        let keys = keys.iter().map(|key| key.replace('"', "\"\""));
        let columns: Vec<_> = keys
            .map(|key| format!("batchwright_rows.\"{key}\""))
            .collect();

        // Nothing is read for this. The types are known before the first row is.
        let named = columns.iter().enumerate();
        let named = list(named.map(|(n, column)| format!("{column} as key_{n}")));
        let kinds = list((0..columns.len()).map(|n| format!("{KIND}{n}))")));
        let sql = format!(
            "select {kinds} from (values (1)) one left join (select {named} {from} limit 0) none on true"
        );
        let found = sqlx::query_with(AssertSqlSafe(sql), values.clone());
        let found = found.fetch_one(pool).await?;
        let keys = columns.into_iter().enumerate().map(|(n, column)| {
            let [kind, base]: [String; 2] = found.try_get(n)?;
            // How a time looks as a text is up to the settings of the session, and another one can read it as another time. As JSON it is
            // always the same.
            let text = match base == "date" || base.starts_with("timestamp ") {
                true => format!("to_json({column}) #>> '{{}}'"),
                false => format!("{column}::text"),
            };
            Ok(Key { column, text, kind })
        });
        let keys = keys.collect::<Result<_, sqlx::Error>>()?;
        let pool = pool.clone();
        Ok(Select {
            pool,
            values,
            from,
            keys,
        })
    }

    fn sql(&self, is_first: bool, most: usize) -> String {
        let keys = || self.keys.iter();
        // With names of their own, or the row would have two columns that are called `id`.
        let texts = keys().enumerate();
        let texts = list(texts.map(|(n, key)| format!("{} as batchwright_key_{n}", key.text)));
        let columns = list(keys().map(|key| key.column.clone()));
        let before = list(keys().map(|key| format!("lag({}) over by_key", key.column)));
        let place = match is_first {
            true => String::new(),
            false => {
                let last = keys().zip(self.values.len() + 1..);
                let last = last.map(|(key, n)| format!("${n}::text::{}", key.kind));
                format!("where ({columns}) > ({})", list(last))
            }
        };
        let from = &self.from;
        format!(
            "select batchwright_rows.*, {texts}, coalesce(({columns}) = ({before}), false) as batchwright_same {from} {place} \
             window by_key as (order by {columns}) order by {columns} limit {most}"
        )
    }
}

fn list(all: impl Iterator<Item = String>) -> String {
    all.collect::<Vec<_>>().join(", ")
}

impl<T> Query<T> for Select
where
    T: for<'r> FromRow<'r, PgRow> + Send,
{
    const GAP: &'static str = "a row without a value in its key";

    async fn after(&mut self, key: Option<&[String]>, most: usize) -> Result<Vec<Fetched<T>>> {
        let sql = self.sql(key.is_none(), most);
        let mut values = self.values.clone();
        for key in key.unwrap_or_default() {
            values.add(key)?;
        }
        let rows = sqlx::query_with(AssertSqlSafe(sql), values);
        let rows = rows.fetch_all(&self.pool).await?;
        let keys = self.keys.len();
        let rows = rows.iter().map(|row| {
            // Ours are behind those of the query.
            let first = row.len() - keys - 1;
            let key = (first..first + keys).map(|n| row.try_get(n));
            Ok(Fetched {
                item: T::from_row(row).map_err(Into::into),
                key: key.collect::<Result<_, _>>()?,
                is_same: row.try_get(first + keys)?,
            })
        });
        rows.collect()
    }

    async fn has_gaps(&mut self) -> Result<bool> {
        let gaps = self.keys.iter();
        let gaps: Vec<_> = gaps.map(|key| format!("{} is null", key.column)).collect();
        let (from, gaps) = (&self.from, gaps.join(" or "));
        let sql = format!("select exists (select {from} where {gaps})");
        let found = sqlx::query_scalar_with(AssertSqlSafe(sql), self.values.clone());
        Ok(found.fetch_one(&self.pool).await?)
    }
}
