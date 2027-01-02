//! Reads the rows of a query, in an order that the engine writes itself (R35).

use super::Mysql;
use crate::error::{Error, ErrorKind, Result};
pub use crate::source::ordered::RowKey;
use crate::source::ordered::{Fetched, Ordered, Query, no_page};
use crate::source::sql::{Syntax, Text};
use crate::source::{Fingerprint, Reader, Record, Source};
use serde_json::{Value, json};
use sqlx::encode::IsNull;
use sqlx::mysql::{MySqlArguments, MySqlPool, MySqlRow, MySqlTypeInfo};
use sqlx::{
    Arguments, AssertSqlSafe, Column, Encode, FromRow, MySql, Row, SqlSafeStr, Type, TypeInfo,
};
use std::fmt;
use std::marker::PhantomData;
use std::sync::Arc;

impl From<&Mysql> for MySqlPool {
    fn from(store: &Mysql) -> Self {
        store.pool().clone()
    }
}

impl From<Mysql> for MySqlPool {
    fn from(store: Mysql) -> Self {
        store.pool().clone()
    }
}

/// Reads the rows of a query, page after page. The engine writes the `order by` and where each page begins, so neither can be missing or
/// wrong, as it can in a query for [`pages`](crate::pages).
///
/// ```no_run
/// # use batchwright::{Cx, Result};
/// use batchwright::mysql::{Mysql, MysqlTx, rows};
///
/// #[derive(sqlx::FromRow)]
/// struct Order { id: i64, amount: i64 }
///
/// # async fn job(cx: Cx<MysqlTx>, store: &Mysql, day: &str) -> Result<()> {
/// let orders = rows::<Order>(store, "select id, amount from orders where day = ?").bind(day).key("id");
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
/// The database says which keys are the same: `a` and `A` are, in most collations.
///
/// The key needs an index. With one, each page goes straight to its first row, however many come before it. Without one, the database
/// reads and sorts all rows that are left, for every page.
///
/// No page would show a row without a value in its key. So the database looks for one before the first page and after the last one. If the
/// columns are `not null`, it knows at once that there is none. Otherwise it goes through all rows for that, unless each has an index.
///
/// Numbers, texts, bytes and times can be keys. Not so a `float`, an `enum`, a `set` or a `json`, which the database sorts and compares by
/// different rules, or cannot write without a loss. Four more things end every start with an error:
///
/// - a text or bytes that are longer than what the server sorts by, which is 1024 bytes unless `max_sort_length` says something else,
/// - a date that the server does not take for one, such as `0000-00-00` in MySQL,
/// - a text in MariaDB whose collation looks at accents and at case, which ends with `_as_cs`. Without an index this server sorts it wrong,
/// - a `timestamp`, if the connections have a time zone with a name. In summer time an hour of the year comes twice. sqlx sets `+00:00`
///   unless the program says something else.
///
/// # The query
///
/// It can be any `select`, also one with joins. The engine puts it into another one:
/// `select .. from (your query) where .. order by .. limit ..`. So each of its columns needs a name that no other one has. Leave out its
/// own `order by`, which changes nothing. A `limit` or a window function in it is computed anew for each page.
///
/// A query that is only known when the program runs has to be marked, as in sqlx itself. Values belong into [`bind`](Rows::bind):
///
/// ```no_run
/// # use batchwright::mysql::{Mysql, Rows, rows};
/// # fn all(store: &Mysql, table: &str) -> Rows<(i64, i64)> {
/// let sql = format!("select id, amount from {table} where amount > ?");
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
/// # use batchwright::mysql::{Mysql, MysqlTx, rows};
/// # async fn job(cx: Cx<MysqlTx>, store: &Mysql, day: &str) -> Result<()> {
/// // `day` is the key of the run, and the job begins an hour after its end.
/// let sql = "select id, amount from orders where at >= ? and at < date(?) + interval 1 day";
/// let orders = rows::<(i64, i64)>(store, sql).bind(day).bind(day).key("id");
/// # cx.step("copy").read(orders).write(async |tx, orders| Ok(())).await?;
/// # Ok(()) }
/// ```
#[doc(alias("JdbcCursorItemReader", "JdbcPagingItemReader"))]
#[doc(alias("keyset", "query", "select"))]
pub fn rows<T>(db: impl Into<MySqlPool>, query: impl SqlSafeStr) -> Rows<T> {
    Rows {
        pool: db.into(),
        query: query.into_sql_str().as_str().into(),
        keys: vec![],
        values: Ok(MySqlArguments::default()),
        fingerprint: Fingerprint::default(),
        page: 1000,
        row: PhantomData,
    }
}

/// Made by [`rows`].
#[must_use = "nothing is read until a step gets it with `read`"]
pub struct Rows<T> {
    pool: MySqlPool,
    query: Arc<str>,
    /// The names of some of its columns.
    keys: Vec<String>,
    /// What is bound to the query, or why one of these values cannot be sent.
    values: Result<MySqlArguments, String>,
    /// That of the values.
    fingerprint: Fingerprint,
    page: u32,
    row: PhantomData<fn() -> T>,
}

impl<T> Rows<T> {
    /// The column that the rows are sorted by, as it is called in the result of the query. There has to be one.
    ///
    /// If it has the same value in several rows, name another one behind it, and so on: `.key("at").key("id")`. The index then needs
    /// both, in this order.
    pub fn key(mut self, column: impl Into<String>) -> Self {
        self.keys.push(column.into());
        self
    }

    /// The value for the first `?` in the query, then the one for the next, and so on. It is encoded at once, so it can be borrowed.
    pub fn bind<'q, V>(mut self, value: V) -> Self
    where
        V: Encode<'q, MySql> + Type<MySql>,
    {
        // What goes to the server tells one value from another. Not its type, because each version of the driver can call that differently.
        let mut sent = vec![];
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
    async fn checked(&self) -> Result<(Text, MySqlArguments)> {
        if self.keys.is_empty() {
            let what =
                "`rows` needs a key that is another one in every row, such as `.key(\"id\")`";
            return Err(Error::new(ErrorKind::Misuse, what).into());
        }
        if self.page == 0 {
            return Err(no_page().into());
        }
        let values = self.values.clone().map_err(|why| {
            let what = format!("a value that is bound to the query cannot be sent: {why}");
            Error::new(ErrorKind::Misuse, what)
        })?;
        Ok((Text::new(&self.query, &self.syntax().await?)?, values))
    }

    /// What a backslash and a double quote mean is up to the session. It makes no difference for a query without the first of them.
    async fn syntax(&self) -> Result<Syntax> {
        let mode: String = match self.query.contains('\\') {
            true => {
                let mode = sqlx::query_scalar("select @@session.sql_mode");
                mode.fetch_one(&self.pool).await?
            }
            false => String::new(),
        };
        let backslashes = !mode.contains("NO_BACKSLASH_ESCAPES");
        Ok(Syntax {
            backslashes,
            in_double_quotes: backslashes && !mode.contains("ANSI_QUOTES"),
            dollars: false,
            nested_comments: false,
            as_in_mysql: true,
        })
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
    T: for<'r> FromRow<'r, MySqlRow> + Send,
{
    type Item = T;
    type Position = RowKey;
    type Reader = RowsReader<T>;
    const EXACT: bool = true;
    const SURE: bool = true;

    async fn describe(&self) -> Result<Value> {
        let (text, _) = self.checked().await?;
        let (key, bound) = (&self.keys, self.fingerprint.text());
        Ok(json!({ "rows": { "query": text.words, "key": key, "bound": bound } }))
    }

    async fn open(&self, after: Option<RowKey>) -> Result<RowsReader<T>> {
        let (text, values) = self.checked().await?;
        let after = after.map(|RowKey(key)| key);
        let select = Select::new(&self.pool, &text, &self.keys, values).await?;
        if let Some(key) = &after {
            select.can_go_on_after(key).await?;
        }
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
    T: for<'r> FromRow<'r, MySqlRow> + Send,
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
    pool: MySqlPool,
    values: MySqlArguments,
    /// `from (..) batchwright_rows`
    from: String,
    keys: Vec<Key>,
    /// The names of the keys, for errors.
    names: String,
}

/// A column by which the rows are sorted.
struct Key {
    /// Its name, in backquotes.
    name: String,
    kind: Kind,
}

/// How a value of a key is written as a text, and how that becomes the value again.
enum Kind {
    /// A whole number. What casts the text back.
    Integer(&'static str),
    Decimal,
    Double,
    Date,
    /// A time without a zone. Its type, which has up to six digits for the parts of a second.
    Time(&'static str),
    /// Is stored in UTC and shown in the time zone of the session.
    Timestamp,
    /// In this character set, and compared by this collation.
    Text(String, String),
    Bytes,
}

impl Kind {
    /// Nothing for a type that cannot be a key. The driver calls a text that is compared byte by byte `VARBINARY`, so the collation says
    /// what a string is.
    fn of(info: &MySqlTypeInfo, collation: &str) -> Option<Self> {
        let name = info.name();
        if name.ends_with(" UNSIGNED") {
            return Some(Kind::Integer("unsigned"));
        }
        Some(match name {
            "BOOLEAN" | "TINYINT" | "SMALLINT" | "MEDIUMINT" | "INT" | "BIGINT" => {
                Kind::Integer("signed")
            }
            "YEAR" | "BIT" => Kind::Integer("unsigned"),
            "DECIMAL" => Kind::Decimal,
            "DOUBLE" => Kind::Double,
            "DATE" => Kind::Date,
            "TIME" => Kind::Time("time"),
            "DATETIME" => Kind::Time("datetime"),
            "TIMESTAMP" => Kind::Timestamp,
            "CHAR" | "VARCHAR" | "TINYTEXT" | "TEXT" | "MEDIUMTEXT" | "LONGTEXT" | "BINARY"
            | "VARBINARY" | "TINYBLOB" | "BLOB" | "MEDIUMBLOB" | "LONGBLOB" => {
                // These are sorted by their number in the list of all values, and compared as texts. They look like a `char`, and only the
                // flags tell them apart.
                let flags = format!("{info:?}");
                if ["ENUM", "SET"].iter().any(|flag| flags.contains(flag)) {
                    return None;
                }
                if collation == "binary" {
                    return Some(Kind::Bytes);
                }
                let (set, _) = collation.split_once('_')?;
                let is_name = |c: char| c.is_ascii_alphanumeric() || c == '_';
                let is_name = collation.chars().all(is_name);
                is_name.then(|| Kind::Text(set.into(), collation.into()))?
            }
            _ => return None,
        })
    }

    /// Writes the value as a text, always in the same form.
    fn text(&self, value: &str) -> String {
        match self {
            // A `bit` is a number only if something is done with it.
            Kind::Integer(_) => format!("cast({value} + 0 as char)"),
            Kind::Decimal | Kind::Double | Kind::Date | Kind::Time(_) => {
                format!("cast({value} as char)")
            }
            Kind::Timestamp => {
                format!("cast(convert_tz({value}, @@session.time_zone, '+00:00') as char)")
            }
            Kind::Text(..) => format!("convert({value} using utf8mb4)"),
            Kind::Bytes => format!("hex({value})"),
        }
    }

    /// The value of a text. The server does this once for a statement, so it can look for the value in an index. `digits` are those behind
    /// the point.
    fn value(&self, text: &str, digits: usize) -> String {
        match self {
            Kind::Integer(kind) => format!("cast({text} as {kind})"),
            Kind::Decimal => format!("cast({text} as decimal(65, {digits}))"),
            Kind::Double => format!("cast({text} as double)"),
            Kind::Date => format!("cast({text} as date)"),
            Kind::Time(kind) => format!("cast({text} as {kind}({}))", digits.min(6)),
            Kind::Timestamp => {
                let time = Kind::Time("datetime").value(text, digits);
                format!("convert_tz({time}, '+00:00', @@session.time_zone)")
            }
            Kind::Text(set, collation) => {
                format!("convert({text} using {set}) collate {collation}")
            }
            Kind::Bytes => format!("unhex({text})"),
        }
    }

    /// Whether two values can be the same although their texts are not, as `a` and `A`, or `0` and `-0`. Then the server has to say it.
    fn has_several_texts(&self) -> bool {
        matches!(self, Kind::Double | Kind::Text(..))
    }

    /// What is wrong with this value: 1 if it is not the same after it was a text, and 2 if it is too long to be sorted by all of it.
    /// Before it sorts, a server cuts off what is longer than `max_sort_length`, and then any order is right for it. In MariaDB a character
    /// counts for four bytes. The last bytes can be for the length.
    fn fault(&self, value: &str) -> Option<String> {
        let is_too_long = |length: &str| format!("when {length} > @@max_sort_length - 8 then 2");
        let is_another = |kind: &Kind| {
            let again = kind.value(&kind.text(value), 6);
            format!("when not ({again} <=> {value}) then 1")
        };
        let cases = match self {
            Kind::Integer(_) | Kind::Decimal => return None,
            Kind::Double | Kind::Date | Kind::Time(_) | Kind::Timestamp => is_another(self),
            Kind::Bytes => is_too_long(&format!("length({value})")),
            Kind::Text(..) => {
                let length = format!(
                    "greatest(4 * char_length({value}), coalesce(length(weight_string({value})), 0))"
                );
                format!("{} {}", is_too_long(&length), is_another(self))
            }
        };
        Some(format!(
            "case when {value} is null then 0 {cases} else 0 end"
        ))
    }
}

/// A text that is bound. For a mere `?` MySQL chooses the type by what is done with it, and cuts off a number above 2^63.
const BOUND: &str = "convert(? using utf8mb4)";

/// Whether a server sorts a collation by other rules than it compares it. MariaDB looks at letters, accents and case one after the other, and
/// forgets the last of them if it has no index for the order (tried with all collations of MySQL 8.4 and MariaDB 11.8).
fn is_sorted_wrong(collation: &str, version: &str) -> bool {
    collation.ends_with("_czech_cs")
        || (version.contains("MariaDB") && collation.ends_with("_as_cs"))
}

/// How many digits this number has behind its point.
fn digits(number: &str) -> usize {
    number.split_once('.').map_or(0, |(_, behind)| behind.len())
}

impl Select {
    async fn new(
        pool: &MySqlPool,
        query: &Text,
        keys: &[String],
        values: MySqlArguments,
    ) -> Result<Self> {
        // On lines of its own, because it can end with a comment.
        let from = format!("from (\n{}\n) batchwright_rows", query.inside);
        let names = keys
            .iter()
            .map(|key| format!("`{}`", key.replace('`', "``")));
        let names: Vec<_> = names.collect();

        // Nothing is read for this. The types are known before the first row is.
        let named = names.iter().enumerate();
        let named = list(named.map(|(n, name)| format!("batchwright_rows.{name} as key_{n}")));
        let about =
            list((0..names.len()).map(|n| format!("none.key_{n}, collation(none.key_{n})")));
        let sql = format!(
            "select {about}, @@session.time_zone, version() from (select 1 as one) one left join (select {named} {from} limit 0) none on true"
        );
        let found = sqlx::query_with(AssertSqlSafe(sql), values.clone());
        let found = found.fetch_one(pool).await?;
        let zone: String = found.try_get(2 * names.len())?;
        let version: String = found.try_get(2 * names.len() + 1)?;
        let keys = names.into_iter().enumerate().map(|(n, name)| {
            let collation: String = found.try_get(2 * n + 1)?;
            let info = found.column(2 * n).type_info();
            let kind = Kind::of(info, &collation);
            let kind = kind.ok_or_else(|| {
                refused(format!(
                    "the rows cannot be sorted by {name}. It has the type `{}`, which the database sorts and compares by different rules or \
                     cannot write without a loss. Cast it in the query, or take another key",
                    info.name()
                ))
            })?;
            if matches!(kind, Kind::Text(..)) && is_sorted_wrong(&collation, &version) {
                return Err(refused(format!(
                    "the rows cannot be sorted by {name}. It has the collation `{collation}`, which the server sorts wrong if it does not go by \
                     an index. Say another one in the query, such as `{name} collate utf8mb4_bin as {name}`, or take another key"
                )));
            }
            if matches!(kind, Kind::Timestamp) && !zone.starts_with(['+', '-']) {
                return Err(refused(format!(
                    "the key {name} is a `timestamp`, and the connections have the time zone `{zone}`. With summer time an hour of the year \
                     comes twice, so they need one like `+00:00`, which sqlx sets unless the program says something else"
                )));
            }
            Ok(Key { name, kind })
        });
        let keys = keys.collect::<Result<Vec<_>>>()?;
        let names = list(keys.iter().map(|key| key.name.clone()));
        let pool = pool.clone();
        Ok(Select {
            pool,
            values,
            from,
            keys,
            names,
        })
    }

    /// Refuses a position that is another value, or none, for these sessions. No row would come after it, which would look like the end.
    async fn can_go_on_after(&self, key: &[String]) -> Result<()> {
        if key.len() != self.keys.len() {
            return Err(refused(format!(
                "the position has {} values, and the key has {}",
                key.len(),
                self.keys.len()
            )));
        }
        let same = self.keys.iter().zip(key).map(|(Key { kind, .. }, text)| {
            let again = kind.text(&format!("({})", kind.value(BOUND, digits(text))));
            format!("{again} <=> {BOUND} collate utf8mb4_bin")
        });
        let same: Vec<_> = same.collect();
        let sql = format!("select cast({} as signed)", same.join(" and "));
        let asked = key
            .iter()
            .flat_map(|text| [text, text])
            .fold(sqlx::query_scalar(AssertSqlSafe(sql)), |asked, text| {
                asked.bind(text)
            });
        let is_same: i64 = asked.fetch_one(&self.pool).await?;
        match is_same {
            0 => Err(self.changes("where reading goes on")),
            _ => Ok(()),
        }
    }

    fn changes(&self, what: &str) -> crate::BoxError {
        refused(format!(
            "{what} (`{}`) is not the same any more after it was written as a text and read again. Cast it in the query, or take another key",
            self.names.replace('`', "")
        ))
    }

    fn too_long(&self) -> crate::BoxError {
        refused(format!(
            "a row has a value in its key (`{}`) that is longer than what the server sorts by, so its place in the order is not sure. Take \
             another key, or let the connections have a higher `max_sort_length`",
            self.names.replace('`', "")
        ))
    }

    /// Whether a row comes after the key with these values, one for each key and each time that it is asked for.
    fn is_after(&self, table: &str, value: impl Fn(usize) -> String) -> (String, Vec<usize>) {
        // `(a, b) > (?, ?)` would say the same, but a server does not look for that in an index.
        let (mut ways, mut bound) = (vec![], vec![]);
        for n in 0..self.keys.len() {
            let mut all: Vec<_> = (0..n)
                .map(|before| format!("{table}.{} = {}", self.keys[before].name, value(before)))
                .collect();
            all.push(format!("{table}.{} > {}", self.keys[n].name, value(n)));
            bound.extend(0..=n);
            ways.push(format!("({})", all.join(" and ")));
        }
        (ways.join(" or "), bound)
    }

    /// The statement for a page, and which value of the key belongs to each place behind those of the query.
    fn sql(&self, after: Option<&[String]>, most: usize) -> (String, Vec<usize>) {
        let keys = || self.keys.iter().enumerate();
        let of_rows = |key: &Key| format!("batchwright_rows.{}", key.name);
        // With names of their own, or the row would have two columns that are called `id`.
        let texts =
            list(keys().map(|(n, key)| {
                format!("{} as batchwright_key_{n}", key.kind.text(&of_rows(key)))
            }));
        let faults = keys().filter_map(|(_, key)| key.kind.fault(&of_rows(key)));
        let faults = list(faults.chain(["0".into(), "0".into()]));
        let (place, bound) = match after {
            None => (String::new(), vec![]),
            Some(last) => {
                let value = |n: usize| self.keys[n].kind.value(BOUND, digits(&last[n]));
                let (place, bound) = self.is_after("batchwright_rows", value);
                (format!("where {place}"), bound)
            }
        };
        let (from, order) = (&self.from, list(keys().map(|(_, key)| of_rows(key))));
        let page = format!(
            "select batchwright_rows.*, {texts}, greatest({faults}) as batchwright_fault {from} {place} order by {order} limit {most}"
        );
        if !self.keys.iter().any(|key| key.kind.has_several_texts()) {
            return (page, bound);
        }
        let of_page = |key: &Key| format!("batchwright_page.{}", key.name);
        let order = list(keys().map(|(_, key)| of_page(key)));
        let before = |n: usize| format!("lag({}) over by_key", of_page(&self.keys[n]));
        let same = keys().map(|(n, key)| format!("{} = {}", of_page(key), before(n)));
        let same: Vec<_> = same.collect();
        let (is_after, _) = self.is_after("batchwright_page", before);
        let sql = format!(
            "select batchwright_page.*, coalesce({}, 0) as batchwright_same, coalesce({is_after}, 1) as batchwright_after from (
                {page}
            ) batchwright_page window by_key as (order by {order}) order by {order}",
            same.join(" and ")
        );
        (sql, bound)
    }
}

fn refused(what: String) -> crate::BoxError {
    Error::new(ErrorKind::Misuse, what).into()
}

fn list(all: impl Iterator<Item = String>) -> String {
    all.collect::<Vec<_>>().join(", ")
}

impl<T> Query<T> for Select
where
    T: for<'r> FromRow<'r, MySqlRow> + Send,
{
    const GAP: &'static str = "a row without a value in its key";

    async fn after(&mut self, key: Option<&[String]>, most: usize) -> Result<Vec<Fetched<T>>> {
        let (sql, bound) = self.sql(key, most);
        let mut values = self.values.clone();
        for n in bound {
            values.add(&key.unwrap_or_default()[n])?;
        }
        let rows = sqlx::query_with(AssertSqlSafe(sql), values);
        let rows = rows.fetch_all(&self.pool).await?;
        let keys = self.keys.len();
        let is_asked = self.keys.iter().any(|key| key.kind.has_several_texts());
        let mut fetched: Vec<Fetched<T>> = Vec::with_capacity(rows.len());
        for row in &rows {
            // Ours are behind those of the query.
            let first = row.len() - keys - if is_asked { 3 } else { 1 };
            let key = (first..first + keys).map(|n| row.try_get::<Option<String>, _>(n));
            let key = key.collect::<Result<Vec<_>, _>>()?;
            match row.try_get::<i64, _>(first + keys)? {
                0 => {}
                2 => return Err(self.too_long()),
                _ => return Err(self.changes("a value in the key of a row")),
            }
            let is_same = match is_asked {
                true => row.try_get::<i64, _>(first + keys + 1)? != 0,
                false => fetched.last().is_some_and(|before| before.key == key),
            };
            if is_asked && !is_same && row.try_get::<i64, _>(first + keys + 2)? == 0 {
                return Err(refused(format!(
                    "the database sorts the key (`{}`) by other rules than it compares it. Take another one",
                    self.names.replace('`', "")
                )));
            }
            fetched.push(Fetched {
                item: T::from_row(row).map_err(Into::into),
                key,
                is_same,
            });
        }
        Ok(fetched)
    }

    async fn has_gaps(&mut self) -> Result<bool> {
        let gaps = self.keys.iter();
        let gaps = gaps.map(|key| format!("batchwright_rows.{} is null", key.name));
        let (from, gaps) = (&self.from, gaps.collect::<Vec<_>>().join(" or "));
        let sql = format!("select exists (select 1 {from} where {gaps})");
        let found = sqlx::query_scalar_with(AssertSqlSafe(sql), self.values.clone());
        let found: i64 = found.fetch_one(&self.pool).await?;
        Ok(found != 0)
    }
}
