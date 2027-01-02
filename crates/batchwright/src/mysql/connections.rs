//! The connections of the engine. Much is as in PostgreSQL, but the sessions are not: here nothing can be set for one transaction only. So
//! the engine sets what it needs for a while, and sets it back together with the end of the transaction.

use crate::shared::random;
use crate::store::{Room, Rooms};
use crate::{Error, ErrorKind, Result};
use futures_util::TryStreamExt;
use futures_util::stream::BoxStream;
use sqlx::mysql::{MySqlPool, MySqlQueryResult, MySqlRow};
use sqlx::{AssertSqlSafe, Connection, Either, MySqlConnection, Row};
use std::ops::{Deref, DerefMut};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tokio::sync::{MutexGuard, OwnedSemaphorePermit, Semaphore};
use tokio::time::{Instant, timeout};

/// How long a connection that was there before has for its first answer.
const SIGN_OF_LIFE: Duration = Duration::from_secs(5);

/// How long it takes at most to find out that there is no way to the server. It is less than the usual lease, so that the
/// reason is known before the engine gives the call up.
pub(crate) const CONNECT: Duration = Duration::from_secs(20);

/// How many connections there are beside those for the functions of the job. One of them is for what a function writes about
/// items that were sent, if there is no other. So the engine always has one for its calls.
const OWN: usize = 2;

/// Ends a transaction, whatever the session does after that by itself (`completion_type`).
pub(crate) const COMMIT: &str = "COMMIT and no chain no release";
pub(crate) const ROLLBACK: &str = "rollback and no chain no release";

/// Connections that only the engine uses.
///
/// They do not come from the pool, because it waits without an end for a connection that goes silent
/// while it comes back, and its place stays taken for as long (R15). A job can also use up the pool.
#[derive(Debug)]
pub(crate) struct Connections {
    pool: MySqlPool,
    /// For everything that takes a connection from here. No call of the engine keeps one for long.
    places: Arc<Semaphore>,
    /// For the transactions in which a function of the job works, as many as the pool may have unless set. One can take hours, so
    /// there are fewer of these than places. Otherwise nothing could be saved or given back until one of them ends (R15).
    rooms: Rooms,
    /// Those that nobody uses, the last one that was used at the end.
    idle: Mutex<Vec<Idle>>,
    /// For the heartbeat, because the parts can use up the others.
    pub beats: Own,
    /// For the question whether a transaction is still there (R15). The heartbeat cannot wait for its answer.
    pub questions: Own,
    /// The names of sessions that were left in the middle of something. The server goes on with a statement although nobody waits for it
    /// any more, or waits for a row without an end, and its own rows stay locked. So the next call ends them.
    left: Mutex<Vec<Arc<str>>>,
}

/// The place of a connection for calls that come one after the other.
#[derive(Debug, Default)]
pub(crate) struct Own(tokio::sync::Mutex<Option<(MySqlConnection, Made)>>);

#[derive(Debug)]
struct Idle {
    connection: MySqlConnection,
    made: Made,
    since: Instant,
}

/// What is known about a connection from its beginning.
#[derive(Debug, Clone)]
pub(crate) struct Made {
    at: Instant,
    /// The name of a lock that only this session has. Its number on the server could be that of another one later, as after a failover.
    name: Arc<str>,
    /// Asks for the settings of its session, with one row as the answer.
    about: Arc<str>,
    /// What the answer was.
    settings: Arc<str>,
    /// Sets back what the engine has set.
    pub restore: Arc<str>,
    /// How many bytes one message can have (`max_allowed_packet`).
    pub most_bytes: usize,
}

/// The connection of such a place. Like the others it goes [`back`](InUse::back) after the last answer.
pub(crate) struct InUse<'a> {
    connection: MySqlConnection,
    made: Made,
    place: MutexGuard<'a, Option<(MySqlConnection, Made)>>,
}

/// A connection, for one call or one transaction. It goes [`back`](Lent::back) after the last answer. If
/// the call is cut off before that, the connection is thrown away.
#[derive(Debug)]
pub(crate) struct Lent {
    /// There until it goes back.
    connection: Option<MySqlConnection>,
    pub made: Made,
    owner: Arc<Connections>,
    _place: OwnedSemaphorePermit,
}

/// What one statement came to.
pub(crate) struct Answer {
    pub rows: Vec<MySqlRow>,
    /// How many rows it has changed.
    pub changed: u64,
}

/// The same for all statements of a message.
pub(crate) type Answers = Vec<Answer>;

/// Answers as they come.
type Stream<'a> = BoxStream<'a, Result<Either<MySqlQueryResult, MySqlRow>, sqlx::Error>>;

/// Sends a message with one or more statements. There must be no data of the user in the text, because the driver shows it in its log.
fn send(connection: &mut MySqlConnection, sql: String) -> Stream<'_> {
    sqlx::raw_sql(AssertSqlSafe(sql)).fetch_many(connection)
}

/// The answers to a message, one after the other. For statements of which a later one can have to wait for somebody else.
///
/// The connection can only be used again after [`end`](Self::end). Until then the driver waits for more.
pub(crate) struct Asked<'a>(Stream<'a>);

impl<'a> Asked<'a> {
    pub fn new(connection: &'a mut MySqlConnection, sql: String) -> Self {
        Asked(send(connection, sql))
    }

    pub async fn next(&mut self) -> Result<Answer, sqlx::Error> {
        let answer = next(&mut self.0).await?;
        answer.ok_or_else(|| sqlx::Error::Protocol("an answer is missing".into()))
    }

    /// Passes over the answers that are left.
    pub async fn end(mut self) -> Result<(), sqlx::Error> {
        while next(&mut self.0).await?.is_some() {}
        Ok(())
    }
}

/// The answer to the next statement.
async fn next(stream: &mut Stream<'_>) -> Result<Option<Answer>, sqlx::Error> {
    let mut rows = vec![];
    while let Some(some) = stream.try_next().await? {
        match some {
            Either::Right(row) => rows.push(row),
            Either::Left(done) => {
                let changed = done.rows_affected();
                return Ok(Some(Answer { rows, changed }));
            }
        }
    }
    Ok(None)
}

/// The answers that are left. The server stops at the first statement that fails, and the answers of those before it come together with the
/// error.
async fn rest(mut stream: Stream<'_>) -> (Answers, Option<sqlx::Error>) {
    let mut answers = vec![];
    loop {
        match next(&mut stream).await {
            Ok(Some(answer)) => answers.push(answer),
            Ok(None) => return (answers, None),
            Err(e) => return (answers, Some(e)),
        }
    }
}

/// What all statements of a message came to, up to the first one that has failed.
pub(crate) async fn ask_all(
    connection: &mut MySqlConnection,
    sql: String,
) -> (Answers, Option<sqlx::Error>) {
    rest(send(connection, sql)).await
}

/// The same if all of them have to work.
pub(crate) async fn ask(
    connection: &mut MySqlConnection,
    sql: String,
) -> Result<Answers, sqlx::Error> {
    match ask_all(connection, sql).await {
        (answers, None) => Ok(answers),
        (_, Some(e)) => Err(e),
    }
}

impl Connections {
    pub fn new(pool: MySqlPool, rooms: usize) -> Self {
        let rooms = rooms.clamp(1, Semaphore::MAX_PERMITS - OWN);
        Connections {
            pool,
            places: Arc::new(Semaphore::new(rooms + OWN)),
            rooms: Rooms::new(rooms),
            idle: Mutex::default(),
            beats: Own::default(),
            questions: Own::default(),
            left: Mutex::default(),
        }
    }

    pub fn pool(&self) -> &MySqlPool {
        &self.pool
    }

    /// Room for one more transaction in which a function of the job works.
    pub async fn room(&self, is_urgent: bool) -> Room {
        self.rooms.room(is_urgent).await
    }

    /// Lends a connection that gives a sign of life, and sends these statements together with the question for it. Returns their answers
    /// as well.
    pub async fn lend(self: &Arc<Self>, first: &str) -> Result<(Lent, Answers)> {
        let place = Arc::clone(&self.places).acquire_owned().await;
        let place = place.expect("nobody closes it");
        while let Some(Idle {
            mut connection,
            made,
            ..
        }) = self.last_used()
        {
            // The others are connections to the same server, and it would take as long with each.
            let silent = Silent(self);
            let mut stream = send(&mut connection, made.question(first));
            let Ok(sign) = timeout(SIGN_OF_LIFE, next(&mut stream)).await else {
                continue;
            };
            std::mem::forget(silent);
            let Ok(Some(about)) = sign else {
                continue;
            };
            // From here on it can wait for somebody else, and that says nothing about the connection.
            let (answers, error) = rest(stream).await;
            if !made.is_same(&about) {
                // A function has changed a setting for the whole session. Nobody else must get to feel it.
                let _ = connection.close().await;
                continue;
            }
            if let Some(error) = error {
                return Err(error.into());
            }
            self.end_left(&mut connection).await;
            return Ok((self.lent(connection, made, place), answers));
        }
        let (mut connection, made) = self.connect().await?;
        // The transactions of the engine are begun and ended without sqlx, which only hands out those of its
        // pool. From now on it takes the connection for one with a transaction, and makes a savepoint
        // of another one that a function of the job begins.
        std::mem::forget(connection.begin_with("start transaction").await?);
        ask(&mut connection, format!("{ROLLBACK}; {}", made.restore)).await?;
        self.end_left(&mut connection).await;
        let answers = match first {
            "" => vec![],
            first => ask(&mut connection, first.into()).await?,
        };
        Ok((self.lent(connection, made, place), answers))
    }

    /// One of the two that are not lent, after a sign of life.
    pub async fn own<'a>(&self, own: &'a Own) -> Result<InUse<'a>> {
        let mut place = own.0.lock().await;
        if let Some((mut connection, made)) = place.take() {
            let asked = ask(&mut connection, made.question(""));
            if let Ok(Ok(answers)) = timeout(SIGN_OF_LIFE, asked).await
                && made.is_same(&answers[0])
            {
                self.end_left(&mut connection).await;
                return Ok(InUse {
                    connection,
                    made,
                    place,
                });
            }
        }
        let (mut connection, made) = self.connect().await?;
        // Nobody waits long for a row here. The heartbeat is made again soon, and passes over the leases that somebody has.
        let set = "set session autocommit = 1, session innodb_lock_wait_timeout = 5, session lock_wait_timeout = 5;
            set session transaction isolation level read committed";
        ask(&mut connection, set.into()).await?;
        self.end_left(&mut connection).await;
        Ok(InUse {
            connection,
            made,
            place,
        })
    }

    /// What the pool does with a new connection is done with this one, too.
    async fn connect(&self) -> Result<(MySqlConnection, Made)> {
        let address = (*self.pool.connect_options()).clone();
        let options = self.pool.options().clone();
        let limit = options.get_acquire_timeout().min(CONNECT);
        let options = options.min_connections(0).max_connections(1);
        let pool = options
            .acquire_timeout(limit)
            .connect_lazy_with(address.clone());
        let mut connection = match pool.acquire().await {
            // A pool tries again if the server refuses it, and does not say so in the end.
            Err(sqlx::Error::PoolTimedOut) => {
                let once_more = timeout(SIGN_OF_LIFE, MySqlConnection::connect_with(&address));
                let refused = once_more.await.ok().and_then(std::result::Result::err);
                return Err(refused.unwrap_or(sqlx::Error::PoolTimedOut).into());
            }
            connection => connection?.detach(),
        };
        let made = Made::of(&mut connection).await?;
        Ok((connection, made))
    }

    /// Ends the sessions that were left alone. One that has ended already is an error, which means nothing.
    async fn end_left(&self, connection: &mut MySqlConnection) {
        let left = std::mem::take(&mut *self.left.lock().unwrap_or_else(PoisonError::into_inner));
        for name in left {
            let _ = ask(connection, end_session(&name)).await;
        }
    }

    fn lent(
        self: &Arc<Self>,
        connection: MySqlConnection,
        made: Made,
        place: OwnedSemaphorePermit,
    ) -> Lent {
        Lent {
            connection: Some(connection),
            made,
            owner: Arc::clone(self),
            _place: place,
        }
    }

    /// Those that are too old for the pool are too old here as well.
    fn last_used(&self) -> Option<Idle> {
        let options = self.pool.options();
        let is_within = |since: Instant, limit: Option<Duration>| {
            limit.is_none_or(|limit| since.elapsed() < limit)
        };
        let mut idle = self.idle();
        idle.retain(|one| {
            is_within(one.made.at, options.get_max_lifetime())
                && is_within(one.since, options.get_idle_timeout())
        });
        idle.pop()
    }

    fn idle(&self) -> std::sync::MutexGuard<'_, Vec<Idle>> {
        self.idle.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Throws all idle connections away, unless the one that is asked has answered. The call can also be cut off while it
/// waits for that, if its lease is a short one.
struct Silent<'a>(&'a Connections);

impl Drop for Silent<'_> {
    fn drop(&mut self) {
        self.0.idle().clear();
    }
}

/// Ends the session that has this lock, whatever it is doing, and with it its transaction. The server finds it by the name, so this is never
/// the session of somebody else who has its number on another server after a failover. Every user may end his own sessions.
pub(crate) fn end_session(lock: &str) -> String {
    format!("kill connection is_used_lock({lock})")
}

impl Made {
    /// Gets to know a new connection.
    async fn of(connection: &mut MySqlConnection) -> Result<Self> {
        // Without this the server cuts off a text that is too long, and changes other values that do not fit, without a word.
        let first = "set session sql_mode = if(@@session.sql_mode regexp 'STRICT_TRANS_TABLES|STRICT_ALL_TABLES', @@session.sql_mode,
                concat_ws(',', nullif(@@session.sql_mode, ''), 'STRICT_TRANS_TABLES'));
            select version(), @@session.transaction_isolation, cast(@@session.wait_timeout as char),
                cast(@@session.innodb_lock_wait_timeout as char), cast(@@session.lock_wait_timeout as char),
                cast(@@session.max_allowed_packet as signed), concat_ws(' ', @@session.character_set_client,
                @@session.character_set_connection, @@session.character_set_results)";
        let answers = ask(connection, first.into()).await?;
        let row = &answers[1].rows[0];
        let text = |column: usize| row.try_get::<String, _>(column);
        if text(6)? != "utf8mb4 utf8mb4 utf8mb4" {
            let what = format!(
                "the connections to the database have the character sets {}. They need `utf8mb4`, or texts would be stored in another \
                 form",
                text(6)?
            );
            return Err(Error::new(ErrorKind::Misuse, what).into());
        }
        let limit = match text(0)?.contains("MariaDB") {
            true => "@@session.max_statement_time",
            false => "@@session.max_execution_time",
        };
        // The usual ones of those that change what a statement does. `timestamp` is the time for the session, which goes on by itself
        // unless somebody has set it.
        let about = format!(
            "select concat_ws('|', @@session.sql_mode, @@session.time_zone, @@session.foreign_key_checks, @@session.unique_checks,
                @@session.sql_safe_updates, @@session.sql_select_limit, @@session.character_set_client,
                @@session.character_set_connection, @@session.character_set_results, @@session.collation_connection,
                @@session.group_concat_max_len, @@session.sql_auto_is_null, @@session.lc_time_names, @@session.div_precision_increment,
                @@session.transaction_read_only, {limit}, coalesce(database(), ''), coalesce(current_role(), ''),
                abs(@@session.timestamp - unix_timestamp(sysdate(6))) < 5)"
        );
        let level = text(1)?.replace('-', " ").to_lowercase();
        let [idle, row_lock, lock] = [text(2)?, text(3)?, text(4)?];
        let restore = format!(
            "set session autocommit = 1, session wait_timeout = {idle}, session innodb_lock_wait_timeout = {row_lock},
                session lock_wait_timeout = {lock}; set session transaction isolation level {level}"
        );
        let most_bytes = usize::try_from(row.try_get::<i64, _>(5)?)?;
        let name = format!("'batchwright.session.{:x}'", random());
        // Without it nobody can end the session, but it does its work.
        let _ = ask(connection, format!("do get_lock({name}, 0)")).await;
        let mut made = Made {
            at: Instant::now(),
            name: name.into(),
            about: about.into(),
            settings: "".into(),
            restore: restore.into(),
            most_bytes,
        };
        let answers = ask(connection, made.question("")).await?;
        made.settings = answers[0].rows[0].try_get::<String, _>(0)?.into();
        Ok(made)
    }

    /// Asks for the settings of the session, and has these statements done after that.
    fn question(&self, first: &str) -> String {
        match first {
            "" => self.about.to_string(),
            first => format!("{}; {first}", self.about),
        }
    }

    /// Whether the session still has the settings that it began with.
    fn is_same(&self, about: &Answer) -> bool {
        let settings = about.rows.first().map(|row| row.try_get::<String, _>(0));
        matches!(settings, Some(Ok(settings)) if *settings == *self.settings)
    }
}

impl Lent {
    /// Ends the connection, because something was done in it that nobody else is to feel.
    pub async fn close(mut self) {
        if let Some(connection) = self.connection.take() {
            let _ = connection.close().await;
        }
    }

    pub fn back(mut self) {
        if let Some(connection) = self.connection.take() {
            let since = Instant::now();
            let made = self.made.clone();
            self.owner.idle().push(Idle {
                connection,
                made,
                since,
            });
        }
    }

    /// Ends a transaction of the engine the way the work in it went.
    pub async fn end<T>(mut self, worked: Result<T>) -> Result<T> {
        match &worked {
            Ok(_) => {
                let sql = format!("{COMMIT}; {}", self.made.restore);
                ask(&mut self, sql).await?;
                self.back();
            }
            Err(_) => self.rollback().await,
        }
        worked
    }

    /// The same, but it is also undone if the work says that nothing of it is to stay.
    pub async fn keep_if(self, worked: Result<bool>) -> Result<()> {
        match worked {
            Ok(false) => {
                self.rollback().await;
                Ok(())
            }
            worked => self.end(worked.map(|_| ())).await,
        }
    }

    /// Undoes the transaction. If this fails the connection is broken, and the transaction ends with it.
    pub async fn rollback(mut self) {
        let sql = format!("{ROLLBACK}; {}", self.made.restore);
        if ask(&mut self, sql).await.is_ok() {
            self.back();
        }
    }
}

impl Drop for Lent {
    /// A connection that did not go back is closed. The server does not notice that while it works on a statement.
    fn drop(&mut self) {
        if self.connection.take().is_some() {
            let left = self.owner.left.lock();
            let mut left = left.unwrap_or_else(PoisonError::into_inner);
            left.push(Arc::clone(&self.made.name));
        }
    }
}

impl InUse<'_> {
    pub fn back(mut self) {
        *self.place = Some((self.connection, self.made));
    }
}

impl Deref for InUse<'_> {
    type Target = MySqlConnection;
    fn deref(&self) -> &MySqlConnection {
        &self.connection
    }
}

impl DerefMut for InUse<'_> {
    fn deref_mut(&mut self) -> &mut MySqlConnection {
        &mut self.connection
    }
}

const THERE: &str = "only `back` takes it";

impl Deref for Lent {
    type Target = MySqlConnection;
    fn deref(&self) -> &MySqlConnection {
        self.connection.as_ref().expect(THERE)
    }
}

impl DerefMut for Lent {
    fn deref_mut(&mut self) -> &mut MySqlConnection {
        self.connection.as_mut().expect(THERE)
    }
}
