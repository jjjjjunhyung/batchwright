//! The connections of the engine.

use super::statements::ABOUT;
use crate::Result;
use crate::store::{Room, Rooms};
use sqlx::{AssertSqlSafe, Connection, PgConnection, PgPool, Row};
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

/// Connections that only the engine uses.
///
/// They do not come from the pool, because it waits without an end for a connection that goes silent
/// while it comes back, and its place stays taken for as long (R15). A job can also use up the pool.
#[derive(Debug)]
pub(crate) struct Connections {
    pool: PgPool,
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
}

/// The place of a connection for calls that come one after the other.
#[derive(Debug, Default)]
pub(crate) struct Own(tokio::sync::Mutex<Option<PgConnection>>);

#[derive(Debug)]
struct Idle {
    connection: PgConnection,
    made: Made,
    since: Instant,
}

/// What is known about a connection from its beginning.
#[derive(Debug)]
struct Made {
    at: Instant,
    /// The settings of its session.
    settings: String,
}

/// What a connection says about itself.
struct About {
    process: Process,
    settings: String,
}

/// The process of the server that works for a connection. Another one can have its number later, but hardly after
/// the same start of the server.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Process {
    pub number: i32,
    pub server: i64,
}

/// The connection of such a place. Like the others it goes [`back`](InUse::back) after the last answer.
pub(crate) struct InUse<'a> {
    connection: PgConnection,
    place: MutexGuard<'a, Option<PgConnection>>,
}

/// A connection, for one call or one transaction. It goes [`back`](Lent::back) after the last answer. If
/// the call is cut off before that, the connection is thrown away.
#[derive(Debug)]
pub(crate) struct Lent {
    connection: PgConnection,
    made: Made,
    owner: Arc<Connections>,
    _place: OwnedSemaphorePermit,
}

impl Connections {
    pub fn new(pool: PgPool, rooms: usize) -> Self {
        let rooms = rooms.clamp(1, Semaphore::MAX_PERMITS - OWN);
        Connections {
            pool,
            places: Arc::new(Semaphore::new(rooms + OWN)),
            rooms: Rooms::new(rooms),
            idle: Mutex::default(),
            beats: Own::default(),
            questions: Own::default(),
        }
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Room for one more transaction in which a function of the job works.
    pub async fn room(&self, is_urgent: bool) -> Room {
        self.rooms.room(is_urgent).await
    }

    /// Lends a connection that gives a sign of life. If it is for a transaction, this is the answer to `begin`.
    pub async fn lend(
        self: &Arc<Self>,
        begin: Option<&str>,
    ) -> Result<(Lent, Process), sqlx::Error> {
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
            if let Ok(answer) = timeout(SIGN_OF_LIFE, ask(&mut connection, begin)).await {
                std::mem::forget(silent);
                match answer {
                    Ok(about) if about.settings == made.settings => {
                        return Ok((self.lent(connection, made, place), about.process));
                    }
                    // A function has changed a setting for the whole session. Nobody else must get to feel it.
                    Ok(_) => {
                        let _ = connection.close().await;
                    }
                    Err(_) => {}
                }
            }
        }
        let mut connection = self.connect().await?;
        let at = Instant::now();
        // The transactions of the engine are begun and ended without sqlx, which only hands out those of its
        // pool. From now on it takes the connection for one with a transaction, and makes a savepoint
        // of another one that a function of the job begins.
        std::mem::forget(connection.begin().await?);
        sqlx::raw_sql("rollback").execute(&mut connection).await?;
        let About { process, settings } = ask(&mut connection, begin).await?;
        let made = Made { at, settings };
        Ok((self.lent(connection, made, place), process))
    }

    /// One of the two that are not lent, after a sign of life.
    pub async fn own<'a>(&self, own: &'a Own) -> Result<InUse<'a>, sqlx::Error> {
        let mut place = own.0.lock().await;
        if let Some(mut connection) = place.take()
            && let Ok(Ok(_)) = timeout(SIGN_OF_LIFE, ask(&mut connection, None)).await
        {
            return Ok(InUse { connection, place });
        }
        let connection = self.connect().await?;
        Ok(InUse { connection, place })
    }

    /// What the pool does with a new connection is done with this one, too.
    async fn connect(&self) -> Result<PgConnection, sqlx::Error> {
        let address = (*self.pool.connect_options()).clone();
        let options = self.pool.options().clone();
        let limit = options.get_acquire_timeout().min(CONNECT);
        let options = options.min_connections(0).max_connections(1);
        let pool = options
            .acquire_timeout(limit)
            .connect_lazy_with(address.clone());
        match pool.acquire().await {
            // A pool tries again if the server refuses it, and does not say so in the end.
            Err(sqlx::Error::PoolTimedOut) => {
                let once_more = timeout(SIGN_OF_LIFE, PgConnection::connect_with(&address));
                let refused = once_more.await.ok().and_then(Result::err);
                Err(refused.unwrap_or(sqlx::Error::PoolTimedOut))
            }
            connection => Ok(connection?.detach()),
        }
    }

    fn lent(
        self: &Arc<Self>,
        connection: PgConnection,
        made: Made,
        place: OwnedSemaphorePermit,
    ) -> Lent {
        Lent {
            connection,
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

/// Begins a transaction in the same message, if there is one to begin. The question is one of its own, because after a query a
/// function could not choose the isolation level any more.
async fn ask(connection: &mut PgConnection, begin: Option<&str>) -> Result<About, sqlx::Error> {
    let sql = match begin {
        Some(begin) => format!("begin; {ABOUT}; commit; {begin}"),
        None => ABOUT.into(),
    };
    let row = sqlx::raw_sql(AssertSqlSafe(sql));
    let row = row.fetch_one(connection).await?;
    Ok(About {
        process: Process {
            number: row.try_get(0)?,
            server: row.try_get(1)?,
        },
        settings: row.try_get(2)?,
    })
}

impl Lent {
    pub fn back(self) {
        let Lent {
            connection,
            made,
            owner,
            ..
        } = self;
        let since = Instant::now();
        owner.idle().push(Idle {
            connection,
            made,
            since,
        });
    }

    pub async fn commit(&mut self) -> Result<(), sqlx::Error> {
        sqlx::raw_sql("COMMIT")
            .execute(&mut self.connection)
            .await?;
        Ok(())
    }

    /// Ends the transaction the way the work in it went.
    pub async fn end<T>(mut self, worked: Result<T>) -> Result<T> {
        match &worked {
            Ok(_) => {
                self.commit().await?;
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
        if sqlx::raw_sql("ROLLBACK")
            .execute(&mut self.connection)
            .await
            .is_ok()
        {
            self.back();
        }
    }
}

impl InUse<'_> {
    pub fn back(mut self) {
        *self.place = Some(self.connection);
    }
}

impl Deref for InUse<'_> {
    type Target = PgConnection;
    fn deref(&self) -> &PgConnection {
        &self.connection
    }
}

impl DerefMut for InUse<'_> {
    fn deref_mut(&mut self) -> &mut PgConnection {
        &mut self.connection
    }
}

impl Deref for Lent {
    type Target = PgConnection;
    fn deref(&self) -> &PgConnection {
        &self.connection
    }
}

impl DerefMut for Lent {
    fn deref_mut(&mut self) -> &mut PgConnection {
        &mut self.connection
    }
}
