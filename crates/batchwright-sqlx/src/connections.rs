//! The connections of the engine.

use batchwright::Result;
use sqlx::postgres::PgRow;
use sqlx::{AssertSqlSafe, Connection, PgConnection, PgPool};
use std::ops::{Deref, DerefMut};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tokio::sync::{MutexGuard, OwnedSemaphorePermit, Semaphore};
use tokio::time::{Instant, timeout};

/// How long a connection that was there before has for its first answer.
const SIGN_OF_LIFE: Duration = Duration::from_secs(5);

/// Connections that only the engine uses, as many at the same time as the pool may have and two more.
///
/// They do not come from the pool, because it waits without an end for a connection that goes silent
/// while it comes back, and its place stays taken for as long (R15). A job can also use up the pool.
#[derive(Debug)]
pub(crate) struct Connections {
    pool: PgPool,
    places: Arc<Semaphore>,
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
    made: Instant,
    since: Instant,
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
    made: Instant,
    owner: Arc<Connections>,
    _place: OwnedSemaphorePermit,
}

impl Connections {
    pub fn new(pool: PgPool) -> Self {
        let places = pool.options().get_max_connections().max(1);
        Connections {
            pool,
            places: Arc::new(Semaphore::new(places as usize)),
            idle: Mutex::default(),
            beats: Own::default(),
            questions: Own::default(),
        }
    }

    /// Lends a connection that gives a sign of life. If it is for a transaction, this is the answer to
    /// `begin`, which comes back with its first row.
    pub async fn lend(
        self: &Arc<Self>,
        begin: Option<&str>,
    ) -> Result<(Lent, Option<PgRow>), sqlx::Error> {
        let place = Arc::clone(&self.places).acquire_owned();
        let place = timeout(self.pool.options().get_acquire_timeout(), place).await;
        let place = place.map_err(|_| sqlx::Error::PoolTimedOut)?;
        let place = place.map_err(|_| sqlx::Error::PoolClosed)?;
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
                if let Ok(row) = answer {
                    return Ok((self.lent(connection, made, place), row));
                }
            }
        }
        let mut connection = self.connect().await?;
        let made = Instant::now();
        // The transactions of the engine are begun and ended without sqlx, which only hands out those of its
        // pool. From now on it takes the connection for one with a transaction, and makes a savepoint
        // of another one that a function of the job begins.
        std::mem::forget(connection.begin().await?);
        sqlx::raw_sql("rollback").execute(&mut connection).await?;
        let row = ask(&mut connection, begin).await?;
        Ok((self.lent(connection, made, place), row))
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
        let options = self.pool.options().clone();
        let options = options.min_connections(0).max_connections(1);
        let pool = options.connect_lazy_with((*self.pool.connect_options()).clone());
        Ok(pool.acquire().await?.detach())
    }

    fn lent(
        self: &Arc<Self>,
        connection: PgConnection,
        made: Instant,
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
            is_within(one.made, options.get_max_lifetime())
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

async fn ask(
    connection: &mut PgConnection,
    begin: Option<&str>,
) -> Result<Option<PgRow>, sqlx::Error> {
    match begin {
        Some(sql) => {
            sqlx::raw_sql(AssertSqlSafe(sql))
                .fetch_optional(connection)
                .await
        }
        None => connection.ping().await.map(|()| None),
    }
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
