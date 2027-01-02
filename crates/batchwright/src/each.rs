//! Writes items one by one behind savepoints, and says of each whether it was written. This is what the databases that have savepoints
//! share. What is different between them is in [`Savepoints`].

use crate::error::{BoxError, Error, Result, Said, find_own, has};
use crate::held::ended;
use crate::shared::cause_of;
use crate::store::Cause;
use std::error::Error as StdError;
use std::iter;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

/// How many items one savepoint is for, as long as nothing fails. PostgreSQL keeps 64 of them for each transaction at hand, and with more
/// of them everybody gets slower.
const GROUP: usize = 100;

/// Nobody else has a savepoint with the name that is made of it, also if this is called inside of itself.
static NUMBER: AtomicU64 = AtomicU64::new(0);

/// What a transaction has to be able to do.
pub(crate) trait Savepoints {
    /// Runs statements that have no answer.
    async fn say(&mut self, sql: String) -> Result<()>;
    /// Whether such a statement has failed because there is no savepoint with this name. Then its transaction has ended.
    fn has_no_savepoint(error: &BoxError) -> bool;
    /// Whose fault an error is, if it is one of this database, see [`Store::cause`](crate::store::Store::cause).
    fn cause(error: &(dyn StdError + 'static)) -> Option<Cause>;
}

/// Calls the function for each item. Only the results of those that say something about their item are in the list. Any other error ends
/// this, and nobody knows what was written then.
///
/// If one of a group fails, those in front of it are written again, and then it is tried once more right behind a savepoint. So each
/// bad item is refused with everything in front of it written and nothing else of it there.
pub(crate) async fn each<Tx, T, W>(tx: &mut Tx, items: &[T], write: W) -> Result<Vec<Result<()>>>
where
    Tx: Savepoints,
    W: AsyncFn(&mut Tx, &T) -> Result<()>,
{
    let name = format!("batchwright_each_{}", NUMBER.fetch_add(1, Relaxed));
    let mut results = Vec::with_capacity(items.len());
    // Whether the savepoint is there, and whether it is right behind the items that have a result.
    let (mut is_set, mut fits) = (false, false);
    // How long the next group is, and how many were written before the last one that has failed.
    let (mut group, mut again) = (GROUP, None);
    while results.len() < items.len() {
        if !fits {
            let set = match is_set {
                true => format!("release savepoint {name}; savepoint {name}"),
                false => format!("savepoint {name}"),
            };
            say(tx, set).await?;
            (is_set, fits) = (true, true);
        }
        let left = &items[results.len()..];
        let some = &left[..again.take().unwrap_or(group).min(left.len())];
        let Some((good, error)) = first_failed(tx, some, &write).await else {
            results.extend(iter::repeat_with(|| Ok(())).take(some.len()));
            fits = false;
            if some.len() == group {
                group = (2 * group).min(GROUP);
            }
            continue;
        };
        if is_about_all::<Tx>(&error) {
            return Err(error);
        }
        say(tx, format!("rollback to savepoint {name}")).await?;
        if good == 0 {
            results.push(Err(error));
            continue;
        }
        // The next bad one is about as far away.
        (again, group) = (Some(good), good);
    }
    if is_set {
        say(tx, format!("release savepoint {name}")).await?;
    }
    Ok(results)
}

async fn say<Tx: Savepoints>(tx: &mut Tx, sql: String) -> Result<()> {
    tx.say(sql)
        .await
        .map_err(|e| match Tx::has_no_savepoint(&e) {
            true => ended().because(e).into(),
            false => e,
        })
}

/// The number of the first item that cannot be written, and why.
async fn first_failed<Tx, T>(
    tx: &mut Tx,
    items: &[T],
    write: &impl AsyncFn(&mut Tx, &T) -> Result<()>,
) -> Option<(usize, BoxError)> {
    for (at, item) in items.iter().enumerate() {
        if let Err(error) = write(tx, item).await {
            return Some((at, error));
        }
    }
    None
}

/// Whether an error says nothing about the item for which it came: it passes, the job says that it is no use to go on, it is one of the
/// engine, or the database has failed for a reason that is not in the data.
fn is_about_all<Tx: Savepoints>(error: &BoxError) -> bool {
    let in_database = Tx::cause(&**error);
    match cause_of(error, in_database.unwrap_or(Cause::Other)) {
        Cause::Data => false,
        Cause::Passing => true,
        Cause::Other => {
            let is_said = find_own::<Said>(&**error).is_some();
            is_said || has::<Error>(&**error) || in_database == Some(Cause::Other)
        }
    }
}
