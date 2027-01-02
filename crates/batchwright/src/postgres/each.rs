//! Writes items one by one behind savepoints, for `write_each`.

use super::{PgTx, errors};
use crate::each::Savepoints;
use crate::store::Cause;
use crate::{BoxError, Result};
use sqlx::AssertSqlSafe;
use std::error::Error as StdError;

impl Savepoints for PgTx {
    async fn say(&mut self, sql: String) -> Result<()> {
        let said = sqlx::raw_sql(AssertSqlSafe(sql)).execute(&mut **self);
        said.await?;
        Ok(())
    }

    fn has_no_savepoint(error: &BoxError) -> bool {
        let its = error.downcast_ref();
        its.is_some_and(errors::has_no_savepoint)
    }

    fn cause(error: &(dyn StdError + 'static)) -> Option<Cause> {
        errors::cause(error)
    }
}

/// Writes items one by one, and says of each whether it was written. This is the function for
/// [`write_each`](crate::Reading::write_each).
///
/// PostgreSQL takes nothing more in a transaction after an error, unless it goes back to a savepoint. One for each item makes writing
/// many times slower. So here 100 items share one:
///
/// ```no_run
/// # use batchwright::{Cx, Result, csv};
/// use batchwright::postgres::{self, PgTx};
///
/// # #[derive(serde::Deserialize)] struct Order { id: i64, amount: i64 }
/// # async fn job(cx: Cx<PgTx>) -> Result<()> {
/// let orders = cx.step("load").read(csv::<Order>("orders.csv")).max_rejects(1000);
/// orders.write_each(async |tx, orders| {
///     postgres::each(tx, orders, async |tx, order| {
///         let insert = sqlx::query("insert into orders values ($1, $2)").bind(order.id).bind(order.amount);
///         insert.execute(&mut **tx).await?;
///         Ok(())
///     }).await
/// }).await?;
/// # Ok(()) }
/// ```
///
/// If the function returns an error for an item, everything that it has done for this one is undone, and its error is in the list. The
/// others stay, also if the function needs several statements for each.
///
/// For that the items in front of the bad one are written once more, those that had the same savepoint. So the function is called again
/// for items that it has written already, and must not change anything but the transaction. The more items are bad, the fewer of them
/// share a savepoint.
///
/// An error that says nothing about its item ends the call, and is the error of all of them: a lost connection, a deadlock, a statement
/// that is wrong, or one that is marked as [`passing`](crate::passing) or [`fatal`](crate::fatal). Return it, as here. What was written
/// until then is unknown, and the engine undoes all of it.
///
/// What the database only checks at the end of a transaction is not found here. Then the engine looks for the item, as with
/// [`write`](crate::Reading::write).
#[doc(alias = "savepoint")]
pub async fn each<T, W>(tx: &mut PgTx, items: &[T], write: W) -> Result<Vec<Result<()>>>
where
    W: AsyncFn(&mut PgTx, &T) -> Result<()>,
{
    crate::each::each(tx, items, write).await
}
