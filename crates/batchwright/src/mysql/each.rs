//! Writes items one by one behind savepoints, for `write_each`.

use super::{MysqlTx, errors};
use crate::each::Savepoints;
use crate::store::Cause;
use crate::{BoxError, Result};
use sqlx::AssertSqlSafe;
use std::error::Error as StdError;

impl Savepoints for MysqlTx {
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
/// [`write_each`](crate::Reading::write_each), if an item needs several statements.
///
/// After an error MySQL and MariaDB undo the statement that has failed, and nothing else. So if each item is one statement, nothing more
/// is needed than a list of its results, as in [`write_each`](crate::Reading::write_each). With several of them, what the first ones have
/// written for a bad item would stay. Here it is undone:
///
/// ```no_run
/// # use batchwright::{Cx, Result, csv};
/// use batchwright::mysql::{self, MysqlTx};
///
/// # #[derive(serde::Deserialize)] struct Order { id: i64, customer: i64, amount: i64 }
/// # async fn job(cx: Cx<MysqlTx>) -> Result<()> {
/// let orders = cx.step("load").read(csv::<Order>("orders.csv")).max_rejects(1000);
/// orders.write_each(async |tx, orders| {
///     mysql::each(tx, orders, async |tx, order| {
///         let insert = sqlx::query("insert into orders values (?, ?)").bind(order.id).bind(order.amount);
///         insert.execute(&mut **tx).await?;
///         let change = sqlx::query("update customers set due = due + ? where id = ?").bind(order.amount).bind(order.customer);
///         change.execute(&mut **tx).await?;
///         Ok(())
///     }).await
/// }).await?;
/// # Ok(()) }
/// ```
///
/// If the function returns an error for an item, everything that it has done for this one is undone, and its error is in the list. The
/// others stay.
///
/// 100 items share a savepoint. So the items in front of the bad one are written once more, those that had the same savepoint. The
/// function is called again for items that it has written already, and must not change anything but the transaction. The more items are
/// bad, the fewer of them share a savepoint.
///
/// An error that says nothing about its item ends the call, and is the error of all of them: a lost connection, a deadlock, a statement
/// that is wrong, or one that is marked as [`passing`](crate::passing) or [`fatal`](crate::fatal). Return it, as here. What was written
/// until then is unknown, and the engine undoes all of it.
#[doc(alias = "savepoint")]
pub async fn each<T, W>(tx: &mut MysqlTx, items: &[T], write: W) -> Result<Vec<Result<()>>>
where
    W: AsyncFn(&mut MysqlTx, &T) -> Result<()>,
{
    crate::each::each(tx, items, write).await
}
