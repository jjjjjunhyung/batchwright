//! A list in place of what a job writes or sends.

use crate::error::Result;
use crate::memory::MemoryTx;
use crate::shared::lock;
use std::fmt;
use std::sync::{Arc, Mutex};
use tokio::task::yield_now;

/// Stands for a table, or for something outside of the database such as a mailbox, in the test of a job.
///
/// ```
/// use batchwright::memory::{Memory, MemoryTx};
/// use batchwright::testing::Fake;
/// use batchwright::{Cx, Job, Result, list};
///
/// # #[tokio::main(flavor = "current_thread", start_paused = true)]
/// # async fn main() -> Result<()> {
/// let (orders, mails) = (Fake::new(), Fake::new());
/// let job = async |cx: Cx<MemoryTx>| {
///     let new = cx.step("load").read(list("orders", vec![7, 8, 9]));
///     new.write(async |tx, rows| orders.write(tx, rows).await).await?;
///     cx.step("mail").run(async |_again| mails.send(&["there are new orders"]).await).await?;
///     Ok(())
/// };
/// let _report = Job::new("import", 1).run(&Memory::new(), job).await?;
/// assert_eq!(orders.all(), [7, 8, 9]);
/// assert_eq!(mails.all(), ["there are new orders"]);
/// # Ok(()) }
/// ```
///
/// Clones of it are the same list.
#[doc(alias("mock", "stub"))]
pub struct Fake<T>(Arc<Mutex<Vec<T>>>);

impl<T> Clone for Fake<T> {
    fn clone(&self) -> Self {
        Fake(Arc::clone(&self.0))
    }
}

impl<T> Default for Fake<T> {
    fn default() -> Self {
        Fake(Arc::default())
    }
}

impl<T: fmt::Debug> fmt::Debug for Fake<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Fake").field(&*lock(&self.0)).finish()
    }
}

impl<T: Clone + Send + 'static> Fake<T> {
    /// An empty one.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds rows as a part of the transaction. They are there once that is committed, and never if it is not. This has the form of a function
    /// for [`write`](crate::Reading::write), which could also fail.
    pub async fn write(&self, tx: &mut MemoryTx, rows: &[T]) -> Result<()> {
        let (all, rows) = (Arc::clone(&self.0), rows.to_vec());
        tx.on_commit(move || lock(&all).extend(rows));
        Ok(())
    }

    /// Adds items one after the other. Each is there at once, and nothing takes it back. After each of them this waits for a moment, in
    /// which the process can die. So it is like a mail for each of them, or a line in a file.
    pub async fn send(&self, items: &[T]) -> Result<()> {
        for item in items {
            lock(&self.0).push(item.clone());
            yield_now().await;
        }
        Ok(())
    }

    /// Everything that is there, in the order in which it came.
    pub fn all(&self) -> Vec<T> {
        lock(&self.0).clone()
    }
}
