//! Gives a run up, begins it anew, or lets the parts that were given up be tried again.
//!
//! ```sh
//! export DATABASE_URL=postgres://localhost/shop
//! cargo run -p batchwright --features postgres --example operate_postgres -- unblock import-orders 2026-12-27
//! ```

use batchwright::postgres::{Pg, pool_options};
use batchwright::{Result, store::Store};

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().collect();
    let [_, what, job, key] = &args[..] else {
        return Err("usage: operate_postgres abandon|again|unblock <job> <key>")?;
    };
    let url = std::env::var("DATABASE_URL")?;
    let store = Pg::new(pool_options().connect(&url).await?);
    match what.as_str() {
        "abandon" => store.abandon(job, key).await?,
        "again" => store.again(job, key).await?,
        "unblock" => store.unblock(job, key).await?,
        _ => return Err(format!("there is no `{what}`"))?,
    }
    println!("done");
    Ok(())
}
