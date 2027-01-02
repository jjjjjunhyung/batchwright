In this chapter a job reads the orders of a day from a table, looks up their prices in a second table, and writes the sales into a third
one.

If a single `insert .. select` can do all of your work, take that. It is a step with [`tx`](crate::Step::tx), and nothing is faster. This
chapter is for work that is too much for one transaction, or that needs Rust for each row.

These are the tables, here in PostgreSQL:

```sql
create table product (id bigint primary key, price bigint not null);
create table orders (
    id bigint primary key,
    placed_at timestamptz not null default now(),
    product bigint not null,
    pieces bigint not null
);
create index on orders (placed_at, id);
create table sale (order_id bigint primary key, amount bigint not null);
```

# The job

```rust,no_run
use batchwright::postgres::{Pg, PgTx, rows};
use batchwright::{Cx, Error, Job, Result};
use std::collections::HashMap;
use std::process::ExitCode;

#[derive(sqlx::FromRow)]
struct Order {
    id: i64,
    product: i64,
    pieces: i64,
}

struct Sale {
    order_id: i64,
    amount: i64,
}

/// The sales of one day, which is the key of the run.
async fn sales(cx: Cx<PgTx>, store: &Pg, day: &str) -> Result<()> {
    let sql = "select placed_at, id, product, pieces from orders
               where placed_at >= $1::date and placed_at < $1::date + 1";
    let orders = rows::<Order>(store, sql).bind(day).key("placed_at").key("id");

    let orders = cx.step("sales").read(orders).chunks(1000).max_rejects(100);
    let sales = orders.map_chunk(async |orders| with_prices(store, orders).await);
    sales.write(save).await?;
    Ok(())
}

/// One query for the prices of a thousand orders.
async fn with_prices(store: &Pg, orders: Vec<Order>) -> Result<Vec<Result<Sale>>> {
    let products: Vec<_> = orders.iter().map(|order| order.product).collect();
    let prices = sqlx::query_as("select id, price from product where id = any($1)");
    let prices: Vec<(i64, i64)> = prices.bind(products).fetch_all(store.pool()).await?;
    let prices: HashMap<_, _> = prices.into_iter().collect();
    let sales = orders.into_iter().map(|order| match prices.get(&order.product) {
        Some(price) => Ok(Sale { order_id: order.id, amount: price * order.pieces }),
        None => Err(format!("there is no product {}", order.product).into()),
    });
    Ok(sales.collect())
}

async fn save(tx: &mut PgTx, sales: &[Sale]) -> Result<()> {
    let orders: Vec<_> = sales.iter().map(|sale| sale.order_id).collect();
    let amounts: Vec<_> = sales.iter().map(|sale| sale.amount).collect();
    let sql = "insert into sale (order_id, amount) select * from unnest($1::bigint[], $2::bigint[])";
    sqlx::query(sql).bind(orders).bind(amounts).execute(&mut **tx).await?;
    Ok(())
}

async fn run() -> Result<(), Error> {
    let day = std::env::args().nth(1).expect("usage: sales <day>");
    let store = Pg::connect("postgres://localhost/shop").await?;
    store.prepare().await?;
    let job = Job::new("sales", &day).stop_on_signals();
    println!("{}", job.run(&store, async |cx| sales(cx, &store, &day).await).await?);
    Ok(())
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt().init();
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error:?}");
            error.exit_code().into()
        }
    }
}
```

The dependencies are those of the [first chapter](crate::guide::first_job#the-program). `placed_at >= $1::date` begins a day at midnight in
UTC, because sqlx sets the time zone of its connections to that.

# Reading rows

[`rows`] gets a query and reads its result page by page. Each page is a short query of its own. You write the query without an order. The
engine adds the `order by`, the row behind which the page begins, and how many rows it has. A start that goes on begins behind the last row
that was saved.

For this every row needs a **key** that no other row has. `key` names its columns. Here this is the time, and behind it the `id`, because
two orders can have the same time. There are two things to know about the key:

- It needs an index with the same columns in the same order. Then the database goes straight to the first row of each page, however many
  rows come before it. Without an index it reads and sorts all rows that are left, for every page.
- Sort by what the `where` is about. `key("id")` alone would also be a key here. But then the database goes through the `id`s and throws
  away the orders of all other days, or it finds the orders of the day and sorts them again for each page.

If two rows have the same key, or if a row has no value in its key, the step ends with an error. So a wrong key cannot lose a row.

A page has 1000 rows, and `page(5000)` makes it larger. Pages and chunks have nothing to do with each other.

There is such a function for PostgreSQL, for MySQL and for MongoDB, and there are others for other things:

| What the job reads | How |
|---|---|
| the rows of a query | [`postgres::rows`][`rows`] or [`mysql::rows`] |
| the documents of a collection | [`mongodb::documents`] |
| what another service gives page by page | [`pages`](crate::pages()), if you can ask for what comes after a key |
| all rows that are not done yet | `rows` or `pages`, see [below](#what-is-not-done-yet) |
| a list that the program has, for example because a step has returned it | [`list`](crate::list()) |
| a file | [`csv`](crate::csv()), [`json_lines`](crate::json_lines()), [`lines`](crate::lines()) and others |

With `pages` you do more yourself. Your function gets the last key, and returns the items behind it. They have to be sorted by the key, the
smallest first. An empty page is the end:

```rust,no_run
# use batchwright::{Cx, Result, pages};
struct Product {
    id: i64,
    price: i64,
}

/// In place of a call to a service, such as `GET /products?after=17&limit=500`.
async fn products_after(id: i64) -> Result<Vec<Product>> {
    Ok(vec![])
}

async fn load(cx: Cx<()>) -> Result<()> {
    // The first key has to be smaller than all others. 0 would pass over negative ones.
    let page = |last: Option<i64>| products_after(last.unwrap_or(i64::MIN));
    let products = pages("id", page, |product: &Product| product.id).of("all products");
    cx.step("prices").read(products).write(async |_tx, _products| Ok(())).await?;
    Ok(())
}
# fn main() {}
```

`of` says in words what the function asks for. A start that says something else than the first one is refused. Otherwise some of the items
would be the answer to one question, and the rest the answer to another one.

# Rows that come late

Rows do not always appear in the order of their `id`. The database draws the `id` when a row is inserted, but others see the row only when
its transaction is committed. With a time that is set by `now()` it is the same:

```text
10:00:00   A inserts order 7. Its transaction goes on
10:00:01   B inserts order 8, and commits
10:00:02   the job reads order 8, and goes on behind it
10:00:03   A commits. Now order 7 is there, but the job does not go back
```

The run is completed without order 7, and nobody notices it. So keep away from rows that somebody can still be writing. Give the query an
upper limit, and start the job so late that nothing can appear below the limit any more. In the job above the limit is the end of the day.
If it starts two hours after that, a transaction would have to be open for more than two hours to cause this.

The limit has to be the same in every start. `rows` remembers the values that you bind, and a start with other values is refused. So take
the limit from the key of the run, or let a step find it. What a step returns is stored, so it stays the same:

```rust,no_run
# use batchwright::{Cx, Result, postgres::PgTx};
# async fn job(cx: Cx<PgTx>) -> Result<()> {
let until: String = cx.step("until").tx(async |tx| {
    let sql = "select (now() - interval '1 hour')::text";
    Ok(sqlx::query_scalar(sql).fetch_one(&mut **tx).await?)
}).await?;
// .. where placed_at < $1::timestamptz, and then `.bind(until)`
# Ok(()) }
# fn main() {}
```

# What is not done yet

Some jobs do not work on a day, but on everything that no run has done yet. The best way is a first step that takes these rows for the run.
They need a column for its number:

```sql
alter table orders add column run bigint;
create index on orders (run, id);
```

```rust,no_run
# use batchwright::{Cx, Result, postgres::{Pg, PgTx, rows}};
# #[derive(sqlx::FromRow)] struct Order { id: i64, product: i64, pieces: i64 }
async fn sales(cx: Cx<PgTx>, store: &Pg) -> Result<()> {
    // The number of this run. No other run has the same.
    let run = cx.run();
    let take = cx.step("take").tx(async |tx| {
        let take = sqlx::query("update orders set run = $1 where run is null").bind(run);
        Ok(take.execute(&mut **tx).await?.rows_affected())
    });
    println!("{} new orders", take.await?);

    let sql = "select id, product, pieces from orders where run = $1";
    let orders = rows::<Order>(store, sql).bind(run).key("id");
    // .. and from here on as before
#   cx.step("sales").read(orders).write(async |_, _| Ok(())).await?;
    Ok(())
}
# fn main() {}
```

`take` is a single transaction. So each order belongs to one run, also if two runs begin at the same moment. An order that is committed
later has no run yet, and the next run takes it. So no order can come late here.

The orders that a run has taken stay with it. If the run fails, start it again with its key, because no other run does these orders. If you
begin it anew with `again`, it gets another number. So delete what it has written before that, and set `run` back to null for its orders.

If you cannot add such a column, but the table says which rows are done, ask `pages` for the rows that are not. This query does not look at
the last key:

```rust,no_run
# use batchwright::{Cx, Result, pages, postgres::{Pg, PgTx}};
# #[derive(sqlx::FromRow)] struct Order { id: i64, product: i64, pieces: i64 }
# async fn sales(cx: Cx<PgTx>, store: &Pg) -> Result<()> {
let page = |_last: Option<i64>| async {
    let sql = "select id, product, pieces from orders where not done order by id limit 1000";
    Ok(sqlx::query_as(sql).fetch_all(store.pool()).await?)
};
let orders = cx.step("sales").read(pages("id", page, |order: &Order| order.id));
orders.write(async |tx, orders| {
    // .. write the sales, and in the same transaction:
    let ids: Vec<_> = orders.iter().map(|order| order.id).collect();
    let done = sqlx::query("update orders set done = true where id = any($1)").bind(ids);
    done.execute(&mut **tx).await?;
    Ok(())
}).await?;
# Ok(()) }
# fn main() {}
```

This goes on until no row is left, and it also takes rows that come meanwhile. There are three rules for it:

- Mark the rows as done in the transaction that writes them. A row that comes once more after that ends the step with an error.
- A row that is set aside has to be marked as well, and the function of `write` does not get it. So use this without `max_rejects`.
- It does not go together with [`ahead`](#read-ahead).

# Writing with one statement

Each statement has to go to the server and back. So a thousand statements with one row each take many times longer than one statement with a
thousand rows. Let your writer make one statement for the whole chunk.

**PostgreSQL** takes a whole column as an array, and `unnest` makes rows of the arrays, as in `save` above. Each array needs its type, such
as `$1::bigint[]`. The rest of the statement is as always:

```sql
insert into sale (order_id, amount) select * from unnest($1::bigint[], $2::bigint[])
on conflict (order_id) do update set amount = excluded.amount
```

You do not need `on conflict` because of a crash, because no chunk is written twice. It is for rows that are there for another reason, for
example because another job has written them.

**MySQL and MariaDB** have no arrays. Here the `QueryBuilder` of sqlx writes a statement with all values. A statement can have 65,535
values. With ten columns that is enough for 6,553 rows, so `chunks` must not be larger then:

```rust,no_run
# struct Sale { order_id: i64, amount: i64 }
use batchwright::{Result, mysql::MysqlTx};
use sqlx::QueryBuilder;

async fn save(tx: &mut MysqlTx, sales: &[Sale]) -> Result<()> {
    let mut insert = QueryBuilder::new("insert into sale (order_id, amount) ");
    insert.push_values(sales, |mut row, sale| {
        row.push_bind(sale.order_id).push_bind(sale.amount);
    });
    insert.push(" on duplicate key update amount = values(amount)");
    insert.build().execute(&mut **tx).await?;
    Ok(())
}
# fn main() {}
```

**MongoDB** inserts many documents with one call, `insert_many(sales).session(&mut **tx)`. From version 8.0 on it also takes many changes
with one call:

```rust,no_run
# #[derive(serde::Serialize)] struct Sale { order_id: i64, amount: i64 }
use batchwright::{Result, mongodb::MongoTx};
use mongodb::{Collection, bson::doc};

async fn save(tx: &mut MongoTx, collection: &Collection<Sale>, sales: &[Sale]) -> Result<()> {
    let mut changes = vec![];
    for sale in sales {
        let change = collection.replace_one_model(doc! { "order_id": sale.order_id }, sale)?;
        changes.push(change.upsert(true));
    }
    let client = tx.client();
    client.bulk_write(changes).session(&mut **tx).await?;
    Ok(())
}
# fn main() {}
```

What if the database refuses the statement because of one bad row? You do not have to do anything. The engine calls `save` again with the
first half of the chunk, then with the second half, and so on, until the bad row is alone. That row is set aside, up to the limit of
`max_rejects`, and all others are written. If you expect many bad rows, [`write_each`](crate::Reading::write_each) is faster, together with
[`postgres::each`] or [`mysql::each`].

# Looking at other tables

Most jobs need something from another table for each row, such as the price here. [`map`](crate::Reading::map) works on one item at a time,
so it would ask the database once for each row. [`map_chunk`](crate::Reading::map_chunk) gets all items of a chunk, and asks once. Its
function returns a list with a result for each item, in the same order:

- An error in the list is about this one item. It is set aside.
- If the function itself returns an error, no item is to blame. An error that passes, such as a lost connection, is tried again. Any other
  one ends the step.

Use it in the same way for a service that takes many keys with one call.

# Several steps

The steps of a job are lines in its function, one after the other. `?` ends the function at the first step that fails. What a step returns
can be used by the next ones. It is stored, so a later start gets the same value, and the step is not done again:

```rust,no_run
# use batchwright::{Cx, Result, postgres::PgTx};
# async fn job(cx: Cx<PgTx>, day: &str) -> Result<()> {
let missing: i64 = cx.step("check").tx(async |tx| {
    let sql = "select count(*) from orders o where placed_at >= $1::date and placed_at < $1::date + 1
               and not exists (select from sale s where s.order_id = o.id)";
    Ok(sqlx::query_scalar(sql).bind(day).fetch_one(&mut **tx).await?)
}).await?;
if missing > 0 {
    cx.step("report").tx(async |tx| {
        let sql = "insert into problem (day, missing) values ($1::date, $2)";
        sqlx::query(sql).bind(day).bind(missing).execute(&mut **tx).await?;
        Ok(())
    }).await?;
}
# Ok(()) }
# fn main() {}
```

If the job has to decide something, let it look at a value that a step has returned. Then it decides in the same way in every start. If it
looks at the clock, or at a table outside of a step, the next start can come to another answer, and take another way.

# Parts

A step works on one chunk after the other. To make it faster, split it into **parts**. Others call them partitions. The step then works on
several parts at the same time, and each part has its own rows, its own position and its own transactions:

```rust,no_run
# use batchwright::{Cx, Result, postgres::{Pg, PgTx, rows}};
# #[derive(sqlx::FromRow)] struct Order { id: i64, product: i64, pieces: i64 }
# struct Sale { order_id: i64, amount: i64 }
# async fn with_prices(store: &Pg, orders: Vec<Order>) -> Result<Vec<Result<Sale>>> {
#     let products: Vec<_> = orders.iter().map(|order| order.product).collect();
#     let prices = sqlx::query_as("select id, price from product where id = any($1)").bind(products);
#     let prices: std::collections::HashMap<i64, i64> = prices.fetch_all(store.pool()).await?.into_iter().collect();
#     let sales = orders.iter().map(|order| {
#         let price = prices.get(&order.product).ok_or("there is no such product")?;
#         Ok(Sale { order_id: order.id, amount: price * order.pieces })
#     });
#     Ok(sales.collect())
# }
# async fn save(tx: &mut PgTx, sales: &[Sale]) -> Result<()> {
#     let (orders, amounts): (Vec<_>, Vec<_>) = sales.iter().map(|sale| (sale.order_id, sale.amount)).unzip();
#     let sql = "insert into sale (order_id, amount) select * from unnest($1::bigint[], $2::bigint[])";
#     sqlx::query(sql).bind(orders).bind(amounts).execute(&mut **tx).await?;
#     Ok(())
# }
# async fn job(cx: Cx<PgTx>, store: &Pg) -> Result<()> {
# let run = cx.run();
// A hundred ranges of `id`s with about as many orders in each.
let split = async || {
    let sql = "select min(id), max(id)
               from (select id, ntile(100) over (order by id) as part from orders where run = $1) orders
               group by part";
    let ranges: Vec<(i64, i64)> = sqlx::query_as(sql).bind(run).fetch_all(store.pool()).await?;
    Ok(ranges)
};
let parts = cx.step("sales").parts(split).max_rejects(100);
parts.each(4, async |part, (first, last)| {
    let sql = "select id, product, pieces from orders where run = $1 and id between $2 and $3";
    let orders = rows::<Order>(store, sql).bind(run).bind(first).bind(last).key("id");
    let sales = part.read(orders).map_chunk(async |orders| with_prices(store, orders).await);
    sales.write(save).await?;
    Ok(())
}).await?;
# Ok(()) }
# fn main() {}
```

`split` is called once for the run, and what it returns is stored. So all later starts use the same ranges. `each(4, ..)` works on four
parts at the same time. `max_rejects` stands in front of `each` here, so it is a limit for all parts together.

Make many more parts than are worked on at the same time. Then it does not matter if one of them takes longer than the others. But do not
make too many: each part costs some statements, so its work should take some seconds at least.

If one part fails, the others are finished all the same. The next start only has to do the part that is left.

# More processes

Start the program once more with the same key, on the same computer or on another one. It joins the run, and the processes share the parts.
Each part belongs to one process at a time. If a process dies, the others take its parts once the lease is over. You do not have to tell
them how many processes there are. They can come and go.

A step without parts has nothing to share. There the second process waits until the first one has done the step. If two processes must never
work on the run at the same time, [`Job::alone`](crate::Job::alone) refuses the second one.

# Read ahead

A step reads a chunk, writes it, and then reads the next one. So the database waits while the job reads, and reading waits while the
database writes. `ahead` reads on meanwhile, in a task of its own. If both take equally long, the step needs little more than half of the
time:

```rust,no_run
# use batchwright::{Cx, Result, postgres::{Pg, PgTx, rows}};
# #[derive(sqlx::FromRow)] struct Order { id: i64, product: i64, pieces: i64 }
# async fn save(tx: &mut PgTx, orders: &[Order]) -> Result<()> {
#     let (orders, pieces): (Vec<_>, Vec<_>) = orders.iter().map(|order| (order.id, order.pieces)).unzip();
#     let sql = "insert into sale (order_id, amount) select * from unnest($1::bigint[], $2::bigint[])";
#     sqlx::query(sql).bind(orders).bind(pieces).execute(&mut **tx).await?;
#     Ok(())
# }
# async fn job(cx: Cx<PgTx>, store: &Pg) -> Result<()> {
# let orders = rows::<Order>(store, "select id, product, pieces from orders").key("id");
// It stands right behind `read`. At most 2000 rows wait for their chunk.
cx.step("sales").read(orders).ahead(2000).chunks(1000).write(save).await?;
# Ok(()) }
# fn main() {}
```

The command [`show`](crate::guide::first_job#see-what-has-happened) says where the time of a step went. `ahead` helps if both `reading` and
`writing` have a large part of it.

# Why there is no cursor

A cursor of the database gives the rows of one query one after the other. It looks like the simplest way to read a large table. But it
belongs to one connection, and after a crash it is gone. Nobody can go on in the middle of it. A program can only send the query again, and
pass over as many rows as it has read before. If a row has come or gone meanwhile, these are not the same rows.

Most cursors also keep a transaction open for as long as the job reads. During this time PostgreSQL has to keep the old version of each row
that somebody changes or deletes, in all tables of the database. So do MySQL and MariaDB.

A page is a short query, and begins behind the last key that was saved. So it does not matter whether the page before was read a second ago,
or yesterday by another process.
