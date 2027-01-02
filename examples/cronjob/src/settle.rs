//! What is done for one day: its orders come out of a file, are added up for each customer, and go to a service as invoices.

use batchwright::postgres::{Pg, PgTx, rows};
use batchwright::{Cx, Doubt, Result, as_json, csv, fatal, passing};
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::time::Duration;

#[derive(Serialize, Deserialize)]
struct Order {
    id: i64,
    customer: String,
    amount: i64,
}

#[derive(Serialize, sqlx::FromRow)]
struct Invoice {
    customer: String,
    amount: i64,
}

/// Where the files are, and where the invoices go.
pub struct Settings {
    pub folder: String,
    pub service: String,
}

pub async fn settle(cx: Cx<PgTx>, store: &Pg, day: &str, settings: &Settings) -> Result<()> {
    let file = Path::new(&settings.folder).join(format!("orders-{day}.csv"));
    // An empty file is a mistake of whoever has written it. A few bad rows are no reason to keep the others waiting, and stay in
    // `batchwright_reject` for somebody to look at.
    let orders = cx.step("load").read(csv::<Order>(file)).at_least(1);
    let orders = orders.max_rejects(10).keep_rejected(as_json);
    orders
        .write(async |tx, orders| save(tx, day, orders).await)
        .await?;

    let sum_up = cx.step("sum up").tx(async |tx| {
        let sql = "insert into invoice (day, customer, amount)
                   select day, customer, sum(amount)::bigint from orders where day = $1::date group by day, customer";
        let invoices = sqlx::query(sql).bind(day).execute(&mut **tx).await?;
        Ok(invoices.rows_affected())
    });
    sum_up.await?;

    // So many seconds for an answer. The engine itself would wait for an hour.
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(20))
        .build()?;
    let sql = "select customer, amount from invoice where day = $1::date";
    let invoices = rows::<Invoice>(store, sql).bind(day).key("customer");
    let send = cx.step("send").read(invoices).at_once(10).send_one_then(
        // After a crash the last ones go out again, because nobody knows whether they have arrived. The service knows them by their key.
        Doubt::Resend,
        async |invoice, _again| post(&client, &settings.service, day, invoice).await,
        async |tx, sent| note(tx, day, sent).await,
    );
    send.await?;
    Ok(())
}

async fn save(tx: &mut PgTx, day: &str, orders: &[Order]) -> Result<()> {
    let ids: Vec<_> = orders.iter().map(|order| order.id).collect();
    let customers: Vec<_> = orders.iter().map(|order| &*order.customer).collect();
    let amounts: Vec<_> = orders.iter().map(|order| order.amount).collect();
    let sql =
        "insert into orders select $1::date, * from unnest($2::bigint[], $3::text[], $4::bigint[])";
    let insert = sqlx::query(sql)
        .bind(day)
        .bind(ids)
        .bind(customers)
        .bind(amounts);
    insert.execute(&mut **tx).await?;
    Ok(())
}

/// Sends an invoice, and returns the number of its receipt.
async fn post(
    client: &reqwest::Client,
    service: &str,
    day: &str,
    invoice: &Invoice,
) -> Result<String> {
    // The same for each try of this invoice, in every start. One for the whole call would not do: the same invoices can go out again
    // in other company.
    let key = format!("{day}/{}", invoice.customer);
    let request = client
        .post(service)
        .header("Idempotency-Key", key)
        .json(invoice);
    let answer = request.send().await.map_err(passing)?;
    match answer.status().as_u16() {
        200..=299 => Ok(answer.text().await.map_err(passing)?),
        401 | 403 => Err(fatal("the service does not let us in")),
        status @ (408 | 429 | 500..) => Err(passing(format!("the service says {status}"))),
        status => Err(format!("the service says {status}: {}", answer.text().await?).into()),
    }
}

/// Keeps the receipts, in the transaction that notes the invoices as sent.
async fn note(tx: &mut PgTx, day: &str, sent: &[(Invoice, Option<String>)]) -> Result<()> {
    let customers: Vec<_> = sent.iter().map(|(invoice, _)| &*invoice.customer).collect();
    let receipts: Vec<_> = sent.iter().map(|(_, receipt)| receipt.as_deref()).collect();
    let sql = "update invoice set receipt = sent.receipt from unnest($2::text[], $3::text[]) as sent (customer, receipt)
               where day = $1::date and invoice.customer = sent.customer";
    sqlx::query(sql)
        .bind(day)
        .bind(customers)
        .bind(receipts)
        .execute(&mut **tx)
        .await?;
    Ok(())
}
