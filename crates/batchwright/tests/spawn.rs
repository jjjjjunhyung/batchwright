//! A server can run a job with every kind of step beside its other work. This only has to compile.

use batchwright::postgres::{self, Pg, PgTx};
use batchwright::{Cx, Doubt, Job, Result, Spawned, csv, pages};
use sqlx::PgPool;

#[derive(serde::Deserialize)]
struct Order {
    id: i64,
}

async fn orders(pool: &PgPool, after: Option<i64>) -> Result<Vec<i64>> {
    let sql = "select id from orders where id > $1 order by id limit 100";
    Ok(sqlx::query_scalar(sql)
        .bind(after.unwrap_or(0))
        .fetch_all(pool)
        .await?)
}

async fn save(tx: &mut PgTx, ids: &[i64]) -> Result<()> {
    sqlx::query("insert into copies select unnest($1)")
        .bind(ids)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

async fn job(cx: Cx<PgTx>, pool: PgPool) -> Result<i64> {
    let day: String = cx
        .step("day")
        .run(async |_| Ok("2026-12-27".to_owned()))
        .await?;
    let files = cx
        .step("files")
        .parts(async || Ok(vec!["a.csv".to_owned(), "b.csv".to_owned()]));
    let files = files.each(2, async |part, file| {
        part.step("open")
            .tx(async |tx| {
                Ok(sqlx::query("select 1")
                    .execute(&mut **tx)
                    .await
                    .map(|_| ())?)
            })
            .await?;
        let rows = part
            .step("load")
            .read(csv::<Order>(&file))
            .chunks(10)
            .map(async |order| Ok(order.id));
        rows.write(save).await?;
        Ok(())
    });
    let ranges = cx
        .step("ranges")
        .parts(async || Ok(vec![(0, 10), (10, 20)]))
        .each(2, async |part, (from, to): (i64, i64)| {
            let ids = pages("id", |after: Option<i64>| orders(&pool, after), |id| *id);
            let ids = part
                .read(ids)
                .at_once(4)
                .filter_map(async |id| Ok((from..to).contains(&id).then_some(id)));
            ids.write(async |tx, ids| save(tx, ids).await).await?;
            Ok(())
        });
    let (files, ranges) = tokio::join!(files, ranges);
    let late = cx.step("late").read(csv::<Order>("late.csv"));
    let late = late.max_rejects(10).write_each(async |tx, orders| {
        postgres::each(tx, orders, async |tx, order| save(tx, &[order.id]).await).await
    });
    late.await?;
    let mails = cx.step("mails").read(pages(
        "id",
        |after: Option<i64>| orders(&pool, after),
        |id| *id,
    ));
    let sent = mails.send_then(
        Doubt::Record,
        async |ids: &[i64], _again| {
            println!("{day}: {ids:?}");
            Ok(())
        },
        async |tx, ids: &[i64], sent: Option<&()>| match sent {
            Some(()) => save(tx, ids).await,
            None => Ok(()),
        },
    );
    Ok((files?.written + ranges?.written + sent.await?.written) as i64)
}

#[allow(dead_code)]
fn beside_other_work(store: &Pg, pool: PgPool) -> Spawned<i64> {
    Job::new("all", 1).spawn(store, async |cx| job(cx, pool).await)
}

/// The same by hand.
#[allow(dead_code)]
fn on_its_own_thread(store: Pg, pool: PgPool) -> tokio::task::JoinHandle<Result<i64>> {
    let runtime = tokio::runtime::Handle::current();
    tokio::task::spawn_blocking(move || {
        let stop = async { tokio::signal::ctrl_c().await.unwrap_or(()) };
        let report = Job::new("all", 1)
            .stop_on(stop)
            .run(&store, async |cx| job(cx, pool).await);
        Ok(runtime.block_on(report)?.value)
    })
}

/// The compiler lets few jobs go this way. These should stay among them.
#[allow(dead_code)]
fn on_any_thread(store: Pg) -> tokio::task::JoinHandle<Result<()>> {
    tokio::spawn(async move {
        let report = Job::new("few", 1)
            .run(&store, async |cx| {
                cx.each_start("day", async || Ok(())).await?;
                cx.step("one").tx(async |tx| save(tx, &[1]).await).await?;
                let each =
                    cx.step("parts")
                        .parts(async || Ok(vec![2]))
                        .each(2, async |part, id: i64| {
                            part.tx(async move |tx| save(tx, &[id]).await).await?;
                            Ok(())
                        });
                each.await?;
                Ok(())
            })
            .await?;
        println!("{report:?}");
        Ok(())
    })
}
