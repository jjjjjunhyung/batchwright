//! A server can run a job with every kind of step on MySQL or MariaDB beside its other work. This only has to compile.

use batchwright::mysql::{self, Mysql, MysqlTx};
use batchwright::{Cx, Doubt, Job, Result, Spawned, csv, pages};
use sqlx::MySqlPool;

#[derive(serde::Deserialize)]
struct Order {
    id: i64,
}

async fn orders(pool: &MySqlPool, after: Option<i64>) -> Result<Vec<i64>> {
    let sql = "select id from orders where id > ? order by id limit 100";
    Ok(sqlx::query_scalar(sql)
        .bind(after.unwrap_or(0))
        .fetch_all(pool)
        .await?)
}

async fn save(tx: &mut MysqlTx, ids: &[i64]) -> Result<()> {
    let mut query = sqlx::QueryBuilder::new("insert into copies ");
    query.push_values(ids, |mut row, id| {
        row.push_bind(*id);
    });
    query.build().execute(&mut **tx).await?;
    Ok(())
}

async fn save_each(tx: &mut MysqlTx, ids: &[(i64,)]) -> Result<Vec<Result<()>>> {
    mysql::each(tx, ids, async |tx, (id,)| save(tx, &[*id]).await).await
}

async fn job(cx: Cx<MysqlTx>, pool: MySqlPool) -> Result<i64> {
    let day: String = cx
        .step("day")
        .run(async |_| Ok("2026-12-27".to_owned()))
        .await?;
    let files = cx
        .step("files")
        .parts(async || Ok(vec!["a.csv".to_owned(), "b.csv".to_owned()]));
    let files = files.each(2, async |part, file| {
        let open = part.step("open");
        open.tx(async |tx| {
            sqlx::query("select 1").execute(&mut **tx).await?;
            Ok(())
        })
        .await?;
        let rows = part.step("load").read(csv::<Order>(&file)).chunks(10);
        rows.map(async |order| Ok(order.id)).write(save).await?;
        Ok(())
    });
    let ranges = cx.step("ranges");
    let ranges = ranges.parts(async || Ok(vec![(0, 10), (10, 20)]));
    let ranges = ranges.each(2, async |part, (from, to): (i64, i64)| {
        let ids = mysql::rows::<(i64,)>(
            pool.clone(),
            "select id from orders where id between ? and ?",
        );
        let ids = part.read(ids.bind(from).bind(to).key("id"));
        ids.write_each(save_each).await?;
        Ok(())
    });
    let (files, ranges) = tokio::join!(files, ranges);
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
fn beside_other_work(store: &Mysql, pool: MySqlPool) -> Spawned<i64> {
    Job::new("all", 1).spawn(store, async |cx| job(cx, pool).await)
}

/// The compiler lets few jobs go this way. These should stay among them.
#[allow(dead_code)]
fn on_any_thread(store: Mysql) -> tokio::task::JoinHandle<Result<()>> {
    tokio::spawn(async move {
        let report = Job::new("few", 1)
            .run(&store, async |cx| {
                cx.each_start("day", async || Ok(())).await?;
                cx.step("one").tx(async |tx| save(tx, &[1]).await).await?;
                let parts = cx.step("parts").parts(async || Ok(vec![2]));
                let each = parts.each(2, async |part, id: i64| {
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
