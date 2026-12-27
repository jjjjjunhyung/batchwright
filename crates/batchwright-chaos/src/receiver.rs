//! Gets what a job sends, and remembers every call. It lives in the parent, so it is another process
//! for those that send.

use crate::plan::Row;
use batchwright::{Result, not_sent};
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;

/// Rows that went out, as they are in the table `calls`: the id, and [`mark`].
type Calls = Arc<Mutex<Vec<Row>>>;

/// Who sent something, and whether it was told that this may have been done before.
pub fn mark(who: i64, again: bool) -> i64 {
    who * 2 + i64::from(again)
}

pub fn is_again(mark: i64) -> bool {
    mark % 2 == 1
}

pub struct Receiver {
    pub port: u16,
    calls: Calls,
    _listening: JoinSet<()>,
}

#[derive(Serialize, Deserialize)]
struct Call {
    who: i64,
    again: bool,
    ids: Vec<i64>,
}

impl Receiver {
    pub async fn open() -> Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        let calls = Calls::default();
        let mut listening = JoinSet::new();
        listening.spawn(listen(listener, Arc::clone(&calls)));
        Ok(Receiver {
            port,
            calls,
            _listening: listening,
        })
    }

    pub fn calls(&self) -> Vec<Row> {
        self.calls.lock().unwrap().clone()
    }
}

async fn listen(listener: TcpListener, calls: Calls) {
    let mut open = JoinSet::new();
    loop {
        if let Ok((sender, _)) = listener.accept().await {
            open.spawn(answer(sender, Arc::clone(&calls)));
        }
        while open.try_join_next().is_some() {}
    }
}

/// Counts a call when all of it has arrived, also if nobody waits for the answer any more.
async fn answer(sender: TcpStream, calls: Calls) {
    let mut sender = BufReader::new(sender);
    let mut line = String::new();
    if sender.read_line(&mut line).await.is_err() {
        return;
    }
    let Ok(Call { who, again, ids }) = serde_json::from_str(&line) else {
        return;
    };
    let rows = ids.into_iter().map(|id| (id, mark(who, again)));
    calls.lock().unwrap().extend(rows);
    let _ = sender.write_all(b"ok\n").await;
}

pub async fn send(port: u16, who: i64, again: bool, rows: &[Row]) -> Result<()> {
    let receiver = TcpStream::connect(("127.0.0.1", port))
        .await
        .map_err(not_sent)?;
    let ids = rows.iter().map(|(id, _)| *id).collect();
    let call = serde_json::to_string(&Call { who, again, ids })?;
    let mut receiver = BufReader::new(receiver);
    receiver.write_all(format!("{call}\n").as_bytes()).await?;
    let mut answer = String::new();
    receiver.read_line(&mut answer).await?;
    match answer.as_str() {
        "ok\n" => Ok(()),
        _ => Err("the receiver did not answer")?,
    }
}
