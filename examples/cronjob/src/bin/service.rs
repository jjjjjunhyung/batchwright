//! Stands for the service of somebody else, to try `settle` at home and in its test. It is not always well: some calls it refuses for the
//! moment, and some it takes without saying so.
//!
//! What it has taken is at `/`: each key with its amount, and how many calls there were.

use axum::extract::{Json, State};
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Router, serve};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;

#[derive(Default)]
struct Taken {
    calls: u64,
    amounts: BTreeMap<String, Value>,
}

type All = Arc<Mutex<Taken>>;

async fn take(
    State(all): State<All>,
    head: HeaderMap,
    Json(invoice): Json<Value>,
) -> Result<String, StatusCode> {
    let key = head
        .get("idempotency-key")
        .and_then(|key| key.to_str().ok());
    let key = key.ok_or(StatusCode::BAD_REQUEST)?;
    let mut all = all.lock().unwrap();
    all.calls += 1;
    let calls = all.calls;
    if calls % 300 == 0 {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    // One that it has already is not taken again, and has the same receipt.
    all.amounts
        .entry(key.into())
        .or_insert_with(|| invoice["amount"].clone());
    if calls % 400 == 0 {
        return Err(StatusCode::INTERNAL_SERVER_ERROR);
    }
    Ok(format!("receipt of {key}"))
}

async fn show(State(all): State<All>) -> Json<Value> {
    let all = all.lock().unwrap();
    Json(json!({ "calls": all.calls, "amounts": all.amounts }))
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let address = std::env::args().nth(1).unwrap_or("127.0.0.1:8080".into());
    let listener = TcpListener::bind(address).await?;
    println!("listens on {}", listener.local_addr()?);
    let service = Router::new()
        .route("/invoices", post(take))
        .route("/", get(show));
    serve(listener, service.with_state(All::default())).await
}
