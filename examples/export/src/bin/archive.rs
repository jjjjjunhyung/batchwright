//! Takes files with PUT and puts them into a folder: `archive <folder> [address]`. It stands for an object store, to try `export` at home and in
//! its test.
//!
//! Like S3 it refuses a name that it has already, if the request says `If-None-Match: *`. It is not always well: it has the first file, and says
//! that something went wrong.

use axum::extract::{DefaultBodyLimit, Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::{Router, body::Bytes, routing::put, serve};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::time::sleep;

struct Archive {
    folder: PathBuf,
    is_well: AtomicBool,
}

async fn take(
    State(archive): State<Arc<Archive>>,
    Path(name): Path<String>,
    head: HeaderMap,
    bytes: Bytes,
) -> Result<(), StatusCode> {
    if name.contains(['/', '\\']) {
        return Err(StatusCode::BAD_REQUEST);
    }
    let path = archive.folder.join(name);
    let only_a_new_one = head.get("if-none-match").is_some_and(|it| it == "*");
    if only_a_new_one && path.exists() {
        return Err(StatusCode::PRECONDITION_FAILED);
    }
    let draft = path.with_extension("new");
    let written = std::fs::write(&draft, bytes).and_then(|()| std::fs::rename(draft, path));
    written.map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    sleep(Duration::from_secs(1)).await;
    match archive.is_well.swap(true, Relaxed) {
        true => Ok(()),
        false => Err(StatusCode::INTERNAL_SERVER_ERROR),
    }
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let folder = std::env::args().nth(1).expect("usage: archive <folder>");
    let address = std::env::args().nth(2).unwrap_or("127.0.0.1:8081".into());
    std::fs::create_dir_all(&folder)?;
    let listener = TcpListener::bind(address).await?;
    println!("listens on {}", listener.local_addr()?);
    let archive = Archive {
        folder: folder.into(),
        is_well: AtomicBool::new(false),
    };
    let service = Router::new().route("/{name}", put(take));
    let service = service.layer(DefaultBodyLimit::disable());
    serve(listener, service.with_state(Arc::new(archive))).await
}
