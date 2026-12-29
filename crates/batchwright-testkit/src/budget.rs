//! What a task may do before Tokio lets others go first. Most of what a task waits for takes a piece of it, and once it
//! is used up nothing there is ready any more.

use std::future::poll_fn;
use std::iter;
use std::pin::pin;
use std::task::{Context, Poll};
use tokio::task::coop::{consume_budget, has_budget_remaining};
use tokio::task::yield_now;

/// Takes one piece of it.
pub fn use_up(cx: &mut Context<'_>) {
    let _ = pin!(consume_budget()).poll(cx);
}

/// How many pieces a task has. After this it has all of them again.
pub async fn all() -> usize {
    let all = poll_fn(|cx| {
        let used = iter::repeat_with(|| use_up(cx));
        Poll::Ready(1 + used.take_while(|()| has_budget_remaining()).count())
    });
    let all = all.await;
    yield_now().await;
    all
}
