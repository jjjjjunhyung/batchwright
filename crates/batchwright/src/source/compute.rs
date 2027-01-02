//! Has a function that only computes work on the records, on several threads.

use super::ahead::{Hears, Next, Records, cut_off, read_on, said};
use super::{Reader, Record, Source};
use crate::error::{Error, ErrorKind, OfWork, Result};
use crate::log::Instrument;
use serde_json::Value;
use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::time::{Duration, Instant};
use tokio::sync::{Semaphore, mpsc};
use tokio::task::{AbortHandle, JoinHandle, spawn_blocking};

/// How many records a thread gets at once, at most.
const MOST: usize = 250;

/// How long a thread should be busy with what it gets. To hand it over takes some microseconds.
const WORTH_IT: Duration = Duration::from_millis(1);

/// Turns each item into another one, on several threads. Made by [`Reading::compute`](crate::Reading::compute).
pub struct Compute<S, F> {
    source: S,
    threads: usize,
    f: Arc<F>,
}

impl<S, F> Compute<S, F> {
    pub(crate) fn new(source: S, threads: usize, f: F) -> Self {
        let f = Arc::new(f);
        Compute { source, threads, f }
    }
}

impl<S: Clone, F> Clone for Compute<S, F> {
    fn clone(&self) -> Self {
        Compute {
            source: self.source.clone(),
            threads: self.threads,
            f: Arc::clone(&self.f),
        }
    }
}

impl<S: fmt::Debug, F> fmt::Debug for Compute<S, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Compute")
            .field("source", &self.source)
            .field("threads", &self.threads)
            .finish_non_exhaustive()
    }
}

impl<S, O, F> Source for Compute<S, F>
where
    S: Source<Item: 'static, Position: Clone + 'static, Reader: 'static>,
    O: Send + 'static,
    F: Fn(S::Item) -> Result<O> + Send + Sync + 'static,
{
    type Item = O;
    type Position = S::Position;
    type Reader = ComputeReader<O, S::Position>;
    const EXACT: bool = S::EXACT;
    const SURE: bool = S::SURE;
    const WORKS: bool = true;
    const LETS_GO: bool = true;

    async fn describe(&self) -> Result<Value> {
        if self.threads == 0 {
            let what = "`compute(0, ..)` would never call its function";
            return Err(Error::new(ErrorKind::Misuse, what).into());
        }
        self.source.describe().await
    }

    fn settings(&self) -> Value {
        self.source.settings()
    }

    async fn open(&self, after: Option<S::Position>) -> Result<Self::Reader> {
        let reader = self.source.open(after).await?;
        let (records, hears) = read_on(reader, MOST);
        let threads = self.threads.min(Semaphore::MAX_PERMITS / 2);
        // Twice as many as there are threads, so that one that takes long does not keep the others from going on behind it.
        let (to, from) = mpsc::channel(2 * threads);
        let crew = Arc::new(Crew {
            f: Arc::clone(&self.f),
            size: AtomicUsize::new(1),
            is_left: Arc::default(),
        });
        let is_left = Arc::clone(&crew.is_left);
        let task = tokio::spawn(hand_out(records, to, crew, threads).in_current_span());
        Ok(ComputeReader {
            from,
            soon: None,
            now: vec![].into_iter(),
            end: None,
            hears,
            is_left,
            task: task.abort_handle(),
        })
    }
}

/// What a thread has made of some records.
type Piece<O, P> = Vec<Next<O, P>>;

/// Reads a [`Compute`].
pub struct ComputeReader<O, P> {
    /// In the order of reading, whichever of them is ready first.
    from: mpsc::Receiver<JoinHandle<Piece<O, P>>>,
    /// The next one, while somebody waits for it. It stays here if he gives up.
    soon: Option<JoinHandle<Piece<O, P>>>,
    now: std::vec::IntoIter<Next<O, P>>,
    end: Option<End>,
    hears: Hears<P>,
    is_left: Arc<AtomicBool>,
    task: AbortHandle,
}

/// Why no record comes any more.
#[derive(Debug, Clone, Copy, PartialEq)]
enum End {
    /// The source has said that it is at its end.
    Reached,
    /// It has failed, or the function has panicked. What is behind that does not count.
    Failed,
}

impl<O, P> fmt::Debug for ComputeReader<O, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ComputeReader")
            .field("end", &self.end)
            .finish_non_exhaustive()
    }
}

impl<O: Send + 'static, P: Clone + Send + Sync + 'static> Reader for ComputeReader<O, P> {
    type Item = O;
    type Position = P;

    async fn next(&mut self) -> Result<Option<Record<O, P>>> {
        match self.end {
            Some(End::Reached) => return Ok(None),
            Some(End::Failed) => return Err(cut_off()),
            None => {}
        }
        loop {
            if let Some(next) = self.now.next() {
                self.end = match &next {
                    Ok(Ok(Some(_))) => None,
                    Ok(Ok(None)) => Some(End::Reached),
                    _ => Some(End::Failed),
                };
                return said(next);
            }
            let soon = match &mut self.soon {
                Some(soon) => soon,
                // That nothing comes any more is not the end. Only the source can say so.
                none => none.insert(self.from.recv().await.ok_or_else(cut_off)?),
            };
            let piece = soon.await;
            self.soon = None;
            let piece = piece.map_err(|e| match e.try_into_panic() {
                Ok(panic) => resume_unwind(panic),
                Err(_) => cut_off(),
            });
            self.now = piece?.into_iter();
        }
    }

    async fn saved(&mut self, position: &P) -> Result<()> {
        let is_over = self.end == Some(End::Reached);
        self.hears.saved(position, is_over).await
    }
}

impl<O, P> Drop for ComputeReader<O, P> {
    fn drop(&mut self) {
        // A thread cannot be cut off, but it looks at this before each item.
        self.is_left.store(true, Relaxed);
        self.task.abort();
    }
}

/// What the threads have in common.
struct Crew<F> {
    f: Arc<F>,
    /// How many records one of them gets next.
    size: AtomicUsize,
    /// Whether nobody waits for what they make any more.
    is_left: Arc<AtomicBool>,
}

/// Hands the records out to the threads. What these make of them is handed on in the order of reading, with the end of the source or its
/// error at the place where it came.
async fn hand_out<T, O, P, F>(
    mut records: Records<T, P>,
    to: mpsc::Sender<JoinHandle<Piece<O, P>>>,
    crew: Arc<Crew<F>>,
    threads: usize,
) where
    T: Send + 'static,
    O: Send + 'static,
    P: Send + 'static,
    F: Fn(T) -> Result<O> + Send + Sync + 'static,
{
    let free = Arc::new(Semaphore::new(threads));
    loop {
        let thread = Arc::clone(&free).acquire_owned().await;
        // As many as are there. None has to wait until there are more.
        let (mut some, size) = (vec![], crew.size.load(Relaxed));
        if records.from.recv_many(&mut some, size).await == 0 {
            return;
        }
        records.is_over = matches!(some.last(), Some(Ok(Ok(None))));
        let crew = Arc::clone(&crew);
        let work = spawn_blocking(move || {
            let _thread = thread;
            crew.work(some)
        });
        if to.send(work).await.is_err() {
            return;
        }
    }
}

impl<F> Crew<F> {
    fn work<T, O, P>(&self, some: Vec<Next<T, P>>) -> Piece<O, P>
    where
        F: Fn(T) -> Result<O>,
    {
        let (began, count) = (Instant::now(), some.len());
        let mut piece = Vec::with_capacity(count);
        for next in some {
            if self.is_left.load(Relaxed) {
                break;
            }
            piece.push(match next {
                Ok(Ok(Some((Ok(item), position)))) => {
                    let item = catch_unwind(AssertUnwindSafe(|| (self.f)(item)));
                    item.map(|item| Ok(Some((item.map_err(|e| OfWork(e).into()), position))))
                }
                Ok(Ok(Some((Err(error), position)))) => Ok(Ok(Some((Err(error), position)))),
                Ok(Ok(None)) => Ok(Ok(None)),
                Ok(Err(error)) => Ok(Err(error)),
                Err(panic) => Err(panic),
            });
        }
        self.learn(began.elapsed(), count);
        piece
    }

    /// From how long some records took, how many a thread gets next. If each takes long, one at a time, so that all threads have
    /// something to do. Not many more than these, because a few cheap ones say little about the next ones.
    fn learn(&self, took: Duration, count: usize) {
        let each = took.as_nanos() / count as u128;
        let fits = WORTH_IT.as_nanos() / each.max(1);
        let size = usize::try_from(fits).unwrap_or(MOST);
        self.size.store(size.clamp(1, MOST.min(2 * count)), Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::super::ahead::tests::{Does, all, impatiently, tape};
    use super::*;
    use crate::error::find;
    use std::thread::sleep;

    /// Some take longer than others, so they are not ready in the order of reading.
    fn slowly(n: i64) -> i64 {
        sleep(Duration::from_micros(n as u64 * 7919 % 13 * 50));
        n
    }

    #[tokio::test]
    async fn r17_what_is_computed_on_several_threads_keeps_its_order() {
        for threads in [1, 3, 20] {
            let source = Compute::new(tape(500, |_| Does::Goes), threads, |n| Ok(slowly(n) * 2));
            let (records, how) = all(&mut source.open(None).await.unwrap()).await;
            let expected = (1..=500).map(|n| format!("{} at {n}", n * 2));
            assert!(records.into_iter().eq(expected), "{threads}");
            assert_eq!(how, "the end");
        }
    }

    /// The function computes on as many threads as set, and never on more. The one that reads and the caller are free meanwhile.
    #[tokio::test]
    async fn r17_as_many_threads_compute_at_the_same_time_as_set() {
        for threads in [1, 2, 6] {
            let (now, most) = (AtomicUsize::new(0), Arc::new(AtomicUsize::new(0)));
            let seen = Arc::clone(&most);
            let source = Compute::new(tape(60, |_| Does::Goes), threads, move |n| {
                seen.fetch_max(now.fetch_add(1, Relaxed) + 1, Relaxed);
                sleep(Duration::from_millis(5));
                now.fetch_sub(1, Relaxed);
                Ok(n)
            });
            let (records, _) = all(&mut source.open(None).await.unwrap()).await;
            assert_eq!((records.len(), most.load(Relaxed)), (60, threads));
        }
    }

    /// The items before the one with the panic come first, whatever is ready behind it. Nothing comes after it.
    #[tokio::test]
    async fn r26_a_panic_of_a_function_that_computes_goes_on_at_its_item() {
        for bad in [1, 2, 40, 100] {
            let source = Compute::new(tape(100, |_| Does::Goes), 4, move |n| {
                if slowly(n) == bad {
                    panic!("the calculator burns");
                }
                Ok(n)
            });
            let mut reader = source.open(None).await.unwrap();
            let (records, how) = all(&mut reader).await;
            assert_eq!(records.len() as i64, bad - 1);
            assert_eq!(how, "a panic: the calculator burns");
            reader
                .next()
                .await
                .expect_err("it goes on behind the panic");
        }
    }

    /// The engine has to know who has failed: the function, or whoever has read the record. The function does not get that one.
    #[tokio::test]
    async fn r21_an_error_of_a_function_that_computes_is_none_of_reading() {
        let reads = |n| if n == 2 { Does::Broken } else { Does::Goes };
        let source = Compute::new(tape(3, reads), 2, |n| match n {
            1 => Ok(n),
            _ => Err::<i64, _>(format!("{n} is too much").into()),
        });
        let mut reader = source.open(None).await.unwrap();
        for expected in [
            None,
            Some((false, "the record 2 is broken")),
            Some((true, "3 is too much")),
        ] {
            let (item, _) = reader.next().await.unwrap().unwrap();
            let error = item.err();
            let said = error.as_ref().map(|error| {
                let is_of_work = find::<OfWork>(&**error).is_some();
                (is_of_work, error.to_string())
            });
            let expected = expected.map(|(is, text)| (is, text.to_string()));
            assert_eq!(said, expected);
        }
    }

    /// A chunk whose time is over does not wait for the function.
    #[tokio::test]
    async fn r26_an_item_that_nobody_waits_for_any_more_comes_with_the_next_call() {
        let source = Compute::new(tape(30, |_| Does::Goes), 2, |n| {
            sleep(Duration::from_millis(4));
            Ok(n)
        });
        let mut reader = source.open(None).await.unwrap();
        let all = impatiently(async || Ok(reader.next().await?.map(|(_, position)| position)));
        assert!(all.await.into_iter().eq(1..=30));
    }

    /// A thread cannot be cut off, but it does not go on with the next item that it has.
    #[tokio::test]
    async fn r26_no_thread_computes_any_more_once_the_reader_is_gone() {
        let (calls, is_closed) = (Arc::new(AtomicUsize::new(0)), Arc::<AtomicBool>::default());
        let waiting = Arc::new(AtomicUsize::new(0));
        let notes = (
            Arc::clone(&calls),
            Arc::clone(&is_closed),
            Arc::clone(&waiting),
        );
        let source = Compute::new(tape(i64::MAX, |_| Does::Goes), 2, move |n| {
            let (calls, is_closed, waiting) = &notes;
            calls.fetch_add(1, Relaxed);
            waiting.fetch_add(1, Relaxed);
            while is_closed.load(Relaxed) {
                sleep(Duration::from_millis(1));
            }
            waiting.fetch_sub(1, Relaxed);
            Ok(n)
        });
        let mut reader = source.open(None).await.unwrap();
        // They get many at once after a while, because each one is quick.
        for _ in 0..10_000 {
            reader.next().await.unwrap();
        }
        is_closed.store(true, Relaxed);
        let soon = Duration::from_millis(10);
        while waiting.load(Relaxed) < 2 {
            let _ = tokio::time::timeout(soon, reader.next()).await;
        }
        let before = calls.load(Relaxed);
        drop(reader);
        is_closed.store(false, Relaxed);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(calls.load(Relaxed), before);
    }

    #[test]
    fn a_thread_gets_as_many_items_as_keep_it_busy_for_a_moment() {
        let crew = Crew {
            f: Arc::new(()),
            size: AtomicUsize::new(1),
            is_left: Arc::default(),
        };
        let learns = |took, count| {
            crew.learn(Duration::from_micros(took), count);
            crew.size.load(Relaxed)
        };
        assert_eq!(learns(0, 1), 2, "not many more than before");
        assert_eq!(learns(1, 200), MOST);
        assert_eq!(learns(100 * 50, 50), 10);
        assert_eq!(learns(20_000, 10), 1);
    }
}
