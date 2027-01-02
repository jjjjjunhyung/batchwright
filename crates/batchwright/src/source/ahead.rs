//! Reads on in a task of its own while the engine works on what it has.

use super::{Reader, Record, SaveFirst, Source};
use crate::error::{BoxError, Error, ErrorKind, Result, has};
use crate::log::Instrument;
use futures_util::FutureExt;
use serde_json::Value;
use std::any::Any;
use std::fmt;
use std::panic::{AssertUnwindSafe, resume_unwind};
use tokio::sync::{Semaphore, mpsc, oneshot};
use tokio::task::AbortHandle;

/// Reads the next records while others are worked on or saved. Made by [`Reading::ahead`](crate::Reading::ahead).
#[derive(Debug, Clone)]
pub struct Ahead<S> {
    source: S,
    records: usize,
}

impl<S> Ahead<S> {
    pub(crate) fn new(source: S, records: usize) -> Self {
        Ahead { source, records }
    }
}

impl<S> Source for Ahead<S>
where
    S: Source<Item: 'static, Position: Clone + 'static, Reader: 'static>,
{
    type Item = S::Item;
    type Position = S::Position;
    type Reader = AheadReader<S::Item, S::Position>;
    const EXACT: bool = S::EXACT;
    const SURE: bool = S::SURE;
    const WORKS: bool = S::WORKS;
    const LETS_GO: bool = true;

    async fn describe(&self) -> Result<Value> {
        if self.records == 0 {
            let what = "`ahead(0)` would read nothing ahead";
            return Err(Error::new(ErrorKind::Misuse, what).into());
        }
        self.source.describe().await
    }

    fn settings(&self) -> Value {
        self.source.settings()
    }

    async fn open(&self, after: Option<S::Position>) -> Result<Self::Reader> {
        let reader = self.source.open(after).await?;
        let (records, hears) = read_on(reader, self.records);
        Ok(AheadReader { records, hears })
    }
}

/// Reads an [`Ahead`].
pub struct AheadReader<T, P> {
    records: Records<T, P>,
    hears: Hears<P>,
}

impl<T, P> fmt::Debug for AheadReader<T, P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AheadReader")
            .field("records", &self.records.from.len())
            .finish_non_exhaustive()
    }
}

impl<T: Send, P: Clone + Send + Sync> Reader for AheadReader<T, P> {
    type Item = T;
    type Position = P;

    async fn next(&mut self) -> Result<Option<Record<T, P>>> {
        self.records.next().await
    }

    async fn saved(&mut self, position: &P) -> Result<()> {
        self.hears.saved(position, self.records.is_over).await
    }
}

/// What a function has returned in a task or on another thread, or its panic.
pub(super) type Said<T> = Result<Result<T>, Box<dyn Any + Send>>;

/// The same for a source: the next record, its end or its error.
pub(super) type Next<T, P> = Said<Option<Record<T, P>>>;

/// The same here. A panic goes on, as if nothing was in between.
pub(super) fn said<T>(said: Said<T>) -> Result<T> {
    said.unwrap_or_else(|panic| resume_unwind(panic))
}

/// For a task that is gone without having said how it ended, such as one whose runtime is over.
pub(super) fn cut_off() -> BoxError {
    "the task that reads ahead was cut off before the source was at its end".into()
}

/// What a task has read, one record after the other, and how that has ended.
pub(super) struct Records<T, P> {
    pub(super) from: mpsc::Receiver<Next<T, P>>,
    /// Whether the source has said that it is at its end.
    pub(super) is_over: bool,
    task: AbortHandle,
}

impl<T, P> Records<T, P> {
    async fn next(&mut self) -> Result<Option<Record<T, P>>> {
        if self.is_over {
            return Ok(None);
        }
        // That nothing comes any more is not the end. Only the source can say so.
        let next = said(self.from.recv().await.ok_or_else(cut_off)?)?;
        self.is_over = next.is_none();
        Ok(next)
    }
}

impl<T, P> Drop for Records<T, P> {
    fn drop(&mut self) {
        // After the end the task only waits for what is saved, and it ends by itself once nobody can tell it any more.
        if !self.is_over {
            self.task.abort();
        }
    }
}

/// Lets the source in the task hear of what is saved.
pub(super) struct Hears<P>(mpsc::UnboundedSender<Saved<P>>);

struct Saved<P> {
    position: P,
    /// For whoever waits for what the source says to it.
    answer: Option<oneshot::Sender<Said<()>>>,
}

impl<P: Clone> Hears<P> {
    /// Nobody waits for the source while it reads on. If it returns an error, that comes in place of the next record. After the last one
    /// this waits, because the reader can be dropped as soon as it returns.
    pub(super) async fn saved(&self, position: &P, is_over: bool) -> Result<()> {
        let (answer, answered) = oneshot::channel();
        let saved = Saved {
            position: position.clone(),
            answer: is_over.then_some(answer),
        };
        let sent = self.0.send(saved);
        if !is_over {
            return Ok(());
        }
        sent.map_err(|_| cut_off())?;
        said(answered.await.map_err(|_| cut_off())?)
    }
}

/// Reads in a task. At most this many records are there that nobody has asked for.
#[allow(clippy::type_complexity)]
pub(super) fn read_on<R>(
    reader: R,
    records: usize,
) -> (Records<R::Item, R::Position>, Hears<R::Position>)
where
    R: Reader<Item: Send + 'static, Position: Send + Sync + 'static> + 'static,
{
    let (to, from) = mpsc::channel(records.min(Semaphore::MAX_PERMITS));
    let (hears, told) = mpsc::unbounded_channel();
    let task = tokio::spawn(read(reader, to, told).in_current_span());
    let records = Records {
        from,
        is_over: false,
        task: task.abort_handle(),
    };
    (records, Hears(hears))
}

/// Reads until the source is at its end or has failed. Between two records it hears of what is saved, and after the last one as well.
async fn read<R>(
    mut reader: R,
    to: mpsc::Sender<Next<R::Item, R::Position>>,
    mut told: mpsc::UnboundedReceiver<Saved<R::Position>>,
) where
    R: Reader<Item: Send, Position: Send + Sync>,
{
    loop {
        // First the room, so that no record is read for which there is none.
        let (room, failed) = tokio::select! {
            biased;
            Some(Saved { position, .. }) = told.recv() => match hear(&mut reader, &position).await {
                Ok(Ok(())) => continue,
                failed => (to.reserve().await, Some(failed.map(|failed| failed.map(|()| None)))),
            },
            room = to.reserve() => (room, None),
        };
        // Nobody reads any more.
        let Ok(room) = room else {
            return;
        };
        let next = match failed {
            Some(failed) => failed,
            None => {
                let next = AssertUnwindSafe(reader.next()).catch_unwind().await;
                next.map(|next| next.map_err(not_ahead))
            }
        };
        let (goes_on, has_panicked) = (matches!(next, Ok(Ok(Some(_)))), next.is_err());
        room.send(next);
        if has_panicked {
            return;
        }
        if !goes_on {
            break;
        }
    }
    drop(to);

    let mut failed = None;
    while let Some(Saved { position, answer }) = told.recv().await {
        let said = match failed.take() {
            Some(failed) => failed,
            None => hear(&mut reader, &position).await,
        };
        match answer {
            Some(answer) => drop(answer.send(said)),
            // For whoever asks next.
            None if matches!(said, Ok(Ok(()))) => {}
            None => failed = Some(said),
        }
    }
}

async fn hear<R: Reader<Position: Sync>>(reader: &mut R, position: &R::Position) -> Said<()> {
    AssertUnwindSafe(reader.saved(position))
        .catch_unwind()
        .await
}

/// A query that does not look at its key gives items again until they are saved, and here nobody waits for that (R27).
fn not_ahead(error: BoxError) -> BoxError {
    if !has::<SaveFirst>(&*error) {
        return error;
    }
    let what = format!(
        "{error}. A query that does not look at its key, such as one for what is not done yet, does not go together with \
         `ahead` and `compute`, because what was given out comes again until it is saved"
    );
    Error::new(ErrorKind::Misuse, what).into()
}

#[cfg(test)]
pub(super) mod tests {
    use super::super::{Compute, WithPosition, pages};
    use super::*;
    use serde_json::json;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use tokio::time::{sleep, timeout};

    /// What a source does when it comes to a record, or hears that it is saved.
    #[derive(Debug, Clone, Copy, PartialEq)]
    pub enum Does {
        Goes,
        /// The record cannot be read.
        Broken,
        Fails,
        Panics,
        /// It takes its time.
        Waits(u64),
    }

    /// The numbers from 1 on. Each of them is its own position.
    #[derive(Clone)]
    pub struct Tape {
        last: i64,
        reads: fn(i64) -> Does,
        hears: fn(i64) -> Does,
        pub notes: Arc<Notes>,
    }

    #[derive(Default)]
    pub struct Notes {
        /// How many records were read.
        read: AtomicUsize,
        heard: Mutex<Vec<i64>>,
        /// How many readers there are.
        open: AtomicUsize,
        /// Whether a reader was asked for something while it was busy, or after it has panicked.
        is_wrong: AtomicBool,
    }

    pub struct TapeReader {
        next: i64,
        tape: Tape,
        is_busy: bool,
    }

    impl Drop for TapeReader {
        fn drop(&mut self) {
            self.tape.notes.open.fetch_sub(1, Relaxed);
        }
    }

    pub fn tape(last: i64, reads: fn(i64) -> Does) -> Tape {
        Tape {
            last,
            reads,
            hears: |_| Does::Goes,
            notes: Arc::default(),
        }
    }

    impl Tape {
        fn hears(mut self, hears: fn(i64) -> Does) -> Self {
            self.hears = hears;
            self
        }

        pub fn read(&self) -> usize {
            self.notes.read.load(Relaxed)
        }

        fn heard(&self) -> Vec<i64> {
            self.notes.heard.lock().unwrap().clone()
        }

        /// Waits until nobody reads any more.
        pub async fn is_left(&self) {
            let left = async {
                while self.notes.open.load(Relaxed) > 0 {
                    sleep(Duration::from_millis(1)).await;
                }
            };
            let left = timeout(Duration::from_secs(60), left).await;
            left.expect("somebody still reads");
            assert!(!self.notes.is_wrong.load(Relaxed), "it was disturbed");
        }
    }

    impl Source for Tape {
        type Item = i64;
        type Position = i64;
        type Reader = TapeReader;
        const EXACT: bool = true;
        const SURE: bool = true;

        async fn describe(&self) -> Result<Value> {
            Ok(json!("tape"))
        }

        fn settings(&self) -> Value {
            json!({ "last": self.last })
        }

        async fn open(&self, after: Option<i64>) -> Result<TapeReader> {
            self.notes.open.fetch_add(1, Relaxed);
            Ok(TapeReader {
                next: after.unwrap_or(0) + 1,
                tape: self.clone(),
                is_busy: false,
            })
        }
    }

    impl TapeReader {
        async fn acts(&mut self, does: Does) -> Result<()> {
            let was_busy = std::mem::replace(&mut self.is_busy, true);
            self.tape.notes.is_wrong.fetch_or(was_busy, Relaxed);
            let done = match does {
                Does::Goes | Does::Broken => Ok(()),
                Does::Fails => Err("the tape is torn".into()),
                Does::Panics => panic!("the tape burns"),
                Does::Waits(millis) => {
                    sleep(Duration::from_millis(millis)).await;
                    Ok(())
                }
            };
            self.is_busy = false;
            done
        }
    }

    impl Reader for TapeReader {
        type Item = i64;
        type Position = i64;

        async fn next(&mut self) -> Result<Option<Record<i64, i64>>> {
            let n = self.next;
            if n > self.tape.last {
                return Ok(None);
            }
            let does = (self.tape.reads)(n);
            self.acts(does).await?;
            self.next += 1;
            self.tape.notes.read.fetch_add(1, Relaxed);
            let item = match does {
                Does::Broken => Err(format!("the record {n} is broken").into()),
                _ => Ok(n),
            };
            Ok(Some((item, n)))
        }

        async fn saved(&mut self, position: &i64) -> Result<()> {
            self.acts((self.tape.hears)(*position)).await?;
            self.tape.notes.heard.lock().unwrap().push(*position);
            Ok(())
        }
    }

    /// Reads until something ends it: the records, and how it ended.
    pub async fn all<R: Reader<Item = i64, Position = i64>>(
        reader: &mut R,
    ) -> (Vec<String>, String) {
        let mut all = vec![];
        loop {
            match AssertUnwindSafe(reader.next()).catch_unwind().await {
                Ok(Ok(Some((item, position)))) => {
                    let item = item.map_or_else(|e| e.to_string(), |item| item.to_string());
                    all.push(format!("{item} at {position}"));
                }
                Ok(Ok(None)) => return (all, "the end".into()),
                Ok(Err(error)) => return (all, error.to_string()),
                Err(panic) => {
                    let text = panic.downcast_ref::<&str>().expect("it has no text");
                    return (all, format!("a panic: {text}"));
                }
            }
        }
    }

    /// Whoever asks once more after an error or a panic gets an error. It must not look like the end, and nobody waits for ever.
    async fn stays_over<R: Reader<Item = i64, Position = i64>>(reader: &mut R, how: &str) {
        let again = timeout(Duration::from_secs(600), reader.next()).await;
        match again.expect("it waits for ever") {
            Ok(None) => assert_eq!(how, "the end"),
            Ok(Some(_)) => panic!("there is one more after {how}"),
            Err(_) => assert_ne!(how, "the end"),
        }
    }

    const SCRIPTS: [fn(i64) -> Does; 5] = [
        |_| Does::Goes,
        |n| if n % 3 == 0 { Does::Broken } else { Does::Goes },
        |n| {
            if n % 5 == 0 {
                Does::Waits(1)
            } else {
                Does::Goes
            }
        },
        |n| if n == 13 { Does::Fails } else { Does::Goes },
        |n| if n == 13 { Does::Panics } else { Does::Goes },
    ];

    #[tokio::test(start_paused = true)]
    async fn r26_what_is_read_ahead_comes_as_if_it_was_not() {
        for (of, reads) in SCRIPTS.into_iter().enumerate() {
            for last in [0, 1, 12, 13, 23] {
                for after in [None, Some(1), Some(12)] {
                    let tape = || tape(last, reads);
                    let (right, how) = all(&mut tape().open(after).await.unwrap()).await;
                    for records in [1, 2, 7, 100] {
                        let what = format!("script {of}, {last} records, {records} ahead");
                        let ahead = Ahead::new(tape(), records);
                        let mut ahead = ahead.open(after).await.unwrap();
                        let said = all(&mut ahead).await;
                        assert_eq!(said, (right.clone(), how.clone()), "{what}");
                        stays_over(&mut ahead, &how).await;
                        let compute = Compute::new(tape(), records, Ok);
                        let mut compute = compute.open(after).await.unwrap();
                        let said = all(&mut compute).await;
                        assert_eq!(said, (right.clone(), how.clone()), "{what}");
                        stays_over(&mut compute, &how).await;
                    }
                }
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn r26_no_more_is_read_ahead_than_set() {
        for records in [1, 5, 50] {
            let tape = tape(100, |_| Does::Goes);
            let ahead = Ahead::new(tape.clone(), records);
            let mut reader = ahead.open(None).await.unwrap();
            for taken in 0..10 {
                sleep(Duration::from_millis(1)).await;
                assert_eq!(tape.read(), taken + records);
                reader.next().await.unwrap();
            }
        }
    }

    #[tokio::test]
    async fn r30_no_number_is_too_large_to_read_ahead() {
        let ahead = Ahead::new(tape(9, |_| Does::Goes), usize::MAX);
        let (records, _) = all(&mut ahead.open(None).await.unwrap()).await;
        assert_eq!(records.len(), 9);
        let compute = Compute::new(tape(9, |_| Does::Goes), usize::MAX, Ok);
        let (records, _) = all(&mut compute.open(None).await.unwrap()).await;
        assert_eq!(records.len(), 9);
    }

    /// The program is about to end, and its runtime is over. The engine must not take this for the end of the source.
    #[test]
    fn r26_a_task_that_was_cut_off_is_no_end() {
        let runtime = || {
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .unwrap()
        };
        let (one, other) = (runtime(), runtime());
        let waits = |n| {
            if n == 4 {
                Does::Waits(600_000)
            } else {
                Does::Goes
            }
        };
        let (mut ahead, mut compute) = one.block_on(async {
            let ahead = Ahead::new(tape(100, waits), 10).open(None).await;
            let compute = Compute::new(tape(100, waits), 10, Ok).open(None).await;
            sleep(Duration::from_millis(50)).await;
            (ahead.unwrap(), compute.unwrap())
        });
        one.shutdown_background();
        let (ahead, compute) =
            other.block_on(async { (all(&mut ahead).await, all(&mut compute).await) });
        for (records, how) in [ahead, compute] {
            assert!(records.len() <= 3, "{records:?}");
            assert!(how.contains("was cut off"), "{how}");
        }
    }

    /// It takes ten seconds to read the eighth record. Nobody waits that long to say that something is saved, and it is not disturbed.
    #[tokio::test(start_paused = true)]
    async fn r26_a_source_that_is_read_ahead_hears_what_is_saved_between_two_records() {
        async fn hears(tape: Tape, source: impl Source<Item = i64, Position = i64>) {
            let mut reader = source.open(None).await.unwrap();
            for _ in 1..=7 {
                reader.next().await.unwrap();
            }
            let since = tokio::time::Instant::now();
            for saved in [3, 7] {
                reader.saved(&saved).await.unwrap();
            }
            assert!(since.elapsed() < Duration::from_secs(1));
            sleep(Duration::from_secs(1)).await;
            let (rest, how) = all(&mut reader).await;
            assert_eq!((rest.len(), &*how), (3, "the end"));
            assert_eq!(tape.heard(), [3, 7]);
            // After the last one the reader can go away at once.
            reader.saved(&10).await.unwrap();
            drop(reader);
            assert_eq!(tape.heard(), [3, 7, 10]);
            tape.is_left().await;
        }
        let waits = |n| {
            if n == 8 {
                Does::Waits(10_000)
            } else {
                Does::Goes
            }
        };
        let one = tape(10, waits);
        hears(one.clone(), Ahead::new(one, 5)).await;
        let one = tape(10, waits);
        hears(one.clone(), Compute::new(one, 2, Ok)).await;
        let one = tape(10, waits);
        hears(one.clone(), Ahead::new(Compute::new(one, 2, Ok), 3)).await;
    }

    /// An error of it comes as one of reading, and after the last record at once.
    #[tokio::test(start_paused = true)]
    async fn r26_what_a_source_says_to_what_is_saved_is_not_lost() {
        async fn says(source: impl Source<Item = i64, Position = i64>, saved: i64) -> String {
            let mut reader = source.open(None).await.unwrap();
            for _ in 1..=saved {
                reader.next().await.unwrap();
            }
            let said = async {
                reader.saved(&saved).await?;
                // The source has come to its end before it hears of it, or not.
                sleep(Duration::from_secs(1)).await;
                while reader.next().await?.is_some() {}
                reader.saved(&10).await
            };
            match AssertUnwindSafe(said).catch_unwind().await {
                Ok(said) => said.map_or_else(|e| e.to_string(), |()| "nothing".into()),
                Err(panic) => panic.downcast_ref::<&str>().unwrap().to_string(),
            }
        }
        type Case = (fn(i64) -> Does, &'static str);
        let hears: [Case; 2] = [
            (
                |n| if n < 10 { Does::Fails } else { Does::Goes },
                "the tape is torn",
            ),
            (
                |n| if n < 10 { Does::Panics } else { Does::Goes },
                "the tape burns",
            ),
        ];
        for (hears, said) in hears {
            for saved in [1, 4, 9] {
                for records in [1, 3, 100] {
                    let tape = || tape(10, |_| Does::Goes).hears(hears);
                    let what = format!("{saved} is saved, {records} ahead");
                    assert_eq!(
                        says(Ahead::new(tape(), records), saved).await,
                        said,
                        "{what}"
                    );
                    let compute = Compute::new(tape(), records, Ok);
                    assert_eq!(says(compute, saved).await, said, "{what}");
                }
            }
        }
        let last =
            tape(10, |_| Does::Goes).hears(|n| if n == 10 { Does::Fails } else { Does::Goes });
        assert_eq!(
            says(Ahead::new(last.clone(), 3), 4).await,
            "the tape is torn"
        );
        assert_eq!(says(Compute::new(last, 3, Ok), 4).await, "the tape is torn");
    }

    #[tokio::test(start_paused = true)]
    async fn r26_nothing_is_read_any_more_once_the_reader_is_gone() {
        let waits = |n| {
            if n > 1 {
                Does::Waits(600_000)
            } else {
                Does::Goes
            }
        };
        for reads in [|_| Does::Goes, waits] as [fn(i64) -> Does; 2] {
            let tape = tape(i64::MAX, reads);
            let mut ahead = Ahead::new(tape.clone(), 5).open(None).await.unwrap();
            let mut compute = Compute::new(tape.clone(), 2, Ok).open(None).await.unwrap();
            ahead.next().await.unwrap();
            compute.next().await.unwrap();
            drop((ahead, compute));
            tape.is_left().await;
            let read = tape.read();
            sleep(Duration::from_secs(100)).await;
            assert_eq!(tape.read(), read);
        }
    }

    /// The same one, but it says nothing about its positions.
    struct Unsure(Tape);

    impl Source for Unsure {
        type Item = i64;
        type Position = i64;
        type Reader = TapeReader;

        async fn describe(&self) -> Result<Value> {
            self.0.describe().await
        }

        async fn open(&self, after: Option<i64>) -> Result<TapeReader> {
            self.0.open(after).await
        }
    }

    /// The engine looks at the positions of a source that is not sure of them, also if there is another one around it.
    #[test]
    fn r26_a_source_around_another_one_is_only_as_sure_as_that_one() {
        fn says<S: Source>(_: &S) -> [bool; 2] {
            [S::EXACT, S::SURE]
        }
        let sure = || tape(1, |_| Does::Goes);
        assert_eq!(says(&Ahead::new(sure(), 1)), [true; 2]);
        assert_eq!(says(&WithPosition(sure())), [true; 2]);
        assert_eq!(says(&Compute::new(sure(), 1, Ok)), [true; 2]);
        let unsure = || Unsure(sure());
        assert_eq!(says(&Ahead::new(unsure(), 1)), [false; 2]);
        assert_eq!(says(&WithPosition(unsure())), [false; 2]);
        assert_eq!(says(&Compute::new(unsure(), 1, Ok)), [false; 2]);
    }

    /// Whether a function works on the items meanwhile, and whether a task reads on by itself.
    #[test]
    fn r17_a_source_around_another_one_says_what_goes_on_in_it() {
        fn says<S: Source>(_: &S) -> [bool; 2] {
            [S::WORKS, S::LETS_GO]
        }
        let plain = || tape(1, |_| Does::Goes);
        let ahead = || Ahead::new(plain(), 1);
        let computes = || Compute::new(plain(), 1, Ok);
        assert_eq!(says(&plain()), [false, false]);
        assert_eq!(says(&WithPosition(plain())), [false, false]);
        assert_eq!(says(&ahead()), [false, true]);
        assert_eq!(says(&WithPosition(ahead())), [false, true]);
        assert_eq!(says(&computes()), [true, true]);
        assert_eq!(says(&WithPosition(computes())), [true, true]);
        assert_eq!(says(&Ahead::new(computes(), 1)), [true, true]);
        assert_eq!(says(&Compute::new(ahead(), 1, Ok)), [true, true]);
    }

    /// Reads to the end, but does not wait long for a record, and asks again after an error.
    pub async fn impatiently<T>(mut next: impl AsyncFnMut() -> Result<Option<T>>) -> Vec<T> {
        let mut all = vec![];
        for wait in [1, 15, 25, 35].into_iter().cycle().take(1000) {
            match timeout(Duration::from_millis(wait), next()).await {
                Ok(Ok(Some(one))) => all.push(one),
                Ok(Ok(None)) => return all,
                Ok(Err(_)) | Err(_) => {}
            }
        }
        panic!("it does not come to its end");
    }

    /// A chunk whose time is over does not wait for the source.
    #[tokio::test(start_paused = true)]
    async fn r26_a_record_that_nobody_waits_for_any_more_comes_with_the_next_call() {
        let ahead = Ahead::new(tape(30, |_| Does::Waits(10)), 3);
        let mut reader = ahead.open(None).await.unwrap();
        let all = impatiently(async || Ok(reader.next().await?.map(|(_, position)| position)));
        assert!(all.await.into_iter().eq(1..=30));
    }

    /// What it has given out comes again until it is saved. Read ahead it is never saved in time.
    #[tokio::test]
    async fn r27_a_query_that_does_not_look_at_its_key_is_not_read_ahead() {
        let fetch = |_: Option<i64>| async { Ok(vec![1, 2, 3]) };
        let mut reader = Ahead::new(pages("id", fetch, |n| *n), 10)
            .open(None)
            .await
            .unwrap();
        let (records, how) = all(&mut reader).await;
        assert_eq!(records.len(), 3);
        for part in ["`id` 1 came after 2", "not done yet", "`ahead`"] {
            assert!(how.contains(part), "{how}");
        }
    }
}
