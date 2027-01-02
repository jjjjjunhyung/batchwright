//! What batchwright says while it works, for tests about it.

use std::fmt::{Debug, Write};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;
use tokio::time::Instant;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::subscriber::{DefaultGuard, set_default};
use tracing::{Dispatch, Event, Metadata, Subscriber};

/// Hears everything that batchwright says on this thread for as long as it lives. The steps are named by a line for each span,
/// such as `SPAN job job=import key=1`, and the events by one like `WARN tries again error=.. pause=..`.
#[derive(Debug)]
pub struct Events {
    lines: Arc<Mutex<Vec<(Duration, String)>>>,
    _guard: DefaultGuard,
}

impl Events {
    /// From now on.
    #[allow(clippy::new_without_default)] // It changes something.
    pub fn new() -> Self {
        Self::of(false)
    }

    /// The same, and also what all others say, such as the driver of a database.
    pub fn of_everybody() -> Self {
        Self::of(true)
    }

    fn of(everybody: bool) -> Self {
        // `tracing` remembers of each event whether anybody wants to hear it. As long as there is one listener only, it asks the thread that
        // comes to the event first, and that can be the one of another test, which does not listen. So there is always a second one.
        static SECOND: OnceLock<Dispatch> = OnceLock::new();
        SECOND.get_or_init(|| Dispatch::new(Listener::new(&Arc::default())));
        let lines = Arc::default();
        let listener = Listener {
            everybody,
            ..Listener::new(&lines)
        };
        let _guard = set_default(listener);
        Events { lines, _guard }
    }

    /// Prints all of it from now on, on every thread. For a program that a test has started.
    pub fn print() {
        let listener = Listener {
            prints: true,
            ..Listener::new(&Arc::default())
        };
        tracing::subscriber::set_global_default(listener).expect("nobody else listens");
    }

    /// The lines with this text in them, in the order in which they came.
    pub fn with(&self, text: &str) -> Vec<String> {
        self.all(text).into_iter().map(|(_, line)| line).collect()
    }

    /// How long after the beginning each of these lines came, in milliseconds of the clock that a test can pause.
    pub fn when(&self, text: &str) -> Vec<u64> {
        let all = self.all(text).into_iter();
        all.map(|(at, _)| at.as_millis() as u64).collect()
    }

    fn all(&self, text: &str) -> Vec<(Duration, String)> {
        let lines = self.lines.lock().unwrap_or_else(PoisonError::into_inner);
        let with = lines.iter().filter(|(_, line)| line.contains(text));
        with.cloned().collect()
    }
}

struct Listener {
    lines: Arc<Mutex<Vec<(Duration, String)>>>,
    everybody: bool,
    prints: bool,
    spans: AtomicU64,
    began: Instant,
}

impl Listener {
    fn new(lines: &Arc<Mutex<Vec<(Duration, String)>>>) -> Self {
        Listener {
            lines: Arc::clone(lines),
            everybody: false,
            prints: false,
            spans: AtomicU64::new(0),
            began: Instant::now(),
        }
    }

    fn say(&self, line: String) {
        if self.prints {
            println!("{line}");
        }
        let mut lines = self.lines.lock().unwrap_or_else(PoisonError::into_inner);
        lines.push((self.began.elapsed(), line));
    }
}

/// Puts the fields into a line. The message has no name.
struct Line(String);

impl Visit for Line {
    fn record_str(&mut self, field: &Field, value: &str) {
        let _ = write!(self.0, " {}={value}", field.name());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        let _ = match field.name() {
            "message" => write!(self.0, " {value:?}"),
            name => write!(self.0, " {name}={value:?}"),
        };
    }
}

impl Subscriber for Listener {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        // Exactly this one (R32). So the tests about what is said do not find an event with another target.
        self.everybody || metadata.target() == "batchwright"
    }

    fn new_span(&self, span: &Attributes<'_>) -> Id {
        let mut line = Line(format!("SPAN {}", span.metadata().name()));
        span.record(&mut line);
        self.say(line.0);
        Id::from_u64(self.spans.fetch_add(1, Relaxed) + 1)
    }

    fn record(&self, _: &Id, _: &Record<'_>) {}

    fn record_follows_from(&self, _: &Id, _: &Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut line = Line(event.metadata().level().to_string());
        event.record(&mut line);
        self.say(line.0);
    }

    fn enter(&self, _: &Id) {}

    fn exit(&self, _: &Id) {}
}
