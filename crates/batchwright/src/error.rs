//! The errors of the engine, and the ones the functions of a job return.

use crate::steps::StepReport;
use crate::store::{Cause, StepId};
use std::any::Any;
use std::error::Error as StdError;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::{fmt, io};

/// Any error at all.
pub type BoxError = Box<dyn StdError + Send + Sync + 'static>;

/// What the functions of a job return. Every error turns into the one in here with `?`,
/// also the ones of `anyhow` and those of the engine.
pub type Result<T, E = BoxError> = std::result::Result<T, E>;

/// Why a step, or a whole start, did not get to its end.
///
/// It is an ordinary error, so `?` turns it into whatever the job itself returns. `{error}` is
/// only what went wrong, and `{error:?}` also says why, down to the words of the database. Both can have data of an item in them, whatever
/// the [`mask`](crate::Job::mask) of the job is. For a place where nobody may see that there is [`masked`](Self::masked).
pub struct Error(Box<Inner>);

struct Inner {
    kind: ErrorKind,
    message: String,
    source: Option<BoxError>,
    steps: Vec<StepReport>,
    /// The message and its causes in the words of the store, if it has better ones.
    text: Option<String>,
    /// What the job makes of this, if a start has ended with it and the job changes such texts.
    masked: Option<String>,
    /// Whether the message says which step it is about.
    placed: bool,
    /// Whether what it is about counts as done all the same, so that no later start will see it.
    late: bool,
    /// The step that has ended with it.
    step: Option<OfStep>,
    /// Whether it is one of several, and one of them is not about the work of the step.
    is_mixed: bool,
    /// The same if one of them says that it is no use to go on.
    is_the_end: bool,
    /// Whether a start has ended with it. What its functions have said is about its own work, and not about that of a start around it.
    is_of_start: bool,
}

/// The step that has ended with an error.
#[derive(Debug, Clone)]
pub(crate) struct OfStep {
    pub at: StepId,
    /// The names that it has in older versions of the program.
    pub formerly: Vec<String>,
    /// The start that was in it. Its number is random, so that a run in another database is not taken for this one.
    pub start: i64,
    /// Whether the job has gone on without the step before.
    pub is_settled: bool,
    /// Whether all of the step is done, and the error came after that.
    pub is_done: bool,
}

/// What went wrong, for code that has to tell one from another.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ErrorKind {
    /// A function of the job returned an error, or more items were to blame than allowed.
    Function,
    /// The database refused something, or has lost what was saved in it.
    Database,
    /// The database could not be reached, did not answer in time, or said all the time that the same can work later. The next start
    /// goes on once it is back.
    Unavailable,
    /// The run was begun with other parameters, another source or other steps.
    Changed,
    /// The job returned without an error, but something it began is not done.
    Unfinished,
    /// Every process that worked on a part vanished, several times in a row.
    GivenUp,
    /// Somebody gave the run up, so nothing can be saved any more.
    Abandoned,
    /// Another process works on the run, and this start is one that wants to be [`alone`](crate::Job::alone).
    Running,
    /// Nothing was saved for a part for longer than the [`stall_limit`](crate::Job::stall_limit).
    Stalled,
    /// The tables are missing, or older or newer than this version of the crate.
    Tables,
    /// The start was asked to stop.
    Stopped,
    /// Another process works on this part now, or the job has left the work on it to a task and gone on without it.
    Lost,
    /// The engine was used in a way that cannot work.
    Misuse,
}

/// In a few words, for a program that shows or counts errors without what they say about the data. `{kind:?}` is the name. The words can get
/// better with every version, so compare the kinds and not these.
impl fmt::Display for ErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            ErrorKind::Function => "a function of the job has failed",
            ErrorKind::Database => "the database has refused something, or has lost it",
            ErrorKind::Unavailable => "the database is away",
            ErrorKind::Changed => "the run was begun with something else",
            ErrorKind::Unfinished => "something that was begun is not done",
            ErrorKind::GivenUp => "it was given up after it has failed too often",
            ErrorKind::Abandoned => "somebody has given the run up",
            ErrorKind::Running => "another process works on the run",
            ErrorKind::Stalled => "nothing was saved for too long",
            ErrorKind::Tables => "the tables do not fit this version",
            ErrorKind::Stopped => "the start was asked to stop",
            ErrorKind::Lost => "another process works on the part now",
            ErrorKind::Misuse => "the program uses the engine in a way that cannot work",
        })
    }
}

impl Error {
    /// What went wrong.
    pub fn kind(&self) -> ErrorKind {
        self.0.kind
    }

    /// The steps the program came to, if this is how a start ended.
    pub fn steps(&self) -> &[StepReport] {
        &self.0.steps
    }

    /// What the program can end with, so that whoever has started it knows what to do next. 75 and 78 are the numbers that
    /// `sysexits.h` has for this.
    ///
    /// | Code | What to do | [`kind`](Self::kind) |
    /// |---|---|---|
    /// | 75 | start it again later, and it goes on | `Stopped`, `Running`, `Unavailable`, `Lost` |
    /// | 78 | look at it first, because it would end like this again | `Changed`, `GivenUp`, `Abandoned`, `Tables`, `Misuse` |
    /// | 1 | nobody can tell | `Function` and all others |
    ///
    /// [The guide](crate::guide::running#a-cronjob) has a CronJob that goes by them.
    ///
    /// ```no_run
    /// # use batchwright::{Cx, Job, Result, store::Store};
    /// use std::process::ExitCode;
    ///
    /// # async fn import<Tx: Send>(cx: Cx<Tx>) -> Result<()> { Ok(()) }
    /// # async fn end<S: Store + Clone>(store: S) -> ExitCode {
    /// // At the end of `async fn main() -> ExitCode`.
    /// match Job::new("import", "2026-12-27").run(&store, import).await {
    ///     Ok(_) => ExitCode::SUCCESS,
    ///     Err(error) => {
    ///         eprintln!("{error:?}");
    ///         error.exit_code().into()
    ///     }
    /// }
    /// # }
    /// ```
    #[doc(alias("ExitCodeMapper", "exit_status"))]
    pub fn exit_code(&self) -> u8 {
        use ErrorKind::*;
        match self.0.kind {
            Stopped | Running | Unavailable | Lost => 75,
            Changed | GivenUp | Abandoned | Tables | Misuse => 78,
            Function | Database | Unfinished | Stalled => 1,
        }
    }

    /// All that `{error:?}` shows, after [`Job::mask`](crate::Job::mask) has changed it. This is what the log and the tables have as well, for
    /// a program whose output is seen by others:
    ///
    /// ```
    /// # use batchwright::{Cx, Job, Result, memory::{Memory, MemoryTx}};
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// # let store = Memory::new();
    /// # let import = async |_: Cx<MemoryTx>| Err::<(), _>("kim@example.org is not valid".into());
    /// let hide = |text: &str| text.replace("kim@example.org", "***");
    /// let job = Job::new("import", "2026-12-27").mask(hide);
    /// if let Err(error) = job.run(&store, import).await {
    ///     eprintln!("{}", error.masked()); // `import` failed: *** is not valid
    /// #   assert_eq!(error.masked(), "`import` failed: *** is not valid");
    /// #   assert_eq!(format!("{error:?}"), "`import` failed: kim@example.org is not valid");
    /// }
    /// # }
    /// ```
    ///
    /// Without a `mask` it is the same as `{error:?}`. So is that of an error that does not come from a start, such as one of
    /// [`Store::runs`](crate::store::Store::runs), because no job has anything to do with it.
    #[doc(alias = "redact")]
    pub fn masked(&self) -> String {
        match &self.0.masked {
            Some(masked) => masked.clone(),
            None => format!("{self:?}"),
        }
    }

    /// What [`masked`](Self::masked) says from now on.
    pub(crate) fn masked_by(mut self, mask: impl FnOnce(&str) -> String) -> Self {
        let text = format!("{self:?}");
        self.0.masked = Some(or_why_not(|| mask(&text)));
        self
    }

    /// How a start ended. If a step of another job has made this start, that one still has to say
    /// where it was.
    pub(crate) fn of_start(mut self, text: String, steps: Vec<StepReport>) -> Self {
        (self.0.text, self.0.steps, self.0.placed) = (Some(text), steps, false);
        self.0.is_of_start = true;
        self
    }

    /// The same error, which shows itself and its causes in the words of a store.
    pub(crate) fn in_words(
        mut self,
        words: impl Fn(&(dyn StdError + 'static)) -> Option<String>,
    ) -> Self {
        self.0.text = Some(chain(&self, words));
        self
    }

    /// Whether a run was refused because another process works on it.
    pub(crate) fn is_running(other: &str) -> Self {
        let what = format!(
            "another process works on this run ({other}), and this start wants to be alone"
        );
        Error::new(ErrorKind::Running, what)
    }

    /// An error that the engine takes for one of its own: from the code that connects a
    /// database, or [`Stopped`](ErrorKind::Stopped) from a function that ends early because of
    /// [`Cx::stopping`](crate::Cx::stopping).
    pub fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        Error(Box::new(Inner {
            kind,
            message: message.into(),
            source: None,
            steps: vec![],
            text: None,
            masked: None,
            placed: false,
            late: false,
            step: None,
            is_mixed: false,
            is_the_end: false,
            is_of_start: false,
        }))
    }

    /// One with which a step has ended.
    pub(crate) fn of_step(mut self, step: OfStep) -> Self {
        self.0.step = Some(step);
        self
    }

    pub(crate) fn step(&self) -> Option<OfStep> {
        self.0.step.clone()
    }

    /// Whether a step has ended with it because of its work, and because of nothing else (R4).
    pub(crate) fn is_about_the_work(&self) -> bool {
        use ErrorKind::{Function, GivenUp, Stalled};
        [Function, Stalled, GivenUp].contains(&self.0.kind) && !self.0.is_mixed
    }

    /// Whether a function of this start has said that it is no use to go on, however deep inside of the step it was.
    pub(crate) fn is_the_end(&self) -> bool {
        for cause in causes(self) {
            if let Some(own) = cause.downcast_ref::<Error>() {
                if own.0.is_of_start || own.0.is_the_end {
                    return !own.0.is_of_start;
                }
            } else if let Some(said) = cause.downcast_ref::<Said>() {
                return said.cause == Cause::Other;
            }
        }
        false
    }

    /// One that says what all of these say.
    pub(crate) fn of(mut self, errors: &[Error]) -> Self {
        self.0.is_mixed = !errors.iter().all(Error::is_about_the_work);
        self.0.is_the_end = errors.iter().any(Error::is_the_end);
        self
    }

    /// The same for the one with which the step ends, and for others that nobody else hears of.
    pub(crate) fn and<'a>(mut self, others: impl IntoIterator<Item = &'a Error>) -> Self {
        for other in others {
            self.0.is_mixed |= !(self.is_about_the_work() && other.is_about_the_work());
            self.0.is_the_end |= self.is_the_end() || other.is_the_end();
        }
        self
    }

    /// One whose message says which step it is about, or that is about none.
    pub(crate) fn placed(mut self) -> Self {
        self.0.placed = true;
        self
    }

    pub(crate) fn late(mut self) -> Self {
        self.0.late = true;
        self
    }

    pub(crate) fn of_kind(mut self, kind: ErrorKind) -> Self {
        self.0.kind = kind;
        self
    }

    pub(crate) fn is_late(&self) -> bool {
        let mut own = causes(self).filter_map(|e| e.downcast_ref::<Error>());
        own.any(|e| e.0.late)
    }

    /// Says what the error is about, unless it does so already.
    pub(crate) fn or_at(mut self, place: impl fmt::Display) -> Self {
        if !self.0.placed {
            self.0.message = format!("{place}: {}", self.0.message);
            // What another job made of it inside of this step is not what this one wants to show.
            (self.0.text, self.0.masked) = (None, None);
        }
        self.placed()
    }

    /// The same error with the one that caused it.
    pub fn because(mut self, source: impl Into<BoxError>) -> Self {
        self.0.source = Some(source.into());
        self
    }

    /// An error of a function of the job. One that came from the engine keeps its kind, also inside
    /// of another error.
    pub(crate) fn from_work(what: impl FnOnce() -> String, error: BoxError) -> Self {
        match error.downcast::<Error>() {
            Ok(own) if own.0.placed => *own,
            Ok(own) => own.or_at(what()),
            Err(other) => {
                let own = find::<Error>(&*other);
                let kind = own.map_or(ErrorKind::Function, Error::kind);
                let mut error = Error::new(kind, what());
                error.0.is_mixed = own.is_some_and(|own| own.0.is_mixed);
                error.because(other).placed()
            }
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0.message)
    }
}

/// The message and everything that caused it, because this is what a program shows
/// when its `main` returns the error.
impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0.text {
            Some(text) => f.write_str(text),
            None => f.write_str(&chain(self, |_| None)),
        }
    }
}

impl StdError for Error {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        self.0.source.as_deref().map(|e| e as _)
    }
}

/// An error, and after it everything that caused it.
///
/// These are the ones that [`source`](StdError::source) gives, and also what is inside of an
/// [`io::Error`], which its `source` passes over.
pub fn causes<'a>(
    error: &'a (dyn StdError + 'static),
) -> impl Iterator<Item = &'a (dyn StdError + 'static)> {
    std::iter::successors(Some(error), |error| {
        let inside = error.downcast_ref().and_then(io::Error::get_ref);
        match inside {
            Some(inside) => Some(inside as _),
            None => (*error).source(),
        }
    })
}

/// What stands for a text that the job cannot make (R31).
const NOT_SHOWN: &str = "it cannot be shown, because the function for it has panicked";

/// A text that code of the job makes: what an error of it says, or what it wants to have shown. If that panics, nothing else goes wrong
/// because of it.
pub(crate) fn or_why_not(text: impl FnOnce() -> String) -> String {
    catch_unwind(AssertUnwindSafe(text)).unwrap_or_else(|_| NOT_SHOWN.into())
}

/// An error and its causes in one line. A cause that the text before it already ends with is
/// not repeated. `words` can say better what one of them means.
pub(crate) fn chain(
    error: &(dyn StdError + 'static),
    words: impl Fn(&(dyn StdError + 'static)) -> Option<String>,
) -> String {
    let mut text = String::new();
    for cause in causes(error) {
        let cause = || words(cause).unwrap_or_else(|| cause.to_string());
        let cause = or_why_not(cause);
        if text.is_empty() {
            text = cause;
        } else if !text.ends_with(&cause) {
            text = format!("{text}: {cause}");
        }
    }
    text
}

/// Says that an error is nobody's fault, and that the same thing can work the next time.
///
/// The engine then does what it does for a lost connection to the database: it tries again for as long as the
/// [`patience`](crate::Job::patience) of the job, with growing [`pauses`](crate::Job::pauses), and no item is blamed.
/// It knows such errors of the database itself, every [`io::Error`] that says that a connection was refused or lost,
/// that there is no way to a host or no free port for it, or that it took too long, and the time limit of
/// `tokio::time::timeout`. This is for the others: a service that is busy, and the errors of an HTTP client. Many of
/// those have a type of their own that says nothing to the engine.
///
/// If such an error is about the item all the same, such as a host that only this one names, say so with [`bad`]. How often
/// an item is tried can also have [a limit](crate::Reading::tries).
///
/// | Returned by | What is tried again |
/// |---|---|
/// | [`map`](crate::Reading::map) and [`filter_map`](crate::Reading::filter_map) | the item, together with others of its chunk that have failed |
/// | [`map_chunk`](crate::Reading::map_chunk) | the chunk, or only the items that have such an error in the list |
/// | a [`Source`](crate::Source) and its reader | reading, after the last record |
/// | [`write`](crate::Reading::write), [`tx`](crate::Step::tx) | the function, in a new transaction |
/// | [`run`](crate::Step::run), and the function given to [`parts`](crate::Step::parts) | the function |
/// | [`send`](crate::Reading::send) | the chunk, if nothing went out ([`not_sent`]) or with [`Doubt::Resend`](crate::Doubt::Resend) |
/// | [`send_one`](crate::Reading::send_one) and [`send_each`](crate::Reading::send_each) | the items of which the same is true |
///
/// ```
/// # use batchwright::{Result, passing};
/// # struct Answer { status: u16, body: String }
/// # async fn get(id: i64) -> Result<Answer> { Ok(Answer { status: 200, body: String::new() }) }
/// async fn name(id: i64) -> Result<String> {
///     let answer = get(id).await.map_err(passing)?; // no connection
///     match answer.status {
///         200 => Ok(answer.body),
///         429 | 503 => Err(passing("the service is busy")),
///         status => Err(format!("status {status}").into()), // the item is to blame
///     }
/// }
/// ```
#[doc(alias("retry", "retryable", "temporary", "transient"))]
#[must_use = "it says nothing until the function returns it"]
pub fn passing(error: impl Into<BoxError>) -> BoxError {
    said(Cause::Passing, error)
}

/// Says that an item is to blame, whatever the error looks like. It is set aside, up to the
/// [`limit`](crate::Reading::max_rejects).
///
/// Any error of a function that gets one item is one about this item, unless it is a [`passing`] one. So there this is only for
/// an error that looks like one, such as a connection that is refused by a host that only this item names.
///
/// A writer gets many items, and with this it says that one of them is bad, as the database does. The engine looks for the
/// item in the same way: it gives the writer fewer of them, until one is alone.
///
/// ```no_run
/// # use batchwright::{Result, bad};
/// # struct Tx;
/// # async fn update(tx: &mut Tx, account: i64) -> Result<u64> { Ok(1) }
/// async fn save(tx: &mut Tx, accounts: &[i64]) -> Result<()> {
///     for account in accounts {
///         if update(tx, *account).await? == 0 {
///             return Err(bad(format!("there is no account {account}")));
///         }
///     }
///     Ok(())
/// }
/// ```
#[doc(alias("permanent", "reject", "skip"))]
#[must_use = "it says nothing until the function returns it"]
pub fn bad(error: impl Into<BoxError>) -> BoxError {
    said(Cause::Data, error)
}

/// Says that it is no use to go on: no item is to blame, and the same will not work the next time. The step ends at once, also if
/// items may be set aside or others wait for another try. If it has [`parts`](crate::Step::parts), this start begins no other one.
///
/// ```
/// # use batchwright::{Result, bad, fatal, passing};
/// /// What becomes of an item whose request was answered like this.
/// fn check(status: u16) -> Result<()> {
///     match status {
///         200 => Ok(()),
///         401 | 403 => Err(fatal("the password is wrong")), // it would be for all of them
///         429 | 503 => Err(passing("the service is busy")),
///         status => Err(bad(format!("status {status}"))),
///     }
/// }
/// ```
#[doc(alias("abort", "no_skip", "unrecoverable"))]
#[must_use = "it says nothing until the function returns it"]
pub fn fatal(error: impl Into<BoxError>) -> BoxError {
    said(Cause::Other, error)
}

/// What a function of the job says about its error. It counts more than what the error looks like.
#[derive(Debug)]
pub(crate) struct Said {
    pub cause: Cause,
    error: BoxError,
}

fn said(cause: Cause, error: impl Into<BoxError>) -> BoxError {
    let error = error.into();
    Box::new(Said { cause, error })
}

impl fmt::Display for Said {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.error.fmt(f)
    }
}

impl StdError for Said {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        Some(&*self.error)
    }
}

/// An error about a record, together with the text that the source has read for it. For a source that reads texts: if the step keeps
/// the items that are set aside (`keep_rejected`), this text is stored with the error.
///
/// ```
/// # use batchwright::{Result, raw};
/// fn parse(line: &str) -> Result<i64> {
///     line.trim().parse::<i64>().map_err(|e| raw(line, e))
/// }
/// let error = parse("a lot").unwrap_err();
/// assert_eq!(error.to_string(), "invalid digit found in string");
/// ```
#[must_use = "it says nothing until the function returns it"]
pub fn raw(text: impl Into<String>, error: impl Into<BoxError>) -> BoxError {
    let (text, error) = (text.into(), error.into());
    Box::new(Raw { text, error })
}

/// Made by [`raw`].
#[derive(Debug)]
pub(crate) struct Raw {
    pub text: String,
    error: BoxError,
}

impl fmt::Display for Raw {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.error.fmt(f)
    }
}

impl StdError for Raw {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        Some(&*self.error)
    }
}

/// An error of a function that works on an item while it is read, such as the one of `compute`. The engine gets it from the source, but
/// the record could be read.
#[derive(Debug)]
pub(crate) struct OfWork(pub BoxError);

impl fmt::Display for OfWork {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl StdError for OfWork {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        Some(&*self.0)
    }
}

/// A function of the job has panicked. The panic itself is kept for the end of the start.
#[derive(Debug)]
pub(crate) struct Panicked {
    text: String,
    /// Tells it from the others that the start keeps.
    pub number: i64,
}

impl Panicked {
    /// With the words of the panic, if it has some.
    pub fn new(panic: &(dyn Any + Send), number: i64) -> Self {
        let text = panic.downcast_ref::<String>().map(String::as_str);
        let text = text.or_else(|| panic.downcast_ref::<&str>().copied());
        Panicked {
            text: text.unwrap_or("without a text").into(),
            number,
        }
    }
}

impl fmt::Display for Panicked {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "the function panicked: {}", self.text)
    }
}

impl StdError for Panicked {}

/// This error, or the first one among its causes, that is of this type.
pub(crate) fn find<'a, E: StdError + 'static>(
    error: &'a (dyn StdError + 'static),
) -> Option<&'a E> {
    causes(error).find_map(|e| e.downcast_ref())
}

/// The same, but only of what a function has said itself. What is behind the error of another step or job was said there, and about
/// something else.
pub(crate) fn find_own<'a, E: StdError + 'static>(
    error: &'a (dyn StdError + 'static),
) -> Option<&'a E> {
    let is_other = |e: &Error| e.0.step.is_some() || e.0.is_of_start;
    let mut own = causes(error).take_while(|e| !e.downcast_ref().is_some_and(is_other));
    own.find_map(|e| e.downcast_ref())
}

pub(crate) fn has<E: StdError + 'static>(error: &(dyn StdError + 'static)) -> bool {
    find::<E>(error).is_some()
}

/// Says that nothing went out, for the function given to [`send`](crate::Reading::send), [`send_one`](crate::Reading::send_one) or
/// [`send_each`](crate::Reading::send_each).
///
/// After any other error nobody knows whether the items have arrived. So they are in doubt, and [`Doubt`](crate::Doubt) says what becomes
/// of them. This one takes them back, so the next start sends them as if for the first time. With [`passing`] around the error this start
/// does so.
///
/// It is about everything that the function was given, and in the list that `send_each` returns about one item. If some of these items went
/// out, it is the wrong answer.
///
/// ```
/// # use batchwright::{Result, not_sent};
/// # async fn connect() -> std::io::Result<()> { Ok(()) }
/// async fn send(mails: &[String]) -> Result<()> {
///     connect().await.map_err(not_sent)?; // no connection, so no mail
///     // ...
///     Ok(())
/// }
/// ```
#[must_use = "it says nothing until the function returns it"]
pub fn not_sent(error: impl Into<BoxError>) -> BoxError {
    Box::new(NotSent(error.into()))
}

/// It has no words of its own: whoever shows it says already that something cannot be sent.
#[derive(Debug)]
pub(crate) struct NotSent(BoxError);

impl fmt::Display for NotSent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl StdError for NotSent {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        Some(&*self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    #[test]
    fn any_error_becomes_one_of_the_job() {
        fn job() -> Result<()> {
            "7x".parse::<i32>()?;
            Ok(())
        }
        fn words() -> Result<()> {
            Err("no such day")?
        }
        assert_eq!(
            job().unwrap_err().to_string(),
            "invalid digit found in string"
        );
        assert_eq!(words().unwrap_err().to_string(), "no such day");
    }

    #[test]
    fn an_error_of_the_engine_keeps_its_kind_and_says_once_where_it_was() {
        let own = Error::new(ErrorKind::Misuse, "not sorted");
        let step = Error::from_work(|| "step `load`".into(), own.into());
        let job = Error::from_work(|| "`import` failed".into(), step.into());
        assert_eq!(
            (job.kind(), job.to_string()),
            (ErrorKind::Misuse, "step `load`: not sorted".into())
        );
    }

    #[test]
    fn r31_an_error_says_what_the_program_can_end_with() {
        use ErrorKind::*;
        let later = [Stopped, Running, Unavailable, Lost];
        let look_first = [Changed, GivenUp, Abandoned, Tables, Misuse];
        let others = [Function, Database, Unfinished, Stalled];
        for (kinds, code) in [(&later[..], 75), (&look_first, 78), (&others, 1)] {
            for kind in kinds {
                let error = Error::new(*kind, "it has ended");
                // The one that the program gets is often inside of another one.
                let of_job = Error::from_work(|| "`import` failed".into(), error.into());
                assert_eq!(of_job.exit_code(), code, "{kind:?}");
            }
        }
    }

    /// A program can show the kind alone, where nobody may see the data in an error.
    #[test]
    fn r31_each_kind_has_words_of_its_own() {
        use ErrorKind::*;
        let all = [
            Function,
            Database,
            Unavailable,
            Changed,
            Unfinished,
            GivenUp,
            Abandoned,
            Running,
            Stalled,
            Tables,
            Stopped,
            Lost,
            Misuse,
        ];
        let words: BTreeSet<_> = all.iter().map(ToString::to_string).collect();
        assert_eq!(words.len(), all.len());
        assert!(words.iter().all(|words| words.contains(' ')), "{words:?}");
    }

    #[test]
    fn debug_shows_the_causes_once() {
        let inner = Error::new(ErrorKind::Database, "duplicate key");
        let middle = Error::new(ErrorKind::Database, "cannot write: duplicate key").because(inner);
        let outer = Error::new(ErrorKind::Function, "step `load`").because(middle);
        assert_eq!(
            format!("{outer:?}"),
            "step `load`: cannot write: duplicate key"
        );
    }

    #[test]
    fn marks_are_found_in_both_orders_and_not_seen() {
        for error in [passing(not_sent("busy")), not_sent(passing("busy"))] {
            assert!(has::<Said>(&*error) && has::<NotSent>(&*error));
            assert_eq!(chain(&*error, |_| None), "busy");
        }
        let inside = Error::new(ErrorKind::Function, "no answer").because(passing("busy"));
        assert!(has::<Said>(&inside) && !has::<NotSent>(&inside));
        let first = find::<Said>(&*bad(passing("busy"))).map(|said| said.cause);
        assert_eq!(first, Some(Cause::Data), "the last word counts");
    }
}
