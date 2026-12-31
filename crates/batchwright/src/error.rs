//! The errors of the engine, and the ones the functions of a job return.

use crate::steps::StepReport;
use std::error::Error as StdError;
use std::{fmt, io};

/// Any error at all.
pub type BoxError = Box<dyn StdError + Send + Sync + 'static>;

/// What the functions of a job return. Every error turns into the one in here with `?`,
/// also the ones of `anyhow` and those of the engine.
pub type Result<T, E = BoxError> = std::result::Result<T, E>;

/// Why a step, or a whole start, did not get to its end.
///
/// It is an ordinary error, so `?` turns it into whatever the job itself returns. `{error}` is
/// only what went wrong, and `{error:?}` also says why, down to the words of the database.
pub struct Error(Box<Inner>);

struct Inner {
    kind: ErrorKind,
    message: String,
    source: Option<BoxError>,
    steps: Vec<StepReport>,
    /// The message and its causes in the words of the store, if it has better ones.
    text: Option<String>,
    /// Whether the message says which step it is about.
    placed: bool,
    /// Whether what it is about counts as done all the same, so that no later start will see it.
    late: bool,
}

/// What went wrong, for code that has to tell one from another.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ErrorKind {
    /// A function of the job returned an error, or more items were to blame than allowed.
    Function,
    /// The database refused something, did not answer for too long, or has lost what was
    /// saved in it.
    Database,
    /// The run was begun with other parameters, another source or other steps.
    Changed,
    /// The job returned without an error, but something it began is not done.
    Unfinished,
    /// Every process that worked on a part vanished, several times in a row.
    GivenUp,
    /// Somebody gave the run up, so nothing can be saved any more.
    Abandoned,
    /// Nothing was saved for longer than the time limit.
    TimeLimit,
    /// The tables are missing, or older or newer than this version of the crate.
    Tables,
    /// The start was asked to stop.
    Stopped,
    /// Another process works on this part now, or the job has left the work on it to a task and gone on without it.
    Lost,
    /// The engine was used in a way that cannot work.
    Misuse,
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

    /// How a start ended. If a step of another job has made this start, that one still has to say
    /// where it was.
    pub(crate) fn of_start(mut self, text: String, steps: Vec<StepReport>) -> Self {
        (self.0.text, self.0.steps, self.0.placed) = (Some(text), steps, false);
        self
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
            placed: false,
            late: false,
        }))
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
            self.0.text = None;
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
                let kind = find::<Error>(&*other).map_or(ErrorKind::Function, Error::kind);
                Error::new(kind, what()).because(other).placed()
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

/// An error and its causes in one line. A cause that the text before it already ends with is
/// not repeated. `words` can say better what one of them means.
pub(crate) fn chain(
    error: &(dyn StdError + 'static),
    words: impl Fn(&(dyn StdError + 'static)) -> Option<String>,
) -> String {
    let mut text = String::new();
    for cause in causes(error) {
        let cause = words(cause).unwrap_or_else(|| cause.to_string());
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
/// The engine then does what it does for a lost connection to the database: it tries again
/// for as long as the [`patience`](crate::Job::patience) of the job, with growing pauses, and
/// no item is blamed. It knows such errors of the database itself, every [`io::Error`] that says that a
/// connection was refused or lost, that there is no way to a host or that it took too long, and the time limit of
/// `tokio::time::timeout`. This is for the others: a service that is busy, and the errors of an HTTP client. Many of
/// those have a type of their own that says nothing to the engine.
///
/// If such an error is about the item all the same, such as a host that only this one names, return it as a text:
/// `.map_err(|e| e.to_string())`.
///
/// | Returned by | What is tried again |
/// |---|---|
/// | [`map`](crate::Reading::map) and [`filter_map`](crate::Reading::filter_map) | the item, and those after it that were read already |
/// | a [`Source`](crate::Source) and its reader | reading, after the last record |
/// | [`write`](crate::Reading::write), [`tx`](crate::Step::tx) | the function, in a new transaction |
/// | [`run`](crate::Step::run), and the function given to [`parts`](crate::Step::parts) | the function |
/// | [`send`](crate::Reading::send) | the chunk, if nothing went out ([`not_sent`]) or with [`Doubt::Resend`](crate::Doubt::Resend) |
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
pub fn passing(error: impl Into<BoxError>) -> BoxError {
    Box::new(Passing(error.into()))
}

#[derive(Debug)]
pub(crate) struct Passing(BoxError);

impl fmt::Display for Passing {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl StdError for Passing {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        Some(&*self.0)
    }
}

/// This error, or the first one among its causes, that is of this type.
pub(crate) fn find<'a, E: StdError + 'static>(
    error: &'a (dyn StdError + 'static),
) -> Option<&'a E> {
    causes(error).find_map(|e| e.downcast_ref())
}

pub(crate) fn has<E: StdError + 'static>(error: &(dyn StdError + 'static)) -> bool {
    find::<E>(error).is_some()
}

/// Says that nothing went out, for the function given to [`send`](crate::Reading::send).
///
/// After any other error nobody knows whether the items arrived, and the chunk stays
/// in doubt. This one takes the chunk back, so the next start sends it as if for the
/// first time. With [`passing`] around the error this start does so.
///
/// It is about the whole chunk. If some of its items went out, it is the wrong answer.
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
pub fn not_sent(error: impl Into<BoxError>) -> BoxError {
    Box::new(NotSent(error.into()))
}

#[derive(Debug)]
pub(crate) struct NotSent(BoxError);

impl fmt::Display for NotSent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "nothing was sent: {}", self.0)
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
            assert!(has::<Passing>(&*error) && has::<NotSent>(&*error));
            assert_eq!(chain(&*error, |_| None), "nothing was sent: busy");
        }
        let inside = Error::new(ErrorKind::Function, "no answer").because(passing("busy"));
        assert!(has::<Passing>(&inside) && !has::<NotSent>(&inside));
    }
}
