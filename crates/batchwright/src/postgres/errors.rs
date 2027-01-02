//! What the errors of sqlx and PostgreSQL mean, and how to say it.

use crate::shared::OfTheEngine;
use crate::store::{Cause, causes, failed_call};
use crate::{BoxError, Error};
use sqlx::error::DatabaseError;
use sqlx::postgres::{PgDatabaseError, PgSeverity};
use std::error::Error as StdError;

/// An error of a call that is not made by the engine.
pub(crate) fn error(what: &str, error: BoxError) -> Error {
    let cause = cause(&*error);
    failed_call(what, error, cause, words)
}

/// An error of a statement of the engine. The role can have a time limit for each statement, and one that waits for somebody
/// else, such as a `vacuum full`, is over it before that has ended. That passes, but not for a function of the job, whose
/// statement is just too slow.
pub(crate) fn of_the_engine(error: BoxError) -> BoxError {
    let its = error.downcast_ref::<sqlx::Error>().and_then(code);
    match its.as_deref() {
        Some("57014") => OfTheEngine(error).into(),
        _ => error,
    }
}

pub(crate) fn code(error: &sqlx::Error) -> Option<String> {
    error.as_database_error()?.code().map(Into::into)
}

/// Whether the server does nothing more in this transaction, because a statement has failed in it before.
pub(crate) fn is_aborted(error: &sqlx::Error) -> bool {
    code(error).as_deref() == Some("25P02")
}

/// Whether there is no savepoint with the name that somebody wants to go back to, or no transaction at all. A savepoint ends with its
/// transaction.
pub(crate) fn has_no_savepoint(error: &sqlx::Error) -> bool {
    matches!(code(error).as_deref(), Some("3B001" | "25P01"))
}

pub(crate) fn severity(error: &sqlx::Error) -> Option<PgSeverity> {
    let error = error.as_database_error()?;
    Some(error.try_downcast_ref::<PgDatabaseError>()?.severity())
}

/// Whether the server itself has said that the same can work the next time, such as after a deadlock.
pub(crate) fn gives_way(error: &(dyn StdError + 'static)) -> bool {
    let of_the_server = error
        .downcast_ref()
        .and_then(sqlx::Error::as_database_error);
    of_the_server.is_some() && cause(error) == Some(Cause::Passing)
}

/// The first error of the database among all the causes counts.
pub(crate) fn cause(error: &(dyn StdError + 'static)) -> Option<Cause> {
    causes(error).find_map(of_one)
}

fn of_one(error: &(dyn StdError + 'static)) -> Option<Cause> {
    let Some(error) = error.downcast_ref::<sqlx::Error>() else {
        // Some error types leave out the error of sqlx itself and only show what is in it.
        let error = error.downcast_ref::<Box<dyn DatabaseError>>()?;
        return Some(of_code(error.code().as_deref()));
    };
    Some(match error {
        sqlx::Error::Database(error) => of_code(error.code().as_deref()),
        // A statement can have 65,535 values, and one with more never works.
        sqlx::Error::Protocol(what) if what.contains("too many arguments") => Cause::Other,
        sqlx::Error::Io(_)
        | sqlx::Error::Tls(_)
        | sqlx::Error::Protocol(_)
        | sqlx::Error::PoolTimedOut => Cause::Passing,
        sqlx::Error::Encode(_) => Cause::Data,
        _ => Cause::Other,
    })
}

/// By the classes of <https://www.postgresql.org/docs/current/errcodes-appendix.html>.
fn of_code(code: Option<&str>) -> Cause {
    let Some(code) = code else {
        return Cause::Other;
    };
    match code {
        // A failover can leave us with a server that only reads.
        "25006" | "25P03" | "25P04" | "55P03" | "57P01" | "57P02" | "57P03" | "57P05" => {
            Cause::Passing
        }
        // A value that is too long for an index.
        "54000" => Cause::Data,
        _ => match code.get(..2) {
            Some("08" | "40" | "53") => Cause::Passing,
            // Also a key that comes twice in one upsert, what a view does not let through, and what a
            // trigger raises.
            Some("21" | "22" | "23" | "44" | "P0") => Cause::Data,
            _ => Cause::Other,
        },
    }
}

/// The message with the detail, which is where the refused value is. sqlx leaves it out, and shows
/// a line of the server's own source code instead.
pub(crate) fn words(error: &(dyn StdError + 'static)) -> Option<String> {
    let error = match error.downcast_ref::<sqlx::Error>() {
        Some(error) => error.as_database_error()?,
        None => &**error.downcast_ref::<Box<dyn DatabaseError>>()?,
    };
    let error = error.try_downcast_ref::<PgDatabaseError>()?;
    let mut text = error.message().to_owned();
    if let Some(detail) = error.detail() {
        text = format!("{text}: {detail}");
    }
    if error.code() == "25P03" {
        text +=
            ". A function waited longer than the `lease` between two statements of its transaction";
    }
    Some(text)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ErrorKind;
    use std::io;

    #[test]
    fn only_errors_of_the_database_are_judged() {
        let lost = || io::Error::from(io::ErrorKind::ConnectionReset);
        assert_eq!(cause(&sqlx::Error::Io(lost())), Some(Cause::Passing));
        assert_eq!(cause(&lost()), None);
        let around = Error::new(ErrorKind::Function, "no rows").because(sqlx::Error::PoolTimedOut);
        assert_eq!(cause(&around), Some(Cause::Passing));
    }

    #[test]
    fn a_statement_with_too_many_values_is_not_tried_again() {
        let text = "PgConnection::run(): too many arguments for query: 70000";
        assert_eq!(
            cause(&sqlx::Error::Protocol(text.into())),
            Some(Cause::Other)
        );
        assert_eq!(
            cause(&sqlx::Error::Protocol("unexpected message".into())),
            Some(Cause::Passing)
        );
    }

    #[test]
    fn codes_tell_whose_fault_it_is() {
        for (code, cause) in [
            ("40001", Cause::Passing),
            ("57P01", Cause::Passing),
            ("23505", Cause::Data),
            ("P0001", Cause::Data),
            ("54000", Cause::Data),
            ("54001", Cause::Other),
            ("42P01", Cause::Other),
        ] {
            assert_eq!(of_code(Some(code)), cause, "{code}");
        }
    }
}
