//! What the errors of sqlx, MySQL and MariaDB mean, and how to say it.

use crate::shared::OfTheEngine;
use crate::store::{Cause, causes, failed_call};
use crate::{BoxError, Error};
use sqlx::error::DatabaseError;
use sqlx::mysql::MySqlDatabaseError;
use std::error::Error as StdError;
use std::io::{self, ErrorKind};

/// A row with the same key is there.
pub(crate) const TWICE: u16 = 1062;
/// There is no such table, or no such database.
pub(crate) const NO_TABLE: [u16; 2] = [1146, 1049];
/// There is no such savepoint, because the transaction is another one.
pub(crate) const NO_SAVEPOINT: u16 = 1305;

/// An error of a call that is not made by the engine.
pub(crate) fn error(what: &str, error: BoxError) -> Error {
    let cause = cause(&*error);
    failed_call(what, error, cause, words)
}

/// An error of a statement of the engine. The user can have a time limit for each statement, and one that waits for somebody else is over
/// it before that has ended. That passes, but not for a function of the job, whose statement is just too slow.
pub(crate) fn of_the_engine(error: BoxError) -> BoxError {
    match error.downcast_ref::<sqlx::Error>().and_then(number) {
        Some(1969 | 3024) => OfTheEngine(error).into(),
        _ => error,
    }
}

/// The number that the server gives an error. Most of them have only `HY000` as their state, which says nothing.
pub(crate) fn number(error: &sqlx::Error) -> Option<u16> {
    let error = error.as_database_error()?;
    Some(error.try_downcast_ref::<MySqlDatabaseError>()?.number())
}

/// The same for an error that is somewhere among the reasons of another one.
pub(crate) fn number_of(error: &(dyn StdError + 'static)) -> Option<u16> {
    causes(error).find_map(|error| number(error.downcast_ref()?))
}

/// Whether there is no savepoint with the name that somebody wants to go back to. A savepoint ends with its transaction.
pub(crate) fn has_no_savepoint(error: &sqlx::Error) -> bool {
    number(error) == Some(NO_SAVEPOINT)
}

/// Whether two transactions have met. The server has undone this one, so all of it can be done once more.
pub(crate) fn has_met_another(error: &(dyn StdError + 'static)) -> bool {
    matches!(number_of(error), Some(1020 | 1213))
}

/// Whether the server itself has said that the same can work the next time, such as after a deadlock.
pub(crate) fn gives_way(error: &(dyn StdError + 'static)) -> bool {
    number_of(error).is_some() && cause(error) == Some(Cause::Passing)
}

/// The server shuts down, the line is broken, or somebody or a time limit has ended the session.
fn is_end_of_session(number: u16) -> bool {
    matches!(
        number,
        1053 | 1077 | 1080 | 1152 | 1158..=1161 | 1184 | 1927 | 3169 | 4031
    )
}

/// Whether the connection has ended with this error. Some servers can still say why.
pub(crate) fn is_end(error: &sqlx::Error) -> bool {
    number(error).is_none_or(is_end_of_session)
}

/// The first error of the database among all the causes counts.
pub(crate) fn cause(error: &(dyn StdError + 'static)) -> Option<Cause> {
    causes(error).find_map(of_one)
}

fn of_one(error: &(dyn StdError + 'static)) -> Option<Cause> {
    let Some(error) = error.downcast_ref::<sqlx::Error>() else {
        // Some error types leave out the error of sqlx itself and only show what is in it.
        return of_database(&**error.downcast_ref::<Box<dyn DatabaseError>>()?);
    };
    match error {
        sqlx::Error::Database(error) => of_database(&**error),
        // The program has bound more or fewer values than the statement has places for.
        sqlx::Error::Protocol(what) if what.contains("parameters") => Some(Cause::Other),
        sqlx::Error::Io(_)
        | sqlx::Error::Tls(_)
        | sqlx::Error::Protocol(_)
        | sqlx::Error::PoolTimedOut => Some(Cause::Passing),
        sqlx::Error::Encode(_) => Some(Cause::Data),
        _ => Some(Cause::Other),
    }
}

/// Nothing if it is one of another database.
fn of_database(error: &dyn DatabaseError) -> Option<Cause> {
    let error = error.try_downcast_ref::<MySqlDatabaseError>()?;
    Some(of_number(error.number(), error.code()))
}

/// By <https://dev.mysql.com/doc/mysql-errors/8.4/en/server-error-reference.html> and <https://mariadb.com/docs/server/reference/error-codes>.
fn of_number(number: u16, state: Option<&str>) -> Cause {
    match number {
        number if is_end_of_session(number) => Cause::Passing,
        // A lock that takes too long, a deadlock, a row that has changed since the transaction began, and a transaction that another
        // server of the same group refuses.
        1020 | 1205 | 1213 | 1412 | 3100 | 3101 | 3572 => Cause::Passing,
        // Too many connections, no room on the disk or for more locks, and too many transactions.
        1021 | 1040 | 1041 | 1114 | 1203 | 1206 | 1226 | 1637 => Cause::Passing,
        // A failover can leave us with a server that only reads.
        1290 | 1792 | 1836 => Cause::Passing,
        // Somebody has ended the statement. And one that was prepared before the table was changed.
        1317 | 1615 => Cause::Passing,
        // More than `max_allowed_packet`: fewer rows can be written.
        1153 => Cause::Data,
        // A value that is missing, does not fit, is out of range or is no text, and one that is too long for its row.
        167 | 1118 | 1263..=1265 | 1292 | 1300 | 1301 | 1364..=1367 | 1406 | 1411 | 1416 | 1690 => {
            Cause::Data
        }
        // A check, one of a view, no partition for the row, what a trigger raises, and a subquery with more than one row.
        1242 | 1369 | 1526 | 1644 | 3819 | 4025 => Cause::Data,
        // A column that could be one of several tables has the state of a key that comes twice.
        1052 => Cause::Other,
        _ => match state.and_then(|state| state.get(..2)) {
            Some("08" | "40") => Cause::Passing,
            Some("22" | "23" | "44" | "45") => Cause::Data,
            _ => Cause::Other,
        },
    }
}

/// The message alone. sqlx writes the number and the state in front of it, which only say the same once more.
pub(crate) fn words(error: &(dyn StdError + 'static)) -> Option<String> {
    let error = match error.downcast_ref::<sqlx::Error>() {
        Some(sqlx::Error::Io(e)) => return of_line(e),
        Some(error) => error.as_database_error()?,
        None => &**error.downcast_ref::<Box<dyn DatabaseError>>()?,
    };
    let error = error.try_downcast_ref::<MySqlDatabaseError>()?;
    let mut text = error.message().to_owned();
    if error.number() == 4031 {
        text +=
            " A function waited longer than the `lease` between two statements of its transaction";
    }
    Some(text)
}

/// The server closes the connection while a statement that is too large is still on its way, so it cannot say why.
fn of_line(error: &io::Error) -> Option<String> {
    let is_cut = matches!(
        error.kind(),
        ErrorKind::BrokenPipe | ErrorKind::ConnectionReset | ErrorKind::ConnectionAborted
    );
    is_cut.then(|| {
        format!(
            "the connection to the database was lost: {error}. If this happens each time, the statement is larger than \
             `max_allowed_packet` of the server, and can write fewer rows at once"
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ErrorKind as Kind;

    #[test]
    fn only_errors_of_the_database_are_judged() {
        let lost = || io::Error::from(ErrorKind::ConnectionReset);
        assert_eq!(cause(&sqlx::Error::Io(lost())), Some(Cause::Passing));
        assert_eq!(cause(&lost()), None);
        let around = Error::new(Kind::Function, "no rows").because(sqlx::Error::PoolTimedOut);
        assert_eq!(cause(&around), Some(Cause::Passing));
    }

    #[test]
    fn a_statement_with_too_few_values_is_not_tried_again() {
        let few = "query expected 2 parameters but 1 were provided";
        let cause_of = |text: &str| cause(&sqlx::Error::Protocol(text.into()));
        assert_eq!(cause_of(few), Some(Cause::Other));
        assert_eq!(cause_of("unexpected packet"), Some(Cause::Passing));
    }

    /// The server cannot say that a statement is too large, so the error names it as a reason.
    #[test]
    fn a_lost_connection_says_what_can_be_wrong() {
        let said = |kind| words(&sqlx::Error::Io(io::Error::from(kind)));
        let cut = said(ErrorKind::BrokenPipe).expect("there is something to say");
        assert!(
            cut.contains("broken pipe") && cut.contains("`max_allowed_packet`"),
            "{cut}"
        );
        assert_eq!(said(ErrorKind::ConnectionRefused), None);
    }

    /// Each with the state that the servers give it, which says little. The tests on real servers make most of these.
    #[test]
    fn numbers_tell_whose_fault_it_is() {
        use Cause::{Data, Other, Passing};
        for (number, state, cause) in [
            (1213, "40001", Passing),
            (1205, "HY000", Passing),
            (1020, "HY000", Passing),
            (1040, "08004", Passing),
            (1053, "08S01", Passing),
            (1114, "HY000", Passing),
            (1290, "HY000", Passing),
            (1317, "70100", Passing),
            (1615, "HY000", Passing),
            (1792, "25006", Passing),
            (1836, "HY000", Passing),
            (1927, "70100", Passing),
            (3101, "40000", Passing),
            (3572, "HY000", Passing),
            (4031, "HY000", Passing),
            (1062, "23000", Data),
            (1048, "23000", Data),
            (1153, "08S01", Data),
            (1264, "22003", Data),
            (1292, "22007", Data),
            (1364, "HY000", Data),
            (1366, "HY000", Data),
            (1406, "22001", Data),
            (1452, "23000", Data),
            (1644, "45000", Data),
            (3819, "HY000", Data),
            (4025, "23000", Data),
            (1052, "23000", Other),
            (1054, "42S22", Other),
            (1064, "42000", Other),
            (1136, "21S01", Other),
            (1142, "42000", Other),
            (1146, "42S02", Other),
            (1305, "42000", Other),
            (1568, "25001", Other),
            // A statement of the job that is over its time limit is too slow the next time as well.
            (1969, "70100", Other),
            (3024, "HY000", Other),
        ] {
            assert_eq!(of_number(number, Some(state)), cause, "{number}");
        }
    }
}
