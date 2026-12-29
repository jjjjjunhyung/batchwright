//! What the errors of the driver and of MongoDB mean, and how to say it.

use crate::store::{Cause, causes};
use crate::{BoxError, Error, ErrorKind};
use mongodb::error::{ErrorKind as Kind, TRANSIENT_TRANSACTION_ERROR, WriteFailure};
use std::error::Error as StdError;

const DUPLICATE_KEY: i32 = 11_000;

/// The document breaks a rule, has values of a type or at a path that do not go together with what is
/// stored or cannot be converted, has a key that cannot be one, does not fit an index, or is larger than
/// 16 MB, perhaps only after the update.
const DATA: [i32; 12] = [
    DUPLICATE_KEY,
    14,
    28,
    52,
    53,
    121,
    171,
    241,
    10_334,
    16_755,
    17_419,
    17_420,
];

/// The transaction is not there any more, or was ended.
const NO_TRANSACTION: [i32; 2] = [251, 290];

/// The codes for a server that is starting, ending, under pressure or not the primary any more, for
/// a transaction that lost against another one or was ended, and for a cursor that is gone.
/// <https://github.com/mongodb/mongo/blob/master/src/mongo/base/error_codes.yml>
const PASSING: [i32; 27] = [
    6, 7, 24, 43, 64, 89, 91, 112, 133, 134, 189, 202, 225, 237, 246, 251, 262, 290, 365, 9001,
    10058, 10107, 11600, 11601, 11602, 13435, 13436,
];

/// An error of a call that is not made by the engine.
pub(crate) fn error(what: &str, error: BoxError) -> Error {
    match error.downcast::<Error>() {
        Ok(own) => *own,
        Err(other) => Error::new(ErrorKind::Database, format!("cannot {what}")).because(other),
    }
}

/// Whether nothing went wrong but that some rows were there.
pub(crate) fn there_already(error: &mongodb::error::Error) -> bool {
    let said = said(error);
    !said.is_empty() && said.iter().all(|(code, _)| *code == DUPLICATE_KEY)
}

/// The codes of the server for an error, each with its words.
fn said(error: &mongodb::error::Error) -> Vec<(i32, String)> {
    let with = |message: &String, details: &Option<_>| match details {
        Some(details) => format!("{message}: {details}"),
        None => message.clone(),
    };
    let concern = |error: &mongodb::error::WriteConcernError| (error.code, error.message.clone());
    match &*error.kind {
        Kind::Command(error) => vec![(error.code, error.message.clone())],
        Kind::Write(WriteFailure::WriteError(error)) => {
            vec![(error.code, with(&error.message, &error.details))]
        }
        Kind::Write(WriteFailure::WriteConcernError(error)) => vec![concern(error)],
        Kind::InsertMany(errors) => {
            let each = errors.write_errors.iter().flatten();
            let each = each.map(|error| (error.code, with(&error.message, &error.details)));
            each.chain(errors.write_concern_error.iter().map(concern))
                .collect()
        }
        Kind::BulkWrite(errors) => {
            let each = errors.write_errors.values();
            let each = each.map(|error| (error.code, with(&error.message, &error.details)));
            each.chain(errors.write_concern_errors.iter().map(concern))
                .collect()
        }
        _ => vec![],
    }
}

/// The first error of the database among all the causes counts.
pub(crate) fn cause(error: &(dyn StdError + 'static)) -> Cause {
    causes(error)
        .find_map(|e| e.downcast_ref())
        .map_or(Cause::Other, of_one)
}

fn of_one(error: &mongodb::error::Error) -> Cause {
    let said = said(error);
    if error.contains_label(TRANSIENT_TRANSACTION_ERROR)
        || said.iter().any(|(code, _)| PASSING.contains(code))
    {
        return Cause::Passing;
    }
    match &*error.kind {
        Kind::Io(_)
        | Kind::ConnectionPoolCleared { .. }
        | Kind::ServerSelection { .. }
        | Kind::DnsResolve { .. } => Cause::Passing,
        Kind::BsonSerialization(_) => Cause::Data,
        // The driver does not even send a document that is too large.
        Kind::InvalidArgument { message, .. } if message.contains("document must be within") => {
            Cause::Data
        }
        _ if !said.is_empty() && said.iter().all(|(code, _)| DATA.contains(code)) => Cause::Data,
        _ => Cause::Other,
    }
}

/// Whether the server refuses something in a transaction because that was committed before.
pub(crate) fn is_committed(error: &mongodb::error::Error) -> bool {
    said(error).iter().any(|(code, _)| *code == 256)
}

/// Whether the server has said that it will not do what it was told to. After any other error it may still do it.
pub(crate) fn is_refusal(error: &mongodb::error::Error) -> bool {
    matches!(*error.kind, Kind::Command(_)) && of_one(error) != Cause::Passing
}

/// What the server said, without the names of the driver's own types around it.
pub(crate) fn words(error: &(dyn StdError + 'static)) -> Option<String> {
    let said = said(error.downcast_ref()?);
    let ended = said.iter().any(|(code, _)| NO_TRANSACTION.contains(code));
    let mut text = said.into_iter().map(|(_, words)| words).next()?;
    if ended {
        text += ". MongoDB ends a transaction that takes longer than a minute, and one in which a statement has failed, \
                 even if the function ignores the error";
    }
    Some(text)
}

#[cfg(test)]
mod tests {
    use super::*;
    use mongodb::error::CommandError;
    use serde_json::json;
    use std::io;

    #[test]
    fn only_errors_of_the_database_are_judged() {
        let lost = || io::Error::from(io::ErrorKind::ConnectionReset);
        assert_eq!(cause(&mongodb::error::Error::from(lost())), Cause::Passing);
        assert_eq!(cause(&lost()), Cause::Other);
        let around =
            Error::new(ErrorKind::Function, "no rows").because(mongodb::error::Error::from(lost()));
        assert_eq!(cause(&around), Cause::Passing);
    }

    /// A router that cannot reach one of its servers has told it all the same. An answer that nobody can read says nothing.
    #[test]
    fn r11_only_a_refusal_says_that_a_call_is_over() {
        let said = |code: i32| {
            let error = json!({ "code": code, "codeName": "", "errmsg": "" });
            let error: CommandError = serde_json::from_value(error).expect("no such error");
            mongodb::error::Error::from(Kind::Command(error))
        };
        let lost = io::Error::from(io::ErrorKind::ConnectionReset);
        let [unauthorized, unreachable] = [13, 6].map(said);
        assert!(is_refusal(&unauthorized));
        assert!(!is_refusal(&unreachable));
        assert!(!is_refusal(&lost.into()));
        assert!(!is_refusal(&mongodb::error::Error::custom("unreadable")));
    }
}
