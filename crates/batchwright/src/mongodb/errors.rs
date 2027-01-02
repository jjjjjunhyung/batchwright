//! What the errors of the driver and of MongoDB mean, and how to say it.

use crate::store::{Cause, causes, failed_call};
use crate::{BoxError, Error};
use mongodb::error::{
    ErrorKind as Kind, RETRYABLE_ERROR, RETRYABLE_WRITE_ERROR, SYSTEM_OVERLOADED_ERROR,
    TRANSIENT_TRANSACTION_ERROR, WriteFailure,
};
use std::error::Error as StdError;

const DUPLICATE_KEY: i32 = 11_000;

/// What only a document or a value can be the reason for: the document breaks a rule, does not fit an index or is
/// larger than 16 MB, perhaps only after the update, or it has values of a type, a size or at a path with which an
/// operator cannot do its work. If it has too many levels (15), the server does not even read the command. The large
/// numbers have no names. They are what 4.4, 6.0, 7.0, 8.0 and 9.0 answered when every operator got every kind of value.
const DATA: [i32; 214] = [
    14, 15, 28, 34, 52, 53, 54, 56, 66, 121, 171, 201, 241, 510, 10334, 11000, 13026, 13027, 13068,
    16004, 16006, 16007, 16034, 16035, 16493, 16554, 16555, 16556, 16608, 16609, 16610, 16611,
    16612, 16613, 16702, 16755, 16766, 16804, 16883, 17040, 17041, 17042, 17043, 17044, 17046,
    17047, 17048, 17049, 17124, 17260, 17261, 17262, 17419, 17420, 18533, 18535, 18536, 18537,
    28651, 28656, 28657, 28664, 28680, 28689, 28690, 28691, 28714, 28724, 28725, 28726, 28727,
    28728, 28729, 28756, 28757, 28758, 28759, 28761, 28762, 28763, 28764, 28765, 28766, 31034,
    31095, 31109, 31266, 31393, 34435, 34443, 34444, 34445, 34446, 34447, 34448, 34449, 34450,
    34451, 34452, 34453, 34454, 34455, 34468, 34471, 34473, 40066, 40080, 40081, 40085, 40086,
    40087, 40090, 40091, 40092, 40093, 40094, 40096, 40097, 40228, 40386, 40390, 40391, 40392,
    40393, 40394, 40395, 40396, 40397, 40398, 40400, 40485, 40515, 40517, 40521, 40523, 40533,
    40684, 50699, 50700, 50752, 50989, 51044, 51045, 51080, 51081, 51082, 51083, 51091, 51104,
    51105, 51106, 51108, 51109, 51110, 51111, 51151, 51276, 51744, 51745, 51746, 327391, 327392,
    721210, 721211, 721212, 721213, 721214, 721215, 721216, 721217, 2942504, 3041704, 4161105,
    4161107, 4341115, 4940400, 4940401, 5166307, 5166403, 5166404, 5166405, 5439006, 5439012,
    5439013, 5439014, 5439015, 5439016, 5439017, 5439018, 5654602, 5687301, 5687302, 5733415,
    5787902, 5787903, 5787908, 5788200, 5894900, 5976500, 6045000, 9534700, 9711600, 9711601,
    9867600, 10389300, 10413200, 10413202, 10413203, 10503902, 10503903, 10503904, 10754000,
    12325705, 13016802,
];

/// These can have other reasons as well: a value that is wrong or out of range, a list in a shard key, a function in
/// JavaScript that failed, too much memory, a time out of range, a text of more than 64 MB. If a write fails with one,
/// it is taken for one of the data, although it can be a mistake of the program. An item is only set aside if it is
/// refused on its own, and the job allows it. 9 is not among them, although a date in an unknown unit has it, because an
/// operator that is not there has it as well.
const DATA_IN_A_WRITE: [i32; 6] = [2, 61, 139, 146, 159, 13548];

/// How bson 3 says that something cannot become BSON. The driver has it if a program turns on its feature `bson-3`. The
/// kind of error for it is only there with that feature, so it cannot be named here, and it is the same one for what
/// cannot be read.
const NOT_BSON: [&str; 3] = [
    "Unsigned integer",
    "A serialization error",
    "cstring with interior null",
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

/// What the server and the driver call an error after which the same can work. Not `UnknownTransactionCommitResult`:
/// such a commit is looked up (R18).
const PASSING_LABELS: [&str; 4] = [
    TRANSIENT_TRANSACTION_ERROR,
    RETRYABLE_WRITE_ERROR,
    RETRYABLE_ERROR,
    SYSTEM_OVERLOADED_ERROR,
];

/// An error of a call that is not made by the engine.
pub(crate) fn error(what: &str, error: BoxError) -> Error {
    let cause = cause(&*error);
    failed_call(what, error, cause).in_words(words)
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
pub(crate) fn cause(error: &(dyn StdError + 'static)) -> Option<Cause> {
    causes(error).find_map(|e| e.downcast_ref()).map(of_one)
}

fn of_one(error: &mongodb::error::Error) -> Cause {
    let said = said(error);
    let is_all =
        |codes: &[i32]| !said.is_empty() && said.iter().all(|(code, _)| codes.contains(code));
    // For a connection that was logging in only this one has the code of the server. The driver keeps it in a box.
    let because = error
        .source()
        .and_then(|e| e.downcast_ref::<Box<mongodb::error::Error>>());
    let because = because.map(|e| of_one(e));
    if because == Some(Cause::Passing)
        || PASSING_LABELS
            .iter()
            .any(|label| error.contains_label(label))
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
        // Nor an update with a zero in the name of a field, but there it calls that an answer it cannot read.
        Kind::InvalidResponse { message, .. } if message.contains("cannot contain null bytes") => {
            Cause::Data
        }
        _ if is_all(&DATA) || is_all(&DATA_IN_A_WRITE) && is_about_a_write(error) => Cause::Data,
        kind => {
            let words = kind.to_string();
            let is_not_bson = NOT_BSON.iter().any(|what| words.contains(what));
            match words.starts_with("BSON error") && is_not_bson {
                true => Cause::Data,
                false => Cause::Other,
            }
        }
    }
}

/// Whether the server has refused to write a document. For `find_one_and_update` and its like the driver only knows
/// that a command has failed, and the words tell whether the server had come to the document.
fn is_about_a_write(error: &mongodb::error::Error) -> bool {
    match &*error.kind {
        Kind::Write(WriteFailure::WriteError(_)) => true,
        Kind::InsertMany(errors) => errors.write_concern_error.is_none(),
        Kind::BulkWrite(errors) => errors.write_concern_errors.is_empty(),
        Kind::Command(error) => error
            .message
            .starts_with("Plan executor error during findAndModify"),
        _ => false,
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
    use crate::ErrorKind;
    use mongodb::error::CommandError;
    use serde_json::json;
    use std::io;

    #[test]
    fn only_errors_of_the_database_are_judged() {
        let lost = || io::Error::from(io::ErrorKind::ConnectionReset);
        let of_the_driver = mongodb::error::Error::from(lost());
        assert_eq!(cause(&of_the_driver), Some(Cause::Passing));
        assert_eq!(cause(&lost()), None);
        let around =
            Error::new(ErrorKind::Function, "no rows").because(mongodb::error::Error::from(lost()));
        assert_eq!(cause(&around), Some(Cause::Passing));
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

    /// A sharded collection does not take a document with a list in its key. A program that forgets the key in a filter
    /// gets the same number for its command.
    #[test]
    fn r21_a_list_in_a_shard_key_is_an_error_of_the_data() {
        let said = |code: i32| json!({ "code": code, "codeName": "", "errmsg": "", "index": 0 });
        let write = |code: i32| {
            let error = serde_json::from_value(said(code)).expect("no such error");
            mongodb::error::Error::from(Kind::Write(WriteFailure::WriteError(error)))
        };
        assert_eq!(cause(&write(54)), Some(Cause::Data));
        assert_eq!(cause(&write(61)), Some(Cause::Data));
        let command: CommandError = serde_json::from_value(said(61)).expect("no such error");
        let command = mongodb::error::Error::from(Kind::Command(command));
        assert_eq!(cause(&command), Some(Cause::Other));
    }
}
