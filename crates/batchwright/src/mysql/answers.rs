//! Reads the answers of the server.

use crate::progress::Times;
use crate::store::{Counts, RejectInfo, RunInfo, StartInfo, WorkInfo};
use crate::{BoxError, Result};
use serde_json::Value;
use sqlx::Row;
use sqlx::mysql::MySqlRow;
use std::time::{Duration, SystemTime};

pub(super) fn int(row: &MySqlRow, column: usize) -> Result<i64> {
    Ok(row.try_get::<Option<i64>, _>(column)?.unwrap_or(0))
}

/// A number of a part, or of parts.
pub(super) fn small(row: &MySqlRow, column: usize) -> Result<i32> {
    Ok(i32::try_from(int(row, column)?)?)
}

pub(super) fn is_true(row: &MySqlRow, column: usize) -> Result<bool> {
    Ok(int(row, column)? != 0)
}

/// A number that is never negative.
pub(super) fn count(row: &MySqlRow, column: usize) -> Result<u64> {
    Ok(u64::try_from(int(row, column)?)?)
}

pub(super) fn words(row: &MySqlRow, column: usize) -> Result<String> {
    Ok(row.try_get(column)?)
}

pub(super) fn words_if_any(row: &MySqlRow, column: usize) -> Result<Option<String>> {
    Ok(row.try_get(column)?)
}

pub(super) fn json(row: &MySqlRow, column: usize) -> Result<Option<Value>> {
    let text = words_if_any(row, column)?;
    Ok(text.map(|text| serde_json::from_str(&text)).transpose()?)
}

pub(super) fn counts(row: &MySqlRow, first: usize) -> Result<Counts> {
    Ok(Counts {
        read: count(row, first)?,
        written: count(row, first + 1)?,
        rejected: count(row, first + 2)?,
        in_doubt: count(row, first + 3)?,
    })
}

/// A time that the database has given in microseconds.
pub(super) fn time(row: &MySqlRow, column: usize) -> Result<Option<SystemTime>> {
    let micros: Option<i64> = row.try_get(column)?;
    let time = micros.map(|micros| {
        let distance = Duration::from_micros(micros.unsigned_abs());
        let time = match micros < 0 {
            true => SystemTime::UNIX_EPOCH.checked_sub(distance),
            false => SystemTime::UNIX_EPOCH.checked_add(distance),
        };
        time.ok_or("the database has a time that this system does not know")
    });
    Ok(time.transpose()?)
}

/// The same for one that is always there.
pub(super) fn time_of(row: &MySqlRow, column: usize) -> Result<SystemTime> {
    Ok(time(row, column)?.unwrap_or(SystemTime::UNIX_EPOCH))
}

/// An answer to [`statements::runs`].
pub(super) fn run_info(row: &MySqlRow) -> Result<RunInfo> {
    let has_starts = row.try_get::<Option<i64>, _>(16)?.is_some();
    Ok(RunInfo {
        run: int(row, 0)?,
        job: words(row, 1)?,
        key: words(row, 2)?,
        round: count(row, 3)?.try_into()?,
        state: words(row, 4)?,
        params: json(row, 5)?,
        value: json(row, 6)?,
        created_at: time_of(row, 7)?,
        ended_at: time(row, 8)?,
        counts: counts(row, 9)?,
        left_out: count(row, 13)?,
        at_work: count(row, 14)?,
        starts: count(row, 15)?,
        last_start: has_starts.then(|| start_info(row, 16)).transpose()?,
        unblocked_at: time(row, 24)?,
    })
}

/// A start, with its columns from this one on.
pub(super) fn start_info(row: &MySqlRow, first: usize) -> Result<StartInfo> {
    Ok(StartInfo {
        start: int(row, first)?,
        host: words(row, first + 1)?,
        began_at: time_of(row, first + 2)?,
        seen_at: time_of(row, first + 3)?,
        ended_at: time(row, first + 4)?,
        is_alive: is_true(row, first + 5)?,
        ending: words_if_any(row, first + 6)?,
        failure: words_if_any(row, first + 7)?,
        steps: vec![],
    })
}

/// An answer to [`statements::works`], behind the number of the start.
pub(super) fn work_info(row: &MySqlRow) -> Result<WorkInfo> {
    let millis = |column| Ok::<_, BoxError>(Duration::from_millis(count(row, column)?));
    Ok(WorkInfo {
        step: words(row, 1)?,
        began_at: time_of(row, 2)?,
        seen_at: time_of(row, 3)?,
        ended_at: time(row, 4)?,
        ending: words_if_any(row, 5)?,
        failure: words_if_any(row, 6)?,
        parts: count(row, 7)?,
        counts: counts(row, 8)?,
        times: Times {
            chunks: count(row, 12)?,
            tries: count(row, 13)?,
            read: millis(14)?,
            work: millis(15)?,
            write: millis(16)?,
            save: millis(17)?,
            wait: millis(18)?,
        },
    })
}

/// An answer to [`statements::rejects`].
pub(super) fn reject_info(row: &MySqlRow) -> Result<RejectInfo> {
    Ok(RejectInfo {
        step: words(row, 0)?,
        part: count(row, 1)?.try_into()?,
        position: json(row, 2)?.unwrap_or_default(),
        kind: words(row, 3)?,
        reason: words(row, 4)?,
        created_at: time_of(row, 5)?,
        item: words_if_any(row, 6)?,
    })
}
