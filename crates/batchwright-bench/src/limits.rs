//! How many times as long a job may take as the loop beside it, before somebody has to look into it.
//!
//! How long both take says nothing, because every computer is another one. How they compare hardly changes, and the middle one of many
//! comparisons says it best. This was measured on 2 January 2027 on a computer with 14 cores: with servers in containers, on the
//! computer itself and on a disk in its memory, while nothing else was going on, and while others kept it far too busy (a load of up to
//! 110). The middle one of fifteen comparisons was never more than 1.3 times the usual one, even while the disk stood still for seconds
//! now and then. Of nine it was 1.6 times as much once, and 1.3 otherwise. So noise does not reach one and a half times the usual one, if
//! there are fifteen.
//!
//! If the engine gets faster or slower on purpose, the numbers here change with it.

use crate::cases::Case;

/// So many times the usual is too much.
const TOO_MUCH: f64 = 1.5;

/// So many times as long as the loop a job may take with this database, which is called by its name and its version.
pub fn limit(database: &str, case: Case) -> f64 {
    let [postgresql, mysql, mariadb, mongodb] = match case {
        Case::Load => [1.2, 1.2, 1.2, 1.1],
        Case::Copy => [1.3, 1.3, 1.3, 1.5],
        Case::Pieces => [1.3, 1.3, 1.3, 1.3],
        // MongoDB says which document it has refused, and the loop leaves that one out. The engine looks for it as in every database.
        Case::Bad => [2.0, 2.0, 2.0, 9.0],
        // The engine takes each part and gives it back. That is more than a row costs, and less than most parts.
        Case::Parts => [2.5, 2.5, 2.5, 6.5],
        Case::Send | Case::Watch | Case::History => [1.0; 4],
    };
    let usual = match database.split(' ').next() {
        Some("PostgreSQL") => postgresql,
        Some("MySQL") => mysql,
        Some("MariaDB") => mariadb,
        Some("MongoDB") => mongodb,
        _ => f64::INFINITY,
    };
    TOO_MUCH * usual
}
