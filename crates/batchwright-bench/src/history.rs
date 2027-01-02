//! What earlier runs have come to, so that something that has become much slower stands out.
//!
//! How many times as long a job takes as the loop beside it depends on the computer. A job asks the database more often, and it commits
//! more often where a loop that cannot go on gets by with less. So it matters how long an answer takes, and whether a commit waits for the
//! disk. With one bad row in a thousand a job took 1.4 times as long as the loop on a MySQL that does not wait for the disk, and 3.9 times
//! as long on one that does, both on the same computer. So there is no limit that holds everywhere. But on computers of the same kind it
//! comes to nearly the same each time, and that is what this compares with.
//!
//! [`TOO_MUCH`] is what noise does not reach. The middle one of fifteen comparisons was never more than 1.4 times the usual one, also
//! while others kept the computer far too busy, and while its disk stood still for seconds now and then. With nine it was 1.6 times as much
//! once. So this finds a job that takes half as long again, and nothing that is smaller or comes little by little.

use crate::cases::Case;
use crate::numbers::Spread;
use batchwright::Result;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::io::ErrorKind;
use std::path::Path;

/// So many times the usual is too much.
pub const TOO_MUCH: f64 = 1.5;
/// So many runs have to be there before anybody can say what is usual.
const ENOUGH: usize = 3;
/// How many of them stay, which is half a year of weeks.
const MOST: usize = 26;

/// How many times as long each case took in one run, which is a line of the file.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Run {
    database: String,
    times_as_long: BTreeMap<String, f64>,
}

/// The runs before this one, the last one at the end.
#[derive(Debug, Default)]
pub struct History {
    runs: Vec<Run>,
}

impl History {
    /// There is none before the first run.
    pub fn read(path: &Path) -> Result<Self> {
        let text = match fs::read_to_string(path) {
            Err(e) if e.kind() == ErrorKind::NotFound => String::new(),
            text => text?,
        };
        let runs = text.lines().map(serde_json::from_str);
        Ok(History {
            runs: runs.collect::<Result<_, _>>()?,
        })
    }

    /// The middle one of the runs before, if there are enough with this database, in whatever version.
    pub fn usual(&self, database: &str, case: Case) -> Option<f64> {
        let name = |database: &str| database.split(' ').next().map(str::to_owned);
        let same = self
            .runs
            .iter()
            .filter(|run| name(&run.database) == name(database));
        let times: Vec<_> = same
            .filter_map(|run| run.times_as_long.get(&case.name()).copied())
            .collect();
        (times.len() >= ENOUGH).then(|| Spread::of(times).median)
    }

    /// Writes a run down behind the others.
    pub fn add(
        mut self,
        path: &Path,
        database: &str,
        cases: impl Iterator<Item = (Case, f64)>,
    ) -> Result<()> {
        self.runs.push(Run {
            database: database.into(),
            times_as_long: cases.map(|(case, times)| (case.name(), times)).collect(),
        });
        let last = self.runs.iter().rev().take(MOST).rev();
        let lines = last.map(|run| Ok(serde_json::to_string(run)? + "\n"));
        Ok(fs::write(path, lines.collect::<Result<String>>()?)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_is_usual() {
        let path = format!("batchwright-bench-history-{}", std::process::id());
        let path = std::env::temp_dir().join(path);
        let _ = fs::remove_file(&path);
        let add = |database: &str, times: f64| {
            let cases = [(Case::Load, times), (Case::Bad, 10.0 * times)];
            let history = History::read(&path).expect("it can be read");
            history
                .add(&path, database, cases.into_iter())
                .expect("and written");
        };
        let usual = |database: &str, case| {
            History::read(&path)
                .expect("it can be read")
                .usual(database, case)
        };
        assert_eq!(usual("MySQL 8.4.3", Case::Load), None, "nothing is there");
        add("MySQL 8.4.3", 1.3);
        add("MySQL 8.4.3", 9.0);
        add("MariaDB 11.8.2", 7.0);
        assert_eq!(usual("MySQL 8.4.3", Case::Load), None, "two are not enough");
        add("MySQL 8.4.4", 1.2);
        // One that took very long changes little, and neither does a small new version.
        assert_eq!(usual("MySQL 8.4.5", Case::Load), Some(1.3));
        assert_eq!(usual("MySQL 8.4.5", Case::Bad), Some(13.0));
        assert_eq!(usual("MySQL 8.4.5", Case::Copy), None);
        assert_eq!(usual("PostgreSQL 17.2", Case::Load), None);
        // The oldest ones go away.
        for _ in 0..MOST {
            add("MySQL 9.7.1", 2.0);
        }
        assert_eq!(usual("MySQL 9.7.1", Case::Load), Some(2.0));
        assert_eq!(
            fs::read_to_string(&path)
                .expect("it is there")
                .lines()
                .count(),
            MOST
        );
        fs::remove_file(&path).expect("it is there");
    }
}
