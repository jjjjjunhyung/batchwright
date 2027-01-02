//! The files that the job reads.

use crate::old::program::REFUSED;
use std::fmt::Write;
use std::fs::{self, File};
use std::io;
use std::path::Path;
use std::time::{Duration, SystemTime};

/// Writes all of them into this folder.
pub fn write(folder: &Path) -> io::Result<()> {
    fs::write(folder.join("orders.csv"), orders(36, "\n").trim_end())?;
    let more = format!("\u{feff}{}", orders(14, "\r\n\r\n"));
    fs::write(folder.join("more.csv"), more)?;
    let prices = folder.join("prices.csv");
    fs::write(&prices, PRICES)?;
    // Its step knows it by its time. One of today could change without getting another time.
    let time = SystemTime::UNIX_EPOCH + Duration::from_nanos(1_790_000_000_123_456_789);
    File::options().write(true).open(prices)?.set_modified(time)
}

/// Two lines above the names, spaces around the fields, and a row that is no price.
const PRICES: &str = "\
The prices of the new year.
All of them are in cents.
 id ; cents
1; 100
# This one was cheaper.
2 ;200
3;300
\"4\" ;\"400\"
5;500
6;600
7;a lot
8;800
";

/// A file with a header. Some fields are in quotes, with a delimiter, a line end or quotes in them. Two of the rows cannot be
/// read, and some amounts are not good for anything.
fn orders(count: i64, end: &str) -> String {
    let mut text = format!("id,note,amount{end}");
    for id in 1..=count {
        let note = match id % 5 {
            0 => String::new(),
            1 => format!("\"{id}, and more\""),
            2 => format!("\"two lines{end}for {id}\""),
            3 => format!("\"he said \"\"{id}\"\"\""),
            _ => format!("note {id}"),
        };
        let amount = match id {
            7 => "a lot".into(),
            11 => "-1".into(),
            13 | 27 | 33 => REFUSED.to_string(),
            20 => "0".into(),
            _ => (id * 10).to_string(),
        };
        let _ = match id {
            16 => write!(text, "{id},{note}{end}"),
            _ => write!(text, "{id},{note},{amount}{end}"),
        };
    }
    text
}
