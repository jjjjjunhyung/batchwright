//! The files that the job reads.

use std::fs::{self, File};
use std::io;
use std::path::Path;
use std::time::{Duration, SystemTime};

/// With quotes, a line end and a comma inside of them, and an empty line. The fourth row cannot be read, and the fifth is one that
/// the job does not want.
const ORDERS: &str = "\
id,note,amount
1,\"one, and more\",10
2,\"two
lines\",20

3,\"he said \"\"three\"\"\",30
4,four,a lot
5,,-1
6,\"six\",60
7,seven,70
8,eight,80
9,\"the last one\",90
";

/// Two lines that are no part of the table, a comment, empty lines, and a row with a field too few.
const SHAPES: &str = "\
Exported by hand
on a sunny day
id;note
1;one

2;\"two
lines\"
# The next one has all in it.
3;\"a \"\"third\"\" one; with more\"
x;no number
5
6;six

";

/// From Windows, with its mark at the beginning. It has no names, and no line end behind the last row.
const WINDOWS: &str = "\u{feff}1,one\r\n\r\n2,\"two\r\nlines\"\r\n3,three";

/// When `orders.csv` was changed last, in nanoseconds since 1970.
const CHANGED: u64 = 1_790_000_000_123_456_789;

/// Writes all of them into this folder: `orders.csv`, `shapes.csv` and `windows.csv`.
pub fn write(folder: &Path) -> io::Result<()> {
    fs::create_dir_all(folder)?;
    fs::write(folder.join("shapes.csv"), SHAPES)?;
    fs::write(folder.join("windows.csv"), WINDOWS)?;
    let orders = folder.join("orders.csv");
    fs::write(&orders, ORDERS)?;
    let time = SystemTime::UNIX_EPOCH + Duration::from_nanos(CHANGED);
    File::options().write(true).open(orders)?.set_modified(time)
}
