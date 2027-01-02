//! Numbers and times in words, for what people read: the report of a start and the commands of an operator.

use crate::store::Counts;
use std::fmt::Write;
use std::time::{Duration, SystemTime};

/// `1,234,567`
pub(crate) fn number(number: u64) -> String {
    let digits = number.to_string();
    let mut text = String::new();
    for (at, digit) in digits.chars().enumerate() {
        if at > 0 && (digits.len() - at) % 3 == 0 {
            text.push(',');
        }
        text.push(digit);
    }
    text
}

/// `1 part` or `2 parts`
pub(crate) fn many(count: u64, what: &str) -> String {
    let more = if count == 1 { "" } else { "s" };
    format!("{} {what}{more}", number(count))
}

/// What became of the items. Empty if there were none.
pub(crate) fn counts(counts: Counts) -> String {
    let Counts {
        read,
        written,
        rejected,
        in_doubt,
    } = counts;
    if counts == Counts::default() {
        return String::new();
    }
    let mut text = format!("{} read, {} written", number(read), number(written));
    for (count, what) in [(rejected, "set aside"), (in_doubt, "in doubt")] {
        if count > 0 {
            text += &format!(", {} {what}", number(count));
        }
    }
    text
}

/// How long something took: `320 ms`, `12.3 s`, `4 min 5 s`, `3 h 20 min` or `2 days 3 h`
pub(crate) fn how_long(time: Duration) -> String {
    let (millis, seconds) = (time.subsec_millis(), time.as_secs());
    let (minutes, hours, days) = (seconds / 60, seconds / 3600, seconds / 86_400);
    match seconds {
        0 => format!("{millis} ms"),
        1..60 => format!("{seconds}.{} s", millis / 100),
        60..3600 => format!("{minutes} min {} s", seconds % 60),
        3600..172_800 => format!("{hours} h {} min", minutes % 60),
        _ => format!("{} days {} h", number(days), hours % 24),
    }
}

/// How large something is: `999 bytes`, `1.0 kB` or `55.6 MB`. With a thousand for each step, as a disk has it on its label.
pub(crate) fn how_much(bytes: u64) -> String {
    let units = [(1_000_000_000, "GB"), (1_000_000, "MB"), (1_000, "kB")];
    match units.iter().find(|(unit, _)| bytes >= *unit) {
        None => many(bytes, "byte"),
        Some((unit, name)) => {
            let tenths = bytes % unit / (unit / 10);
            format!("{}.{tenths} {name}", number(bytes / unit))
        }
    }
}

/// How long ago something was. Roughly, because nobody wants to read more: `5 minutes ago`
pub(crate) fn ago(time: Duration) -> String {
    let seconds = time.as_secs();
    let (count, what) = match seconds {
        0..2 => return "just now".into(),
        2..120 => (seconds, "seconds"),
        120..7200 => (seconds / 60, "minutes"),
        7200..172_800 => (seconds / 3600, "hours"),
        _ => (seconds / 86_400, "days"),
    };
    format!("{} {what} ago", number(count))
}

/// A time that somebody has set: `26 hours`, `90 seconds`
pub(crate) fn span(time: Duration) -> String {
    let seconds = time.as_secs();
    let units = [(86_400, "day"), (3600, "hour"), (60, "minute")];
    let unit = units
        .iter()
        .find(|(unit, _)| seconds > 0 && seconds % unit == 0);
    let (unit, name) = unit.unwrap_or(&(1, "second"));
    many(seconds / unit, name)
}

/// A time of day, and where it is that time: `2026-12-27 03:12:05 UTC`
pub(crate) fn at(time: SystemTime) -> String {
    let Civil { date, time, .. } = Civil::of(time);
    format!("{date} {time} UTC")
}

/// The same for programs, as in RFC 3339: `2026-12-27T03:12:05.123456Z`
pub(crate) fn exactly_at(time: SystemTime) -> String {
    let Civil { date, time, micros } = Civil::of(time);
    format!("{date}T{time}.{micros:06}Z")
}

/// A time as a clock in Greenwich shows it.
struct Civil {
    date: String,
    time: String,
    micros: u32,
}

impl Civil {
    fn of(time: SystemTime) -> Self {
        let micros = match time.duration_since(SystemTime::UNIX_EPOCH) {
            Ok(after) => after.as_micros() as i128,
            Err(before) => -(before.duration().as_micros() as i128),
        };
        let (seconds, micros) = (micros.div_euclid(1_000_000), micros.rem_euclid(1_000_000));
        let (days, second) = (seconds.div_euclid(86_400), seconds.rem_euclid(86_400));
        // The years begin in March here, so that the day that only some of them have is the last one.
        // <https://howardhinnant.github.io/date_algorithms.html#civil_from_days>
        let days = days + 719_468;
        let (era, day) = (days.div_euclid(146_097), days.rem_euclid(146_097));
        let year = (day - day / 1460 + day / 36_524 - day / 146_096) / 365;
        let day = day - (365 * year + year / 4 - year / 100);
        let month = (5 * day + 2) / 153;
        let day = day - (153 * month + 2) / 5 + 1;
        let month = if month < 10 { month + 3 } else { month - 9 };
        let year = year + era * 400 + i128::from(month <= 2);
        Civil {
            date: format!("{year:04}-{month:02}-{day:02}"),
            time: format!(
                "{:02}:{:02}:{:02}",
                second / 3600,
                second / 60 % 60,
                second % 60
            ),
            micros: micros as u32,
        }
    }
}

/// Whether a terminal obeys this character, or whether it changes how the others look without being seen itself. Somebody can have put it
/// into a key or into the text of an error to have a line look like another one.
pub(crate) fn is_trick(c: char) -> bool {
    c.is_control()
        || matches!(c,
            '\u{61c}' | '\u{180e}' | '\u{200b}'..='\u{200f}' | '\u{2028}'..='\u{202e}' | '\u{2060}'..='\u{206f}' | '\u{feff}'
            | '\u{fff9}'..='\u{fffb}' | '\u{e0000}'..='\u{e007f}')
}

/// A text of somebody else in one line, in which a terminal finds nothing to obey.
pub(crate) fn plain(text: &str) -> String {
    let mut plain = String::new();
    for c in text.chars() {
        match c {
            '\n' | '\r' | '\t' if plain.ends_with(' ') || plain.is_empty() => {}
            '\n' | '\r' | '\t' => plain.push(' '),
            c if is_trick(c) => {
                let _ = write!(plain, "{}", c.escape_unicode());
            }
            c => plain.push(c),
        }
    }
    plain.truncate(plain.trim_end().len());
    plain
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_and_times_are_in_words() {
        for (count, text) in [
            (0, "0"),
            (999, "999"),
            (1_000, "1,000"),
            (u64::MAX, "18,446,744,073,709,551,615"),
        ] {
            assert_eq!(number(count), text);
        }
        assert_eq!(
            (many(1, "part"), many(0, "part")),
            ("1 part".into(), "0 parts".into())
        );
        let mut all = Counts::default();
        assert_eq!(counts(all), "");
        all.read = 1_000;
        assert_eq!(counts(all), "1,000 read, 0 written");
        (all.written, all.rejected, all.in_doubt) = (997, 2, 1);
        assert_eq!(
            counts(all),
            "1,000 read, 997 written, 2 set aside, 1 in doubt"
        );
        let long = [
            (0, "0 ms"),
            (999, "999 ms"),
            (1_000, "1.0 s"),
            (59_999, "59.9 s"),
            (60_000, "1 min 0 s"),
            (3_599_999, "59 min 59 s"),
            (3_600_000, "1 h 0 min"),
            (172_799_999, "47 h 59 min"),
            (172_800_000, "2 days 0 h"),
            (100_000_000_000, "1,157 days 9 h"),
        ];
        for (millis, text) in long {
            assert_eq!(how_long(Duration::from_millis(millis)), text);
        }
        let since = [
            (0, "just now"),
            (1, "just now"),
            (2, "2 seconds ago"),
            (119, "119 seconds ago"),
            (120, "2 minutes ago"),
            (7_199, "119 minutes ago"),
            (7_200, "2 hours ago"),
            (172_799, "47 hours ago"),
            (172_800, "2 days ago"),
        ];
        for (seconds, text) in since {
            assert_eq!(ago(Duration::from_secs(seconds)), text);
        }
        let large = [
            (0, "0 bytes"),
            (1, "1 byte"),
            (999, "999 bytes"),
            (1_000, "1.0 kB"),
            (55_650_000, "55.6 MB"),
            (999_999_999, "999.9 MB"),
            (7_000_000_000_000, "7,000.0 GB"),
        ];
        for (bytes, text) in large {
            assert_eq!(how_much(bytes), text);
        }
        let set = [
            (0, "0 seconds"),
            (1, "1 second"),
            (90, "90 seconds"),
            (60, "1 minute"),
            (93_600, "26 hours"),
            (604_800, "7 days"),
        ];
        for (seconds, text) in set {
            assert_eq!(span(Duration::from_secs(seconds)), text);
        }
    }

    #[test]
    fn a_time_of_day_says_where_that_is() {
        let epoch = SystemTime::UNIX_EPOCH;
        let times = [
            (0, "1970-01-01 00:00:00 UTC"),
            (951_782_399, "2000-02-28 23:59:59 UTC"),
            (951_782_400, "2000-02-29 00:00:00 UTC"),
            (951_868_800, "2000-03-01 00:00:00 UTC"),
            (1_798_761_599, "2026-12-31 23:59:59 UTC"),
            (1_798_761_600, "2027-01-01 00:00:00 UTC"),
            (4_107_542_400, "2100-03-01 00:00:00 UTC"),
            (253_402_300_799, "9999-12-31 23:59:59 UTC"),
        ];
        for (seconds, text) in times {
            assert_eq!(at(epoch + Duration::from_secs(seconds)), text);
        }
        assert_eq!(
            at(epoch - Duration::from_secs(1)),
            "1969-12-31 23:59:59 UTC"
        );
        let exact = epoch + Duration::from_nanos(1_798_761_600_001_234_999);
        assert_eq!(exactly_at(exact), "2027-01-01T00:00:00.001234Z");
        assert_eq!(
            exactly_at(epoch - Duration::from_micros(1)),
            "1969-12-31T23:59:59.999999Z"
        );
    }

    #[test]
    fn a_terminal_finds_nothing_to_obey() {
        let trick = "\u{1b}[2Jgone\u{7}, \u{9b}31m, \u{202e}txt.exe, \u{200b}, \u{feff}, \u{85}";
        let shown = r"\u{1b}[2Jgone\u{7}, \u{9b}31m, \u{202e}txt.exe, \u{200b}, \u{feff}, \u{85}";
        assert_eq!(plain(trick), shown);
        assert_eq!(
            plain("\r\none line\r\n\tand  the next\n"),
            "one line and  the next"
        );
        let others = "caf\u{e9} e\u{301} \u{d55c}\u{ae00} \u{1f980} \"it's\" \\n";
        assert_eq!(plain(others), others);
    }
}
