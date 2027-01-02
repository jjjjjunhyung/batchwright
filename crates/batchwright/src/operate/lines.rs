//! Lines that fit into a terminal, and names that somebody can copy from them.

use crate::words::is_trick;

/// What a line has room for in most terminals.
pub(super) const WIDTH: usize = 100;

/// A name in the way that a shell takes it for one word. It can come from outside, and somebody will copy it from here.
pub(super) fn word(text: &str) -> String {
    let is_usual = |c: char| c.is_ascii_alphanumeric() || "_./:@%+=,-".contains(c);
    if !text.is_empty() && text.chars().all(is_usual) {
        return text.into();
    }
    if !text.contains(is_trick) {
        return format!("'{}'", text.replace('\'', r"'\''"));
    }
    let mut word = String::from("$'");
    for c in text.chars() {
        word += &match c {
            '\'' | '\\' => format!("\\{c}"),
            c if is_trick(c) => format!("\\U{:08x}", u32::from(c)),
            c => c.into(),
        };
    }
    word + "'"
}

/// A job and a key behind each other, and something in front of them if the shell or the program would take them for an option.
pub(super) fn words(job: &str, key: &str) -> String {
    let is_option = [job, key].iter().any(|name| name.starts_with('-'));
    let dashes = if is_option { "-- " } else { "" };
    format!("{dashes}{} {}", word(job), word(key))
}

/// The text in lines. The first one begins with `first`, and the others with so many spaces.
pub(super) fn wrapped(first: &str, indent: usize, text: &str) -> String {
    let (mut lines, mut line) = (String::new(), String::from(first));
    let (mut length, mut is_new) = (first.chars().count(), true);
    for word in text.split(' ') {
        let more = word.chars().count();
        if !is_new && length + 1 + more > WIDTH {
            lines += line.trim_end();
            lines.push('\n');
            (line, length, is_new) = (" ".repeat(indent), indent, true);
        }
        if !is_new {
            line.push(' ');
            length += 1;
        }
        line += word;
        (length, is_new) = (length + more, false);
    }
    lines + line.trim_end() + "\n"
}

/// The same for several texts with a name in front of each, in two columns.
pub(super) fn named(indent: usize, rows: &[(String, String)]) -> String {
    // A long name is no reason to push all other texts away.
    let lengths = rows.iter().map(|(name, _)| name.chars().count());
    let width = lengths.filter(|length| *length <= 30).max().unwrap_or(0);
    let lines = rows.iter().map(|(name, text)| {
        let first = format!("{:indent$}{name:width$}  ", "");
        wrapped(&first, indent + width + 2, text)
    });
    lines.collect()
}

/// The beginning of a text that has no room.
pub(super) fn cut(text: &str, width: usize) -> String {
    match text.char_indices().nth(width) {
        None => text.into(),
        Some(_) => text.chars().take(width - 3).collect::<String>() + "...",
    }
}

/// Those that say something.
pub(super) fn joined(all: impl IntoIterator<Item = String>, between: &str) -> String {
    let all: Vec<_> = all.into_iter().filter(|text| !text.is_empty()).collect();
    all.join(between)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// As they are in a shell.
    #[test]
    fn r40_a_name_is_one_word_for_a_shell() {
        let names = [
            ("2026-12-27", "2026-12-27"),
            ("a@b.org/c:d_e%f+g=h,i", "a@b.org/c:d_e%f+g=h,i"),
            ("", "''"),
            ("two words", "'two words'"),
            ("$(rm -rf ~); `x`", "'$(rm -rf ~); `x`'"),
            ("it's", r"'it'\''s'"),
            ("\u{d55c}\u{ae00}", "'\u{d55c}\u{ae00}'"),
            ("it's \\ \u{202e}", r"$'it\'s \\ \U0000202e'"),
        ];
        for (name, is) in names {
            assert_eq!(word(name), is);
        }
        assert_eq!(words("import", "-1"), "-- import -1");
        assert_eq!(words("import", "1"), "import 1");
    }

    #[test]
    fn nothing_is_lost_where_a_line_ends() {
        let text = "some words of another length each time ".repeat(20);
        for indent in [0, 3, 20] {
            let lines = wrapped("  why: ", indent, &text);
            assert!(lines.lines().count() > 7, "{lines}");
            let longest = lines.lines().map(|line| line.chars().count()).max();
            assert!(longest.is_some_and(|longest| longest <= WIDTH && longest > WIDTH - 9));
            let words = lines
                .split_whitespace()
                .skip(1)
                .collect::<Vec<_>>()
                .join(" ");
            assert_eq!(words, text.trim_end());
        }
        let long = "x".repeat(200);
        assert_eq!(
            wrapped("", 4, &format!("a {long} b")),
            format!("a\n    {long}\n    b\n")
        );
        assert_eq!(cut("seven", 5), "seven");
        assert_eq!(cut("eleven", 5), "el...");
        let rows = [
            ("a".into(), "one".into()),
            ("long name".into(), String::new()),
        ];
        assert_eq!(named(2, &rows), "  a          one\n  long name\n");
    }
}
