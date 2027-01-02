//! The text of a query that the engine puts into one of its own (R35). For all databases that speak SQL.

use crate::error::{Error, ErrorKind};

/// How a database writes what is no word of a statement.
pub(crate) struct Syntax {
    /// Whether `\'` does not end any string. Otherwise this is so only in those that begin with an `E`.
    pub backslashes: bool,
    /// The same for `\"` between double quotes.
    pub in_double_quotes: bool,
    /// Whether a text can be between `$tag$` and `$tag$`.
    pub dollars: bool,
    /// Whether a comment can be inside of another one.
    pub nested_comments: bool,
    /// Whether a comment can begin with `#`, and with `--` only if there is a space behind it. And whether the server reads what is in
    /// `/*! .. */`, `/*M! .. */` and `/*+ .. */`.
    pub as_in_mysql: bool,
}

/// A query that somebody has written.
#[derive(Debug, Clone)]
pub(crate) struct Text {
    /// The same without a semicolon at its end, so that it can be inside of another one.
    pub inside: String,
    /// The same without comments, and with one space wherever there were more. So it stays the same if the program is only written in
    /// another way.
    pub words: String,
}

/// A piece of a statement.
enum Piece {
    /// Spaces or a comment.
    Nothing,
    Semicolon,
    Words,
}

impl Text {
    /// Refuses a text with several statements.
    pub fn new(sql: &str, syntax: &Syntax) -> Result<Self, Error> {
        let (mut inside, mut words) = (String::with_capacity(sql.len()), String::new());
        let (mut at, mut is_over, mut is_apart) = (0, false, false);
        while at < sql.len() {
            let (piece, length) = piece(sql, at, syntax);
            let text = &sql[at..at + length];
            match piece {
                Piece::Nothing => {
                    inside += text;
                    is_apart = true;
                }
                Piece::Semicolon => {
                    inside.push(' ');
                    is_over = true;
                }
                Piece::Words if is_over => {
                    let what = "the query has more than one statement";
                    return Err(Error::new(ErrorKind::Misuse, what));
                }
                Piece::Words => {
                    if is_apart && !words.is_empty() {
                        words.push(' ');
                    }
                    inside += text;
                    words += text;
                    is_apart = false;
                }
            }
            at += length;
        }
        Ok(Text { inside, words })
    }
}

/// The piece that begins here, and how long it is. What has no end goes on to the end of the text, and the database says what is wrong.
fn piece(sql: &str, at: usize, syntax: &Syntax) -> (Piece, usize) {
    let (before, rest) = sql.split_at(at);
    let first = rest.chars().next().expect("there is something left");
    let until = |end: Option<usize>| end.unwrap_or(rest.len());
    if first.is_whitespace() {
        return (
            Piece::Nothing,
            until(rest.find(|c: char| !c.is_whitespace())),
        );
    }
    if is_line_comment(rest, syntax) {
        return (Piece::Nothing, until(rest.find(['\n', '\r'])));
    }
    if rest.starts_with("/*") {
        let is_read = ["/*!", "/*M!", "/*+"]
            .iter()
            .any(|begin| rest.starts_with(begin));
        let piece = match syntax.as_in_mysql && is_read {
            true => Piece::Words,
            false => Piece::Nothing,
        };
        return (piece, until(end_of_comment(rest, syntax)));
    }
    let length = match first {
        ';' => return (Piece::Semicolon, 1),
        '\'' => {
            let backslashes = syntax.backslashes || is_word(before, &["e", "E"]);
            until(end_of_quote(rest, backslashes))
        }
        '"' => until(end_of_quote(rest, syntax.in_double_quotes)),
        '`' => until(end_of_quote(rest, false)),
        '$' if syntax.dollars && !before.ends_with(is_of_a_name) => end_of_dollars(rest),
        other => other.len_utf8(),
    };
    (Piece::Words, length)
}

/// Whether the rest of the line is a comment.
fn is_line_comment(rest: &str, syntax: &Syntax) -> bool {
    match rest.strip_prefix("--") {
        // `1--1` is 2 there.
        Some(behind) if syntax.as_in_mysql => {
            behind.is_empty() || behind.starts_with(|c: char| c.is_whitespace() || c.is_control())
        }
        Some(_) => true,
        None => syntax.as_in_mysql && rest.starts_with('#'),
    }
}

fn is_of_a_name(c: char) -> bool {
    c.is_alphanumeric() || c == '_' || c == '$'
}

/// Whether the last word of this text is one of these.
fn is_word(text: &str, words: &[&str]) -> bool {
    let word = words.iter().find_map(|word| text.strip_suffix(word));
    word.is_some_and(|before| !before.ends_with(is_of_a_name))
}

fn end_of_comment(text: &str, syntax: &Syntax) -> Option<usize> {
    let (mut at, mut depth) = (2, 1);
    while depth > 0 {
        let next = at + text[at..].find(['*', '/'])?;
        match text.get(next..next + 2) {
            Some("*/") => (at, depth) = (next + 2, depth - 1),
            Some("/*") if syntax.nested_comments => (at, depth) = (next + 2, depth + 1),
            _ => at = next + 1,
        }
    }
    Some(at)
}

/// Behind the quote that ends this one. Two of them are one that belongs to the text.
fn end_of_quote(text: &str, backslashes: bool) -> Option<usize> {
    let quote = text.chars().next()?;
    let mut chars = text.char_indices().skip(1).peekable();
    while let Some((at, c)) = chars.next() {
        if c == '\\' && backslashes {
            chars.next();
        } else if c == quote && chars.next_if(|(_, next)| *next == quote).is_none() {
            return Some(at + quote.len_utf8());
        }
    }
    None
}

/// Behind the second `$tag$` if this begins with one. Otherwise it is a `$` like in `$1`.
fn end_of_dollars(text: &str) -> usize {
    let tag = text[1..].find('$').map(|end| &text[..end + 2]);
    let is_tag = |tag: &&str| {
        let name = &tag[1..tag.len() - 1];
        let is_number = name.starts_with(|c: char| c.is_ascii_digit());
        !is_number && name.chars().all(is_of_a_name)
    };
    match tag.filter(is_tag) {
        Some(tag) => {
            let end = text[tag.len()..].find(tag);
            end.map_or(text.len(), |end| end + 2 * tag.len())
        }
        None => 1,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ALL: Syntax = Syntax {
        backslashes: false,
        in_double_quotes: false,
        dollars: true,
        nested_comments: true,
        as_in_mysql: false,
    };

    /// As MySQL reads it, unless a session wants something else.
    const MYSQL: Syntax = Syntax {
        backslashes: true,
        in_double_quotes: true,
        dollars: false,
        nested_comments: false,
        as_in_mysql: true,
    };

    /// Each with what is the same in all ways to write it.
    #[test]
    fn r35_a_query_is_the_same_however_it_is_written() {
        for (sql, words) in [
            ("select 1", "select 1"),
            ("  select\n\t1 \n", "select 1"),
            ("select 1;", "select 1"),
            ("select 1 ; ;\n", "select 1"),
            ("select 1; -- all; of them", "select 1"),
            ("select 1 -- it's 'all'\n", "select 1"),
            ("-- all\nselect/* all */1", "select 1"),
            ("select 1 /* ; /* ' */ ; */", "select 1"),
            ("select 1/2*/* all **/3", "select 1/2* 3"),
            ("select ';  --' , '/*'", "select ';  --' , '/*'"),
            ("select 'it''s;' ", "select 'it''s;'"),
            (r"select '\' ;", r"select '\'"),
            (r"select E'\';  ', 2;", r"select E'\';  ', 2"),
            (r"select e'\\' ;", r"select e'\\'"),
            (r"select the'\' ;", r"select the'\'"),
            (
                "select \"a;  b\"\"--\" from t",
                "select \"a;  b\"\"--\" from t",
            ),
            ("select $$a;  '$$ ;", "select $$a;  '$$"),
            ("select $a$;  $$ ;  $a$  ;", "select $a$;  $$ ;  $a$"),
            ("select $1,  $2 ;", "select $1, $2"),
            ("select a$1  $b$1", "select a$1 $b$1"),
            ("select 'caf\u{e9}  ' ;", "select 'caf\u{e9}  '"),
            ("", ""),
            (" ; ", ""),
            // The database says what is wrong with these.
            ("select 'a ;", "select 'a ;"),
            ("select 1 /* a ;", "select 1"),
            ("select $a$ ;", "select $a$ ;"),
        ] {
            let text = Text::new(sql, &ALL).unwrap();
            assert_eq!(text.words, words, "{sql}");
            // It only loses its semicolon.
            assert_eq!(text.inside.len(), sql.len(), "{sql}");
            let again = Text::new(&text.inside, &ALL).unwrap();
            assert_eq!(again.words, words, "{sql}");
            assert_eq!(again.inside, text.inside, "{sql}");
        }
    }

    /// What is a comment there, and what ends a string.
    #[test]
    fn r35_a_query_for_mysql_is_read_as_mysql_does() {
        for (sql, words) in [
            ("select 1 # all; of them\n + 1;", "select 1 + 1"),
            ("select 1 -- all; of them", "select 1"),
            ("select 1 --", "select 1"),
            ("select 1--1", "select 1--1"),
            ("select 1 --\t; all\n", "select 1"),
            ("select /* /* all; */ 1 ;", "select 1"),
            ("select /*!80000 1,  */ 2;", "select /*!80000 1,  */ 2"),
            ("select /*M! 1 */ 2", "select /*M! 1 */ 2"),
            (
                "select /*+ no_index(t) */  1",
                "select /*+ no_index(t) */ 1",
            ),
            (r"select '\'  ;  #' ;", r"select '\'  ;  #'"),
            (r#"select "\"  ;  #" ;"#, r#"select "\"  ;  #""#),
            (r"select '\\' ;", r"select '\\'"),
            ("select 'it''s;  ' ;", "select 'it''s;  '"),
            (r"select `a\`  , 1;", r"select `a\` , 1"),
            ("select `a``;  b` ;", "select `a``;  b`"),
            ("select a$1  $b$ ;", "select a$1 $b$"),
        ] {
            let text = Text::new(sql, &MYSQL).unwrap();
            assert_eq!(text.words, words, "{sql}");
            assert_eq!(text.inside.len(), sql.len(), "{sql}");
            let again = Text::new(&text.inside, &MYSQL).unwrap();
            assert_eq!(again.words, words, "{sql}");
        }
        // With other modes a backslash is a character like any other, in some quotes or in all.
        for (sql, in_single, in_double) in [
            (r"select '\' ; '", true, true),
            (r#"select "\" ; ""#, true, false),
            (r#"select '\' ; '"#, false, false),
        ] {
            let other = Syntax {
                backslashes: in_single,
                in_double_quotes: in_double,
                ..MYSQL
            };
            assert!(Text::new(sql, &MYSQL).is_ok(), "{sql}");
            let is_one = in_single && in_double;
            assert_eq!(Text::new(sql, &other).is_ok(), is_one, "{sql}");
        }
    }

    #[test]
    fn r35_several_statements_are_no_query() {
        for sql in ["select 1; select 2", "select 1;;'a'", "; select 1"] {
            let error = Text::new(sql, &ALL).expect_err(sql);
            assert_eq!(error.kind(), ErrorKind::Misuse);
        }
        // They are, in a database that takes these for something else.
        let other = Syntax {
            backslashes: true,
            dollars: false,
            nested_comments: false,
            ..ALL
        };
        for sql in [
            r"select '\' ; '",
            "select $$ ; $$",
            "select /* /* */ ; 1 */",
        ] {
            let one = Text::new(sql, &ALL).is_ok();
            assert_ne!(one, Text::new(sql, &other).is_ok(), "{sql}");
        }
    }
}
