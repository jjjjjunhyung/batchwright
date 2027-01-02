//! Files of every format, packed ones, and pieces of them: R19, R26, R28 and R30 of docs/rules.md. What only `csv` has is in
//! `sources.rs`.

use batchwright::memory::{Memory, MemoryTx};
use batchwright::{
    BoxError, Csv, Cx, Error, ErrorKind, Files, FixedWidth, Job, JsonArray, JsonLines, Lines, Part,
    Piece, Reader, Report, Result, Source, as_json, csv, csv_line, files, fixed_width, json_array,
    json_line, json_lines, lines,
};
use batchwright_testkit::events::Events;
use batchwright_testkit::explore::{Case, Explorer};
use batchwright_testkit::process::{Fault, Process};
use batchwright_testkit::sim::{Sim, SimTx};
use flate2::read::MultiGzDecoder;
use futures_util::poll;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fmt::Debug;
use std::fs;
use std::io::{BufReader, Read, Write as _};
use std::path::{Path, PathBuf};
use std::pin::pin;
#[cfg(unix)]
use std::process::Command;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, SystemTime};

/// Always the same random numbers.
#[derive(Clone)]
struct Dice(u64);

impl Dice {
    fn roll(&mut self, sides: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        (self.0 >> 33) as usize % sides
    }

    fn one_of<T: Copy>(&mut self, all: &[T]) -> T {
        all[self.roll(all.len())]
    }
}

/// A file for one test. It is deleted at the end.
struct Temporary(PathBuf);

impl Drop for Temporary {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

impl AsRef<Path> for Temporary {
    fn as_ref(&self) -> &Path {
        &self.0
    }
}

fn file(name: &str, content: impl AsRef<[u8]>) -> Temporary {
    static FILES: AtomicU32 = AtomicU32::new(0);
    let number = FILES.fetch_add(1, Relaxed);
    let path = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("files-{number}-{name}"));
    fs::write(&path, content).unwrap();
    Temporary(path)
}

/// Gives a few bytes at a time, so that whatever belongs together comes in two pieces now and then.
struct Drops<R> {
    of: R,
    dice: Dice,
}

impl<R: Read> Read for Drops<R> {
    fn read(&mut self, into: &mut [u8]) -> std::io::Result<usize> {
        let most = self.dice.roll(7) + 1;
        let most = most.min(into.len());
        self.of.read(&mut into[..most])
    }
}

/// An `unpack` for a file that is not packed.
fn drops<R: Read>(seed: u64) -> impl Fn(R) -> Result<Drops<R>> {
    move |of| {
        let dice = Dice(seed);
        Ok(Drops { of, dice })
    }
}

/// What came of a record: the item, or nothing if it was bad. Its position goes through a text, as it does in a database.
type Seen<T> = (Option<T>, Value);

/// Reads a source to its end.
async fn rest<S: Source>(source: &S, after: Option<&Value>) -> Result<Vec<Seen<S::Item>>> {
    let after = after.map(|at| serde_json::from_str(&at.to_string()).unwrap());
    let mut reader = source.open(after).await?;
    let mut all = vec![];
    while let Some((item, at)) = reader.next().await? {
        all.push((item.ok(), serde_json::to_value(at).unwrap()));
    }
    Ok(all)
}

/// Checks that whoever goes on after any of the records gets the ones behind it. Returns all of them.
async fn goes_on_after_each<S>(source: &S) -> Result<Vec<Seen<S::Item>>>
where
    S: Source<Item: PartialEq + Debug>,
{
    let all = rest(source, None).await?;
    for (n, (_, at)) in all.iter().enumerate() {
        assert_eq!(rest(source, Some(at)).await?, all[n + 1..], "after {at}");
    }
    Ok(all)
}

fn items<T: Clone>(all: &[Seen<T>]) -> Vec<Option<T>> {
    all.iter().map(|(item, _)| item.clone()).collect()
}

/// The lines of a text with the place behind each, found in the simplest way.
fn lines_of(text: &[u8]) -> Vec<(Vec<u8>, usize)> {
    let begin = if text.starts_with(b"\xef\xbb\xbf") {
        3
    } else {
        0
    };
    let (mut all, mut line) = (vec![], vec![]);
    let mut at = begin;
    while at < text.len() {
        let end = match (text[at], text.get(at + 1)) {
            (b'\r', Some(b'\n')) => 2,
            (b'\r' | b'\n', _) => 1,
            _ => 0,
        };
        if end == 0 {
            line.push(text[at]);
            at += 1;
        } else {
            at += end;
            all.push((std::mem::take(&mut line), at));
        }
    }
    if !line.is_empty() {
        all.push((line, at));
    }
    all
}

/// The line ends of Unix, Windows and old Macs in any mix, a byte order mark and a last line without an end. Each line is found, with its
/// number, however few bytes come at a time.
#[tokio::test]
async fn r26_the_lines_of_a_file_are_found_whatever_ends_them() {
    const PIECES: [&str; 10] = [
        "a", "b c", "\u{fc}", "\u{feff}", " ", "\n", "\n", "\r", "\r\n", "\r\r\n",
    ];
    let mut dice = Dice(1);
    let mut found = 0;
    for round in 0..1_000 {
        let mut text = String::new();
        (0..dice.roll(20)).for_each(|_| text += dice.one_of(&PIECES));
        let path = file("lines.txt", &text);
        let expected: Vec<Seen<String>> = lines_of(text.as_bytes())
            .into_iter()
            .zip(1..)
            .map(|((line, end), n)| {
                let at = json!({ "line": n, "next": { "byte": end, "line": n + 1 } });
                (Some(String::from_utf8(line).unwrap()), at)
            })
            .collect();
        let all = goes_on_after_each(&lines(&path)).await.unwrap();
        assert_eq!(all, expected, "{text:?}");
        let in_drops = lines(&path).unpack(drops(round));
        let all = goes_on_after_each(&in_drops).await.unwrap();
        assert_eq!(all, expected, "{text:?} in drops");
        found += all.len();
    }
    assert!(found > 5_000, "{found}");
}

/// A line end can be anywhere in what is read at once, and a line can be longer than that.
#[tokio::test]
async fn r26_a_line_is_found_wherever_reading_has_stopped() {
    let some = 1 << 16;
    for end in ["\n", "\r\n", "\r"] {
        for length in [some - 2, some - 1, some, some + 1, 3 * some] {
            let long = "x".repeat(length);
            let text = [&*long, "", "short", &*long, "end"].join(end);
            let path = file("long.txt", text);
            let all = goes_on_after_each(&lines(&path)).await;
            let expected = [&*long, "", "short", &*long, "end"].map(|line| Some(line.to_string()));
            assert_eq!(items(&all.unwrap()), expected, "{length} {end:?}");
        }
    }
}

/// A random JSON value. Its texts have everything in them that can look like the end of something.
fn value(dice: &mut Dice, levels: usize) -> Value {
    const TEXTS: [&str; 8] = [
        "",
        "a",
        "],[",
        "}{",
        "say \"no\"",
        "\\",
        "\\\"",
        "line\r\nend \u{fc}",
    ];
    match dice.roll(if levels == 0 { 5 } else { 8 }) {
        0 => Value::Null,
        1 => json!(dice.roll(2) == 0),
        2 => json!(dice.roll(1_000) as i64 - 500),
        3 => json!(dice.roll(1_000) as f64 / 8.0),
        4 => json!(dice.one_of(&TEXTS)),
        5 | 6 => (0..dice.roll(4)).map(|_| value(dice, levels - 1)).collect(),
        _ => {
            let fields = 0..dice.roll(4);
            let field = |_| {
                let name = dice.one_of(&TEXTS).to_string();
                (name, value(dice, levels - 1))
            };
            Value::Object(fields.map(field).collect())
        }
    }
}

/// The text of a value, with spaces wherever there can be some. `others` are those that are not ` `.
fn written(value: &Value, dice: &mut Dice, others: &[&str]) -> String {
    let space = |dice: &mut Dice| match dice.roll(6) {
        0 => " ",
        1 if !others.is_empty() => dice.one_of(others),
        _ => "",
    };
    let list = |all: Vec<String>, dice: &mut Dice, [open, close]: [&str; 2]| {
        let all = all.into_iter().map(|one| {
            let (before, behind) = (space(dice), space(dice));
            format!("{before}{one}{behind}")
        });
        let all = all.collect::<Vec<_>>().join(",");
        format!("{open}{}{all}{close}", space(dice))
    };
    match value {
        Value::Array(all) => {
            let all = all.iter().map(|one| written(one, dice, others)).collect();
            list(all, dice, ["[", "]"])
        }
        Value::Object(all) => {
            let field = |(name, value): (&String, &Value)| {
                let (behind, before) = (space(dice), space(dice));
                let value = written(value, dice, others);
                format!("{}{behind}:{before}{value}", json!(name))
            };
            let all: Vec<_> = all.iter().map(field).collect();
            list(all, dice, ["{", "}"])
        }
        one => one.to_string(),
    }
}

/// Something that is no JSON value, but ends where it seems to.
const BROKEN: [&str; 9] = [
    "{\"a\":}",
    "nul",
    "[1 2]",
    "{\"a\" 1}",
    "\"\t\"",
    "01",
    "{\"a\":1}}",
    "1 2",
    "\"\\x\"",
];

/// Random values, some of them broken, with empty lines between them.
#[tokio::test]
async fn r26_the_values_on_the_lines_of_a_file_are_found() {
    let (mut dice, mut found, mut bad) = (Dice(2), 0, 0);
    for round in 0..400 {
        let end = dice.one_of(&["\n", "\r\n", "\r"]);
        let (mut text, mut expected) = (dice.one_of(&["", "\u{feff}"]).to_string(), vec![]);
        let count = dice.roll(12);
        for n in 1..=count {
            let line = match dice.roll(8) {
                0 => dice.one_of(&["", " ", "\t "]).to_string(),
                1 => {
                    expected.push((None, n));
                    dice.one_of(&BROKEN).to_string()
                }
                _ => {
                    let value = value(&mut dice, 3);
                    expected.push((Some(value.clone()), n));
                    let text = written(&value, &mut dice, &["\t"]);
                    format!(
                        "{}{text}{}",
                        dice.one_of(&["", " "]),
                        dice.one_of(&["", "\t"])
                    )
                }
            };
            text += &line;
            if n < count || dice.roll(2) == 0 {
                text += end;
            }
        }
        let path = file("values.jsonl", &text);
        let source = json_lines::<Value>(&path);
        let all = goes_on_after_each(&source).await.unwrap();
        let lines = all
            .iter()
            .map(|(item, at)| (item.clone(), at["line"].as_u64().unwrap() as usize));
        assert_eq!(lines.collect::<Vec<_>>(), expected, "{text:?}");
        let in_drops = source.unpack(drops(round));
        assert_eq!(
            goes_on_after_each(&in_drops).await.unwrap(),
            all,
            "{text:?} in drops"
        );
        found += all.len();
        bad += expected.iter().filter(|(item, _)| item.is_none()).count();
    }
    assert!(found > 1_500 && bad > 150, "{found} {bad}");
}

/// The same for an array. An element can have others in it, and go on over many lines.
#[tokio::test]
async fn r26_the_elements_of_an_array_are_found() {
    let (mut dice, mut found, mut bad) = (Dice(3), 0, 0);
    for round in 0..600 {
        let mut expected = vec![];
        let elements = (0..dice.roll(8)).map(|n| {
            if dice.roll(8) == 0 {
                expected.push((None, n));
                return dice.one_of(&BROKEN).to_string();
            }
            let value = value(&mut dice, 4);
            expected.push((Some(value.clone()), n));
            written(&value, &mut dice, &["\n", "\r\n", "\t"])
        });
        let elements: Vec<_> = elements.collect();
        let mut space = || ["", "", " ", "\n", "\r\n\t"][dice.roll(5)];
        let elements = elements
            .iter()
            .map(|one| format!("{}{one}{}", space(), space()));
        let elements = elements.collect::<Vec<_>>().join(",");
        let mark = ["", "\u{feff}"][round % 2];
        let text = format!("{mark}{}[{}{elements}]{}", space(), space(), space());
        let path = file("values.json", &text);
        let source = json_array::<Value>(&path);
        let all = goes_on_after_each(&source).await.unwrap();
        let numbers = all
            .iter()
            .map(|(item, at)| (item.clone(), at["element"].as_u64().unwrap() as usize));
        assert_eq!(numbers.collect::<Vec<_>>(), expected, "{text}");
        if expected.iter().all(|(item, _)| item.is_some()) {
            let whole: Vec<Value> =
                serde_json::from_str(text.trim_start_matches('\u{feff}')).unwrap();
            assert_eq!(items(&all), whole.into_iter().map(Some).collect::<Vec<_>>());
        }
        let in_drops = source.unpack(drops(round as u64));
        assert_eq!(
            goes_on_after_each(&in_drops).await.unwrap(),
            all,
            "{text} in drops"
        );
        found += all.len();
        bad += expected.iter().filter(|(item, _)| item.is_none()).count();
    }
    assert!(found > 1_500 && bad > 150, "{found} {bad}");
}

/// Whatever is in the file: if it is an array for somebody who reads all of it at once, it has the same elements here. If it is none, there
/// is an error or a bad element.
#[tokio::test]
async fn r26_an_array_has_the_elements_that_it_has_as_a_whole() {
    const PIECES: [&str; 16] = [
        "[", "]", "]", "{", "}", ",", ",", "\"", "\"", "\\", ":", "1", "2.5", "null", " ", "\n",
    ];
    let (mut dice, mut good, mut bad) = (Dice(10), 0, 0);
    for round in 0..6_000 {
        let mut text = String::new();
        (0..dice.roll(9)).for_each(|_| text += dice.one_of(&PIECES));
        // Otherwise nearly none of them would be an array.
        if round % 3 > 0 {
            text = format!("[{text}]");
        }
        let whole = serde_json::from_str::<Vec<Value>>(&text);
        let path = file("whole.json", &text);
        let (all, error) = up_to_error(&json_array::<Value>(&path), None).await;
        match whole {
            Ok(whole) => {
                assert_eq!((items_of(all), &*error), (whole, ""), "{text:?}");
                good += 1;
            }
            Err(_) => {
                let is_right = !error.is_empty() || all.iter().any(Option::is_none);
                assert!(is_right, "{text:?} has no error");
                bad += 1;
            }
        }
    }
    assert!(good > 200 && bad > 2_000, "{good} {bad}");
}

fn items_of(all: Vec<Option<Value>>) -> Vec<Value> {
    all.into_iter()
        .map(|one| one.expect("it is a bad one"))
        .collect()
}

/// Reads a source until it ends or fails, and returns the items and the error.
async fn up_to_error<S: Source>(
    source: &S,
    after: Option<&Value>,
) -> (Vec<Option<S::Item>>, String) {
    let after = after.map(|at| serde_json::from_str(&at.to_string()).unwrap());
    let mut all = vec![];
    let mut reader = match source.open(after).await {
        Ok(reader) => reader,
        Err(error) => return (all, format!("{error:?}")),
    };
    loop {
        match reader.next().await {
            Ok(Some((item, _))) => all.push(item.ok()),
            Ok(None) => return (all, String::new()),
            Err(error) => {
                // Nobody may take this for the end when he asks once more.
                assert!(reader.next().await.is_err(), "{error:?}");
                return (all, format!("{error:?}"));
            }
        }
    }
}

/// If nobody can tell where the next element begins, or whether there is one, reading ends with an error. What comes before it is read.
#[tokio::test]
async fn r26_an_array_that_is_not_whole_ends_the_step() {
    let cases = [
        // The file was cut off: behind an element, behind a comma, and in the middle of an element.
        ("[1, 2", 1, "the array is not closed"),
        ("[1, 2 ", 1, "the array is not closed"),
        ("[1, 2,", 2, "the array is not closed"),
        ("[", 0, "the array is not closed"),
        (
            "[1, 2, {\"a\": [3",
            2,
            "the element 2, which begins at byte 7, has a quote or a bracket that is not closed",
        ),
        (
            "[1, 2, \"a]",
            2,
            "the element 2, which begins at byte 7, has a quote or a bracket that is not closed",
        ),
        (
            "[1, 2, \"a\\",
            2,
            "the element 2, which begins at byte 7, has a quote or a bracket that is not closed",
        ),
        // A bracket of the wrong kind.
        (
            "[1, {\"a\": [2}, 3]",
            1,
            "the element 1, which begins at byte 4, has a bracket that is closed by one of another kind, at byte 12",
        ),
        ("[1, [2}, 3]", 1, "closed by one of another kind, at byte 6"),
        // It is another file than it should be.
        ("", 0, "it is empty, and no JSON array"),
        (" \n", 0, "it is empty, and no JSON array"),
        ("\u{feff}", 0, "it is empty, and no JSON array"),
        (
            "{\"all\": [1, 2]}",
            0,
            "it does not begin with `[` but with `{`",
        ),
        ("1", 0, "it does not begin with `[` but with `1`"),
        (
            "[1, 2][3, 4]",
            2,
            "something comes behind the end of the array, at byte 6",
        ),
        (
            "[1, 2] x",
            2,
            "something comes behind the end of the array, at byte 7",
        ),
        (
            "[]]",
            0,
            "something comes behind the end of the array, at byte 2",
        ),
    ];
    for (text, items, what) in cases {
        let path = file("broken.json", text);
        let source = json_array::<Value>(&path);
        for in_drops in [false, true] {
            let source = match in_drops {
                true => source.clone().unpack(drops(1)),
                false => source.clone(),
            };
            let (all, error) = up_to_error(&source, None).await;
            assert_eq!(all.len(), items, "{text}");
            assert!(
                error.contains("broken.json") && error.contains(what),
                "{text}: {error}"
            );
        }
        // Whoever goes on after the last element comes to the same error.
        let mut reader = source.open(None).await.unwrap();
        let mut last = None;
        while let Ok(Some((_, at))) = reader.next().await {
            last = Some(serde_json::to_value(at).unwrap());
        }
        let (all, error) = up_to_error(&source, last.as_ref()).await;
        assert!(all.is_empty() && error.contains(what), "{text}: {error}");
    }
    // A position that does not belong to the file.
    let path = file("other.json", "[1, 2, 3]");
    let at = json!({ "element": 0, "next": 3 });
    let (_, error) = up_to_error(&json_array::<Value>(&path), Some(&at)).await;
    assert!(
        error.contains("in front of byte 4, and no comma comes after it"),
        "{error}"
    );
}

/// There is nothing between two commas, in front of the first one, or behind the last one. Each of these is one bad item.
#[tokio::test]
async fn r26_an_element_that_is_missing_is_a_bad_one() {
    for (text, expected) in [
        ("[1,,2]", vec![Some(1), None, Some(2)]),
        ("[1, , 2]", vec![Some(1), None, Some(2)]),
        ("[,1]", vec![None, Some(1)]),
        ("[1,]", vec![Some(1), None]),
        ("[1, ]", vec![Some(1), None]),
        ("[,]", vec![None, None]),
        ("[ ]", vec![]),
    ] {
        let path = file("commas.json", text);
        let all = goes_on_after_each(&json_array::<i64>(&path)).await.unwrap();
        assert_eq!(items(&all), expected, "{text}");
    }
}

/// An error of a record comes with what the file has for it. Outside of the crate only `{:?}` shows that.
fn has_raw(error: &BoxError, text: &str) -> bool {
    format!("{error:?}").starts_with(&format!("Raw {{ text: {text:?}, "))
}

/// The errors of a source with the words that they say, by the number of the record.
async fn errors<S: Source>(source: &S) -> Vec<(usize, String, BoxError)> {
    let (mut reader, mut all) = (source.open(None).await.unwrap(), vec![]);
    for n in 0.. {
        match reader.next().await.unwrap() {
            Some((Err(error), _)) => all.push((n, error.to_string(), error)),
            Some(_) => {}
            None => break,
        }
    }
    all
}

fn latin(bytes: &[u8]) -> Result<String> {
    match bytes.contains(&b'?') {
        true => Err("this is not Latin-1".into()),
        false => Ok(bytes.iter().map(|byte| char::from(*byte)).collect()),
    }
}

/// So that somebody can look at it, and repair it.
#[tokio::test]
async fn r26_a_record_that_cannot_be_read_comes_with_its_text() {
    type Row = (i64, String);
    async fn check<S: Source>(source: S, expected: &[(usize, &str, &str)]) {
        let all = errors(&source).await;
        let numbers = all.iter().map(|(n, ..)| n);
        assert!(numbers.eq(expected.iter().map(|(n, ..)| n)), "{all:?}");
        for ((_, what, error), (_, right, text)) in all.iter().zip(expected) {
            // Not every version of `serde_json` counts up to the same byte of a letter.
            let (begin, end) = right.split_once('*').unwrap_or((right, ""));
            let is_right = what.starts_with(begin) && what.ends_with(end);
            assert!(
                is_right && (!end.is_empty() || what == right),
                "{what} is not {right}"
            );
            assert!(has_raw(error, text), "{text:?} and {error:?}");
        }
    }
    let text = b"\xef\xbb\xbfid,name\r\n# all\r\n\r\nx,\"a\r\nb\"\r\n1,b\r\n2\r\n3,c\xff";
    let path = file("raw.csv", text);
    let rows = csv::<Row>(&path).comment(b'#');
    let expected = [
        (
            0,
            "column `id`: CSV deserialize error: record 1 (line: 4, byte: 21): field 0: invalid digit found in string",
            "x,\"a\r\nb\"",
        ),
        (2, "the row has 1 fields, and the first one 2", "2"),
        (
            3,
            "column `name`: CSV deserialize error: record 4 (line: 8, byte: 39): field 1: invalid utf-8 sequence of 1 bytes from index 1",
            "3,c\u{fffd}",
        ),
    ];
    check(rows.clone(), &expected).await;
    check(rows.unpack(drops(1)), &expected).await;
    // What `decode` makes of a field goes for the whole row as well, unless it cannot read that.
    let path = file("raw.csv", b"id,name\nx,\xfc\n1,?\xfc\n");
    let expected = [
        (
            0,
            "column `id`: CSV deserialize error: record 1 (line: 2, byte: 8): field 0: invalid digit found in string",
            "x,\u{fc}",
        ),
        (
            1,
            "column `name`: line 3, field 1: this is not Latin-1",
            "1,?\u{fffd}",
        ),
    ];
    check(csv::<Row>(&path).decode(latin), &expected).await;

    let path = file("raw.txt", b"one\n\xfctwo\r\n?\xfc\n");
    let what = "invalid utf-8 sequence of 1 bytes from index 0";
    let expected = [
        (1, &*format!("line 2: {what}"), "\u{fffd}two"),
        (
            2,
            "line 3: invalid utf-8 sequence of 1 bytes from index 1",
            "?\u{fffd}",
        ),
    ];
    check(lines(&path), &expected).await;
    let expected = [(2, "line 3: this is not Latin-1", "?\u{fffd}")];
    check(lines(&path).decode(latin), &expected).await;

    #[derive(serde::Deserialize)]
    #[allow(dead_code)]
    struct Order {
        id: i64,
        name: Option<String>,
    }
    let text = b"{\"id\": 1}\n\n {\"id\": \"x\"} \n{\"id\": 2\n{\"id\": 3, \"name\": \"?\xfc\"}";
    let path = file("raw.jsonl", text);
    let expected = [
        (
            1,
            "line 3, column 11: invalid type: string \"x\", expected i64",
            " {\"id\": \"x\"} ",
        ),
        (
            2,
            "line 4, column 8: EOF while parsing an object",
            "{\"id\": 2",
        ),
        (
            3,
            "line 5, column *: invalid unicode code point",
            "{\"id\": 3, \"name\": \"?\u{fffd}\"}",
        ),
    ];
    check(json_lines::<Order>(&path), &expected).await;
    let expected = [
        expected[0],
        expected[1],
        (3, "line 5: this is not Latin-1", expected[2].2),
    ];
    check(json_lines::<Order>(&path).decode(latin), &expected).await;

    let text = b"[{\"id\": 1}, {\"id\": \"x\"},\n{\n \"id\": 2,\n \"id\": 3\n}\n, {\"id\": 3, \"name\": \"?\xfc\"}]";
    let path = file("raw.json", text);
    let expected = [
        (
            1,
            "element 1, column 10: invalid type: string \"x\", expected i64",
            "{\"id\": \"x\"}",
        ),
        (
            2,
            "element 2, line 3 and column 5 of it: duplicate field `id`",
            "{\n \"id\": 2,\n \"id\": 3\n}",
        ),
        (
            3,
            "element 3, column *: invalid unicode code point",
            "{\"id\": 3, \"name\": \"?\u{fffd}\"}",
        ),
    ];
    check(json_array::<Order>(&path), &expected).await;
    let expected = [
        expected[0],
        expected[1],
        (3, "element 3: this is not Latin-1", expected[2].2),
    ];
    check(json_array::<Order>(&path).decode(latin), &expected).await;

    let columns = [("id", 3), ("name", 4)];
    let path = file("raw.txt", b"  1 one\n\n  x two\r\n  2two\n  3\xfc\xfc  ");
    let expected = [
        (
            1,
            "line 3, column `id`: invalid digit found in string",
            "  x two",
        ),
        (
            2,
            "line 4 has 6 bytes, and the columns have 7 together",
            "  2two",
        ),
        (
            3,
            "line 5, column `name`: invalid utf-8 sequence of 1 bytes from index 0",
            "  3\u{fffd}\u{fffd}  ",
        ),
    ];
    check(fixed_width::<Row>(&path, columns), &expected).await;
}

/// The engine stores 4,000 letters, and nobody needs the rest of a record of many megabytes.
#[tokio::test]
async fn r26_the_text_of_a_long_record_is_not_all_of_it() {
    let long = "\u{1f600}".repeat(10_000);
    let path = file("long.csv", format!("id\n{long}\n"));
    for (_, _, error) in errors(&csv::<(i64,)>(&path)).await {
        assert!(has_raw(&error, &long[..16_000]), "it has another length");
    }
    let path = file("long.jsonl", format!("{long}\n"));
    for (_, _, error) in errors(&json_lines::<i64>(&path)).await {
        assert!(has_raw(&error, &long[..16_000]), "it has another length");
    }
}

/// Random columns with random values in them, against a simple cut of the line. The widths are bytes, so a letter can be cut in two.
#[tokio::test]
async fn r26_the_columns_of_a_line_are_cut_by_their_bytes() {
    const VALUES: [&str; 8] = [
        "",
        "a",
        "7",
        " a b ",
        "\u{fc}",
        "\u{1f600}",
        "007",
        "a,\"b\"",
    ];
    let (mut dice, mut found, mut bad) = (Dice(4), 0, 0);
    for round in 0..400 {
        let widths: Vec<usize> = (0..1 + dice.roll(4)).map(|_| 1 + dice.roll(6)).collect();
        let all: usize = widths.iter().sum();
        let end = dice.one_of(&["\n", "\r\n", "\r"]);
        let (mut text, mut expected) = (vec![], vec![]);
        for _ in 0..dice.roll(8) {
            let mut line = vec![];
            for width in &widths {
                let mut value = dice.one_of(&VALUES).as_bytes().to_vec();
                match dice.roll(2) {
                    0 => value.resize(*width, b' '),
                    _ => {
                        value.truncate(*width);
                        value.splice(0..0, vec![b' '; width - value.len()]);
                    }
                }
                line.extend(value);
            }
            match dice.roll(12) {
                0 => line.truncate(dice.roll(all)),
                1 => line.push(b' '),
                _ => {}
            }
            if !line.is_empty() {
                let mut from = 0;
                let cut = widths.iter().map(|width| {
                    from += width;
                    let value = line.get(from - width..from)?;
                    std::str::from_utf8(value)
                        .ok()
                        .map(|value| value.trim_matches(' ').to_string())
                });
                let cut: Option<Vec<String>> = cut.collect();
                expected.push(cut.filter(|_| line.len() == all));
            }
            text.extend(line);
            text.extend(end.as_bytes());
        }
        let path = file("columns.txt", &text);
        let columns = widths
            .iter()
            .enumerate()
            .map(|(n, width)| (format!("c{n}"), *width));
        let source = fixed_width::<Vec<String>>(&path, columns);
        let all = goes_on_after_each(&source).await.unwrap();
        assert_eq!(
            items(&all),
            expected,
            "{widths:?} {:?}",
            String::from_utf8_lossy(&text)
        );
        let in_drops = source.unpack(drops(round));
        assert_eq!(goes_on_after_each(&in_drops).await.unwrap(), all);
        found += all.len();
        bad += expected.iter().filter(|row| row.is_none()).count();
    }
    assert!(found > 1_000 && bad > 150, "{found} {bad}");
}

/// The columns are found by their names, or by their order. What nobody wants is left out, and nothing at all is no value.
#[tokio::test]
async fn r26_the_columns_of_a_line_are_those_that_the_type_names() {
    #[derive(Debug, Clone, PartialEq, serde::Deserialize)]
    struct Payment {
        amount: rust_decimal::Decimal,
        id: i64,
        name: Option<String>,
    }
    let path = file(
        "named.txt",
        "\u{feff}TITLE\n0007Smith *00012.50\n0008      *99999999999999.99\n",
    );
    let columns = [("id", 4), ("name", 6), ("star", 1), ("amount", 17)];
    let bad = goes_on_after_each(&fixed_width::<Payment>(&path, columns).skip_lines(1)).await;
    assert_eq!(items(&bad.unwrap())[0], None, "the line is too short");

    let text = "\u{feff}TITLE\n0007Smith *00012.50         \n0008      *99999999999999.99\n";
    let path = file("named.txt", text);
    let payment = |id, name: Option<&str>, amount: &str| {
        let (name, amount) = (name.map(String::from), amount.parse().unwrap());
        Some(Payment { amount, id, name })
    };
    let source = fixed_width::<Payment>(&path, columns).skip_lines(1);
    let expected = [
        payment(7, Some("Smith"), "12.50"),
        payment(8, None, "99999999999999.99"),
    ];
    assert_eq!(items(&goes_on_after_each(&source).await.unwrap()), expected);
    let source = fixed_width::<(String, String)>(&path, columns).skip_lines(1);
    let all = goes_on_after_each(&source).await.unwrap();
    assert_eq!(all[0].0, Some(("0007".into(), "Smith".into())));
}

/// As `csv` does. `serde_json` takes the nearest `f64` for every number with a fraction, and a `Decimal` would be made of that.
#[tokio::test]
async fn r26_a_number_in_json_is_the_one_in_the_file() {
    use rust_decimal::Decimal;

    #[derive(Debug, Clone, PartialEq, serde::Deserialize)]
    struct Inside {
        rate: Decimal,
        #[serde(default)]
        more: Vec<(i64, Decimal)>,
        kind: Option<Kind>,
    }
    #[derive(Debug, Clone, PartialEq, serde::Deserialize)]
    enum Kind {
        Card(Decimal),
        Cash { amount: Decimal },
        Both(Decimal, Decimal),
        None,
    }
    #[derive(Debug, Clone, PartialEq, serde::Deserialize)]
    struct Order {
        amount: Decimal,
        about: f64,
        #[serde(flatten)]
        inside: Inside,
    }
    let long = "99999999999999.99";
    let decimal = |text: &str| text.parse::<Decimal>().unwrap();
    assert_ne!(
        serde_json::from_str::<Decimal>(long).unwrap(),
        decimal(long),
        "nobody needs this any more"
    );
    let text = format!(
        r#"{{"amount": {long}, "about": {long}, "rate": -0.1234567890123456789, "more": [[1, {long}], [2, 0.5]], "kind": {{"Card": {long}}}}}"#
    );
    let order = |kind| Order {
        amount: decimal(long),
        about: 99999999999999.98,
        inside: Inside {
            rate: decimal("-0.1234567890123456789"),
            more: vec![(1, decimal(long)), (2, decimal("0.5"))],
            kind: Some(kind),
        },
    };
    let card = format!(r#""Card": {long}"#);
    let kinds = [
        (card.clone(), Kind::Card(decimal(long))),
        (
            format!(r#""Cash": {{"amount": {long}}}"#),
            Kind::Cash {
                amount: decimal(long),
            },
        ),
        (
            format!(r#""Both": [{long}, 1]"#),
            Kind::Both(decimal(long), decimal("1")),
        ),
        (r#""None": null"#.into(), Kind::None),
    ];
    for (kind, expected) in kinds {
        // What is behind `flatten` is read in another way than what is not.
        let path = file("kinds.jsonl", format!("[{{{kind}}}, {{{kind}}}]"));
        let all = rest(&json_lines::<(Kind, Option<Kind>)>(&path), None)
            .await
            .unwrap();
        let both = (expected.clone(), Some(expected.clone()));
        assert_eq!(items(&all), [Some(both)], "{kind}");

        let text = text.replace(&card, &kind);
        let path = file("amounts.jsonl", format!("{text}\n"));
        let all = rest(&json_lines::<Order>(&path), None).await.unwrap();
        assert_eq!(items(&all), [Some(order(expected.clone()))], "{text}");
        let path = file("amounts.json", format!("[{text}]"));
        let all = rest(&json_array::<Order>(&path), None).await.unwrap();
        assert_eq!(items(&all), [Some(order(expected))], "{text}");
    }

    // A number that is the same as an `f64` stays one, wherever it is, and the other values stay what they are.
    let text = r#"[0, -0.0, 1.50, 18446744073709551615, -9223372036854775808, 1e3, 0.1, null, true, "0.10000000000000001"]"#;
    let more = r#"[18446744073709551616, 0.10000000000000001, 1e-400, {"a\"1.00000000000000001": [123456789012345678.5]}]"#;
    let path = file("any.jsonl", format!("{text}\n{more}\n"));
    let all = rest(&json_lines::<Value>(&path), None).await.unwrap();
    let expected = json!([
        0,
        -0.0,
        1.5,
        u64::MAX,
        i64::MIN,
        1000.0,
        0.1,
        null,
        true,
        "0.10000000000000001"
    ]);
    assert_eq!(all[0].0, Some(expected));
    let expected = json!([
        "18446744073709551616", "0.10000000000000001", "1e-400", { "a\"1.00000000000000001": ["123456789012345678.5"] }
    ]);
    assert_eq!(all[1].0, Some(expected));
}

/// Nobody may end the whole program with a record that has too many levels.
#[tokio::test]
async fn r26_a_json_value_with_very_many_levels_is_a_bad_one() {
    for inside in ["1", "0.10000000000000001"] {
        for (levels, is_good) in [(100, true), (127, true), (129, false), (100_000, false)] {
            let text = format!("{}{inside}{}", "[".repeat(levels), "]".repeat(levels));
            let path = file("deep.jsonl", &text);
            let all = rest(&json_lines::<Value>(&path), None).await.unwrap();
            assert_eq!(
                all[0].0.is_some(),
                is_good,
                "{levels} levels around {inside}"
            );
            let path = file("deep.json", format!("[{text}, 2]"));
            let all = rest(&json_array::<Value>(&path), None).await.unwrap();
            assert_eq!(
                all[0].0.is_some(),
                is_good,
                "{levels} levels around {inside}"
            );
            assert_eq!(all[1].0, Some(json!(2)));
        }
    }
}

/// A record that never ends must not fill the memory.
#[tokio::test]
async fn r26_a_record_without_an_end_ends_the_step() {
    async fn error<S: Source>(source: S) -> String {
        up_to_error(&source, None).await.1
    }
    let path = file("endless", "packed");
    // If nobody stops, it does end at some time, and not with the memory of the computer.
    let endless =
        |begin: &'static [u8], byte| move |_| Ok(begin.chain(std::io::repeat(byte)).take(80 << 20));
    let text = error(lines(&path).unpack(endless(b"one\ntwo", b'x'))).await;
    assert!(text.contains("line 2 has more than 64 MiB"), "{text}");
    let text = error(json_lines::<Value>(&path).unpack(endless(b"1\n\"", b' '))).await;
    assert!(text.contains("line 2 has more than 64 MiB"), "{text}");
    let text = error(json_array::<Value>(&path).unpack(endless(b"[1, \"", b' '))).await;
    assert!(
        text.contains("the element 1, which begins at byte 4, has more than 64 MiB"),
        "{text}"
    );
}

/// Each part as a member of its own.
fn gzip(parts: &[&[u8]]) -> Vec<u8> {
    let member = |part: &&[u8]| {
        let mut member = flate2::write::GzEncoder::new(vec![], flate2::Compression::fast());
        member.write_all(part).unwrap();
        member.finish().unwrap()
    };
    parts.iter().flat_map(member).collect()
}

/// Cuts a text into some parts, wherever that is.
fn in_parts<'a>(mut text: &'a [u8], dice: &mut Dice) -> Vec<&'a [u8]> {
    let mut parts = vec![];
    while !text.is_empty() {
        let (part, rest) = text.split_at(1 + dice.roll(text.len()));
        parts.push(part);
        text = rest;
    }
    parts
}

/// What can be read out of a packed file is the same as from the one that was packed, for each format, with the same positions. It can
/// have several members, and nobody knows where they end.
#[tokio::test]
async fn r26_a_packed_file_has_the_records_of_its_text() {
    type Row = (i64, String);
    async fn check<S>(text: &[u8], sources: [fn(&Path) -> S; 3], dice: &mut Dice)
    where
        S: Source<Item: PartialEq + Debug>,
    {
        let [plain, gzipped, zipped] = sources;
        let path = file("plain", text);
        let expected = goes_on_after_each(&plain(path.as_ref())).await.unwrap();
        assert!(expected.len() > 3, "{expected:?}");
        let parts = in_parts(text, dice);
        let frames = parts
            .iter()
            .flat_map(|part| zstd::encode_all(*part, 1).unwrap());
        for (source, packed) in [(gzipped, gzip(&parts)), (zipped, frames.collect())] {
            let path = file("packed", packed);
            let all = goes_on_after_each(&source(path.as_ref())).await;
            assert_eq!(all.unwrap(), expected, "{parts:?}");
        }
    }
    macro_rules! each_way {
        ($path:ident => $source:expr) => {
            [
                |$path| $source,
                |$path| $source.unpack(|file| Ok(MultiGzDecoder::new(file))),
                |$path| $source.unpack(|file| Ok(zstd::Decoder::new(file)?)),
            ]
        };
    }
    let dice = &mut Dice(5);
    for _ in 0..30 {
        let text = b"\xef\xbb\xbfid,name\r\n1,\"a\nb\"\r\n\r\n# 2\r\nx,y\r\n3,c\xff\r\n4,d";
        check(
            text,
            each_way!(path => csv::<Row>(path).comment(b'#')),
            dice,
        )
        .await;
        let text = b"\xef\xbb\xbfone\r\ntwo\n\nfour\rfive";
        check(text, each_way!(path => lines(path)), dice).await;
        let text = b"1\r\n{\"a\": [2]}\n\n\"3\nnull\n\"4\"";
        check(text, each_way!(path => json_lines::<Value>(path)), dice).await;
        let text = b"\xef\xbb\xbf [1, {\"a\": [2]}, x, \"]\\\"\", 5 ] ";
        check(text, each_way!(path => json_array::<Value>(path)), dice).await;
        let text = b" 1abc\n 2 d \n\nx   \r\n 4  e\n 5\xff  ";
        check(
            text,
            each_way!(path => fixed_width::<Row>(path, [("id", 2), ("name", 3)])),
            dice,
        )
        .await;
    }
}

/// Something that stops in the middle of a packed file, such as a `GzDecoder` at the end of the first member, would lose the rest of the
/// records without a word. It is noticed however small the file is.
#[tokio::test]
async fn r26_whatever_unpacks_a_file_has_to_read_all_of_it() {
    let long = "y".repeat(100_000);
    for rest in ["c\n", &*long] {
        let parts = [&b"a\nb\n"[..], rest.as_bytes()];
        let path = file("members.gz", gzip(&parts));
        let source = lines(&path).unpack(|file| Ok(flate2::read::GzDecoder::new(file)));
        let (all, error) = up_to_error(&source, None).await;
        assert_eq!(all, [Some("a".into()), Some("b".into())]);
        assert!(
            error.contains("members.gz") && error.contains("has to read all of them"),
            "{error}"
        );

        let frames = parts
            .iter()
            .flat_map(|part| zstd::encode_all(*part, 1).unwrap());
        let path = file("frames.zst", frames.collect::<Vec<_>>());
        let source = lines(&path).unpack(|file| Ok(zstd::Decoder::new(file)?.single_frame()));
        let (all, error) = up_to_error(&source, None).await;
        assert_eq!(all, [Some("a".into()), Some("b".into())]);
        assert!(error.contains("has to read all of them"), "{error}");
    }
    // With a single member there is nothing wrong with it. What is no packed file is an error, too.
    let path = file("member.gz", gzip(&[b"a\nb"]));
    let source = lines(&path).unpack(|file| Ok(flate2::read::GzDecoder::new(file)));
    assert_eq!(rest(&source, None).await.unwrap().len(), 2);
    let path = file("plain.gz", "a\nb\n");
    let source = lines(&path).unpack(|file| Ok(MultiGzDecoder::new(file)));
    let (all, error) = up_to_error(&source, None).await;
    assert!(all.is_empty() && error.contains("plain.gz"), "{error}");
}

/// A list of files is read one after the other, also if some of them are empty. Each has its own header and its own end.
#[tokio::test]
async fn r26_several_files_are_read_one_after_the_other() {
    type Row = (i64, String);
    let texts = [
        "id,name\n1,a\n2,b\n",
        "",
        "\u{feff}id,name\n",
        "id,name\n\nx,c\n\n4,d",
        "id,name\r\n5,e\r\n",
    ];
    let paths = texts.map(|text| file("one.csv", text));
    let source = files(&paths, |path| csv::<Row>(path));
    let all = goes_on_after_each(&source).await.unwrap();
    let row = |id, name: &str| Some((id, name.to_string()));
    let expected = [row(1, "a"), row(2, "b"), None, row(4, "d"), row(5, "e")];
    assert_eq!(items(&all), expected);
    let places = all
        .iter()
        .map(|(_, at)| [&at["file"], &at["at"]["line"]].map(|n| n.as_u64().unwrap()));
    assert_eq!(
        places.collect::<Vec<_>>(),
        [[0, 2], [0, 3], [3, 3], [3, 5], [4, 2]]
    );
    // An error says in which file it is. That of a row names only the line by itself.
    let [(n, error, _)] = &errors(&source).await[..] else {
        panic!("there is one");
    };
    let path = paths[3].0.display().to_string();
    assert_eq!((*n, error.starts_with(&path)), (2, true), "{error}");

    let nothing: [&str; 0] = [];
    let source = files(nothing, |path| csv::<Row>(path));
    assert_eq!(source.describe().await.unwrap(), json!({ "files": [] }));
    assert_eq!(rest(&source, None).await.unwrap(), []);
}

/// What the files say of themselves is the description, in their order and without their names. What they have in common is one
/// setting, and for the rest there is a list.
#[tokio::test]
async fn r28_several_files_are_known_by_what_each_of_them_says() {
    let paths = ["1;a\n", "2,b\n", "1;a\n"].map(|text| file("some.csv", text));
    let of = |which: &[usize]| {
        files(which.iter().map(|n| &paths[*n]), |path| {
            let has_other = fs::read_to_string(path).unwrap().contains(';');
            let rows = csv::<(i64, String)>(path).header(false);
            rows.delimiter(if has_other { b';' } else { b',' })
        })
    };
    let describe = async |which: &[usize]| of(which).describe().await.unwrap();
    let mut expected = vec![];
    for path in &paths {
        expected.push(csv::<Value>(path).describe().await.unwrap());
    }
    assert_eq!(expected[0], expected[2]);
    assert_eq!(describe(&[0, 1, 2]).await, json!({ "files": expected }));
    assert_eq!(describe(&[2, 1, 0]).await, describe(&[0, 1, 2]).await);
    for other in [&[1, 0, 2][..], &[0, 1], &[0, 1, 2, 2]] {
        assert_ne!(describe(other).await, describe(&[0, 1, 2]).await);
    }
    let settings = of(&[0, 1, 2]).settings();
    assert_eq!(settings["delimiter"], json!([";", ",", ";"]));
    assert_eq!(settings["header"], json!(false));
    assert_eq!(of(&[0, 2]).settings()["delimiter"], json!(";"));
    assert_eq!(of(&[]).settings(), Value::Null);
}

// ----- What goes for every format -----

/// How a file is read, besides its format.
#[derive(Debug, Clone, Copy, PartialEq)]
enum How {
    Plain,
    ByTime,
    /// It was packed with gzip.
    Packed,
}

/// A format with one number in each record.
trait Format {
    type Source: Source;
    const NAME: &'static str;
    /// What stands between two records, and around all of them.
    const PARTS: [&'static str; 3];
    fn record(id: &str) -> String;
    fn source(path: &Path, how: How) -> Self::Source;
    fn id(item: <Self::Source as Source>::Item) -> Result<i64>;

    /// A file with these numbers, or with something else in their place.
    fn text<T: ToString>(ids: impl IntoIterator<Item = T>) -> String {
        let [begin, between, end] = Self::PARTS;
        let ids: Vec<_> = ids
            .into_iter()
            .map(|id| Self::record(&id.to_string()))
            .collect();
        format!("{begin}{}{end}", ids.join(between))
    }

    /// The same as it is on the disk.
    fn bytes(text: &str, how: How) -> Vec<u8> {
        match how {
            How::Packed => gzip(&[text.as_bytes()]),
            _ => text.into(),
        }
    }
}

macro_rules! in_this_way {
    ($how:expr, $source:expr) => {
        match $how {
            How::Plain => $source,
            How::ByTime => $source.by_time(),
            // It takes only a little of the file at once.
            How::Packed => $source.unpack(|file| {
                let file = BufReader::with_capacity(4_096, file);
                Ok(flate2::bufread::MultiGzDecoder::new(file))
            }),
        }
    };
}

#[derive(serde::Deserialize)]
struct Order {
    id: i64,
}

struct Rows;
impl Format for Rows {
    type Source = Csv<(i64, String)>;
    const NAME: &'static str = "csv";
    const PARTS: [&'static str; 3] = ["id,name\n", "\n", "\n"];
    fn record(id: &str) -> String {
        format!("{id},\"a\nb\"")
    }
    fn source(path: &Path, how: How) -> Self::Source {
        in_this_way!(how, csv(path))
    }
    fn id((id, _): (i64, String)) -> Result<i64> {
        Ok(id)
    }
}

struct AllLines;
impl Format for AllLines {
    type Source = Lines;
    const NAME: &'static str = "lines";
    const PARTS: [&'static str; 3] = ["", "\n", ""];
    fn record(id: &str) -> String {
        id.into()
    }
    fn source(path: &Path, how: How) -> Self::Source {
        in_this_way!(how, lines(path))
    }
    fn id(line: String) -> Result<i64> {
        Ok(line.parse()?)
    }
}

struct Objects;
impl Format for Objects {
    type Source = JsonLines<Order>;
    const NAME: &'static str = "json_lines";
    const PARTS: [&'static str; 3] = ["", "\r\n", "\r\n"];
    fn record(id: &str) -> String {
        format!("{{\"id\": {id}}}")
    }
    fn source(path: &Path, how: How) -> Self::Source {
        in_this_way!(how, json_lines(path))
    }
    fn id(order: Order) -> Result<i64> {
        Ok(order.id)
    }
}

struct Elements;
impl Format for Elements {
    type Source = JsonArray<Order>;
    const NAME: &'static str = "json_array";
    const PARTS: [&'static str; 3] = ["[", ",\n", "]\n"];
    fn record(id: &str) -> String {
        format!("{{\"id\": {id}, \"of\": [\"]\", {{}}]}}")
    }
    fn source(path: &Path, how: How) -> Self::Source {
        in_this_way!(how, json_array(path))
    }
    fn id(order: Order) -> Result<i64> {
        Ok(order.id)
    }
}

struct Columns;
impl Format for Columns {
    type Source = FixedWidth<Order>;
    const NAME: &'static str = "fixed_width";
    const PARTS: [&'static str; 3] = ["", "\n", "\n"];
    fn record(id: &str) -> String {
        format!("{id:>8}xy")
    }
    fn source(path: &Path, how: How) -> Self::Source {
        in_this_way!(how, fixed_width(path, [("id", 8), ("more", 2)]))
    }
    fn id(order: Order) -> Result<i64> {
        Ok(order.id)
    }
}

/// A list with one file.
struct OfMany;
impl Format for OfMany {
    type Source = Files<JsonLines<Order>>;
    const NAME: &'static str = "files";
    const PARTS: [&'static str; 3] = Objects::PARTS;
    fn record(id: &str) -> String {
        Objects::record(id)
    }
    fn source(path: &Path, how: How) -> Self::Source {
        files([path], |path| Objects::source(path, how))
    }
    fn id(order: Order) -> Result<i64> {
        Ok(order.id)
    }
}

/// Calls a function for each format.
macro_rules! in_each_format {
    ($check:ident($($with:expr),*)) => {
        $check::<Rows>($($with),*).await;
        $check::<AllLines>($($with),*).await;
        $check::<Objects>($($with),*).await;
        $check::<Elements>($($with),*).await;
        $check::<Columns>($($with),*).await;
        $check::<OfMany>($($with),*).await;
    };
}

async fn insert(tx: &mut SimTx, items: &[i64]) -> Result<()> {
    for n in items {
        tx.insert("rows", *n, "").await?;
    }
    Ok(())
}

/// Writes the numbers of a file, in chunks of this size. As many records as there are can be set aside.
async fn load<F: Format>(
    p: Process,
    path: &Path,
    how: How,
    chunk: usize,
) -> Result<Report<()>, Error> {
    p.job(Job::new("job", "1"), async |cx| {
        let items = cx.step("load").read(F::source(path, how));
        let items = items.chunks(chunk).max_rejects(100);
        items.map(async |item| F::id(item)).write(insert).await?;
        Ok(())
    })
    .await
}

const WAYS: [How; 3] = [How::Plain, How::ByTime, How::Packed];

/// The first start is killed in the middle. Then somebody corrects a number behind that, or in front of it, and the file keeps its size.
/// No later start goes on in that one, and the first one that has the old file again does.
#[tokio::test(start_paused = true)]
async fn r28_another_file_is_refused_in_every_format() {
    async fn check<F: Format>() {
        let ids: Vec<i64> = (10..20).collect();
        for (how, changed) in WAYS
            .into_iter()
            .flat_map(|how| [11, 18].map(|id| (how, id)))
        {
            let old = F::bytes(&F::text(&ids), how);
            let new = F::text(ids.iter().map(|id| if *id == changed { 71 } else { *id }));
            let new = F::bytes(&new, how);
            let path = file(F::NAME, &old);
            let times = [5, 3].map(|hours| SystemTime::now() - Duration::from_secs(3_600 * hours));
            let write = |bytes: &[u8], time| {
                fs::write(&path, bytes).unwrap();
                let file = fs::File::options().write(true).open(&path).unwrap();
                file.set_modified(time).unwrap();
            };
            write(&old, times[0]);
            let sim = Sim::new(1);
            let program = async |p| load::<F>(p, path.as_ref(), how, 2).await;
            let a = sim.process("a").on("commit", 2, Fault::DieAfter);
            assert!(a.start(program).await.died());
            write(&new, times[1]);
            for name in ["b", "c"] {
                let error = sim.process(name).start(program).await.error();
                assert_eq!(
                    error.kind(),
                    ErrorKind::Changed,
                    "{} {how:?}: {error:?}",
                    F::NAME
                );
                assert_eq!(sim.keys("rows"), ids[..4], "{} {how:?}", F::NAME);
            }
            write(&old, times[0]);
            sim.process("d").start(program).await.completed();
            assert_eq!(sim.keys("rows"), ids, "{} {how:?}", F::NAME);
            assert!(sim.rejects().is_empty());
        }
    }
    in_each_format!(check());
}

/// While the first records are worked on, the file gets other numbers, or loses its end, or gets another one behind it. What was saved
/// before stays, and nothing else of it is written. Of a packed file not even a byte may be unpacked together with others, because that
/// makes numbers that nobody has written. The next start says the same, and goes on once the file is the old one again.
#[tokio::test(start_paused = true)]
async fn r28_a_file_that_changes_while_it_is_read_is_noticed_in_every_format() {
    async fn check<F: Format>() {
        // More than is read at once.
        let ids: Vec<i64> = (100_000..112_000).collect();
        let text = F::text(&ids);
        let changed = ids
            .iter()
            .map(|id| if *id == 111_990 { 777_777 } else { *id });
        let changed = F::text(changed);
        let shorter = F::text(&ids[..11_000]);
        let longer = F::text(ids.iter().copied().chain([112_000]));
        let ways = [How::Plain, How::Packed].into_iter();
        for (how, new) in ways.flat_map(|how| [&changed, &shorter, &longer].map(|new| (how, new))) {
            let what = format!("{} {how:?}, {} bytes", F::NAME, new.len());
            let (old, new) = (F::bytes(&text, how), F::bytes(new, how));
            let path = file(F::NAME, &old);
            let (store, written) = (Memory::new(), RefCell::new(vec![]));
            let program = async |new: Option<&[u8]>| {
                let work = async |cx: Cx<MemoryTx>| {
                    let items = cx.step("load").read(F::source(path.as_ref(), how));
                    let items = items.chunks(700).map(async |item| {
                        let id = F::id(item)?;
                        if let (100_000, Some(new)) = (id, new) {
                            fs::write(&path, new)?;
                        }
                        Ok(id)
                    });
                    let write = async |_: &mut MemoryTx, ids: &[i64]| {
                        written.borrow_mut().extend_from_slice(ids);
                        Ok(())
                    };
                    items.write(write).await?;
                    Ok(())
                };
                Job::new("job", "1").run(&store, work).await.map(drop)
            };
            let error = program(Some(&new)).await.unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Changed, "{what}: {error:?}");
            let there = written.borrow().len();
            assert!(there >= 700 && there < ids.len(), "{what}: {there}");
            assert!(ids.starts_with(&written.borrow()), "{what}");
            let error = program(None).await.unwrap_err();
            assert_eq!(error.kind(), ErrorKind::Changed, "{what}: {error:?}");
            assert_eq!(written.borrow().len(), there, "{what}");
            fs::write(&path, &old).unwrap();
            program(None).await.unwrap();
            assert_eq!(*written.borrow(), ids, "{what}");
        }
    }
    in_each_format!(check());
}

/// Random files with bad records in them, in random chunks. Each start but the last one is killed at some commit, before or after it took
/// effect. In the end every good number is there once, and every bad record is set aside once, in their order.
#[tokio::test(start_paused = true)]
async fn r26_every_record_counts_once_however_often_the_process_is_killed() {
    async fn check<F: Format>(dice: &mut Dice) {
        let (mut good, mut bad) = (0, 0);
        for round in 0..60 {
            let count = dice.roll(30);
            let ids = (0..count).map(|n| match dice.roll(5) {
                0 => "x".to_string(),
                _ => n.to_string(),
            });
            let ids: Vec<_> = ids.collect();
            let how = WAYS[round % 3];
            let path = file(F::NAME, F::bytes(&F::text(&ids), how));
            let (sim, chunk) = (Sim::new(round as u64), 1 + dice.roll(7));
            for start in 0.. {
                let fault = dice
                    .one_of(&[Fault::DieBefore, Fault::DieAfter].each_ref())
                    .clone();
                let p = sim.process(&format!("{start}"));
                // The third commit from here on can be one that never comes.
                let left = count as u64 - sim.parts().first().map_or(0, |part| part.counts.read);
                let commits = 1 + left.div_ceil(chunk as u64) as usize;
                let p = if start < 3 && !sim.completed() && left > 0 {
                    p.on("commit", 1 + dice.roll(commits.min(3) - 1), fault)
                } else {
                    p
                };
                let end = p.start(async |p| load::<F>(p, path.as_ref(), how, chunk).await);
                if !end.await.died() {
                    break;
                }
            }
            let what = format!("{} {how:?} {ids:?} in chunks of {chunk}", F::NAME);
            assert!(sim.completed(), "{what}");
            let numbers = ids.iter().filter_map(|id| id.parse().ok());
            assert_eq!(sim.keys("rows"), numbers.collect::<Vec<i64>>(), "{what}");
            assert!(sim.rows("rows").iter().all(|row| row.writes == 1), "{what}");
            let counts = sim.parts()[0].counts;
            let wrong = ids.iter().filter(|id| *id == "x").count();
            assert_eq!(counts.read, count as u64, "{what}");
            assert_eq!(sim.rejects().len(), wrong, "{what}");
            good += count - wrong;
            bad += wrong;
        }
        assert!(good > 300 && bad > 80, "{}: {good} {bad}", F::NAME);
    }
    let dice = &mut Dice(6);
    in_each_format!(check(dice));
}

/// A file that is not there, one that is no file, and one that can be read only once. A pipe is not opened, because that waits until
/// somebody writes to it.
#[test]
fn r28_what_is_no_file_is_refused_in_every_format() {
    async fn check<F: Format>(path: &Path, what: &str) {
        let source = F::source(path, How::Plain);
        let opened = source.open(None).await.map(drop);
        for error in [source.describe().await.map(drop), opened] {
            // A list of files opens them only once it reads.
            let Err(error) = error else {
                assert_eq!(F::NAME, "files");
                continue;
            };
            let text = format!("{error:?}");
            let name = path.display().to_string();
            assert!(
                text.contains(what) && text.contains(&name),
                "{}: {text}",
                F::NAME
            );
        }
    }
    let folder = Path::new(env!("CARGO_TARGET_TMPDIR"));
    let pipe = folder.join("files-pipe");
    let _ = fs::remove_file(&pipe);
    #[cfg(unix)]
    assert!(
        Command::new("mkfifo")
            .arg(&pipe)
            .status()
            .unwrap()
            .success()
    );
    let (tell, told) = mpsc::channel();
    let paths = [folder.join("files-missing"), folder.into(), pipe.clone()];
    thread::spawn(move || {
        let mut runtime = tokio::runtime::Builder::new_current_thread();
        runtime.build().unwrap().block_on(async {
            let [missing, folder, pipe] = paths;
            in_each_format!(check(&missing, "cannot open"));
            in_each_format!(check(&folder, "write the input to a file"));
            if cfg!(unix) {
                in_each_format!(check(&pipe, "write the input to a file"));
            }
        });
        tell.send(()).unwrap();
    });
    let end = told.recv_timeout(Duration::from_secs(60));
    // `tools/sabotage.py` copies the folder it is in, and nobody can copy a pipe.
    let _ = fs::remove_file(&pipe);
    end.expect("it has failed, or it waits for ever");
}

/// What comes before such an error is written, however large the chunks are, and nothing is set aside for it. Every start ends like this.
#[tokio::test(start_paused = true)]
async fn r26_the_elements_before_a_broken_end_of_an_array_are_written() {
    for (text, count, what) in [
        // The last one could go on behind this, such as a number that has lost a digit.
        ("", 6, "was it cut off?"),
        (",", 7, "was it cut off?"),
        (
            ", {\"id\": 9, \"of",
            7,
            "the element 7, which begins at byte ",
        ),
        (", {\"id\": [9}]", 7, "closed by one of another kind"),
        ("][", 7, "something comes behind the end of the array"),
    ] {
        for chunk in [1, 3, 100] {
            let whole = Elements::text(0..7);
            let text = whole.trim_end_matches("]\n").to_string() + text;
            let path = file("end.json", text);
            let sim = Sim::new(1);
            for name in ["a", "b", "c"] {
                let p = sim.process(name);
                let program = async |p| load::<Elements>(p, path.as_ref(), How::Plain, chunk).await;
                let error = p.start(program).await.error();
                assert_eq!(error.kind(), ErrorKind::Function, "{error:?}");
                let error = format!("{error:?}").to_lowercase();
                assert!(error.contains(what), "{error}");
                let ids: Vec<i64> = (0..count).collect();
                assert_eq!(sim.keys("rows"), ids, "{error}");
            }
            assert!(sim.rejects().is_empty());
        }
    }
}

/// Everything before the position is made unreadable, except for the names of the columns. Nobody notices that who goes on behind it, so
/// it takes no longer in a file of many gigabytes.
#[tokio::test]
async fn r26_whoever_goes_on_does_not_read_what_comes_before() {
    async fn check<F: Format>() {
        let ids: Vec<i64> = (100_000..120_000).collect();
        let mut text = F::text(&ids).into_bytes();
        let path = file(F::NAME, &text);
        let mut reader = F::source(path.as_ref(), How::Plain)
            .open(None)
            .await
            .unwrap();
        for _ in &ids[..15_000] {
            drop(reader.next().await.unwrap().unwrap());
        }
        let (_, at) = reader.next().await.unwrap().unwrap();
        let begin = F::PARTS[0].len();
        text[begin..100_000].fill(0);
        fs::write(&path, text).unwrap();
        let mut reader = F::source(path.as_ref(), How::Plain)
            .open(Some(at))
            .await
            .unwrap();
        for id in &ids[15_001..] {
            let (item, _) = reader.next().await.unwrap().unwrap();
            assert_eq!(F::id(item.unwrap()).unwrap(), *id);
        }
        assert!(reader.next().await.unwrap().is_none());
    }
    in_each_format!(check());
}

/// An empty file has no records, in every format that can be cut off without being noticed. An array needs its brackets.
#[tokio::test(start_paused = true)]
async fn r26_an_empty_file_has_no_records() {
    async fn check<F: Format>() {
        for text in ["", "\u{feff}"] {
            for how in WAYS {
                let path = file(F::NAME, F::bytes(text, how));
                let sim = Sim::new(1);
                for name in ["a", "b"] {
                    let p = sim.process(name);
                    let end = p
                        .start(async |p| load::<F>(p, path.as_ref(), how, 2).await)
                        .await;
                    if F::NAME == "json_array" {
                        let error = end.error();
                        assert_eq!(error.kind(), ErrorKind::Function, "{error:?}");
                        assert!(format!("{error:?}").contains("no JSON array"), "{error:?}");
                    } else {
                        end.completed();
                    }
                }
                assert!(sim.keys("rows").is_empty() && sim.rejects().is_empty());
            }
        }
        let path = file(F::NAME, F::text([0; 0]));
        let sim = Sim::new(1);
        let p = sim.process("a");
        p.start(async |p| load::<F>(p, path.as_ref(), How::Plain, 2).await)
            .await
            .completed();
        assert!(sim.keys("rows").is_empty());
    }
    in_each_format!(check());
}

// ----- Packed files and tries -----

/// Counts what goes through it.
struct Counts<R> {
    of: R,
    bytes: Arc<AtomicU64>,
}

impl<R: Read> Read for Counts<R> {
    fn read(&mut self, into: &mut [u8]) -> std::io::Result<usize> {
        let size = self.of.read(into)?;
        self.bytes.fetch_add(size as u64, Relaxed);
        Ok(size)
    }
}

/// After an error that passes, the engine opens the source once more behind the last item that is ready, while the first reader waits to
/// go on. Nobody can jump in a packed file, so this must not begin at its top each time.
#[tokio::test]
async fn r19_another_try_does_not_unpack_the_file_from_its_beginning() {
    async fn check<F: Format>(unpack: impl Fn(&Path, Arc<AtomicU64>) -> F::Source) {
        let ids: Vec<i64> = (100_000..300_000).collect();
        let text = F::text(&ids);
        let path = file(F::NAME, F::bytes(&text, How::Packed));
        let bytes = Arc::default();
        let source = unpack(path.as_ref(), Arc::clone(&bytes));
        let mut first = source.open(None).await.unwrap();
        let mut read = vec![];
        let mut last = None;
        for (n, id) in ids.iter().enumerate() {
            let (item, at) = first.next().await.unwrap().unwrap();
            assert_eq!(F::id(item.unwrap()).unwrap(), *id);
            match n % 1_000 {
                // So many records back is the last one that was saved.
                0 => {
                    let at = json!(at);
                    first
                        .saved(&serde_json::from_value(at.clone()).unwrap())
                        .await
                        .unwrap();
                    last = Some(at);
                }
                // One that failed, in every tenth chunk.
                999 if n % 10_000 == 9_999 => {
                    let after = serde_json::from_value(last.take().unwrap()).unwrap();
                    let mut again = source.open(Some(after)).await.unwrap();
                    for id in &ids[n - 998..=n] {
                        let (item, _) = again.next().await.unwrap().unwrap();
                        assert_eq!(F::id(item.unwrap()).unwrap(), *id);
                        read.push(*id);
                    }
                }
                _ => {}
            }
        }
        assert!(first.next().await.unwrap().is_none());
        assert_eq!(read.len(), 20 * 999);
        let times = bytes.load(Relaxed) as f64 / text.len() as f64;
        // Each of the twenty others has only looked at the top, where the names of the columns are.
        assert!(
            (1.0..2.0).contains(&times),
            "{}: {times:.2} times the text",
            F::NAME
        );
    }
    macro_rules! counted {
        ($path:ident => $source:expr) => {
            |$path, bytes| {
                $source.unpack(move |file| {
                    let (of, bytes) = (MultiGzDecoder::new(file), Arc::clone(&bytes));
                    Ok(Counts { of, bytes })
                })
            }
        };
    }
    check::<Rows>(counted!(path => csv(path))).await;
    check::<AllLines>(counted!(path => lines(path))).await;
    check::<Objects>(counted!(path => json_lines(path))).await;
    check::<Elements>(counted!(path => json_array(path))).await;
    check::<Columns>(counted!(path => fixed_width(path, [("id", 8), ("more", 2)]))).await;
    check::<OfMany>(|path, bytes| files([path], counted_lines(bytes))).await;
}

fn counted_lines(bytes: Arc<AtomicU64>) -> impl Fn(&Path) -> JsonLines<Order> {
    move |path| {
        let bytes = Arc::clone(&bytes);
        json_lines(path).unpack(move |file| {
            let (of, bytes) = (MultiGzDecoder::new(file), Arc::clone(&bytes));
            Ok(Counts { of, bytes })
        })
    }
}

// ----- Pieces -----

/// A source whose file can be cut into pieces.
macro_rules! pieces {
    ($source:expr, $pieces:expr) => {{
        let source = $source;
        let pieces = source.pieces($pieces).await.unwrap();
        // A part gets its piece through a text.
        let pieces = pieces.iter().map(|piece| {
            let text = serde_json::to_string(piece).unwrap();
            source.piece(&serde_json::from_str(&text).unwrap())
        });
        pieces.collect::<Vec<_>>()
    }};
}

/// Checks that the pieces have the records of the whole file, with the same positions, and that reading goes on inside of each. Returns how
/// many records there are.
async fn fits<S>(whole: &S, pieces: &[S], text: &[u8]) -> usize
where
    S: Source<Item: PartialEq + Debug>,
{
    let text = String::from_utf8_lossy(text);
    let whole = rest(whole, None).await.unwrap();
    let mut all = vec![];
    for (n, piece) in pieces.iter().enumerate() {
        let records = goes_on_after_each(piece).await.unwrap();
        assert!(
            !records.is_empty() || pieces.len() == 1,
            "nothing is in the piece {n} of {text:?}"
        );
        all.extend(records);
    }
    assert_eq!(all, whole, "{} pieces of {text:?}", pieces.len());
    all.len()
}

/// A line end in quotes, a quote where there should be none, comments and empty lines: nobody can guess where a row begins, and nobody has
/// to.
#[tokio::test]
async fn r26_the_pieces_of_a_file_have_all_of_its_records() {
    const FIELDS: [&str; 10] = [
        "\"a\nb\"",
        "\"x,\"\"y\"\"\"",
        "\"\r\n\"",
        "\u{fc}",
        "",
        "5\" pipe",
        "\"\"",
        "\"\n\n\n\"",
        "plain",
        "#",
    ];
    type Fields = Vec<String>;
    let (mut dice, mut files, mut found) = (Dice(7), 0, [0; 4]);
    let (mut refused, mut broken) = (0, 0);
    for _ in 0..500 {
        let end = dice.one_of(&["\n", "\r\n"]);
        let mut text = dice.one_of(&["", "\u{feff}"]).to_string() + "a,b,c" + end;
        for _ in 0..dice.roll(40) {
            let row = [0; 3].map(|_| dice.one_of(&FIELDS));
            text += &row.join(",");
            text += if dice.roll(15) == 0 { ",too many" } else { "" };
            text += if dice.roll(30) > 0 { end } else { "" };
            text += if dice.roll(8) == 0 { end } else { "" };
            text += if dice.roll(25) == 0 {
                "# a \"comment\n"
            } else {
                ""
            };
        }
        text += if dice.roll(4) == 0 { "\"open,b,c" } else { "" };
        let path = file("pieces.csv", &text);
        let pieces = 1 + dice.roll(9);
        let source = csv::<Fields>(&path).comment(b'#').header(dice.roll(2) == 0);
        // A quote that is never closed ends the split, or else the last piece, as it ends the whole file.
        let whole = up_to_error(&source, None).await;
        match source.pieces(pieces).await {
            _ if whole.1.is_empty() => {
                files += 1;
                found[0] += fits(&source, &pieces!(source.clone(), pieces), text.as_bytes()).await;
            }
            Err(error) => {
                let error = format!("{error:?}");
                assert!(error.contains("never closed"), "{error} {text:?}");
                refused += 1;
            }
            Ok(pieces) => {
                let (mut all, mut errors) = (vec![], vec![]);
                for piece in &pieces {
                    let (records, error) = up_to_error(&source.piece(piece), None).await;
                    all.extend(records);
                    errors.push(error);
                }
                let error = errors.pop().unwrap();
                assert!(errors.iter().all(String::is_empty), "{errors:?} {text:?}");
                assert_eq!((all, error), whole, "{text:?}");
                broken += 1;
            }
        }

        let text = text.replace('\u{fc}', "\r");
        let path = file("pieces.txt", &text);
        let source = lines(&path).skip_lines(1);
        found[1] += fits(&source, &pieces!(source.clone(), pieces), text.as_bytes()).await;
        let source = json_lines::<Value>(&path);
        found[2] += fits(&source, &pieces!(source.clone(), pieces), text.as_bytes()).await;
        let source = fixed_width::<Fields>(&path, [("a", 2), ("b", 3)]);
        found[3] += fits(&source, &pieces!(source.clone(), pieces), text.as_bytes()).await;
    }
    assert!(
        files > 300 && refused > 5 && broken > 50 && found.iter().all(|found| *found > 5_000),
        "{files} {refused} {broken} {found:?}"
    );
}

/// There is one at least, and no other one without a record. They have about the same size.
#[tokio::test]
async fn r26_a_file_has_no_more_pieces_than_records() {
    let empty = file("pieces.csv", "");
    let header = file("pieces.csv", "id,name\n");
    // Blank lines are no records, also behind the last one.
    let three = file("pieces.csv", "id,name\n\n1,a\n\n\n2,b\n3,c\n\n\n\n\n\n");
    let many = file(
        "pieces.csv",
        format!("id,name\n{}", "12345,abcde\n".repeat(1_000)),
    );
    for (path, pieces, expected) in [
        (&empty, 8, vec![0]),
        (&header, 8, vec![0]),
        (&three, 1, vec![3]),
        (&three, 8, vec![1, 1, 1]),
        (&many, 8, vec![125; 8]),
        (&many, 3, vec![333, 333, 334]),
    ] {
        let mut sizes: Vec<usize> = vec![];
        for piece in pieces!(csv::<(i64, String)>(path), pieces) {
            sizes.push(rest(&piece, None).await.unwrap().len());
        }
        let is_near = |(size, expected): (&usize, &usize)| size.abs_diff(*expected) <= 1;
        assert!(sizes.iter().zip(&expected).all(is_near), "{sizes:?}");
        assert_eq!(
            (sizes.len(), sizes.iter().sum::<usize>()),
            (expected.len(), expected.iter().sum())
        );
    }
    // One record that is longer than all the others together.
    let text = format!("1\n{}\n{}", "x".repeat(10_000), "2\n".repeat(100));
    let path = file("pieces.txt", text);
    let pieces = pieces!(lines(&path), 4);
    let mut sizes = vec![];
    for piece in &pieces {
        sizes.push(rest(piece, None).await.unwrap().len());
    }
    assert_eq!(sizes, [2, 33, 34, 33]);
}

/// The step `load` with a part for each piece. Writes the numbers of the rows.
async fn load_pieces(
    p: Process,
    source: &Csv<(i64, String)>,
    chunk: usize,
) -> Result<Report<()>, Error> {
    p.job(Job::new("job", "1"), async |cx| {
        let parts = cx.step("load").parts(async || {
            p.point("split").await?;
            source.pieces(3).await
        });
        let each = parts.each(2, async |part, piece| {
            let items = part
                .read(source.piece(&piece))
                .chunks(chunk)
                .max_rejects(100);
            items.map(async |(id, _)| Ok(id)).write(insert).await?;
            Ok(())
        });
        each.await?;
        Ok(())
    })
    .await
}

/// With two processes that share the pieces, and a fault at every point.
#[test]
fn r26_every_record_of_a_file_in_pieces_counts_once_whatever_happens() {
    let path = file(
        "explored.csv",
        "id,name\n1,a\n2,\"b\n\nb\"\nx,c\n4,d\n5\" ,\n6,\"f\"\n7,g\n\n8,h\n9,i",
    );
    let program = async |p: Process| load_pieces(p, &csv(&path), 2).await;
    let check = |sim: &Sim, _: &Case| {
        let mut rows = sim.keys("rows");
        rows.sort();
        assert_eq!(rows, [1, 2, 4, 6, 7, 8, 9]);
        let bad = sim
            .rejects()
            .into_iter()
            .map(|one| one.position["line"].as_u64().unwrap());
        let mut bad: Vec<_> = bad.collect();
        bad.sort();
        assert_eq!(bad, [6, 8]);
        assert_eq!(sim.parts().len(), 3);
    };
    for (processes, pairs) in [(1, 300), (2, 100)] {
        Explorer::new(program, check)
            .processes(processes)
            .pairs(pairs)
            .run();
    }
}

/// The split is stored in the first start, and the process dies before the second piece is read. Then somebody brings another file, or the
/// program reads it in another way. Nothing of it is written, however often the job is started, also by two processes at once. With the
/// old file the run goes on.
#[tokio::test(start_paused = true)]
async fn r28_a_piece_belongs_to_the_file_out_of_which_it_was_cut() {
    type Set = fn(Csv<(i64, String)>) -> Csv<(i64, String)>;
    const OLD: &str = "id,name\n1,a\n2,b\n3,c\n4,d\n5,e\n6,f\n";
    const AS_IT_WAS: Set = |rows| rows;
    let cases: [(&str, Set, &str); 5] = [
        // The same size, and one row less at the top.
        (
            "id,name\n2,x\n3,y\n4,z\n5,q\n6,r\n7,s\n",
            AS_IT_WAS,
            "when it was",
        ),
        ("id,name\n1,a\n", AS_IT_WAS, "when it was"),
        (OLD, |rows| rows.by_time(), "when it was"),
        (
            OLD,
            |rows| rows.quotes(false),
            "`quotes` was true and is false now",
        ),
        (
            OLD,
            |rows| rows.delimiter(b';').trim(),
            "`delimiter` was \",\" and is \";\" now",
        ),
    ];
    for (new, set, what) in cases {
        let path = file("replaced.csv", OLD);
        let sim = Sim::new(1);
        // The first piece is done by then.
        let a = sim.process("a").on("take", 4, Fault::DieBefore);
        assert!(
            a.start(async |p| load_pieces(p, &csv(&path), 1).await)
                .await
                .died()
        );
        let there = sim.keys("rows");
        assert!(!there.is_empty() && there.len() < 6, "{there:?}");
        fs::write(&path, new).unwrap();
        for names in [["b", "c"], ["d", "e"]] {
            let starts = names.map(|name| sim.process(name));
            let [one, other] = starts
                .each_ref()
                .map(|p| p.start(async |p| load_pieces(p, &set(csv(&path)), 1).await));
            for end in <[_; 2]>::from(tokio::join!(one, other)) {
                let error = end.error();
                assert_eq!(error.kind(), ErrorKind::Changed, "{error:?}");
                let text = format!("{error:?}");
                for part in ["replaced.csv was cut into pieces", what, "give the run up"] {
                    assert!(text.contains(part), "{text}");
                }
            }
            assert_eq!(sim.keys("rows"), there, "{what}");
        }
        fs::write(&path, OLD).unwrap();
        let f = sim.process("f");
        f.start(async |p| load_pieces(p, &csv(&path), 1).await)
            .await
            .completed();
        let mut rows = sim.keys("rows");
        rows.sort();
        assert_eq!(rows, [1, 2, 3, 4, 5, 6]);
    }
}

/// Eight parts can begin to read their pieces at the same moment. The file is read once then to know its content, and not eight times.
/// Whoever reads it on his own finds out here that its beginning has changed meanwhile, and the other one has not.
#[tokio::test]
async fn r28_the_parts_that_read_a_file_read_it_once_to_know_it() {
    let time = SystemTime::now() - Duration::from_secs(3_600);
    let text = "1,a\n".repeat(1 << 20);
    let path = file("once.csv", &text);
    let write = |text: &str| {
        fs::write(&path, text).unwrap();
        let file = fs::File::options().write(true).open(&path).unwrap();
        file.set_modified(time).unwrap();
    };
    write(&text);
    let source = csv::<(i64, String)>(&path);
    let other = source.clone();
    let (mut first, mut second) = (pin!(source.describe()), pin!(other.describe()));
    // The first megabyte was read by then.
    assert!(poll!(first.as_mut()).is_pending());
    write(&text.replacen("1,a", "2,b", 1));
    assert!(poll!(second.as_mut()).is_pending());
    let (first, second) = tokio::join!(first, second);
    assert_eq!(first.unwrap(), second.unwrap());
}

/// If the file is replaced while somebody looks for the places at which to cut it, no split is stored that nobody can use. The next
/// start makes one for the new file.
#[tokio::test]
async fn r28_a_file_that_changes_while_it_is_cut_is_not_split() {
    thread_local! {
        static PATH: RefCell<Option<PathBuf>> = const { RefCell::new(None) };
    }
    /// The header is decoded just after the file was described.
    fn replaces(bytes: &[u8]) -> Result<String> {
        if let Some(path) = PATH.take() {
            fs::write(path, "id,name\n1,x\n2,y\n")?;
        }
        Ok(String::from_utf8(bytes.to_vec())?)
    }
    let path = file("cut.csv", "id,name\n1,a\n2,b\n");
    let source = csv::<(i64, String)>(&path).decode(replaces);
    PATH.set(Some(path.0.clone()));
    let error = source.pieces(2).await.unwrap_err();
    let error = error.downcast::<Error>().unwrap();
    assert_eq!(error.kind(), ErrorKind::Changed);
    assert!(
        error.to_string().contains("has changed while it was cut"),
        "{error}"
    );
    assert_eq!(source.pieces(2).await.unwrap().len(), 2);
}

/// One that would do nothing, or that cannot be followed.
#[tokio::test(start_paused = true)]
async fn r30_a_setting_of_a_format_that_cannot_be_followed_is_refused() {
    async fn refused<S: Source>(source: S, what: &str) {
        let program = async |p: Process| {
            let work = async |cx: Cx<SimTx>| {
                let items = cx.step("load").read(source);
                Ok(items.write(async |_, _| Ok(())).await?)
            };
            p.job(Job::new("job", "1"), work).await
        };
        let error = Sim::new(1).process("a").start(program).await.error();
        assert_eq!(error.kind(), ErrorKind::Misuse, "{error:?}");
        assert!(format!("{error:?}").contains(what), "{error:?}");
    }
    async fn misused<T: Debug>(pieces: impl Future<Output = Result<T>>, what: &str) {
        let error = pieces.await.unwrap_err();
        let error = error.downcast::<Error>().unwrap();
        assert_eq!(error.kind(), ErrorKind::Misuse);
        assert!(error.to_string().contains(what), "{error}");
    }
    type Row = (i64, String);
    let path = file("refused.txt", "1 a\n");
    let nothing: [(&str, usize); 0] = [];
    refused(
        fixed_width::<Row>(&path, nothing),
        "`fixed_width` has no columns",
    )
    .await;
    let columns = [("id", 2), ("name", 0)];
    refused(
        fixed_width::<Row>(&path, columns),
        "the column `name` is 0 bytes wide",
    )
    .await;
    misused(fixed_width::<Row>(&path, columns).pieces(2), "0 bytes wide").await;

    misused(lines(&path).pieces(0), "`pieces(0)`").await;
    misused(csv::<Row>(&path).pieces(0), "`pieces(0)`").await;
    let packed = lines(&path).unpack(Ok);
    misused(packed.pieces(2), "`unpack` cannot be read in `pieces`").await;
    let piece = lines(&path).pieces(1).await.unwrap().remove(0);
    refused(packed.piece(&piece), "`unpack` cannot be read in `pieces`").await;
    misused(
        lines(&path).piece(&piece).pieces(2),
        "cannot be cut into `pieces` again",
    )
    .await;
}

/// A packed file that was cut off ends with an error that looks like a lost connection. But it will be no longer in two minutes. What can be
/// unpacked of it is written, and every start says the same.
#[tokio::test(start_paused = true)]
async fn r19_a_packed_file_that_was_cut_off_is_not_tried_again() {
    async fn check<F: Format>() {
        let ids: Vec<i64> = (0..1_000).collect();
        let (first, last) = F::text(&ids)
            .into_bytes()
            .split_at_checked(3_000)
            .map_or_else(
                || unreachable!("it is longer"),
                |(first, last)| (first.to_vec(), last.to_vec()),
            );
        let whole = gzip(&[&first, &last]);
        let path = file(F::NAME, &whole[..whole.len() - 5]);
        let sim = Sim::new(1);
        let mut there = None;
        for name in ["a", "b"] {
            let p = sim.process(name);
            let program = async |p| load::<F>(p, path.as_ref(), How::Packed, 10).await;
            let error = p.start(program).await.error();
            let text = format!("{error:?}");
            assert_eq!(error.kind(), ErrorKind::Function, "{}: {text}", F::NAME);
            assert!(
                text.contains("Was it cut off?") && text.contains(F::NAME),
                "{text}"
            );
            let rows = sim.keys("rows");
            assert!(
                ids.starts_with(&rows) && rows.len() > 50,
                "{} rows",
                rows.len()
            );
            assert_eq!(there.get_or_insert(rows.clone()), &rows);
        }
        assert!(
            sim.elapsed() < Duration::from_secs(60),
            "{:?}",
            sim.elapsed()
        );
    }
    in_each_format!(check());
}

/// What unpacks a file can fail because of something that passes, such as a disk in the network. Then it is unpacked once more, and no
/// record is lost or read twice.
#[tokio::test(start_paused = true)]
async fn r19_a_passing_error_while_a_file_is_unpacked_is_tried_again() {
    /// Is away for a moment after so many bytes, and then after so many more.
    struct Away<R>(R, Arc<Mutex<Vec<usize>>>);
    impl<R: Read> Read for Away<R> {
        fn read(&mut self, into: &mut [u8]) -> std::io::Result<usize> {
            let mut left = self.1.lock().unwrap();
            let Some(next) = left.last_mut() else {
                return self.0.read(into);
            };
            let most = into.len().min(100);
            let size = self.0.read(&mut into[..most])?;
            match next.checked_sub(size) {
                Some(after) => *next = after,
                None => {
                    left.pop();
                    return Err(std::io::ErrorKind::TimedOut.into());
                }
            }
            Ok(size)
        }
    }
    let ids: Vec<i64> = (100_000..103_000).collect();
    let text = AllLines::text(&ids);
    let path = file("away.gz", gzip(&[text.as_bytes()]));
    let sim = Sim::new(1);
    // The last one is the first. The others come while the lines are passed over that were read before, or soon after them.
    let left = Arc::new(Mutex::new(vec![20_000, 16_000, 5_000, 15_000]));
    let program = async |p: Process| {
        p.job(Job::new("job", "1"), async |cx| {
            let source = lines(&path).unpack({
                let left = Arc::clone(&left);
                move |file| Ok(Away(MultiGzDecoder::new(file), Arc::clone(&left)))
            });
            let items = cx.step("load").read(source).chunks(100);
            items
                .map(async |line| Ok(line.parse()?))
                .write(insert)
                .await?;
            Ok(())
        })
        .await
    };
    sim.process("a").start(program).await.completed();
    assert_eq!(sim.keys("rows"), ids);
    assert!(left.lock().unwrap().is_empty());
}

/// The reader that has failed can still be there when another one begins. Nobody can go on with what it has unpacked, not even up to
/// where it came.
#[tokio::test]
async fn r19_nobody_goes_on_with_what_could_not_be_unpacked() {
    /// Fails once after so many bytes.
    struct Fails<R>(R, Arc<AtomicU64>);
    impl<R: Read> Read for Fails<R> {
        fn read(&mut self, into: &mut [u8]) -> std::io::Result<usize> {
            let size = self.0.read(into)?;
            let before = self.1.fetch_add(size as u64, Relaxed);
            match before < 300_000 && before + size as u64 >= 300_000 {
                true => Err(std::io::ErrorKind::TimedOut.into()),
                false => Ok(size),
            }
        }
    }
    let ids: Vec<i64> = (100_000..200_000).collect();
    let path = file("fails.gz", gzip(&[AllLines::text(&ids).as_bytes()]));
    let seen = Arc::default();
    let source =
        lines(&path).unpack(move |file| Ok(Fails(MultiGzDecoder::new(file), Arc::clone(&seen))));
    let mut first = source.open(None).await.unwrap();
    let (mut read, mut last) = (vec![], None);
    let error = loop {
        match first.next().await {
            Ok(Some((line, at))) => {
                read.push(line.unwrap().parse::<i64>().unwrap());
                last = Some(at);
            }
            Ok(None) => panic!("it has not failed"),
            Err(error) => break format!("{error:?}"),
        }
    };
    assert!(error.contains("timed out") && read.len() > 1_000, "{error}");
    assert!(first.next().await.is_err());
    let mut again = source.open(last).await.unwrap();
    while let Some((line, _)) = again.next().await.unwrap() {
        read.push(line.unwrap().parse().unwrap());
    }
    assert!(read == ids, "{} lines", read.len());
    drop(first);
}

/// The text in front of what is saved is let go of. A reader that is still there, for whatever reason, gets it all the same.
#[tokio::test]
async fn r26_a_reader_that_was_left_behind_reads_on() {
    let ids: Vec<i64> = (100_000..130_000).collect();
    let path = file("behind.gz", gzip(&[AllLines::text(&ids).as_bytes()]));
    let source = lines(&path).unpack(|file| Ok(MultiGzDecoder::new(file)));
    let mut first = source.open(None).await.unwrap();
    let mut last = None;
    for id in &ids[..1_000] {
        let (line, at) = first.next().await.unwrap().unwrap();
        assert_eq!(line.unwrap(), id.to_string());
        last = Some(at);
    }
    let mut behind = source.open(last).await.unwrap();
    for id in &ids[1_000..25_000] {
        let (line, at) = first.next().await.unwrap().unwrap();
        assert_eq!(line.unwrap(), id.to_string());
        first.saved(&at).await.unwrap();
    }
    for id in &ids[1_000..] {
        let (line, _) = behind.next().await.unwrap().unwrap();
        assert_eq!(line.unwrap(), id.to_string());
    }
    assert!(behind.next().await.unwrap().is_none());
    for id in &ids[25_000..] {
        let (line, _) = first.next().await.unwrap().unwrap();
        assert_eq!(line.unwrap(), id.to_string());
    }
}

/// The table has the text that the file has for a record that cannot be read, also if it is one of several files. For a record that a
/// function of the job does not want it has what the job makes of it.
#[tokio::test(start_paused = true)]
async fn r21_the_text_of_a_bad_record_is_kept_as_the_file_has_it() {
    type Row = (i64, String);
    async fn kept<S: Source<Item = Row>>(source: S) -> Vec<String> {
        let sim = Sim::new(1);
        let work = async |p: Process| {
            p.job(Job::new("job", "1"), async |cx: Cx<SimTx>| {
                let rows = cx.step("load").read(source).max_rejects(9);
                let rows = rows
                    .keep_rejected(as_json)
                    .map(async |row: Row| match row.0 {
                        1 => Err("not this one".into()),
                        id => Ok(id),
                    });
                Ok(rows.write(insert).await.map(drop)?)
            })
            .await
        };
        sim.process("a").start(work).await.completed();
        let texts = sim.rejects().into_iter().map(|one| one.item);
        texts.map(|text| text.expect("it is kept")).collect()
    }
    let paths = ["id,name\n1,a\nx,\"b\nc\"\n", "id,name\n2,b\n3\n"];
    let paths = paths.map(|text| file("kept.csv", text));
    let both = [r#"[1,"a"]"#, "x,\"b\nc\"", "3"];
    assert_eq!(kept(csv::<Row>(&paths[0])).await, both[..2]);
    assert_eq!(
        kept(csv::<Row>(&paths[1]).unpack(drops(1))).await,
        both[2..]
    );
    assert_eq!(kept(files(&paths, |path| csv::<Row>(path))).await, both);
    let path = file("kept.json", "[1,\"a\"]\n{\"id\": \n[2,\"b\"]\n");
    let both = [r#"[1,"a"]"#, r#"{"id": "#];
    assert_eq!(kept(json_lines::<Row>(&path)).await, both);
    assert_eq!(
        kept(files([&path], |path| json_lines::<Row>(path))).await,
        both
    );
}

/// Three files in one step. The kills and all other faults come anywhere, also where one file ends and the next one begins.
#[test]
fn r26_several_files_are_read_once_each_whatever_happens() {
    let paths = ["1\n2\n3\n", "", "4\nx\n5", "6\n"].map(|text| file("explored.txt", text));
    let program = async |p: Process| {
        p.job(Job::new("job", "1"), async |cx| {
            let items = cx.step("load").read(files(&paths, |path| lines(path)));
            let items = items
                .chunks(2)
                .max_rejects(1)
                .map(async |line| Ok(line.parse::<i64>()?));
            let write = async |tx: &mut SimTx, ids: &[i64]| {
                insert(tx, ids).await?;
                p.point("written").await
            };
            items.write(write).await?;
            Ok(())
        })
        .await
    };
    let check = |sim: &Sim, _: &Case| {
        assert_eq!(sim.keys("rows"), [1, 2, 3, 4, 5, 6]);
        let [bad] = &sim.rejects()[..] else {
            panic!("there is one");
        };
        assert_eq!(
            bad.position,
            json!({ "file": 2, "at": { "line": 2, "next": { "byte": 4, "line": 3 } } })
        );
    };
    Explorer::new(program, check).pairs(300).run();
}

/// The first of two files loses its end while it is read. Its reader says that there is no more. The second file must not be read then,
/// although it is as it was.
#[tokio::test(start_paused = true)]
async fn r28_nothing_is_read_behind_a_file_that_has_changed() {
    let ids: Vec<i64> = (100_000..120_000).collect();
    let long = AllLines::text(&ids);
    // The second one has more than one chunk, or nobody would see that it was read.
    let more: Vec<i64> = (1..=25).collect();
    let paths = [
        file("first.txt", &long),
        file("second.txt", AllLines::text(&more)),
    ];
    let (store, written) = (Memory::new(), RefCell::new(vec![]));
    let program = async |changes: bool| {
        let work = async |cx: Cx<MemoryTx>| {
            let items = cx.step("load").read(files(&paths, |path| lines(path)));
            let items = items.chunks(10).map(async |line| {
                if changes && line == "100000" {
                    fs::write(&paths[0], &long[..100_000])?;
                }
                Ok(line.parse()?)
            });
            let write = async |_: &mut MemoryTx, ids: &[i64]| {
                written.borrow_mut().extend_from_slice(ids);
                Ok(())
            };
            Ok(items.write(write).await?)
        };
        Job::new("job", "1").run(&store, work).await.map(drop)
    };
    for changes in [true, false] {
        let error = program(changes).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Changed, "{error:?}");
        assert!(
            ids.starts_with(&written.borrow()),
            "{:?}",
            written.borrow().last()
        );
    }
    fs::write(&paths[0], &long).unwrap();
    program(false).await.unwrap();
    assert_eq!(*written.borrow(), [ids, more].concat());
}

// ----- The columns of csv -----

/// A start says once which columns and fields do not go together, however many parts read the file, and however often reading begins again.
/// The same line has both, because a column with a new name is in both. If only fields have no column, they may have another name or a
/// default, so that is no warning.
#[tokio::test(start_paused = true)]
async fn r26_a_start_says_once_which_columns_nobody_knows() {
    #[derive(Debug, serde::Deserialize)]
    #[allow(dead_code)]
    struct Order {
        id: i64,
        #[serde(alias = "betrag")]
        amount: Option<i64>,
        note: Option<String>,
    }
    #[derive(serde::Deserialize)]
    #[allow(dead_code)]
    struct Flat {
        id: i64,
        #[serde(flatten)]
        rest: BTreeMap<String, Value>,
    }
    #[derive(serde::Deserialize)]
    struct Wrapped(#[allow(dead_code)] Order);
    #[derive(serde::Deserialize)]
    #[allow(dead_code)]
    struct Two {
        id: i64,
        amount: i64,
    }

    async fn said<T: DeserializeOwned + Send>(header: &str) -> Vec<String> {
        let path = file("columns.csv", format!("{header}\n1,2,3\n4,5,6\n7,8,9\n"));
        let events = Events::new();
        let (sim, name) = (Sim::new(1), path.0.display().to_string());
        for start in 1..=2 {
            let p = sim.process("a").on("commit", start, Fault::DieAfter);
            let program = async |p: Process| {
                p.job(Job::new("job", "1"), async |cx| {
                    let source = csv::<T>(&path);
                    let parts = cx.step("load").parts(async || source.pieces(3).await);
                    let each = async |part: Part<SimTx>, piece: Piece| {
                        let rows = part.read(source.piece(&piece));
                        rows.write(async |_, _| Ok(())).await?;
                        Ok(())
                    };
                    parts.each(1, each).await?;
                    Ok(())
                })
                .await
            };
            assert!(p.start(program).await.died());
            // The pieces had their commits in the first start, and the second one goes on behind them.
            let said = events.with("column").len();
            assert!(said == start || said == 0, "{said} times in {start} starts");
        }
        let all = events.with("column").into_iter().step_by(2);
        all.map(|line| line.replace(&name, "columns.csv")).collect()
    }

    let unknown = "WARN the file has columns that the type does not know file=columns.csv";
    // An alias looks like a field of its own.
    let both = format!("{unknown} columns=`price` fields=`amount`, `betrag`");
    assert_eq!(said::<Order>("id,price,note").await, [both]);
    let other = format!("{unknown} columns=`more` fields=`betrag`, `note`");
    assert_eq!(said::<Wrapped>("id,amount,more").await, [other]);
    let only = format!("{unknown} columns=`more`");
    assert_eq!(said::<Two>("amount,more,id").await, [only]);
    assert_eq!(said::<(i64, i64)>("amount,more,id").await, [""; 0]);
    let missing = "INFO there is no column for some fields file=columns.csv fields=`betrag`";
    assert_eq!(said::<Order>("id,amount,note").await, [missing]);
    // These take what comes, by its order or its name.
    for header in ["id,amount,note", "a,b,c"] {
        assert_eq!(said::<(i64, i64, i64)>(header).await, [""; 0]);
    }
    assert_eq!(said::<Flat>("id,b,c").await, [""; 0]);
    assert_eq!(said::<BTreeMap<String, String>>("a,b,c").await, [""; 0]);
}

/// Before a row is written, in every start, until somebody has done something about it.
#[tokio::test(start_paused = true)]
async fn r26_exact_columns_are_an_error_if_there_is_another_one() {
    #[derive(serde::Deserialize)]
    struct Order {
        id: i64,
        #[allow(dead_code)]
        note: Option<String>,
    }
    async fn load<T: DeserializeOwned + Send>(
        p: Process,
        rows: Csv<T>,
        id: fn(T) -> i64,
    ) -> Result<Report<()>, Error> {
        p.job(Job::new("job", "1"), async |cx| {
            let items = cx.step("load").read(rows).chunks(1).max_rejects(9);
            items.map(async |row| Ok(id(row))).write(insert).await?;
            Ok(())
        })
        .await
    }
    let path = file("exact.csv", "id,Note,more\n1,a,b\n2,c,d\n");
    let rows = || csv::<Order>(&path).exact_columns();
    let sim = Sim::new(1);
    for name in ["a", "b"] {
        let p = sim.process(name);
        let error = p
            .start(async |p| load(p, rows(), |row| row.id).await)
            .await
            .error();
        assert_eq!(error.kind(), ErrorKind::Function, "{error:?}");
        let what = "exact.csv: it has columns for which the type has no field: `Note`, `more`, and no column for the fields `note`";
        assert!(format!("{error:?}").contains(what), "{error:?}");
        assert!(sim.keys("rows").is_empty() && sim.rejects().is_empty());
    }
    assert!(rows().pieces(2).await.is_err(), "nothing is split before");
    // Nothing was read of it, so this is no other file for the run.
    fs::write(&path, "id\n1\n2\n").unwrap();
    let c = sim.process("c");
    c.start(async |p| load(p, rows(), |row| row.id).await)
        .await
        .completed();
    assert_eq!(sim.keys("rows"), [1, 2]);

    // The type has to say which fields it has, and the file which columns.
    async fn refused<T: DeserializeOwned + Send>(rows: Csv<T>, what: &str) {
        let sim = Sim::new(1);
        let a = sim.process("a");
        let error = a
            .start(async |p| load(p, rows.exact_columns(), |_| 1).await)
            .await
            .error();
        assert_eq!(error.kind(), ErrorKind::Misuse, "{error:?}");
        assert!(format!("{error:?}").contains(what), "{error:?}");
    }
    #[derive(serde::Deserialize)]
    struct Flat {
        #[serde(flatten)]
        _rest: BTreeMap<String, String>,
    }
    refused(
        csv::<Order>(&path).header(false),
        "`header(false)` says that it has none",
    )
    .await;
    refused(csv::<(i64,)>(&path), "`exact_columns` is for a struct").await;
    refused(
        csv::<BTreeMap<String, i64>>(&path),
        "`exact_columns` is for a struct",
    )
    .await;
    refused(csv::<Flat>(&path), "`exact_columns` is for a struct").await;
}

// ----- What is written for these formats -----

/// Random values of every kind come back as they were. Only an empty text is no value for a file of `csv`.
#[tokio::test]
async fn r26_what_csv_line_and_json_line_write_is_read_back() {
    #[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
    enum Kind {
        Card,
        #[serde(rename = "in, cash")]
        Cash,
    }
    #[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
    struct Order {
        name: String,
        id: i64,
        large: u128,
        amount: f64,
        small: f32,
        price: rust_decimal::Decimal,
        kind: Kind,
        more: Option<String>,
        count: Option<i8>,
        is_paid: bool,
        letter: char,
    }
    const TEXTS: [&str; 16] = [
        "",
        "a",
        " a ",
        ",",
        "\"",
        "\"\"",
        "a\nb",
        "\r",
        "\r\n",
        "#",
        "\u{feff}",
        "\u{feff}a",
        "007",
        "null",
        "\\n",
        "\0\u{1f600}",
    ];
    let mut dice = Dice(8);
    let mut number = || f64::from_bits((0..8).fold(0, |bits, _| bits << 8 | dice.roll(256) as u64));
    let numbers = (0..400)
        .map(|_| number())
        .filter(|n| n.is_finite())
        .collect::<Vec<_>>();
    let mut dice = Dice(9);
    let mut orders = vec![];
    for (n, amount) in numbers.into_iter().enumerate() {
        orders.push(Order {
            name: (0..dice.roll(3)).map(|_| dice.one_of(&TEXTS)).collect(),
            id: i64::MIN + n as i64,
            large: u128::MAX - n as u128,
            amount,
            small: 1.0 / (n as f32 + 1.0),
            price: rust_decimal::Decimal::new(n as i64 * 1_000_003, dice.roll(20) as u32)
                .normalize(),
            kind: [Kind::Card, Kind::Cash][dice.roll(2)].clone(),
            more: dice
                .one_of(&[None, Some("a"), Some("b,\n\"")])
                .map(String::from),
            count: [None, Some(-1)][dice.roll(2)],
            is_paid: dice.roll(2) == 0,
            letter: dice.one_of(&['a', ',', '"', '\n', '\u{fc}']),
        });
    }
    let all: Vec<_> = orders.iter().cloned().map(Some).collect();
    // By their order without a header, and by their names with one.
    let text: Vec<u8> = orders
        .iter()
        .flat_map(|order| csv_line(order).unwrap())
        .collect();
    let path = file("written.csv", &text);
    let read = goes_on_after_each(&csv::<Order>(&path).header(false))
        .await
        .unwrap();
    assert_eq!(items(&read), all);
    let header = b"name,id,large,amount,small,price,kind,more,count,is_paid,letter\n";
    let path = file("written.csv", [header, &*text].concat());
    assert_eq!(items(&rest(&csv::<Order>(&path), None).await.unwrap()), all);

    let text: Vec<u8> = orders
        .iter()
        .flat_map(|order| json_line(order).unwrap())
        .collect();
    assert_eq!(
        text.iter().filter(|byte| **byte == b'\n').count(),
        orders.len()
    );
    let path = file("written.jsonl", &text);
    assert_eq!(
        items(
            &goes_on_after_each(&json_lines::<Order>(&path))
                .await
                .unwrap()
        ),
        all
    );

    // A record with one field, and a mark at the beginning of the file that is part of the text.
    type One = (Option<String>,);
    for text in [None, Some("a"), Some("\u{feff}a"), Some("\u{feff}")] {
        let one: One = (text.map(String::from),);
        let path = file("one.csv", csv_line(&one).unwrap());
        let read = rest(&csv::<One>(&path).header(false), None).await.unwrap();
        assert_eq!(items(&read), [Some(one)], "{text:?}");
    }
    let path = file("one.csv", csv_line(&("",)).unwrap());
    let read = rest(&csv::<One>(&path).header(false), None).await.unwrap();
    assert_eq!(items(&read), [Some((None,))]);

    assert_eq!(csv_line(&(1, "a b", None::<i64>)).unwrap(), b"1,a b,\n");
    assert_eq!(
        json_line(&(1, "a b", None::<i64>)).unwrap(),
        b"[1,\"a b\",null]\n"
    );
    for number in [f64::NAN, f64::INFINITY] {
        let error = json_line(&vec![number]).unwrap_err().to_string();
        assert!(error.contains("JSON has no number"), "{error}");
    }
    assert!(
        csv_line(&BTreeMap::from([("a", 1)])).is_err(),
        "nobody knows the order of a map"
    );
}
