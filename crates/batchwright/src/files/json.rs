//! Records that are written as JSON.

use super::exact::{AnyValue, Around, exact, visit_number};
use crate::error::Result;
use serde::Deserialize;
use serde::de::{DeserializeOwned, Deserializer, Error, Visitor};
use serde_json::value::RawValue;

/// As many lists and objects can be inside of each other as `serde_json` reads.
const LEVELS: u8 = 128;

/// A number with no more digits than this is always worth what the `f64` is worth that is next to it.
const SAFE: usize = 15;

/// What the job gets for a record.
///
/// For a number with a fraction `serde_json` takes the nearest `f64`, and a type that asks for any value, such as `Decimal`, makes its
/// amount of that. So if this would change a number, such a type gets the text of it (R26).
pub(super) fn parse<T: DeserializeOwned>(text: &[u8]) -> serde_json::Result<T> {
    if !has_inexact_number(text) {
        return serde_json::from_slice(text);
    }
    let mut from = serde_json::Deserializer::from_slice(text);
    let item = T::deserialize(Around::new(&mut from, Json { levels: LEVELS }))?;
    from.end()?;
    Ok(item)
}

/// The words of an error without the place in the record, which is the last thing that it says.
pub(super) fn what_is_wrong(error: &serde_json::Error) -> String {
    let all = error.to_string();
    let place = format!(" at line {} column {}", error.line(), error.column());
    all.strip_suffix(&place).unwrap_or(&all).into()
}

/// Whether one of the numbers in this text is worth something else once it is an `f64`.
fn has_inexact_number(text: &[u8]) -> bool {
    let mut rest = text;
    while let [first, behind @ ..] = rest {
        rest = match first {
            b'"' => behind_string(behind),
            b'-' | b'0'..=b'9' => {
                let is_part =
                    |byte: &u8| matches!(byte, b'0'..=b'9' | b'+' | b'-' | b'.' | b'e' | b'E');
                let size = rest.iter().take_while(|byte| is_part(byte)).count();
                if is_inexact(&rest[..size]) {
                    return true;
                }
                &rest[size..]
            }
            _ => behind,
        };
    }
    false
}

/// What comes after the quote that closes a string.
fn behind_string(mut rest: &[u8]) -> &[u8] {
    loop {
        let end = rest.iter().position(|byte| matches!(byte, b'"' | b'\\'));
        match end.map(|at| (rest[at], at)) {
            Some((b'"', at)) => return &rest[at + 1..],
            // Whatever comes after a backslash is part of the string.
            Some((_, at)) => rest = rest.get(at + 2..).unwrap_or_default(),
            None => return &[],
        }
    }
}

fn is_inexact(number: &[u8]) -> bool {
    if number.len() <= SAFE && !number.iter().any(|byte| matches!(byte, b'e' | b'E')) {
        return false;
    }
    let text = std::str::from_utf8(number).unwrap_or_default();
    let is_whole = text.parse::<u64>().is_ok() || text.parse::<i64>().is_ok();
    !is_whole && exact(text).is_none()
}

/// How a value is read by a type that does not say what it wants.
#[derive(Clone, Copy)]
struct Json {
    /// How many more lists and objects can be around it.
    levels: u8,
}

impl AnyValue for Json {
    fn read<'de, D, V>(self, from: D, visitor: V) -> Result<V::Value, D::Error>
    where
        D: Deserializer<'de>,
        V: Visitor<'de>,
    {
        let text = <&RawValue>::deserialize(from)?.get();
        let mut inside = serde_json::Deserializer::from_str(text);
        let value = match text.as_bytes().first() {
            Some(b'-' | b'0'..=b'9') => return visit_number(text, visitor),
            Some(b'{' | b'[') => match self.levels.checked_sub(1) {
                Some(levels) => inside.deserialize_any(Around::new(visitor, Json { levels })),
                None => return Err(D::Error::custom("recursion limit exceeded")),
            },
            _ => inside.deserialize_any(visitor),
        };
        value.map_err(|e| D::Error::custom(what_is_wrong(&e)))
    }
}

#[cfg(test)]
mod tests {
    use super::super::exact::worth;
    use super::*;
    use serde_json::Value;

    /// A number of any length is worth the same afterwards, or it is a text. The same goes for one that stands beside it.
    #[test]
    fn r26_every_number_is_worth_what_the_file_says() {
        let mut state = 1_u64;
        let mut random = |limit: usize| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            (state >> 33) as usize % limit
        };
        let digits = |most: usize, random: &mut dyn FnMut(usize) -> usize| -> String {
            let digits = (0..1 + random(most)).map(|_| char::from(b'0' + random(10) as u8));
            digits.collect()
        };
        let (mut texts, mut numbers) = (0, 0);
        for _ in 0..20_000 {
            let whole = digits(22, &mut random);
            let whole = whole.trim_start_matches('0');
            let mut text = if whole.is_empty() { "0" } else { whole }.to_string();
            if random(2) == 0 {
                text += &format!(".{}", digits(22, &mut random));
            }
            if random(4) == 0 {
                text += &format!("{}{}", ["e", "E+", "e-"][random(3)], random(30));
            }
            if random(3) == 0 {
                text = format!("-{text}");
            }
            let all: Vec<Value> = parse(format!("[{text}, 0.5, {text}]").as_bytes()).unwrap();
            assert_eq!((&all[0], &all[1]), (&all[2], &serde_json::json!(0.5)));
            let read = match &all[0] {
                Value::String(read) => {
                    texts += 1;
                    assert_eq!(*read, text);
                    continue;
                }
                read => read.to_string(),
            };
            assert_eq!(worth(&read), worth(&text), "{text} became {read}");
            numbers += 1;
        }
        assert!(texts > 5_000 && numbers > 5_000, "{texts} {numbers}");
    }

    /// The text of a string is none of a number, whatever is in it.
    #[test]
    fn only_numbers_are_looked_at() {
        for (text, is_inexact) in [
            (r#"{"a": 1, "b": [-2.50, 1e3]}"#, false),
            (r#""0.10000000000000001""#, false),
            (r#"{"\"0.10000000000000001": "\\"}"#, false),
            (r#"{"\\": 0.10000000000000001}"#, true),
            (r#"["\\\"", 18446744073709551616]"#, true),
            (r#"[18446744073709551615, -9223372036854775808]"#, false),
            ("[1e400", true),
            (r#""0.10000000000000001"#, false),
            (r#""\"#, false),
        ] {
            assert_eq!(has_inexact_number(text.as_bytes()), is_inexact, "{text}");
        }
    }
}
