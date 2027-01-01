//! What is kept as JSON: parameters, results, positions, and what a source says about itself.

use serde::de::DeserializeOwned;
use serde::ser::{self, Error as _, Serialize, Serializer};
use serde_json::{Error, Value};

/// How many levels of lists and objects a value may have. `serde_json` reads no more than 127, and
/// some values are kept inside of others, such as positions in a note.
const DEEPEST: usize = 100;

/// What is stored for a value. Refuses one that could not be read back later.
pub(crate) fn stored<T: Serialize + DeserializeOwned>(value: &T) -> Result<Value, Error> {
    Ok(there_and_back(value)?.0)
}

/// The same for a position. Reading goes on after the one that comes back, so it has to be the same.
pub(crate) fn kept<T>(position: &T) -> Result<Value, Error>
where
    T: Serialize + DeserializeOwned + PartialEq,
{
    let (stored, back) = there_and_back(position)?;
    match back == *position {
        true => Ok(stored),
        false => Err(Error::custom(format_args!(
            "what comes back from {stored} is another one"
        ))),
    }
}

/// An item as JSON text, for `keep_rejected`. If it cannot be written as JSON, this says why.
///
/// ```
/// # use batchwright::as_json;
/// #[derive(serde::Serialize)]
/// struct Order { id: i64, amount: i64 }
/// assert_eq!(as_json(&Order { id: 7, amount: -1 }), r#"{"id":7,"amount":-1}"#);
/// ```
pub fn as_json<T: Serialize>(item: &T) -> String {
    serde_json::to_string(item).unwrap_or_else(|e| format!("it cannot be written as JSON: {e}"))
}

/// What is stored for a value, and what the next start makes of it. It has a [`Value`], which some types do not read,
/// or read as something else, although they can read the text.
fn there_and_back<T: Serialize + DeserializeOwned>(value: &T) -> Result<(Value, T), Error> {
    let stored = checked(value)?;
    let back: Value = serde_json::from_str(&stored.to_string())?;
    Ok((stored, serde_json::from_value(back)?))
}

/// The same for a value whose type can only be written.
pub(crate) fn checked(value: &impl Serialize) -> Result<Value, Error> {
    check(value)?;
    serde_json::to_value(value)
}

/// Refuses what would be another value in JSON, or could not be read. `serde_json` says nothing about
/// it: it writes `null` for a number that is infinite or none.
pub(crate) fn check(value: &impl Serialize) -> Result<(), Error> {
    value.serialize(Check { left: DEEPEST })
}

/// The same text for all values that are equal. The fields of an object have no order, and the text
/// `serde_json` makes of it can have any.
pub(crate) fn key(value: &Value) -> String {
    fn sorted(value: &Value) -> Value {
        match value {
            Value::Array(all) => all.iter().map(sorted).collect(),
            Value::Object(fields) => {
                let mut fields: Vec<_> = fields.iter().collect();
                fields.sort_by_key(|(name, _)| *name);
                let fields = fields.into_iter();
                fields.map(|(n, v)| (n.clone(), sorted(v))).collect()
            }
            other => other.clone(),
        }
    }
    sorted(value).to_string()
}

/// Goes through a value without writing it anywhere.
#[derive(Clone, Copy)]
struct Check {
    /// How many more levels there may be.
    left: usize,
}

impl Check {
    fn inside(self) -> Result<Self, Error> {
        match self.left.checked_sub(1) {
            Some(left) => Ok(Check { left }),
            None => Err(Error::custom(format_args!(
                "it has more than {DEEPEST} levels of lists and objects"
            ))),
        }
    }
}

macro_rules! fine {
    ($($kind:ident($($part:ty),*))*) => {
        $(fn $kind(self, $(_: $part),*) -> Result<(), Error> {
            Ok(())
        })*
    };
}

impl Serializer for Check {
    type Ok = ();
    type Error = Error;
    type SerializeSeq = Self;
    type SerializeTuple = Self;
    type SerializeTupleStruct = Self;
    type SerializeTupleVariant = Self;
    type SerializeMap = Self;
    type SerializeStruct = Self;
    type SerializeStructVariant = Self;

    fn serialize_f32(self, number: f32) -> Result<(), Error> {
        self.serialize_f64(number.into())
    }

    fn serialize_f64(self, number: f64) -> Result<(), Error> {
        match number.is_finite() {
            true => Ok(()),
            false => Err(Error::custom(format_args!(
                "JSON has no number for {number}"
            ))),
        }
    }

    fine! {
        serialize_bool(bool) serialize_char(char) serialize_str(&str)
        serialize_i8(i8) serialize_i16(i16) serialize_i32(i32) serialize_i64(i64) serialize_i128(i128)
        serialize_u8(u8) serialize_u16(u16) serialize_u32(u32) serialize_u64(u64) serialize_u128(u128)
        serialize_none() serialize_unit() serialize_unit_struct(&'static str)
        serialize_unit_variant(&'static str, u32, &'static str)
    }

    /// A list of numbers.
    fn serialize_bytes(self, _: &[u8]) -> Result<(), Error> {
        self.inside().map(drop)
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<(), Error> {
        value.serialize(self)
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        value: &T,
    ) -> Result<(), Error> {
        value.serialize(self)
    }

    /// An object with one field, which is called like the variant.
    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        value: &T,
    ) -> Result<(), Error> {
        value.serialize(self.inside()?)
    }

    fn serialize_seq(self, _: Option<usize>) -> Result<Self, Error> {
        self.inside()
    }

    fn serialize_tuple(self, _: usize) -> Result<Self, Error> {
        self.inside()
    }

    fn serialize_tuple_struct(self, _: &'static str, _: usize) -> Result<Self, Error> {
        self.inside()
    }

    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Self, Error> {
        self.inside()?.inside()
    }

    fn serialize_map(self, _: Option<usize>) -> Result<Self, Error> {
        self.inside()
    }

    fn serialize_struct(self, _: &'static str, _: usize) -> Result<Self, Error> {
        self.inside()
    }

    fn serialize_struct_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Self, Error> {
        self.inside()?.inside()
    }
}

macro_rules! goes_through {
    ($($of:ident::$each:ident($($name:ty)?))*) => {
        $(impl ser::$of for Check {
            type Ok = ();
            type Error = Error;

            fn $each<T: Serialize + ?Sized>(&mut self, $(_: $name,)? value: &T) -> Result<(), Error> {
                value.serialize(*self)
            }

            fn end(self) -> Result<(), Error> {
                Ok(())
            }
        })*
    };
}

goes_through! {
    SerializeSeq::serialize_element()
    SerializeTuple::serialize_element()
    SerializeTupleStruct::serialize_field()
    SerializeTupleVariant::serialize_field()
    SerializeStruct::serialize_field(&'static str)
    SerializeStructVariant::serialize_field(&'static str)
}

impl ser::SerializeMap for Check {
    type Ok = ();
    type Error = Error;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), Error> {
        key.serialize(*self)
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), Error> {
        value.serialize(*self)
    }

    fn end(self) -> Result<(), Error> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::{Deserialize, Serialize};
    use serde_json::json;
    use std::collections::BTreeMap;

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Alone;

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Wrapped(f64);

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Pair(f32, f64);

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Fields {
        few: Option<f64>,
        many: Vec<(u8, f64)>,
    }

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    enum Kind {
        Unit,
        One(f64),
        Two(i8, f64),
        Named { of: f64 },
    }

    /// One of everything that has a number `n` in it.
    fn everything(n: f64) -> [Result<Value, Error>; 9] {
        [
            stored(&n),
            stored(&Some(n)),
            stored(&Wrapped(n)),
            stored(&Pair(n as f32, 1.0)),
            stored(&Fields {
                few: Some(n),
                many: vec![],
            }),
            stored(&Fields {
                few: None,
                many: vec![(1, 0.5), (2, n)],
            }),
            stored(&BTreeMap::from([("a".to_string(), Kind::One(n))])),
            stored(&Kind::Two(1, n)),
            stored(&Kind::Named { of: n }),
        ]
    }

    #[test]
    fn a_number_that_json_does_not_have_is_refused_wherever_it_is() {
        for good in everything(0.5) {
            good.unwrap();
        }
        for wrong in [f64::INFINITY, f64::NEG_INFINITY, f64::NAN] {
            for (at, bad) in everything(wrong).into_iter().enumerate() {
                let error = bad.expect_err(&at.to_string()).to_string();
                assert!(error.contains(&format!("no number for {wrong}")), "{error}");
            }
        }
    }

    #[test]
    fn everything_else_is_kept_as_it_is() {
        stored(&()).unwrap();
        stored(&(true, 'x', "text".to_string(), -1_i8, 1_u16)).unwrap();
        stored(&(i64::MIN, u64::MAX, None::<i32>, Alone, Kind::Unit)).unwrap();
        stored(&BTreeMap::from([(7, 1_u128), (8, 2)])).unwrap();
        let text = json!({ "b": [1, 2.5, null], "a": { "c": "d" } });
        assert_eq!(stored(&text).unwrap(), text);
    }

    /// The deepest of what is let through can be read when two more levels are put around it.
    #[test]
    fn what_is_nested_too_deeply_is_refused() {
        fn nested(levels: usize, one_more: impl Fn(Value) -> Value) -> Value {
            (0..levels).fold(json!(1), |inner, _| one_more(inner))
        }
        let ways: [fn(Value) -> Value; 2] = [|v| json!([v]), |v| json!({ "a": v })];
        for one_more in ways {
            let deepest = nested(DEEPEST, one_more);
            let note = json!({ "maybe": [stored(&deepest).unwrap()] }).to_string();
            serde_json::from_str::<Value>(&note).unwrap();
            let error = stored(&nested(DEEPEST + 1, one_more)).unwrap_err();
            assert!(
                error.to_string().contains("more than 100 levels"),
                "{error}"
            );
        }
        // A variant is an object around its fields.
        for (levels, value) in [
            (1, json!(Kind::One(1.0))),
            (2, json!(Kind::Two(1, 1.0))),
            (2, json!(Kind::Named { of: 1.0 })),
        ] {
            assert_eq!(depth(&value), levels);
        }
        let inside = Check { left: 1 };
        Kind::One(1.0).serialize(inside).unwrap();
        Kind::Two(1, 1.0).serialize(inside).unwrap_err();
        Kind::Named { of: 1.0 }.serialize(inside).unwrap_err();
        inside.serialize_bytes(b"ab").unwrap();
        Check { left: 0 }.serialize_bytes(b"ab").unwrap_err();
    }

    fn depth(value: &Value) -> usize {
        match value {
            Value::Array(all) => 1 + all.iter().map(depth).max().unwrap_or(0),
            Value::Object(all) => 1 + all.values().map(depth).max().unwrap_or(0),
            _ => 0,
        }
    }

    #[test]
    fn equal_values_have_the_same_key_and_others_do_not() {
        let one = json!({ "a": 1, "b": [{ "c": 2, "d": null }] });
        let other = json!({ "b": [{ "d": null, "c": 2 }], "a": 1 });
        assert_eq!(key(&one), key(&other));
        assert_eq!(key(&one), r#"{"a":1,"b":[{"c":2,"d":null}]}"#);
        assert_ne!(key(&json!([1, 2])), key(&json!([2, 1])));
        assert_ne!(key(&json!({ "a": 1 })), key(&json!({ "a": "1" })));
    }
}
