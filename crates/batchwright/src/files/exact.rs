//! Hands the values of a record to the type that the job wants, so that none of them changes silently (R26).
//!
//! A type that asks for any value, such as the `Decimal` of `rust_decimal`, gets an `f64` from the crates that read `csv` and JSON for
//! every number with a fraction. An amount can be another one then. So [`Around`] is between the two, and looks at each such value
//! first. All else is left to those crates.

use super::LONGEST;
use crate::error::Result;
use serde::de::{
    self, DeserializeSeed, Deserializer, EnumAccess, MapAccess, SeqAccess, VariantAccess, Visitor,
};
use serde_json::json;
use std::fmt;

/// How a format reads a value for a type that does not say what it wants.
pub(super) trait AnyValue: Copy {
    fn read<'de, D, V>(self, from: D, visitor: V) -> Result<V::Value, D::Error>
    where
        D: Deserializer<'de>,
        V: Visitor<'de>;
}

/// Around whatever reads a record, and around all that it gives to the type of the job in order to read more.
pub(super) struct Around<T, A> {
    of: T,
    any: A,
}

impl<T, A> Around<T, A> {
    pub(super) fn new(of: T, any: A) -> Self {
        Around { of, any }
    }
}

/// Hands these on. The visitor is only wrapped if it goes on to read other values.
macro_rules! hand_on {
    ($wrap:expr; $($method:ident($($name:ident: $type:ty),*))*) => {$(
        fn $method<V: Visitor<'de>>(self $(, $name: $type)*, visitor: V) -> Result<V::Value, D::Error> {
            self.of.$method($($name,)* $wrap(visitor, self.any))
        }
    )*};
}

impl<'de, D: Deserializer<'de>, A: AnyValue> Deserializer<'de> for Around<D, A> {
    type Error = D::Error;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, D::Error> {
        self.any.read(self.of, visitor)
    }

    hand_on! { |visitor, _| visitor;
        deserialize_bool() deserialize_char() deserialize_f32() deserialize_f64()
        deserialize_i8() deserialize_i16() deserialize_i32() deserialize_i64() deserialize_i128()
        deserialize_u8() deserialize_u16() deserialize_u32() deserialize_u64() deserialize_u128()
        deserialize_str() deserialize_string() deserialize_bytes() deserialize_byte_buf()
        deserialize_unit() deserialize_unit_struct(name: &'static str)
        deserialize_identifier() deserialize_ignored_any()
    }

    hand_on! { Around::new;
        deserialize_option() deserialize_newtype_struct(name: &'static str)
        deserialize_seq() deserialize_tuple(len: usize)
        deserialize_tuple_struct(name: &'static str, len: usize)
        deserialize_map() deserialize_struct(name: &'static str, fields: &'static [&'static str])
        deserialize_enum(name: &'static str, variants: &'static [&'static str])
    }
}

impl<'de, V: Visitor<'de>, A: AnyValue> Visitor<'de> for Around<V, A> {
    type Value = V::Value;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.of.expecting(f)
    }

    fn visit_none<E: de::Error>(self) -> Result<V::Value, E> {
        self.of.visit_none()
    }

    fn visit_some<D: Deserializer<'de>>(self, from: D) -> Result<V::Value, D::Error> {
        self.of.visit_some(Around::new(from, self.any))
    }

    fn visit_newtype_struct<D: Deserializer<'de>>(self, from: D) -> Result<V::Value, D::Error> {
        self.of.visit_newtype_struct(Around::new(from, self.any))
    }

    fn visit_seq<S: SeqAccess<'de>>(self, values: S) -> Result<V::Value, S::Error> {
        let values = Around::new(values, self.any);
        self.of.visit_seq(Values { values, read: 0 })
    }

    fn visit_map<M: MapAccess<'de>>(self, values: M) -> Result<V::Value, M::Error> {
        self.of.visit_map(Around::new(values, self.any))
    }

    fn visit_enum<E: EnumAccess<'de>>(self, value: E) -> Result<V::Value, E::Error> {
        self.of.visit_enum(Around::new(value, self.any))
    }
}

impl<'de, S: DeserializeSeed<'de>, A: AnyValue> DeserializeSeed<'de> for Around<S, A> {
    type Value = S::Value;

    fn deserialize<D: Deserializer<'de>>(self, from: D) -> Result<S::Value, D::Error> {
        self.of.deserialize(Around::new(from, self.any))
    }
}

/// The values of a list, one after the other.
struct Values<S> {
    values: S,
    read: u64,
}

impl<'de, S: SeqAccess<'de>, A: AnyValue> SeqAccess<'de> for Values<Around<S, A>> {
    type Error = S::Error;

    fn next_element_seed<T>(&mut self, seed: T) -> Result<Option<T::Value>, S::Error>
    where
        T: DeserializeSeed<'de>,
    {
        let Around { of, any } = &mut self.values;
        let next = of.next_element_seed(Around::new(seed, *any))?;
        // The `csv` crate goes on for as long as there is a field, and a type such as `()` takes none. A row has no more
        // fields than bytes, with its end.
        self.read += u64::from(next.is_some());
        if self.read > LONGEST {
            let what = "a list of values that take no field of the row would never end";
            return Err(de::Error::custom(what));
        }
        Ok(next)
    }
}

impl<'de, M: MapAccess<'de>, A: AnyValue> MapAccess<'de> for Around<M, A> {
    type Error = M::Error;

    fn next_key_seed<S>(&mut self, seed: S) -> Result<Option<S::Value>, M::Error>
    where
        S: DeserializeSeed<'de>,
    {
        self.of.next_key_seed(seed)
    }

    fn next_value_seed<S: DeserializeSeed<'de>>(&mut self, seed: S) -> Result<S::Value, M::Error> {
        self.of.next_value_seed(Around::new(seed, self.any))
    }
}

impl<'de, E: EnumAccess<'de>, A: AnyValue> EnumAccess<'de> for Around<E, A> {
    type Error = E::Error;
    type Variant = Around<E::Variant, A>;

    fn variant_seed<S>(self, seed: S) -> Result<(S::Value, Self::Variant), E::Error>
    where
        S: DeserializeSeed<'de>,
    {
        let (name, variant) = self.of.variant_seed(seed)?;
        Ok((name, Around::new(variant, self.any)))
    }
}

impl<'de, W: VariantAccess<'de>, A: AnyValue> VariantAccess<'de> for Around<W, A> {
    type Error = W::Error;

    fn unit_variant(self) -> Result<(), W::Error> {
        self.of.unit_variant()
    }

    fn newtype_variant_seed<S>(self, seed: S) -> Result<S::Value, W::Error>
    where
        S: DeserializeSeed<'de>,
    {
        self.of.newtype_variant_seed(Around::new(seed, self.any))
    }

    fn tuple_variant<V: Visitor<'de>>(self, len: usize, visitor: V) -> Result<V::Value, W::Error> {
        self.of.tuple_variant(len, Around::new(visitor, self.any))
    }

    fn struct_variant<V: Visitor<'de>>(
        self,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, W::Error> {
        let visitor = Around::new(visitor, self.any);
        self.of.struct_variant(fields, visitor)
    }
}

/// Gives a visitor the number that is written there if it is worth exactly that, and else the text.
pub(super) fn visit_number<'de, V: Visitor<'de>, E: de::Error>(
    text: &str,
    visitor: V,
) -> Result<V::Value, E> {
    // An `i64` has no `-0`.
    if text != "-0" {
        if let Ok(number) = text.parse() {
            return visitor.visit_u64(number);
        }
        if let Ok(number) = text.parse() {
            return visitor.visit_i64(number);
        }
    }
    match exact(text) {
        Some(number) => visitor.visit_f64(number),
        None => visitor.visit_str(text),
    }
}

/// The number in a text, if an `f64` can hold it: its shortest digits are worth the same as the text. Infinity and
/// `NaN` are no numbers. They could be a name, and JSON makes `null` of them.
pub(super) fn exact(text: &str) -> Option<f64> {
    let number: f64 = text.parse().ok()?;
    // Two texts can be as short and as near to it, such as the ones with .12 and .13 behind 99999999999999. Then the
    // standard library writes one of them, and JSON the other.
    let texts = [format!("{number:e}"), json!(number).to_string()];
    let is_exact = number.is_finite() && texts.iter().all(|other| worth(other) == worth(text));
    is_exact.then_some(number)
}

/// Whether a number is negative, its digits without the zeros around them, and the power of ten they are multiplied by.
/// `None` is one with an exponent that no `f64` has.
pub(super) fn worth(text: &str) -> Option<(bool, String, i64)> {
    let digits = text.strip_prefix(['+', '-']).unwrap_or(text);
    let (digits, power) = match digits.split_once(['e', 'E']) {
        Some((digits, power)) => (digits, power.parse::<i32>().ok()?),
        None => (digits, 0),
    };
    let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
    let all = [whole, fraction].concat();
    let digits = all.trim_end_matches('0');
    let power = i64::from(power) + (whole.len() as i64) - (digits.len() as i64);
    let digits = digits.trim_start_matches('0').to_string();
    let power = if digits.is_empty() { 0 } else { power };
    Some((text.starts_with('-'), digits, power))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;

    /// Leaves everything as it is.
    #[derive(Clone, Copy)]
    struct AsItIs;

    impl AnyValue for AsItIs {
        fn read<'de, D, V>(self, from: D, visitor: V) -> Result<V::Value, D::Error>
        where
            D: Deserializer<'de>,
            V: Visitor<'de>,
        {
            from.deserialize_any(visitor)
        }
    }

    /// The longest row has nothing but delimiters and its end, so it has as many fields as bytes.
    #[test]
    fn r26_a_list_has_as_many_values_as_the_longest_row_has_fields() {
        for (read, is_good) in [(LONGEST - 2, true), (LONGEST - 1, false)] {
            let values = de::value::SeqDeserializer::<_, de::value::Error>::new([1, 2].into_iter());
            let values = Around::new(values, AsItIs);
            let list = Vec::<i64>::deserialize(OnlyLists(Values { values, read }));
            assert_eq!(list.is_ok(), is_good, "{read} and two more: {list:?}");
        }
    }

    /// Gives what it has to a type that asks for a list.
    struct OnlyLists<A>(A);

    impl<'de, A: SeqAccess<'de>> Deserializer<'de> for OnlyLists<A> {
        type Error = A::Error;
        fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, A::Error> {
            visitor.visit_seq(self.0)
        }
        serde::forward_to_deserialize_any! {
            bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string bytes byte_buf option unit
            unit_struct newtype_struct seq tuple tuple_struct map struct enum identifier ignored_any
        }
    }
}
