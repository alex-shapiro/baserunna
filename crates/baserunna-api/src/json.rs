//! JSON values that stay text.

use serde::de::{Error, MapAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::value::RawValue;
use std::collections::BTreeMap;
use std::fmt;
use std::marker::PhantomData;

/// Serializes `value` as JSON text.
///
/// Panics if `value` cannot be JSON, such as a map with keys that are not strings.
pub fn raw_json(value: &(impl Serialize + ?Sized)) -> Box<RawValue> {
    serde_json::value::to_raw_value(value).expect("value serializes to JSON")
}

/// Returns the text between the brackets of a JSON array, or `None` for other values.
pub fn array_items(array: &RawValue) -> Option<&str> {
    array.get().strip_prefix('[')?.strip_suffix(']')
}

/// Splits `text` into JSON values that commas or whitespace separate.
pub fn split_values(text: &str) -> impl Iterator<Item = serde_json::Result<&RawValue>> {
    let mut rest = text;
    std::iter::from_fn(move || {
        let mut values = serde_json::Deserializer::from_str(rest).into_iter::<&RawValue>();
        let value = values.next()?;
        rest = rest[values.byte_offset()..].trim_start();
        rest = rest.strip_prefix(',').unwrap_or(rest);
        Some(value)
    })
}

/// Deserializes a JSON object with at most `max` distinct keys.
///
/// Stops and returns `err` as soon as a new key would exceed `max`.
pub fn deserialize_bounded_map<'de, D, V>(
    deserializer: D,
    max: usize,
    err: &'static str,
) -> Result<BTreeMap<String, V>, D::Error>
where
    D: Deserializer<'de>,
    V: Deserialize<'de>,
{
    struct BoundedMap<V>(usize, &'static str, PhantomData<V>);

    impl<'de, V: Deserialize<'de>> Visitor<'de> for BoundedMap<V> {
        type Value = BTreeMap<String, V>;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("a JSON object")
        }

        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            let mut out = BTreeMap::new();
            while let Some(k) = map.next_key::<String>()? {
                if out.len() == self.0 && !out.contains_key(&k) {
                    return Err(A::Error::custom(self.1));
                }
                let v = map.next_value()?;
                out.insert(k, v);
            }
            Ok(out)
        }
    }

    deserializer.deserialize_map(BoundedMap(max, err, PhantomData))
}
