//! JSON values that stay text.

use serde::Serialize;
use serde_json::value::RawValue;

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
