//! Functions for JSON text that do not build a tree of values.

use crate::error::{Error, Result};
use serde_json::value::RawValue;

/// Validates `text` as one JSON value and removes its whitespace.
pub fn compact(text: &str) -> serde_json::Result<String> {
    let mut compacted = Vec::with_capacity(text.len());
    let mut parser = serde_json::Deserializer::from_str(text);
    serde_transcode::transcode(&mut parser, &mut serde_json::Serializer::new(&mut compacted))?;
    parser.end()?;
    let compacted = String::from_utf8(compacted).expect("JSON text is UTF-8");
    // `serde_json` cannot parse an object that starts with this key.
    if compacted.contains(r#""$serde_json::private::RawValue":"#) {
        return Err(serde::de::Error::custom("the object key $serde_json::private::RawValue is reserved"));
    }
    Ok(compacted)
}

/// Returns the text between the brackets of the JSON array `value`. Errors refer to it as `name`.
pub fn array_items<'a>(value: &'a RawValue, name: &str) -> Result<&'a str> {
    let items = value.get().strip_prefix('[').and_then(|items| items.strip_suffix(']'));
    items.ok_or_else(|| Error::invalid(format!("{name} must be an array")))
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

/// Rejects JSON text that contains an integer literal outside the `i64` and `u64`
/// ranges, which `serde_json` would round to `f64`.
pub fn reject_inexact_integers(text: &[u8]) -> std::result::Result<(), String> {
    let mut i = 0;
    while i < text.len() {
        match text[i] {
            b'"' => {
                i += 1;
                while i < text.len() && text[i] != b'"' {
                    i += if text[i] == b'\\' { 2 } else { 1 };
                }
                i += 1;
            }
            b'-' | b'0'..=b'9' => {
                let start = i;
                i += 1;
                while i < text.len() && matches!(text[i], b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-') {
                    i += 1;
                }
                let lit = std::str::from_utf8(&text[start..i]).unwrap_or_default();
                let digits = lit.strip_prefix('-').unwrap_or(lit);
                if !digits.is_empty()
                    && digits.bytes().all(|c| c.is_ascii_digit())
                    && lit.parse::<i64>().is_err()
                    && lit.parse::<u64>().is_err()
                {
                    return Err(format!("integer {lit} is outside the 64-bit range; send it as a string"));
                }
            }
            _ => i += 1,
        }
    }
    Ok(())
}

/// Estimates the peak memory, in bytes, to parse `text` into JSON values.
///
/// The peak for a large body is at most about twice the estimate. The weights come from heap
/// measurements of `serde_json` values.
pub fn parsed_size_estimate(text: &[u8]) -> usize {
    let mut size = text.len();
    let mut i = 0;
    while i < text.len() {
        match text[i] {
            b'"' => {
                i += 1;
                while i < text.len() && text[i] != b'"' {
                    i += if text[i] == b'\\' { 2 } else { 1 };
                }
            }
            b'{' => size += 600,
            b'[' => size += 160,
            b',' => size += 100,
            _ => {}
        }
        i += 1;
    }
    size
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compact_accepts_the_same_text_as_the_tree_parser() {
        for text in [
            "{ \"b\" : 1.50,\n \"a\": [ 1, null, true, \"x\\ny\" ] }",
            "18446744073709551615",
            "-0",
            "1e2",
            "1e400",
            r#""\ud800""#,
            r#"[{"$serde_json::private::RawValue":1}]"#,
            r#"{"\u0024serde_json::private::RawValue" : 1}"#,
            r#"["$serde_json::private::RawValue","\"$serde_json::private::RawValue\":"]"#,
            "[1",
            "1 2",
            "",
        ] {
            let tree = serde_json::from_str::<serde_json::Value>(text);
            let compacted = compact(text);
            assert_eq!(compacted.is_ok(), tree.is_ok(), "{text}");
            if let (Ok(compacted), Ok(tree)) = (compacted, tree) {
                assert_eq!(serde_json::from_str::<serde_json::Value>(&compacted).unwrap(), tree);
                assert!(!compacted.contains([' ', '\n']), "{compacted}");
            }
        }
    }

    #[test]
    fn reject_inexact_integers_matches_i64_and_u64_bounds() {
        use crate::rng::Rng;
        fn digits(r: &mut Rng) -> String {
            let n = 1 + r.usize(28);
            let mut d: String = (0..n).map(|_| char::from(b'0' + r.below(10) as u8)).collect();
            if d.len() > 1 && d.starts_with('0') {
                d.replace_range(0..1, "1");
            }
            d
        }
        fn value(r: &mut Rng, depth: usize, inexact: &mut bool) -> String {
            match r.usize(if depth > 2 { 4 } else { 6 }) {
                0 => {
                    let lit = format!("{}{}", if r.chance(0.5) { "-" } else { "" }, digits(r));
                    let v: i128 = lit.parse().unwrap();
                    *inexact |= v < i64::MIN as i128 || v > u64::MAX as i128;
                    lit
                }
                1 => format!("{}.{}e{}", digits(r), digits(r), r.below(20)),
                2 => format!("\"{}\\\" {}\"", digits(r), digits(r)),
                3 => ["true", "null", "\"\\\\\"", "-0"][r.usize(4)].to_string(),
                4 => {
                    let n = r.usize(4);
                    format!("[{}]", (0..n).map(|_| value(r, depth + 1, inexact)).collect::<Vec<_>>().join(", "))
                }
                _ => {
                    let n = r.usize(4);
                    let fields: Vec<String> =
                        (0..n).map(|k| format!("\"{k}\": {}", value(r, depth + 1, inexact))).collect();
                    format!("{{{}}}", fields.join(","))
                }
            }
        }
        crate::prop::check(
            "reject_inexact_integers_matches_i64_and_u64_bounds",
            5000,
            |r| {
                let mut inexact = false;
                let text = value(r, 0, &mut inexact);
                (text, inexact)
            },
            |_| Vec::new(),
            |(text, inexact)| {
                serde_json::from_str::<serde_json::Value>(text).map_err(|e| format!("{text}: {e}"))?;
                match (reject_inexact_integers(text.as_bytes()).is_err(), *inexact) {
                    (a, b) if a == b => Ok(()),
                    (rejected, _) => Err(format!("{text}: rejected {rejected}")),
                }
            },
        );
    }
}
