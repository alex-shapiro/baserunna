//! Validation of JSON text without a tree of values.

use serde::de::{Deserialize, DeserializeSeed, Deserializer, Error as _, MapAccess, SeqAccess, Visitor};
use std::borrow::Cow;
use std::collections::HashSet;
use std::fmt;

const RESERVED_KEY: &str = "$serde_json::private::RawValue";
const RESERVED_KEY_ERROR: &str = "the object key $serde_json::private::RawValue is reserved";
const SMALL_OBJECT_KEYS: usize = 8;

/// Rejects `value` if any object contains the key reserved by `serde_json`.
pub fn reject_reserved_key(value: &serde_json::Value) -> serde_json::Result<()> {
    match value {
        serde_json::Value::Array(items) => items.iter().try_for_each(reject_reserved_key),
        serde_json::Value::Object(map) => {
            for (k, v) in map {
                if k == RESERVED_KEY {
                    return Err(serde_json::Error::custom(RESERVED_KEY_ERROR));
                }
                reject_reserved_key(v)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

/// Validates `text` as a JSON value, removes whitespace between tokens, and rejects duplicate
/// object keys and the object key reserved by `serde_json`.
pub fn compact(text: &str) -> serde_json::Result<String> {
    let mut out = Vec::with_capacity(text.len());
    let mut parser = serde_json::Deserializer::from_str(text);
    CompactSeed { out: &mut out }.deserialize(&mut parser)?;
    parser.end()?;
    Ok(String::from_utf8(out).expect("JSON text is UTF-8"))
}

struct CompactSeed<'a> {
    out: &'a mut Vec<u8>,
}

impl<'de> DeserializeSeed<'de> for CompactSeed<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for CompactSeed<'_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a JSON value")
    }

    fn visit_bool<E: serde::de::Error>(self, v: bool) -> Result<(), E> {
        self.out.extend_from_slice(if v { b"true" } else { b"false" });
        Ok(())
    }

    fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<(), E> {
        serde_json::to_writer(&mut *self.out, &v).map_err(E::custom)
    }

    fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<(), E> {
        serde_json::to_writer(&mut *self.out, &v).map_err(E::custom)
    }

    fn visit_f64<E: serde::de::Error>(self, v: f64) -> Result<(), E> {
        serde_json::to_writer(&mut *self.out, &v).map_err(E::custom)
    }

    fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<(), E> {
        serde_json::to_writer(&mut *self.out, v).map_err(E::custom)
    }

    fn visit_unit<E: serde::de::Error>(self) -> Result<(), E> {
        self.out.extend_from_slice(b"null");
        Ok(())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        self.out.push(b'[');
        let mut first = true;
        while seq.next_element_seed(SeqItem { first: &mut first, out: self.out })?.is_some() {}
        self.out.push(b']');
        Ok(())
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        self.out.push(b'{');
        let mut seen = SeenKeys::new();
        let mut first = true;
        while let Some(KeyStr(key)) = map.next_key::<KeyStr<'de>>()? {
            if key == RESERVED_KEY {
                return Err(A::Error::custom(RESERVED_KEY_ERROR));
            }
            if !first {
                self.out.push(b',');
            }
            first = false;
            serde_json::to_writer(&mut *self.out, key.as_ref()).map_err(A::Error::custom)?;
            self.out.push(b':');
            if let Err(dup) = seen.insert(key) {
                return Err(A::Error::custom(format!("duplicate JSON object key {dup:?}")));
            }
            map.next_value_seed(CompactSeed { out: self.out })?;
        }
        self.out.push(b'}');
        Ok(())
    }
}

struct SeqItem<'a> {
    first: &'a mut bool,
    out: &'a mut Vec<u8>,
}

impl<'de> DeserializeSeed<'de> for SeqItem<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        if !*self.first {
            self.out.push(b',');
        }
        *self.first = false;
        CompactSeed { out: self.out }.deserialize(deserializer)
    }
}

/// Borrows unescaped JSON object keys directly from the input slice.
struct KeyStr<'de>(Cow<'de, str>);

impl<'de> Deserialize<'de> for KeyStr<'de> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct KeyVisitor;
        impl<'de> Visitor<'de> for KeyVisitor {
            type Value = KeyStr<'de>;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a string")
            }

            fn visit_borrowed_str<E: serde::de::Error>(self, v: &'de str) -> Result<Self::Value, E> {
                Ok(KeyStr(Cow::Borrowed(v)))
            }

            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Ok(KeyStr(Cow::Owned(v.to_owned())))
            }
        }
        deserializer.deserialize_str(KeyVisitor)
    }
}

/// Tracks seen keys for one JSON object without heap allocation up to `SMALL_OBJECT_KEYS`.
enum SeenKeys<'de> {
    Small { keys: [Cow<'de, str>; SMALL_OBJECT_KEYS], len: usize },
    Large(HashSet<Cow<'de, str>>),
}

impl<'de> SeenKeys<'de> {
    fn new() -> Self {
        Self::Small { keys: [const { Cow::Borrowed("") }; SMALL_OBJECT_KEYS], len: 0 }
    }

    fn insert(&mut self, key: Cow<'de, str>) -> Result<(), Cow<'de, str>> {
        match self {
            Self::Small { keys, len } => {
                if keys[..*len].iter().any(|existing| existing == &key) {
                    return Err(key);
                }
                if *len < SMALL_OBJECT_KEYS {
                    keys[*len] = key;
                    *len += 1;
                    return Ok(());
                }
                let mut set = HashSet::with_capacity(SMALL_OBJECT_KEYS * 2);
                for slot in keys.iter_mut() {
                    set.insert(std::mem::take(slot));
                }
                set.insert(key);
                *self = Self::Large(set);
                Ok(())
            }
            Self::Large(set) => match set.replace(key) {
                None => Ok(()),
                Some(dup) => Err(dup),
            },
        }
    }
}

/// Rejects JSON text that contains an integer literal outside the `i64` and `u64`
/// ranges, which `serde_json` would round to `f64`.
pub fn reject_inexact_integers(text: &[u8]) -> Result<(), String> {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compact_accepts_the_same_text_as_the_tree_parser() {
        for text in [
            "{ \"b\" : 1.50,\n \"a\": [ 1, null, true, \"x\\ny\" ] }",
            "18446744073709551615",
            "-9223372036854775808",
            "-0",
            "1e2",
            "1e400",
            r#""\ud800""#,
            r#"[{"$serde_json::private::RawValue":1}]"#,
            r#"{"\u0024serde_json::private::RawValue" : 1}"#,
            r#"["$serde_json::private::RawValue","\"$serde_json::private::RawValue\":"]"#,
            r#"{"foo\"$serde_json::private::RawValue":1}"#,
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
    fn compact_rejects_duplicate_object_keys() {
        for dup in [
            r#"{"a":1,"a":2}"#,
            r#"{"":1,"":2}"#,
            r#"{"\u0061":1,"a":2}"#,
            r#"{"outer":{"x":1,"y":2,"x":3}}"#,
            r#"{"a":1,"b":2,"c":3,"d":4,"e":5,"f":6,"g":7,"h":8,"a":9}"#,
            r#"{"a":1,"b":2,"c":3,"d":4,"e":5,"f":6,"g":7,"h":8,"i":9,"a":10}"#,
            r#"{"\u0061":1,"b":2,"c":3,"d":4,"e":5,"f":6,"g":7,"h":8,"i":9,"a":10}"#,
        ] {
            let err = compact(dup).unwrap_err();
            assert!(err.to_string().contains("duplicate JSON object key"), "{dup}: {err}");
        }
        // Sibling and nested objects may reuse the same key names.
        for ok in [
            r#"[{"a":1},{"a":2}]"#,
            r#"{"a":{"a":{"a":1}}}"#,
            r#"{"":1,"a":2}"#,
            r#"{"a":1,"b":2,"c":3,"d":4,"e":5,"f":6,"g":7,"h":8}"#,
            r#"{"a":1,"b":2,"c":3,"d":4,"e":5,"f":6,"g":7,"h":8,"":9}"#,
            &format!("{{{}}}", (0..40).map(|i| format!(r#""k{i}":{i}"#)).collect::<Vec<_>>().join(",")),
        ] {
            assert!(compact(ok).is_ok(), "{ok}");
        }
        let big_dup =
            format!("{{{},\"k0\":99}}", (0..40).map(|i| format!(r#""k{i}":{i}"#)).collect::<Vec<_>>().join(","));
        assert!(compact(&big_dup).unwrap_err().to_string().contains("duplicate JSON object key"));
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
