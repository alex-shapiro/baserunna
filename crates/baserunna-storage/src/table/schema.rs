//! Table schemas, datums, and row encoding.

use super::tuple::Key;
use crate::engine::BlobRef;
use baserunna_api as api;
use baserunna_api::b64;
use baserunna_util::codec::{DResult, DecodeError, Reader, Writer};
use baserunna_util::error::{Error, Result};
use baserunna_util::json::{compact, reject_reserved_key};
use serde::{Deserialize, Serialize};
use serde_json::Value as Json;
use serde_json::value::RawValue;
use std::collections::BTreeMap;
use std::sync::OnceLock;

/// Stored column type.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ColType {
    String,
    Int,
    Float,
    Bool,
    Bytes,
    Json,
    Blob,
}

impl ColType {
    pub const ALL: [ColType; 7] =
        [ColType::String, ColType::Int, ColType::Float, ColType::Bool, ColType::Bytes, ColType::Json, ColType::Blob];

    pub fn name(self) -> &'static str {
        match self {
            ColType::String => "string",
            ColType::Int => "int",
            ColType::Float => "float",
            ColType::Bool => "bool",
            ColType::Bytes => "bytes",
            ColType::Json => "json",
            ColType::Blob => "blob",
        }
    }

    pub fn indexable(self) -> bool {
        !matches!(self, ColType::Json | ColType::Blob)
    }

    /// Converts [`api::ColumnType`] into [`ColType`].
    pub fn from_api(t: api::ColumnType) -> Result<ColType> {
        let names = || ColType::ALL.map(ColType::name).join(", ");
        ColType::ALL
            .into_iter()
            .find(|c| c.to_api() == t)
            .ok_or_else(|| Error::invalid(format!("a column type is one of {}", names())))
    }

    pub fn to_api(self) -> api::ColumnType {
        match self {
            ColType::String => api::ColumnType::String,
            ColType::Int => api::ColumnType::Int,
            ColType::Float => api::ColumnType::Float,
            ColType::Bool => api::ColumnType::Bool,
            ColType::Bytes => api::ColumnType::Bytes,
            ColType::Json => api::ColumnType::Json,
            ColType::Blob => api::ColumnType::Blob,
        }
    }
}

/// Lifecycle state of a secondary index.
///
/// Row writes update indexes in both states. Only `Ready` indexes serve queries.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum IndexState {
    #[default]
    Ready,
    /// Backfill from existing table rows is in progress.
    Building,
}

impl IndexState {
    pub fn to_api(self) -> api::IndexState {
        match self {
            IndexState::Ready => api::IndexState::Ready,
            IndexState::Building => api::IndexState::Building,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Column {
    pub id: u32,
    pub name: String,
    #[serde(rename = "type")]
    pub ty: ColType,
    pub nullable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default: Option<Json>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexDef {
    pub id: u32,
    pub name: String,
    pub columns: Vec<String>,
    pub unique: bool,
    #[serde(default)]
    pub state: IndexState,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TableSchema {
    pub id: u32,
    pub name: String,
    pub columns: Vec<Column>,
    pub primary_key: Vec<String>,
    pub indexes: Vec<IndexDef>,
    pub next_column_id: u32,
    pub next_index_id: u32,
}

/// JSON column value stored as text and parsed on the first call to `value`.
#[derive(Clone, Debug)]
pub struct JsonDoc {
    text: Box<RawValue>,
    value: OnceLock<Json>,
}

impl JsonDoc {
    /// Validates `text` and removes its whitespace.
    pub fn parse(text: &str) -> serde_json::Result<JsonDoc> {
        let text = RawValue::from_string(compact(text)?)?;
        Ok(JsonDoc { text, value: OnceLock::new() })
    }

    /// Returns the stored compact JSON text.
    pub fn raw(&self) -> &RawValue {
        &self.text
    }

    /// Returns `true` for an object or an array. Does not parse the text.
    pub fn is_container(&self) -> bool {
        self.text.get().starts_with(['{', '['])
    }

    pub fn value(&self) -> &Json {
        self.value.get_or_init(|| serde_json::from_str(self.text.get()).expect("rows contain only valid JSON"))
    }

    /// Frees the parsed value and keeps the text.
    pub fn free_value(&mut self) {
        self.value.take();
    }
}

impl TryFrom<Json> for JsonDoc {
    type Error = serde_json::Error;

    fn try_from(value: Json) -> serde_json::Result<JsonDoc> {
        reject_reserved_key(&value)?;
        let text = serde_json::value::to_raw_value(&value)?;
        Ok(JsonDoc { text, value: value.into() })
    }
}

impl PartialEq for JsonDoc {
    fn eq(&self, other: &JsonDoc) -> bool {
        self.value() == other.value()
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Datum {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
    Bytes(Vec<u8>),
    Json(JsonDoc),
    Blob(BlobRef),
}

impl Serialize for Datum {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        match self {
            Datum::Null => serializer.serialize_unit(),
            Datum::Bool(b) => serializer.serialize_bool(*b),
            Datum::Int(i) => serializer.serialize_i64(*i),
            Datum::Float(f) => serializer.serialize_f64(*f),
            Datum::Str(s) => serializer.serialize_str(s),
            Datum::Bytes(b) => serializer.serialize_str(&b64::encode(b)),
            Datum::Json(j) => j.raw().serialize(serializer),
            Datum::Blob(r) => crate::ops::blob_meta(r).serialize(serializer),
        }
    }
}

impl Datum {
    pub fn to_key(&self) -> Option<Key> {
        Some(match self {
            Datum::Null => Key::Null,
            Datum::Bool(b) => Key::Bool(*b),
            Datum::Int(i) => Key::Int(*i),
            Datum::Float(f) => Key::Float(*f),
            Datum::Str(s) => Key::Str(s.clone()),
            Datum::Bytes(b) => Key::Bytes(b.clone()),
            Datum::Json(_) | Datum::Blob(_) => return None,
        })
    }

    pub fn from_key(k: Key) -> Datum {
        match k {
            Key::Null => Datum::Null,
            Key::Bool(b) => Datum::Bool(b),
            Key::Int(i) => Datum::Int(i),
            Key::Float(f) => Datum::Float(f),
            Key::Str(s) => Datum::Str(s),
            Key::Bytes(b) => Datum::Bytes(b),
        }
    }

    pub fn is_null(&self) -> bool {
        matches!(self, Datum::Null)
    }
}

/// Convert a JSON value to a datum of `ty`. Blob columns return the staged
/// blob ID as `Datum::Str`.
pub fn datum_from_json(ty: ColType, v: &Json, col: &str) -> Result<Datum> {
    if v.is_null() {
        return Ok(Datum::Null);
    }
    let bad = || Error::invalid(format!("column {col:?} expects {ty:?}, got {v}"));
    Ok(match ty {
        ColType::String => Datum::Str(v.as_str().ok_or_else(bad)?.to_string()),
        ColType::Int => Datum::Int(v.as_i64().ok_or_else(bad)?),
        ColType::Float => {
            let f = v.as_f64().ok_or_else(bad)?;
            if !f.is_finite() {
                return Err(bad());
            }
            Datum::Float(f)
        }
        ColType::Bool => Datum::Bool(v.as_bool().ok_or_else(bad)?),
        ColType::Bytes => Datum::Bytes(b64::decode(v.as_str().ok_or_else(bad)?).ok_or_else(bad)?),
        ColType::Json => Datum::Json(v.clone().try_into().map_err(|e| Error::invalid(format!("column {col:?}: {e}")))?),
        ColType::Blob => Datum::Str(v.as_str().ok_or_else(bad)?.to_string()),
    })
}

/// Converts the JSON text of a column value to a datum of `ty`.
pub fn datum_from_text(ty: ColType, text: &str, col: &str) -> Result<Datum> {
    let invalid = |e: serde_json::Error| Error::invalid(format!("column {col:?}: invalid JSON: {e}"));
    if ty == ColType::Json && text != "null" {
        return JsonDoc::parse(text).map(Datum::Json).map_err(invalid);
    }
    if text.starts_with(['{', '[']) {
        return Err(Error::invalid(format!("column {col:?} expects {ty:?}, got an object or an array")));
    }
    datum_from_json(ty, &serde_json::from_str(text).map_err(invalid)?, col)
}

/// Convert a JSON value to an indexable [`Key`] for `ty`.
pub fn key_from_json(ty: ColType, v: &Json, col: &str) -> Result<Key> {
    if !ty.indexable() {
        return Err(Error::invalid(format!("column {col:?} is not indexable")));
    }
    datum_from_json(ty, v, col)?.to_key().ok_or_else(|| Error::invalid("not indexable"))
}

pub fn valid_ident(s: &str) -> bool {
    let mut it = s.chars();
    matches!(it.next(), Some(c) if c.is_ascii_alphabetic() || c == '_')
        && s.len() <= 64
        && it.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

pub(crate) const MAX_COLUMNS: usize = 256;

impl TableSchema {
    pub fn column(&self, name: &str) -> Option<&Column> {
        self.columns.iter().find(|c| c.name == name)
    }

    pub fn index(&self, name: &str) -> Option<&IndexDef> {
        self.indexes.iter().find(|i| i.name == name)
    }

    pub fn validate(&self) -> Result<()> {
        if !valid_ident(&self.name) {
            return Err(Error::invalid(format!("invalid table name {:?}", self.name)));
        }
        if self.columns.is_empty() || self.columns.len() > MAX_COLUMNS {
            return Err(Error::invalid(format!("a table needs 1..={MAX_COLUMNS} columns")));
        }
        let mut seen = std::collections::BTreeSet::new();
        for c in &self.columns {
            if !valid_ident(&c.name) {
                return Err(Error::invalid(format!("invalid column name {:?}", c.name)));
            }
            if !seen.insert(c.name.as_str()) {
                return Err(Error::invalid(format!("duplicate column {:?}", c.name)));
            }
            if let Some(d) = &c.default {
                if c.ty == ColType::Blob {
                    return Err(Error::invalid("blob columns cannot have defaults"));
                }
                datum_from_json(c.ty, d, &c.name)?;
            }
        }
        if self.primary_key.is_empty() || self.primary_key.len() > 8 {
            return Err(Error::invalid("primary key needs 1..=8 columns"));
        }
        let mut pk_seen = std::collections::BTreeSet::new();
        for p in &self.primary_key {
            let c = self.column(p).ok_or_else(|| Error::invalid(format!("primary key column {p:?} does not exist")))?;
            if !c.ty.indexable() {
                return Err(Error::invalid(format!("primary key column {p:?} is not indexable")));
            }
            if c.nullable {
                return Err(Error::invalid(format!("primary key column {p:?} must not be nullable")));
            }
            if !pk_seen.insert(p) {
                return Err(Error::invalid("duplicate primary key column"));
            }
        }
        let mut idx_names = std::collections::BTreeSet::new();
        for i in &self.indexes {
            self.validate_index(i)?;
            if !idx_names.insert(i.name.as_str()) {
                return Err(Error::invalid(format!("duplicate index {:?}", i.name)));
            }
        }
        Ok(())
    }

    pub fn validate_index(&self, i: &IndexDef) -> Result<()> {
        if !valid_ident(&i.name) {
            return Err(Error::invalid(format!("invalid index name {:?}", i.name)));
        }
        if i.columns.is_empty() || i.columns.len() > 8 {
            return Err(Error::invalid("an index needs 1..=8 columns"));
        }
        let mut seen = std::collections::BTreeSet::new();
        for c in &i.columns {
            let col = self.column(c).ok_or_else(|| Error::invalid(format!("index column {c:?} does not exist")))?;
            if !col.ty.indexable() {
                return Err(Error::invalid(format!("column {c:?} is not indexable")));
            }
            if !seen.insert(c) {
                return Err(Error::invalid("duplicate index column"));
            }
        }
        Ok(())
    }

    pub fn to_api(&self) -> baserunna_api::Table {
        let column = |c: &Column| baserunna_api::Column {
            name: c.name.clone(),
            ty: c.ty.to_api(),
            nullable: c.nullable,
            default: c.default.clone(),
        };
        let index = |i: &IndexDef| baserunna_api::Index {
            name: i.name.clone(),
            columns: i.columns.clone(),
            unique: i.unique,
            state: i.state.to_api(),
        };
        baserunna_api::Table {
            name: self.name.clone(),
            columns: self.columns.iter().map(column).collect(),
            primary_key: self.primary_key.clone(),
            indexes: self.indexes.iter().map(index).collect(),
        }
    }

    pub fn to_json(&self) -> Json {
        serde_json::to_value(self.to_api()).expect("table schemas serialize")
    }
}

/// Map from column ID to datum. Blob columns are stored in separate KV entries.
pub type Row = BTreeMap<u32, Datum>;

const D_BOOL: u8 = 1;
const D_INT: u8 = 2;
const D_FLOAT: u8 = 3;
const D_STR: u8 = 4;
const D_BYTES: u8 = 5;
const D_JSON: u8 = 6;

pub fn encode_row(row: &Row) -> Vec<u8> {
    let mut w = Writer::new();
    let stored: Vec<(&u32, &Datum)> = row.iter().filter(|(_, d)| !matches!(d, Datum::Null | Datum::Blob(_))).collect();
    w.u8(1);
    w.varint(stored.len() as u64);
    for (id, d) in stored {
        w.varint(*id as u64);
        match d {
            Datum::Bool(b) => {
                w.u8(D_BOOL);
                w.bool(*b);
            }
            Datum::Int(i) => {
                w.u8(D_INT);
                w.u64(*i as u64);
            }
            Datum::Float(f) => {
                w.u8(D_FLOAT);
                w.u64(f.to_bits());
            }
            Datum::Str(s) => {
                w.u8(D_STR);
                w.str(s);
            }
            Datum::Bytes(b) => {
                w.u8(D_BYTES);
                w.bytes(b);
            }
            Datum::Json(j) => {
                w.u8(D_JSON);
                w.str(j.text.get());
            }
            Datum::Null | Datum::Blob(_) => unreachable!("filtered above"),
        }
    }
    w.into_inner()
}

pub fn decode_row(data: &[u8]) -> DResult<Row> {
    let mut r = Reader::new(data);
    if r.u8()? != 1 {
        return Err(DecodeError("unknown row format"));
    }
    let n = r.len(data.len())?;
    let mut row = Row::new();
    for _ in 0..n {
        let id = u32::try_from(r.varint()?).map_err(|_| DecodeError("bad column id"))?;
        let d = match r.u8()? {
            D_BOOL => Datum::Bool(r.bool()?),
            D_INT => Datum::Int(r.u64()? as i64),
            D_FLOAT => Datum::Float(f64::from_bits(r.u64()?)),
            D_STR => Datum::Str(r.string()?),
            D_BYTES => Datum::Bytes(r.bytes()?.to_vec()),
            D_JSON => Datum::Json(JsonDoc {
                text: RawValue::from_string(r.string()?).map_err(|_| DecodeError("bad stored json"))?,
                value: OnceLock::new(),
            }),
            _ => return Err(DecodeError("bad datum tag")),
        };
        row.insert(id, d);
    }
    if !r.is_empty() {
        return Err(DecodeError("row trailing data"));
    }
    Ok(row)
}

#[cfg(test)]
mod col_type_tests {
    use super::*;

    #[test]
    fn names_are_the_serialized_ones() {
        for t in ColType::ALL {
            assert_eq!(serde_json::to_value(t).unwrap(), Json::from(t.name()));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use baserunna_util::rng::Rng;
    use serde_json::json;

    #[test]
    fn row_roundtrip() {
        let mut row = Row::new();
        row.insert(1, Datum::Int(-5));
        row.insert(2, Datum::Str("héllo".into()));
        row.insert(3, Datum::Float(1.5));
        row.insert(4, Datum::Bytes(vec![0, 1, 255]));
        row.insert(5, Datum::Json(json!({"a": [1, 2]}).try_into().unwrap()));
        row.insert(6, Datum::Bool(true));
        row.insert(7, Datum::Null);
        let enc = encode_row(&row);
        let mut back = decode_row(&enc).unwrap();
        back.insert(7, Datum::Null);
        assert_eq!(back, row);
        let reserved = json!({"a": [{"$serde_json::private::RawValue": 1}]});
        assert!(JsonDoc::try_from(reserved).unwrap_err().to_string().contains("reserved"));
    }

    #[test]
    fn decode_row_garbage() {
        let mut r = Rng::new(8);
        for _ in 0..20000 {
            let n = r.usize(30);
            let mut d = r.bytes(n);
            if !d.is_empty() && r.chance(0.5) {
                d[0] = 1;
            }
            let _ = decode_row(&d);
        }
    }

    #[test]
    fn schema_validation() {
        let mut s = TableSchema {
            id: 1,
            name: "users".into(),
            columns: vec![
                Column { id: 1, name: "id".into(), ty: ColType::Int, nullable: false, default: None },
                Column { id: 2, name: "email".into(), ty: ColType::String, nullable: true, default: None },
                Column { id: 3, name: "meta".into(), ty: ColType::Json, nullable: true, default: None },
            ],
            primary_key: vec!["id".into()],
            indexes: vec![IndexDef {
                id: 1,
                name: "by_email".into(),
                columns: vec!["email".into()],
                unique: true,
                state: IndexState::Ready,
            }],
            next_column_id: 4,
            next_index_id: 2,
        };
        s.validate().unwrap();
        s.indexes.push(IndexDef {
            id: 2,
            name: "bad".into(),
            columns: vec!["meta".into()],
            unique: false,
            state: IndexState::Ready,
        });
        assert!(s.validate().is_err());
        s.indexes.pop();
        s.primary_key = vec!["email".into()];
        assert!(s.validate().is_err());
        assert!(valid_ident("_a1"));
        assert!(!valid_ident("1a"));
        assert!(!valid_ident("a-b"));
    }
}
