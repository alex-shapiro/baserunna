//! Transaction operations and their results.
//!
//! Keys and values are encoded as UTF-8 strings or as padded standard base64.
//! If a response uses `utf8` encoding and a byte slice is not valid UTF-8, the server omits the
//! plain field and writes base64 to the corresponding `_b64` field.

use crate::{BlobMeta, Empty, is_false, json, json_body, present};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value as Json;
use serde_json::value::RawValue;
use std::collections::BTreeMap;

/// Maximum number of items in a page of a `scan`, `query_rows`, or `read_stream` result.
pub const PAGE_MAX: usize = 1000;

/// Maximum number of operations in a request.
pub const TXN_MAX_OPS: usize = 10_000;

/// Maximum number of headers on a stream record.
pub const STREAM_HEADERS_MAX: usize = 64;

/// Transaction operation, such as `{"get": {"key": "k"}}`. Key and value fields use the transaction's
/// [`Encoding`](crate::Encoding).
///
/// Rows, records, events, row keys, and filters are JSON text. The server parses the text when it runs
/// the operation.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Op {
    Get {
        key: String,
    },
    /// Reads keys matching `prefix` or in `[start, end)`.
    Scan {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        prefix: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        start: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        end: Option<String>,
        /// Maximum number of items, defaulting to 100.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit: Option<usize>,
        #[serde(default, skip_serializing_if = "is_false")]
        reverse: bool,
        /// If true, omits values from the returned items.
        #[serde(default, skip_serializing_if = "is_false")]
        keys_only: bool,
        /// `next_cursor` from the previous page.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cursor: Option<String>,
    },
    /// Writes `value` or a staged `blob_id` to `key`.
    Put {
        key: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        value: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        blob_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ttl_ms: Option<u64>,
    },
    Delete {
        key: String,
    },
    /// Copies the value of `from` to `to`, or fails with `precondition_failed` if `from` is
    /// absent.
    Copy {
        from: String,
        to: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ttl_ms: Option<u64>,
    },
    /// Deletes keys matching `prefix` or in `[start, end)`.
    DeleteRange {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        prefix: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        start: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        end: Option<String>,
    },
    /// Requires `key` to satisfy all specified conditions, or aborts with `precondition_failed`.
    Check {
        key: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        exists: Option<bool>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        version: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        value: Option<String>,
    },
    /// Adds `by` to the base-10 integer at `key`. Treats an absent key as 0.
    Increment {
        key: String,
        #[serde(default = "default_increment")]
        by: i64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ttl_ms: Option<u64>,
    },
    GetRow {
        table: String,
        pk: Box<RawValue>,
    },
    InsertRow {
        table: String,
        row: Box<RawValue>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ttl_ms: Option<u64>,
    },
    UpsertRow {
        table: String,
        row: Box<RawValue>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ttl_ms: Option<u64>,
    },
    UpdateRow {
        table: String,
        pk: Box<RawValue>,
        set: Box<RawValue>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ttl_ms: Option<u64>,
    },
    DeleteRow {
        table: String,
        pk: Box<RawValue>,
    },
    UpdateRows {
        table: String,
        /// JSON text of a [`Selection`].
        #[serde(rename = "where")]
        selection: Box<RawValue>,
        set: Box<RawValue>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ttl_ms: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit: Option<usize>,
    },
    DeleteRows {
        table: String,
        /// JSON text of a [`Selection`].
        #[serde(rename = "where")]
        selection: Box<RawValue>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit: Option<usize>,
    },
    QueryRows {
        table: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        index: Option<String>,
        /// JSON text of an array with the values of the leading key columns.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        eq: Option<Box<RawValue>>,
        /// JSON text of a [`RangeSpec`].
        #[serde(default, skip_serializing_if = "Option::is_none")]
        range: Option<Box<RawValue>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        filter: Option<Box<RawValue>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit: Option<usize>,
        #[serde(default, skip_serializing_if = "is_false")]
        reverse: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cursor: Option<String>,
    },
    Append {
        stream: String,
        /// JSON text of an array of [`NewRecord`].
        records: Box<RawValue>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        expect_seq: Option<u64>,
        #[serde(default, skip_serializing_if = "is_false")]
        create: bool,
    },
    ReadStream(ReadStream),
    StreamInfo {
        stream: String,
    },
    TrimStream {
        stream: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        before_seq: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        before_time: Option<u64>,
    },
    GetConsumer {
        stream: String,
        consumer: String,
    },
    SetConsumer {
        stream: String,
        consumer: String,
        seq: u64,
    },
    InsertEvents {
        table: String,
        /// JSON text of an array of events.
        rows: Box<RawValue>,
    },
    /// JSON text of an object with `table` and the fields of an event query.
    QueryEvents(Box<RawValue>),
    DeleteEvents {
        table: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        from: Option<Box<RawValue>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        to: Option<Box<RawValue>>,
        #[serde(rename = "where")]
        filter: Box<RawValue>,
    },
}

/// Deserializes an array of operations. Fails after [`TXN_MAX_OPS`] operations, before a list of small
/// operations fills the memory.
pub(crate) fn deserialize_ops<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<Op>, D::Error> {
    use serde::de::Error;
    let ops = <&RawValue>::deserialize(deserializer)?;
    let ops = json::array_items(ops).ok_or_else(|| D::Error::custom("ops must be an array"))?;
    let parse = |(i, op): (usize, serde_json::Result<&RawValue>)| {
        if i == TXN_MAX_OPS {
            return Err(D::Error::custom(format!("too many ops (max {TXN_MAX_OPS})")));
        }
        op.and_then(|op| serde_json::from_str(op.get())).map_err(|e| D::Error::custom(format!("op {i}: {e}")))
    };
    json::split_values(ops).enumerate().map(parse).collect()
}

fn default_increment() -> i64 {
    1
}

impl Op {
    pub fn is_write(&self) -> bool {
        match self {
            Op::Get { .. }
            | Op::Scan { .. }
            | Op::Check { .. }
            | Op::GetRow { .. }
            | Op::QueryRows { .. }
            | Op::ReadStream(_)
            | Op::StreamInfo { .. }
            | Op::GetConsumer { .. }
            | Op::QueryEvents(_) => false,
            Op::Put { .. }
            | Op::Delete { .. }
            | Op::Copy { .. }
            | Op::DeleteRange { .. }
            | Op::Increment { .. }
            | Op::InsertRow { .. }
            | Op::UpsertRow { .. }
            | Op::UpdateRow { .. }
            | Op::DeleteRow { .. }
            | Op::UpdateRows { .. }
            | Op::DeleteRows { .. }
            | Op::Append { .. }
            | Op::TrimStream { .. }
            | Op::SetConsumer { .. }
            | Op::InsertEvents { .. }
            | Op::DeleteEvents { .. } => true,
        }
    }
}

/// Rows matching an equality prefix and an optional range over the primary key or `index`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Selection {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index: Option<String>,
    /// Values of the leading key columns.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub eq: Vec<Json>,
    /// Bounds on the key column after `eq`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub range: Option<RangeSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<Json>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RangeSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gt: Option<Json>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gte: Option<Json>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lt: Option<Json>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lte: Option<Json>,
}

/// Stream record to append. Set either `value` or `json`. `value` uses the request
/// [`Encoding`](crate::Encoding).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NewRecord {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
    /// JSON text of the body. The text `null` is a body.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "present")]
    pub json: Option<Box<RawValue>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty", deserialize_with = "deserialize_headers")]
    pub headers: BTreeMap<String, String>,
}

fn deserialize_headers<'de, D: Deserializer<'de>>(deserializer: D) -> Result<BTreeMap<String, String>, D::Error> {
    json::deserialize_bounded_map(deserializer, STREAM_HEADERS_MAX, "a record has at most 64 headers")
}

/// Stream read parameters. Specify at most one start position: `from_seq`, `from_time`, `tail`,
/// or `consumer`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadStream {
    pub stream: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_seq: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_time: Option<u64>,
    /// Starts at the last `tail` records.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tail: Option<u64>,
    /// Starts at this consumer's cursor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consumer: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub until_seq: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub until_time: Option<u64>,
    /// Reads backward from the end of the range, newest records first.
    #[serde(default, skip_serializing_if = "is_false")]
    pub reverse: bool,
    /// Maximum number of records, defaulting to 100 and at most [`PAGE_MAX`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<usize>,
    /// Maximum total body bytes to return.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<Box<RawValue>>,
    /// Maximum number of records to scan before returning.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scan_limit: Option<usize>,
}

/// Result of a transaction operation.
///
/// Deserialization stores each untagged JSON element as [`OpResult::Raw`]. Call
/// [`OpResult::decode`] to parse it into the result type for the operation.
#[derive(Clone, Debug, Serialize)]
#[serde(untagged)]
pub enum OpResult {
    Get(GetResult),
    Scan(ScanResult),
    /// Result of `put`, `delete`, `copy`, `delete_range`, `check`, `insert_row`, `upsert_row`,
    /// `trim_stream`, and `set_consumer`.
    Done(Empty),
    Increment(IncrementResult),
    GetRow(RowResult),
    QueryRows(RowsResult),
    /// Result of `update_row` and `delete_row`.
    Found(FoundResult),
    /// Result of `update_rows`, `delete_rows`, and `insert_events`.
    Count(CountResult),
    Append(AppendResult),
    ReadStream(RecordsResult),
    StreamInfo(StreamState),
    GetConsumer(ConsumerResult),
    QueryEvents(Json),
    DeleteEvents(DeletedResult),
    Raw(Box<RawValue>),
}

impl OpResult {
    pub fn decode<T: serde::de::DeserializeOwned>(&self) -> Result<T, String> {
        let parsed = match self {
            OpResult::Raw(raw) => serde_json::from_str(raw.get()),
            other => serde_json::to_value(other).and_then(serde_json::from_value),
        };
        parsed.map_err(|err| err.to_string())
    }
}

impl<'de> Deserialize<'de> for OpResult {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<OpResult, D::Error> {
        Box::<RawValue>::deserialize(deserializer).map(OpResult::Raw)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GetResult {
    pub found: bool,
    /// Value, omitted if the value is a blob larger than `json_value_max`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value_b64: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blob: Option<BlobMeta>,
    /// Key version if `found` is true, or `Some(None)` if the key was written earlier in the same
    /// transaction.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "present")]
    pub version: Option<Option<u64>>,
    /// Expiration time in milliseconds since the Unix epoch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<u64>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanResult {
    pub items: Vec<ScanItem>,
    pub next_cursor: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScanItem {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_b64: Option<String>,
    /// Value, omitted if `keys_only` is true or if the value is a blob larger than
    /// `json_value_max`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value_b64: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blob: Option<BlobMeta>,
    /// Key version, or `None` if the key was written earlier in the same transaction.
    pub version: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<u64>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct IncrementResult {
    pub value: i64,
}

/// Result of a `get_row` operation.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct RowResult<R = Json> {
    pub found: bool,
    #[serde(default = "default_none", skip_serializing_if = "Option::is_none")]
    pub row: Option<R>,
    /// Expiration time in milliseconds since the Unix epoch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<u64>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct RowsResult<R = Json> {
    pub rows: Vec<R>,
    /// `cursor` for the next page, or `None` if this is the last page.
    pub next_cursor: Option<String>,
}

fn default_none<T>() -> Option<T> {
    None
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FoundResult {
    pub found: bool,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CountResult {
    pub count: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AppendResult {
    pub count: u64,
    /// Sequence number of the first appended record, set once the transaction is committed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_seq: Option<u64>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct RecordsResult<J = Json> {
    pub records: Vec<StreamRecord<J>>,
    /// Next `from_seq` of a forward read, or next `until_seq` of a reverse read.
    pub next_seq: u64,
    /// True if the read reached the end of its range.
    pub done: bool,
}

/// Stream record returned by a read or query.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(bound(deserialize = "J: Deserialize<'de>"))]
pub struct StreamRecord<J = Json> {
    pub seq: u64,
    /// Append time in milliseconds since the Unix epoch.
    pub time: u64,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, String>,
    #[serde(default = "default_none", skip_serializing_if = "Option::is_none", deserialize_with = "present")]
    pub json: Option<J>,
    /// Text body in the request `encoding`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
    /// Base64 body if the request `encoding` is `utf8` and the body is not valid UTF-8.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value_b64: Option<String>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamState {
    pub first_seq: u64,
    pub next_seq: u64,
    pub bytes: u64,
    /// Append time of the first retained record, or `None` if the stream is empty.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_time: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_time: Option<u64>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsumerResult {
    pub found: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq: Option<u64>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeletedResult {
    pub deleted: u64,
}

json_body!(GetResult, ScanResult);
