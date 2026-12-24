#![no_main]
//! Verifies that the JSON operation, query, and metadata parsers do not panic.
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let _ = serde_json::from_slice::<baserunna_api::OpsRequest>(data);
    if let Ok(records) = serde_json::from_slice::<&serde_json::value::RawValue>(data) {
        let _ = baserunna_storage::stream::parse_records(records, baserunna_api::Encoding::Utf8);
    }
    if let Ok(query) = serde_json::from_slice(data) {
        let _ = baserunna_storage::events::query::Query::parse(query);
    }
    let _ = serde_json::from_slice::<baserunna_storage::table::Query>(data);
    let _ = serde_json::from_slice::<baserunna_api::NewTable>(data);
    let _ = serde_json::from_slice::<baserunna::meta::MetaCmd>(data);
});
