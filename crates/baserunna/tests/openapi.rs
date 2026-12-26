//! Verifies that the OpenAPI document is well-formed, all `$ref` targets exist,
//! and documented routes match the router's public routes.

use baserunna::sim::SimResponse;
use baserunna::sim::openapi_check::{check_response, doc, match_path, validate};
use baserunna_api::{Body, Op, OpsRequest};
use baserunna_storage::events::query::Query;
use serde_json::{Value, json};
use std::collections::{BTreeSet, HashMap};
use std::path::Path;

fn refs(v: &Value, out: &mut Vec<String>) {
    match v {
        Value::Object(m) => {
            for (k, x) in m {
                if k == "$ref"
                    && let Some(s) = x.as_str()
                {
                    out.push(s.to_string());
                }
                refs(x, out);
            }
        }
        Value::Array(a) => a.iter().for_each(|x| refs(x, out)),
        _ => {}
    }
}

#[test]
fn checked_in_document_is_current() {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../openapi.json");
    let on_disk = std::fs::read_to_string(&path).unwrap_or_default();
    assert!(
        on_disk == baserunna::api::openapi::document_json(),
        "openapi.json is stale: run `cargo run --example gen_openapi`"
    );
}

#[test]
fn document_is_well_formed() {
    let d = doc();
    assert_eq!(d["openapi"], "3.1.0");
    let mut rs = Vec::new();
    refs(d, &mut rs);
    assert!(!rs.is_empty());
    for r in rs {
        let ptr = r.trim_start_matches('#');
        assert!(d.pointer(ptr).is_some(), "dangling $ref {r}");
    }
    for (p, item) in d["paths"].as_object().unwrap() {
        for (m, op) in item.as_object().unwrap() {
            assert!(op["responses"].is_object(), "{m} {p} is missing responses");
            assert!(op["summary"].is_string(), "{m} {p} is missing summary");
        }
    }
}

fn api_endpoint(name: &str) -> (String, &'static str) {
    use baserunna_api::{self as api, Endpoint};
    fn of<E: Endpoint>() -> (String, &'static str) {
        (E::METHOD.as_str().to_ascii_lowercase(), E::ROUTE)
    }
    match name {
        "GetLimits" => of::<api::GetLimits>(),
        "SignUp" => of::<api::SignUp>(),
        "LogIn" => of::<api::LogIn>(),
        "GetMe" => of::<api::GetMe>(),
        "CreateOrg" => of::<api::CreateOrg>(),
        "AddMember" => of::<api::AddMember>(),
        "RemoveMember" => of::<api::RemoveMember>(),
        "CreateDb" => of::<api::CreateDb>(),
        "GetMetrics" => of::<api::GetMetrics>(),
        "ResetMetrics" => of::<api::ResetMetrics>(),
        "Txn" => of::<api::Txn>(),
        "BeginTxn" => of::<api::BeginTxn>(),
        "TxnOps" => of::<api::TxnOps>(),
        "CommitTxn" => of::<api::CommitTxn>(),
        "AbortTxn" => of::<api::AbortTxn>(),
        "GetCommit" => of::<api::GetCommit>(),
        "CreateTable" => of::<api::CreateTable>(),
        "ListTables" => of::<api::ListTables>(),
        "GetTable" => of::<api::GetTable>(),
        "Changes" => of::<api::Changes>(),
        "StageBlob" => of::<api::StageBlob>(),
        "ReadBlob" => of::<api::ReadBlob>(),
        "ListDbs" => of::<api::ListDbs>(),
        "GetDb" => of::<api::GetDb>(),
        "DeleteDb" => of::<api::DeleteDb>(),
        "CreateApiKey" => of::<api::CreateApiKey>(),
        "ListApiKeys" => of::<api::ListApiKeys>(),
        "DeleteApiKey" => of::<api::DeleteApiKey>(),
        "AddColumn" => of::<api::AddColumn>(),
        "AddIndex" => of::<api::AddIndex>(),
        "ListStreams" => of::<api::ListStreams>(),
        "CreateStream" => of::<api::CreateStream>(),
        "GetStream" => of::<api::GetStream>(),
        "AppendRecords" => of::<api::AppendRecords>(),
        "AppendLines" => of::<api::AppendLines>(),
        "ReadRecords" => of::<api::ReadRecords>(),
        "QueryRecords" => of::<api::QueryRecords>(),
        "GetValue" => of::<api::GetValue>(),
        "PutValue" => of::<api::PutValue>(),
        _ => panic!("add endpoint {name} to api_endpoint"),
    }
}

fn file_routes(path: &Path) -> BTreeSet<(String, String)> {
    let mut out = BTreeSet::new();
    let text = std::fs::read_to_string(path).unwrap();
    let text = text.split("\n#[cfg(test)]").next().unwrap();
    let consts: HashMap<&str, &str> = text
        .lines()
        .filter_map(|l| l.split_once("const ")?.1.split_once(": &str = \""))
        .map(|(name, v)| (name, v.trim_end_matches("\";")))
        .collect();
    for chunk in text.split(".endpoint::<api::").skip(1) {
        let name: String = chunk.chars().take_while(|c| c.is_alphanumeric()).collect();
        let (method, route) = api_endpoint(&name);
        out.insert((route.to_string(), method));
    }
    for chunk in text.split(".route(").skip(1) {
        let (arg, rest) = chunk.split_once(',').unwrap_or((chunk, ""));
        let arg = arg.trim();
        let typed = arg.strip_prefix("api::").and_then(|a| a.strip_suffix("::ROUTE"));
        let Some(path) = arg
            .strip_prefix('"')
            .map(|a| a.trim_end_matches('"'))
            .or_else(|| consts.get(arg).copied())
            .or_else(|| typed.map(|name| api_endpoint(name).1))
        else {
            continue;
        };
        let path = path.replace("{*key}", "{key}");
        if path.starts_with("/internal") {
            continue;
        }
        let rest: String = rest.chars().take_while(|c| *c != '\n').collect();
        for m in ["get", "post", "put", "patch", "delete"] {
            if rest.contains(&format!("{m}(")) {
                out.insert((path.clone(), m.to_string()));
            }
        }
    }
    out
}

fn router_routes() -> BTreeSet<(String, String)> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut out = BTreeSet::new();
    let mut files: Vec<_> = std::fs::read_dir(root.join("src/api")).unwrap().map(|e| e.unwrap().path()).collect();
    files.sort();
    for f in files.iter().filter(|f| f.extension().is_some_and(|x| x == "rs")) {
        out.extend(file_routes(f));
    }
    out
}

#[test]
fn documented_routes_match_router() {
    let d = doc();
    let mut documented = BTreeSet::new();
    for (p, item) in d["paths"].as_object().unwrap() {
        for m in item.as_object().unwrap().keys() {
            documented.insert((p.clone(), m.clone()));
        }
    }
    let routed = router_routes();
    assert!(routed.len() >= 40, "route parser found only {} routes", routed.len());
    let missing: Vec<_> = routed.difference(&documented).collect();
    let extra: Vec<_> = documented.difference(&routed).collect();
    assert!(missing.is_empty(), "undocumented routes: {missing:?}");
    assert!(extra.is_empty(), "nonexistent documented routes: {extra:?}");

    let api_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/api");
    let is_db_route = |(p, _): &(String, String)| p.starts_with("/v1/dbs/{db}");
    let server_db: BTreeSet<_> = file_routes(&api_dir.join("mod.rs")).into_iter().filter(is_db_route).collect();
    let mut worker_db = BTreeSet::new();
    for name in ["data.rs", "streams.rs", "events.rs"] {
        worker_db.extend(file_routes(&api_dir.join(name)).into_iter().filter(is_db_route));
    }
    let missing_on_server: Vec<_> = worker_db.difference(&server_db).collect();
    let extra_on_server: Vec<_> = server_db.difference(&worker_db).collect();
    assert!(missing_on_server.is_empty(), "worker DB routes missing from db_proxy_routes: {missing_on_server:?}");
    assert!(extra_on_server.is_empty(), "db_proxy_routes has routes missing from worker: {extra_on_server:?}");
}

fn resp(status: u16, body: Value) -> SimResponse {
    let mut h = http::HeaderMap::new();
    h.insert("content-type", "application/json".parse().unwrap());
    SimResponse { status, headers: h, body: bytes::Bytes::from(body.to_string()) }
}

#[test]
fn validator_catches_drift() {
    let db = |id: Value, extra: Option<(&str, Value)>| {
        let mut d = json!({"id": id, "name": "b", "org": null, "created_at": 1});
        if let Some((k, v)) = extra {
            d[k] = v;
        }
        resp(201, d)
    };
    assert!(check_response("POST", "/v1/dbs", &db(json!("a"), None)).is_ok());
    assert!(check_response("POST", "/v1/dbs", &db(json!(1), None)).is_err(), "mistyped field");
    assert!(check_response("POST", "/v1/dbs", &db(json!("a"), Some(("x", json!(1))))).is_err(), "extra field");
    let err = json!({"error": {"code": "not_found", "message": "m", "retryable": false}});
    assert!(check_response("GET", "/v1/dbs/x/kv/a%2Fb", &resp(404, err.clone())).is_ok());
    let bad = json!({"error": {"code": "nope", "message": "m", "retryable": false}});
    assert!(check_response("GET", "/v1/dbs/x", &resp(404, bad)).is_err());
    assert!(check_response("GET", "/v1/nope", &resp(404, err)).is_err());
    assert_eq!(match_path(doc(), "/v1/dbs/a/tables/t/rows/get").unwrap().0, "/v1/dbs/{db}/tables/{t}/rows/get");
    assert!(validate(doc(), &json!({"type": "integer"}), &json!(1.5), "$").is_err());
}

#[test]
fn op_schema_matches_accepted_ops() {
    let f = json!({"col": "a", "op": "eq", "value": 1});
    let accepted = [
        json!({"get": {"key": "k"}}),
        json!({"scan": {"prefix": "p", "start": "a", "end": "z", "limit": 10, "reverse": true,
            "keys_only": true, "cursor": "c"}}),
        json!({"put": {"key": "k", "value": "v", "ttl_ms": 1}}),
        json!({"delete": {"key": "k"}}),
        json!({"copy": {"from": "a", "to": "b", "ttl_ms": 1}}),
        json!({"delete_range": {"prefix": "p"}}),
        json!({"check": {"key": "k", "exists": true, "version": 1, "value": "v"}}),
        json!({"increment": {"key": "k", "by": 2, "ttl_ms": 1}}),
        json!({"get_row": {"table": "t", "pk": 1}}),
        json!({"insert_row": {"table": "t", "row": {"a": 1}, "ttl_ms": 1}}),
        json!({"upsert_row": {"table": "t", "row": {"a": 1}}}),
        json!({"update_row": {"table": "t", "pk": 1, "set": {"a": 2}}}),
        json!({"delete_row": {"table": "t", "pk": 1}}),
        json!({"update_rows": {"table": "t", "where": {"filter": f}, "set": {"a": 2}, "limit": 5}}),
        json!({"delete_rows": {"table": "t", "where": {}, "limit": 5}}),
        json!({"query_rows": {"table": "t", "index": "i", "eq": [1], "range": {"gt": 1}, "filter": f,
            "limit": 10, "reverse": true, "cursor": "c"}}),
        json!({"append": {"stream": "s", "records": [{"value": "x"}], "expect_seq": 1, "create": true}}),
        json!({"read_stream": {"stream": "s", "from_seq": 1, "until_seq": 9, "reverse": false, "limit": 5,
            "max_bytes": 100, "filter": {"field": "a", "op": "eq", "value": 1}, "scan_limit": 10}}),
        json!({"stream_info": {"stream": "s"}}),
        json!({"trim_stream": {"stream": "s", "before_seq": 3}}),
        json!({"get_consumer": {"stream": "s", "consumer": "c"}}),
        json!({"set_consumer": {"stream": "s", "consumer": "c", "seq": 1}}),
        json!({"insert_events": {"table": "e", "rows": [{"time": 1}]}}),
        json!({"query_events": {"table": "e", "from": 0, "to": "2026-01-01T00:00:00Z", "where": f,
            "group_by": ["a"], "aggregates": {"n": {"fn": "count"}}, "order_by": ["n"], "limit": 5}}),
        json!({"query_events": {"table": "e", "from": 0, "to": 1, "columns": ["a"], "cursor": "c"}}),
        json!({"delete_events": {"table": "e", "from": 0, "to": 1, "where": f}}),
    ];
    let rejected = [
        json!({"query_rows": {"table": "t", "consistency": "strong"}}),
        json!({"read_stream": {"stream": "s", "encoding": "base64"}}),
        json!({"query_events": {"table": "e", "from": 0, "to": 1, "consistency": "strong"}}),
        json!({"query_events": {"table": "e", "from": 0, "to": 1, "nope": 1}}),
    ];
    let schema = json!({"$ref": "#/components/schemas/Op"});
    let parse = |op: &Value| -> Result<(), String> {
        let request = OpsRequest::decode(json!({"ops": [op]}).to_string().into())?;
        if let Op::QueryEvents(query) = &request.ops[0] {
            let mut query: Value = serde_json::from_str(query.get()).unwrap();
            query.as_object_mut().unwrap().remove("table");
            Query::parse(query).map_err(|e| e.to_string())?;
        }
        Ok(())
    };
    for op in accepted {
        parse(&op).unwrap_or_else(|e| panic!("server rejects {op}: {e}"));
        validate(doc(), &schema, &op, "$").unwrap_or_else(|e| panic!("schema rejects {op}: {e}"));
    }
    for op in rejected {
        assert!(parse(&op).is_err(), "server accepts {op}");
        assert!(validate(doc(), &schema, &op, "$").is_err(), "schema accepts {op}");
    }
}
