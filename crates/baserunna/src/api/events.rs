//! HTTP routes for event tables (SPEC §4.8, §10).

use super::data::{
    PathMap, commit_hex, content_type, idempotency_header, one_idempotency_key, param, split_consistency,
};
use super::{DbCtx, JsonBody, Params, consistency_of, name_paging, with_read, with_txn};
use crate::node::Node;
use axum::Router;
use axum::extract::{Extension, Path, Request, State};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use baserunna_storage::engine::{Committed, Consistency};
use baserunna_storage::events::exec;
use baserunna_storage::events::query::{Filter, Query};
use baserunna_storage::events::schema::SkipIndex;
use baserunna_storage::events::{self, ColumnSpec, CreateEvents};
use baserunna_util::error::{Error, Result};
use http::StatusCode;
use serde::Deserialize;
use serde_json::value::RawValue;
use serde_json::{Value as Json, json};
use std::sync::Arc;

type J = axum::Json<Json>;

/// Returns `true` if a request is an event bulk insert or query, which can be
/// served by any node without forwarding to the lease holder.
pub(super) fn served_locally(method: &http::Method, path: &str) -> bool {
    matches!(event_rows_route(method, path).as_deref(), Some([] | ["query"]))
}

pub(super) fn is_query(method: &http::Method, path: &str) -> bool {
    matches!(event_rows_route(method, path).as_deref(), Some(["query"]))
}

fn event_rows_route<'a>(method: &http::Method, path: &'a str) -> Option<Vec<&'a str>> {
    let segs: Vec<&str> = path.trim_end_matches('/').split('/').collect();
    let route = method == http::Method::POST
        && segs.len() >= 7
        && segs[..3] == ["", "v1", "dbs"]
        && segs[4] == "events"
        && segs[6] == "rows";
    route.then(|| segs[7..].to_vec())
}

/// Default maximum snapshot staleness for event queries, in milliseconds.
pub(super) const QUERY_STALENESS_MS: u64 = 5_000;

pub fn routes() -> Router<Arc<Node>> {
    Router::new()
        .route("/v1/dbs/{db}/events", get(list).post(create))
        .route("/v1/dbs/{db}/events/{t}", get(info).patch(configure).delete(drop_table))
        .route("/v1/dbs/{db}/events/{t}/columns", post(add_column))
        .route("/v1/dbs/{db}/events/{t}/columns/{c}", delete(drop_column))
        .route("/v1/dbs/{db}/events/{t}/skip-indexes", post(add_skip_index))
        .route("/v1/dbs/{db}/events/{t}/skip-indexes/{c}", delete(drop_skip_index))
        .route("/v1/dbs/{db}/events/{t}/rows", post(insert))
        .route("/v1/dbs/{db}/events/{t}/rows/query", post(query))
        .route("/v1/dbs/{db}/events/{t}/rows/delete", post(delete_rows))
}

async fn list(Extension(ctx): Extension<DbCtx>, q: Params) -> Result<J> {
    let (prefix, limit, cursor) = name_paging(&q)?;
    let c = consistency_of(&q)?;
    let ((ts, next), v) = with_read!(ctx.db, c, |t| events::list(t, &prefix, limit, cursor.as_deref()).await);
    let tables: Vec<Json> = ts.iter().map(|s| s.to_json()).collect();
    Ok(axum::Json(json!({"tables": tables, "next_cursor": next, "version": v})))
}

async fn create(
    State(node): State<Arc<Node>>,
    Extension(ctx): Extension<DbCtx>,
    JsonBody(def): JsonBody<CreateEvents>,
) -> Result<Response> {
    let (s, v) = with_txn!(node, ctx, |t| events::create(t, &def).await);
    let mut out = s.to_json();
    out["version"] = json!(v);
    Ok((StatusCode::CREATED, axum::Json(out)).into_response())
}

async fn info(Extension(ctx): Extension<DbCtx>, Path(p): PathMap, q: Params) -> Result<J> {
    let name = param(&p, "t")?.to_string();
    let c = consistency_of(&q)?;
    let (out, v) = with_read!(ctx.db, c, |t| {
        let s = events::get_schema(t, &name).await?;
        let st = events::state(t, s.id).await?;
        let refs = events::refs(t, s.id).await?;
        Ok::<_, Error>(events::table_json(&s, &st, &refs))
    });
    let mut out = out;
    out["version"] = json!(v);
    Ok(axum::Json(out))
}

async fn configure(
    State(node): State<Arc<Node>>,
    Extension(ctx): Extension<DbCtx>,
    Path(p): PathMap,
    JsonBody(b): JsonBody<Json>,
) -> Result<J> {
    let name = param(&p, "t")?.to_string();
    let o = b.as_object().ok_or_else(|| Error::invalid("body must be a JSON object"))?;
    if let Some(k) = o.keys().find(|k| *k != "retention_ms") {
        return Err(Error::invalid(format!("unknown field {k:?}")));
    }
    let retention = match o.get("retention_ms") {
        None => return Err(Error::invalid("set retention_ms to a number or null")),
        Some(Json::Null) => None,
        Some(v) => Some(v.as_u64().ok_or_else(|| Error::invalid("retention_ms must be a number or null"))?),
    };
    let (s, v) = with_txn!(node, ctx, |t| events::set_retention(t, &name, retention).await);
    let mut out = s.to_json();
    out["version"] = json!(v);
    Ok(axum::Json(out))
}

async fn drop_table(State(node): State<Arc<Node>>, Extension(ctx): Extension<DbCtx>, Path(p): PathMap) -> Result<J> {
    let name = param(&p, "t")?.to_string();
    let ((), v) = with_txn!(node, ctx, |t| events::drop(t, &name).await);
    Ok(axum::Json(json!({"version": v})))
}

async fn add_column(
    State(node): State<Arc<Node>>,
    Extension(ctx): Extension<DbCtx>,
    Path(p): PathMap,
    JsonBody(c): JsonBody<ColumnSpec>,
) -> Result<J> {
    let name = param(&p, "t")?.to_string();
    let (s, v) = with_txn!(node, ctx, |t| events::add_column(t, &name, &c).await);
    let mut out = s.to_json();
    out["version"] = json!(v);
    Ok(axum::Json(out))
}

async fn drop_column(State(node): State<Arc<Node>>, Extension(ctx): Extension<DbCtx>, Path(p): PathMap) -> Result<J> {
    let (name, col) = (param(&p, "t")?.to_string(), param(&p, "c")?.to_string());
    let (s, v) = with_txn!(node, ctx, |t| events::drop_column(t, &name, &col).await);
    let mut out = s.to_json();
    out["version"] = json!(v);
    Ok(axum::Json(out))
}

async fn add_skip_index(
    State(node): State<Arc<Node>>,
    Extension(ctx): Extension<DbCtx>,
    Path(p): PathMap,
    JsonBody(i): JsonBody<SkipIndex>,
) -> Result<J> {
    let name = param(&p, "t")?.to_string();
    let (s, v) = with_txn!(node, ctx, |t| events::add_skip_index(t, &name, &i).await);
    let mut out = s.to_json();
    out["version"] = json!(v);
    Ok(axum::Json(out))
}

async fn drop_skip_index(
    State(node): State<Arc<Node>>,
    Extension(ctx): Extension<DbCtx>,
    Path(p): PathMap,
) -> Result<J> {
    let (name, col) = (param(&p, "t")?.to_string(), param(&p, "c")?.to_string());
    let (s, v) = with_txn!(node, ctx, |t| events::drop_skip_index(t, &name, &col).await);
    let mut out = s.to_json();
    out["version"] = json!(v);
    Ok(axum::Json(out))
}

/// Events in the body of a bulk insert.
enum BulkEvents<'a> {
    Array(&'a RawValue),
    Lines(&'a str),
}

impl BulkEvents<'_> {
    fn for_each(&self, mut on_event: impl FnMut(Json) -> Result<()>) -> Result<()> {
        match self {
            BulkEvents::Array(array) => events::for_each_event(array, on_event),
            BulkEvents::Lines(text) => {
                for (i, line) in text.lines().enumerate().filter(|(_, line)| !line.trim().is_empty()) {
                    on_event(events::parse_event(format_args!("line {}", i + 1), line)?)?;
                }
                Ok(())
            }
        }
    }
}

/// Returns the events and the `idempotency_key` in a bulk insert body.
fn parse_bulk_body<'a>(content_type: &str, data: &'a [u8]) -> Result<(BulkEvents<'a>, Option<String>)> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields, expecting = "{\"rows\": [...]}, an array of events, or NDJSON")]
    struct BulkBody<'a> {
        #[serde(borrow)]
        rows: &'a RawValue,
        idempotency_key: Option<String>,
    }

    baserunna_util::json::reject_inexact_integers(data).map_err(Error::invalid)?;
    let invalid = |e: serde_json::Error| Error::invalid(format!("invalid JSON body: {e}"));
    match content_type {
        "" | "application/json" => {
            let body: &RawValue = serde_json::from_slice(data).map_err(invalid)?;
            if body.get().starts_with('[') {
                return Ok((BulkEvents::Array(body), None));
            }
            let body: BulkBody = serde_json::from_str(body.get()).map_err(invalid)?;
            Ok((BulkEvents::Array(body.rows), body.idempotency_key))
        }
        "application/x-ndjson" | "application/jsonl" | "application/json-lines" => {
            let text = std::str::from_utf8(data).map_err(|_| Error::invalid("NDJSON must be UTF-8"))?;
            Ok((BulkEvents::Lines(text.strip_prefix('\u{feff}').unwrap_or(text)), None))
        }
        other => Err(Error::invalid(format!(
            "unsupported content type {other:?}: use application/json or application/x-ndjson"
        ))),
    }
}

async fn insert(
    State(node): State<Arc<Node>>,
    Extension(ctx): Extension<DbCtx>,
    Path(p): PathMap,
    req: Request,
) -> Result<Response> {
    ctx.require_write()?;
    let name = param(&p, "t")?.to_string();
    let ct = content_type(req.headers());
    let header_key = idempotency_header(req.headers())?;
    let limit = node.cfg.max_json_body;
    let data = axum::body::to_bytes(req.into_body(), limit)
        .await
        .map_err(|_| Error::TooLarge(format!("bulk inserts are limited to {limit} bytes")))?;
    // Extract the idempotency key first so a replay returns before validating rows.
    let (bulk_events, body_key) = parse_bulk_body(&ct, &data)?;
    let key = one_idempotency_key(header_key, body_key)?;
    let commit_id = super::commit_id_for(&node, &ctx, key.as_deref())?;
    if let Some(c) = super::earlier_attempt(&ctx, commit_id, key.as_deref()).await? {
        return inserted(&c, commit_id);
    }
    let (schema, _) = with_read!(ctx.db, Consistency::Strong, |t| events::get_schema(t, &name).await);
    let now = node.now_ms() as i64;
    // Encoded column defaults can expand small JSON objects up to ~5x.
    let mut valid = events::ValidRows::up_to((8 * data.len()).max(limit));
    bulk_events.for_each(|event| valid.push(&schema, &event, now))?;
    drop(data);
    if valid.is_empty() {
        return Err(Error::invalid("insert at least one event"));
    }
    let c = node
        .event_buffers()
        .submit(ctx.db.clone(), schema, valid, commit_id, ctx.deadline.instant())
        .await
        .map_err(|e| super::naming_commit(e, commit_id))?;
    inserted(&c, commit_id)
}

fn inserted(c: &Committed, commit_id: u64) -> Result<Response> {
    let Some(count) = c.inserted else {
        return Err(Error::invalid("the idempotency key was used by a request other than an event insert"));
    };
    let status = if c.replayed { StatusCode::OK } else { StatusCode::CREATED };
    let body = json!({
        "count": count, "version": c.version, "time": c.time_ms, "commit_id": commit_hex(commit_id),
        "replayed": c.replayed,
    });
    Ok((status, axum::Json(body)).into_response())
}

/// Extracts consistency settings from an event query body, defaulting to a 5 s snapshot.
fn query_consistency(mut b: Json) -> Result<(Json, Consistency)> {
    if !b.is_object() {
        return Err(Error::invalid("the query is a JSON object"));
    }
    if b.get("consistency").is_none_or(Json::is_null) {
        b["consistency"] = json!("snapshot");
        if b.get("max_staleness_ms").is_none_or(Json::is_null) {
            b["max_staleness_ms"] = json!(QUERY_STALENESS_MS);
        }
    }
    split_consistency(b)
}

async fn query(
    State(node): State<Arc<Node>>,
    Extension(ctx): Extension<DbCtx>,
    Path(p): PathMap,
    JsonBody(b): JsonBody<Json>,
) -> Result<J> {
    let name = param(&p, "t")?.to_string();
    let (b, c) = query_consistency(b)?;
    let q = Query::parse(b)?;
    let limits = node.cfg.query_limits;
    let mut grant = node.txns.start_query(&ctx.principal.user.id).await?;
    let mut run = async |c: Consistency| -> Result<(exec::Output, u64)> {
        let db = ctx.db.clone();
        Ok(with_read!(ctx.db, c, |t| {
            let s = events::get_schema(t, &name).await?;
            exec::run(db.shared(), &db.id, t, &s, &q, &limits, &mut grant).await
        }))
    };
    // Retry with strong consistency if the local snapshot predates a new table or column.
    let (out, v) = match run(c).await {
        Err(Error::NotFound(_) | Error::InvalidArgument(_)) if matches!(c, Consistency::Snapshot { .. }) => {
            run(Consistency::Strong).await?
        }
        r => r?,
    };
    Ok(axum::Json(output_json(&out, v)))
}

pub fn output_json(out: &exec::Output, v: u64) -> Json {
    json!({
        "columns": out.columns,
        "rows": out.rows,
        "next_cursor": out.next_cursor,
        "version": v,
        "stats": out.stats,
    })
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DeleteBody {
    #[serde(default)]
    pub from: Option<Json>,
    #[serde(default)]
    pub to: Option<Json>,
    #[serde(rename = "where")]
    pub filter: Filter,
}

async fn delete_rows(
    State(node): State<Arc<Node>>,
    Extension(ctx): Extension<DbCtx>,
    Path(p): PathMap,
    JsonBody(b): JsonBody<DeleteBody>,
) -> Result<J> {
    let name = param(&p, "t")?.to_string();
    let (from, to) = events::time_bounds(&b.from, &b.to)?;
    let db = ctx.db.clone();
    let (n, v) = with_txn!(node, ctx, |t| events::maint::delete(&db, t, &name, from, to, &b.filter).await);
    Ok(axum::Json(json!({"deleted": n, "version": v})))
}

/// Request body for `POST /internal/v1/events/bind`.
#[derive(serde::Serialize, Deserialize)]
pub(crate) struct ForwardedBind {
    pub db: String,
    /// Base64-encoded [`baserunna_storage::engine::events::Bind`].
    pub bind: String,
}

pub(crate) fn bind_results_json(rs: &[Result<Committed>]) -> Json {
    Json::Array(
        rs.iter()
            .map(|r| match r {
                Ok(c) => {
                    json!({"version": c.version, "time": c.time_ms, "replayed": c.replayed, "inserted": c.inserted})
                }
                Err(e) => {
                    let mut err = super::error_json(e);
                    err["status"] = json!(e.status());
                    json!({"error": err})
                }
            })
            .collect(),
    )
}

pub(crate) fn bind_results_from_json(j: &Json, n: usize) -> Result<Vec<Result<Committed>>> {
    let a = j.as_array().filter(|a| a.len() == n).ok_or_else(|| Error::internal("a forwarded bind's answer"))?;
    Ok(a.iter()
        .map(|r| match r.get("error") {
            Some(e) => Err(super::error_from_json(e["status"].as_u64().unwrap_or(500) as u16, &json!({"error": e}))),
            None => Ok(Committed {
                version: r["version"].as_u64().unwrap_or(0),
                time_ms: r["time"].as_u64().unwrap_or(0),
                replayed: r["replayed"].as_bool().unwrap_or(false),
                inserted: r["inserted"].as_u64(),
                appends: Vec::new(),
            }),
        })
        .collect())
}

pub(super) async fn internal_bind(
    State(node): State<Arc<Node>>,
    axum::Json(b): axum::Json<ForwardedBind>,
) -> Result<J> {
    let data = baserunna_api::b64::decode(&b.bind).ok_or_else(|| Error::invalid("bad bind encoding"))?;
    let bind = baserunna_storage::engine::events::Bind::decode(&data).map_err(|e| Error::invalid(e.to_string()))?;
    let db = node.engine.db(&b.db);
    db.open(false).await?;
    let rs = db.bind(bind).await?;
    Ok(axum::Json(bind_results_json(&rs)))
}
