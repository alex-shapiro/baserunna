//! HTTP API router, extractors, and request middleware.

mod account;
pub mod body;
mod data;
mod events;
pub mod openapi;
mod orgs;
mod streams;

pub use account::session_cookie;
pub(crate) use events::{ForwardedBind, bind_results_from_json};

use crate::cluster::{
    CLUSTER_KEY_HEADER, DEADLINE_HEADER, Delivery, FORWARD_ID_HEADER, FORWARD_TO_HEADER, HOPS_HEADER, ReplayedResponse,
};
use crate::meta::DbRecord;
use crate::node::{Deadline, Meter, Node, Principal, RequestBodyError};
use crate::worker::{WORKER_CONTEXT_HEADER, WORKER_DB_GONE_HEADER, WORKER_LEASE_HOLDER_HEADER, Worker, WorkerContext};
use axum::Router;
use axum::body::Body;
use axum::extract::{DefaultBodyLimit, FromRequest, FromRequestParts, MatchedPath, Request, State};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use baserunna_api::{self as api, Body as _, Endpoint};
use baserunna_storage::engine::{Committed, Consistency, Db, Txn};
use baserunna_storage::ops::PARSED_JSON_MAX_BYTES;
use baserunna_storage::timing;
use baserunna_util::access::Access;
use baserunna_util::error::{Error, Result};
use baserunna_util::log::{self, REQUEST_ID_HEADER};
use baserunna_util::probe::{self, Probe};
use bytes::Bytes;
use http::{HeaderMap, HeaderValue, StatusCode};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value as Json, json};
use std::sync::Arc;
use std::time::Duration;

pub const SESSION_COOKIE: &str = "brs_session";

/// Serializes an [`Error`] as the `error` object of an HTTP error response.
pub fn error_json(e: &Error) -> Json {
    serde_json::to_value(e.to_api_error()).expect("errors serialize")
}

/// Maximum body size for `/internal/v1/events/bind`.
const BIND_BODY_MAX: usize = 1 << 30;

/// Maximum request body size in bytes for routes that run metadata commands.
pub(crate) const META_BODY_MAX: usize = 64 * 1024;

/// Reconstructs an [`Error`] from a JSON error response, falling back to `status`
/// if the `error` object is missing.
pub fn error_from_json(status: u16, j: &Json) -> Error {
    match api::ApiError::deserialize(&j["error"]) {
        Ok(e) => error_from_api(status, e),
        Err(_) => {
            let m = j["error"]["message"].as_str().unwrap_or("request failed").to_string();
            match status {
                400 => Error::InvalidArgument(m),
                401 => Error::Unauthenticated(m),
                403 => Error::PermissionDenied(m),
                404 => Error::NotFound(m),
                408 => Error::RequestTimeout(m),
                413 => Error::TooLarge(m),
                429 => Error::RateLimited { message: m, retry_after_ms: 1_000 },
                // A 503 without an error body may come from a peer after forwarding.
                503 => Error::Unavailable { message: m, retry_after_ms: Some(500), outcome_unknown: true },
                _ => Error::Internal(format!("{status}: {m}")),
            }
        }
    }
}

fn error_from_api(status: u16, e: api::ApiError) -> Error {
    use api::ErrorCode as C;
    let m = e.message;
    let d = e.details.unwrap_or_default();
    match e.code {
        C::InvalidArgument => Error::InvalidArgument(m),
        C::Unauthenticated => Error::Unauthenticated(m),
        C::PermissionDenied => Error::PermissionDenied(m),
        C::NotFound if let Some(kind) = d.missing => Error::Missing(kind, m),
        C::NotFound => Error::NotFound(m),
        C::TxnNotFound => Error::TxnNotFound(m),
        C::RequestTimeout => Error::RequestTimeout(m),
        C::Conflict => Error::Conflict(m),
        C::AlreadyExists => Error::AlreadyExists(m),
        C::Aborted => Error::Aborted(m),
        C::PreconditionFailed => Error::PreconditionFailed { message: m, op_index: d.op_index },
        C::TooLarge => Error::TooLarge(m),
        C::CursorExpired => Error::CursorExpired(m),
        C::QuotaExceeded => Error::QuotaExceeded(m),
        C::RateLimited => Error::RateLimited { message: m, retry_after_ms: d.retry_after_ms.unwrap_or(1_000) },
        C::Unavailable => match d.lease_holder {
            Some(holder) => Error::NotOwner { holder, retry_after_ms: 500 },
            None => Error::Unavailable {
                message: m,
                retry_after_ms: Some(500),
                outcome_unknown: d.outcome == Some(api::Outcome::Unknown),
            },
        },
        C::Internal => Error::Internal(m),
        C::Unknown => Error::Internal(format!("{status}: {m}")),
    }
}

pub(crate) struct Reply<E: Endpoint> {
    body: E::Response,
    headers: HeaderMap,
}

impl<E: Endpoint> Reply<E> {
    pub(crate) fn new(body: E::Response) -> Reply<E> {
        Reply { body, headers: HeaderMap::new() }
    }

    pub(crate) fn header(mut self, name: http::HeaderName, value: HeaderValue) -> Reply<E> {
        self.headers.append(name, value);
        self
    }
}

impl<E: Endpoint> IntoResponse for Reply<E> {
    fn into_response(self) -> Response {
        let mut resp = Response::new(Body::from(self.body.encode()));
        *resp.status_mut() = E::STATUS;
        *resp.headers_mut() = self.headers;
        if let Some(ct) = <E::Response as api::Body>::CONTENT_TYPE {
            resp.headers_mut().insert(http::header::CONTENT_TYPE, HeaderValue::from_static(ct));
        }
        resp
    }
}

pub(crate) struct Req<E: Endpoint>(pub E::Body);

impl<S: Send + Sync, E: Endpoint> FromRequest<S> for Req<E>
where
    E::Body: DeserializeOwned,
{
    type Rejection = Error;

    async fn from_request(req: Request, state: &S) -> Result<Self> {
        if <E::Body as api::Body>::CONTENT_TYPE.is_none() {
            return E::Body::decode(Bytes::new()).map(Req).map_err(Error::invalid);
        }
        JsonBody::<E::Body>::from_request(req, state).await.map(|b| Req(b.0))
    }
}

pub(crate) struct QueryOf<T>(pub T);

impl<S: Send + Sync, T: DeserializeOwned> FromRequestParts<S> for QueryOf<T> {
    type Rejection = Error;

    async fn from_request_parts(parts: &mut http::request::Parts, _: &S) -> Result<Self> {
        serde_urlencoded::from_str(parts.uri.query().unwrap_or(""))
            .map(QueryOf)
            .map_err(|e| Error::invalid(format!("invalid query: {e}")))
    }
}

pub(crate) trait EndpointHandler<S, E, T>: Sized {
    fn into_method_router(self) -> axum::routing::MethodRouter<S>;
}

macro_rules! endpoint_handler {
    ($($t:ident),*) => {
        impl<S, E, F, Fut, $($t,)*> EndpointHandler<S, E, ($($t,)*)> for F
        where
            S: Clone + Send + Sync + 'static,
            E: Endpoint + Send + 'static,
            E::Body: DeserializeOwned + Send,
            F: FnOnce($($t,)* Req<E>) -> Fut + Clone + Send + Sync + 'static,
            Fut: std::future::Future<Output = Result<Reply<E>>> + Send,
            $($t: FromRequestParts<S> + Send + 'static,)*
        {
            fn into_method_router(self) -> axum::routing::MethodRouter<S> {
                let filter = axum::routing::MethodFilter::try_from(E::METHOD).expect("API methods are standard");
                axum::routing::on(filter, self)
            }
        }
    };
}

endpoint_handler!();
endpoint_handler!(T1);
endpoint_handler!(T1, T2);
endpoint_handler!(T1, T2, T3);
endpoint_handler!(T1, T2, T3, T4);

pub(crate) trait Endpoints<S> {
    fn endpoint<E: Endpoint, T>(self, h: impl EndpointHandler<S, E, T>) -> Self;
}

impl<S: Clone + Send + Sync + 'static> Endpoints<S> for Router<S> {
    fn endpoint<E: Endpoint, T>(self, h: impl EndpointHandler<S, E, T>) -> Self {
        self.route(E::ROUTE, h.into_method_router())
    }
}

/// JSON body extractor that reports errors in the API's format.
pub struct JsonBody<T>(pub T);

impl<S: Send + Sync, T: DeserializeOwned> FromRequest<S> for JsonBody<T> {
    type Rejection = Error;

    async fn from_request(req: Request, state: &S) -> Result<Self> {
        let b = Bytes::from_request(req, state).await.map_err(|e| match e.status() {
            StatusCode::PAYLOAD_TOO_LARGE => Error::TooLarge("request body too large".into()),
            _ => Error::invalid(format!("could not read body: {e}")),
        })?;
        let b: &[u8] = if b.iter().all(|c| c.is_ascii_whitespace()) { b"{}" } else { &b };
        parse_json(b).map(JsonBody).map_err(|e| Error::invalid(format!("invalid JSON body: {e}")))
    }
}

/// Deserializes `text` as JSON after rejecting out-of-range integer literals.
pub(crate) fn parse_json<T: DeserializeOwned>(text: &[u8]) -> std::result::Result<T, String> {
    baserunna_util::json::reject_inexact_integers(text)?;
    serde_json::from_slice(text).map_err(|e| e.to_string())
}

/// Extracts a bearer token or session cookie from `headers`.
pub fn credential(headers: &HeaderMap) -> Option<String> {
    if let Some(v) = headers.get(http::header::AUTHORIZATION).and_then(|v| v.to_str().ok())
        && let Some(t) = v.strip_prefix("Bearer ").or_else(|| v.strip_prefix("bearer "))
    {
        return Some(t.trim().to_string());
    }
    cookie(headers, SESSION_COOKIE)
}

pub fn cookie(headers: &HeaderMap, name: &str) -> Option<String> {
    for v in headers.get_all(http::header::COOKIE) {
        let Ok(s) = v.to_str() else { continue };
        for part in s.split(';') {
            if let Some((k, val)) = part.trim().split_once('=')
                && k == name
            {
                return Some(val.to_string());
            }
        }
    }
    None
}

/// Authenticated principal extractor.
pub struct Auth(pub Principal);

impl FromRequestParts<Arc<Node>> for Auth {
    type Rejection = Error;

    async fn from_request_parts(parts: &mut http::request::Parts, node: &Arc<Node>) -> Result<Self> {
        if let Some(p) = parts.extensions.get::<Principal>() {
            return Ok(Auth(p.clone()));
        }
        let t = credential(&parts.headers).ok_or_else(|| Error::Unauthenticated("missing credentials".into()))?;
        Ok(Auth(node.authenticate(&t).await?))
    }
}

/// The client address for a request, extracted from connection info or forwarded headers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClientAddr(pub String);

impl<S: Send + Sync> FromRequestParts<S> for ClientAddr {
    type Rejection = Error;

    async fn from_request_parts(parts: &mut http::request::Parts, _: &S) -> Result<Self> {
        Ok(parts.extensions.get::<ClientAddr>().cloned().unwrap_or_else(|| ClientAddr("unknown".into())))
    }
}

/// Resolves the client IP, extracting the address `hops` positions from the end of
/// `X-Forwarded-For` if behind trusted proxies, or falling back to the peer socket.
/// Ignores a forwarded entry that is not an IP address or a socket address.
fn client_addr(headers: &HeaderMap, peer: Option<std::net::SocketAddr>, hops: usize) -> String {
    if hops > 0 {
        let forwarded: Vec<&str> = headers
            .get_all("x-forwarded-for")
            .iter()
            .filter_map(|v| v.to_str().ok())
            .flat_map(|v| v.split(','))
            .map(str::trim)
            .filter(|a| !a.is_empty())
            .collect();
        // Ignore client-supplied headers before the trusted proxy hops.
        if let Some(ip) = forwarded.len().checked_sub(hops).and_then(|i| forwarded.get(i)).and_then(|a| parse_ip(a)) {
            return ip.to_string();
        }
    }
    peer.map_or_else(|| "unknown".into(), |p| p.ip().to_string())
}

fn parse_ip(s: &str) -> Option<std::net::IpAddr> {
    s.parse().ok().or_else(|| s.parse::<std::net::SocketAddr>().ok().map(|a| a.ip()))
}

async fn tag_client(State(node): State<Arc<Node>>, mut req: Request, next: Next) -> Response {
    if req.extensions().get::<ClientAddr>().is_none() {
        let peer = req.extensions().get::<axum::extract::ConnectInfo<std::net::SocketAddr>>().map(|c| c.0);
        let addr = client_addr(req.headers(), peer, node.cfg.limits.trusted_proxy_hops);
        req.extensions_mut().insert(ClientAddr(addr));
    }
    next.run(req).await
}

/// Context for database-scoped routes inside an owner worker.
#[derive(Clone)]
pub struct DbCtx {
    pub user_id: String,
    pub rec: DbRecord,
    pub access: Access,
    pub org_name: Option<String>,
    pub db: Arc<Db>,
    pub deadline: Deadline,
}

impl DbCtx {
    pub fn require_write(&self) -> Result<()> {
        self.access.require_write()
    }
}

/// Response extension recording the peer node that handled a forwarded request.
#[derive(Clone)]
struct ForwardedTo(String);

/// Computes the request commit deadline, capped at `commit_timeout_ms` from now.
fn request_deadline(now_ms: u64, commit_timeout_ms: u64, headers: &HeaderMap) -> tokio::time::Instant {
    let remaining = headers
        .get(DEADLINE_HEADER)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
        .map_or(commit_timeout_ms, |d| d.saturating_sub(now_ms).min(commit_timeout_ms));
    tokio::time::Instant::now() + std::time::Duration::from_millis(remaining)
}

pub fn percent_decode(s: &str) -> Vec<u8> {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len() {
            let h = std::str::from_utf8(&b[i + 1..i + 3]).ok().and_then(|h| u8::from_str_radix(h, 16).ok());
            if let Some(v) = h {
                out.push(v);
                i += 3;
                continue;
            }
        }
        out.push(b[i]);
        i += 1;
    }
    out
}

fn db_name_from_path(path: &str) -> Option<String> {
    let rest = path.strip_prefix("/v1/dbs/")?;
    let name = rest.split('/').next()?;
    if name.is_empty() {
        return None;
    }
    String::from_utf8(percent_decode(name)).ok()
}

fn clone_parts(req: &Request) -> http::request::Builder {
    let mut b = http::Request::builder().method(req.method().clone()).uri(req.uri().clone()).version(req.version());
    if let Some(h) = b.headers_mut() {
        *h = req.headers().clone();
    }
    b
}

pub(crate) const BUFFER_FORWARD_MAX: u64 = 1024 * 1024;

/// Maximum `wait_ms` duration for change-feed and stream long polls, chosen to
/// stay below a 60 s load-balancer idle timeout.
pub(crate) const LONG_POLL_MAX_MS: u64 = 50_000;

fn finishes_txn(req: &Request) -> bool {
    let route = req.extensions().get::<MatchedPath>().map(MatchedPath::as_str);
    match *req.method() {
        http::Method::POST => route == Some(api::CommitTxn::ROUTE),
        http::Method::DELETE => route == Some(api::AbortTxn::ROUTE),
        _ => false,
    }
}

fn long_poll_wait(req: &Request) -> Duration {
    let wait_ms = req
        .uri()
        .query()
        .filter(|_| req.method() == http::Method::GET)
        .and_then(|q| q.split('&').filter_map(|kv| kv.strip_prefix("wait_ms=")).find_map(|w| w.parse::<u64>().ok()))
        .unwrap_or(0);
    Duration::from_millis(wait_ms.min(LONG_POLL_MAX_MS))
}

/// Extra time allowed past the request deadline for long-polling or event queries.
fn request_allowance(query_max_ms: u64, req: &Request) -> Duration {
    match events::is_query(req.method(), req.uri().path()) {
        true => Duration::from_millis(query_max_ms),
        false => long_poll_wait(req),
    }
}

fn is_long_poll(req: &Request) -> bool {
    !long_poll_wait(req).is_zero()
}

fn finish_forward(node: &Node, rec: &DbRecord, is_delete_db: bool, resp: Response, target: String) -> Response {
    let status = resp.status();
    if (is_delete_db && status.is_success()) || status == StatusCode::NOT_FOUND {
        node.forget_db_name(&rec.owner_id, &rec.name);
    }
    if status == StatusCode::SERVICE_UNAVAILABLE
        || status == StatusCode::NOT_FOUND
        || (is_delete_db && status.is_success())
    {
        node.worker_pool.forget_lease(&rec.id);
    }
    forwarded(resp, target)
}

/// Authenticates a database request on the node server and routes it.
///
/// Forwards the request to a peer node if another node owns the route. Otherwise streams the
/// request to the owner's worker.
async fn db_proxy(State(node): State<Arc<Node>>, mut req: Request) -> Response {
    let res: Result<Response> = async {
        let deadline = crate::node::current_deadline().unwrap_or_else(|| {
            Deadline::new(request_deadline(node.now_ms(), node.cfg.worker.engine.commit_timeout_ms, req.headers()))
        });
        let name = db_name_from_path(req.uri().path()).ok_or_else(|| Error::not_found("no such route"))?;
        let token = credential(req.headers()).ok_or_else(|| Error::Unauthenticated("missing credentials".into()))?;
        let meter = match (is_from_peer(&node, req.headers()), finishes_txn(&req)) {
            (true, _) => Meter::Exempt,
            (false, true) => Meter::Borrow,
            (false, false) => Meter::Take,
        };
        let principal = node.authenticate_metered(&token, meter).await?;
        let is_root = req.extensions().get::<MatchedPath>().map(MatchedPath::as_str) == Some(api::GetDb::ROUTE);
        let is_get_db = is_root && req.method() == http::Method::GET;
        let is_delete_db = is_root && req.method() == http::Method::DELETE;
        let (mut rec, mut access) = if is_delete_db {
            principal.require_unscoped()?;
            let (rec, access) = node.resolve_db_strong(&principal, &name).await?;
            node.access_strong(&principal, &rec).await?.require_admin()?;
            (rec, access)
        } else {
            node.resolve_db(&principal, &name).await?
        };
        // Remove any untrusted client copy of the internal worker context header.
        req.headers_mut().remove(WORKER_CONTEXT_HEADER);
        let hops = hops(req.headers());
        let long_poll = is_long_poll(&req);
        let served_locally = events::served_locally(req.method(), req.uri().path());
        let mut resp: Option<Response> = None;
        for attempt in 0..2 {
            let can_forward = hops < 2 && !served_locally && !baserunna_util::buggify::fault(0.02);
            if can_forward && let Some((target, addr)) = node.route(&rec.owner_id, &rec.id, long_poll).await {
                let small = req.method() == http::Method::GET
                    || req.method() == http::Method::HEAD
                    || req.method() == http::Method::DELETE
                    || req
                        .headers()
                        .get(http::header::CONTENT_LENGTH)
                        .and_then(|v| v.to_str().ok())
                        .and_then(|v| v.parse::<u64>().ok())
                        .or_else(|| http_body::Body::size_hint(req.body()).exact())
                        .is_some_and(|n| n <= BUFFER_FORWARD_MAX);
                if small {
                    let (parts, body) = req.into_parts();
                    let bytes = axum::body::to_bytes(body, BUFFER_FORWARD_MAX as usize)
                        .await
                        .map_err(|e| Error::invalid(format!("could not read body: {e}")))?;
                    let mut fwd = http::Request::builder()
                        .method(parts.method.clone())
                        .uri(parts.uri.clone())
                        .version(parts.version)
                        .body(Body::from(bytes.clone()))
                        .map_err(|e| Error::internal(e.to_string()))?;
                    *fwd.headers_mut() = parts.headers.clone();
                    fwd.headers_mut().insert(HOPS_HEADER, HeaderValue::from(hops + 1));
                    tag_forward(&node, &mut fwd, &target, deadline.instant());
                    let idempotent = parts.method == http::Method::GET || parts.method == http::Method::HEAD;
                    match node.services.transport.call(&addr, fwd).await {
                        Ok(r) if r.headers().contains_key(STALE_TARGET_HEADER) => {
                            node.mark_suspect(&target);
                            req = Request::from_parts(parts, Body::from(bytes));
                        }
                        Ok(r) => return Ok(finish_forward(&node, &rec, is_delete_db, r, target)),
                        Err(te) if te.maybe_delivered && !idempotent => {
                            probe::hit(Probe::ForwardAmbiguous);
                            return Err(Error::Unavailable {
                                message: format!("forwarding to {target} failed: {}", te.message),
                                retry_after_ms: Some(1000),
                                outcome_unknown: true,
                            });
                        }
                        Err(_) => {
                            probe::hit(Probe::ForwardFailedHandledLocally);
                            node.mark_suspect(&target);
                            req = Request::from_parts(parts, Body::from(bytes));
                        }
                    }
                } else {
                    let mut fwd = clone_parts(&req)
                        .body(std::mem::take(req.body_mut()))
                        .map_err(|e| Error::internal(e.to_string()))?;
                    fwd.headers_mut().insert(HOPS_HEADER, HeaderValue::from(hops + 1));
                    tag_forward(&node, &mut fwd, &target, deadline.instant());
                    match node.services.transport.call(&addr, fwd).await {
                        // A streamed request body cannot be replayed locally after the target rejects it.
                        Ok(r) if r.headers().contains_key(STALE_TARGET_HEADER) => {
                            node.mark_suspect(&target);
                            return Err(Error::Unavailable {
                                message: format!("{target} restarted; retry"),
                                retry_after_ms: Some(100),
                                outcome_unknown: false,
                            });
                        }
                        Ok(r) => return Ok(finish_forward(&node, &rec, is_delete_db, r, target)),
                        Err(te) => {
                            if let Some(err) = body_read_error(&deadline, &te.message) {
                                return Err(err);
                            }
                            if te.maybe_delivered {
                                probe::hit(Probe::ForwardAmbiguous);
                            }
                            node.mark_suspect(&target);
                            return Err(Error::Unavailable {
                                message: format!("forwarding to {target} failed: {}", te.message),
                                retry_after_ms: Some(1000),
                                outcome_unknown: te.maybe_delivered,
                            });
                        }
                    }
                }
            }
            let retry_parts = matches!(*req.method(), http::Method::GET | http::Method::HEAD | http::Method::DELETE)
                .then(|| clone_parts(&req));
            let org_name = if is_get_db {
                let mut t = node.sys_read().await?;
                data::org_name(&mut t, &rec.owner_id).await?
            } else {
                None
            };
            let wctx = WorkerContext {
                user_id: principal.user.id.clone(),
                rec: rec.clone(),
                access,
                org_name,
                has_peers: node.has_live_peers(),
            };
            req.headers_mut().remove(http::header::AUTHORIZATION);
            req.headers_mut().remove(http::header::COOKIE);
            req.headers_mut().remove(CLUSTER_KEY_HEADER);
            req.headers_mut().insert(WORKER_CONTEXT_HEADER, wctx.encode_header()?);
            if !req.headers().contains_key(DEADLINE_HEADER) {
                let remaining =
                    deadline.instant().saturating_duration_since(tokio::time::Instant::now()).as_millis() as u64;
                req.headers_mut().insert(DEADLINE_HEADER, HeaderValue::from(node.now_ms() + remaining));
            }
            let mut r = node.worker_pool.call(&rec.owner_id, req).await.map_err(|te| {
                body_read_error(&deadline, &te.message).unwrap_or_else(|| Error::Unavailable {
                    message: format!("owner worker unavailable: {}", te.message),
                    retry_after_ms: Some(100),
                    outcome_unknown: te.maybe_delivered,
                })
            })?;
            let lease_hdr = r.headers_mut().remove(WORKER_LEASE_HOLDER_HEADER);
            if r.status() == StatusCode::SERVICE_UNAVAILABLE {
                node.worker_pool.forget_lease(&rec.id);
            } else if let Some(val) = lease_hdr {
                let holder = val.to_str().ok().filter(|s| !s.is_empty()).map(str::to_string);
                node.worker_pool.record_lease(&rec.owner_id, &rec.id, holder);
            }
            let db_gone = r.headers_mut().remove(WORKER_DB_GONE_HEADER).is_some();
            if db_gone && attempt == 0 && !name.starts_with("id:") {
                node.worker_pool.forget_lease(&rec.id);
                match node.resolve_db_strong(&principal, &name).await {
                    Err(Error::NotFound(_)) => {
                        node.forget_db_name(&rec.owner_id, &rec.name);
                        return Ok(r);
                    }
                    Err(e) => return Err(e),
                    Ok((fresh, _)) if fresh.id == rec.id => {
                        // Finish an interrupted deletion whose manifest was marked deleted before metadata removal.
                        probe::hit(Probe::DeletionRepaired);
                        let delete =
                            crate::meta::MetaCmd::DeleteDb { id: rec.id.clone(), actor: principal.user.id.clone() };
                        match node.run_meta(delete).await {
                            Ok(_) | Err(Error::NotFound(_)) => node.forget_db_name(&rec.owner_id, &rec.name),
                            Err(e) => return Err(e),
                        }
                        return Ok(r);
                    }
                    Ok((fresh, fresh_access)) => {
                        probe::hit(Probe::NameResolvedAgain);
                        (rec, access) = (fresh, fresh_access);
                        if let Some(parts) = retry_parts {
                            if is_delete_db {
                                node.access_strong(&principal, &rec).await?.require_admin()?;
                            }
                            req = parts.body(Body::empty()).map_err(|e| Error::internal(e.to_string()))?;
                            continue;
                        }
                        return Err(Error::Unavailable {
                            message: "database was replaced; retry".into(),
                            retry_after_ms: Some(10),
                            outcome_unknown: false,
                        });
                    }
                }
            }
            resp = Some(r);
            break;
        }
        let resp = resp.expect("db_proxy loop produces a response or returns");
        if is_delete_db && resp.status().is_success() {
            node.env.crash_point().await;
            // Ignore `NotFound` if a concurrent repair already deleted the metadata record.
            match node
                .run_meta(crate::meta::MetaCmd::DeleteDb { id: rec.id.clone(), actor: principal.user.id.clone() })
                .await
            {
                Ok(_) | Err(Error::NotFound(_)) => {}
                Err(e) => {
                    return Err(Error::Unavailable {
                        message: e.message(),
                        retry_after_ms: None,
                        outcome_unknown: true,
                    });
                }
            }
            node.forget_db_name(&rec.owner_id, &rec.name);
            node.worker_pool.forget_lease(&rec.id);
        }
        if resp.status() == StatusCode::NOT_FOUND {
            node.forget_db_name(&rec.owner_id, &rec.name);
            node.worker_pool.forget_lease(&rec.id);
        }
        Ok(resp)
    }
    .await;
    res.unwrap_or_else(|e| e.into_response())
}

/// Opens the database in the worker's [`baserunna_storage::engine::Engine`] and runs the handler.
async fn worker_db_routing(State(worker): State<Arc<Worker>>, mut req: Request, next: Next) -> Response {
    let arrived = tokio::time::Instant::now();
    let res: Result<Response> = baserunna_storage::engine::db::invoked_at(arrived, async {
        let wctx = WorkerContext::decode_header(req.headers())?;
        req.headers_mut().remove(WORKER_CONTEXT_HEADER);
        if wctx.rec.owner_id != worker.owner_id {
            return Err(Error::internal("worker received request for another owner"));
        }
        worker.set_has_peers(wctx.has_peers);
        let deadline = crate::node::current_deadline().unwrap_or_else(|| {
            Deadline::new(request_deadline(worker.now_ms(), worker.cfg.engine.commit_timeout_ms, req.headers()))
        });
        // Verify that the database manifest is not deleted.
        let read_only = matches!(*req.method(), http::Method::GET | http::Method::HEAD);
        let staleness = match events::is_query(req.method(), req.uri().path()) {
            true => Some(events::QUERY_STALENESS_MS),
            false => read_only.then(|| snapshot_staleness(req.uri().query())).flatten(),
        };
        let opened = match worker.open_db(&wctx.rec).await {
            Ok(db) => {
                let checked = match staleness {
                    Some(max_staleness_ms) => db.snapshot(Consistency::Snapshot { max_staleness_ms }).await.map(drop),
                    None => db.latest_snapshot().await.map(drop),
                };
                match checked {
                    Err(Error::NotFound(m)) => Err(m),
                    Err(e) => return Err(e),
                    Ok(()) => Ok(db),
                }
            }
            Err(Error::NotFound(m)) => Err(m),
            Err(e) => return Err(e),
        };
        let db = match opened {
            Ok(db) => db,
            Err(m) => {
                let mut resp = Error::NotFound(m).into_response();
                resp.headers_mut().insert(WORKER_DB_GONE_HEADER, HeaderValue::from_static("1"));
                return Ok(resp);
            }
        };
        let db_handle = db.clone();
        req.extensions_mut().insert(DbCtx {
            user_id: wctx.user_id,
            rec: wctx.rec,
            access: wctx.access,
            org_name: wctx.org_name,
            db,
            deadline,
        });
        let mut resp = next.run(req).await;
        if let Ok(v) = HeaderValue::from_str(&db_handle.lease_holder().unwrap_or_default()) {
            resp.headers_mut().insert(WORKER_LEASE_HOLDER_HEADER, v);
        }
        Ok(resp)
    })
    .await;
    res.unwrap_or_else(|e| e.into_response())
}

fn forwarded(mut resp: Response, target: String) -> Response {
    resp.extensions_mut().insert(ForwardedTo(target));
    resp
}

fn tag_forward(node: &Node, req: &mut http::Request<Body>, target: &str, deadline: tokio::time::Instant) {
    if let Some(v) = node.cluster_key().and_then(|k| HeaderValue::from_str(&k).ok()) {
        req.headers_mut().insert(CLUSTER_KEY_HEADER, v);
    }
    if let Ok(v) = HeaderValue::from_str(&node.env.random_hex(16)) {
        req.headers_mut().insert(FORWARD_ID_HEADER, v);
    }
    if let Ok(v) = HeaderValue::from_str(target) {
        req.headers_mut().insert(FORWARD_TO_HEADER, v);
    }
    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now()).as_millis() as u64;
    req.headers_mut().insert(DEADLINE_HEADER, HeaderValue::from(node.now_ms() + remaining));
}

fn hops(h: &HeaderMap) -> u32 {
    h.get(HOPS_HEADER).and_then(|v| v.to_str().ok()).and_then(|v| v.parse().ok()).unwrap_or(0)
}

const SERVER_TIMING_HEADER: &str = "server-timing";

/// Response header set if a forwarded request is rejected because the target node ID does not
/// match the running process. The request was not applied.
const STALE_TARGET_HEADER: &str = "x-baserunna-stale-target";

/// Polls `f` until it completes or `deadline + wait` expires, re-arming the timer if `deadline`
/// is extended while paused.
async fn run_until_deadline<F: std::future::Future>(deadline: &Deadline, wait: Duration, f: F) -> Option<F::Output> {
    let mut f = std::pin::pin!(f);
    loop {
        match tokio::time::timeout_at(deadline.instant() + wait, &mut f).await {
            Ok(out) => return Some(out),
            Err(_) if deadline.instant() + wait <= tokio::time::Instant::now() => return None,
            Err(_) => {}
        }
    }
}

fn body_read_error(deadline: &Deadline, detail: &str) -> Option<Error> {
    match deadline.body_error()? {
        RequestBodyError::TimedOut => Some(Error::RequestTimeout("request body read timed out".into())),
        RequestBodyError::ReadFailed => Some(Error::invalid(format!("could not read request body: {detail}"))),
    }
}

async fn run_with_deadline(
    now_ms: u64,
    commit_timeout_ms: u64,
    query_max_ms: u64,
    tally: Arc<timing::Tally>,
    req: Request,
    next: Next,
    record_probe: bool,
) -> Response {
    let deadline = Deadline::new(request_deadline(now_ms, commit_timeout_ms, req.headers()));
    let wait = request_allowance(query_max_ms, &req);
    let idempotent = matches!(*req.method(), http::Method::GET | http::Method::HEAD)
        || events::is_query(req.method(), req.uri().path());
    let req = if http_body::Body::is_end_stream(req.body()) {
        req
    } else {
        req.map(|b| Body::new(body::TimedRequestBody::new(b, deadline.clone())))
    };
    let run = crate::node::with_deadline(deadline.clone(), timing::scoped(tally, next.run(req)));
    match run_until_deadline(&deadline, wait, run).await {
        _ if deadline.body_error() == Some(RequestBodyError::TimedOut) => {
            Error::RequestTimeout("request body read timed out".into()).into_response()
        }
        Some(resp) => resp,
        None => {
            if record_probe {
                probe::hit(Probe::RequestDeadlinePassed);
            }
            Error::Unavailable {
                message: "request deadline exceeded".into(),
                retry_after_ms: Some(1000),
                outcome_unknown: !idempotent,
            }
            .into_response()
        }
    }
}

fn attach_server_timing(resp: &mut Response, tally: &timing::Tally, started: tokio::time::Instant) {
    if !resp.headers().contains_key(SERVER_TIMING_HEADER)
        && let Ok(v) = HeaderValue::from_str(&tally.server_timing(started.elapsed()))
    {
        resp.headers_mut().insert(SERVER_TIMING_HEADER, v);
    }
}

/// Assigns an `x-request-id` header, enforces the request deadline, attaches
/// `Server-Timing`, and logs request completion.
async fn request_context(State(node): State<Arc<Node>>, mut req: Request, next: Next) -> Response {
    let given = req.headers().get(REQUEST_ID_HEADER).filter(|v| v.to_str().is_ok_and(log::valid_request_id));
    let header = match given {
        Some(v) => v.clone(),
        None => HeaderValue::from_str(&node.env.random_hex(8)).unwrap_or(HeaderValue::from_static("0")),
    };
    req.headers_mut().insert(REQUEST_ID_HEADER, header.clone());
    let rid = header.to_str().unwrap_or_default();
    let ctx = log::Context { node: node.id.as_str().into(), request_id: rid.into() };
    let started = tokio::time::Instant::now();
    let tally = Arc::new(timing::Tally::default());
    let mut resp = log::scoped(ctx, {
        let tally = tally.clone();
        let node = node.clone();
        async move {
            let method = req.method().clone();
            let route = req.extensions().get::<MatchedPath>().cloned();
            let hops = hops(req.headers());
            let resp = run_with_deadline(
                node.now_ms(),
                node.cfg.worker.engine.commit_timeout_ms,
                node.cfg.worker.query_limits.max_ms,
                tally.clone(),
                req,
                next,
                true,
            )
            .await;
            let route_str = route.as_ref().map(MatchedPath::as_str);
            node.metrics.request(method.as_str(), route_str, started.elapsed());
            if log::enabled(log::Level::Info) {
                let mut fields = vec![
                    ("method", json!(method.as_str())),
                    ("route", json!(route_str.unwrap_or("unmatched"))),
                    ("status", json!(resp.status().as_u16())),
                    ("ms", json!(started.elapsed().as_millis() as u64)),
                    ("hops", json!(hops)),
                ];
                if let Some(ForwardedTo(t)) = resp.extensions().get::<ForwardedTo>() {
                    fields.push(("forwarded_to", json!(t)));
                }
                if let Some(store) = tally.store_json() {
                    fields.push(("store_ms", json!(tally.store_ms())));
                    fields.push(("store", store));
                }
                if let (n @ 1.., wait) = tally.commits() {
                    fields.push(("commits", json!(n)));
                    fields.push(("commit_ms", json!(wait)));
                }
                if tally.read_wait_ms() > 0 {
                    fields.push(("read_wait_ms", json!(tally.read_wait_ms())));
                }
                log::event(log::Level::Info, "request", &fields);
            }
            resp
        }
    })
    .await;
    attach_server_timing(&mut resp, &tally, started);
    resp.headers_mut().insert(REQUEST_ID_HEADER, header);
    resp
}

/// Deduplicates forwarded write requests and rejects requests addressed to a previous node instance.
async fn dedup_forwarded(State(node): State<Arc<Node>>, req: Request, next: Next) -> Response {
    let Some(id) = req.headers().get(FORWARD_ID_HEADER).and_then(|v| v.to_str().ok()) else {
        return next.run(req).await;
    };
    if req.method() == http::Method::GET || req.method() == http::Method::HEAD {
        return next.run(req).await;
    }
    if req.headers().get(FORWARD_TO_HEADER).and_then(|v| v.to_str().ok()) != Some(node.id.as_str()) {
        probe::hit(Probe::ForwardToPreviousProcess);
        let mut resp = Error::Unavailable {
            message: "forwarded to a node that is no longer running".into(),
            retry_after_ms: Some(100),
            outcome_unknown: false,
        }
        .into_response();
        resp.headers_mut().insert(STALE_TARGET_HEADER, HeaderValue::from_static("1"));
        return resp;
    }
    // Scope deduplication keys to caller credentials and request target.
    let mut scope = Vec::new();
    for h in [http::header::AUTHORIZATION, http::header::COOKIE] {
        for v in req.headers().get_all(h) {
            scope.extend_from_slice(v.as_bytes());
            scope.push(0);
        }
    }
    scope.extend_from_slice(req.method().as_str().as_bytes());
    scope.push(0);
    scope.extend_from_slice(req.uri().to_string().as_bytes());
    let key = format!("{id}:{}", api::b64::hex(&baserunna_util::sha256(&scope)));
    match node.forwards.deliver(&key) {
        Delivery::First(slot) => {
            let (parts, body) = next.run(req).await.into_parts();
            match http_body_util::BodyExt::collect(body).await.map_err(|e| e.to_string()) {
                Ok(_) if baserunna_util::buggify::fault(0.01) => {
                    slot.finish(None);
                    unknown_outcome("response failed: buggified".into())
                }
                Ok(b) => {
                    let r = ReplayedResponse { status: parts.status, headers: parts.headers, body: b.to_bytes() };
                    slot.finish(Some(r.clone()));
                    replay(r)
                }
                Err(e) => {
                    slot.finish(None);
                    unknown_outcome(format!("response failed: {e}"))
                }
            }
        }
        Delivery::Duplicate(wait) => match wait.await {
            Some(r) => {
                probe::hit(Probe::ForwardDuplicateReplayed);
                replay(r)
            }
            None => {
                probe::hit(Probe::ForwardDuplicateUnknown);
                unknown_outcome("duplicate of a forwarded request with an unknown outcome".into())
            }
        },
    }
}

fn replay(r: ReplayedResponse) -> Response {
    let mut resp = Response::new(Body::from(r.body));
    *resp.status_mut() = r.status;
    *resp.headers_mut() = r.headers;
    resp
}

fn unknown_outcome(message: String) -> Response {
    Error::Unavailable { message, retry_after_ms: Some(1000), outcome_unknown: true }.into_response()
}

/// Returns true if `headers` contain a valid cluster key.
fn is_from_peer(node: &Node, headers: &HeaderMap) -> bool {
    let given = headers.get(CLUSTER_KEY_HEADER).and_then(|v| v.to_str().ok());
    match (node.cluster_key(), given) {
        (Some(k), Some(v)) => baserunna_util::ct_eq(v.as_bytes(), k.as_bytes()),
        _ => false,
    }
}

/// Requires a valid cluster key header on internal endpoints.
async fn internal_auth(State(node): State<Arc<Node>>, req: Request, next: Next) -> Response {
    if !is_from_peer(&node, req.headers()) {
        return Error::PermissionDenied("bad cluster key".into()).into_response();
    }
    next.run(req).await
}

/// Returns `max_staleness_ms` if `query` specifies `consistency=snapshot`.
fn snapshot_staleness(query: Option<&str>) -> Option<u64> {
    let q: std::collections::BTreeMap<String, String> = serde_urlencoded::from_str(query?).ok()?;
    match consistency_of(&q) {
        Ok(Consistency::Snapshot { max_staleness_ms }) => Some(max_staleness_ms),
        _ => None,
    }
}

pub fn consistency_of(q: &std::collections::BTreeMap<String, String>) -> Result<Consistency> {
    let c = match q.get("consistency").map(|s| s.as_str()) {
        None => None,
        Some("strong") => Some(api::Consistency::Strong),
        Some("snapshot") => Some(api::Consistency::Snapshot),
        Some(o) => return Err(Error::invalid(format!("unknown consistency {o:?}"))),
    };
    let max_staleness_ms = match c {
        Some(api::Consistency::Snapshot) => {
            let ms = q.get("max_staleness_ms");
            ms.map(|s| s.parse().map_err(|_| Error::invalid("bad max_staleness_ms"))).transpose()?
        }
        _ => None,
    };
    Ok(consistency_from(c, max_staleness_ms))
}

/// Converts query parameters into [`Consistency`].
pub(crate) fn consistency_from(c: Option<api::Consistency>, max_staleness_ms: Option<u64>) -> Consistency {
    match c {
        None | Some(api::Consistency::Strong) => Consistency::Strong,
        Some(api::Consistency::Snapshot) => {
            Consistency::Snapshot { max_staleness_ms: max_staleness_ms.unwrap_or(5000) }
        }
    }
}

pub(crate) enum Ran<T> {
    Read { out: T, version: u64 },
    Committed { out: T, commit: Committed },
    Replayed(Committed),
}

/// Executes `$body` in a transaction and evaluates to `(commit_id, Ran)`.
///
/// Retries on conflict until the transaction is committed. If `$key` is `Some`, derives the commit
/// ID from the key and replays any earlier committed result.
macro_rules! run_txn {
    ($worker:expr, $ctx:expr, $isolation:expr, $consistency:expr, $key:expr, |$t:ident| $body:expr) => {{
        let (worker_, ctx_, key_): (&crate::worker::Worker, &crate::api::DbCtx, Option<&str>) = (&$worker, &$ctx, $key);
        let commit_id_ = crate::api::commit_id_for(worker_, ctx_, key_)?;
        let ran_ = match crate::api::earlier_attempt(ctx_, commit_id_, key_).await? {
            Some(c) => crate::api::Ran::Replayed(c),
            None => {
                if baserunna_util::buggify::fires(0.2) {
                    let ms = baserunna_util::buggify::below(200);
                    tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
                }
                let mut attempt_ = 0u32;
                let mut optimistic_ = true;
                loop {
                    let mut txn_ = crate::api::begin_txn(ctx_, $isolation, $consistency, optimistic_).await?;
                    txn_.commit_id = commit_id_;
                    let out_ = {
                        let $t: &mut baserunna_storage::engine::Txn = &mut txn_;
                        async { $body }.await
                    };
                    let txn_ = match txn_ {
                        t if !t.needs_revalidation(out_.is_ok() && !t.is_read_only()) => t,
                        t => match ctx_.db.revalidate(t).await? {
                            Some(version) => match out_ {
                                Ok(out) => {
                                    break crate::api::finish_read_only(ctx_, commit_id_, key_, out, version).await?;
                                }
                                Err(e) => break crate::api::failed(ctx_, commit_id_, key_, e).await?,
                            },
                            None => {
                                optimistic_ = false;
                                continue;
                            }
                        },
                    };
                    let out_ = match out_ {
                        Ok(o) => o,
                        Err(e) => break crate::api::failed(ctx_, commit_id_, key_, e).await?,
                    };
                    if let Some(ran) = crate::api::finish(worker_, ctx_, txn_, out_, key_, &mut attempt_).await? {
                        break ran;
                    }
                }
            }
        };
        (commit_id_, ran_)
    }};
}
pub(crate) use run_txn;

/// Begins a transaction for [`run_txn!`].
///
/// Starts optimistically for strong serializable transactions if `optimistic` is true.
pub(crate) async fn begin_txn(
    ctx: &DbCtx,
    isolation: baserunna_storage::engine::Isolation,
    c: Consistency,
    optimistic: bool,
) -> Result<Txn> {
    if optimistic && c == Consistency::Strong && isolation == baserunna_storage::engine::Isolation::Serializable {
        ctx.db.begin_optimistic().await
    } else {
        ctx.db.begin(isolation, c).await
    }
}

pub(crate) fn commit_id_for(worker: &Worker, ctx: &DbCtx, key: Option<&str>) -> Result<u64> {
    match key {
        Some(k) if k.is_empty() || k.len() > 200 => Err(Error::invalid("idempotency keys are 1-200 characters")),
        Some(k) => Ok(data::commit_id_for_key(&ctx.rec.id, k)),
        None => Ok(worker.env.random_u64()),
    }
}

/// Checks whether an idempotent request was already committed or aborted.
pub(crate) async fn earlier_attempt(ctx: &DbCtx, commit_id: u64, key: Option<&str>) -> Result<Option<Committed>> {
    if key.is_none() {
        return Ok(None);
    }
    match ctx.db.commit_status(commit_id).await? {
        Some(baserunna_storage::engine::CommitState::Applied(c)) => Ok(Some(c)),
        Some(baserunna_storage::engine::CommitState::Aborted) => Err(baserunna_storage::engine::db::aborted(commit_id)),
        None => Ok(None),
    }
}

/// Finishes a read-only transaction at `version`.
///
/// If `key` is set, resolves `commit_id` in case an earlier attempt was committed concurrently.
pub(crate) async fn finish_read_only<T>(
    ctx: &DbCtx,
    commit_id: u64,
    key: Option<&str>,
    out: T,
    version: u64,
) -> Result<Ran<T>> {
    if key.is_some()
        && let Some(c) = ctx.db.resolve_commit(commit_id).await?
    {
        return Ok(Ran::Replayed(c));
    }
    Ok(Ran::Read { out, version })
}

/// Commits `t` with output `out`. Returns `Ok(None)` if `t` must be retried after a conflict.
pub(crate) async fn finish<T>(
    worker: &Worker,
    ctx: &DbCtx,
    t: Txn,
    out: T,
    key: Option<&str>,
    attempt: &mut u32,
) -> Result<Option<Ran<T>>> {
    if t.is_read_only() {
        return finish_read_only(ctx, t.commit_id, key, out, t.read_version()).await.map(Some);
    }
    let commit_id = t.commit_id;
    let mut req = t.into_request();
    req.deadline = Some(ctx.deadline.instant());
    match ctx.db.commit_detailed(req).await {
        // `replayed` is true only if an earlier request with the same idempotency key was committed.
        Ok(c) if c.replayed && key.is_some() => Ok(Some(Ran::Replayed(c))),
        Ok(commit) => Ok(Some(Ran::Committed { out, commit })),
        Err(Error::Conflict(_)) if *attempt < worker.cfg.txn_retries => {
            probe::hit(Probe::TxnRetriedOnConflict);
            *attempt += 1;
            let backoff = 5 * (1 << *attempt) + worker.env.random_below(10);
            tokio::time::sleep(std::time::Duration::from_millis(backoff)).await;
            Ok(None)
        }
        Err(e) => failed(ctx, commit_id, key, e).await.map(Some),
    }
}

/// Resolves a failed transaction.
///
/// If an idempotent request fails with a non-retryable error, resolves `commit_id`. This replays a
/// committed attempt or fences an in-flight attempt.
pub(crate) async fn failed<T>(ctx: &DbCtx, commit_id: u64, key: Option<&str>, e: Error) -> Result<Ran<T>> {
    let definitive = !e.retryable() && !matches!(e, Error::Internal(_));
    if key.is_none() || !definitive {
        return Err(naming_commit(e, commit_id));
    }
    match ctx.db.resolve_commit(commit_id).await? {
        Some(c) => {
            if matches!(e, Error::PreconditionFailed { .. }) {
                probe::hit(Probe::PreconditionExplainedByReplay);
            }
            Ok(Ran::Replayed(c))
        }
        None => Err(e),
    }
}

/// Attaches `commit_id` to an error with an unknown commit outcome.
pub(crate) fn naming_commit(e: Error, commit_id: u64) -> Error {
    match e {
        Error::Unavailable { message, retry_after_ms, outcome_unknown: true } => Error::Unavailable {
            message: format!("{message} (commit_id {})", data::commit_hex(commit_id)),
            retry_after_ms,
            outcome_unknown: true,
        },
        other => other,
    }
}

/// Runs `$body` in a serializable transaction and commits, retrying on
/// conflict; evaluates to `(output, version)`.
macro_rules! with_txn {
    ($worker:expr, $ctx:expr, |$t:ident| $body:expr) => {{
        $ctx.require_write()?;
        let (_, ran_) = crate::api::run_txn!(
            $worker,
            $ctx,
            baserunna_storage::engine::Isolation::Serializable,
            baserunna_storage::engine::Consistency::Strong,
            None,
            |$t| $body
        );
        match ran_ {
            crate::api::Ran::Read { out, version } => (out, version),
            crate::api::Ran::Committed { out, commit } => (out, commit.version),
            crate::api::Ran::Replayed(_) => {
                return Err(baserunna_util::error::Error::internal(
                    "a transaction without an idempotency key replayed",
                ));
            }
        }
    }};
}
pub(crate) use with_txn;

/// Runs `$body` on a read snapshot and returns `(output, read_version)`.
macro_rules! with_read {
    ($db:expr, $c:expr, |$t:ident| $body:expr) => {{
        let mut txn_ = $db.begin(baserunna_storage::engine::Isolation::Serializable, $c).await?;
        let v_ = txn_.read_version();
        let out_ = {
            let $t: &mut baserunna_storage::engine::Txn = &mut txn_;
            $body
        }?;
        (out_, v_)
    }};
}
pub(crate) use with_read;

pub(crate) trait Found {
    fn found(&self) -> bool;
}

/// Returns the maximum duration to wait for a local version wakeup before polling again,
/// bounded by `until`. Strong reads poll every `watch_poll_ms`; snapshot reads wait until the
/// cached snapshot exceeds `max_staleness_ms` (at least `watch_poll_ms`).
pub(crate) fn next_poll_delay(worker: &Worker, db: &Db, c: Consistency, until: tokio::time::Instant) -> Duration {
    let now = tokio::time::Instant::now();
    let poll = now + Duration::from_millis(worker.cfg.watch_poll_ms);
    let reread = match c {
        Consistency::Strong => poll,
        Consistency::Snapshot { max_staleness_ms } => {
            db.stale_at(Duration::from_millis(max_staleness_ms)).map_or(poll, |at| at.max(poll))
        }
    };
    reread.min(until).saturating_duration_since(now)
}

/// Evaluates `$read` in a loop until [`Found::found`] is true, `$wait` elapses, or
/// [`Shared::waits_ended`](baserunna_storage::engine::Shared::waits_ended) is set, waiting between
/// attempts with [`Db::wait_for_change`] for up to [`next_poll_delay`].
macro_rules! watch {
    ($worker:expr, $db:expr, $c:expr, $wait:expr, |$t:ident| $read:expr) => {{
        let until_ = tokio::time::Instant::now() + $wait;
        loop {
            let (out_, v_) = crate::api::with_read!($db, $c, |$t| $read);
            let left_ = until_.saturating_duration_since(tokio::time::Instant::now());
            if crate::api::Found::found(&out_) || left_.is_zero() || $worker.engine.shared.waits_ended() {
                break (out_, v_);
            }
            $db.wait_for_change(v_, crate::api::next_poll_delay(&$worker, &$db, $c, until_)).await;
        }
    }};
}
pub(crate) use watch;

/// Sets `Connection: close` if the handler returned without consuming the
/// request body, avoiding reuse of a connection that hyper will close.
async fn close_if_body_unread(req: Request, next: Next) -> Response {
    if http_body::Body::is_end_stream(req.body()) {
        return next.run(req).await;
    }
    let (parts, body) = req.into_parts();
    let (body, consumed) = body::TrackedBody::new(body);
    let mut resp = next.run(Request::from_parts(parts, Body::new(body))).await;
    if !consumed.load(std::sync::atomic::Ordering::SeqCst) {
        resp.headers_mut().insert(http::header::CONNECTION, HeaderValue::from_static("close"));
    }
    resp
}

#[derive(serde::Serialize, serde::Deserialize)]
struct CommitNotice {
    owner_id: String,
    db: String,
    version: u64,
}

#[derive(serde::Deserialize)]
struct OwnerBody {
    owner_id: String,
}

/// Routes `POST /internal/v1/notice` to the owner worker if it is running.
async fn commit_notice(State(node): State<Arc<Node>>, body: Bytes) -> Response {
    let Ok(target) = serde_json::from_slice::<OwnerBody>(&body) else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    if let Ok(req) =
        Request::post("/internal/v1/notice").header("content-type", "application/json").body(Body::from(body))
    {
        let _ = node.worker_pool.call_if_running(&target.owner_id, req).await;
    }
    StatusCode::NO_CONTENT.into_response()
}

/// Handles `POST /internal/v1/notice` inside an owner worker.
async fn worker_commit_notice(State(worker): State<Arc<Worker>>, axum::Json(n): axum::Json<CommitNotice>) -> Response {
    if let Some(db) = worker.engine.db_if_open(&n.db) {
        db.notice_commit(n.version);
    }
    StatusCode::NO_CONTENT.into_response()
}

/// Routes `POST /internal/v1/events/bind` to the owner worker.
async fn server_internal_bind(State(node): State<Arc<Node>>, body: Bytes) -> Result<Response> {
    let target: OwnerBody = serde_json::from_slice(&body).map_err(|e| Error::invalid(format!("invalid bind: {e}")))?;
    let req = Request::post("/internal/v1/events/bind")
        .header("content-type", "application/json")
        .body(Body::from(body))
        .map_err(|e| Error::internal(e.to_string()))?;
    node.worker_pool.call(&target.owner_id, req).await.map_err(|te| Error::Unavailable {
        message: format!("owner worker unavailable: {}", te.message),
        retry_after_ms: Some(100),
        outcome_unknown: te.maybe_delivered,
    })
}

async fn host_db_exists(
    State(node): State<Arc<Node>>,
    axum::extract::Path(db): axum::extract::Path<String>,
) -> Result<Response> {
    let exists = node.db_owner(&db).await?.is_some();
    Ok(axum::Json(crate::worker_process::DbExistsReply { exists }).into_response())
}

async fn host_notice(State(node): State<Arc<Node>>, axum::Json(n): axum::Json<CommitNotice>) -> Response {
    if let Some(addr) = node.peer_home_addr(&n.db)
        && let Ok(req) = node.internal_request("/internal/v1/notice", &n)
    {
        let _ = tokio::time::timeout(crate::worker::NOTICE_TIMEOUT, node.services.transport.call(&addr, req)).await;
    }
    StatusCode::NO_CONTENT.into_response()
}

async fn host_forward_bind(
    State(node): State<Arc<Node>>,
    axum::extract::Path(holder): axum::extract::Path<String>,
    axum::Json(fwd): axum::Json<ForwardedBind>,
) -> Response {
    let Some(addr) = node.addr_of_or_refresh(&holder).await.filter(|a| *a != node.cfg.peer_url) else {
        return StatusCode::NO_CONTENT.into_response();
    };
    probe::hit(Probe::BindForwarded);
    match node.forward_internal(&holder, &addr, "/internal/v1/events/bind", &fwd).await {
        Ok(j) => axum::Json(j).into_response(),
        Err(Ok(e)) => e.into_response(),
        Err(Err(te)) => {
            if !te.maybe_delivered {
                node.mark_suspect(&holder);
            }
            let prefix = if te.maybe_delivered { "bind outcome unknown" } else { "bind forwarding failed" };
            Error::Unavailable {
                message: format!("{prefix}: {}", te.message),
                retry_after_ms: Some(500),
                outcome_unknown: te.maybe_delivered,
            }
            .into_response()
        }
    }
}

/// Builds the router that serves host callbacks from owner workers.
pub(crate) fn host_router(node: Arc<Node>) -> Router {
    use crate::worker_process as wp;
    Router::new()
        .route(wp::ROUTE_HOST_DB_EXISTS, get(host_db_exists))
        .route(wp::ROUTE_HOST_NOTICE, post(host_notice))
        .route(wp::ROUTE_HOST_EVENTS_BIND, post(host_forward_bind).layer(DefaultBodyLimit::max(BIND_BODY_MAX)))
        .fallback(not_found)
        .layer(DefaultBodyLimit::max(META_BODY_MAX))
        .with_state(node)
}

async fn worker_lease_holder(
    State(worker): State<Arc<Worker>>,
    axum::extract::Path(db_id): axum::extract::Path<String>,
    q: Params,
) -> Response {
    if q.get("open").map(String::as_str) == Some("1") {
        let _ = worker.engine.db(&db_id).open(false).await;
    }
    let open_db = worker.engine.db_if_open(&db_id).filter(|d| d.current().is_some());
    let reply =
        crate::worker_process::LeaseReply { open: open_db.is_some(), holder: open_db.and_then(|d| d.lease_holder()) };
    axum::Json(reply).into_response()
}

async fn worker_is_deleted(
    State(worker): State<Arc<Worker>>,
    axum::Json(rec): axum::Json<DbRecord>,
) -> Result<Response> {
    let deleted = worker.is_db_manifest_deleted(&rec).await?;
    Ok(axum::Json(crate::worker_process::DeletedReply { deleted }).into_response())
}

async fn worker_mark_deleted(
    State(worker): State<Arc<Worker>>,
    axum::extract::Path(db): axum::extract::Path<String>,
) -> Response {
    worker.mark_db_deleted(&db).await;
    StatusCode::NO_CONTENT.into_response()
}

async fn worker_control(
    State((worker, shutdown)): State<(Arc<Worker>, Arc<crate::worker_process::OnceSignal>)>,
    axum::Json(b): axum::Json<crate::worker_process::WorkerControlRequest>,
) -> Response {
    if b.only_if_idle && worker.has_active_work() {
        return axum::Json(crate::worker_process::ShutdownReply { released: Vec::new(), busy: true }).into_response();
    }
    if b.draining || b.shutdown_per_db_ms.is_some() {
        worker.drain();
    }
    if b.end_waits || b.shutdown_per_db_ms.is_some() {
        worker.engine.end_waits();
    }
    if let Some(ms) = b.shutdown_per_db_ms {
        worker.engine.begin_stopping();
        let released = worker.engine.release_leases(Duration::from_millis(ms)).await;
        shutdown.trigger();
        let mut resp = axum::Json(crate::worker_process::ShutdownReply { released, busy: false }).into_response();
        resp.headers_mut().insert(http::header::CONNECTION, HeaderValue::from_static("close"));
        return resp;
    }
    StatusCode::NO_CONTENT.into_response()
}

/// Scopes logging, timing, and request deadlines inside a standalone worker process.
async fn worker_request_context(State(worker): State<Arc<Worker>>, req: Request, next: Next) -> Response {
    if crate::node::current_deadline().is_some() {
        return next.run(req).await;
    }
    let rid = req.headers().get(REQUEST_ID_HEADER).and_then(|v| v.to_str().ok()).unwrap_or("0");
    let ctx = log::Context { node: worker.id.as_str().into(), request_id: rid.into() };
    let started = tokio::time::Instant::now();
    let tally = Arc::new(timing::Tally::default());
    let mut resp = log::scoped(ctx, {
        let tally = tally.clone();
        let worker = worker.clone();
        async move {
            run_with_deadline(
                worker.now_ms(),
                worker.cfg.engine.commit_timeout_ms,
                worker.cfg.query_limits.max_ms,
                tally,
                req,
                next,
                false,
            )
            .await
        }
    })
    .await;
    attach_server_timing(&mut resp, &tally, started);
    resp
}

async fn healthz(State(node): State<Arc<Node>>) -> Response {
    if node.draining() {
        return (StatusCode::SERVICE_UNAVAILABLE, axum::Json(json!({"ok": false, "draining": true}))).into_response();
    }
    axum::Json(json!({"ok": true, "node": node.status_json()})).into_response()
}

async fn limits(State(node): State<Arc<Node>>, _: Req<api::GetLimits>) -> Result<Reply<api::GetLimits>> {
    let engine_cfg = &node.cfg.worker.engine;
    Ok(Reply::new(api::Limits {
        txn_max_ops: api::TXN_MAX_OPS as u64,
        txn_max_write_bytes: engine_cfg.txn_max_write_bytes as u64,
        txn_max_read_bytes: engine_cfg.txn_max_read_bytes as u64,
        txn_max_open_per_user: node.cfg.worker.txns_per_user as u64,
        value_inline_max: engine_cfg.value_inline_max as u64,
        scan_limit_max: api::PAGE_MAX as u64,
        long_poll_max_ms: LONG_POLL_MAX_MS,
        json_value_max: node.cfg.worker.json_value_max,
        json_body_max: node.cfg.worker.max_json_body as u64,
        parsed_json_max: PARSED_JSON_MAX_BYTES as u64,
        blob_max: engine_cfg.blob_max,
        blob_stage_ttl_ms: engine_cfg.blob_stage_ttl_ms,
    }))
}

async fn openapi() -> Response {
    ([(http::header::CONTENT_TYPE, "application/json")], openapi::document_json()).into_response()
}

async fn not_found() -> Error {
    Error::not_found("no such route")
}

/// Builds the HTTP router for an owner [`Worker`].
pub(crate) fn worker_router(worker: Arc<Worker>, shutdown: Arc<crate::worker_process::OnceSignal>) -> Router {
    use crate::worker_process as wp;
    let db_routes = data::routes()
        .merge(streams::routes())
        .merge(events::routes())
        .merge(data::write_routes().layer(DefaultBodyLimit::max(worker.cfg.max_json_body)))
        .route_layer(middleware::from_fn_with_state(worker.clone(), worker_db_routing));
    let data_and_internal = Router::new()
        .merge(db_routes)
        .route("/internal/v1/notice", post(worker_commit_notice))
        .route("/internal/v1/events/bind", post(events::internal_bind).layer(DefaultBodyLimit::max(BIND_BODY_MAX)))
        .fallback(not_found)
        .layer(DefaultBodyLimit::max(PARSED_JSON_MAX_BYTES.min(worker.cfg.max_json_body)))
        .with_state(worker.clone())
        .layer(middleware::from_fn_with_state(worker.clone(), worker_request_context));
    let control = Router::new()
        .route(wp::ROUTE_WORKER_LEASE, get(worker_lease_holder))
        .route(wp::ROUTE_WORKER_IS_DELETED, post(worker_is_deleted))
        .route(wp::ROUTE_WORKER_MARK_DELETED, post(worker_mark_deleted))
        .with_state(worker.clone())
        .merge(Router::new().route(wp::ROUTE_WORKER_CONTROL, post(worker_control)).with_state((worker, shutdown)))
        .layer(DefaultBodyLimit::max(META_BODY_MAX));
    data_and_internal.merge(control).layer(middleware::from_fn(close_if_body_unread))
}

/// Mounts all database routes on the node server and forwards them to [`db_proxy`].
fn db_proxy_routes() -> Router<Arc<Node>> {
    Router::new()
        .route(api::GetDb::ROUTE, get(db_proxy).delete(db_proxy))
        .route("/v1/dbs/{db}/kv", get(db_proxy))
        .route(api::Changes::ROUTE, get(db_proxy))
        .route("/v1/dbs/{db}/kv/{*key}", get(db_proxy).put(db_proxy).delete(db_proxy))
        .route(api::StageBlob::ROUTE, post(db_proxy))
        .route(api::ReadBlob::ROUTE, get(db_proxy))
        .route(api::Txn::ROUTE, post(db_proxy))
        .route(api::BeginTxn::ROUTE, post(db_proxy))
        .route(api::TxnOps::ROUTE, post(db_proxy))
        .route(api::CommitTxn::ROUTE, post(db_proxy))
        .route(api::AbortTxn::ROUTE, delete(db_proxy))
        .route(api::GetCommit::ROUTE, get(db_proxy))
        .route(api::ListTables::ROUTE, get(db_proxy).post(db_proxy))
        .route(api::GetTable::ROUTE, get(db_proxy).delete(db_proxy))
        .route(api::AddColumn::ROUTE, post(db_proxy))
        .route("/v1/dbs/{db}/tables/{t}/columns/{c}", delete(db_proxy))
        .route(api::AddIndex::ROUTE, post(db_proxy))
        .route("/v1/dbs/{db}/tables/{t}/indexes/{i}", delete(db_proxy))
        .route("/v1/dbs/{db}/tables/{t}/rows", post(db_proxy))
        .route("/v1/dbs/{db}/tables/{t}/rows/get", post(db_proxy))
        .route("/v1/dbs/{db}/tables/{t}/rows/update", post(db_proxy))
        .route("/v1/dbs/{db}/tables/{t}/rows/delete", post(db_proxy))
        .route("/v1/dbs/{db}/tables/{t}/rows/query", post(db_proxy))
        .route("/v1/dbs/{db}/tables/{t}/changes", get(db_proxy))
        .route(api::ListStreams::ROUTE, get(db_proxy).post(db_proxy))
        .route(api::GetStream::ROUTE, get(db_proxy).patch(db_proxy).delete(db_proxy))
        .route("/v1/dbs/{db}/streams/{s}/records", get(db_proxy).post(db_proxy))
        .route("/v1/dbs/{db}/streams/{s}/records/query", post(db_proxy))
        .route("/v1/dbs/{db}/streams/{s}/trim", post(db_proxy))
        .route("/v1/dbs/{db}/streams/{s}/consumers", get(db_proxy))
        .route("/v1/dbs/{db}/streams/{s}/consumers/{c}", get(db_proxy).put(db_proxy).delete(db_proxy))
        .route("/v1/dbs/{db}/events", get(db_proxy).post(db_proxy))
        .route("/v1/dbs/{db}/events/{t}", get(db_proxy).patch(db_proxy).delete(db_proxy))
        .route("/v1/dbs/{db}/events/{t}/columns", post(db_proxy))
        .route("/v1/dbs/{db}/events/{t}/columns/{c}", delete(db_proxy))
        .route("/v1/dbs/{db}/events/{t}/skip-indexes", post(db_proxy))
        .route("/v1/dbs/{db}/events/{t}/skip-indexes/{c}", delete(db_proxy))
        .route("/v1/dbs/{db}/events/{t}/rows", post(db_proxy))
        .route("/v1/dbs/{db}/events/{t}/rows/query", post(db_proxy))
        .route("/v1/dbs/{db}/events/{t}/rows/delete", post(db_proxy))
}

/// Builds the HTTP router for the node.
pub fn router(node: Arc<Node>) -> Router {
    let db_routes = db_proxy_routes();
    let internal = Router::new()
        .route("/internal/v1/meta", post(account::internal_meta).layer(DefaultBodyLimit::max(META_BODY_MAX)))
        .route("/internal/v1/notice", post(commit_notice))
        .route("/internal/v1/events/bind", post(server_internal_bind).layer(DefaultBodyLimit::max(BIND_BODY_MAX)))
        .route_layer(middleware::from_fn_with_state(node.clone(), internal_auth));
    let meta_routes = account::routes()
        .merge(orgs::routes())
        .route(api::ListDbs::ROUTE, get(data::list_dbs).post(data::create_db))
        .layer(DefaultBodyLimit::max(META_BODY_MAX));
    let r = Router::new()
        .route("/healthz", get(healthz))
        .route("/v1/openapi.json", get(openapi))
        .endpoint::<api::GetLimits, _>(limits)
        .merge(meta_routes)
        .merge(db_routes)
        .merge(internal)
        .merge(crate::console::routes(node.cfg.worker.max_json_body))
        .fallback(not_found)
        .layer(middleware::from_fn_with_state(node.clone(), dedup_forwarded))
        .layer(middleware::from_fn_with_state(node.clone(), tag_client))
        .layer(DefaultBodyLimit::max(PARSED_JSON_MAX_BYTES.min(node.cfg.worker.max_json_body)))
        .layer(middleware::from_fn_with_state(node.clone(), request_context))
        .layer(middleware::from_fn(close_if_body_unread))
        .with_state(node.clone());
    node.set_router(r.clone());
    r
}

pub(crate) use axum::extract::Query as QueryParams;

pub(crate) type Params = QueryParams<std::collections::BTreeMap<String, String>>;

/// Extracts `limit` and `cursor` query parameters.
pub(crate) fn paging(q: &Params) -> Result<(usize, Option<String>)> {
    let limit = q.get("limit").map(|l| l.parse().map_err(|_| baserunna_storage::ops::limit_error())).transpose()?;
    Ok((baserunna_storage::ops::page_limit(limit)?, q.get("cursor").filter(|c| !c.is_empty()).cloned()))
}

/// Extracts `prefix`, `limit`, and `cursor` query parameters.
pub(crate) fn name_paging(q: &Params) -> Result<(String, usize, Option<String>)> {
    let (limit, cursor) = paging(q)?;
    Ok((q.get("prefix").cloned().unwrap_or_default(), limit, cursor))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tower::ServiceExt;

    #[test]
    fn only_routes_finishing_a_transaction_may_overdraw() {
        let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
        rt.block_on(async {
            let app = axum::Router::new()
                .route("/v1/dbs/{db}/transactions", post(|| async {}))
                .route(api::AbortTxn::ROUTE, axum::routing::delete(|| async {}))
                .route("/v1/dbs/{db}/transactions/{id}/ops", post(|| async {}))
                .route(api::CommitTxn::ROUTE, post(|| async {}))
                .route("/v1/dbs/{db}/kv/{*key}", axum::routing::delete(|| async {}))
                .route_layer(middleware::from_fn(|req: Request, _: Next| async move {
                    super::finishes_txn(&req).to_string().into_response()
                }));
            let finishes = |m: &str, p: &str| {
                let app = app.clone();
                let req = http::Request::builder().method(m).uri(p).body(Body::empty()).unwrap();
                async move {
                    let resp = app.oneshot(req).await.unwrap();
                    let body = axum::body::to_bytes(resp.into_body(), 64).await.unwrap();
                    body.as_ref() == b"true"
                }
            };
            assert!(finishes("POST", "/v1/dbs/app/transactions/abc/commit").await);
            assert!(finishes("DELETE", "/v1/dbs/acme.app/transactions/abc").await);
            assert!(!finishes("POST", "/v1/dbs/app/transactions").await);
            assert!(!finishes("POST", "/v1/dbs/app/transactions/abc/ops").await);
            assert!(!finishes("DELETE", "/v1/dbs/app/kv/transactions").await);
            assert!(!finishes("POST", "/v1/dbs/app/transactions/x/y/z/commit").await);
            assert!(!finishes("DELETE", "/v1/dbs/app/transactions/x/y").await);
        });
    }

    #[test]
    fn errors_round_trip_through_json() {
        let m = || "m".to_string();
        let all = [
            Error::InvalidArgument(m()),
            Error::Unauthenticated(m()),
            Error::PermissionDenied(m()),
            Error::NotFound(m()),
            Error::TxnNotFound(m()),
            Error::RequestTimeout(m()),
            Error::Conflict(m()),
            Error::AlreadyExists(m()),
            Error::Aborted(m()),
            Error::PreconditionFailed { message: m(), op_index: Some(3) },
            Error::PreconditionFailed { message: m(), op_index: None },
            Error::TooLarge(m()),
            Error::CursorExpired(m()),
            Error::QuotaExceeded(m()),
            Error::RateLimited { message: m(), retry_after_ms: 70 },
            Error::NotOwner { holder: "n1".into(), retry_after_ms: 500 },
            Error::Unavailable { message: m(), retry_after_ms: Some(500), outcome_unknown: true },
            Error::Unavailable { message: m(), retry_after_ms: Some(500), outcome_unknown: false },
            Error::Internal(m()),
            Error::Missing(api::Missing::Key, m()),
        ];
        for e in &all {
            // Exhaustive match so new `Error` variants must be added to `all`.
            match e {
                Error::InvalidArgument(_)
                | Error::Unauthenticated(_)
                | Error::PermissionDenied(_)
                | Error::NotFound(_)
                | Error::Missing(..)
                | Error::TxnNotFound(_)
                | Error::RequestTimeout(_)
                | Error::Conflict(_)
                | Error::AlreadyExists(_)
                | Error::Aborted(_)
                | Error::PreconditionFailed { .. }
                | Error::TooLarge(_)
                | Error::CursorExpired(_)
                | Error::QuotaExceeded(_)
                | Error::RateLimited { .. }
                | Error::NotOwner { .. }
                | Error::Unavailable { .. }
                | Error::Internal(_) => {}
            }
            let back = error_from_json(e.status(), &json!({"error": error_json(e)}));
            assert_eq!((back.status(), error_json(&back)), (e.status(), error_json(e)), "{e:?} came back as {back:?}");
        }
    }

    #[test]
    fn unread_body_sets_connection_close() {
        let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
        rt.block_on(async {
            const IGNORE: &str = "/ignore";
            const READ: &str = "/read";
            const FIRST_FRAME: &str = "/first-frame";
            let first_frame = |mut b: Body| async move {
                use http_body_util::BodyExt;
                let n = b.frame().await.and_then(|f| f.ok()?.into_data().ok()).map_or(0, |d| d.len());
                assert!(http_body::Body::is_end_stream(&b));
                n.to_string()
            };
            let app = Router::new()
                .route(IGNORE, axum::routing::any(|| async { StatusCode::TOO_MANY_REQUESTS }))
                .route(READ, axum::routing::post(|b: Bytes| async move { b.len().to_string() }))
                .route(FIRST_FRAME, axum::routing::post(first_frame))
                .layer(middleware::from_fn(close_if_body_unread));
            let conn_header = |method: &str, path: &str, body: &'static str| {
                let req = http::Request::builder().method(method).uri(path).body(Body::from(body)).unwrap();
                let app = app.clone();
                async move { app.oneshot(req).await.unwrap().headers().get(http::header::CONNECTION).cloned() }
            };
            assert_eq!(conn_header("POST", "/ignore", "unread").await, Some(HeaderValue::from_static("close")));
            assert_eq!(conn_header("POST", "/read", "read").await, None);
            assert_eq!(conn_header("POST", "/first-frame", "read").await, None);
            assert_eq!(conn_header("GET", "/ignore", "").await, None);
        });
    }

    #[test]
    fn client_addresses_come_from_trusted_proxies_only() {
        let peer: std::net::SocketAddr = "10.0.0.9:443".parse().unwrap();
        let mut h = HeaderMap::new();
        assert_eq!(client_addr(&h, Some(peer), 1), "10.0.0.9", "no header: the peer");
        h.append("x-forwarded-for", HeaderValue::from_static("6.6.6.6, 1.2.3.4"));
        assert_eq!(client_addr(&h, Some(peer), 0), "10.0.0.9", "no trusted proxies: the header is ignored");
        assert_eq!(client_addr(&h, Some(peer), 1), "1.2.3.4", "appended by the proxy");
        h.append("x-forwarded-for", HeaderValue::from_static("5.5.5.5"));
        assert_eq!(client_addr(&h, Some(peer), 2), "1.2.3.4", "two proxies");
        assert_eq!(client_addr(&h, Some(peer), 4), "10.0.0.9", "fewer entries than proxies");
        let mut h = HeaderMap::new();
        h.append("x-forwarded-for", HeaderValue::from_static("1.2.3.4:5678"));
        assert_eq!(client_addr(&h, Some(peer), 1), "1.2.3.4", "a socket address");
        let mut h = HeaderMap::new();
        h.append("x-forwarded-for", HeaderValue::from_static("not-an-address"));
        assert_eq!(client_addr(&h, Some(peer), 1), "10.0.0.9", "not an address: the peer");
        assert_eq!(client_addr(&HeaderMap::new(), None, 0), "unknown");
    }

    struct ChannelBody(tokio::sync::mpsc::Receiver<Bytes>);

    impl http_body::Body for ChannelBody {
        type Data = Bytes;
        type Error = std::convert::Infallible;

        fn poll_frame(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<std::result::Result<http_body::Frame<Bytes>, Self::Error>>> {
            self.0.poll_recv(cx).map(|b| b.map(|b| Ok(http_body::Frame::data(b))))
        }
    }

    #[test]
    fn cancels_request_at_deadline() {
        baserunna_util::run_paused(async {
            let w = crate::sim::cost::World::new(1, 1).await;
            let token = w.signup(0, "late@x.io").await;
            w.create_db(0, &token, "d").await;
            w.store.set_latency_ms(600_000);
            let started = tokio::time::Instant::now();
            let r = w.call(0, "PUT", "/v1/dbs/d/kv/k", &token, Bytes::from_static(b"v")).await;
            let took = started.elapsed();
            let timeout = Duration::from_millis(w.node(0).cfg.worker.engine.commit_timeout_ms);
            assert_eq!(r.status, 503, "{}", r.json());
            assert_eq!(r.json()["error"]["message"], "request deadline exceeded", "{}", r.json());
            assert_eq!(r.json()["error"]["details"]["outcome"], "unknown", "{}", r.json());
            assert!(took >= timeout && took < timeout + Duration::from_secs(1), "elapsed: {took:?}");
        });
    }

    #[test]
    fn pauses_deadline_while_waiting_for_request_body() {
        baserunna_util::run_paused(async {
            let w = crate::sim::cost::World::new(1, 1).await;
            let token = w.signup(0, "slow@x.io").await;
            w.create_db(0, &token, "d").await;
            let pause = Duration::from_millis(w.node(0).cfg.worker.engine.commit_timeout_ms) * 2;
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            w.node(0).env.spawn(async move {
                let _ = tx.send(Bytes::from_static(b"first ")).await;
                tokio::time::sleep(pause).await;
                let _ = tx.send(Bytes::from_static(b"second")).await;
            });
            let req = http::Request::builder()
                .method("PUT")
                .uri("/v1/dbs/d/kv/k")
                .header("authorization", format!("Bearer {token}"))
                .body(Body::new(ChannelBody(rx)))
                .unwrap();
            let resp = w.node(0).router().unwrap().oneshot(req).await.unwrap();
            let status = resp.status();
            let body = axum::body::to_bytes(resp.into_body(), 1 << 20).await.unwrap();
            assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
            let got = w.call(0, "GET", "/v1/dbs/d/kv/k", &token, Bytes::new()).await;
            assert_eq!(got.body.as_ref(), b"first second");
        });
    }

    #[test]
    fn slow_drip_request_body_times_out_with_408() {
        baserunna_util::run_paused(async {
            let w = crate::sim::cost::World::new(1, 1).await;
            let token = w.signup(0, "drip@x.io").await;
            w.create_db(0, &token, "d").await;
            let (tx, rx) = tokio::sync::mpsc::channel(4);
            w.node(0).env.spawn(async move {
                // Burst 64 KiB upfront, then send 1 byte every 10 s.
                let _ = tx.send(Bytes::from(vec![b'a'; 64 * 1024])).await;
                for _ in 0..20 {
                    tokio::time::sleep(Duration::from_secs(10)).await;
                    if tx.send(Bytes::from_static(b"x")).await.is_err() {
                        break;
                    }
                }
            });
            let started = tokio::time::Instant::now();
            let req = http::Request::builder()
                .method("PUT")
                .uri("/v1/dbs/d/kv/k")
                .header("authorization", format!("Bearer {token}"))
                .body(Body::new(ChannelBody(rx)))
                .unwrap();
            let resp = w.node(0).router().unwrap().oneshot(req).await.unwrap();
            let took = started.elapsed();
            let status = resp.status();
            let conn = resp.headers().get(http::header::CONNECTION).and_then(|v| v.to_str().ok()).map(str::to_string);
            let body: Json =
                serde_json::from_slice(&axum::body::to_bytes(resp.into_body(), 1 << 20).await.unwrap()).unwrap();
            assert_eq!(status, StatusCode::REQUEST_TIMEOUT, "{body}");
            assert_eq!(body["error"]["code"], "request_timeout", "{body}");
            assert_eq!(body["error"]["retryable"], true, "{body}");
            assert_eq!(conn.as_deref(), Some("close"));
            assert!(
                took >= body::BODY_READ_IDLE_TIMEOUT && took < body::BODY_READ_IDLE_TIMEOUT + Duration::from_secs(2),
                "elapsed: {took:?}"
            );
            let got = w.call(0, "GET", "/v1/dbs/d/kv/k", &token, Bytes::new()).await;
            assert_eq!(got.status, 404, "timed-out upload must not write key");
        });
    }

    #[test]
    fn sustained_streaming_upload_exceeding_idle_timeout_succeeds() {
        baserunna_util::run_paused(async {
            let w = crate::sim::cost::World::new(1, 1).await;
            let token = w.signup(0, "steady@x.io").await;
            w.create_db(0, &token, "d").await;
            let (tx, rx) = tokio::sync::mpsc::channel(4);
            // Stream 16 KiB every 2 s (8 KiB/s > 4 KiB/s min rate) for 50 s (> 30 s idle timeout).
            let chunks = 25usize;
            let chunk = Bytes::from(vec![b'z'; 16 * 1024]);
            let send_chunk = chunk.clone();
            w.node(0).env.spawn(async move {
                for _ in 0..chunks {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    if tx.send(send_chunk.clone()).await.is_err() {
                        break;
                    }
                }
            });
            let started = tokio::time::Instant::now();
            let req = http::Request::builder()
                .method("PUT")
                .uri("/v1/dbs/d/kv/big")
                .header("authorization", format!("Bearer {token}"))
                .body(Body::new(ChannelBody(rx)))
                .unwrap();
            let resp = w.node(0).router().unwrap().oneshot(req).await.unwrap();
            let status = resp.status();
            let body = axum::body::to_bytes(resp.into_body(), 1 << 20).await.unwrap();
            assert_eq!(status, 200, "{}", String::from_utf8_lossy(&body));
            assert!(started.elapsed() >= Duration::from_secs(50), "elapsed: {:?}", started.elapsed());
            let got = w.call(0, "GET", "/v1/dbs/d/kv/big", &token, Bytes::new()).await;
            assert_eq!(got.status, 200);
            assert_eq!(got.body.len(), chunks * chunk.len());
        });
    }

    struct FailingBody(Option<Bytes>);

    impl http_body::Body for FailingBody {
        type Data = Bytes;
        type Error = std::io::Error;

        fn poll_frame(
            mut self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Option<std::result::Result<http_body::Frame<Bytes>, Self::Error>>> {
            match self.0.take() {
                Some(b) => std::task::Poll::Ready(Some(Ok(http_body::Frame::data(b)))),
                None => std::task::Poll::Ready(Some(Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "client disconnected",
                )))),
            }
        }
    }

    #[test]
    fn forwarded_stalled_or_failed_body_does_not_suspect_peer() {
        baserunna_util::run_paused(async {
            let mut cfg = crate::sim::SimConfig::basic();
            cfg.nodes = 2;
            let sim = crate::sim::Sim::new(1, cfg).await;
            sim.start(0).await;
            sim.start(1).await;
            let post_json = |node_idx: usize, path: &'static str, token: Option<&str>, body: Json| {
                let router = sim.node(node_idx).unwrap().router.clone();
                let auth = token.map(|t| format!("Bearer {t}"));
                async move {
                    let mut b =
                        http::Request::builder().method("POST").uri(path).header("content-type", "application/json");
                    if let Some(a) = auth {
                        b = b.header("authorization", a);
                    }
                    let req = b.body(Body::from(body.to_string())).unwrap();
                    let resp = router.oneshot(req).await.unwrap();
                    let status = resp.status().as_u16();
                    let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20).await.unwrap();
                    (status, serde_json::from_slice::<Json>(&bytes).unwrap_or(Json::Null))
                }
            };
            let put_kv = |node_idx: usize, path: &'static str, token: &str, val: &'static [u8]| {
                let router = sim.node(node_idx).unwrap().router.clone();
                let auth = format!("Bearer {token}");
                async move {
                    let req = http::Request::builder()
                        .method("PUT")
                        .uri(path)
                        .header("authorization", auth)
                        .body(Body::from(Bytes::from_static(val)))
                        .unwrap();
                    let resp = router.oneshot(req).await.unwrap();
                    let status = resp.status().as_u16();
                    let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20).await.unwrap();
                    (status, String::from_utf8_lossy(&bytes).into_owned())
                }
            };

            let (s, j) =
                post_json(0, "/v1/auth/signup", None, json!({"email": "attacker@x.io", "password": "password123"}))
                    .await;
            assert_eq!(s, 201, "{j}");
            let attacker = j["token"].as_str().unwrap().to_string();
            let (s, j) =
                post_json(0, "/v1/auth/signup", None, json!({"email": "victim@x.io", "password": "password123"})).await;
            assert_eq!(s, 201, "{j}");
            let victim = j["token"].as_str().unwrap().to_string();
            assert_eq!(post_json(0, "/v1/dbs", Some(&attacker), json!({"name": "att"})).await.0, 201);
            assert_eq!(post_json(0, "/v1/dbs", Some(&victim), json!({"name": "vic"})).await.0, 201);

            // Acquire leases for both databases on node 1 so node 0 forwards requests to node 1 via SimTransport.
            let (s, body) = put_kv(1, "/v1/dbs/att/kv/init", &attacker, b"1").await;
            assert_eq!(s, 200, "{body}");
            let (s, body) = put_kv(1, "/v1/dbs/vic/kv/init", &victim, b"1").await;
            assert_eq!(s, 200, "{body}");

            // Stalled chunked/streaming forward from node 0 to node 1 returns 408 without suspecting node 1.
            let (tx, rx) = tokio::sync::mpsc::channel(2);
            sim.node(0).unwrap().node.env.spawn(async move {
                let _ = tx.send(Bytes::from_static(b"partial")).await;
                tokio::time::sleep(Duration::from_secs(600)).await;
                drop(tx);
            });
            let req = http::Request::builder()
                .method("PUT")
                .uri("/v1/dbs/att/kv/stall")
                .header("authorization", format!("Bearer {attacker}"))
                .body(Body::new(ChannelBody(rx)))
                .unwrap();
            let resp = sim.node(0).unwrap().router.clone().oneshot(req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::REQUEST_TIMEOUT);

            // An unrelated tenant's write through node 0 still forwards to node 1 and succeeds.
            let (s, body) = put_kv(0, "/v1/dbs/vic/kv/after-stall", &victim, b"ok").await;
            assert_eq!(s, 200, "victim write failed after stalled forward: {body}");

            // A client disconnect mid-body on a streaming forward returns 400 without suspecting node 1.
            let req = http::Request::builder()
                .method("PUT")
                .uri("/v1/dbs/att/kv/drop")
                .header("authorization", format!("Bearer {attacker}"))
                .body(Body::new(FailingBody(Some(Bytes::from_static(b"partial")))))
                .unwrap();
            let resp = sim.node(0).unwrap().router.clone().oneshot(req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

            let (s, body) = put_kv(0, "/v1/dbs/vic/kv/after-drop", &victim, b"ok").await;
            assert_eq!(s, 200, "victim write failed after dropped forward: {body}");
            sim.shutdown_all();
        });
    }

    #[test]
    fn long_poll_extends_deadline_by_wait_ms() {
        baserunna_util::run_paused(async {
            let w = crate::sim::cost::World::new(1, 1).await;
            let token = w.signup(0, "patient@x.io").await;
            w.create_db(0, &token, "d").await;
            let wait = Duration::from_millis(w.node(0).cfg.worker.engine.commit_timeout_ms) * 2;
            let started = tokio::time::Instant::now();
            let path = format!("/v1/dbs/d/changes?after=0&wait_ms={}", wait.as_millis());
            let r = w.call(0, "GET", &path, &token, Bytes::new()).await;
            assert_eq!(r.status, 200, "{}", r.json());
            assert!(started.elapsed() >= wait, "elapsed: {:?}", started.elapsed());
        });
    }
}

#[cfg(test)]
mod events_tests;

#[cfg(test)]
mod meta_tests;

#[cfg(test)]
mod txns_tests;
