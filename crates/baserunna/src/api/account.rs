//! Authentication, account self-service, API key, admin and internal routes.

use super::{
    Auth, ClientAddr, Endpoints as _, JsonBody, Params, QueryOf, Reply, Req, SESSION_COOKIE, cookie, credential, paging,
};
use crate::auth;
use crate::meta::{self, ApiKey, MetaCmd, SignInMethod, SignedUp};
use crate::node::{Credential, Node, Principal};
use axum::Router;
use axum::extract::{Path, State};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use baserunna_api::{self as api, Endpoint};
use baserunna_storage::engine::Txn;
use baserunna_util::error::{Error, Result};
use http::{HeaderMap, HeaderValue, StatusCode};
use serde::Deserialize;
use serde_json::{Value as Json, json};
use std::sync::Arc;

pub fn routes() -> Router<Arc<Node>> {
    Router::new()
        .endpoint::<api::SignUp, _>(signup)
        .endpoint::<api::LogIn, _>(login)
        .route("/v1/auth/logout", post(logout))
        .route("/v1/auth/google/start", get(google_start))
        .route("/v1/auth/google/callback", get(google_callback))
        .route("/v1/auth/verify-email", post(verify_email))
        .route("/v1/auth/password-reset", post(request_reset))
        .route("/v1/auth/password-reset/confirm", post(confirm_reset))
        .endpoint::<api::GetMe, _>(me)
        .route(api::GetMe::ROUTE, delete(delete_me))
        .route("/v1/me/password", post(change_password))
        .route("/v1/me/verify-email", post(send_verification))
        .route("/v1/me/sessions", get(list_sessions).delete(revoke_other_sessions))
        .route("/v1/me/sessions/{id}", delete(revoke_session))
        .endpoint::<api::ListApiKeys, _>(list_keys)
        .endpoint::<api::CreateApiKey, _>(create_key)
        .endpoint::<api::DeleteApiKey, _>(delete_key)
        .route("/v1/admin/users", get(admin_users))
        .route("/v1/admin/users/{id}/disable", post(admin_disable))
        .route("/v1/admin/nodes", get(admin_nodes))
        .endpoint::<api::GetMetrics, _>(admin_metrics)
        .endpoint::<api::ResetMetrics, _>(reset_metrics)
}

/// Formats the `Set-Cookie` header value for a session cookie.
pub fn session_cookie(node: &Node, token: &str, max_age_s: u64) -> HeaderValue {
    let secure = if node.cfg.secure_cookies { "; Secure" } else { "" };
    HeaderValue::from_str(&format!(
        "{SESSION_COOKIE}={token}; Path=/; HttpOnly; SameSite=Lax; Max-Age={max_age_s}{secure}"
    ))
    .unwrap_or_else(|_| HeaderValue::from_static(""))
}

fn with_cookie(mut r: Response, c: HeaderValue) -> Response {
    r.headers_mut().append(http::header::SET_COOKIE, c);
    r
}

fn session_reply<E: Endpoint<Response = api::Session>>(node: &Node, token: String, user: &meta::User) -> Reply<E> {
    let cookie = session_cookie(node, &token, node.cfg.session_ttl_ms / 1000);
    Reply::new(api::Session { token, user: user.public() }).header(http::header::SET_COOKIE, cookie)
}

async fn signup(
    State(node): State<Arc<Node>>,
    client: ClientAddr,
    Req(c): Req<api::SignUp>,
) -> Result<Reply<api::SignUp>> {
    let user = node.password_signup(&client.0, &c.email, &c.password).await?;
    let token = node.create_session(&user.id, Some(&client.0), SignInMethod::Signup).await?;
    Ok(session_reply(&node, token, &user))
}

async fn login(
    State(node): State<Arc<Node>>,
    client: ClientAddr,
    Req(c): Req<api::LogIn>,
) -> Result<Reply<api::LogIn>> {
    let user = node.password_login(&client.0, &c.email, &c.password).await?;
    let token = node.create_session(&user.id, Some(&client.0), SignInMethod::Password).await?;
    Ok(session_reply(&node, token, &user))
}

async fn logout(State(node): State<Arc<Node>>, headers: HeaderMap) -> Result<Response> {
    let token = credential(&headers).ok_or_else(|| Error::Unauthenticated("missing credentials".into()))?;
    let p = node.authenticate(&token).await?;
    let Credential::Session { token_hash } = &p.cred else {
        return Err(Error::invalid("API keys cannot log out; revoke the key instead"));
    };
    node.run_meta(MetaCmd::DeleteSession { user_id: p.user.id.clone(), token_hash: token_hash.clone() }).await?;
    node.forget_credential(&token);
    Ok(with_cookie(axum::Json(json!({})).into_response(), session_cookie(&node, "", 0)))
}

fn safe_return_to(s: Option<&String>) -> String {
    match s {
        Some(r) if r.starts_with('/') && !r.starts_with("//") && !r.contains('\\') => r.clone(),
        _ => "/console".into(),
    }
}

const OAUTH_COOKIE: &str = "brs_oauth";

fn redirect_uri(node: &Node) -> String {
    node.link("/v1/auth/google/callback")
}

async fn google_start(State(node): State<Arc<Node>>, client: ClientAddr, q: Params) -> Result<Response> {
    let oidc = node.services.oidc.clone().ok_or_else(|| Error::not_found("Google sign-in is not configured"))?;
    let auth_key = format!("auth:{}", client.0);
    node.limiter.take(&[(&auth_key, node.cfg.limits.auth_per_client)], "sign-in attempts")?;
    let state = node.env.random_hex(16);
    let ret = safe_return_to(q.get("return_to"));
    let signed = auth::sign_value(&node.cookie_key(), &format!("{state}|{ret}"), node.now_ms() + 600_000);
    let url = oidc.authorize_url(&state, &redirect_uri(&node));
    let mut r = (StatusCode::FOUND, [(http::header::LOCATION, url)]).into_response();
    let secure = if node.cfg.secure_cookies { "; Secure" } else { "" };
    if let Ok(v) = HeaderValue::from_str(&format!(
        "{OAUTH_COOKIE}={signed}; Path=/v1/auth/google; HttpOnly; SameSite=Lax; Max-Age=600{secure}"
    )) {
        r.headers_mut().append(http::header::SET_COOKIE, v);
    }
    Ok(r)
}

async fn google_callback(
    State(node): State<Arc<Node>>,
    client: ClientAddr,
    headers: HeaderMap,
    q: Params,
) -> Result<Response> {
    let oidc = node.services.oidc.clone().ok_or_else(|| Error::not_found("Google sign-in is not configured"))?;
    let auth_key = format!("auth:{}", client.0);
    node.limiter.take(&[(&auth_key, node.cfg.limits.auth_per_client)], "sign-in attempts")?;
    let bad = |m: &str| Error::Unauthenticated(format!("Google sign-in failed: {m}"));
    if let Some(e) = q.get("error") {
        return Err(bad(e));
    }
    let signed = cookie(&headers, OAUTH_COOKIE).ok_or_else(|| bad("missing state cookie"))?;
    let payload = auth::verify_signed(&node.cookie_key(), &signed, node.now_ms()).ok_or_else(|| bad("bad state"))?;
    let (state, ret) = payload.split_once('|').ok_or_else(|| bad("bad state"))?;
    if q.get("state").map(|s| s.as_str()) != Some(state) {
        return Err(bad("state mismatch"));
    }
    let code = q.get("code").ok_or_else(|| bad("missing code"))?;
    let id_token = oidc.exchange_code(code, &redirect_uri(&node)).await?;
    let jwks = oidc.jwks().await?;
    let claims = auth::verify_id_token(&id_token, &jwks, oidc.client_id(), oidc.issuers(), node.now_ms())?;
    let r: SignedUp = node
        .run_meta_as(MetaCmd::GoogleLogin {
            new_id: node.env.random_hex(8),
            sub: claims.sub,
            email: claims.email,
            email_verified: claims.email_verified,
            policy: node.cfg.signup,
        })
        .await?;
    // Evict cached user entries after linking a Google account.
    node.forget_user(&r.user.id);
    let token = node.create_session(&r.user.id, Some(&client.0), SignInMethod::Google).await?;
    let ret = safe_return_to(Some(&ret.to_string()));
    let r = (StatusCode::FOUND, [(http::header::LOCATION, ret)]).into_response();
    let r = with_cookie(r, session_cookie(&node, &token, node.cfg.session_ttl_ms / 1000));
    let clear = HeaderValue::from_static("brs_oauth=; Path=/v1/auth/google; HttpOnly; Max-Age=0");
    Ok(with_cookie(r, clear))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TokenBody {
    token: String,
}

async fn verify_email(
    State(node): State<Arc<Node>>,
    client: ClientAddr,
    JsonBody(b): JsonBody<TokenBody>,
) -> Result<axum::Json<Json>> {
    node.verify_email(&client.0, &b.token).await?;
    Ok(axum::Json(json!({})))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ResetRequest {
    email: String,
}

async fn request_reset(
    State(node): State<Arc<Node>>,
    client: ClientAddr,
    JsonBody(b): JsonBody<ResetRequest>,
) -> Result<axum::Json<Json>> {
    node.request_password_reset(&client.0, &b.email).await?;
    Ok(axum::Json(json!({})))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ResetConfirm {
    token: String,
    password: String,
}

async fn confirm_reset(
    State(node): State<Arc<Node>>,
    client: ClientAddr,
    JsonBody(b): JsonBody<ResetConfirm>,
) -> Result<Response> {
    let (user, token) = node.reset_password(&client.0, &b.token, &b.password).await?;
    let cookie = session_cookie(&node, &token, node.cfg.session_ttl_ms / 1000);
    Ok(with_cookie(axum::Json(api::Session { token, user: user.public() }).into_response(), cookie))
}

async fn me(State(node): State<Arc<Node>>, Auth(p): Auth, _: Req<api::GetMe>) -> Result<Reply<api::GetMe>> {
    let credential = match &p.cred {
        Credential::Session { .. } => api::Credential::Session,
        Credential::ApiKey { id, db_id, read_only, rate_limit } => {
            let mut t = node.sys_read().await?;
            let db = key_db_ref(&mut t, db_id.as_deref()).await?;
            api::Credential::ApiKey { id: id.clone(), db, read_only: *read_only, rate_limit: *rate_limit }
        }
    };
    Ok(Reply::new(api::Me { user: p.user.public(), credential }))
}

/// Resolves an API key's scoped database ID to its display reference.
async fn key_db_ref(t: &mut Txn, db_id: Option<&str>) -> Result<Option<String>> {
    let Some(id) = db_id else { return Ok(None) };
    match meta::get_db(t, id).await? {
        Some(d) => Ok(Some(super::data::db_ref(t, &d).await?)),
        None => Ok(None),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Confirm {
    #[serde(default)]
    password: Option<String>,
}

async fn delete_me(State(node): State<Arc<Node>>, Auth(p): Auth, JsonBody(c): JsonBody<Confirm>) -> Result<Response> {
    node.delete_account(&p, c.password.as_deref()).await?;
    Ok(with_cookie(axum::Json(json!({})).into_response(), session_cookie(&node, "", 0)))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PasswordChange {
    #[serde(default)]
    current_password: Option<String>,
    new_password: String,
}

async fn change_password(
    State(node): State<Arc<Node>>,
    Auth(p): Auth,
    JsonBody(c): JsonBody<PasswordChange>,
) -> Result<axum::Json<Json>> {
    node.change_password(&p, c.current_password.as_deref(), &c.new_password).await?;
    Ok(axum::Json(json!({})))
}

async fn send_verification(State(node): State<Arc<Node>>, Auth(p): Auth) -> Result<axum::Json<Json>> {
    node.send_verification(&p).await?;
    Ok(axum::Json(json!({})))
}

async fn list_sessions(State(node): State<Arc<Node>>, Auth(p): Auth, q: Params) -> Result<axum::Json<Json>> {
    let current = p.session_hash()?;
    let (limit, cursor) = paging(&q)?;
    let mut t = node.sys_read_strong().await?;
    let user = meta::get_user(&mut t, &p.user.id).await?.ok_or_else(|| Error::Unauthenticated("no account".into()))?;
    let page = meta::sessions_page(&mut t, &p.user.id, limit, cursor).await?;
    let now = node.now_ms() as i64;
    // Sessions invalidated by a password change may not be deleted yet.
    let sessions: Vec<Json> =
        page.items.iter().filter(|s| s.is_live(&user, now)).map(|s| s.public_json(s.token_hash == current)).collect();
    Ok(axum::Json(json!({"sessions": sessions, "next_cursor": page.next_cursor})))
}

async fn revoke_other_sessions(State(node): State<Arc<Node>>, Auth(p): Auth) -> Result<axum::Json<Json>> {
    let n = node.revoke_sessions(&p.user.id, Some(p.session_hash()?)).await?;
    Ok(axum::Json(json!({"revoked": n})))
}

async fn revoke_session(State(node): State<Arc<Node>>, Auth(p): Auth, Path(id): Path<String>) -> Result<Response> {
    meta::check_id(&id)?;
    let current = node.revoke_session(&p, &id).await?;
    let resp = axum::Json(json!({"current": current})).into_response();
    Ok(if current { with_cookie(resp, session_cookie(&node, "", 0)) } else { resp })
}

async fn list_keys(
    State(node): State<Arc<Node>>,
    Auth(p): Auth,
    QueryOf(q): QueryOf<api::PageQuery>,
    _: Req<api::ListApiKeys>,
) -> Result<Reply<api::ListApiKeys>> {
    p.require_session()?;
    let limit = baserunna_storage::ops::page_limit(q.limit)?;
    let mut t = node.sys_read_strong().await?;
    let page = meta::api_keys_page(&mut t, &p.user.id, limit, q.cursor.filter(|c| !c.is_empty())).await?;
    let mut api_keys = Vec::new();
    for k in page.items {
        let db = key_db_ref(&mut t, k.db_id.as_deref()).await?;
        api_keys.push(k.public(db));
    }
    Ok(Reply::new(api::ApiKeyPage { api_keys, next_cursor: page.next_cursor }))
}

async fn create_key(
    State(node): State<Arc<Node>>,
    Auth(p): Auth,
    Req(c): Req<api::CreateApiKey>,
) -> Result<Reply<api::CreateApiKey>> {
    p.require_session()?;
    if c.name.trim().is_empty() || c.name.len() > 100 {
        return Err(Error::invalid("key names are 1-100 characters"));
    }
    if c.rate_limit.is_some_and(|r| !(1..=1_000_000).contains(&r)) {
        return Err(Error::invalid("rate_limit is 1 to 1000000 requests per second"));
    }
    let db_id = match &c.db {
        Some(name) => Some(node.resolve_db(&p, name).await?.0.id),
        None => None,
    };
    let (full, id, secret_hash) = auth::new_api_key(&node.env);
    let key = ApiKey {
        id: id.clone(),
        user_id: p.user.id.clone(),
        name: c.name.clone(),
        secret_hash,
        db_id,
        read_only: c.read_only,
        rate_limit: c.rate_limit,
        created_at: node.now_ms() as i64,
    };
    node.run_meta(MetaCmd::CreateApiKey { key: key.clone() }).await?;
    Ok(Reply::new(api::CreatedApiKey { key: full, api_key: key.public(c.db) }))
}

async fn delete_key(
    State(node): State<Arc<Node>>,
    Auth(p): Auth,
    Path(id): Path<String>,
    _: Req<api::DeleteApiKey>,
) -> Result<Reply<api::DeleteApiKey>> {
    p.require_session()?;
    meta::check_id(&id)?;
    node.run_meta(MetaCmd::DeleteApiKey { id: id.clone(), user_id: p.user.id.clone() }).await?;
    node.forget_api_key(&id);
    Ok(Reply::new(api::Empty {}))
}

async fn admin_users(State(node): State<Arc<Node>>, Auth(p): Auth, q: Params) -> Result<axum::Json<Json>> {
    p.require_admin()?;
    p.require_unscoped()?;
    let (limit, cursor) = paging(&q)?;
    let mut t = node.sys_read_strong().await?;
    let page = meta::users_page(&mut t, limit, cursor).await?;
    let users: Vec<Json> = page.items.iter().map(|u| u.public_json()).collect();
    Ok(axum::Json(json!({"users": users, "next_cursor": page.next_cursor})))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Disable {
    #[serde(default = "yes")]
    disabled: bool,
}

fn yes() -> bool {
    true
}

async fn admin_disable(
    State(node): State<Arc<Node>>,
    Auth(p): Auth,
    Path(id): Path<String>,
    JsonBody(d): JsonBody<Disable>,
) -> Result<axum::Json<Json>> {
    p.require_admin()?;
    p.require_writable()?;
    p.require_unscoped()?;
    meta::check_id(&id)?;
    node.run_meta(MetaCmd::SetDisabled { actor: p.user.id.clone(), user_id: id.clone(), disabled: d.disabled }).await?;
    node.forget_user(&id);
    Ok(axum::Json(json!({})))
}

async fn admin_metrics(
    State(node): State<Arc<Node>>,
    Auth(p): Auth,
    _: Req<api::GetMetrics>,
) -> Result<Reply<api::GetMetrics>> {
    Ok(Reply::new(metrics(&node, &p)?))
}

async fn reset_metrics(
    State(node): State<Arc<Node>>,
    Auth(p): Auth,
    _: Req<api::ResetMetrics>,
) -> Result<Reply<api::ResetMetrics>> {
    let out = metrics(&node, &p)?;
    node.engine.shared.metrics.reset();
    for w in node.workers() {
        w.engine.shared.metrics.reset();
    }
    node.metrics.reset();
    Ok(Reply::new(out))
}

fn metrics(node: &Node, p: &Principal) -> Result<api::Metrics> {
    p.require_admin()?;
    p.require_unscoped()?;
    let mut out = api::Metrics { node: node.id.clone(), ..api::Metrics::default() };
    let workers = node.workers();
    let all = std::iter::once(node.engine.shared.metrics.as_ref())
        .chain(workers.iter().map(|w| w.engine.shared.metrics.as_ref()));
    baserunna_storage::metrics::StoreMetrics::fill_all(all, &mut out);
    node.metrics.fill(&mut out);
    Ok(out)
}

async fn admin_nodes(State(node): State<Arc<Node>>, Auth(p): Auth) -> Result<axum::Json<Json>> {
    p.require_admin()?;
    p.require_unscoped()?;
    node.refresh_members().await?;
    let live: Vec<String> = node.live_members().into_iter().map(|n| n.id).collect();
    let mut members = node.members();
    if !members.iter().any(|n| n.id == node.id) {
        let started_at = node.started_ms as i64;
        members.push(crate::meta::NodeRecord {
            id: node.id.clone(),
            addr: node.cfg.addr.clone(),
            started_at,
            heartbeat_at: started_at,
        });
    }
    let nodes: Vec<Json> = members
        .into_iter()
        .map(|n| {
            json!({
                "id": n.id, "addr": n.addr, "started_at": n.started_at,
                "heartbeat_at": n.heartbeat_at, "live": live.contains(&n.id),
            })
        })
        .collect();
    Ok(axum::Json(json!({"nodes": nodes, "this_node": node.id})))
}

pub async fn internal_meta(
    State(node): State<Arc<Node>>,
    JsonBody(cmd): JsonBody<MetaCmd>,
) -> Result<axum::Json<Json>> {
    let mut last = Error::unavailable("system database busy");
    for _ in 0..5 {
        match node.run_meta_local(&cmd).await {
            Ok(r) => return Ok(axum::Json(r)),
            Err(e @ Error::Conflict(_)) => last = e,
            Err(e) => return Err(e),
        }
    }
    Err(last)
}
