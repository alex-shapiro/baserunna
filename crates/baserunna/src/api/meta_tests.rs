//! Tests for metadata commands through the HTTP API.

use super::META_BODY_MAX;
use crate::meta::ID_MAX;
use crate::sim::cost::World;
use baserunna_util::run_paused;
use bytes::Bytes;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

#[test]
fn metadata_api_rejects_ids_longer_than_id_limit() {
    run_paused(async {
        let world = World::new(1, 1).await;
        let admin_token = world.signup(0, "admin@x.io").await;
        let org = world.json(0, "POST", "/v1/orgs", &admin_token, json!({"name": "acme"})).await;
        assert_eq!(org["name"], "acme", "{org}");
        for (id_len, expected_status, expected_code) in
            [(ID_MAX, 404, "not_found"), (ID_MAX + 1, 400, "invalid_argument")]
        {
            let id = "a".repeat(id_len);
            for (method, path, body) in [
                ("DELETE", format!("/v1/me/sessions/{id}"), Bytes::new()),
                ("DELETE", format!("/v1/api-keys/{id}"), Bytes::new()),
                ("POST", format!("/v1/admin/users/{id}/disable"), Bytes::from("{}")),
                ("POST", format!("/v1/orgs/acme/members/{id}"), Bytes::from(r#"{"role":"reader"}"#)),
                ("DELETE", format!("/v1/orgs/acme/members/{id}"), Bytes::new()),
            ] {
                let route = path.replace(&id, "{id}");
                let response = world.call(0, method, &path, &admin_token, body).await;
                let actual = (response.status, response.json()["error"]["code"].clone());
                assert_eq!(
                    actual,
                    (expected_status, json!(expected_code)),
                    "{method} {route} with an ID of {id_len} bytes: {:?}",
                    response.json()
                );
            }
        }
    });
}

#[test]
fn metadata_api_rejects_bodies_over_body_limit() {
    run_paused(async {
        let world = World::new(1, 1).await;
        let token = world.signup(0, "admin@x.io").await;
        for path in ["/v1/api-keys", "/v1/orgs", "/v1/dbs"] {
            let fits = json!({"name": "a".repeat(META_BODY_MAX - 100)}).to_string();
            let response = world.call(0, "POST", path, &token, Bytes::from(fits)).await;
            assert_eq!(response.status, 400, "POST {path} with a body under the limit: {:?}", response.json());
            let too_large = json!({"name": "a".repeat(META_BODY_MAX)}).to_string();
            let response = world.call(0, "POST", path, &token, Bytes::from(too_large)).await;
            assert_eq!(response.status, 413, "POST {path} with a body over the limit: {:?}", response.json());
        }
    });
}

/// Creates 20 API keys and returns the longest response time in milliseconds.
async fn max_key_creation_ms(world: &World, token: &str) -> u128 {
    let mut max_ms = 0;
    for _ in 0..20 {
        let started = Instant::now();
        let response = world.call(1, "POST", "/v1/api-keys", token, Bytes::from(r#"{"name":"victim"}"#)).await;
        assert_eq!(response.status, 201, "{:?}", response.json());
        max_ms = max_ms.max(started.elapsed().as_millis());
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    max_ms
}

/// Maximum response time during a flood. This time permits a few store requests at [`STORE_LATENCY_MS`].
const RESPONSE_MAX_MS: u128 = 200;
const STORE_LATENCY_MS: u64 = 30;
/// Number of commands in a flood. Without the limit, a flood delays other users by more than 500 ms.
const FLOOD_CMDS: usize = 10_000;

#[test]
fn metadata_flood_does_not_delay_other_users() {
    run_paused(async {
        let world = Arc::new(World::new(3, STORE_LATENCY_MS).await);
        let attacker = world.signup(0, "attacker@x.io").await;
        let victim = world.signup(0, "victim@x.io").await;
        let mut flood = tokio::task::JoinSet::new();
        for i in 0..FLOOD_CMDS {
            let (world, attacker) = (world.clone(), attacker.clone());
            flood.spawn(async move {
                world.call(i % 3, "POST", "/v1/api-keys", &attacker, Bytes::from(r#"{"name":"flood"}"#)).await
            });
        }
        let victim_ms = max_key_creation_ms(&world, &victim).await;
        assert!(victim_ms <= RESPONSE_MAX_MS, "the victim waited {victim_ms} ms");
        let (mut created, mut rate_limited) = (0, 0);
        while let Some(response) = flood.join_next().await {
            let response = response.unwrap();
            match response.status {
                201 => created += 1,
                429 => rate_limited += 1,
                status => panic!("{status}: {:?}", response.json()),
            }
        }
        assert!(created > 0 && rate_limited > 0, "created {created}, rate limited {rate_limited}");
        let keys = world.json(0, "GET", "/v1/api-keys?limit=1", &attacker, json!({})).await;
        assert_eq!(keys["api_keys"].as_array().map(Vec::len), Some(1), "{keys}");
        world.shutdown();
    });
}

#[test]
fn user_can_sign_in_during_own_metadata_flood() {
    run_paused(async {
        let world = Arc::new(World::new(1, STORE_LATENCY_MS).await);
        let token = world.signup(0, "user@x.io").await;
        let mut flood = tokio::task::JoinSet::new();
        for _ in 0..FLOOD_CMDS {
            let (world, token) = (world.clone(), token.clone());
            flood.spawn(async move {
                world.call(0, "POST", "/v1/api-keys", &token, Bytes::from(r#"{"name":"flood"}"#)).await
            });
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
        let started = Instant::now();
        let credentials = json!({"email": "user@x.io", "password": "password-123"});
        let session = world.json(0, "POST", "/v1/auth/login", "", credentials).await;
        assert!(session["token"].is_string(), "{session}");
        let sign_in_ms = started.elapsed().as_millis();
        assert!(sign_in_ms <= RESPONSE_MAX_MS, "the user waited {sign_in_ms} ms");
        world.shutdown();
    });
}

#[test]
fn disconnected_clients_do_not_bypass_metadata_command_limit() {
    run_paused(async {
        let world = Arc::new(World::new(1, STORE_LATENCY_MS).await);
        let attacker = world.signup(0, "attacker@x.io").await;
        let victim = world.signup(0, "victim@x.io").await;
        const CONNECTIONS_PER_ROUND: usize = 2_000;
        for _ in 0..FLOOD_CMDS / CONNECTIONS_PER_ROUND {
            let mut connections = tokio::task::JoinSet::new();
            for _ in 0..CONNECTIONS_PER_ROUND {
                let (world, attacker) = (world.clone(), attacker.clone());
                connections.spawn(async move {
                    world.call(0, "POST", "/v1/api-keys", &attacker, Bytes::from(r#"{"name":"flood"}"#)).await
                });
            }
            // Wait until the commits enter the queue. Each command first completes a strong read.
            tokio::time::sleep(Duration::from_millis(STORE_LATENCY_MS + 10)).await;
            connections.shutdown().await;
        }
        let started = Instant::now();
        let response = world.call(0, "POST", "/v1/api-keys", &victim, Bytes::from(r#"{"name":"victim"}"#)).await;
        assert_eq!(response.status, 201, "{:?}", response.json());
        let victim_ms = started.elapsed().as_millis();
        assert!(victim_ms <= RESPONSE_MAX_MS, "the victim waited {victim_ms} ms");
        world.shutdown();
    });
}
