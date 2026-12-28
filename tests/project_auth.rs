use std::sync::Arc;

use axum::{
    body::{to_bytes, Body},
    http::{Method, Request, StatusCode},
    Router,
};
use nowledge::{build_router, AppState, Config};
use serde_json::{json, Value};
use tower::ServiceExt;

const ALPHA: &str = "fixture-svc-alpha";
const BETA: &str = "fixture-svc-beta";
const OWNER: &str = "fixture-bound-user";
const LEGACY: &str = "fixture-local-admin";

fn config() -> Config {
    let mut config = Config::test();
    config.tenant_id = "tenant-a".into();
    config.admin_token = Some(LEGACY.into());
    config.project_credentials = serde_json::from_value(json!([
        {"tenant_id":"tenant-a", "project_id":"alpha", "token":ALPHA,
            "scope":"tenant_service", "roles":["company_writer"]},
        {"tenant_id":"tenant-b", "project_id":"beta", "token":BETA,
            "scope":"tenant_service", "roles":["company_writer"]},
        {"tenant_id":"tenant-b", "project_id":"beta", "token":OWNER,
            "scope":"owner", "owner_user_id":"same-owner"}
    ]))
    .unwrap();
    config.validate_startup().unwrap();
    config
}

async fn call(
    app: &Router,
    method: Method,
    uri: &str,
    headers: &[(&str, &str)],
    body: Value,
) -> (StatusCode, Value) {
    let mut request = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream");
    for &(header, value) in headers {
        request = request.header(header, value);
    }
    let response = app
        .clone()
        .oneshot(request.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

async fn data(app: &Router, method: Method, uri: &str, key: &str, body: Value) -> Value {
    let (status, body) = call(app, method, uri, &[("x-api-key", key)], body).await;
    assert_eq!(status, StatusCode::OK, "{uri}");
    body
}

fn state_rpc(args: Value) -> Value {
    json!({"jsonrpc":"2.0","id":1,"method":"tools/call",
        "params":{"name":"nowledge_state","arguments":args}})
}

#[tokio::test]
async fn embedded_routers_fail_closed_on_ambiguous_project_bindings() {
    let mut cfg = config();
    cfg.project_credentials[1].tenant_id = cfg.tenant_id.clone();
    assert!(cfg.validate_startup().is_err());
    let state = AppState::new(Arc::new(cfg));
    assert_eq!(state.tenant_stores().count(), 1);
    let app = build_router(state);
    for key in [ALPHA, BETA] {
        let (status, _) = call(
            &app,
            Method::GET,
            "/v1/state/company-docs",
            &[("x-api-key", key)],
            Value::Null,
        )
        .await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }
}

#[tokio::test]
async fn configured_origin_can_preflight_auth_and_mcp_headers() {
    let mut cfg = config();
    cfg.cors_allowed_origins = vec!["https://agent.test".into()];
    let headers = [
        "x-api-key",
        "x-tenant-id",
        "x-project-id",
        "mcp-protocol-version",
    ];
    let request = Request::builder()
        .method(Method::OPTIONS)
        .uri("/v1/mcp")
        .header("origin", &cfg.cors_allowed_origins[0])
        .header("access-control-request-method", "POST")
        .header("access-control-request-headers", headers.join(","))
        .body(Body::empty())
        .unwrap();
    let response = build_router(AppState::new(Arc::new(cfg)))
        .oneshot(request)
        .await
        .unwrap();
    assert!(response.status().is_success());
    let allowed = response.headers()["access-control-allow-headers"]
        .to_str()
        .unwrap();
    for header in headers {
        assert!(allowed.split(',').any(|value| value.trim() == header));
    }
}

#[tokio::test]
async fn matching_dual_credentials_are_accepted_but_ambiguous_headers_are_rejected() {
    let app = build_router(AppState::new(Arc::new(config())));
    let bearer = format!("Bearer {BETA}");
    let valid = [
        ("authorization", bearer.as_str()),
        ("x-api-key", BETA),
        ("x-tenant-id", "tenant-b"),
        ("x-project-id", "beta"),
    ];
    let path = "/v1/history/users/same-owner/event-index";
    let (status, body) = call(&app, Method::PUT, path, &valid, json!({})).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["routing"]["tenant_id"], "tenant-b");
    let alpha = data(&app, Method::PUT, path, ALPHA, json!({})).await;
    assert_eq!(alpha["routing"]["tenant_id"], "tenant-a");
    assert_ne!(
        alpha["routing"]["event_index_uid"],
        body["routing"]["event_index_uid"]
    );

    for headers in [
        vec![],
        vec![("authorization", bearer.as_str()), ("x-api-key", ALPHA)],
        vec![("authorization", "Basic ignored"), ("x-api-key", BETA)],
        vec![
            ("authorization", bearer.as_str()),
            ("authorization", bearer.as_str()),
        ],
        vec![("x-api-key", ALPHA), ("x-api-key", BETA)],
        vec![("x-api-key", "fixture-unknown")],
    ] {
        let (status, _) = call(&app, Method::PUT, path, &headers, json!({})).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }
}

#[tokio::test]
async fn header_assertions_cannot_select_tenants_or_projects_on_http_or_mcp() {
    let app = build_router(AppState::new(Arc::new(config())));
    for headers in [
        vec![("x-api-key", ALPHA), ("x-tenant-id", "tenant-b")],
        vec![("x-api-key", BETA), ("x-project-id", "alpha")],
        vec![
            ("x-api-key", BETA),
            ("x-project-id", "beta"),
            ("x-project-id", "alpha"),
        ],
        vec![("x-api-key", LEGACY), ("x-tenant-id", "tenant-b")],
    ] {
        for (method, path, body) in [
            (Method::GET, "/v1/state/company-docs", Value::Null),
            (
                Method::POST,
                "/v1/mcp",
                json!({"jsonrpc":"2.0","id":1,"method":"ping"}),
            ),
        ] {
            let (status, _) = call(&app, method, path, &headers, body).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{path}");
        }
    }
}

#[tokio::test]
async fn project_only_deployment_isolates_history_sync_and_search_without_admin() {
    let mut cfg = config();
    cfg.admin_token = None;
    cfg.validate_startup().unwrap();
    let app = build_router(AppState::new(Arc::new(cfg)));
    let search = json!({"owner_user_id":"same-owner","query":"training"});
    let path = "/v1/context/search";
    assert_eq!(
        call(&app, Method::POST, path, &[], search.clone()).await.0,
        StatusCode::UNAUTHORIZED
    );
    for (key, marker) in [(ALPHA, "climbing"), (BETA, "running")] {
        let response = data(
            &app,
            Method::POST,
            "/v1/history/events",
            key,
            json!({
                "owner_user_id":"same-owner", "idempotency_key":"gfit-checkin-42-v1",
                "entity_type":"checkin","entity_id":"42","source_kind":"test",
                "source_ref":{"kind":"test","id":"shared-id"}, "event_type":"checkin",
                "text": format!("training for {marker}"),
                "occurred_at":"2026-07-01T00:00:00Z", "observed_at":"2026-07-01T00:01:00Z"
            }),
        )
        .await;
        assert_eq!(response["duplicate"], false);
    }
    for (key, own, other) in [
        (ALPHA, "climbing", "running"),
        (BETA, "running", "climbing"),
    ] {
        let bearer = format!("Bearer {key}");
        for (endpoint, request) in [
            (path, search.clone()),
            (
                "/v1/mcp",
                json!({"jsonrpc":"2.0","id":1,"method":"tools/call",
                "params":{"name":"nowledge_search","arguments":search}}),
            ),
        ] {
            let (status, response) = call(
                &app,
                Method::POST,
                endpoint,
                &[("authorization", &bearer)],
                request,
            )
            .await;
            assert_eq!(status, StatusCode::OK);
            let hits = response
                .get("hits")
                .unwrap_or(&response["result"]["structuredContent"]["hits"]);
            assert!(hits.to_string().contains(own), "{endpoint}");
            assert!(!hits.to_string().contains(other), "{endpoint}");
        }
    }
}

#[tokio::test]
async fn project_keys_isolate_identical_owner_facts_and_mcp_reads() {
    let state = AppState::new(Arc::new(config()));
    assert_eq!(state.tenant_stores().count(), 2);
    let app = build_router(state.clone());
    let path = "/v1/state/profile/facts/plan";
    for (key, tenant, marker) in [
        (ALPHA, "tenant-a", "cycling"),
        (BETA, "tenant-b", "swimming"),
    ] {
        let fact = data(
            &app,
            Method::PUT,
            path,
            key,
            json!({"owner_user_id":"same-owner","state_type":"profile","statement":marker,
                "tenant_id":"untrusted", "project_id":"untrusted"}),
        )
        .await;
        assert_eq!(fact["item"]["tenant_id"], tenant);
        assert_eq!(fact["item"]["current_version"], 1);
    }
    for (key, marker) in [
        (ALPHA, "cycling"),
        (BETA, "swimming"),
        (LEGACY, "cycling"),
        (OWNER, "swimming"),
    ] {
        let item = data(
            &app,
            Method::GET,
            &format!("{path}?owner_user_id=same-owner"),
            key,
            Value::Null,
        )
        .await;
        assert_eq!(item["item"]["statement"], marker);
        let args = if key == OWNER {
            json!({})
        } else {
            json!({"owner_user_id":"same-owner"})
        };
        let rpc = data(&app, Method::POST, "/v1/mcp", key, state_rpc(args)).await;
        let hits = rpc["result"]["structuredContent"]["hits"]
            .as_array()
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0]["snippet"], marker);
    }
    let (status, _) = call(
        &app,
        Method::POST,
        "/v1/mcp",
        &[("x-api-key", OWNER)],
        state_rpc(json!({"owner_user_id":"someone-else"})),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = call(
        &app,
        Method::GET,
        &format!("{path}?owner_user_id=someone-else"),
        &[("x-api-key", OWNER)],
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    state.shutdown().await;
}

#[tokio::test]
async fn identical_shared_source_ids_stay_local_and_project_writers_never_become_admin() {
    let mut cfg = config();
    cfg.allow_legacy_shared_writer = true;
    let app = build_router(AppState::new(Arc::new(cfg)));
    let path = "/v1/state/company-docs/common";
    let revisions = format!("{path}/revisions");
    for (key, title) in [(ALPHA, "Alpha handbook"), (BETA, "Beta handbook")] {
        let revision = data(
            &app,
            Method::POST,
            &revisions,
            key,
            json!({"title":title,"content":title,"ingest":false,"force_create":true}),
        )
        .await;
        let activate = format!(
            "{revisions}/{}/activate",
            revision["revision_id"].as_str().unwrap()
        );
        data(&app, Method::POST, &activate, key, json!({})).await;
    }
    for (key, title) in [(ALPHA, "Alpha handbook"), (OWNER, "Beta handbook")] {
        let source = data(&app, Method::GET, path, key, Value::Null).await;
        assert_eq!(source["title"], title);
        let rpc = data(
            &app,
            Method::POST,
            "/v1/mcp",
            key,
            state_rpc(json!({"kind":"company_docs"})),
        )
        .await;
        let docs = rpc["result"]["structuredContent"]["hits"]
            .as_array()
            .unwrap();
        assert_eq!(docs.len(), 1);
        assert_eq!(docs[0]["title"], title);
    }
    for (method, path, key) in [
        (Method::GET, "/healthz", BETA),
        (Method::DELETE, path, BETA),
        (Method::POST, "/v1/state/company-docs/preflight", OWNER),
    ] {
        let (status, _) = call(&app, method, path, &[("x-api-key", key)], json!({})).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{path}");
    }
}

#[tokio::test]
async fn all_configured_project_keys_are_redacted_for_every_tenant() {
    let app = build_router(AppState::new(Arc::new(config())));
    for key in [ALPHA, BETA] {
        let fact = data(
            &app,
            Method::PUT,
            "/v1/state/profile/facts/redaction",
            key,
            json!({"owner_user_id":"same-owner","state_type":"profile",
                "statement":format!("Redact {ALPHA} and {BETA} and {OWNER}")}),
        )
        .await;
        let rpc = data(
            &app,
            Method::POST,
            "/v1/mcp",
            key,
            state_rpc(json!({"owner_user_id":"same-owner"})),
        )
        .await;
        for secret in [ALPHA, BETA, OWNER] {
            assert!(!fact.to_string().contains(secret));
            assert!(!rpc.to_string().contains(secret));
        }
    }
}
