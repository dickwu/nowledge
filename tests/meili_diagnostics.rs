use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

use axum::{
    body::{to_bytes, Body},
    http::{Request, StatusCode},
    response::IntoResponse,
    routing::get,
    Json, Router,
};
use nowledge::{build_router, config::BearerTokenScope, meili::settings_for, AppState, Config};
use serde_json::{json, Value};
use tower::ServiceExt;

async fn fixture(version: &'static str) -> (Router, Arc<AtomicUsize>) {
    let probes = Arc::new(AtomicUsize::new(0));
    let counter = probes.clone();
    let upstream = Router::new()
        .route("/health", get(|| async { StatusCode::OK }))
        .route(
            "/version",
            get(move || async move {
                counter.fetch_add(1, Ordering::Relaxed);
                match version {
                    "denied" => StatusCode::FORBIDDEN.into_response(),
                    "stalled" => std::future::pending().await,
                    _ => Json(json!({"pkgVersion": version, "commitSha": "private-metadata"}))
                        .into_response(),
                }
            }),
        )
        .route(
            "/indexes/rag_company_context/settings",
            get(|| async {
                let mut settings = settings_for("rag_company_context");
                settings["typoTolerance"]["disableOnAttributes"] = json!([]);
                settings["embedders"] = json!({"default": {"apiKey": "private-metadata"}});
                Json(settings)
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, upstream).await.unwrap() });
    let mut config = Config::test();
    config.meili_url = Some(format!("http://{address}"));
    config.health_require_llm = false;
    config.admin_token = Some("debug-admin-test".to_string());
    config.bearer_token = Some("debug-user-test".to_string());
    config.bearer_token_scope = Some(BearerTokenScope::TenantService);
    (build_router(AppState::new(Arc::new(config))), probes)
}

async fn call(app: &Router, path: &str, body: Value, admin: bool) -> (StatusCode, Value) {
    let builder = if body.is_null() {
        Request::get(path)
    } else {
        Request::post(path)
    };
    let request = builder
        .header(
            "Authorization",
            if admin {
                "Bearer debug-admin-test"
            } else {
                "Bearer debug-user-test"
            },
        )
        .header("Content-Type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1_000_000).await.unwrap();
    let body: Value = serde_json::from_slice(&bytes).unwrap();
    assert!(!body.to_string().contains("private-metadata"));
    (status, body)
}

#[tokio::test]
async fn only_admin_health_probes_the_version_and_probe_failures_never_gate_readiness() {
    for (upstream, reported, supported) in [
        ("1.56.1", Some("1.56.1"), false),
        ("1.60.0", Some("1.60.0"), true),
        ("1.61.2", Some("1.61.2"), true),
        ("denied", None, false),
        ("garbage", None, false),
        ("stalled", None, false),
    ] {
        let (app, probes) = fixture(upstream).await;
        let (status, ready) = call(&app, "/readyz", Value::Null, false).await;
        assert_eq!(status, StatusCode::OK, "{ready}");
        assert_eq!(ready["dependencies"]["meilisearch"], "ok");
        assert_eq!(probes.load(Ordering::Relaxed), 0);
        let (status, health) = call(&app, "/healthz", Value::Null, true).await;
        assert_eq!(status, StatusCode::OK, "{health}");
        let meili = &health["meilisearch"];
        assert_eq!(meili["healthy"], true);
        assert_eq!(meili["version"], json!(reported));
        assert_eq!(meili["capabilities"]["supports_vector_filters"], supported);
        assert_eq!(meili["capabilities"]["supports_embedder_health"], supported);
        assert_eq!(probes.load(Ordering::Relaxed), 1);
    }
}

#[tokio::test]
async fn projected_settings_audit_is_read_only_and_restricted_to_registered_indexes() {
    let (app, _) = fixture("1.56.1").await;
    let path = "/v1/debug/meili/search";
    let audit = json!({"index_uid": "rag_company_context", "settings_audit": true});
    assert_eq!(
        call(&app, path, audit.clone(), false).await.0,
        StatusCode::FORBIDDEN
    );
    for index in ["foreign", "rag_context__t_foreign__u_other"] {
        let request = json!({"index_uid": index, "settings_audit": true});
        assert_eq!(
            call(&app, path, request, true).await.0,
            StatusCode::FORBIDDEN
        );
    }
    let (status, body) = call(&app, path, audit, true).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["matches"], false);
    assert_eq!(
        body["current"]["typoTolerance"]["disableOnAttributes"],
        json!([])
    );
    assert!(body["current"].get("embedders").is_none());
    for (field, attribute) in [
        ("filterableAttributes", "tenant_id"),
        ("searchableAttributes", "body"),
    ] {
        assert!(body["current"][field]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v == attribute));
    }
    assert!(body["desired"]["typoTolerance"]["disableOnAttributes"]
        .as_array()
        .unwrap()
        .iter()
        .any(|v| v == "source_id"));
}
