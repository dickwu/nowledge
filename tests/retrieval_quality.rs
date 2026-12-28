//! The same HTTP surface drives local, vector and optional HTTP ranking.
use std::sync::Arc;

use axum::{
    body::{to_bytes, Body},
    http::{Method, Request, StatusCode},
    routing::post,
    Json, Router,
};
use nowledge::{build_router, AppState, Config};
use serde_json::{json, Value};
use tower::ServiceExt;

fn local() -> Config {
    let mut config = Config::test();
    config.vector_match_enabled = false;
    config
}

fn router(config: Config) -> Router {
    build_router(AppState::new(Arc::new(config)))
}

async fn request(app: &Router, method: Method, path: &str, body: Value) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(path)
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 2_000_000).await.unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

async fn post_json(app: &Router, path: &str, body: Value) -> Value {
    let (status, body) = request(app, Method::POST, path, body).await;
    assert!(status.is_success(), "{path} {status} {}", body["error"]);
    body
}

async fn ingest(app: &Router, id: &str, text: &str) -> Value {
    post_json(
        app,
        "/v1/ingest/files:sync",
        json!({"owner_user_id":"a", "source_id":id,"revision_id":"v1","title":format!("Guide {id}"),
            "file_name":"guide.txt","content_type":"text/plain","content":text}),
    )
    .await
}

async fn link(app: &Router, from: &Value, to: &Value, relation: &str, rationale: &str) {
    post_json(
        app,
        "/v1/links",
        json!({"owner_user_id":"a","source_uri":from,
        "target_uri":to,"relation":relation,"rationale":rationale,"confidence":0.9}),
    )
    .await;
}

async fn search(app: &Router, query: &str, mut args: Value) -> Value {
    args["owner_user_id"] = json!("a");
    args["query"] = json!(query);
    post_json(app, "/v1/context/search", args).await
}

fn stage(result: &Value) -> &Value {
    result["stages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["stage"] == "retrieval")
        .unwrap()
}

#[tokio::test]
async fn expansion_is_bidirectional_bounded_to_one_hop_and_respects_filters() {
    let app = router(local());
    let first = ingest(&app, "seed", "quartzneedle").await;
    let second = ingest(&app, "outbound", "two").await;
    let third = ingest(&app, "inbound", "three").await;
    let fourth = ingest(&app, "distant", "four").await;
    link(
        &app,
        &first["source_document_uri"],
        &second["source_document_uri"],
        "supports",
        "forward",
    )
    .await;
    link(
        &app,
        &third["fragment_uris"][0],
        &first["fragment_uris"][0],
        "supports",
        "backward",
    )
    .await;
    link(
        &app,
        &third["fragment_uris"][0],
        &fourth["fragment_uris"][0],
        "supports",
        "second hop",
    )
    .await;
    let simple = search(&app, "quartzneedle", json!({})).await;
    assert_eq!(simple["hits"].as_array().unwrap().len(), 1);
    assert_eq!(stage(&simple)["latency_ms"]["link_expansion"], 0.0);
    let expanded = search(&app, "quartzneedle", json!({"expand_links":true})).await;
    assert_eq!(stage(&expanded)["linked_hits"], 2);
    let hits = expanded["hits"].as_array().unwrap();
    assert_eq!(hits.len(), 3);
    assert_eq!(hits[0]["source_id"], "seed");
    for id in ["inbound", "outbound"] {
        assert!(hits
            .iter()
            .any(|h| h["source_id"] == id && h["score_breakdown"]["linked"] == true));
    }
    let filtered = search(
        &app,
        "quartzneedle",
        json!({"expand_links":true,"filters":{"source_id":"seed"}}),
    )
    .await;
    assert_eq!(filtered["hits"].as_array().unwrap().len(), 1);
    let other = post_json(
        &app,
        "/v1/context/search",
        json!({"owner_user_id":"b","query":"quartzneedle","expand_links":true}),
    )
    .await;
    assert_eq!(other["hits"], json!([]));
    let id = expanded["trace_id"].as_str().unwrap();
    let (status, trace) = request(
        &app,
        Method::GET,
        &format!("/v1/debug/traces/{id}"),
        Value::Null,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(stage(&trace), stage(&expanded));
    let exported = serde_json::to_vec(&trace).unwrap();
    let mut cases = nowledge::retrieval_eval::sample(&exported[..], 1).unwrap();
    cases[0]
        .expected_context_uris
        .push(hits[0]["uri"].as_str().unwrap().into());
    let report = nowledge::retrieval_eval::evaluate(&cases).unwrap();
    assert_eq!(report.recall_at_k[&1], 1.0);
    assert_eq!(report.latency_ms["total"].count, 1);
    for phase in ["lexical", "vector", "rerank", "link_expansion", "total"] {
        assert!(stage(&trace)["latency_ms"][phase].as_f64().unwrap() >= 0.0);
    }
}

#[tokio::test]
async fn expansion_prioritizes_relevant_edges_and_allows_per_query_opt_out() {
    let mut config = local();
    config.expand_links = true;
    config.link_expansion_cap = 1;
    let app = router(config);
    let seed = ingest(&app, "seed", "zephyrneedle").await;
    for (id, rationale) in [("alpha", "irrelevant"), ("zulu", "zephyrneedle")] {
        let target = ingest(&app, id, "other body").await;
        link(
            &app,
            &seed["fragment_uris"][0],
            &target["fragment_uris"][0],
            "supports",
            rationale,
        )
        .await;
    }
    let expanded = search(&app, "zephyrneedle", json!({"scope":"state"})).await;
    assert_eq!(stage(&expanded)["linked_hits"], 1);
    assert_eq!(expanded["hits"][1]["source_id"], "zulu");
    let simple = search(
        &app,
        "zephyrneedle",
        json!({"scope":"state","expand_links":false}),
    )
    .await;
    assert_eq!(simple["hits"].as_array().unwrap().len(), 1);
    assert_eq!(stage(&simple)["expand_links"], false);
}

#[tokio::test]
async fn current_truth_outranks_history_and_supersession_beats_preferences() {
    let app = router(local());
    post_json(&app,"/v1/history/events",json!({
        "owner_user_id":"a","event_type":"note.created","entity_type":"note","entity_id":"e",
        "occurred_at":"2026-05-12T00:00:00Z","observed_at":"2026-05-12T00:01:00Z",
        "source_kind":"test","source_ref":{"kind":"test","id":"e"},"text":"lanternneedle historical"
    })).await;
    let mut fact = Value::Null;
    for (key, valid_to) in [("old", json!("2001-01-01T00:00:00Z")), ("new", Value::Null)] {
        let (status, result) = request(&app,Method::PUT,&format!("/v1/state/profile/facts/{key}"),
            json!({"owner_user_id":"a","state_type":"profile","statement":"lanternneedle present","valid_to":valid_to})).await;
        assert!(status.is_success());
        fact = result;
    }
    let default = search(&app, "lanternneedle", json!({})).await;
    assert_eq!(stage(&default)["scope"], "fragments");
    assert!(default["hits"]
        .as_array()
        .unwrap()
        .iter()
        .all(|h| h["layer"] != 0));
    let state = search(&app, "lanternneedle", json!({"scope":"state"})).await;
    assert_eq!(state["hits"].as_array().unwrap().len(), 1);
    assert_eq!(state["hits"][0]["layer"], 0);
    assert_eq!(state["hits"][0]["active_state"], true);
    assert_eq!(state["hits"][0]["freshness_tier"], "active_state");
    let both = search(&app, "lanternneedle", json!({"scope":"all"})).await;
    assert_eq!(both["hits"][0]["active_state"], true);
    let history = search(&app, "lanternneedle", json!({"freshness":"history"})).await;
    assert_eq!(history["hits"][0]["freshness_tier"], "history");
    let event_uri = history["hits"][0]["uri"].clone();
    link(
        &app,
        &fact["context_uri"],
        &event_uri,
        "supersedes",
        "updated",
    )
    .await;
    let updated = search(&app, "lanternneedle", json!({"freshness":"history"})).await;
    assert_eq!(updated["hits"][0]["active_state"], true);
    let stale = updated["hits"]
        .as_array()
        .unwrap()
        .iter()
        .find(|h| h["uri"] == event_uri)
        .unwrap();
    assert_eq!(stale["superseded"], true);
    assert_eq!(stale["freshness_tier"], "superseded");
    let restricted = search(
        &app,
        "lanternneedle",
        json!({"scope":"history","expand_links":true}),
    )
    .await;
    assert!(restricted["hits"]
        .as_array()
        .unwrap()
        .iter()
        .all(|h| h["active_state"] == false));
}

#[tokio::test]
async fn oversampling_and_exact_id_boost_preserve_fragment_offsets() {
    let mut config = Config::test();
    config.vector_match_enabled = true;
    config.vector_oversample_multiplier = 3;
    config.vector_oversample_cap = 2;
    let app = router(config);
    for id in ["exact-993", "other", "third", "fourth"] {
        ingest(&app, id, "common paragraph").await;
    }
    let out = search(&app, "common paragraph", json!({"limit":1,"scope":"state"})).await;
    assert_eq!(stage(&out)["shortlist_limit"], 2);
    assert_eq!(stage(&out)["vector_candidates"], 2);
    assert_eq!(out["hits"].as_array().unwrap().len(), 1);
    let exact = search(&app, "exact-993", json!({"scope":"state","limit":1})).await;
    let hit = &exact["hits"][0];
    assert_eq!(hit["source_id"], "exact-993");
    assert!(hit["score_breakdown"]["contextual"].as_f64().unwrap() > 0.0);
    assert_eq!(hit["snippet"], "common paragraph");
    assert_eq!(hit["char_start"], 0);
    assert_eq!(hit["char_end"], 16);
}

#[tokio::test]
async fn http_reranker_can_promote_a_shortlisted_hit_and_bad_responses_fall_back() {
    const PRIVATE_MARKER: &str = "synthetic-secret-marker";
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = Router::new()
        .route(
            "/valid",
            post(|Json(input): Json<Value>| async move {
                let docs = input["documents"].as_array().unwrap();
                assert_eq!(docs.len(), 2);
                assert!(input["query"].as_str().unwrap().starts_with("cobalt"));
                assert!(!input.to_string().contains(PRIVATE_MARKER));
                assert!(!input.to_string().contains("foreign-owner"));
                let scores = docs
                    .iter()
                    .map(|d| {
                        if d.as_str().unwrap().contains("promote") {
                            1.0
                        } else {
                            0.0
                        }
                    })
                    .collect::<Vec<_>>();
                Json(json!({"scores":scores}))
            }),
        )
        .route("/invalid", post(|| async { Json(json!({"scores":[1.2]})) }));
    let task = tokio::spawn(async move { axum::serve(listener, server).await.unwrap() });
    for (path, mode, winner) in [
        ("valid", "http", "other"),
        ("invalid", "local_fallback", "original"),
    ] {
        let mut config = local();
        config.openai_api_key = Some(PRIVATE_MARKER.into());
        config.reranker_url = Some(format!("http://{addr}/{path}"));
        let app = router(config);
        ingest(&app, "original", &format!("cobalt marker {PRIVATE_MARKER}")).await;
        ingest(&app, "other", "cobalt promote").await;
        post_json(&app, "/v1/ingest/files:sync", json!({
            "owner_user_id":"b","source_id":"foreign","title":"foreign-owner","revision_id":"v1",
            "content":"cobalt marker"
        })).await;
        let out = search(
            &app,
            &format!("cobalt marker {PRIVATE_MARKER}"),
            json!({"limit":1,"scope":"state"}),
        )
        .await;
        assert_eq!(stage(&out)["reranker"], mode);
        assert_eq!(out["hits"][0]["source_id"], winner);
    }
    task.abort();
}

#[tokio::test]
async fn invalid_scope_freshness_and_unbounded_configuration_are_rejected() {
    let app = router(local());
    for payload in [
        json!({"scope":"unrestricted","query":"test"}),
        json!({"freshness":"unrestricted","query":"test"}),
    ] {
        let (status, _) = request(&app, Method::POST, "/v1/context/search", payload).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }
    let mut config = local();
    config.validate_startup().unwrap();
    config.vector_oversample_multiplier = 0;
    assert!(config.validate_startup().is_err());
    config = local();
    config.link_expansion_cap = 51;
    assert!(config.validate_startup().is_err());
    config = local();
    config.reranker_url = Some("http://localhost/service?query=1".into());
    assert!(config.validate_startup().is_err());
}
