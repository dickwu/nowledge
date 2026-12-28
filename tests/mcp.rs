//! Exercise MCP exclusively through the registered HTTP boundary.
use std::sync::Arc;

use axum::{
    body::{to_bytes, Body},
    http::{Method, Request, StatusCode},
    Router,
};
use nowledge::{
    build_router,
    config::{AuthUserConfig, AuthUserScope},
    AppState, Config,
};
use serde_json::{json, Value};
use tower::ServiceExt;

const ALICE: &str = "fixture-alice-auth";
const BOB: &str = "fixture-bob-auth";
const BFF: &str = "fixture-project-bff";
const ADMIN: &str = "fixture-admin-auth";

fn app() -> Router {
    let mut config = Config::test();
    config.max_search_limit = 20;
    config.cors_allowed_origins = vec!["https://hub.test".into()];
    config.admin_token = Some(ADMIN.into());
    config.auth_users = vec![
        AuthUserConfig {
            token: ALICE.into(),
            scope: AuthUserScope::Owner {
                owner_user_id: "alice".into(),
            },
            roles: vec!["user".into()],
        },
        AuthUserConfig {
            token: BOB.into(),
            scope: AuthUserScope::Owner {
                owner_user_id: "bob".into(),
            },
            roles: vec!["user".into()],
        },
        AuthUserConfig {
            token: BFF.into(),
            scope: AuthUserScope::TenantService,
            roles: vec!["company_writer".into()],
        },
    ];
    build_router(AppState::new(Arc::new(config)))
}

async fn request(
    app: &Router,
    method: Method,
    uri: &str,
    key: &str,
    headers: &[(&str, &str)],
    body: String,
) -> (StatusCode, Value) {
    let mut req = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream");
    if !key.is_empty() {
        req = req.header("authorization", format!("Bearer {key}"));
    }
    for (name, value) in headers {
        req = req.header(*name, *value);
    }
    let response = app
        .clone()
        .oneshot(req.body(Body::from(body)).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1_048_576).await.unwrap();
    let body = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (status, body)
}

async fn rpc(app: &Router, key: &str, message: Value) -> (StatusCode, Value) {
    request(app, Method::POST, "/v1/mcp", key, &[], message.to_string()).await
}

fn invocation(tool: &str, arguments: Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": "call-1",
        "method": "tools/call",
        "params": {"name":tool,"arguments":arguments}
    })
}

async fn tool(app: &Router, key: &str, tool: &str, args: Value) -> Value {
    let (status, response) = rpc(app, key, invocation(tool, args)).await;
    assert_eq!(status, StatusCode::OK, "{response}");
    assert_eq!(response["id"], "call-1");
    let result = &response["result"];
    assert_eq!(result["isError"], false, "{response}");
    let text: Value = serde_json::from_str(result["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(text, result["structuredContent"]);
    text
}

async fn write(app: &Router, method: Method, uri: &str, key: &str, body: Value) -> Value {
    let (status, value) = request(app, method, uri, key, &[], body.to_string()).await;
    assert_eq!(status, StatusCode::OK, "{value}");
    value
}

async fn event(app: &Router) {
    write(
        app,
        Method::POST,
        "/v1/history/events",
        ALICE,
        json!({
            "event_type":"workout.logged","entity_type":"workout","entity_id":"session42",
            "occurred_at":"2026-07-01T00:00:00Z","observed_at":"2026-07-01T00:01:00Z",
            "source_kind":"test","source_ref":{"kind":"test","id":"source42"},
            "text":format!("alpine-marker {} The end.", "warmup ".repeat(100)),
            "payload":{"private_marker":"overview-only","api_key":"fixture-sensitive-value"}
        }),
    )
    .await;
}

#[tokio::test]
async fn transport_negotiates_versions_accepts_notifications_and_lists_five_tools() {
    let app = app();
    for (proposed, expected) in [("2025-06-18", "2025-06-18"), ("2099-01-01", "2025-11-25")] {
        let initialize = json!({
            "jsonrpc": "2.0", "id": 0, "method": "initialize",
            "params": {
                "protocolVersion": proposed, "capabilities": {},
                "clientInfo": {"name":"test","version":"1"}
            }
        });
        let (status, hello) = rpc(&app, ALICE, initialize).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(hello["id"], 0);
        assert_eq!(hello["result"]["protocolVersion"], expected);
        assert!(hello["result"]["capabilities"]["tools"].is_object());
    }
    let notification = json!({"jsonrpc":"2.0","method":"notifications/initialized"});
    assert_eq!(
        rpc(&app, ALICE, notification).await,
        (StatusCode::ACCEPTED, Value::Null)
    );
    let ping = json!({"jsonrpc":"2.0","id":"ping","method":"ping"});
    let (status, reply) = request(
        &app,
        Method::POST,
        "/v1/mcp",
        ALICE,
        &[
            ("Origin", "https://hub.test"),
            ("MCP-Protocol-Version", "2025-11-25"),
        ],
        ping.to_string(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(reply, json!({"jsonrpc":"2.0","id":"ping","result":{}}));
    let (_, list) = rpc(
        &app,
        ALICE,
        json!({"jsonrpc":"2.0","id":1,"method":"tools/list"}),
    )
    .await;
    let tools = list["result"]["tools"].as_array().unwrap();
    let names: Vec<_> = tools
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        names,
        [
            "nowledge_search",
            "nowledge_browse",
            "nowledge_read",
            "nowledge_links",
            "nowledge_state"
        ]
    );
    for tool in tools {
        let schema = &tool["inputSchema"];
        assert_eq!(schema["type"], "object");
        assert_eq!(schema["additionalProperties"], false);
        assert_eq!(schema["properties"]["owner_user_id"]["type"], "string");
        assert_eq!(tool["annotations"]["readOnlyHint"], true);
    }
    assert_eq!(
        request(&app, Method::GET, "/v1/mcp", ALICE, &[], String::new())
            .await
            .0,
        StatusCode::METHOD_NOT_ALLOWED
    );
}

#[tokio::test]
async fn transport_rejects_bad_auth_origin_version_envelopes_and_arguments() {
    let app = app();
    let message = json!({"jsonrpc":"2.0","id":1,"method":"ping"});
    for key in ["", "invalid-fixture"] {
        assert_eq!(
            rpc(&app, key, message.clone()).await.0,
            StatusCode::UNAUTHORIZED
        );
    }
    for (header, expected) in [
        (("Origin", "https://elsewhere.test"), StatusCode::FORBIDDEN),
        (("MCP-Protocol-Version", "invalid"), StatusCode::BAD_REQUEST),
    ] {
        assert_eq!(
            request(
                &app,
                Method::POST,
                "/v1/mcp",
                ALICE,
                &[header],
                message.to_string()
            )
            .await
            .0,
            expected
        );
    }
    let (status, parse) = request(&app, Method::POST, "/v1/mcp", ALICE, &[], "{".into()).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(parse["error"]["code"], -32700);
    for (req, code) in [
        (json!([message]), -32600),
        (json!({"jsonrpc":"2.0","method":"ping","id":null}), -32600),
        (
            json!({"jsonrpc":"2.0","method":"resources/list","id":7}),
            -32601,
        ),
        (invocation("nowledge_admin", json!({})), -32602),
        (invocation("nowledge_read", json!({})), -32602),
        (
            invocation(
                "nowledge_search",
                json!({"query":"ice","tenant_id":"other"}),
            ),
            -32602,
        ),
        (
            invocation(
                "nowledge_search",
                json!({"query":"ice","filters":{"owner_user_id":"bob"}}),
            ),
            -32602,
        ),
    ] {
        let (_, response) = rpc(&app, ALICE, req).await;
        assert_eq!(response["error"]["code"], code, "{response}");
    }
    for req in [
        invocation("nowledge_search", json!({"query":"alpine","limit":21})),
        invocation(
            "nowledge_read",
            json!({"uri":"file:///private","tier":"full"}),
        ),
        invocation("nowledge_read", json!({"uri":"ctx://","tier":"raw"})),
        invocation("nowledge_links", json!({})),
        invocation("nowledge_browse", json!({"depth":0})),
    ] {
        let (_, response) = rpc(&app, ALICE, req).await;
        assert_eq!(response["result"]["isError"], true, "{response}");
    }
}

#[tokio::test]
async fn search_browse_and_read_walk_layers_without_raw_index_or_secret_leaks() {
    let app = app();
    event(&app).await;
    let search = json!({
        "query":"alpine-marker", "limit":1,
        "scope":"history", "freshness":"history", "expand_links":false
    });
    let results = tool(&app, ALICE, "nowledge_search", search).await;
    let hit = &results["hits"][0];
    assert_eq!(hit["freshness_tier"], "history", "{results}");
    assert_eq!(hit["active_state"], false);
    assert!(hit["score"].is_number());
    assert!(hit.get("body").is_none());
    assert!(results.get("stages").is_none());
    assert!(hit["snippet"].as_str().unwrap().contains("alpine-marker"));
    let uri = &hit["uri"];
    let root = tool(&app, ALICE, "nowledge_browse", json!({"depth":1})).await;
    assert_eq!(
        root["children"][0],
        json!({"uri":"ctx://user","folder":true})
    );
    let child = tool(
        &app,
        ALICE,
        "nowledge_browse",
        json!({"uri":"ctx://user/", "depth":1}),
    )
    .await;
    assert_eq!(
        child["children"][0],
        json!({"uri":"ctx://user/history","folder":true})
    );
    let page = tool(
        &app,
        ALICE,
        "nowledge_browse",
        json!({"uri":"ctx://user/history","limit":1}),
    )
    .await;
    assert_eq!(page["next_offset"], 1);
    let second = tool(
        &app,
        ALICE,
        "nowledge_browse",
        json!({"uri":"ctx://user/history","limit":1,"offset":1}),
    )
    .await;
    assert_ne!(page["children"], second["children"]);
    for (tier, layer) in [("abstract", 0), ("overview", 1), ("full", 2)] {
        let result = tool(&app, ALICE, "nowledge_read", json!({"uri":uri,"tier":tier})).await;
        assert_eq!(result["layer"], layer, "{result}");
        assert_eq!(result["fallback"], false);
        assert!(result.get("index_uid").is_none());
        let content = result["content"].as_str().unwrap();
        assert!(content.contains("alpine-marker"));
        assert!(!content.contains("fixture-sensitive-value"));
        assert_eq!(content.contains("overview-only"), layer == 1);
        if layer == 0 {
            assert!(!content.contains("The end."));
        }
        if layer == 2 {
            assert!(content.ends_with("The end."));
        }
    }
}

#[tokio::test]
async fn owner_scope_applies_to_every_tool_including_granted_service_and_admin_keys() {
    let app = app();
    event(&app).await;
    let results = tool(
        &app,
        BFF,
        "nowledge_search",
        json!({"owner_user_id":"alice","query":"alpine-marker"}),
    )
    .await;
    let uri = &results["hits"][0]["uri"];
    assert!(uri.is_string(), "{results}");
    for (name, mut arguments) in [
        ("nowledge_search", json!({"query":"alpine-marker"})),
        ("nowledge_browse", json!({})),
        ("nowledge_read", json!({"uri":uri})),
        ("nowledge_links", json!({"uri":uri})),
        ("nowledge_state", json!({"kind":"history"})),
    ] {
        arguments["owner_user_id"] = json!("alice");
        assert_eq!(
            rpc(&app, BOB, invocation(name, arguments)).await.0,
            StatusCode::FORBIDDEN
        );
    }
    for key in [BOB, BFF, ADMIN] {
        let other = tool(
            &app,
            key,
            "nowledge_search",
            json!({"query":"alpine-marker"}),
        )
        .await;
        assert_eq!(other["hits"], json!([]));
        let browse = tool(&app, key, "nowledge_browse", json!({})).await;
        assert_eq!(browse["children"], json!([]));
        let (_, read) = rpc(
            &app,
            key,
            invocation("nowledge_read", json!({"uri":uri,"tier":"full"})),
        )
        .await;
        assert_eq!(read["result"]["isError"], true);
        assert!(!read.to_string().contains("alpine-marker"));
    }
    for key in [BFF, ADMIN] {
        let req = invocation("nowledge_state", json!({"kind":"history"}));
        assert_eq!(rpc(&app, key, req).await.0, StatusCode::FORBIDDEN);
    }
}

#[tokio::test]
async fn shared_links_cannot_disclose_private_endpoints() {
    let app = app();
    let doc = write(
        &app,
        Method::POST,
        "/v1/ingest/files:sync",
        ADMIN,
        json!({"source_id":"start","revision_id":"v1","title":"Start","content":"sharedmanual"}),
    )
    .await;
    let source = &doc["fragment_uris"][0];
    assert!(source.is_string());
    for target in ["ctx://company/manual", "ctx://user/state/profile/private"] {
        write(
            &app,
            Method::POST,
            "/v1/links",
            ADMIN,
            json!({
                "source_uri":source, "target_uri":target, "relation":"related_to",
                "rationale":"sharedlink"
            }),
        )
        .await;
    }
    for key in [ALICE, BFF, ADMIN] {
        let links = tool(&app, key, "nowledge_links", json!({"uri":source})).await;
        let outbound = links["outbound"].as_array().unwrap();
        assert_eq!(outbound.len(), 2);
        assert!(outbound
            .iter()
            .any(|link| link["target_uri"] == "ctx://company/manual"));
        assert!(outbound.iter().any(|link| link["relation"] == "part_of"));
        let search = tool(
            &app,
            key,
            "nowledge_links",
            json!({"query":"sharedlink","limit":1}),
        )
        .await;
        assert_eq!(search["links"].as_array().unwrap().len(), 1);
        assert!(!search.to_string().contains("private"));
        let search = write(
            &app,
            Method::POST,
            "/v1/context/search",
            key,
            json!({"query":"sharedmanual","scope":"company","include":["links"],"expand_links":true}),
        ).await;
        let related = search["hits"][0]["related_links"].as_array().unwrap();
        assert!(related
            .iter()
            .any(|link| link["target_uri"] == "ctx://company/manual"));
        assert!(!search
            .to_string()
            .contains("ctx://user/state/profile/private"));
    }
}

#[tokio::test]
async fn state_and_links_distinguish_current_facts_insights_and_superseded_events() {
    let app = app();
    event(&app).await;
    let original = tool(
        &app,
        ALICE,
        "nowledge_state",
        json!({"kind":"history","query":"alpine-marker"}),
    )
    .await;
    let target = &original["hits"][0]["uri"];
    assert_eq!(original["hits"][0]["superseded"], false);
    let fact = write(
        &app,
        Method::PUT,
        "/v1/state/profile/facts/source",
        ALICE,
        json!({
            "state_type":"profile","statement":format!("Fresh treadmill plan {ALICE}")
        }),
    )
    .await;
    let expired = write(
        &app,
        Method::PUT,
        "/v1/state/profile/facts/expired",
        ALICE,
        json!({
            "state_type":"profile","statement":"Retired plan","valid_to":"2001-01-01T00:00:00Z"
        }),
    )
    .await;
    let insight = write(
        &app,
        Method::POST,
        "/v1/state/insights",
        ALICE,
        json!({
            "insight_type":"skill","title":"Indoor training","statement":"Consistent form"
        }),
    )
    .await;
    let source = &fact["context_uri"];
    let edge = json!({
        "source_uri":source,"target_uri":target,"relation":"supersedes","rationale":"newcoachingplan"
    });
    write(&app, Method::POST, "/v1/links", ALICE, edge).await;
    let outbound = tool(
        &app,
        ALICE,
        "nowledge_links",
        json!({"uri":source,"direction":"outbound"}),
    )
    .await;
    let backlinks = tool(
        &app,
        ALICE,
        "nowledge_links",
        json!({"uri":target,"direction":"backlinks"}),
    )
    .await;
    assert_eq!(outbound["outbound"][0]["target_uri"], *target);
    assert_eq!(backlinks["backlinks"][0]["source_uri"], *source);
    let around = tool(
        &app,
        ALICE,
        "nowledge_links",
        json!({"query":"newcoachingplan"}),
    )
    .await;
    assert_eq!(around["links"][0]["relation"], "supersedes");
    for key in [BOB, BFF, ADMIN] {
        let foreign = tool(
            &app,
            key,
            "nowledge_links",
            json!({"query":"newcoachingplan"}),
        )
        .await;
        assert_eq!(foreign["links"], json!([]));
        let around = tool(&app, key, "nowledge_links", json!({"uri":target})).await;
        assert_eq!(around["backlinks"], json!([]));
    }
    let state = tool(&app, ALICE, "nowledge_state", json!({"limit":1})).await;
    assert_eq!(state["hits"].as_array().unwrap().len(), 1);
    assert_eq!(state["hits"][0]["uri"], *source);
    assert_eq!(state["hits"][0]["active_state"], true);
    assert!(!state.to_string().contains(ALICE));
    let (_, stale) = rpc(
        &app,
        ALICE,
        invocation(
            "nowledge_read",
            json!({"uri":expired["context_uri"],"tier":"overview"}),
        ),
    )
    .await;
    assert_eq!(stale["result"]["isError"], true);
    assert!(!stale.to_string().contains("Retired plan"));
    let read = tool(
        &app,
        ALICE,
        "nowledge_read",
        json!({"uri":source,"tier":"full"}),
    )
    .await;
    assert_eq!(read["fallback"], true);
    assert_eq!(read["layer"], 1);
    assert!(!read.to_string().contains(ALICE));
    let insights = tool(&app, ALICE, "nowledge_state", json!({"kind":"insights"})).await;
    assert_eq!(insights["hits"][0]["uri"], insight["context_uri"]);
    let old = tool(
        &app,
        ALICE,
        "nowledge_state",
        json!({"kind":"history","query":"alpine-marker"}),
    )
    .await;
    assert_eq!(old["hits"][0]["active_state"], false);
    assert_eq!(old["hits"][0]["freshness_tier"], "superseded");
    assert_eq!(old["hits"][0]["superseded"], true);
    let current = tool(
        &app,
        ALICE,
        "nowledge_search",
        json!({"query":"treadmill","freshness":"state"}),
    )
    .await;
    assert_eq!(current["hits"][0]["active_state"], true, "{current}");
}

#[tokio::test]
async fn active_company_pointer_and_document_paging_support_progressive_reads() {
    let app = app();
    let revisions = "/v1/state/company-docs/manual/revisions";
    // Split a configured credential across pages. The underlying ContextFS
    // read must redact it before pagination, including partial values.
    let prefix = "guidance ".repeat(888);
    let suffix = " more guidance";
    let body = format!("{prefix}{ALICE}{suffix}");
    let revision = write(
        &app,
        Method::POST,
        revisions,
        BFF,
        json!({"title":"Staff manual","content":body}),
    )
    .await;
    let args = json!({"kind":"company_docs","query":"manual"});
    let staged = tool(&app, BFF, "nowledge_state", args.clone()).await;
    assert_eq!(staged["hits"], json!([]));
    let id = revision["revision_id"].as_str().unwrap();
    let activation = write(
        &app,
        Method::POST,
        &format!("{revisions}/{id}/activate"),
        BFF,
        json!({}),
    )
    .await;
    write(
        &app,
        Method::POST,
        revisions,
        BFF,
        json!({"title":"Pending draft","content":"Unreleased"}),
    )
    .await;
    let docs = tool(&app, ALICE, "nowledge_state", args).await;
    let uri = &docs["hits"][0]["uri"];
    assert_eq!(*uri, activation["source_document_uri"]);
    assert_eq!(docs["hits"][0]["revision_id"], id);
    assert!(!docs.to_string().contains("Unreleased"));
    let short = tool(
        &app,
        ALICE,
        "nowledge_read",
        json!({"uri":activation["fragment_uris"][0]}),
    )
    .await;
    assert_eq!(short["tier"], "abstract");
    assert_eq!(short["fallback"], true);
    assert!(short["content"].as_str().unwrap().chars().count() <= 360);
    let full = tool(
        &app,
        ALICE,
        "nowledge_read",
        json!({"uri":uri,"tier":"full"}),
    )
    .await;
    assert_eq!(full["next_offset"], 8000);
    let tail = tool(
        &app,
        ALICE,
        "nowledge_read",
        json!({"uri":uri,"tier":"full","offset":full["next_offset"]}),
    )
    .await;
    let joined = format!(
        "{}{}",
        full["content"].as_str().unwrap(),
        tail["content"].as_str().unwrap()
    );
    assert!(joined.starts_with(&prefix));
    assert!(joined.ends_with(suffix));
    assert!(!joined.contains(ALICE));
    assert!(!joined.contains("fixture-"));
    assert!(!joined.contains("alice-auth"));
    assert_eq!(joined.chars().count(), body.chars().count());
    assert!(tail["next_offset"].is_null());
}
