//! Read-only, progressive ContextFS tools. The transport never carries
//! authorization state between requests, even after initialization.
use std::collections::BTreeMap;

use serde::Deserialize;
use serde_json::{json, Value};

use crate::{
    app::AppState,
    auth::Principal,
    company_docs_service::CompanyDocsService,
    context_service::ContextService,
    error::ApiError,
    history_service::HistoryService,
    models::{
        ContextSearchRequest, HistorySearchRequest, InsightSearchRequest, KnowledgeLink,
        LinkSearchRequest, StateSearchRequest,
    },
    request_validation::{validate_query_length, validate_search_limit},
    state_service::StateService,
    store::company_revision_source_document_uri,
    util::{
        mask_secret_fragment_projection_preserving_chars, redact_secrets, sanitize_slug,
        text_score, truncate_chars,
    },
};

const VERSIONS: &[&str] = &["2025-11-25", "2025-06-18", "2025-03-26"];

pub(crate) fn supports_version(version: &str) -> bool {
    VERSIONS.contains(&version)
}

pub(crate) async fn dispatch(
    state: &AppState,
    principal: &Principal,
    message: Value,
) -> Result<Option<Value>, ApiError> {
    let error = |id: &Value, code: i32, message: &str| {
        Some(json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}}))
    };
    let invalid_request = || error(&Value::Null, -32600, "Invalid Request");
    if message["jsonrpc"] != "2.0" {
        return Ok(invalid_request());
    }
    let Some(method) = message["method"].as_str() else {
        return Ok(invalid_request());
    };
    let Some(id) = message.get("id") else {
        // Includes notifications/initialized. A notification must never
        // trigger tool execution or produce a JSON-RPC response.
        return Ok(None);
    };
    if !(id.is_string() || id.is_i64() || id.is_u64()) {
        return Ok(invalid_request());
    }
    let invalid_params = || error(id, -32602, "Invalid params");
    let params = &message["params"];
    if message.get("params").is_some() && !params.is_object() {
        return Ok(invalid_params());
    }
    let result = match method {
        "initialize" => {
            let Some(version) = params["protocolVersion"].as_str() else {
                return Ok(invalid_params());
            };
            let version = if supports_version(version) {
                version
            } else {
                VERSIONS[0]
            };
            json!({
                "protocolVersion":version, "capabilities":{"tools":{"listChanged":false}},
                "serverInfo":{"name":"nowledge","version":env!("CARGO_PKG_VERSION")},
                "instructions":"Search or browse first. Read abstracts, then overviews, then selected full chunks. Check current facts with nowledge_state."
            })
        }
        "ping" => json!({}),
        "tools/list" if params.get("cursor").is_none() => {
            json!({"tools":tools(state.config.max_search_limit)})
        }
        "tools/list" | "notifications/initialized" => return Ok(invalid_params()),
        "tools/call" => {
            let Some(name) = params["name"].as_str() else {
                return Ok(invalid_params());
            };
            let mut args = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            let Some(fields) = args.as_object_mut() else {
                return Ok(invalid_params());
            };
            let mut owner = match fields.remove("owner_user_id") {
                Some(Value::String(owner)) if !owner.trim().is_empty() => Some(owner),
                None => None,
                _ => return Ok(invalid_params()),
            };
            principal.apply_owner_default(&mut owner)?;
            let Ok(tool) = serde_json::from_value::<Tool>(json!({"name":name, "arguments":args}))
            else {
                return Ok(error(
                    id,
                    -32602,
                    "Unknown tool or invalid arguments. See tools/list.",
                ));
            };
            match call(state, owner, tool).await {
                Ok(value) => {
                    // Sanitize the typed result BEFORE it becomes an opaque
                    // string in the backward-compatible text content block.
                    let safe = redact_secrets(&value, &state.config.configured_secret_values());
                    json!({"content":[{"type":"text","text":safe.to_string()}],
                        "structuredContent":safe,"isError":false})
                }
                Err(error @ (ApiError::Forbidden(_) | ApiError::Unauthorized(_))) => {
                    return Err(error)
                }
                Err(error) => {
                    let text = match error {
                        ApiError::BadRequest(message) => message,
                        ApiError::Validation { field, message } => format!("{field} {message}"),
                        ApiError::NotFound(_) => "URI not found in the selected scope".into(),
                        _ => "Retrieval failed. Retry the request or check service health.".into(),
                    };
                    json!({"isError":true,"content":[{"type":"text","text":text}]})
                }
            }
        }
        _ => return Ok(error(id, -32601, "Method not found")),
    };
    Ok(Some(json!({"jsonrpc":"2.0","id":id,"result":result})))
}

fn tools(max_limit: usize) -> Vec<Value> {
    let tool = |name: &str, description: &str, mut properties: Value, required: &[&str]| {
        properties["owner_user_id"] = json!({"type":"string","minLength":1,
            "description":"Defaults to the bound owner. Services supply an owner for private data."});
        json!({"name":name,"description":description,"annotations":{"readOnlyHint":true},
            "inputSchema":{"type":"object","properties":properties,"required":required,
                "additionalProperties":false}})
    };
    let limit = json!({"type":"integer","minimum":1,"maximum":max_limit});
    let query = json!({"type":"string","minLength":1});
    let uri = json!({"type":"string","pattern":"^ctx://"});
    let offset = json!({"type":"integer","minimum":0});
    vec![
        tool("nowledge_search","Rank L0 summaries and fragments. Follow a URI with nowledge_read.",
            json!({"query":query,"limit":limit,
                "scope":{"type":"string","enum":["all","company","personal","state","history"]},
                "freshness":{"type":"string","enum":["auto","state","history"]},
                "expand_links":{"type":"boolean","description":"Include one hop of related context."}}), &["query"]),
        tool("nowledge_browse","List URIs below a prefix. Set depth to collapse deeper paths into folders.",
            json!({"uri":uri,"limit":limit,"offset":offset,
                "depth":{"type":"integer","minimum":1,"maximum":32}}), &[]),
        tool("nowledge_read","Read a URI progressively. Full returns one chunk or page. Continue at next_offset.",
            json!({"uri":uri,"offset":offset,"tier":{"type":"string",
                "enum":["abstract","overview","full"],"default":"abstract"}}), &["uri"]),
        tool("nowledge_links","Follow outbound links and backlinks around a URI, or search links by text.",
            json!({"uri":uri,"query":query,"limit":limit,
                "direction":{"type":"string","enum":["both","outbound","backlinks"]}}), &[]),
        tool("nowledge_state","Inspect active profile facts, insights, or company titles. Choose history for append-only events.",
            json!({"query":query,"limit":limit,"kind":{"type":"string",
                "enum":["facts","insights","company_docs","history"],"default":"facts"}}), &[]),
    ]
}

#[derive(Deserialize)]
#[serde(tag = "name", content = "arguments", deny_unknown_fields)]
enum Tool {
    #[serde(rename = "nowledge_search")]
    Search {
        query: String,
        scope: Option<String>,
        freshness: Option<String>,
        expand_links: Option<bool>,
        limit: Option<usize>,
    },
    #[serde(rename = "nowledge_browse")]
    Browse {
        uri: Option<String>,
        depth: Option<usize>,
        limit: Option<usize>,
        #[serde(default)]
        offset: usize,
    },
    #[serde(rename = "nowledge_read")]
    Read {
        uri: String,
        tier: Option<String>,
        #[serde(default)]
        offset: usize,
    },
    #[serde(rename = "nowledge_links")]
    Links {
        uri: Option<String>,
        query: Option<String>,
        direction: Option<String>,
        limit: Option<usize>,
    },
    #[serde(rename = "nowledge_state")]
    State {
        kind: Option<String>,
        query: Option<String>,
        limit: Option<usize>,
    },
}

async fn call(state: &AppState, owner: Option<String>, tool: Tool) -> Result<Value, ApiError> {
    let context = ContextService::new(state.tenant_id().to_string(), state.store.clone());
    let limit_for = |limit: Option<usize>, query: Option<&str>| {
        let limit = limit.unwrap_or(state.config.max_search_limit.min(10));
        if limit == 0 || query.is_some_and(|q| q.trim().is_empty()) {
            return Err(ApiError::bad_request(
                "Use a positive limit and non-empty query",
            ));
        }
        validate_search_limit("limit", limit, &state.config)?;
        validate_query_length("query", query, &state.config)?;
        Ok(limit)
    };
    match tool {
        Tool::Search {
            query,
            scope,
            freshness,
            expand_links,
            limit,
        } => {
            let limit = limit_for(limit, Some(&query))?;
            let response = context
                .search(
                    ContextSearchRequest {
                        mode: "auto".into(),
                        return_profile: "compact".into(),
                        owner_user_id: owner,
                        query: Some(query),
                        limit,
                        expand_links,
                        scope: scope.unwrap_or_else(|| "all".into()),
                        freshness: freshness.unwrap_or_else(|| "auto".into()),
                        ..Default::default()
                    },
                    false,
                )
                .await?;
            Ok(json!({"trace_id":response.trace_id,"hits":response.hits}))
        }
        Tool::Browse {
            uri,
            depth,
            limit,
            offset,
        } => {
            let limit = limit_for(limit, None)?;
            let prefix = uri.as_deref().unwrap_or("ctx://");
            validate_uri(prefix)?;
            browse(&context, owner.as_deref(), prefix, depth, limit, offset).await
        }
        Tool::Read { uri, tier, offset } => {
            validate_uri(&uri)?;
            read(
                &context,
                owner.as_deref(),
                &uri,
                tier.as_deref().unwrap_or("abstract"),
                offset,
                state,
            )
            .await
        }
        Tool::Links {
            uri,
            query,
            direction,
            limit,
        } => {
            let limit = limit_for(limit, query.as_deref())?;
            let direction = direction.as_deref().unwrap_or("both");
            if let Some(uri) = &uri {
                validate_uri(uri)?;
            } else if query.is_none() || direction != "both" {
                return Err(ApiError::bad_request(
                    "Provide a URI for traversal or a query for link search",
                ));
            }
            if !matches!(direction, "both" | "outbound" | "backlinks") {
                return Err(ApiError::bad_request(
                    "direction must be both, outbound or backlinks",
                ));
            }
            let traverse = uri.is_some();
            let links = StateService::new(state.tenant_id().to_string(), state.store.clone())
                .search_links(
                    LinkSearchRequest {
                        owner_user_id: owner,
                        uri,
                        query,
                        limit,
                        status: "active".into(),
                        direction: direction.into(),
                        ..Default::default()
                    },
                    false,
                )?;
            let compact = |links: Vec<KnowledgeLink>| {
                links
                    .into_iter()
                    .map(|link| {
                        json!({
                            "source_uri":link.source_uri,"target_uri":link.target_uri,
                            "relation":link.relation,"confidence":link.confidence
                        })
                    })
                    .collect::<Vec<_>>()
            };
            if traverse {
                Ok(json!({"outbound":compact(links.outbound),"backlinks":compact(links.backlinks)}))
            } else {
                Ok(json!({"links":compact(links.links)}))
            }
        }
        Tool::State { kind, query, limit } => {
            let limit = limit_for(limit, query.as_deref())?;
            state_items(
                state,
                owner,
                kind.as_deref().unwrap_or("facts"),
                query,
                limit,
            )
            .await
        }
    }
}

fn validate_uri(uri: &str) -> Result<(), ApiError> {
    if uri.starts_with("ctx://") {
        Ok(())
    } else {
        Err(ApiError::bad_request("Expected a ctx:// URI"))
    }
}

async fn browse(
    context: &ContextService,
    owner: Option<&str>,
    prefix: &str,
    depth: Option<usize>,
    limit: usize,
    offset: usize,
) -> Result<Value, ApiError> {
    if depth.is_some_and(|d| !(1..=32).contains(&d)) {
        return Err(ApiError::bad_request("depth must be between 1 and 32"));
    }
    let listing = context.list(Some(prefix), owner, false).await?;
    let mut children = BTreeMap::new();
    let prefix = if prefix == "ctx://" {
        prefix
    } else {
        prefix.trim_end_matches('/')
    };
    let base = if prefix == "ctx://" {
        prefix.to_string()
    } else {
        format!("{prefix}/")
    };
    for node in listing["children"].as_array().into_iter().flatten() {
        let Some(uri) = node["uri"].as_str() else {
            continue;
        };
        if let Some(depth) = depth {
            if !uri.starts_with(&base) && uri != prefix {
                continue;
            }
            // Find only the requested ancestor, even for a long prefix.
            let boundary = uri
                .strip_prefix(&base)
                .and_then(|suffix| suffix.match_indices('/').nth(depth - 1));
            if let Some((index, _)) = boundary {
                let path = &uri[..base.len() + index];
                children
                    .entry(path.to_owned())
                    .or_insert_with(|| json!({"uri":path,"folder":true}));
                continue;
            }
        }
        children.insert(
            uri.to_string(),
            json!({"uri":uri,"title":node["title"],"layer":node["layer"]}),
        );
    }
    let next = offset.saturating_add(limit);
    let next_offset = (next < children.len()).then_some(next);
    let page: Vec<_> = children.into_values().skip(offset).take(limit).collect();
    Ok(json!({"uri":prefix,"children":page,"next_offset":next_offset}))
}

async fn read(
    context: &ContextService,
    owner: Option<&str>,
    uri: &str,
    tier: &str,
    offset: usize,
    state: &AppState,
) -> Result<Value, ApiError> {
    let (layer, page_size) = match tier {
        "abstract" => (0, 360),
        "overview" => (1, 1200),
        "full" => (2, 8000),
        _ => {
            return Err(ApiError::bad_request(
                "tier must be abstract, overview or full",
            ))
        }
    };
    // Events have all three layers. Facts and insights have an overview as
    // their richest representation. Imported documents have L2 chunks only.
    let mut result = context.layer(uri, layer, owner, false).await;
    if layer == 2 && matches!(result, Err(ApiError::NotFound(_))) {
        result = context.layer(uri, 1, owner, false).await;
    }
    let node = match result {
        Err(ApiError::NotFound(_)) => context.read(uri, owner, false).await?,
        other => other?,
    };
    if node.tenant_id != state.tenant_id()
        || (node.owner_user_id.is_some() && node.owner_user_id.as_deref() != owner)
        || !state.store.context_is_current(&node)?
    {
        return Err(ApiError::not_found("State is no longer current"));
    }
    // Overview JSON can contain arbitrary user payloads. Apply the same
    // field-aware masking as a JSON response before extracting a page.
    let body = if node.layer == 1 {
        match serde_json::from_str::<Value>(&node.body) {
            Ok(value) => {
                redact_secrets(&value, &state.config.configured_secret_values()).to_string()
            }
            Err(_) => node.body,
        }
    } else {
        node.body
    };
    let mut chars = body.chars().skip(offset);
    let content: String = chars.by_ref().take(page_size).collect();
    let next_offset = chars.next().map(|_| offset.saturating_add(page_size));
    Ok(
        json!({"uri":node.uri,"title":node.title,"tier":tier,"layer":node.layer,
        "fallback":node.layer != layer,"content":content,"next_offset":next_offset}),
    )
}

async fn state_items(
    state: &AppState,
    owner: Option<String>,
    kind: &str,
    query: Option<String>,
    limit: usize,
) -> Result<Value, ApiError> {
    let tenant = state.tenant_id();
    let service = StateService::new(tenant.to_string(), state.store.clone());
    let secrets = state.config.configured_secret_values();
    let snippet = |text: &str| {
        truncate_chars(
            &mask_secret_fragment_projection_preserving_chars(text, &secrets),
            240,
        )
    };
    let mut hits = Vec::new();
    if kind == "company_docs" {
        let docs = CompanyDocsService::new(
            state.config.clone(),
            state.store.clone(),
            state.audit_recorder.clone(),
        )
        .list()?;
        for doc in docs["sources"].as_array().into_iter().flatten() {
            let (Some(id), Some(revision)) = (
                doc["source_id"].as_str(),
                doc["active_revision_id"].as_str(),
            ) else {
                continue;
            };
            if query.as_ref().is_some_and(|q| {
                text_score(&format!("{} {id}", doc["title"].as_str().unwrap_or("")), q) == 0.0
            }) {
                continue;
            }
            hits.push(
                json!({"source_id":id,"revision_id":revision,"title":doc["title"],
                "uri":company_revision_source_document_uri(id,revision),
                "updated_at":doc["active_revision_created_at"]}),
            );
            if hits.len() == limit {
                break;
            }
        }
    } else {
        let owner = owner.ok_or_else(|| {
            ApiError::forbidden("Private state and history require owner_user_id")
        })?;
        match kind {
            "facts" => {
                let items = service.search_current_state(StateSearchRequest {
                    owner_user_id: Some(owner),
                    query,
                    status: "active".into(),
                    limit,
                    ..Default::default()
                })?;
                for item in items.hits {
                    hits.push(json!({"uri":item.context_uri,"fact_key":item.natural_key,"title":item.title,
                        "snippet":snippet(&item.statement),"version":item.current_version,
                        "updated_at":item.updated_at}));
                }
            }
            "insights" => {
                let items = service.search_insights(InsightSearchRequest {
                    owner_user_id: Some(owner),
                    query,
                    status: "active".into(),
                    limit,
                    ..Default::default()
                })?;
                for item in items
                    .hits
                    .into_iter()
                    .filter(|item| item.tenant_id == tenant)
                {
                    hits.push(
                        json!({"uri":item.context_uri,"id":item.id,"title":item.title,
                        "snippet":snippet(&item.statement),"updated_at":item.updated_at}),
                    );
                }
            }
            "history" => {
                let history = HistoryService::new(tenant.to_string(), state.store.clone())
                    .search_events(
                        Some(&owner),
                        HistorySearchRequest {
                            owner_user_id: Some(owner.clone()),
                            query,
                            limit,
                            ..Default::default()
                        },
                    )
                    .await?;
                let superseded = state.store.superseded_history_uris(tenant, &owner)?;
                for event in history
                    .hits
                    .into_iter()
                    .filter(|e| e.tenant_id == tenant && e.owner_user_id == owner)
                {
                    let uri = format!(
                        "ctx://user/history/{}/{}",
                        sanitize_slug(&event.event_type),
                        sanitize_slug(&event.id)
                    );
                    let stale = superseded.contains(&uri);
                    hits.push(json!({"uri":uri,"id":event.id,"event_type":event.event_type,
                        "occurred_at":event.occurred_at,"snippet":snippet(&event.text),
                        "status":"append_only","freshness_tier":if stale {"superseded"} else {"history"},
                        "active_state":false,"superseded":stale}));
                }
            }
            _ => {
                return Err(ApiError::bad_request(
                    "kind must be facts, insights, company_docs or history",
                ))
            }
        }
    }
    if kind != "history" {
        for hit in &mut hits {
            hit["status"] = json!("active");
            hit["freshness_tier"] = json!("active_state");
            hit["active_state"] = json!(true);
            hit["superseded"] = json!(false);
        }
    }
    Ok(json!({"kind":kind,"hits":hits}))
}
