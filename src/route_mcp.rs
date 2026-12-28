use axum::{
    extract::{rejection::JsonRejection, State},
    http::{header::ORIGIN, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde_json::{json, Value};

use crate::{app::AppState, auth::UserGuard, error::ApiError, mcp_service};

/// Stateless Streamable HTTP. Axum returns 405 to GET (no server-initiated SSE).
pub(crate) async fn mcp(
    user: UserGuard,
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Result<Json<Value>, JsonRejection>,
) -> Result<Response, ApiError> {
    // CORS alone doesn't reject untrusted requests. Never honor a development
    // wildcard here, even when the browser only asks for a read-only tool.
    let mut origins = headers.get_all(ORIGIN).iter();
    if let Some(origin) = origins.next() {
        if origins.next().is_some()
            || !state
                .config
                .cors_allowed_origins
                .iter()
                .any(|allowed| allowed != "*" && origin.as_bytes() == allowed.as_bytes())
        {
            return Err(ApiError::forbidden("untrusted MCP origin"));
        }
    }
    let mut versions = headers.get_all("mcp-protocol-version").iter();
    if let Some(version) = versions.next() {
        if versions.next().is_some() || !version.to_str().is_ok_and(mcp_service::supports_version) {
            return Err(ApiError::bad_request("unsupported MCP protocol version"));
        }
    }

    let message = match body {
        Ok(Json(body)) => body,
        Err(JsonRejection::JsonSyntaxError(_) | JsonRejection::JsonDataError(_)) => {
            return Ok((
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "jsonrpc":"2.0", "id":null, "error":{"code":-32700,"message":"Parse error"}
                })),
            )
                .into_response());
        }
        Err(error) => return Ok(error.into_response()),
    };
    Ok(
        match mcp_service::dispatch(&state, &user.principal, message).await? {
            Some(response) => Json(response).into_response(),
            None => StatusCode::ACCEPTED.into_response(),
        },
    )
}
