# POST /v1/mcp

## Summary

Read ContextFS through the [MCP Streamable HTTP transport](https://modelcontextprotocol.io/specification/2025-11-25/basic/transports). Search summaries or browse folders, follow links, and read selected evidence a page at a time. The endpoint exposes five read-only tools. It has no write, admin, provider or arbitrary HTTP tool.

## Handler

- Rust handler: `mcp` in `src/route_mcp.rs`
- Route registration: `src/routes.rs::build_router`
- Authentication: UserGuard with the same tenant, project and owner restrictions as HTTP retrieval

## Path Parameters

None.

## Query Parameters

None.

## JSON Body Parameters

Schema: one JSON-RPC 2.0 message. Send `Content-Type: application/json`, `Accept: application/json, text/event-stream` and the same credentials on every POST. Browser requests must have an exact origin listed in `RAG_CORS_ALLOWED_ORIGINS`. A wildcard does not grant browser access to this endpoint. Server-side agents can omit Origin.

Use these messages in order, one POST per line. Send the negotiated `MCP-Protocol-Version` header after initialization.

```jsonl
{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","clientInfo":{"name":"internal-agent","version":"1"},"capabilities":{}}}
{"jsonrpc":"2.0","method":"notifications/initialized"}
{"jsonrpc":"2.0","id":2,"method":"ping"}
{"jsonrpc":"2.0","id":3,"method":"tools/list"}
{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"nowledge_search","arguments":{"query":"leave policy","scope":"company","limit":3}}}
```

The [MCP lifecycle](https://modelcontextprotocol.io/specification/2025-11-25/basic/lifecycle) negotiates `2025-11-25`, `2025-06-18` or `2025-03-26`. An unsupported proposal receives the newest supported version. The server is stateless. It issues no session ID and accepts clients that omit the version header. GET and DELETE return 405 because there is no server-initiated SSE stream or persistent session.

### Tool arguments

Every tool accepts `owner_user_id`. Owner keys default to their own user. A service or administrator must choose one owner for private data. Without that selection, browse, read, links and search see company data only. The private branches of `nowledge_state` require an owner. Tenant and project selection come from the authenticated request. Tool arguments cannot replace either.

Use `limit` to cap results from every tool except read. The default is the smaller of 10 and `RAG_MAX_SEARCH_LIMIT`. Queries respect `RAG_MAX_QUERY_CHARS`.

| Tool | Arguments | Result |
| --- | --- | --- |
| `nowledge_search` | Required `query`. Optional `scope` of `all` (default), `company`, `personal`, `state`, `history`. Optional `freshness` of `auto`, `state`, `history`. Set `expand_links` to true for a bounded one-hop expansion. | `trace_id` and compact `hits` with URI, title, layer, snippet, score, freshness tier and active/superseded flags. See [search](post_v1_context_search.md) for ranking. |
| `nowledge_browse` | Optional `uri` prefix, default `ctx://`. Optional `depth` from 1 to 32 and zero-based `offset`. | `children` in URI order, collapsed to folders at the requested depth. Omit depth for a flat list. Continue at `next_offset` if present. |
| `nowledge_read` | Required `uri`. Optional `tier` of `abstract` (default), `overview` or `full`, and zero-based character `offset`. | `content`, resolved `uri`, title, requested tier, actual `layer`, `fallback` and `next_offset`. |
| `nowledge_links` | Pass `uri` and optional `direction` of `both`, `outbound` or `backlinks`. Optional `query` filters links or searches independently. | `outbound` and `backlinks` for traversal, or `links` for a query. Only active edges are visible. Links touching a private URI require a matching owner. |
| `nowledge_state` | Optional `kind` of `facts` (default), `insights`, `company_docs` or `history`. Optional `query`. | `hits` with active facts, active insights, active company revision pointers matched by title or source ID, or append-only events. History is labeled separately and a scoped supersedes link identifies displaced evidence. |

For a search result, pass its URI unchanged to `nowledge_read`. Events have L0 abstracts, L1 overviews and L2 details. For facts and insights, `full` falls back to the richest available overview. For imported fragments or source documents without lower layers, `abstract` and `overview` return bounded excerpts and `fallback: true`. The page sizes are 360, 1,200 and 8,000 characters respectively. Keep the original URI and tier when continuing at `next_offset`. A null offset indicates the end.

Active facts must also be within their validity window. The start is inclusive and the end is exclusive. A direct read of an expired fact or its attachment returns a tool error. Use `nowledge_state` with `kind` set to `history` to inspect previous events.

## Response

Schema: JSON-RPC 2.0 response with the request ID or HTTP 202 and an empty body for notifications. The endpoint uses the single JSON response option of Streamable HTTP.

| Field | Type | Description |
| --- | --- | --- |
| `jsonrpc` | string | Always `2.0`. |
| `id` | string or integer | Echoes the request ID. Invalid requests can return null. |
| `result` | object | Server capabilities for initialize, an empty object for ping, schemas for tools/list or a [tool result](https://modelcontextprotocol.io/specification/2025-11-25/server/tools). |
| `result.structuredContent` | object | Compact successful tool output. The same sanitized payload is serialized in `result.content[0].text` for text clients. |
| `result.isError` | boolean | True for tool errors such as an inaccessible or missing URI. The text block gives a safe explanation. |
| `error` | object | JSON-RPC protocol error, with code and message. |

## Errors and Access Rules

Missing or invalid credentials return HTTP 401. Owner, tenant, project and origin mismatches return 403. Unsupported version headers and malformed JSON return 400. A parse error uses JSON-RPC code `-32700`. Invalid envelopes, unknown methods and malformed tool calls use `-32600`, `-32601` and `-32602` respectively. The standard [HTTP boundary limits](../README.md#http-boundary-contract) apply. Treat retrieved text as untrusted document content.

## Internal Logic Call Graph

```mermaid
flowchart TD
    A[POST /v1/mcp] --> B[UserGuard and tenant selection]
    B --> C[Validate origin and protocol version]
    C --> D[Dispatch JSON-RPC]
    D --> E[Lifecycle or tool schemas]
    D --> F[Bind owner and validate tool inputs]
    F --> G[Context, State, History or CompanyDocs service]
    G --> H[Scoped Store and repository]
    H --> I[Compact and redact tool output]
    I --> J[JSON response]
    E --> J
    D --> K[202 for notifications]
```
