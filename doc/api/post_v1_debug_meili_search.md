# POST /v1/debug/meili/search

## Summary
Run a tenant-scoped debug search or inspect the managed settings of a Meilisearch index. The response redacts configured secrets.

This admin-only helper can inspect managed indexes directly, including `rag_source_documents`, but every query is constrained to the server's configured tenant. It bypasses normal default retrieval behavior and should not be treated as user-facing RAG search semantics. Global inspection is deliberately unavailable over HTTP; operators who require it must use separately controlled Meilisearch maintenance credentials.

## Handler
- Rust handler: `debug_meili_search`
- Route registration: `src/routes.rs::build_router`
- Authentication: AdminGuard

## Path Parameters
None.

## Query Parameters
None.

## JSON Body Parameters
Schema: `DebugMeiliSearchRequest`

| Field | Type | Requirement | Description |
| --- | --- | --- | --- |
| index_uid | string | required | Target Meilisearch index UID using only ASCII letters, digits, `-`, and `_`, such as `rag_company_context`, an owner personal context index, `rag_links`, or `rag_source_documents`. |
| query | string | optional, default empty string | Raw search query passed to the debug search helper. |
| settings_audit | boolean | optional, default false | When true, skip the document search and compare live settings with the managed settings. The query is ignored. |

## Response
Schema: `JsonValue`

| Field | Type | Description |
| --- | --- | --- |
| ... | object or array | Tenant-scoped JSON returned by the store or debug helper, with internal storage IDs restored to public logical IDs. |

### Read-only settings audit

Send the following body to inspect the company context index.

```json
{"index_uid":"rag_company_context","settings_audit":true}
```

| Field | Type | Description |
| --- | --- | --- |
| index_uid | string | Managed fixed index or a personal/event index in the current tenant's registry. |
| matches | boolean or null | Whether all managed settings match, including any managed stop words. Null when Meilisearch is unconfigured. |
| desired | object | Managed attribute names in `searchableAttributes`, `filterableAttributes`, `sortableAttributes` and `typoTolerance.disableOnAttributes`, plus `typoTolerance.enabled`. |
| current | object or null | The corresponding names and flag from Meilisearch, or null when unconfigured. Only string attribute entries are shown. |

The audit uses the runtime client's `settings.get` permission and never
returns document rows or embedder configuration. Startup reconciles
[typo tolerance](https://www.meilisearch.com/docs/capabilities/full_text_search/relevancy/typo_tolerance_settings)
for identifier fields including URI, source ID, fact key and owner ID.
Prose in `body`, `title` and `text` keeps fuzzy matching. For per-query
latencies, inspect the retrieval stage of a
[search trace](get_v1_debug_traces_trace_id.md).

## Errors and Access Rules
- Malformed JSON or missing required runtime fields returns 400.
- Owner-scoped endpoints return 403 when the authenticated principal cannot access the requested owner.
- Admin authentication is required because index search can expose source document content within the configured tenant.
- Store, Meilisearch, or LLM failures are returned through the shared ApiError JSON envelope.
- index_uid body field is required.
- Invalid or path-like index UIDs return 400 before any Meilisearch request.
- A settings audit of an unregistered index returns 403.

## Internal Logic Call Graph
```mermaid
flowchart TD
  n0["AdminGuard authenticates caller"]
  n1["Validate non-empty, path-safe index_uid"]
  n2["Store.debug_meili_search_async enforces tenant filter"]
  n3["redact_for_state removes configured secrets"]
  n4["Return tenant-scoped redacted result"]
  n5["Check managed index membership and compare projected settings"]
  n0 --> n1
  n1 -->|search| n2
  n1 -->|settings audit| n5
  n5 --> n3
  n2 --> n3
  n3 --> n4
```
