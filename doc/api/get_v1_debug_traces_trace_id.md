# GET /v1/debug/traces/{trace_id}

## Summary
Read a stored retrieval/debug trace by id.

## Handler
- Rust handler: `get_trace`
- Route registration: `src/routes.rs::build_router`
- Authentication: AdminGuard

## Path Parameters
| Name | Type | Description |
| --- | --- | --- |
| trace_id | string | Debug trace identifier. |

## Query Parameters
None.

## JSON Body Parameters
No JSON body.

## Response
Schema: `TraceRecord`

| Field | Type | Description |
| --- | --- | --- |
| ... | TraceRecord | Trace record including query, mode, stages, context URIs, owner, and timestamps after configured-secret redaction. |

Use `context_uris` for the final ranked list. The `retrieval` stage records
`latency_ms` for `lexical` (including backend lookup and candidate filtering),
`vector` (fragment and document evidence), `rerank` (local and optional HTTP),
`link_expansion` (zero when disabled) and `total` (including response shaping,
excluding background persistence). Older traces can lack timings.
The [offline evaluation guide](../retrieval-eval.md) covers JSON and JSONL
sampling, independent judgments, quality metrics and p50/p95/mean timings.

## Errors and Access Rules
- Malformed JSON or missing required runtime fields returns 400.
- Owner-scoped endpoints return 403 when the authenticated principal cannot access the requested owner.
- Configured auth, Meilisearch, OpenAI, and Codex credentials are redacted from
  the trace before serialization.
- Recent traces are served from a bounded in-process cache; older traces are
  read through from `rag_traces` by tenant-scoped id. Traces older than
  `RAG_TRACE_RETENTION_DAYS` (default 30) are deleted and return 404. Set the value to 0 to disable age-based deletion.
- Store, Meilisearch, or LLM failures are returned through the shared ApiError JSON envelope.

## Internal Logic Call Graph
```mermaid
flowchart TD
  n0["AdminGuard authenticates caller"]
  n1["Path trace_id selects trace"]
  n2["Store.get_trace_async reads trace record"]
  n3["Redact configured secrets and return TraceRecord"]
  n0 --> n1
  n1 --> n2
  n2 --> n3
```
