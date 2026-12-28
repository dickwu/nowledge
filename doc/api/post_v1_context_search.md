# POST /v1/context/search

## Summary
Search active retrieval fragments, optionally include state summaries and linked evidence, and create a trace for later reveal/debug operations. Raw source documents are excluded from default search, but standard and full responses include enough source/location provenance for UI highlighting and debugging.

## Handler
- Rust handler: `context_search`
- Route registration: `src/routes.rs::build_router`
- Authentication: UserGuard; owner default may apply

## Path Parameters
None.

## Query Parameters
None.

## JSON Body Parameters
Schema: `ContextSearchRequest`

| Field | Type | Requirement | Description |
| --- | --- | --- | --- |
| query | string | required | Search query matched against active fragments. At most `RAG_MAX_QUERY_CHARS` (default 8192) characters; longer values return 400 `validation_error`. |
| mode | string | optional, default auto | Search mode selector. |
| target_uri | string | optional | Target URI used by reveal-style searches. |
| scope | string | optional | `fragments` by default. `all` adds current fact and insight abstracts. `personal` restricts that set to the selected owner. `company` restricts it to shared fragments. `state` excludes history. `history` selects append-only event details. |
| freshness | string | optional, default auto | `auto` prefers current state on comparable matches. `state` and `history` favor the named type more strongly and imply `scope=all` when scope is omitted. |
| expand_links | boolean | optional | Enable or disable one hop for this request. Defaults to `RAG_EXPAND_LINKS` (false). |
| filters | object | optional, default null | Structured filters apply to direct and linked results. |
| include | string[] | optional, default [] | Optional payload expansions. Supported values: `traceback`, `links`, `neighbor_fragments`, `source_summary`, `artifact_refs`, `score_breakdown`, `raw_stage_debug`. |
| return_profile | string | optional, default standard | Response profile: `compact`, `standard`, or `full`. |
| owner_user_id | string | optional, auth default may apply | Owner scope. |
| limit | integer | optional, default 10 | Maximum context hits returned; must not exceed `RAG_MAX_SEARCH_LIMIT`. |
| debug | boolean | optional, default false | Include stage details in the trace response. |

### Structured Filter Fields
| Field | Type | Description |
| --- | --- | --- |
| source_id | string | Keep fragments from a specific source id. |
| revision_id | string | Keep fragments from a specific source revision. |
| source_document_uri | string | Keep fragments belonging to a specific source document URI. |
| block_type | string | Keep fragments with a block type such as `text`, `table`, `image`, or `equation`. |
| page_idx | integer/string | Keep fragments on an exact page index. |
| page_idx_gte | integer/string | Keep fragments whose page index is greater than or equal to this value. |
| page_idx_lte | integer/string | Keep fragments whose page index is less than or equal to this value. |
| section_path_contains | string | Keep fragments whose section path contains the value, case-insensitive. |
| artifact_kind | string | Keep fragments that reference a parse artifact of this kind. |

With the Meilisearch backend, the query sent to Meilisearch is reduced to at
most ten key terms when it is longer than ten words (English stop words and
duplicates are dropped, the longest remaining terms are kept in order); the
reduced query is reported as `meili_query` in the fragment stages. Queries
are lowercased first because Meilisearch matches query stop words
case-sensitively. Meilisearch's default `last` matching strategy never drops
the first term, so when an index returns no hit at all the leading term (and
any leading stop words) is dropped and the search retried, at most three
times; the query actually used is reported as `effective_meili_query` with
`dropped_leading_terms`. Context
indexes are configured with English `stopWords`. `artifact_kind` and a
trigram prefilter for `section_path_contains` are evaluated by Meilisearch;
both are rechecked exactly after retrieval, so filter semantics are unchanged.

### Ranking and expansion

```json
{"query":"reimbursement cutoff","owner_user_id":"u-42","scope":"all","freshness":"state","expand_links":true,"return_profile":"compact","limit":5}
```

Owner keys use their bound user. Services specify an authorized owner for
private data. All scopes preserve the credential's tenant. A state fact must
be active and within its validity interval. An active `supersedes` edge from
the selected owner's replacement to an event marks that event as superseded.
It remains searchable in history and ranks behind unsuperseded evidence
even under a history preference. Corrections require explicit links.

New fragments have a search-only projection with the title, ContextFS path,
available section headings and original body. Short event details use the
event title (type and entity) as their prefix, keeping opaque event IDs out
of the embedding. Both eager and lazy vector embedding use that projection. Existing Meilisearch documents keep matching
on their original fields. Reingestion adds the contextual field. Original
bodies, snippets, checksums and offsets use the source text.

The shortlist size is the greater of the requested limit and the smaller of
`limit × RAG_VECTOR_OVERSAMPLE_MULTIPLIER` (default 4, range 1–32 for the
multiplier) and `RAG_VECTOR_OVERSAMPLE_CAP` (default 100, range 1–1000).
Only authorized candidates enter vector matching. The local ranker combines
lexical and vector evidence with exact identifiers, title, path, heading and
freshness. Meilisearch relevance is the primary signal where available.

When enabled, expansion starts from up to three leading direct hits and
their parent documents. It follows active outbound and inbound edges once,
excluding structural `part_of` links. Query matches on link metadata,
confidence and seed score determine priority. At most
`RAG_LINK_EXPANSION_CAP` targets (default 5, range 1–50) are considered.
The best authorized fragment or summary per target competes within the same
result limit. The `links` include only attaches link metadata.

### Optional HTTP reranking

Leave `RAG_RERANKER_URL` unset for local ranking. An operator can configure a
trusted HTTP(S) cross-encoder endpoint for the entire process. The URL must
omit user information, query parameters and fragments. The server sends
`POST` JSON with a redacted `query` and `documents`, an ordered array of
sanitized title and body strings of up to 1,024 characters each. Text may
still contain private data. Upstream redirects are disabled.

Return `{"scores":[0.25,0.9]}` for a two-document batch. Scores must be in
input order, one finite number from 0 to 1 per document. The result blends
80% external score and 20% normalized local score. Missing results, invalid
responses, bodies over 64 KiB and timeouts keep the local ranking.
`RAG_RERANKER_TIMEOUT_MS` defaults to 1500 (range 1–30000). Requests whose
limit exceeds the oversampling cap stay local.

## Response
Schema: `ContextSearchResponse`

| Field | Type | Description |
| --- | --- | --- |
| trace_id | string | Trace id for reveal/debug. |
| hits | ContextHit[] | Matching fragments or eligible summaries. |
| groups | ContextSourceGroup[] | Source-level groups for `standard` and `full` profiles. Empty or omitted for `compact`. |
| stages | object[] | Search stage details with sensitive backend fields redacted unless admin debug is enabled. |

The final `retrieval` stage records the scope, freshness preference, shortlist
limit, vector candidate count, expansion flag, final linked hit count, ranker
(`local`, `http` or `local_fallback`) and [stage timings](get_v1_debug_traces_trace_id.md).
Use `hits` for final ordering. Earlier stage URIs describe candidate selection.

### Return Profiles
| Profile | Description |
| --- | --- |
| compact | Minimal hit shape for lightweight callers: `uri`, `title`, `layer`, `score`, `snippet` and freshness markers, plus explicitly requested include payloads where applicable. No source groups. |
| standard | Default profile. Returns fragment provenance, source/location/block fields, artifact references, and source groups without returning full source document bodies. |
| full | Standard fields plus source summaries, active `part_of` related links, and `source_relation=part_of`. Add `include: ["links"]` to include up to 5 non-`part_of` related links ordered by confidence and update time. |

### Include Behavior
| Include | Description |
| --- | --- |
| traceback | Adds `source_document_uri`, `source_title`, and `source_relation=part_of` to hits. Does not include the full source document body. |
| links | Adds lightweight `related_links` per hit: active `part_of` links plus up to 5 non-`part_of` links by confidence and `updated_at`. |
| neighbor_fragments | Adds adjacent fragments from the same active source document when available. |
| source_summary | Adds `source_summary` with source document URI, source id, revision id, and source title. |
| artifact_refs | Preserves `artifact_refs` in compact profile; standard/full include them when present. |
| score_breakdown | Adds a score breakdown object with `lexical` (substring score), `vector` (fragment-level turbovec similarity, when scored), `document_vector` (source-document-level turbovec similarity, when scored), `meili` (Meilisearch `_rankingScore`, Meilisearch backend only, when ranked), and `combined` (the final score). |
| raw_stage_debug | Accepted as an include value; raw stage visibility is still controlled by `debug` and admin status. |

### ContextHit Fields
| Field | Type | Description |
| --- | --- | --- |
| uri | string | Fragment context URI. |
| title | string | Fragment title. |
| layer | integer | Context layer. |
| score | number | Final score, comparable within this response. Meilisearch's ranking score receives up to 0.05 of local adjustment before freshness and any optional external rerank. |
| freshness_tier | string | `active_state`, `history` or `superseded`. |
| active_state | boolean | True for currently eligible documents, facts and insights. |
| superseded | boolean | True for an event displaced by an active scoped supersession link. |
| node_kind | string? | Usually `fragment` for default retrieval. |
| retrieval_role | string? | Usually `fragment` for default retrieval. |
| source_id | string? | Source identifier when the fragment came from a source document. |
| revision_id | string? | Source revision identifier when present. |
| source_document_uri | string? | Full source document URI for traceback/read operations. |
| source_title | string? | Title of the parent source document when known. |
| source_relation | string? | `part_of` when traceback/full source relation metadata is included. |
| fragment_index | integer? | Zero-based fragment index within the source document. |
| char_start | integer? | Fragment start character offset in the source document. |
| char_end | integer? | Fragment end character offset in the source document. |
| block_type | string? | Parser block type for source-derived fragments. |
| page_idx | integer? | Zero-based page index from parser metadata when available. |
| bbox | JSON? | Parser-provided bounding box for source highlighting when available. |
| section_path | string[] | Section hierarchy for the fragment. |
| heading_level | integer? | Heading level for heading-derived fragments. |
| asset_refs | string[] | Parser asset references, such as extracted image paths. |
| artifact_refs | ParseArtifactRef[] | Parse artifact references attached to the fragment. |
| checksum | string? | Fragment checksum. |
| source_summary | ContextSourceSummary? | Lightweight parent source metadata when requested or using `full`. |
| neighbor_fragments | ContextNeighborFragment[] | Adjacent source fragments when requested. |
| related_links | ContextRelatedLink[] | Lightweight related links when requested or using `full`. |
| score_breakdown | object? | Local `lexical`, `contextual` and `linked` signals, available `vector`, `document_vector`, `meili` and `cross_encoder` scores, and final `combined`. |
| snippet | string | Search snippet from the matching fragment. |

Snippets are sanitized from the full fragment before truncation. Query-time
projection masks exact secrets, four-character fragment pieces, and longer
internal token windows in legacy fragments, adjacent parsed blocks, or data
ingested before a credential rotation. General response and provider text uses
an eight-character heuristic floor to avoid rewriting ordinary short words.

### ContextSourceGroup Fields
| Field | Type | Description |
| --- | --- | --- |
| source_document_uri | string | Source document URI for the group. |
| source_id | string | Source id for the group. |
| revision_id | string | Source revision id for the group. |
| source_title | string | Source document title. |
| top_score | number | Highest hit score in the group. |
| hit_count | integer | Number of hits in the group. |
| page_range | object? | `{ "start": number, "end": number }` when page indexes are available. |
| block_types | string[] | Distinct block types represented by the group hits. |
| top_hit_uri | string | URI of the top hit for the group. |

## Errors and Access Rules
- Malformed JSON, unsupported `scope`, `freshness`, `include`, unsupported `return_profile`, or invalid filter value types return 400.
- `limit` above `RAG_MAX_SEARCH_LIMIT` returns 400 `validation_error` with
  `details.field=limit` before retrieval.
- Owner-scoped endpoints return 403 when the authenticated principal cannot access the requested owner.
- Source documents with `retrieval_enabled=false` are not returned by default search.
- Default retrieval always enforces active fragments only: `status=active`, `retrieval_enabled=true`, and `retrieval_role=fragment`.
- `debug=false` removes backend `index_uid`, raw filter strings, and `raw_stage_debug` from stages.
- `debug=true` for non-admin users redacts personal context index ids and owner filter details.
- Admin debug can see full raw stage details in `raw_stage_debug`.
- Full source documents remain readable only through explicit `GET /v1/fs/read` with ACL checks.
- Search is a read: the trace is cached in process immediately (so `trace_id`
  works for reveal/debug right away) and persisted to `rag_traces` by a
  batched background writer, outside the mutation journal and global write
  lock. Trace persistence failures never fail the search. Persisted traces
  expire after `RAG_TRACE_RETENTION_DAYS` (default 30; 0 keeps them forever).
- Store, Meilisearch, or LLM failures are returned through the shared ApiError JSON envelope.

## Internal Logic Call Graph
```mermaid
flowchart TD
  n0["UserGuard authenticates caller"]
  n1["apply_owner_default fills owner_user_id when possible"]
  n2["Store.search_context_async searches active fragment context indexes and records trace asynchronously"]
  n3["Return ContextSearchResponse"]
  n0 --> n1
  n1 --> n2
  n2 --> n3
```
