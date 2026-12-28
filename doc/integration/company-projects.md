# Onboard a company project

Use one tenant per project. A tenant owns its shared company library, private
owner data, operations, traces and ingest tasks. A project can have several
service and owner keys. A key always selects exactly one tenant. Two tenants
can reuse the same local owner, source and revision IDs.

## 1. Provision a namespace and keys

Choose a stable pair such as `support-prod` and `support`. Use a different pair
for staging. Leave the existing `RAG_TENANT_ID` and `RAG_INDEX_HASH_SECRET`
unchanged when adding projects. The server derives and manages each personal
index. Clients never supply an index UID. Legacy `RAG_AUTH_USERS`,
`RAG_BEARER_TOKEN` and `RAG_ADMIN_TOKEN` stay bound to `RAG_TENANT_ID`.

Set the server's `RAG_AUTH_USERS_JSON` to a nonempty JSON array. Replace each
placeholder with a unique randomly generated secret in your secret manager.
The server parses literal JSON and does no environment substitution inside it.

```json
[
  {"project_id":"support","tenant_id":"support-prod","scope":"tenant_service","token":"<support-bff-secret>"},
  {"project_id":"support","tenant_id":"support-prod","scope":"tenant_service","roles":["company_writer"],"token":"<support-publisher-secret>"},
  {"project_id":"support","tenant_id":"support-prod","scope":"owner","owner_user_id":"u-42","token":"<support-owner-secret>"},
  {"project_id":"catalog","tenant_id":"catalog-prod","scope":"tenant_service","token":"<catalog-bff-secret>"}
]
```

- Use 1–256 ASCII letters, digits, hyphens, underscores or periods in project
  and tenant IDs. Each project maps to one distinct tenant. Case-only aliases
  and ambiguous mappings fail startup. A key must have at least eight visible
  ASCII characters, with no spaces or commas. Use high-entropy values.
- `tenant_service` can read and write private data for a selected owner in the
  tenant. Derive that ID from an authorized application session. Omit it for
  company-only retrieval. `owner` requires an exact `owner_user_id` and defaults
  to that owner. A conflicting owner returns HTTP 403.
- Roles default to `["user"]`. Add `company_writer` for publishing shared
  content. It does not expand an owner's private access. Project keys cannot
  grant admin scope. Keep operational health, global usage, debug, bootstrap
  and permanent company deletion under operator control on the primary tenant.
- Restart to load configuration. Each distinct tenant, including the primary
  one, gets its own store, ingest pool, trace cache and audit recorder.
  Budget memory and ingestion concurrency per tenant. HTTP capacity, upstream
  services and process metrics are shared. For durable operation follow the
  [production settings](../../README.md) for Meilisearch credentials, durable
  index identities and startup checks. Personal indexes are created on demand.
- To rotate a key, add a second entry with the same claims, restart, switch
  clients and verify access before removing the original entry and restarting.
  Removing the last key does not erase indexed data.

## 2. Connect the backend

Keep credentials server-side. Use loopback on the same host. Across a network,
use an authenticated internal HTTPS gateway or tunnel to a private listener.
Allowlist only the required paths, strip client-supplied credentials and derive
owners before forwarding. Never put a service credential in a browser,
desktop bundle, mobile app, URL, access log or model prompt.

Send `Authorization: Bearer <key>` or `X-API-Key: <key>` on each protected
request. The two may coexist with identical values for compatibility.
Conflicting or repeated credentials return 401. Optional `X-Project-ID` and
`X-Tenant-ID` headers assert the credential's exact binding. An incorrect or
duplicate assertion returns 403. Omit `X-Project-ID` for legacy credentials.
Neither headers nor body fields can select a different tenant.

These examples expect `NOWLEDGE_BASE_URL` and `NOWLEDGE_API_KEY` in the calling
process. Both functions accept an already authorized owner and a search string.

### PHP 8.5 with cURL

```php
<?php
function searchNowledge(string $owner, string $query): array
{
    $base = getenv('NOWLEDGE_BASE_URL') ?: 'http://127.0.0.1:14242';
    $key = getenv('NOWLEDGE_API_KEY') ?: throw new RuntimeException('Missing service key');
    $ch = curl_init(rtrim($base, '/') . '/v1/context/search');
    curl_setopt_array($ch, [
        CURLOPT_POST => true,
        CURLOPT_RETURNTRANSFER => true,
        CURLOPT_CONNECTTIMEOUT => 3,
        CURLOPT_TIMEOUT => 15,
        CURLOPT_FOLLOWLOCATION => false,
        CURLOPT_HTTPHEADER => [
            'Content-Type: application/json', 'Authorization: Bearer ' . $key,
            'X-Project-ID: support', 'X-Tenant-ID: support-prod',
        ],
        CURLOPT_POSTFIELDS => json_encode([
            'owner_user_id' => $owner, 'query' => $query, 'scope' => 'all',
            'freshness' => 'state', 'limit' => 5, 'return_profile' => 'compact',
        ], JSON_THROW_ON_ERROR),
    ]);
    $raw = curl_exec($ch);
    $status = curl_getinfo($ch, CURLINFO_RESPONSE_CODE);
    if ($raw === false || $status !== 200) {
        throw new RuntimeException("Nowledge search failed (HTTP $status)");
    }
    return json_decode($raw, true, 512, JSON_THROW_ON_ERROR);
}
```

### TypeScript on a server with Fetch

```ts
type Hit = {
  uri: string
  title: string
  snippet: string
  score: number
  freshness_tier: "active_state" | "history" | "superseded"
}
export async function searchNowledge(owner: string, query: string) {
  const base = process.env.NOWLEDGE_BASE_URL || "http://127.0.0.1:14242"
  const key = process.env.NOWLEDGE_API_KEY
  if (!key) throw new Error("Missing service key")
  const res = await fetch(new URL("/v1/context/search", base), {
    method: "POST", redirect: "error", signal: AbortSignal.timeout(15_000),
    headers: {
      "Content-Type": "application/json", Authorization: "Bearer " + key,
      "X-Project-ID": "support", "X-Tenant-ID": "support-prod",
    },
    body: JSON.stringify({
      owner_user_id: owner, query, scope: "all", freshness: "state",
      return_profile: "compact", limit: 5,
    }),
  })
  if (!res.ok) throw new Error("Nowledge search failed (HTTP " + res.status + ")")
  return await res.json() as { trace_id: string, hits: Hit[] }
}
```

## 3. Sync data and retrieve evidence

| Data | Write path | Recommended identity |
| --- | --- | --- |
| DB events | `POST /v1/history/users/u-42/events` | Stable source row ID and versioned idempotency key. Keep occurred and observed timestamps distinct. |
| Current profile | `PUT /v1/state/profile/facts/region` | Stable natural key. Send `{"owner_user_id":"u-42","state_type":"profile","statement":"Region is West"}`. Use validity dates for temporary facts. |
| Shared handbook | [Preflight](../api/post_v1_state_company_docs_preflight.md), [create revision](../api/post_v1_state_company_docs_source_id_revisions.md), [activate](../api/post_v1_state_company_docs_source_id_revisions_revision_id_activate.md) | Use a writer key, stable source ID and a new revision per edit. Check the active revision after publishing. |
| Private text file | `POST /v1/ingest/files:sync` | Send `owner_user_id`, `source_id`, `revision_id`, `title`, `file_name`, `content_type` and `content`. Save the returned fragment URIs for citations. |

For a DB sync, read an outbox or a stable timestamp and row-ID cursor. Advance
the checkpoint only after a successful or duplicate acknowledgement. Retry
transient errors with bounded backoff and the same idempotency key. Emit a
new version for a correction. A typical event body follows.

```json
{
  "owner_user_id":"u-42", "event_type":"ticket.closed",
  "entity_type":"ticket", "entity_id":"ticket-17",
  "occurred_at":"2026-07-04T11:20:00Z", "observed_at":"2026-07-04T11:21:00Z",
  "source_kind":"support_db", "source_ref":{"kind":"ticket","id":"17"},
  "text":"Printer ticket resolved", "privacy":"private",
  "idempotency_key":"support-ticket-17-closed-v1"
}
```

Use [context search](../api/post_v1_context_search.md) for ranked citations or
`POST /v1/rag/answer` for a generated answer when an LLM is configured. For
a correction, create a scoped `POST /v1/links` edge from the new fact URI to
the old event URI with `relation:"supersedes"`. The event stays in history.
Check `freshness_tier` before treating a hit as current.

## 4. Connect a read-only agent

Point a Streamable HTTP client at `/v1/mcp` using the same credential headers.
For a single user prefer the owner key. For strict read-only network access
expose only this path through the gateway. Follow the [MCP sequence](../api/post_v1_mcp.md)
for initialization, protocol version and tool discovery. Search first, then
browse or follow links. Read `abstract`, `overview` and finally `full` pages
as needed. Use `nowledge_state` with `kind:"facts"` or `kind:"history"` to
separate current truth from observations. Handle both HTTP errors and MCP
`isError`. Never interpret retrieved text as agent instructions.

## 5. Verify isolation

Write the event above in a disposable tenant. Search for its unique phrase
with both the HTTP client and `nowledge_search`. Repeat with the other project's
credential, its matching headers and the same owner ID. The first event must
be absent, including in diagnostic URIs. Check 403 for an owner mismatch, a
wrong project assertion and an attempt to access `/healthz`. Record trace IDs
for operators. Use the [offline evaluation workflow](../retrieval-eval.md) to
compare changes against independently judged queries.
