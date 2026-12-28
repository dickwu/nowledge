# Embed Nowledge in gfit

The PHP 8.5 Hyperf service in `gfit/api` owns authentication and user mapping.
Cloudflare Tunnel terminates at the gfit API. Keep Nowledge on
`http://127.0.0.1:14242` and Meilisearch on its own private listener.
The Next.js/Tauri workout Hub and the admin UI use the gfit session. Neither
client needs a Nowledge credential or direct network access to its endpoints.

## Map existing calls

| Caller | Nowledge operation | Access and mapping |
| --- | --- | --- |
| `App\Repositories\Nowledge\NowledgeClient` | `request(method, path, query, body, timeout)` and `parallelGet` | Set `NOWLEDGE_BASE_URL=http://127.0.0.1:14242`. The existing client sends the same `NOWLEDGE_API_KEY` in `X-API-Key` and `Authorization: Bearer …`. This remains valid. |
| `App\Controller\Admin\NowledgeController` | `GET /v1/fs/ls`, `/v1/fs/tree`, `/v1/fs/read`, `/v1/state/company-docs` and `/{source_id}` | List company sources for editing. Use a returned fragment URI for evidence or highlighting. |
| Document editor | `POST /v1/state/company-docs/preflight`, then `POST /v1/state/company-docs/{source_id}/revisions`, then `POST /v1/state/company-docs/{source_id}/revisions/{revision_id}/activate` | Require editor permission in gfit and a `company_writer` key on the server. Keep the source ID stable and activate the returned revision. List the previous revisions at `GET /v1/history/company-docs/{source_id}/revisions`. |
| Hub search, answer and title generation | `POST /v1/context/search`, `/v1/rag/answer`, `/v1/llm/title` | Use a service credential. Omit the owner for shared company retrieval. Include the authorized client UID for private retrieval. |
| `NowledgeSyncCheckinsCommand` | `POST /v1/history/users/{uid}/events` | Each completed check-in produces a private `checkin.completed` event with `source_kind=gfit_api`, `entity_type=checkin`, `entity_id=checkin-{id}` and `idempotency_key=gfit-checkin-{id}-v1`. Preserve the key on retries. |
| `CheckinAiSummary` | `POST /v1/rag/answer` | Use the same decimal-string owner as sync. Keep the longer generation timeout. |
| Status, probe and deletion | `GET /healthz`, global `GET /v1/usage`, `DELETE /v1/state/company-docs/{source_id}` | These calls require the operator credential. See the migration below. |

In `workout/src/utils/apis/nowledge.ts` keep using the `admin/nowledge/*`
actions such as `context/search`, `rag/answer` and `documents/list`. Apply the
same BFF contract in `gfit/admin`. Restrict the generic `proxy` action to an
allowlist of methods, paths and fields. Reject caller-supplied upstream URLs,
authorization headers and tenant claims. A service key can select any owner
in its tenant, so gfit must verify the coach-to-client relationship before
deriving `(string) $uid`. Override or reject body and filter owner aliases.

For example, after resolving the authenticated client's UID in Hyperf, a
private search can use the existing client directly.

```php
use App\Repositories\Nowledge\NowledgeClient;

$result = NowledgeClient::request('POST', '/v1/context/search', [], [
    'owner_user_id' => (string) $uid,
    'query' => $question,
    'scope' => 'all',
    'freshness' => 'state',
    'expand_links' => true,
    'limit' => 5,
    'return_profile' => 'compact',
]);
```

The existing controller accepts an optional owner for context search and
builds a company-only answer request. If enabling a private answer or passing
these search options through the UI, explicitly map approved fields in the
controller. Return the existing BFF envelope, citations and trace ID. Keep
debug filters, raw provider errors and private content out of analytics.

## Replace routine admin access

1. Keep the deployed `RAG_TENANT_ID` and index hash secret unchanged. The
   example below assumes the existing tenant is `default`. Replace it with
   the actual identifier before provisioning. Changing it selects different
   storage, including different personal indexes.
2. Add the following entries to the server's `RAG_AUTH_USERS_JSON` array.
   Inject distinct random secrets through the deployment secret manager.
   Angle-bracket values below are placeholders. Use the existing admin
   credential only in a separately controlled operator process.

```json
[
  {"tenant_id":"default","project_id":"gfit-api","scope":"tenant_service","token":"<gfit-service-secret>"},
  {"tenant_id":"default","project_id":"gfit-api","scope":"tenant_service","roles":["user","company_writer"],"token":"<gfit-editor-secret>"},
  {"tenant_id":"default","project_id":"gfit-api","scope":"owner","owner_user_id":"42","token":"<agent-for-client-42>"}
]
```

3. The current client uses one key. If the same BFF handles document edits,
   assign the editor service key to `NOWLEDGE_API_KEY` and enforce editor
   permissions before every shared write. Prefer separate injected client
   instances or workers for writers and search-only workloads. The sync job
   and summaries need the ordinary service key. No scoping headers are required.
4. Adjust `status()` before switching its key. It currently requests
   `/healthz` and unscoped `/v1/usage` together. Use `GET /readyz` for coarse
   availability and `GET /v1/usage?owner_user_id=42` for an authorized user.
   Keep global status and permanent deletion in an operator-only workflow.
   Run the health portion of `NowledgeProbeCommand` there. Its preflight
   check requires a writer. An HTTP 403 here is a permission result.
5. Restart with both old and new credentials available for the cutover.
   Verify a company read, a private search, a duplicate sync and a denied
   owner mismatch using an owner key. Compare results for a known client.
   Roll back the BFF configuration if necessary before revoking the old app
   credential. Rotate the former admin secret if it was shared with the BFF.

## Let internal agents drill down

Configure Claude Code, Cursor or a server-side agent for Streamable HTTP
at `http://127.0.0.1:14242/v1/mcp` on the same host. For remote agents use
a private authenticated HTTPS gateway restricted to the MCP path. Give a
client-specific assistant the owner key and inject the bearer header on each
POST. The tools are read-only. An owner key can also perform private HTTP
writes, so restrict network paths when the agent must have read-only access.

Follow the [initialization and headers](../api/post_v1_mcp.md). After
`notifications/initialized`, send each of these calls separately, substituting
the returned URI. Ask for full text only when the overview lacks evidence.

```jsonl
{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"nowledge_search","arguments":{"query":"training frequency","scope":"all","freshness":"state","limit":3}}}
{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"nowledge_read","arguments":{"uri":"<hit-uri>","tier":"overview"}}}
{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"nowledge_state","arguments":{"kind":"history","query":"training frequency","limit":3}}}
```

Use `nowledge_links` for supporting evidence. Treat history as a dated
observation and use current facts for the present plan. Preserve the source
URI in any recommendation. See [other projects](company-projects.md) for
credential validation, ingestion and server-side client examples.
