# Offline retrieval evaluation

`retrieval_eval_v1` scores ranked results without contacting a provider or database.
It reads a JSON object, a JSON array, or JSONL. Use JSONL for large exports so the
sampler retains only the selected records and the current input row.

## Build a review set

1. Export the admin-only [trace response](api/get_v1_debug_traces_trace_id.md)
   for each chosen `trace_id`, or use an authorized export of `rag_traces` documents.
   Raw Meilisearch rows use `logical_id` for the public trace ID. With the durable
   backend, `RAG_TRACE_RETENTION_DAYS=0` disables age-based deletion. Persistence
   is best effort and the in-process cache stays bounded. Prefer the redacted HTTP
   response. Restrict access to the export and review set because queries, owner IDs
   and URIs can contain private data.
2. Sample across the export. The same unique trace IDs and tenant IDs give the
   same sample regardless of file order.

   ```sh
   umask 077
   cargo run --locked --bin retrieval_eval_v1 -- sample --traces traces.jsonl --limit 100 > gold.json
   ```

3. Review each query against the corpus. Fill the empty `relevance` map with
   independently judged URIs or IDs, including relevant items that retrieval missed.
   Leave the observed ranking in `context_uris` unchanged. Each case needs at least
   one positive judgment. Remove queries that cannot be judged from this dataset.
4. Score the recorded rankings. The CLI writes aggregate JSON to stdout and a
   human-readable table to stderr. Invalid or ambiguous records return a nonzero
   exit code. No queries or document IDs appear in either report.

   ```sh
   cargo run --quiet --locked --bin retrieval_eval_v1 -- score --gold gold.json > baseline.json
   ```

## Compare a new run

Replay the same scoped queries with the same filters and limits through
[context search](api/post_v1_context_search.md) or an [eval run](api/post_v1_eval_runs.md).
The built-in eval run requests five hits. For an @10 comparison, request at least
ten through context search. Export the new traces. In a copy of the gold file,
remove the old `trace_id` for each unique query or set it to the corresponding
new trace ID when a query occurs more than once.

```sh
cargo run --quiet --locked --bin retrieval_eval_v1 -- score --gold replay.json --traces candidate.jsonl > candidate.json
```

The join requires an exact `tenant_id`, `owner_user_id` (including absence),
and `query` match. A supplied `trace_id` must also match. The new export replaces
both rankings and timings. Missing, overlapping and ambiguous matches fail.
An exported [eval case array](api/get_v1_eval_cases.md) can serve as the gold
file with `--traces`. The CLI accepts `question` as the query and ignores unrelated
answer checks. Retain the request settings separately when comparing runs.

## Explicit fixtures and metrics

Here is a standalone graded case and a binary case with an empty ranking.

```json
[
  {
    "query": "Which guide covers onboarding?",
    "context_uris": ["ctx://company/faq", "ctx://company/guide"],
    "relevance": {"ctx://company/guide": 3, "ctx://company/faq": 1},
    "latency_ms": {"lexical": 2.1, "vector": 1.3, "rerank": 0.2, "link_expansion": 0, "total": 4.1}
  },
  {
    "query": "Where is the release procedure?",
    "expected_ids": ["runbook-17"],
    "retrieved_ids": []
  }
]
```

- Use `context_uris`, `retrieved_uris` or `retrieved_ids` for the ranking.
  `expected_context_uris` (also `expected_uris` or `expected_ids`) gives each
  listed identifier grade 1. `relevance` overrides grades with unsigned integers
  from 0 to 255. Grade 0 and unjudged results earn no credit.
- `expected_source_document_uris` also matches the parent of
  `/fragments/NNNN`. An explicit fragment judgment takes precedence. Each
  identifier earns credit once, and duplicate results still consume rank slots.
- At K = 1, 3, 5 and 10, recall is the fraction of all positive judgments
  retrieved in the first K slots. NDCG divides discounted cumulative gain by
  the gain of the ideal grade-sorted ranking at K. Each gain is
  `(2^grade - 1) / log2(rank + 1)` with ranks starting at 1.
  MRR uses the first positive result across the complete supplied ranking,
  with zero for a miss. Quality metrics are averaged equally across cases.
- The `retrieval` trace stage supplies `latency_ms` for lexical search, the
  `turbovec` vector pass, reranking, link expansion and end-to-end retrieval.
  Each stage reports its own sample count, nearest-rank p50 and p95, and
  arithmetic mean. Missing measurements, including legacy traces, are omitted.
  A measured zero counts. Total time is read directly from the trace.
