# REST API Contracts

## Common conventions

- Content type: `application/json` except multipart/file ingestion.
- API versions are in paths: `/api/v1`.
- Correlation ID: accept `X-Correlation-ID`; generate a UUID if absent; return it in every response.
- Idempotency: write operations accept `Idempotency-Key`, maximum 128 characters. The platform API stores the key scope plus request hash and original response reference.
- Time: UTC ISO-8601 RFC 3339.
- Unknown fields are rejected unless a client explicitly sets a forward-compatible schema mode.
- Errors:

```json
{
  "error": {
    "code": "DOCUMENT_NOT_FOUND",
    "message": "Document was not found",
    "correlationId": "...",
    "retryable": false,
    "details": []
  }
}
```

## Platform API

### Implemented ingestion behavior

The platform API provides document ingestion and operator control-plane
endpoints. Keyword, semantic and hybrid search are implemented in the separate
`search-service`; see its README for configuration and behavior.
Authentication uses
OAuth2 bearer JWTs with a configured issuer and audience. Reads require
`documents.read`; mutations require `documents.write`. The deployment is
single-tenant: these scopes grant access to all documents, not just documents
created by the same subject. Do not use this as a multi-tenant authorization
model.

`Idempotency-Key` is required on every mutation, must contain 1-128 visible
ASCII characters and is scoped to the authenticated subject, HTTP method and
path. A replay returns the original 202 body; a different request under the
same key returns 409. Records currently have no automatic expiration.
Requests containing `url` are rejected; network URL ingestion is not enabled.
Bulk requests are atomic and `continueOnError: true` is rejected. Bulk accepts
inline documents only. Multipart single-document create and update use a JSON
part named `document` and binary part named `file`. Text, HTML, JSON and PDF
are accepted; JSON is parsed for validity, and PDFs require a `%PDF-`
signature. Content extraction and malware scanning are not implemented.
Document IDs and job IDs are UUIDs. Updates always allocate a new version,
even when the content hash matches an earlier version; idempotent replay of
the same request does not allocate another version.

An accepted request guarantees that the object upload returned success and
metadata, job, idempotency response and outbox event committed in PostgreSQL.
It does not guarantee Kafka publication, document processing, or search
visibility. Status advances through outbox publication, processing and indexing
observers. Index completion is reported only after OpenSearch confirms the
versioned write and the indexer confirms the completion-event publication.
These are at-least-once events; the control plane deduplicates event IDs and
checks the job attempt before changing state.

### POST `/api/v1/documents`

Accept inline text/JSON/HTML or a file/multipart upload. In MVP, one request creates or updates a new immutable version.

```json
{
  "title": "Example",
  "source": "public-dataset",
  "sourceUri": "https://example.org/document",
  "mimeType": "text/plain",
  "languageHint": "en",
  "metadata": {"category": "example"},
  "content": "Optional inline text",
  "url": null
}
```

Required: a title and exactly one of `content`, `url` or multipart file. Input file limit: 25 MiB by default, configurable. URL input only with `source=URL` policy and `downloadTimeoutMs <= 10000`.

Response: `202`:

```json
{
  "documentId": "01J...",
  "version": 1,
  "jobId": "01J...",
  "status": "PENDING_OUTBOX",
  "statusUrl": "/api/v1/documents/01J.../status"
}
```

### POST `/api/v1/documents/bulk`

```json
{
  "documents": [
    {"title": "A", "source": "dataset", "mimeType": "text/plain", "content": "..."}
  ],
  "continueOnError": false
}
```

Maximum 100 documents and 100 MiB aggregate. Response `202` contains an
`accepted` array of the single-document acceptance responses and an empty
`rejected` array. The implementation rejects `continueOnError: true`.

### GET `/api/v1/documents/{id}`

Returns canonical metadata and current version; never raw binary content. `ETag` is version-specific.

```json
{
  "id": "01J...",
  "title": "Example",
  "source": "public-dataset",
  "currentVersion": 3,
  "status": "COMPLETED",
  "latestIndexedVersion": 3,
  "createdAt": "2026-12-18T00:00:00Z",
  "updatedAt": "2026-12-18T00:01:00Z",
  "metadata": {"category": "example"},
  "deleted": false
}
```

### GET `/api/v1/documents/{id}/status`

```json
{
  "documentId": "01J...",
  "documentVersion": 3,
  "jobId": "01J...",
  "state": "INDEXING",
  "attempt": 1,
  "leaseExpiresAt": null,
  "retryAt": null,
  "lastError": null,
  "history": [
    {"from": null, "to": "PENDING_OUTBOX", "at": "2026-12-18T00:00:00Z"}
  ]
}
```

### PUT `/api/v1/documents/{id}`

Creates a new version. If `If-Match` is supplied, it must equal the current `ETag` or the API responds `412 PRECONDITION_FAILED`. Response `202` is the same shape as create.

### DELETE `/api/v1/documents/{id}`

Requires `If-Match` or an explicit `force` parameter. Performs logical delete, enqueues deletion and then removes the OpenSearch document. Response `202`.

### Control endpoints

All `/api/v1/control/**` endpoints require the `control.admin` JWT scope.
Pagination is bounded to 200 rows and uses offset/limit (not a stable snapshot).

| Method and path | Behavior |
|---|---|
| `GET /api/v1/control/jobs?state=&offset=0&limit=50` | List jobs and attempts |
| `GET /api/v1/control/jobs/{jobId}` | Job details, transition history and associated dead letters |
| `POST /api/v1/control/jobs/{jobId}/replay` | Replay a failed job for the current canonical document version; repeated replay returns the same replay job |
| `GET /api/v1/control/dead-letters?offset=0&limit=50` | Inspect bounded dead-letter metadata; raw payload is not returned |
| `POST /api/v1/control/reindex` | Queue up to `batchSize` documents (default 100, max 500) into the configured active physical index; optional `documentId` narrows the request |
| `POST /api/v1/control/reconcile` | Compare up to `batchSize` canonical document versions against the configured read alias and queue missing/behind live documents |
| `GET /api/v1/control/reconciliations/{runId}` | Read a reconciliation run and its per-document actions |
| `POST /api/v1/control/pipeline/pause` / `resume` | Persist the worker pause flag and optional reason |
| `GET /api/v1/control/stats` | Report job, outbox, dead-letter and document counts plus pause state |

Replay is transactionally linked to the failed source job, so a client retry
cannot queue a second replay. Reindexing deliberately targets the current
configured index; it does not create a new physical generation or switch
aliases. Reindex and reconcile are repeatable operations, not request-key
idempotent operations. Reconciliation checks only the bounded page requested,
uses the `documents-read` alias and does not discover extra OpenSearch-only
documents.

## Search API

### Search endpoints

The authenticated search service supports a generic dispatcher and dedicated
keyword, semantic, hybrid, and keyword-explain routes:

- `POST /api/v1/search` — dispatches using `mode`, default `KEYWORD`.
- `POST /api/v1/search/keyword`
- `POST /api/v1/search/semantic`
- `POST /api/v1/search/hybrid`
- `POST /api/v1/search/explain` — keyword-only explanation.

All routes require a JWT with the `search.read` scope. Dedicated routes reject
a request whose optional `mode` conflicts with that route.

```json
{
  "mode": "HYBRID",
  "query": "distributed retrieval",
  "size": 10,
  "from": 0,
  "filters": {"language": ["en"], "source": ["dataset"]},
  "ranking": {"rrfK": 60, "bm25Candidates": 100, "semanticCandidates": 100},
  "highlight": true,
  "explain": true
}
```

Mode values are `KEYWORD`, `SEMANTIC`, and `HYBRID`. `query` is required and at
most 1,000 characters; `size` is 1–100, `from` is 0–10,000, and their sum may
not exceed 10,000. Unknown JSON fields are rejected. Optional ranking values
`rrfK`, `bm25Candidates`, and `semanticCandidates` override validated service
defaults; the latter two are bounded to 1–1,000 for semantic/hybrid retrieval.
Semantic pagination cannot exceed its candidate set; hybrid pagination cannot
exceed the combined candidate sets.

Filters support only indexed `language`, `source`, `mimeType`, `documentId`,
and `documentVersion` fields. Values within one filter are ORed; different
filters are ANDed. Arbitrary keys in the JSON `metadata` object are not
searchable or filterable. Keyword results use BM25 and sort by score
descending then document ID ascending. `phrase: true` requests an exact phrase
for keyword retrieval and the hybrid keyword leg; it does not constrain ANN.

Semantic retrieval embeds the query with the pinned embedding service, validates
model identity, dimension, finite values and normalization, then searches
nested `chunks.embedding` vectors through the `documents-read` alias. Filters,
tombstones and root embedding identity constrain candidates. Results represent
root documents scored by their best chunk.

Hybrid retrieval requires both keyword and semantic candidates. It deduplicates
by document ID and sums `1/(rrfK + one-based rank)`. It returns 503 rather than
silently falling back to keyword-only when embedding or either retriever fails.
Explanation requests return bounded OpenSearch BM25 details and ranking
parameters; there is no per-hit ANN or fusion trace.

Keyword totals are exact when OpenSearch reports complete results. Semantic
totals count returned ANN candidates; hybrid totals count the distinct
candidate union. Neither is a corpus-wide exact total. ANN and bounded
candidates may underfill pages, and pagination has no snapshot guarantee.

### Search response

```json
{
  "requestId": "01J...",
  "mode": "HYBRID",
  "tookMs": 42,
  "cache": "MISS",
  "total": 42,
  "ranking": {"rrfK": 60, "bm25Candidates": 100, "semanticCandidates": 100},
  "hits": [
    {
      "documentId": "01J...",
      "documentVersion": 4,
      "title": "Example",
      "snippet": "Relevant <em>text</em>",
      "source": "public-dataset",
      "score": 0.91,
      "metadata": {"language": "en"},
      "highlights": {"title": [], "content": ["Relevant <em>text</em>"]},
      "matchedQueries": ["keyword_full_text"],
      "explanation": {
        "value": 0.91,
        "description": "sum",
        "details": []
      }
    }
  ]
}
```

`cache` is `HIT`, `MISS`, or `BYPASS`. Redis caching is opt-in and enabled
only when both `SEARCH_REDIS_URI` and `SEARCH_INDEX_GENERATION` are set. Keys
include effective request settings, embedding model identity, OpenSearch
origin/alias, authenticated subject and authorities, and the explicit index
generation. Only successful non-empty results are cached; Redis failure and
timeout bypass the cache, while entries may remain stale until TTL expires.
Operators must rotate the generation in coordination with alias switches;
ordinary document updates/deletes do not invalidate entries immediately.
Unauthenticated requests are not served from cache.

## RAG API (advanced)

### POST `/api/v1/answers`

```json
{"question":"...","mode":"HYBRID","maxContextTokens":3000,"provider":"local"}
```

```json
{
  "answer":"...",
  "citations":[{"id":"S1","documentId":"01J...","documentVersion":4,"chunkId":null,"excerpt":"..."}],
  "sufficientEvidence":true,
  "provider":"local-model-id",
  "warnings":[]
}
```

If evidence is insufficient: HTTP 200 with `sufficientEvidence:false` and no unsupported answer.
Search's caller bearer token is forwarded to the hybrid endpoint. The current
search API returns document-level snippets, not chunk IDs; excerpts are
selected from those snippets and `chunkId` is null. Unknown or absent
citation IDs fail closed. Citation membership does not establish accuracy or
entailment. `maxContextTokens` uses an excerpt UTF-8 byte budget rather than
provider-specific tokenization. See `ai/rag-service/README.md`.

## Status codes

- `200` synchronous retrieval/status
- `202` asynchronous accepted
- `400` validation
- `401` authentication missing/invalid
- `403` authorization scope denied
- `404` not found
- `412` version precondition mismatch
- `409` idempotency key/request mismatch
- `429` rate limit
- `502` external provider/storage failure
- `503` dependency unavailable/circuit open
- `504` downstream timeout
