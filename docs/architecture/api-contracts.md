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

The platform API provides the document endpoints below. Control-plane and RAG
endpoints remain planned. Keyword search and explain are implemented in the
separate `search-service`; see its README for configuration and behavior.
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
visibility. Status currently transitions from `PENDING_OUTBOX` to `QUEUED`
after a Kafka acknowledgment. Downstream worker and indexer events do not yet
advance platform job state.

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

- `GET /api/v1/control/jobs?state=&from=&to=&cursor=&limit=`
- `POST /api/v1/control/jobs/{jobId}/replay`
- `POST /api/v1/control/reindex` — `{ "indexName": "...", "documentId": null }`
- `POST /api/v1/control/pipeline/pause`
- `POST /api/v1/control/pipeline/resume`
- `POST /api/v1/control/reconcile`
- `GET /api/v1/control/stats`
- `GET /api/v1/control/health/dependencies`

All control endpoints require an admin role and use `Idempotency-Key` where mutation is repeated.

## Search API

### POST `/api/v1/search` (planned dispatcher)

The generic dispatcher and semantic/hybrid modes are planned. The implemented
keyword and explain routes are described below.

```json
{
  "mode": "KEYWORD",
  "query": "distributed retrieval",
  "size": 10,
  "from": 0,
  "filters": {"language": ["en"], "source": ["dataset"]},
  "ranking": {"rrfK": 60, "bm25Candidates": 100, "semanticCandidates": 100},
  "highlight": true,
  "explain": false
}
```

Mode values: `KEYWORD`, `SEMANTIC`, `HYBRID`. `size` is 1–100, `from` 0–10,000.

### Specialized endpoints

- `POST /api/v1/search/keyword`
- `POST /api/v1/search/semantic`
- `POST /api/v1/search/hybrid`

The implemented service currently exposes `POST /api/v1/search/keyword` and
`POST /api/v1/search/explain`; semantic and hybrid routes remain planned.
Keyword request fields are `query`, `size`, `from`, `filters`, `phrase`,
`highlight`, and `explain`. Filters support `language`, `source`, `mimeType`,
`documentId`, and `documentVersion` against indexed fields. Values within one
filter are ORed, and different filters are ANDed. Arbitrary keys within the
JSON `metadata` object are not searchable with the current index mapping.
Results are ordered by BM25 score descending then document ID ascending. Both
routes require a JWT with the `search.read` scope.

### POST `/api/v1/search/explain`

Returns a bounded, structured BM25 explanation tree for each hit. It does not
expose raw OpenSearch descriptions, secrets, or infrastructure addresses.
There is no ANN or fusion trace in the keyword-only implementation.

### Search response

```json
{
  "requestId": "01J...",
  "mode": "KEYWORD",
  "tookMs": 42,
  "cache": "BYPASS",
  "total": 1234,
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

## RAG API (advanced)

### POST `/api/v1/answers`

```json
{"question":"...","mode":"HYBRID","maxContextTokens":3000,"provider":"local"}
```

```json
{
  "answer":"...",
  "citations":[{"documentId":"01J...","chunkId":"01J...","excerpt":"..."}],
  "sufficientEvidence":true,
  "provider":"local-model-id",
  "warnings":[]
}
```

If evidence is insufficient: HTTP 200 with `sufficientEvidence:false` and no unsupported answer.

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
