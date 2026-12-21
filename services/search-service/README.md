# Search service

Standalone Java 21 / Spring Boot 3.5.16 Maven service. It searches the indexing
service's document-level mapping through `documents-read` and does not create
or manage the index or aliases. The educational retrieval library is a
test-only Maven dependency; the running service does not depend on it.

## Configuration and running

PowerShell from the repository root, supplying a real issuer with OIDC
discovery/JWKS and your audience:

```powershell
$env:JWT_ISSUER = 'https://identity.example'
$env:JWT_AUDIENCE = 'search-api'
$env:OPENSEARCH_URL = 'http://localhost:9200'
.\mvnw.cmd -pl services\search-service -am spring-boot:run
```

`JWT_ISSUER` and `JWT_AUDIENCE` are mandatory; startup fails without them.
JWT signatures, issuer, required expiration and audience are validated. The
issuer must use HTTPS except for a loopback test identity provider. All search endpoints
require `search.read` in the OAuth `scope` or `scp` claim. The scope authorizes
access to all indexed documents: **there is no tenant or per-document access
control**. Secure the service's own inbound transport at the deployment edge.

| Variable | Default | Description |
|---|---|---|
| `OPENSEARCH_URL` | `http://localhost:9200` | Plain HTTP only on literal loopback/localhost; remote requires HTTPS. No URL path, userinfo, query, or fragment. |
| `OPENSEARCH_READ_ALIAS` | `documents-read` | Validated read alias; provision it using the indexing service. |
| `OPENSEARCH_USERNAME`, `OPENSEARCH_PASSWORD` | empty | Both required for remote; optional as a pair for loopback. HTTPS uses JVM trust configuration. |
| `OPENSEARCH_CONNECT_TIMEOUT`, `OPENSEARCH_REQUEST_TIMEOUT` | `3s`, `10s` | Positive Spring duration values; the request deadline includes response-body receipt. |
| `SEARCH_TITLE_BOOST`, `SEARCH_CONTENT_BOOST` | `3.0`, `1.0` | Positive finite field boosts. |
| `EMBEDDING_URL` | `http://localhost:8081` | Query embedding service origin. HTTP is allowed only on literal loopback/localhost; otherwise HTTPS. No userinfo, path, query or fragment. |
| `EMBEDDING_MODEL` | `sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2` | Expected root document and query vector model ID. |
| `EMBEDDING_MODEL_REVISION` | `e8f8c211226b894fcb81acc59f3b34ba3efd5f42` | Expected immutable model revision. |
| `EMBEDDING_DIMENSION` | `384` | Expected dimension, 1–4096; must match the v2 index mapping. |
| `EMBEDDING_CONNECT_TIMEOUT`, `EMBEDDING_REQUEST_TIMEOUT` | `3s`, `10s` | Connect and whole-response deadlines. |
| `SEARCH_RRF_K` | `60` | Default RRF constant, 1–10000. |
| `SEARCH_BM25_CANDIDATES`, `SEARCH_SEMANTIC_CANDIDATES` | `100`, `100` | Default per-retriever candidate limits, 1–1000. |
| `SEARCH_REDIS_URI` | empty | Optional Redis URI, e.g. `redis://localhost:6379/0`. Supports a database path and percent-encoded password or ACL username/password. Remote Redis requires `rediss://` and JVM trust configuration; store URI credentials as secrets. URI query parameters and fragments are not supported. |
| `SEARCH_REDIS_TIMEOUT` | `500ms` | Redis connect, command and per-operation deadline; cache failures bypass Redis. |
| `SEARCH_CACHE_TTL` | `60s` | Cache lifetime, 1 second–1 day. |
| `SEARCH_CACHE_NAMESPACE` | `search-v1` | Deployment-specific key prefix, 1–64 letters, digits, `.`, `_` or `-`. |
| `SEARCH_INDEX_GENERATION` | empty | Explicit trusted alias generation, 1–128 letters, digits, `.`, `_` or `-`; cache is disabled when unset. |

Embedding and Redis timeouts must be between 1 ms and 1 minute. Redis is
disabled unless both its URI and an index generation are configured. Never
expose Redis to untrusted clients. Spring Data Redis uses the Lettuce driver,
with lazy connections, TLS peer verification, and bounded, fail-open operations.
A cache lookup and a subsequent write each have their own deadline; an operation
timing out does not guarantee that Redis did not process it. **Operators must rotate the generation when
the read alias changes**: quiesce search traffic, switch the alias and deploy
the new generation consistently to every search instance before resuming.
Otherwise old-index cache entries can be returned after the switch. No automatic
alias change detection or distributed atomic switch is provided. If that
coordination cannot be guaranteed, leave `SEARCH_INDEX_GENERATION` unset.
Ordinary versioned content updates and deletions do not rotate this generation;
cached responses may remain stale until TTL expires.

Never use an untrusted alias or configure the write alias here. The service
always adds a `deleted=false` filter, but relies on the indexer and deployment
to provision the correct read alias and enforce index access. HTTP redirects
are disabled.

OpenSearch responses are limited to 128 MiB. A response exceeding that limit
is rejected as an unavailable dependency; a stalled response body is cancelled
at the request deadline and reported as a timeout. These limits apply to
keyword and semantic candidate retrieval as well as hybrid queries.

## API

`POST /api/v1/search` dispatches `mode` (`KEYWORD`, `SEMANTIC`, `HYBRID`),
defaulting to `KEYWORD`. Dedicated `/api/v1/search/keyword`, `/semantic`,
`/hybrid`, and `/explain` accept the same JSON; when provided, `mode` must
match the dedicated endpoint (`/explain` is keyword-only):

```json
{
  "query": "distributed retrieval",
  "mode": "HYBRID",
  "size": 10,
  "from": 0,
  "filters": {
    "language": ["en"],
    "source": ["dataset"],
    "mimeType": ["text/plain"],
    "documentId": ["document-id"],
    "documentVersion": [1]
  },
  "phrase": false,
  "highlight": true,
  "explain": false
}
```

Example:

```powershell
$headers = @{ Authorization = "Bearer $env:ACCESS_TOKEN"; 'X-Correlation-ID' = 'example-1' }
Invoke-RestMethod -Method Post -Uri 'http://localhost:8080/api/v1/search/keyword' -Headers $headers -ContentType 'application/json' -Body '{"query":"distributed retrieval","highlight":true}'
```

`query` is required and limited to 1,000 characters; `size` defaults to 10
(1–100), `from` to 0 (0–10,000), and their sum must not exceed 10,000.
Filter arrays contain up to 100 values, OR within a field and AND across
fields; empty arrays are ignored. Only the five listed fields can be
filtered. Unknown JSON fields are rejected. Optional `ranking` fields override the configured defaults and, for semantic
and hybrid, have the same bounds as the environment settings. Keyword keeps
accepting positive integer ranking fields for compatibility; they do not
affect keyword scoring.
`phrase: true` requires a phrase match in title or content for keyword
retrieval and the keyword leg of hybrid; it does not constrain semantic ANN.
Keyword results sort by score descending then documentId ascending, with an
exact hit count. Pagination is not snapshot-consistent across concurrent index
updates.

Responses have `mode`, `cache` (`HIT`, `MISS`, or `BYPASS`), `tookMs`,
`total`, and hits with actual document IDs, versions, scores and indexed
metadata. Arbitrary metadata-key filtering is unavailable because the current
index mapping stores `metadata` with `enabled: false`. Chunk IDs are not
synthesized. Snippets and separate title/content
highlight fragments exist only when requested and available. OpenSearch
HTML-encodes snippets with fixed `<em>` tags;
other response strings and metadata are untrusted and must be escaped by
clients when rendered. Do not treat stored metadata as authorization.

`/explain` and keyword requests with `explain: true` use the same filtered alias search with
OpenSearch `explain=true`, not the direct explain API. `matchedQueries`
identifies the matching full-text or phrase clause. The score tree includes
numeric contributions and allowlisted component labels; raw descriptions are
never returned because they may contain indexed text, terms, or infrastructure
details. Trees are bounded to depth 8 and 256 descendants per hit, so deeply
nested trees can be truncated. There is no ANN or per-hit fusion trace.

Semantic search embeds the query via `POST /v1/embeddings/query`, validates
the model, revision, exact dimension, `normalized: true`, finite components,
and unit norm (squared norm tolerance 0.001), then searches the v2
`chunks.embedding` nested Lucene HNSW cosine field. User filters,
`deleted=false`, and root `embeddingModel`, `embeddingModelRevision`, and
`embeddingDimension` are included inside the ANN filter and reapplied to root
hits. Results are root documents, scored by their best chunk; no chunk IDs are
invented. Only the read-alias `_search` API is used, so its alias filter still
applies. OpenSearch 2.19 may apply alias filters after ANN candidate selection:
restrictive alias filters can therefore underfill results even when more
eligible documents exist. The service never bypasses the alias to fill them.

Hybrid requires both retrievers to succeed; embedding unavailability, invalid
vectors, or embedding timeout return a sanitized retryable 503 with no
keyword-only fallback. Hybrid obtains candidates from each retriever and
combines them by document ID using `sum(1/(rrfK + one-based rank))`, then
sorts by fused score descending and document ID ascending. The keyword leg
also requires matching embedding identity. Concurrent cross-leg document
version changes and duplicate document IDs within a candidate list fail
closed. `explain: true` includes top-level `ranking` values for semantic and
hybrid, and keyword explanation trees where available; semantic-only hits
have no highlighting or score tree. Hybrid snippets/highlights and keyword
explanations are available only for candidates also returned by keyword.

Semantic `total` is the number of returned ANN candidates before pagination;
hybrid `total` is the number of distinct documents in the candidate union. They
are **not corpus hit counts**. Semantic `from + size` must not exceed
`semanticCandidates`; for hybrid it must not exceed the sum of both candidate
limits. A page may be empty or underfilled within those bounds. ANN is
approximate, candidate sets are bounded and may differ between requests,
shards, alias filters, or index refreshes; deep pagination cannot recover
documents outside those candidate sets. There is no snapshot guarantee.

Cache keys hash a canonical effective request (including defaults, filters,
mode, page, ranking, boosts and explain/highlight/phrase), authenticated
subject and sorted authorities, model/revision/dimension, OpenSearch origin,
alias, and explicit generation. Only complete successful responses with at least
one hit are stored; empty result pages and errors are never cached. Entries have
a TTL; request IDs are not stored and each hit gets the current correlation
ID. Requests without an authenticated nonblank subject bypass cache. Redis
outages/timeouts bypass cache and execute live search; cached successful
responses can be served without contacting embedding or OpenSearch.

The service echoes a safe `X-Correlation-ID` (1–128 alphanumeric, period,
underscore or hyphen) or generates a UUID. Errors follow the contract's
`error` envelope without raw dependency messages. Invalid requests return
400, missing/invalid authentication 401, missing scope 403, dependency
failures/partial results 503 (retryable), and dependency timeouts 504. Shard failures,
incomplete totals, timeouts and early termination are not returned as
successful partial results. Retryable dependency errors include `Retry-After`;
clients should use bounded exponential backoff with jitter.

## Validation

From the repository root, using the reactor to build the test dependency:

```powershell
$env:JAVA_TOOL_OPTIONS = '-Dapi.version=1.44'
.\mvnw.cmd -B -ntp -pl 'services\search-service' -am test
```

The service integration tests start OpenSearch 2.19.1 and Redis 7.4.1 in
Testcontainers and are skipped when Docker is unavailable. They test a minimal mapping compatible with the
indexer, rather than provisioning the indexing service. Docker must have
enough memory and access to the image. Unit/controller tests do not require
Docker. Vector integration tests use a small two-dimensional v2-compatible
mapping, not the actual model; embedding HTTP behavior is tested with a stub.
No retrieval quality, production performance, or RAG claims are made here.
Phase 5 remains in progress overall: the planned retrieval-quality evaluation
and benchmark fixture have not been implemented. The end-to-end Testcontainers
pipeline in `tests/indexing-e2e` separately verifies authenticated ingestion,
real document/query embeddings, vector indexing, semantic/hybrid retrieval and
a Redis cache hit against the pinned model service.

## Controlled ranking comparison

`RetrievalComparisonTest` creates a fresh single-shard OpenSearch 2.19.1 index,
provisions the filtered `documents-read` alias and runs the actual service
client with explanations enabled. It indexes these five content-only documents
in both implementations: `a: alpha beta`, `b: alpha alpha beta`,
`c: alpha beta gamma delta`, `d: alpha gamma delta epsilon`, and
`e: gamma delta epsilon zeta`. The query is `alpha beta`; the fifth document
contributes to corpus statistics but does not match. The lowercase ASCII
tokens align the educational tokenizer with OpenSearch's standard analyzer.
Only content matches, so title boosting does not affect scores. BM25 uses
`k1=1.2`, `b=0.75`, matching OpenSearch defaults.

One local run yielded the following scores, in ranked order:

| Document | Library BM25 | OpenSearch BM25 | Library TF-IDF cosine |
|---|---:|---:|---:|
| a | 0.994141 | 0.994141 | 1.000000 |
| b | 0.975348 | 0.975349 | 0.944362 |
| c | 0.771017 | 0.771017 | 0.678659 |
| d | 0.268312 | 0.268312 | 0.265545 |

All three rankings agree on this fixture, including the top document. The test
asserts BM25 order agreement and checks the OpenSearch explanation tree for
content weight, term frequency, and inverse document frequency contributions,
not numerical equality between implementations. Tiny differences here reflect
floating-point implementation. More generally, Lucene's length norms,
analysis, scoring and query/field handling differ from the educational
library; TF-IDF uses cosine normalization and a different IDF formula.
Agreement on this small fixture is not a general equivalence or quality claim.

## Files in this implementation

- `pom.xml`, `README.md`, `src/main/resources/application.yml`.
- `src/main/java/com/retrieval/search/`: `SearchApplication.java`,
  `SearchController.java`, `SearchRequest.java`, `SearchResponse.java`,
  `OpenSearchClient.java`, `SearchProperties.java`, `SecurityConfiguration.java`,
  `ApiErrors.java`, `SemanticProperties.java`, `EmbeddingClient.java`,
  `SearchExecutor.java`, and `SearchCache.java`.
- `src/test/java/com/retrieval/search/`: `JwtValidationTest.java`,
  `OpenSearchClientTest.java`, `OpenSearchIntegrationTest.java`, and
  `SearchControllerTest.java`, `RetrievalComparisonTest.java`,
  `SemanticSearchTest.java`, and `RedisCacheIntegrationTest.java`.
