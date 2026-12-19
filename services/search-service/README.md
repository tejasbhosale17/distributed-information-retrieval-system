# Keyword search service

Standalone Java 21 / Spring Boot 3.5.7 Maven service. It searches the indexing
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
issuer must use HTTPS except for a loopback test identity provider. Both endpoints
require `search.read` in the OAuth `scope` or `scp` claim. The scope authorizes
access to all indexed documents: **there is no tenant or per-document access
control**. Secure the service's own inbound transport at the deployment edge.

| Variable | Default | Description |
|---|---|---|
| `OPENSEARCH_URL` | `http://localhost:9200` | Plain HTTP only on literal loopback/localhost; remote requires HTTPS. No URL path, userinfo, query, or fragment. |
| `OPENSEARCH_READ_ALIAS` | `documents-read` | Validated read alias; provision it using the indexing service. |
| `OPENSEARCH_USERNAME`, `OPENSEARCH_PASSWORD` | empty | Both required for remote; optional as a pair for loopback. HTTPS uses JVM trust configuration. |
| `OPENSEARCH_CONNECT_TIMEOUT`, `OPENSEARCH_REQUEST_TIMEOUT` | `3s`, `10s` | Positive Spring duration values. |
| `SEARCH_TITLE_BOOST`, `SEARCH_CONTENT_BOOST` | `3.0`, `1.0` | Positive finite field boosts. |

Never use an untrusted alias or configure the write alias here. The service
always adds a `deleted=false` filter, but relies on the indexer and deployment
to provision the correct read alias and enforce index access. HTTP redirects
are disabled.

## API

`POST /api/v1/search/keyword` and `POST /api/v1/search/explain` accept JSON:

```json
{
  "query": "distributed retrieval",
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
filtered. Unknown JSON fields are rejected. Optional contract `ranking`
fields (`rrfK`, `bm25Candidates`, `semanticCandidates`) are accepted but do
not affect keyword search. `phrase: true` requires a phrase match in title or
content. Results sort by score descending then documentId ascending, with an
exact hit count. Pagination is not snapshot-consistent across concurrent
index updates.

Responses have `mode: KEYWORD`, `cache: BYPASS` (there is no cache), `tookMs`,
`total`, and hits with actual document IDs, versions, scores and indexed
metadata. Arbitrary metadata-key filtering is unavailable because the current
index mapping stores `metadata` with `enabled: false`. Chunk IDs are not
synthesized. Snippets and separate title/content
highlight fragments exist only when requested and available. OpenSearch
HTML-encodes snippets with fixed `<em>` tags;
other response strings and metadata are untrusted and must be escaped by
clients when rendered. Do not treat stored metadata as authorization.

`/explain` and `explain: true` use the same filtered alias search with
OpenSearch `explain=true`, not the direct explain API. `matchedQueries`
identifies the matching full-text or phrase clause. The score tree includes
numeric contributions and allowlisted component labels; raw descriptions are
never returned because they may contain indexed text, terms, or infrastructure
details. Trees are bounded to depth 8 and 256 descendants per hit, so deeply
nested trees can be truncated. There is no ANN or fusion trace.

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

The integration test starts OpenSearch 2.19.1 in Testcontainers and is skipped
when Docker is unavailable. It tests a minimal mapping compatible with the
indexer, rather than provisioning the indexing service. Docker must have
enough memory and access to the image. Unit/controller tests do not require
Docker. No semantic, hybrid, RAG, caching, or production performance claims
are made by this phase.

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
  and `ApiErrors.java`.
- `src/test/java/com/retrieval/search/`: `JwtValidationTest.java`,
  `OpenSearchClientTest.java`, `OpenSearchIntegrationTest.java`, and
  `SearchControllerTest.java`, `RetrievalComparisonTest.java`.
