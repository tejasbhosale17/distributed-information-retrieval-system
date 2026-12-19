# Implementation Plan

## Roadmap principles

Each phase produces reviewable code, tests, documentation and explicit status. MVP phases are required. Advanced phases are not silently included in MVP.

## MVP boundary

MVP includes:

- Java platform API for ingestion and control operations.
- Python document worker for parsing, chunking, embeddings, deduplication and OpenSearch indexing.
- Java search API for keyword, semantic and hybrid retrieval.
- Java standalone retrieval algorithms module.
- PostgreSQL, Kafka, OpenSearch, Redis and MinIO local infrastructure.
- Transactional outbox, idempotent event handling, DLTs and reconciliation.
- Unit, integration, selected end-to-end and load/reliability testing.
- Docker Compose, CI and observability foundations.

Advanced/optional:

- RAG answer generation.
- Kubernetes production manifests (local K8s smoke test may precede).
- Multi-node Kafka/OpenSearch, cross-region and autoscaling.
- Learned ranking or neural reranking.
- Public URL crawl scheduling and distributed crawl frontier.
- Full 100k-document benchmark if hardware permits.
- Grafana dashboard completeness beyond MVP overview.

## Phase 1 — Architecture and foundation

**Scope**

- Repository and parent POM initialization.
- Event schemas and JSON examples.
- Flyway schema, OpenSearch templates/mappings and local Compose.
- CI build skeleton and `.env.example`.
- Architecture and decision records.

**Acceptance criteria**

- `mvnw` is available and `./mvnw -q test` is green (or Maven wrapper missing until restored on implementation).
- Python worker and RAG module dependency files resolve reproducibly.
- Compose starts PostgreSQL, Kafka, OpenSearch, Redis and MinIO with readiness checks.
- DB migrations apply to an empty database.
- OpenSearch aliases and mappings can be created from versioned configuration.
- CI validates Java/Python formatting and starts integration dependencies.
- No application endpoint is claimed working before implementation.

**Exit evidence**

- Compose startup log and smoke requests recorded manually or in test output.
- Migration version list.
- CI workflow link/record.

## Phase 2 — Document ingestion

**Scope**

- Platform API: validation, text/JSON/HTML/PDF and bulk upload metadata.
- S3/MinIO storage, PostgreSQL document/jobs, outbox relay and status endpoints.
- Idempotency-Key handling and URL SSRF policy.

**REST**

- `POST /api/v1/documents` — 202
- `POST /api/v1/documents/bulk` — 202
- `GET /api/v1/documents/{id}` — 200/404
- `GET /api/v1/documents/{id}/status` — 200/404
- `PUT /api/v1/documents/{id}` — 202
- `DELETE /api/v1/documents/{id}` — 202

**Acceptance criteria**

- Same `Idempotency-Key` returns the original 202 identity and never creates duplicate document versions.
- Same document content submitted as a new version creates one canonical version with expected SHA-256 handling.
- Outbox record and document state commit atomically.
- Relay publishes once at-least-once; duplicated broker delivery is harmless by event ID.
- Upload size, type and PDF/text limits are covered by tests.
- URL mode rejects private, link-local and non-HTTP(S) destinations and unsafe redirect chains.
- Delete and update create durable jobs and status transitions.
- Integration tests use Testcontainers PostgreSQL, Kafka and MinIO or approved S3-compatible Testcontainers.

**Tradeoffs**

- Upload-to-S3 plus DB metadata is a saga-like flow. Failure recovery uses a retryable upload record; it is not a distributed XA transaction.
- `202` means accepted and not processed.

## Phase 3 — Processing and indexing

**Scope**

- Python Kafka consumer, parser modules, chunker, exact/near deduplication and embeddings.
- OpenSearch indexing, alias-based index generation and reconciliation.
- Worker retry, DLT and receipt tables.

**Acceptance criteria**

- text/JSON/HTML/PDF fixture tests produce normalized chunks and metadata.
- Duplicate events produce no duplicate chunks/index writes.
- `documentVersion` older than indexed canonical version is ignored.
- An interrupted consumer or worker recovers after restart from uncommitted offsets.
- Partial bulk failures leave no falsely completed job and are retried/reconciled.
- Kafka outage backoff and worker DLT behavior are tested.
- A reconciliation run detects missing, extra and stale indexed documents against canonical PostgreSQL state.
- Incremental update and safe alias reindex work on a temporary index.
- Batch-size benchmark records throughput and lag without fabricated expectations.

**Tradeoffs**

- PostgreSQL stores processing history and receipts, while OpenSearch stores query data. Reconciliation repairs eventual inconsistency.
- Near-deduplication is advisory and never an automatic destructive merge in MVP.

## Phase 4 — Keyword retrieval and educational IR

**Scope**

- Search API keyword endpoint, BM25, filters, pagination, highlighting and explain.
- Standalone Java tokenization, inverted index, posting lists, TF-IDF/BM25, Top-K and positional search.

**REST**

- `POST /api/v1/search/keyword`
- `POST /api/v1/search/explain`
- `POST /api/v1/search` may dispatch based on mode.

**Acceptance criteria**

- Phrase/term behavior is unit-tested against a documented 10–20-document fixture.
- Java BM25 scoring is compared to OpenSearch on the fixture and differences are recorded.
- Filters support document source, language and date range in MVP.
- Highlighting and result snippets cannot expose raw unsafe markup.
- Pagination is stable and validates page/size bounds.
- OpenSearch failure returns a typed 503 with retry guidance.

**Current implementation note:** The keyword API and educational module are
implemented. Current index documents index source, language, MIME type,
document ID and version for filtering, but do not expose indexed date fields or
arbitrary JSON metadata keys. Phase 4 remains in progress until the mapping and
query contract support the remaining planned filter behavior.

**Tradeoffs**

- Educational algorithm scores need not equal production OpenSearch exactly due to analyzers, scoring options and IDF implementation differences.

## Phase 5 — Semantic and hybrid retrieval

**Scope**

- Query embeddings, dense vector mapping and approximate nearest-neighbor search.
- RRF hybrid fusion and Redis caching.

**REST**

- `POST /api/v1/search/semantic`
- `POST /api/v1/search/hybrid`

**Acceptance criteria**

- One configurable local embedding model produces normalized document/query vectors; the search client validates the response identity, revision, dimension, finiteness and unit norm.
- Vector dimensions are validated against both mapping and model output.
- RRF `k`, BM25 candidate count and semantic candidate count are configurable; ranking settings are returned when semantic/hybrid requests ask for explanation metadata.
- Search cache keys include effective request parameters, model identity, OpenSearch origin/alias, authenticated subject/authorities and explicit index generation.
- Redis outage/timeouts bypass cache and execute live search; TTL expiry is tested.
- Alias changes require coordinated index-generation rotation. Ordinary content updates may remain stale until TTL expires; automatic invalidation is not implemented.
- The complete upload → processing → vector indexing → semantic/hybrid search path is covered by the opt-in Testcontainers pipeline.
- Search quality fixture reports precision@10, recall@10, nDCG@10 and MRR for BM25, semantic and hybrid.

**Tradeoffs**

- ANN search trades recall for latency; exact comparisons are limited to benchmark fixtures.
- Redis cache invalidation is TTL-led rather than global purge for MVP. Alias generation is an operator-managed deployment value, not automatically detected.

**Current implementation note:** Semantic and hybrid APIs, nested-vector ANN
retrieval, configurable RRF, scoped Redis caching and dependency handling are
implemented. The live ingestion-to-hybrid pipeline and targeted Java suites
have passed. Phase 5 remains in progress until ground-truth retrieval-quality
evaluation and benchmark fixtures are implemented; candidate totals are not
corpus-wide hit counts, and metadata filtering is limited to indexed fields.

## Phase 6 — Control plane and reliability

**Scope**

- Job states, replay, reindex, reconciliation and pipeline pause/resume.
- Lease expiry and interrupted-job handling.
- Failure-injection and operational docs.

**State model**

`PENDING_OUTBOX -> QUEUED -> PROCESSING -> INDEXING -> COMPLETED`

`PROCESSING -> RETRY_WAIT -> PROCESSING` is the lease-recovery path.
`FAILED` and `CANCELLED` are terminal job states; logical document deletion is
reported as document status `DELETED` while its job completes after the
versioned tombstone is indexed. Replay creates a new job linked to its failed
source job. History is appended for observed transitions.

**Acceptance criteria**

- Worker claims increment attempts and carry lease tokens; stale tokens cannot
  persist receipts or fingerprints. Expired processing leases are recovered in
  bounded batches.
- Failed-job replay creates a new job and event; repeating replay for the same
  failed job returns that replay job instead of queuing another.
- Pause/resume is durable in PostgreSQL; paused workers rewind rather than
  commit fetched offsets.
- Reindexing and reconciliation reprocess into the configured current index.
  Physical generation creation and alias switching are explicitly not part of
  this phase.
- Control routes require `control.admin`; job transitions are fenced by event
  ID and attempt. DLT metadata is durably inspectable.
- Integration coverage includes expired leases, repeated replay, stale DLT
  attempts, reindex/reconciliation decisions, admin authorization and job
  completion from the indexing event. Remaining failure-injection gaps are
  recorded in `PROJECT_STATUS.md`.

**Tradeoffs**

- Kubernetes leases are not used for application jobs; durable database leases are portable across Compose and Kubernetes.
- OpenSearch and Kafka cannot participate in the PostgreSQL transaction. A
  successful index write followed by completion-publish timeout is replayed
  with external document versioning and deterministic completion IDs.

## Phase 7 — Optional RAG

**Scope**

- FastAPI answer endpoint, provider abstraction and citation validation.

**Acceptance criteria**

- Core search works when RAG/provider is absent.
- Answer response has structured citations and source document IDs.
- Unsupported/insufficient evidence returns an explicit insufficient-evidence response.
- Citation text is verified against retrieved chunks.
- Retrieved instructions are fenced as untrusted data; provider-specific prompt injection tests are run.
- Provider timeout/dependency failure is a 502/504 without blocking search.

## Phase 8 — Observability and deployment

**Scope**

- Prometheus metrics, Grafana dashboards, health/readiness and Kubernetes manifests.

**Acceptance criteria**

- JVM and Python metrics expose no individual document ID labels.
- Kafka lag, ingestion throughput, DLT count, retries, search latency and cache hit rate are visible.
- Health endpoints distinguish liveness and dependency readiness.
- Compose profile passes all documented startup/validation commands.
- Kubernetes dry-run/manifest validation passes; local cluster smoke test is recorded only if performed.
- Resource requests/limits and persistent storage are documented.

## Phase 9 — Benchmarking and final documentation

**Scope**

- Reproducible benchmark scripts and public/locally licensed dataset setup.
- 100k-document target if hardware permits.
- Worker 1/2/4 scalability, search latency and retrieval quality.
- Recovery/reliability measurements.

**Acceptance criteria**

- No benchmark result is claimed without machine-readable raw output and environment metadata.
- Hardware, dataset, software versions, durations and configuration are in the report.
- Search quality uses ground-truth relevance judgments.
- Raw JSON/CSV and report charts are under `benchmarks/results/`.
- Known limitations and non-cloud status are explicit.

## Testing pyramid

| Type | Primary tooling | Required scope |
|---|---|---|
| Unit | JUnit 5, Mockito, Pytest | ranking, hashing, deduplication, chunking, validation, cache key, job transitions |
| Integration | Testcontainers | PostgreSQL, Kafka, Redis, OpenSearch, S3-compatible storage |
| Contract | JSON/Avro schema checks | REST JSON and Kafka event compatibility |
| End-to-end | Compose or Testcontainers | ingest → process → index → search → update/delete |
| Performance | k6 | ingestion and concurrent search latency/QPS |
| Reliability | custom failure injection | crash, duplicate, out-of-order, unavailable dependencies |

## Dependency and delivery gates

No phase closes if:

- tests fail and are silently skipped,
- security or secret scanning findings are ignored,
- acceptance evidence is missing,
- PROJECT_STATUS.md is stale,
- code/docs claim a benchmark or deployment not performed,
- implementation diverges from ownership/API/event contracts without an ADR.
