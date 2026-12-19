# Project Status

Last updated: 2026-12-20

## Current phase

The Java ingestion service, local infrastructure foundation, document
processing, local multilingual embedding service, and Java vector index mapping
are implemented. Phase 2 remains **in progress** because URL ingestion and
distributed rate limiting are outstanding. Phase 3 remains **in progress**:
job status updates, controlled v1-to-v2 alias migration, replay and
reconciliation remain unimplemented. Phases 4 and 5 have working keyword,
semantic and hybrid retrieval, including a verified live ingestion-to-search
pipeline. Phase 5 remains **in progress** pending retrieval-quality evaluation
and benchmark fixtures.

## Phase status

| Phase | Status | Notes |
|---|---|---|
| 1. Architecture and foundation | Complete | Compose dev and benchmark profiles validate |
| 2. Document ingestion | In progress | Requested ingestion scope implemented and tested; planned URL ingestion and distributed rate limiting remain unimplemented |
| 3. Processing and indexing | In progress | Local embeddings and vector-aware v2 indexing implemented; migration, downstream job state and reconciliation remain outstanding |
| 4. Keyword retrieval | In progress | Keyword API and educational algorithms implemented and verified; date-range and arbitrary JSON metadata filters are not supported by the current index mapping |
| 5. Semantic and hybrid retrieval | In progress | Semantic/hybrid APIs, RRF, scoped Redis cache and end-to-end pipeline verified; ground-truth quality evaluation remains outstanding |
| 6. Control plane and reliability | Not started | No replay, reconciliation or control API |
| 7. Optional RAG | Not started | Optional extension |
| 8. Observability and deployment | Not started | No application dashboards or Kubernetes deployment |
| 9. Benchmarking | Not started | No performance or quality results claimed |

## Implemented ingestion capabilities

- Java 21 Spring Boot platform module and Maven 3.9.9 wrapper.
- JSON and multipart create/update, atomic JSON bulk create, metadata/status
  reads and versioned logical delete; mutations return 202 after database
  commit.
- Request validation, SHA-256, immutable versions and raw S3-compatible
  storage. URL inputs are rejected rather than fetched.
- Flyway PostgreSQL migrations, durable jobs and history, subject-scoped
  idempotency, transactional outbox and Kafka publication with retries.
- OAuth2 JWT issuer/audience verification, read/write scopes, structured errors
  and correlation IDs. Authorization is single-tenant.
- Recovery boundaries and local run instructions in
  `docs/infrastructure/ingestion-service.md`.

## Implemented document processing

- Python Kafka worker consumes `document.ingestion.requested.v1` in consumer
  group `document-worker-v1`, retrieves raw objects from MinIO/S3 and validates
  their SHA-256 before extraction.
- Text, JSON, HTML and PDF extraction; normalization, tokenization, language
  identification, overlapping chunks, exact duplicate detection and
  persistent SimHash near-duplicate detection.
- Processing preserves document versions and the existing Java event
  contracts. Retries are bounded; poison messages go to the processing DLT.
  Offsets are committed only after output publication and receipt persistence;
  delivery is at least once.
- UPSERT chunks use the CPU embedding service with pinned model
  `sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2`, revision
  `e8f8c211226b894fcb81acc59f3b34ba3efd5f42`, and normalized 384-D vectors.
  Query embedding is available through the same HTTP service. There is no
  paid inference dependency.
- The completion event contains model ID, immutable revision and dimension;
  the referenced S3 artifact contains each chunk vector. The Kafka event does
  not carry chunk text or vectors.
- Flyway V2 adds durable worker receipts and fingerprints. The Java service
  must start and apply migrations before the worker can persist processing
  state.
- The worker persists bounded processed artifacts containing document metadata,
  chunk text and embeddings in S3, and publishes their keys in completion
  events. Deletes produce completion events without artifacts. It does not
  update Java ingestion job statuses.

## Implemented indexing

- The Java indexer consumes processing completions and writes BM25-searchable
  root documents with nested chunks through the OpenSearch bulk API. A single
  atomic replacement removes obsolete chunks.
- Strict external document versions prevent older or equal-version updates
  overwriting newer ones; the first successful write for a version wins.
  Deletes produce persistent versioned tombstones filtered by the read alias.
  Delivery is at least once; retry and confirmed dead-letter publication are
  required before offsets advance.
- Existing incompatible aliases are not automatically repointed. See
  `services/indexing-service/README.md` and ADR 0005 for configuration,
  migration constraints, duplicate-event assumptions and recovery.
- The Java indexer mapping is now `atomic-document-v2`, with a configurable
  dimension on each nested `chunks.embedding` vector and root model identity.
  The existing named OpenSearch volume still has aliases on the old
  `documents-v1-000001` index; fresh generation creation does not change those
  aliases. An explicit reprocess/validate/atomic-switch migration is required.

## Implemented keyword search and educational IR

- The Spring Boot `search-service` exposes authenticated keyword and explain
  endpoints. It performs BM25 full-text or phrase queries against the
  `documents-read` alias, filters tombstones and supported indexed metadata
  (`source`, `language`, `mimeType`, document ID and version), and provides
  bounded pagination, highlighting, stable score/ID ordering and structured
  sanitized explanation trees.
- Search results include document ID/version, title, source, metadata, BM25
  score, optional highlights and optional score details. Query boosts and
  dependency timeouts are configurable. JWT issuer, audience and `search.read`
  scope are required.
- `libraries/retrieval-algorithms` is a standalone in-memory Java module with
  Unicode tokenization, immutable postings/positions, TF-IDF cosine, BM25,
  priority-queue Top-K and exact positional phrase matching. Formulas,
  analyzer limits and a controlled OpenSearch comparison are in the module
  and search-service READMEs.
- The fixture comparison used five documents; educational BM25, TF-IDF and
  OpenSearch agreed on the four matching document order for the tested query.
  This small fixture is not a general ranking-equivalence or quality result.

## Implemented semantic and hybrid retrieval

- The authenticated search API exposes `KEYWORD`, `SEMANTIC`, and `HYBRID`
  modes, plus dedicated routes. Semantic queries call the pinned local
  embedding service and validate model/revision, dimension, finite vector
  values and normalization before nested 384-D cosine ANN retrieval.
- Hybrid runs bounded BM25 and ANN candidate retrieval and fuses document
  ranks with configurable Reciprocal Rank Fusion. Both legs must succeed;
  dependency failures are sanitized and retryable, and hybrid does not
  silently degrade to keyword-only.
- Redis caching is opt-in and fail-open. Keys include effective parameters,
  model identity, OpenSearch origin/alias, explicit index generation, and
  authenticated subject/authorities. Only successful non-empty results are
  cached. TTL bounds ordinary update/delete staleness; alias changes require
  coordinated operator-managed generation rotation.
- Semantic and hybrid totals are candidate counts, not exact corpus-wide
  counts. Candidate limits and alias filters can underfill pages. Filters
  cover indexed fields only; per-document/tenant authorization is not
  implemented.

## Validation results

- Root Maven reactor `.\mvnw.cmd -B -ntp package`: **73 tests, 0 failures,
  4 skipped** across retrieval algorithms, platform API, indexing and search.
  The skipped cases are optional indexing tests; all executed tests passed.
- Live `indexing-e2e` Testcontainers pipeline: **1 test passed, 0 skipped**.
  It uploaded through the authenticated platform API, processed and indexed
  real model vectors, verified keyword/semantic/hybrid retrieval and source
  filtering, observed a Redis hybrid cache hit, then updated/deleted the
  document and replayed a stale event without restoring obsolete search hits.
  The test also verified both dead-letter topics remained empty.
- Search-service coverage in the root reactor: **24 tests, 0 failures,
  0 skipped**, including Redis integration, vector validation, embedding
  timeout/failure handling, RRF and OpenSearch ANN integration.
- Current document-worker suite: **35 passed, 1 skipped**. The skip is the
  authenticated Java-ingestion integration test, which requires an API URL and
  JWT not configured for this run.
- Embedding API/configuration Pytest suite: **5 passed**. The pinned-model CPU
  smoke test: **1 passed**; it generated and validated two real 384-D
  multilingual vectors.
- Live embedding HTTP probes returned model
  `sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2`, revision
  `e8f8c211226b894fcb81acc59f3b34ba3efd5f42`, dimension 384 and CPU device.
  Query and document vectors had L2 norm 1. A warm batch of 16 short texts took
  84 ms (about 190 texts/s); the first measured single query took 381 ms.
  Peak process RSS was 812,796 kB, with about 600 MiB current Docker memory
  under the 2 GiB dev limit. This one-batch observation is not a sustained
  benchmark.
- The Java indexer suite passed with **22 tests, 0 failures and 4 skipped**
  in the root reactor. A separate Java integration test against the running OpenSearch 2.19.1
  passed (**1 test, 0 skipped**) using an isolated temporary index; it verified
  atomic version/tombstone behavior and the 384-D nested vector mapping. The
  test removed its temporary index.
- Dev and benchmark Compose profiles passed `config --quiet`; the embedding
  image built successfully. The embedding service and OpenSearch were started
  for live tests and both reported healthy, then stopped after validation.
  `opensearch-init` exited 0 and installed the v2 template/index. The existing
  persistent aliases still point to `documents-v1-000001`; no alias was
  changed. Kafka, PostgreSQL, MinIO, Redis and the document worker were not
  running during this embedding validation.
- The live semantic/hybrid pipeline uses a Testcontainers Redis and
  Testcontainers PostgreSQL/Kafka/MinIO/OpenSearch, plus the real pinned-model
  embedding service on host port 18081. The test-specific JWT decoder provides
  authenticated test identities; it is not production authentication evidence.
- Earlier ingestion validation passed 18 Java tests including Testcontainers
  PostgreSQL/Kafka/MinIO integration. The opt-in `IndexingPipelineTest` passed
  one complete authenticated keyword-ingestion pipeline before the vector
  extension. Its existing evidence remains recorded, but does not validate
  vector-search behavior.
- `docker compose up --wait` can return 1 after successful one-shot
  initializers exit; verify their exit code and long-running container health
  separately. The local MinIO image is pinned to
  `minio/minio@sha256:14cea493d9a34af32f524e538b8346cf79f3321eff8e708c1e2960462bd8936e`;
  registry pull availability was not established.
- The model has approximately 0.1B parameters; FP32 weights alone are roughly
  400 MB. Runtime RSS observed here was about 794 MiB peak. Model sequence
  length is 128 tokens, so longer chunks are truncated for embedding. This
  multilingual baseline has not been quality-benchmarked.

## Limitations and recovery

- URL fetching and distributed rate limiting are not implemented. Enforce
  request body and rate limits at a trusted ingress; the JSON body is parsed
  before application content-size validation.
- `continueOnError: true` is not supported. Bulk ingestion is atomic in
  PostgreSQL but a failed bulk may leave unreferenced objects.
- S3 and PostgreSQL are not atomic together. A failed or ambiguous upload or
  database commit can leave an orphan object; inventory comparison and cautious
  operator cleanup are required. No automated orphan sweeper exists.
- Kafka delivery is at least once. A send timeout can lead to duplicates and
  out-of-version-order records. Worker and indexer deduplicate and enforce
  document versions. The single-event relay retries indefinitely with bounded
  backoff; outbox age needs operational monitoring.
- The worker does not update Java job status. Deletion hides search records
  using a retained tombstone; it does not remove stored objects. Operator
  replay and reconciliation remain unimplemented. Historical completion
  events without artifact keys need reprocessing.
- New Compose deployments provision the `atomic-document-v2` index. Existing
  persistent volumes may still have the older `documents-v1-000001` index and
  aliases. The v2 index can be created beside it, but a controlled reprocess,
  validation and atomic alias switch are still required; never silently
  repoint existing aliases. Alias filters do not protect direct OpenSearch
  GET-by-ID calls.
- Non-loopback OpenSearch connections require HTTPS and credentials, so the
  existing insecure Compose endpoint needs a secure proxy or a separate
  loopback-accessible local setup. Arbitrary metadata is stored but not indexed
  for search filtering. Same-version conflicting events are first-write-wins;
  changed processing output requires a new version or index generation.
- Keyword filtering covers only indexed fields (`source`, `language`,
  `mimeType`, document ID and version). Arbitrary metadata keys and date-range
  filtering are unavailable until the document mapping indexes appropriate
  typed fields. Pagination uses from/size and is not snapshot-consistent across
  concurrent index updates. Results are single-tenant; `search.read` does not
  provide per-document authorization.
- Semantic retrieval is approximate and candidate-limited. Semantic totals
  count ANN candidates and hybrid totals count the candidate union, not the
  corpus. Alias filters may underfill ANN candidate sets. Hybrid requires both
  retrieval legs; embedding or OpenSearch failure returns a retryable error
  rather than silently dropping a leg.
- Known failed bulk items are retried individually. A request-level failure or
  malformed bulk response with unknown item outcomes retries the whole poll and
  can dead-letter the entire poll after exhaustion; operators must review and
  replay its DLT records.
- The worker's document-byte limit also bounds serialized processed artifacts,
  so chunk overlap or JSON expansion may reject an otherwise valid raw file.
- Embeddings use a 128-token maximum model sequence length; longer chunks are
  truncated for vector generation. Retrieval-quality evaluation and search
  performance benchmarks remain outstanding.
- Search caching is disabled unless both Redis URI and explicit index
  generation are configured. Redis failure bypasses cache. Updates and deletes
  may remain stale until TTL expires; alias switches require coordinated
  generation rotation. There is no automatic alias detection or immediate
  document-level cache invalidation.
- Idempotency records have no automatic expiry. JWT scopes grant access to all
  documents in this single-tenant deployment. Content extraction, malware
  scanning and production infrastructure hardening are not implemented.
- Maven CLI is not on PATH; use the wrapper. Local Kafka is single-broker and
  OpenSearch is single-node, not a production or high-availability deployment.

## Files created or modified for ingestion

- `pom.xml`, `mvnw`, `mvnw.cmd`, `.mvn/wrapper/maven-wrapper.properties`.
- `services/platform-api/pom.xml`, `src/main/resources/application.yml`,
  `src/main/resources/db/migration/V1__ingestion.sql`.
- `services/platform-api/src/main/java/com/retrieval/platform/PlatformApplication.java`.
- `services/platform-api/src/main/java/com/retrieval/platform/ingestion/`:
  `ApiErrorHandler.java`, `ApiException.java`, `BulkRequest.java`,
  `CorrelationFilter.java`, `DocumentController.java`, `DocumentRequest.java`,
  `InfrastructureConfiguration.java`, `IngestionService.java`,
  `ObjectStorage.java`, `S3ObjectStorage.java`.
- `services/platform-api/src/main/java/com/retrieval/platform/outbox/OutboxRelay.java`.
- `services/platform-api/src/test/java/com/retrieval/platform/ingestion/`:
  `DocumentControllerTest.java`, `IngestionIntegrationTest.java`,
  `IngestionServiceTest.java`.
- `workers/document-processing/` contains the Python worker, Dockerfile,
  Pytest unit/integration tests and its V2 migration under
  `services/platform-api/src/main/resources/db/migration/`.
- `.env.example`, `ARCHITECTURE.md`, `PROJECT_STATUS.md`,
  `docs/architecture/api-contracts.md`, `docs/architecture/database-schema.md`,
  `docs/architecture/kafka-topics.md`,
  `docs/infrastructure/local-development.md` and
  `docs/infrastructure/ingestion-service.md`.

See `docs/infrastructure/ingestion-service.md` for configuration, example
requests, validation commands and operator recovery procedures.

## Files created or modified for indexing

- `pom.xml`; `services/indexing-service/` (service, configuration, README and
  JUnit/Testcontainers tests); `tests/indexing-e2e/` (pipeline test and README).
- `workers/document-processing/src/document_worker/`: `events.py`,
  `pipeline.py`, `processing.py`, `storage.py`, `store.py`; unit tests in
  `workers/document-processing/tests/unit/`.
- `ARCHITECTURE.md`, `PROJECT_STATUS.md`, `docs/architecture/kafka-topics.md`,
  `docs/architecture/mermaid.md`, `docs/architecture/opensearch-index.md`,
  `docs/decisions/0001-mvp-service-boundaries.md`,
  `docs/decisions/0005-atomic-document-indexing.md`,
  `docs/infrastructure/document-worker.md` and
  `docs/infrastructure/ingestion-service.md`.

## Files created or modified for embeddings

- `services/embedding-service/` contains the CPU-only FastAPI service, pinned
  model/runtime configuration, Dockerfile, README and Pytest API/configuration
  plus opt-in actual-model tests.
- `workers/document-processing/src/document_worker/embeddings.py` and the
  processing event/artifact pipeline now batch and validate model vectors.
- `services/indexing-service/` validates vectors and provisions
  `atomic-document-v2`; `infrastructure/docker/opensearch/index-template.json`
  and `compose.yaml` provision matching local mappings and model cache.
- `.env.example`, `compose.benchmark.yaml`,
  `docs/decisions/0006-local-multilingual-embeddings.md`,
  `docs/architecture/kafka-topics.md`,
  `docs/architecture/opensearch-index.md`, `ARCHITECTURE.md`,
  `docs/infrastructure/document-worker.md`,
  `docs/infrastructure/local-development.md` and `PROJECT_STATUS.md`.

## Files created or modified for keyword search

- `pom.xml`, `libraries/retrieval-algorithms/`, and
  `services/search-service/` (Maven modules, algorithms, REST API, security,
  configuration, tests and usage/scoring documentation).
- `tests/indexing-e2e/pom.xml` and
  `tests/indexing-e2e/src/test/java/com/retrieval/e2e/IndexingPipelineTest.java`
  plus `tests/indexing-e2e/README.md` now exercise and document the Java search
  API after ingestion and indexing.
- `ARCHITECTURE.md`, `IMPLEMENTATION_PLAN.md`, `docs/architecture/api-contracts.md`,
  `docs/architecture/opensearch-index.md`, and `PROJECT_STATUS.md`.

## Files created or modified for semantic and hybrid search

- `services/search-service/`: semantic embedding client and validation,
  nested ANN queries, candidate execution, RRF fusion, Redis caching,
  configuration, tests and API documentation.
- `tests/indexing-e2e/`: authenticated live semantic/hybrid retrieval and Redis
  cache-hit assertions; explicit search/indexer test configuration.
- `ARCHITECTURE.md`, `IMPLEMENTATION_PLAN.md`, `PROJECT_STATUS.md`,
  `docs/architecture/api-contracts.md` and `docs/architecture/opensearch-index.md`.
