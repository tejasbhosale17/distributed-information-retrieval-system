# Project Status

Last updated: 2026-12-19

## Current phase

The Java ingestion service and local infrastructure foundation are implemented.
The Python document-processing worker and Java indexing service are implemented.
Phase 2 remains **in progress** because URL ingestion and distributed rate
limiting are outstanding. Phase 3 remains **in progress**: ingestion job state
is not updated by downstream consumers, and replay and reconciliation remain
unimplemented.

## Phase status

| Phase | Status | Notes |
|---|---|---|
| 1. Architecture and foundation | Complete | Dev stack health and OpenSearch initialization previously verified |
| 2. Document ingestion | In progress | Requested ingestion scope implemented and tested; planned URL ingestion and distributed rate limiting remain unimplemented |
| 3. Processing and indexing | In progress | Processing and version-safe indexing implemented; downstream job state and reconciliation remain outstanding |
| 4. Keyword retrieval | In progress | Keyword API and educational algorithms implemented and verified; date-range and arbitrary JSON metadata filters are not supported by the current index mapping |
| 5. Semantic and hybrid retrieval | Not started | No embeddings or hybrid search |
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
- Flyway V2 adds durable worker receipts and fingerprints. The Java service
  must start and apply migrations before the worker can persist processing
  state.
- The worker persists bounded processed artifacts containing document metadata
  and chunk text in S3, and publishes their keys in completion events. Deletes
  produce completion events without artifacts. It does not create embeddings
  or update Java ingestion job statuses.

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

## Validation results

- Root Java reactor `.\mvnw.cmd -B -ntp package` passed: educational IR **9**,
  platform API **18**, indexing service **18 passed / 4 skipped**, and search
  service **11**; 56 passed, 0 failed, 4 skipped across 60 reported tests.
  Search integration and controlled-comparison tests ran against OpenSearch
  2.19.1. The Testcontainers Docker compatibility override was
  `JAVA_TOOL_OPTIONS=-Dapi.version=1.44`; MinIO used the cached image digest
  recorded below.
- The opt-in end-to-end profile `.\mvnw.cmd -Pindexing-e2e -pl
  tests/indexing-e2e -am -Dtest=IndexingPipelineTest
  -Dsurefire.failIfNoSpecifiedTests=false clean package` passed: **1 test, 0 failures,
  0 skipped**. It uploaded a document through the authenticated platform API,
  processed and indexed it through Kafka and the real Python worker, then
  searched through the Java search API. It covered phrase-independent keyword
  search, source filtering, highlighting, explanations, update, stale replay
  and deletion.
- Current Java reactor `.\mvnw.cmd -B -ntp package` passed: platform API
  **18 passed**, indexing service **18 passed and 4 skipped**. The four skipped
  tests are alternatives requiring externally supplied disposable endpoints;
  the corresponding Kafka and OpenSearch Testcontainers tests ran and passed.
  The run used `JAVA_TOOL_OPTIONS=-Dapi.version=1.44` and the cached MinIO
  image digest below.
- Current Python worker unit suite:
  `workers\document-processing\.venv\Scripts\python.exe -m pytest workers\document-processing\tests\unit -q`
  passed **30 tests**.
- `mvnw.cmd -B -ntp package` passed with **18 tests**, 0 failures, 0 errors
  and 0 skipped in the previous ingestion phase: 5 service unit tests, 4 web/security tests and 9
  Testcontainers integration tests.
- The integration tests exercised PostgreSQL 16.6, Kafka Confluent 7.8.0 and
  the locally cached MinIO image
  `minio/minio@sha256:14cea493d9a34af32f524e538b8346cf79f3321eff8e708c1e2960462bd8936e`.
  The run used `JAVA_TOOL_OPTIONS=-Dapi.version=1.44` and
  `TEST_MINIO_IMAGE` set to that digest.
- Tests covered sequential and concurrent idempotent requests, conflicting
  keys, multipart upload, version preconditions, bulk rollback on storage
  failure, Kafka publication, failed-send retry and deferred-version ordering.
- Python worker tests passed: **17 passed, 1 skipped** using
  `workers/document-processing/.venv/Scripts/python.exe -m pytest -q`. The
  integration test was skipped because `KAFKA_BOOTSTRAP_SERVERS`,
  `PLATFORM_API_URL` and `PLATFORM_API_TOKEN` were not configured.
- Development and benchmark Compose configurations both passed
  `docker compose ... config --quiet` during the previous phase. At that time
  the dev stack was running: PostgreSQL,
  Kafka, MinIO, Redis and OpenSearch report healthy; the worker joined
  `document-worker-v1`. Kafka topics were created, the MinIO bucket initializer
  exited 0, and OpenSearch's template, initial index and read/write aliases
  were verified. OpenSearch reports yellow health as expected for this
  single-node setup.
- OpenSearch 2.19.1 rejected the Elasticsearch-only `flattened` mapping type.
  The metadata mapping now uses OpenSearch's `flat_object`; the initializer
  exits 0 and the installed template reports that type.
- The isolated end-to-end test exercises authenticated Java upload, Kafka,
  Python processing, OpenSearch keyword search, shortened update, stale-event
  replay and deletion with real dependencies. See `tests/indexing-e2e/README.md`
  for the environment and command. It does not cover crashes or concurrent
  writers.
- The Compose MinIO image uses the locally verified
  `minio/minio@sha256:14cea493d9a34af32f524e538b8346cf79f3321eff8e708c1e2960462bd8936e`
  digest (`RELEASE.2025-09-07T16-13-09Z`). Registry availability was not
  verified. The `up --wait` invocation returned 1 even though the one-shot
  initializers exited 0 and all long-running containers were healthy; status
  and connectivity were checked separately.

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
  out-of-version-order records. Future consumers must deduplicate and enforce
  document versions. The single-event relay retries indefinitely with bounded
  backoff; outbox age needs operational monitoring.
- The worker does not update Java job status. Deletion hides search records
  using a retained tombstone; it does not remove stored objects. Semantic and
  hybrid search, operator replay and reconciliation remain unimplemented. Historical
  completion events without artifact keys need reprocessing.
- The local Compose initializer provisions the old flat-chunk index, which is
  incompatible with the new indexer. Use a fresh index and alias names or an
  explicit controlled migration; never silently repoint existing aliases.
  Alias filters do not protect direct OpenSearch GET-by-ID calls.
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
- Known failed bulk items are retried individually. A request-level failure or
  malformed bulk response with unknown item outcomes retries the whole poll and
  can dead-letter the entire poll after exhaustion; operators must review and
  replay its DLT records.
- The worker's document-byte limit also bounds serialized processed artifacts,
  so chunk overlap or JSON expansion may reject an otherwise valid raw file.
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
