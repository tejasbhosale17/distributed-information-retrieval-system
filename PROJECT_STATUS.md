# Project Status

Last updated: 2026-12-18

## Current phase

The Java ingestion service and local infrastructure foundation are implemented.
The Python document-processing worker is implemented and unit-tested, and the
local Compose services are running. Phase 2 remains **in progress** because URL
ingestion and distributed rate limiting are outstanding. Phase 3 remains
**in progress**: processing is implemented, but indexing and the live
Java-ingestion-to-processed-event path are not yet verified.

## Phase status

| Phase | Status | Notes |
|---|---|---|
| 1. Architecture and foundation | Complete | Dev stack started; service health and OpenSearch initialization verified |
| 2. Document ingestion | In progress | Requested ingestion scope implemented and tested; planned URL ingestion and distributed rate limiting remain unimplemented |
| 3. Processing and indexing | In progress | Python worker and processing pipeline implemented; OpenSearch document/chunk indexing remains unimplemented |
| 4. Keyword retrieval | Not started | No search implementation |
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
- The worker does not create embeddings, persist chunk text, index into
  OpenSearch, or update Java job statuses. Delete events go to the DLT because
  no deletion-processing payload is defined by the current event contract.

## Validation results

- `mvnw.cmd -B -ntp package` passed with **18 tests**, 0 failures, 0 errors
  and 0 skipped: 5 service unit tests, 4 web/security tests and 9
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
  `docker compose ... config --quiet`. The dev stack is running: PostgreSQL,
  Kafka, MinIO, Redis and OpenSearch report healthy; the worker joined
  `document-worker-v1`. Kafka topics were created, the MinIO bucket initializer
  exited 0, and OpenSearch's template, initial index and read/write aliases
  were verified. OpenSearch reports yellow health as expected for this
  single-node setup.
- OpenSearch 2.19.1 rejected the Elasticsearch-only `flattened` mapping type.
  The metadata mapping now uses OpenSearch's `flat_object`; the initializer
  exits 0 and the installed template reports that type.
- The Java API → worker → processed-event end-to-end path was **not run**:
  no local JWT issuer/token or configured platform API was available. The
  worker is running but idle; its V2 state tables must be applied by starting
  the Java service before processing can be verified.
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
- Worker processing emits the contract-defined completion event, but does not
  persist chunk content or index documents in OpenSearch. The worker does not
  update Java job status; deletion creates a logical tombstone but does not
  yet remove objects or search records. Search, replay and reconciliation
  remain unimplemented.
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
