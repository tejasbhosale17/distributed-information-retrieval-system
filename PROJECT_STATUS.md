# Project Status

Last updated: 2026-12-18

## Current phase

The requested Java ingestion-service scope is implemented and verified against
containerized PostgreSQL, Kafka and an available MinIO image. Phase 2 as
originally planned remains **in progress**: URL ingestion, distributed rate
limiting and complete local Compose runtime validation remain outstanding.
Processing and indexing have not been implemented.

## Phase status

| Phase | Status | Notes |
|---|---|---|
| 1. Architecture and foundation | In progress | Compose configurations validate; full stack startup remains unverified |
| 2. Document ingestion | In progress | Requested ingestion scope implemented and tested; planned URL ingestion and distributed rate limiting remain unimplemented |
| 3. Processing and indexing | Not started | No worker or indexing implementation |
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
- The configured Compose MinIO release tag could not be pulled from Docker Hub
  in this environment; the corresponding Quay reference returned 401.
  Consequently the exact configured image and full Compose startup were not
  validated.
- Development and benchmark Compose configurations passed `config --quiet`.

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
- Jobs stop at `QUEUED`: no processing worker, indexing, search, replay or
  reconciliation has been implemented. Deletion creates a logical tombstone
  but does not yet remove objects or search records.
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
- `.env.example`, `ARCHITECTURE.md`, `PROJECT_STATUS.md`,
  `docs/architecture/api-contracts.md`, `docs/architecture/database-schema.md`,
  `docs/architecture/kafka-topics.md`,
  `docs/infrastructure/local-development.md` and
  `docs/infrastructure/ingestion-service.md`.

See `docs/infrastructure/ingestion-service.md` for configuration, example
requests, validation commands and operator recovery procedures.
