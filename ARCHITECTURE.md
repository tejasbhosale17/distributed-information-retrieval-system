# Architecture

## 1. Purpose and scope

This repository will implement a production-style, fault-tolerant distributed information retrieval and hybrid search engine. The architecture prioritizes durable ingestion, version-aware indexing, observable pipeline recovery, and retrieval quality over the number of deployed services.

This document describes the approved MVP architecture and planned extensions.
Implementation and verification state are tracked in `PROJECT_STATUS.md`.

**Ingestion implementation note:** `services/platform-api` is the first
Java Maven module. It uses Spring JDBC for explicit PostgreSQL transactions,
advisory locks and outbox row locking rather than introducing JPA entities for
this phase. Documents and tombstones receive immutable monotonically increasing
versions, including updates whose bytes match an earlier version. URL fetching,
distributed rate limiting and automated orphan-object
collection are not implemented. See `PROJECT_STATUS.md` for validation and
`docs/infrastructure/ingestion-service.md` for recovery procedures.

## 2. Architecture principles

- **MVP before distribution:** deploy the smallest set of services that preserves independent scaling of ingestion, processing, and search.
- **One writer, explicit ownership:** PostgreSQL document metadata is owned by
  the Java platform service; OpenSearch indexing is owned by the Java indexing
  service; Redis is a cache only.
- **Event delivery, not exactly-once assumptions:** Kafka is the asynchronous transport; databases and index updates make side effects idempotent. The system does not promise end-to-end exactly-once processing.
- **Version first:** every document mutation carries `documentId`, `version`, `contentHash`, and `eventId`; stale updates cannot overwrite newer indexes.
- **Durability before throughput:** the ingestion transaction stores metadata and an outbox record before acknowledging 202.
- **Operationally recoverable:** replay, reconciliation, dead letters, leases, and idempotency keys are part of the design.
- **Secure by default:** no untrusted HTML/PDF content is executed; URL ingestion uses strict SSRF controls and bounded reads.

## 3. Service boundaries

```mermaid
flowchart LR
  User[Client / Operator]
  subgraph JVM[Java runtime]
    Platform[platform-api<br/>ingestion + control plane modules]
    Search[search-api]
    Indexer[indexing-service]
    IR[libraries/retrieval-algorithms]
  end
  subgraph Python[Python runtime]
    Worker[document-worker<br/>processing]
    Embed[embedding-service<br/>local CPU model]
    RAG[rag-api / optional MVP+]
  end
  PG[(PostgreSQL)]
  Kafka[(Kafka)]
  Open[(OpenSearch)]
  Redis[(Redis)]
  S3[(S3 / MinIO)]

  User -->|REST| Platform
  User -->|REST| Search
  User -->|REST| RAG
  Platform --> PG
  Platform --> S3
  Platform -->|outbox relay| Kafka
  Worker --> Kafka
  Worker --> S3
  Worker -->|processed artifact| S3
  Kafka -->|processing completed| Indexer
  Indexer --> S3
  Indexer --> Open
  Search --> Open
  Search --> Redis
  Search -->|query embeddings| Embed
  Worker -->|chunk embeddings| Embed
  RAG --> Search
```

### 3.1 Java `platform-api` (MVP)

A Spring Boot application combining tightly related ingestion and control-plane HTTP modules. It is intentionally a modular monolith in the MVP; it should not contain indexing or ranking logic.

Responsibilities:

- Validate REST requests and metadata.
- Generate or preserve document IDs.
- Store raw documents in S3/MinIO.
- Create a durable document version and ingestion job in PostgreSQL.
- Write transactional outbox records in the same PostgreSQL transaction.
- Publish ingestion events through an outbox relay.
- Track status and processing history.
- Implement idempotency keys and SSRF-safe URL ingestion.
- Expose control-plane operations: replay, reindex, reconciliation, pause/resume, health and statistics.

Not owned: text extraction, chunking, embeddings, OpenSearch updates, ranking, Redis state.

### 3.2 Java `search-api` (MVP)

A Spring Boot application for all retrieval endpoints and educational ranking integration.

Responsibilities:

- Keyword, semantic, and hybrid retrieval.
- OpenSearch query construction and metadata filtering.
- Query embedding orchestration; an initial implementation calls a Python embedding endpoint or an internal HTTP model client.
- BM25, RRF fusion, result highlighting and explanations.
- Redis caching and configurable rate limiting.
- Timeout, circuit-breaker and graceful-degradation behavior.
- Use of the standalone Java retrieval library for algorithmic demonstrations and test comparisons.

Not owned: raw document storage or canonical document metadata writes.

The current implementation provides authenticated keyword, semantic, hybrid,
and explain endpoints. It queries root `title` and aggregate `content` fields,
and nested chunk vectors, through the filtered read alias. Filters are
restricted to indexed source, language, MIME type, document ID and version
fields. Hybrid retrieval uses bounded BM25 and ANN candidate lists with
configurable Reciprocal Rank Fusion. Redis caching is opt-in, authorization-
scoped, TTL-bounded, and keyed by an operator-managed index generation.
Arbitrary JSON metadata/date filtering and automatic alias-change detection
remain out of scope. See `services/search-service/README.md` and
`PROJECT_STATUS.md` for exact behavior and limitations.

### 3.3 Python `document-worker` (MVP)

One deployable Python process for parsing and processing. Separate worker
processes consume the same topic for horizontal scaling.

Responsibilities:

- Text extraction for text, JSON, HTML and PDF.
- HTML cleaning and metadata extraction.
- Normalization, language identification and chunking.
- Exact SHA-256 deduplication and near-duplicate detection.
- Calls the local embedding service for batched chunk vectors before writing
  the processed artifact.
- Kafka retry/DLT handling, idempotency and safe offset management.

Not owned: canonical source-file storage or PostgreSQL job state transitions in another service's table without an explicit platform API.

The Java indexer is a separate deployable because the requested phase moves
OpenSearch ownership out of Python. The worker publishes processed artifact
references, deterministic chunk IDs and the artifact's embedding identity.

### 3.4 Python `embedding-service` (MVP)

A local CPU-only HTTP service shared by document processing and query clients.
It pins an openly available multilingual sentence-transformer model revision,
normalizes vectors, bounds request batches, validates the configured dimension,
and exposes liveness/readiness and model identity. It has no mandatory paid API
dependency. Document processing sends chunk batches; the search API requests
query vectors from the same model and rejects mismatched model identity or
invalid vectors.

### 3.5 Java `indexing-service` (MVP)

Consumes processed document events and writes version-guarded root documents
with nested chunks and model-tagged vectors to a fresh `atomic-document-v2`
OpenSearch generation. It validates the event/artifact model identity and
configured vector dimension. See ADR 0005 for atomic replacement and tombstone
semantics and ADR 0006 for the embedding/migration contract. The service does
not own raw ingestion metadata or repoint existing aliases automatically.

### 3.6 Python `rag-api` (advanced)

Optional FastAPI service in `ai/rag-service`. It forwards the caller's bearer
token to the hybrid search API, selects bounded document-level snippets and
calls a local or explicitly configured external OpenAI-compatible provider.
It validates citation identifiers against selected evidence and never writes
search state. Search remains independent of the service and provider.
The search API does not expose chunk IDs or full passages; citations contain
document ID/version and excerpt, with `chunkId: null`. Citation membership
does not prove answer correctness or entailment. Retrieved text and generated
answers remain untrusted. See `ai/rag-service/README.md` for security,
configuration, limitations and the UTF-8 byte-based context budget.

## 4. Monorepo and Maven structure

```text
distributed-hybrid-search-engine/
  pom.xml                         # parent POM / module and dependency management
  services/
    platform-api/
    indexing-service/
    search-api/
  libraries/
    retrieval-algorithms/
    event-contracts/
  workers/document-processing/
  ai/rag-service/
  infrastructure/
    docker/
    kubernetes/
    prometheus/
    grafana/
  benchmarks/{datasets,ingestion,search,evaluation,reliability,results}/
  tests/{e2e,failure-injection}/
  docs/{architecture,api,decisions,benchmarks}/
  scripts/
  .github/workflows/
  docker-compose.yml
  .env.example
  README.md
  LICENSE
```

Recommended parent POM modules:

```xml
<modules>
  <module>libraries/event-contracts</module>
  <module>libraries/retrieval-algorithms</module>
  <module>services/platform-api</module>
  <module>services/indexing-service</module>
  <module>services/search-api</module>
</modules>
```

Python uses one repository-level `pyproject.toml` or a small `workers/document-processing/pyproject.toml` and `ai/rag-service/pyproject.toml`. Do not create a separate monorepo or one package per Kafka stage without an operational need.

## 5. Compatible dependency baseline

Pin direct dependencies and container image digests before release. The baseline below is for the architecture and must be validated by a dependency/build phase.

| Component | Pin | Rationale |
|---|---|---|
| Java | 21.0.x LTS | Project requirement |
| Spring Boot | 3.5.16 | Java 21, Spring 6.2 baseline; selected dependency versions are overridden for security |
| Spring Kafka | managed by Boot 3.5.16 | Keep Kafka protocol and Spring APIs aligned |
| PostgreSQL JDBC | 42.7.12 | Security override for the Boot-managed JDBC driver |
| Flyway | managed by Boot 3.5.16 | PostgreSQL migrations |
| OpenSearch Java client | 2.19.0 if adopted | The implemented indexer uses the JDK HTTP client; 2.19.1 of the Java client does not exist in Maven Central |
| OpenSearch server | 2.19.1 | Stable 2.x API; avoid mixing major versions |
| Kafka | 3.8.0 / Confluent 7.8.0 | Spring Boot 3.5 compatibility; pin broker and clients together |
| Redis | 7.4.1 | Rate-limit/cache baseline |
| PostgreSQL | 16.6 | LTS-style operational baseline |
| Testcontainers | 1.20.4 | JUnit 5 integration-test baseline |
| Resilience4j | 2.2.0 | Spring-style circuit breaker/timeouts |
| Micrometer | managed by Boot 3.5.16 | Prometheus registry |
| Python | 3.11.x | Broad wheel support for PDF and ML libraries |
| FastAPI | 0.115.6 | Python API baseline |
| Pydantic | 2.10.4 | Schema validation |
| aiokafka | 0.12.0 | Async Kafka consumer/producer |
| opensearch-py | 2.8.0 | Match 2.x server APIs |
| sentence-transformers | 3.3.1 | Local embedding baseline |
| PyPDF | 5.1.0 | PDF text extraction fallback/alternative |
| lxml / BeautifulSoup | 5.3.0 / 4.12.3 | HTML processing |
| pytest | 8.3.4 | Unit/integration testing |
| k6 | 0.55.0 | Load testing baseline |

OpenSearch 3.x and Spring Boot 4.x are not selected for MVP. They introduce avoidable API and ecosystem migration risk. Kafka 4.x native protocol changes are also deferred.

## 6. Core document and version model

A logical document has one canonical row and immutable versions.

- `documents`: stable identity, logical deletion marker and current version.
- `document_versions`: immutable content metadata, content hash, S3 object key and processing state.
- `ingestion_jobs`: durable job state, lease owner/expiry and retry count.
- `job_history`: append-only state transition/audit records.
- `outbox_events`: atomic database-to-Kafka publication.
- `processed_chunks`: optional PostgreSQL content trace for reconciliation and reranking; OpenSearch remains query index authority.
- `consumer_receipts`: `(consumerGroup, eventId)` idempotency marker.

The PostgreSQL data model is given in `docs/architecture/database-schema.md`. The full OpenSearch mapping is in `docs/architecture/opensearch-index.md`.

## 7. Transactional outbox

Within one PostgreSQL transaction, `platform-api` writes:

1. document/version/job state,
2. S3 object reference,
3. an `outbox_events` row containing event ID, type, key, version and JSON payload.

A relay polls unpublished rows, publishes to Kafka with the `documentId` key,
and sets published metadata only after broker acknowledgement. Failed
publication is retried indefinitely with jittered exponential backoff capped
at five minutes; operators must monitor pending outbox age and persistent
errors. Kafka payloads include a schema version and event ID.

Ingestion is considered accepted, not processed, after the 202 response.

## 8. Kafka delivery and idempotency

Each document ID is the partition key for the document event family. It places
a document's records on the same partition for a fixed partition count, but
ambiguous sends and retries can still produce out-of-version-order records.
Consumers must compare versions and deduplicate event IDs.

Consumers:

- use a stable explicit consumer group,
- disable auto-commit,
- commit offsets only after a successful idempotent database/index side effect,
- use bounded retries,
- forward terminal failures to a per-source dead-letter topic,
- store or query a durable consumer receipt before side effects,
- ignore events whose `documentVersion` is older than the current canonical version,
- scale only to the number of partitions; extra workers remain idle/recovery capacity.

The system provides at-least-once delivery. It does not claim exactly-once end-to-end processing.

## 9. Consistency guarantees

- **Ingestion:** strong within PostgreSQL for metadata/job/outbox; object storage precedes or joins the transaction logically, with repair for upload failures.
- **Processing:** eventual between PostgreSQL and OpenSearch.
- **Search visibility and job completion:** the indexer emits `DocumentIndexCompleted` only after a successful versioned OpenSearch write and a confirmed Kafka send. The platform control plane updates the job after consuming that event; search visibility still depends on OpenSearch refresh.
- **Updates:** an older version cannot overwrite a newer version in OpenSearch; consumer or reconciliation logic compares version metadata.
- **Deletion:** logical deletion in PostgreSQL first, indexed document deletion second. Search code filters/deletes stale results; reconciliation repairs it.
- **Outbox:** database commit then at-least-once publish; duplicates are protected by event ID.
- **Control events:** platform observers persist event receipts and compare `jobAttempt`; old completion and DLT messages cannot complete or fail a newer job attempt. Failed-job replay creates a new job linked to its source, so repeated replay requests do not create duplicate jobs.
- **Reindex and reconciliation:** both queue immutable document versions through the normal outbox into the configured current index. This approved MVP behavior does not create a physical generation or switch aliases. Reconciliation compares a bounded set from PostgreSQL with the read alias and does not discover OpenSearch-only documents.
- **Cache:** Redis is optional and fail-open; successful non-empty results may be stale until TTL expires. Cache keys include authenticated subject/scopes, effective search parameters, model identity, alias, and the explicit operator-managed index generation. Alias changes require coordinated generation rotation; no automatic alias detection or distributed atomic switch is provided.

## 10. Failure recovery

| Failure | Expected behavior | Recovery |
|---|---|---|
| Kafka unavailable | 202 remains accepted; relay keeps outbox rows | relay resumes publication |
| Outbox relay stopped | jobs remain in `PENDING_OUTBOX` | restart, resume, no duplicate side effect |
| Worker crash | Kafka offset not committed after active message | redelivery with receipt/revision guards |
| Processing permanent failure | retry, then DLT | replay after fix; create new job attempt |
| OpenSearch unavailable | index event retries with bounded exponential backoff; exhaustion reaches the indexing DLT | inspect the DLT and replay the failed document job after recovery |
| Partial bulk failure | per-item failures recorded | reconcile or targeted replay |
| PostgreSQL unavailable | request fails or readiness false | retry after dependency health restores |
| Redis unavailable | cache bypass; bounded Redis failures do not block search | direct search; no circuit breaker is currently implemented |
| Embedding service unavailable | semantic and hybrid return a sanitized retryable 503; hybrid does not silently become keyword-only | restore embedding service and retry with bounded client backoff |
| S3 unavailable | ingestion upload fails before accepted transaction; existing status can retry upload | explicit retry job |
| Worker termination mid-job | uncommitted input is redelivered; expired database lease moves the job to `RETRY_WAIT` | next delivery claims a fresh token; stale token cannot persist receipt/fingerprint |
| OpenSearch write succeeds but completion publish times out | source event is replayed; strict external document version makes the index write idempotent | deterministic completion event ID lets the control observer deduplicate |
| Out-of-order event | old version is ignored or reconciled | reconciliation from canonical row |

## 11. Security boundaries

- External HTTPS REST endpoints use JWT or OAuth2 Resource Server in Java services. MVP may use an enableable local test identity but no anonymous production profile.
- Administrative control-plane endpoints require the `control.admin` JWT scope; the deployment remains single-tenant.
- Redis, Kafka, PostgreSQL and OpenSearch are private-network services, never public by default.
- MinIO/S3 credentials are environment/secret references; `.env.example` contains placeholders only.
- Upload controls: allowlist MIME/type/extension, byte limit, decompression limits and PDF parser limits.
- URL ingestion blocks localhost, private/link-local/CGI addresses, DNS re-resolution changes and unsafe redirects; download size/time are bounded.
- HTML and PDF parsing is offline and non-executable; no rendered JavaScript.
- RAG treats retrieved text as untrusted evidence and not instructions.
- Add OWASP dependency scanning, container scanning and secret scanning to CI.

## 12. Local infrastructure

A lightweight Compose `dev` profile starts PostgreSQL 16.6, Kafka 3.8.0 on a single KRaft broker, Redis 7.4.1, OpenSearch 2.19.1 single-node and MinIO. Kafka topics, the initial OpenSearch template/index/aliases, and the document bucket are provisioned by idempotent one-shot initialization services. The profile also builds and starts the Python `document-worker`; the Java platform API remains a host-run service. The optional benchmark Compose overlay increases infrastructure resource limits and JVM heaps but does not start application containers. See `docs/infrastructure/local-development.md` and `docs/infrastructure/document-worker.md` for setup and worker details.

The optional `observability` Compose profile runs Prometheus, Grafana and a
Kafka exporter independently of the application. The benchmark profile raises
infrastructure resource limits; it does not automatically start monitoring.
Java metrics endpoints are opt-in, while Python endpoints are network-isolated.
See `docs/infrastructure/observability.md` for scrape topology, bounded labels
and limitations. Local Kind Kustomize manifests co-locate components that
require loopback-only plaintext dependencies; this is a single-replica
development topology, not a production or EKS deployment. See
`docs/infrastructure/kubernetes-local.md` for its security and scaling limits.

Baseline laptop limits: 6–8 CPU cores, 16 GB RAM. OpenSearch and ML model startup should be the first resources reduced in low-memory mode.

## 13. Architecture tradeoffs

- **Platform modular monolith vs. more microservices:** lower deployment and transaction complexity in MVP; split only if independent scaling or failure domains are demonstrated.
- **Python processing versus Java processing:** Python is required for practical parsing/ML; Java owns HTTP, transactions and ranking APIs.
- **PostgreSQL plus OpenSearch:** strong metadata state and flexible retrieval at the cost of periodic reconciliation.
- **At-least-once vs. exactly once:** simpler, testable and sufficient with idempotency; no end-to-end exactly-once claim.
- **RRF vs. trained ranker:** no model training or expensive label infrastructure for MVP; RRF is explainable and configurable.
- **Near-deduplication:** exact SHA-256 in MVP plus MinHash or SimHash; near-deduplication can be tuned to avoid false merges.

## 14. Acceptance

Architecture phase is complete only when:

- all service boundaries and ownership rules are documented,
- Kafka, REST, database and index contracts exist under `docs/`,
- implementation phases have measurable acceptance criteria,
- repository structure and dependency baseline are documented,
- no application functionality or infrastructure behavior is fabricated as implemented.
