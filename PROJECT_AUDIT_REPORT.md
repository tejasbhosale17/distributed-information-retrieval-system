# Project Audit Report

Audit date: 2026-12-20

## Executive assessment

This is a substantial, tested local prototype of a distributed ingestion and
hybrid-search system. It contains five core deployable services and one
optional RAG service, with real PostgreSQL/Kafka/MinIO/OpenSearch/Redis-backed
integration evidence. It is not production-ready: deployment is single-node,
the platform is single-tenant, cross-store failure windows remain, the existing
OpenSearch generation has not been migrated, and there is no completed
platform-level benchmark.

| Measure | Assessment |
|---|---:|
| Overall implementation | **78% estimated** |
| MVP implementation | **84% estimated** |
| Advanced/optional features | **38% estimated** |
| Testing plan completed | **60% estimated** |
| Documentation completeness | **80% estimated** |
| Local deployment readiness | **4/10** |
| Production deployment readiness | **2/10** |
| Portfolio readiness | **7/10** |
| Amazon AGI technical alignment | **6.6/10** |

These are engineering estimates, not test coverage or measured business
outcomes. Overall completion is the unweighted mean of the 15 phase estimates
below (1,165/15 = 77.7%). MVP completion is the unweighted mean of phases 1-9
and 13 (835/10 = 83.5%), which correspond to the plan's required local core
plus integration/reliability verification. Advanced completion averages the
optional RAG service (70%), Kubernetes runtime deployment (50%), production
observability (70%), 100k-scale benchmark (0%) and multi-node/autoscaling
(0%) = 38%. Testing completion averages seven planned gates: unit tests 100%,
integration tests 100%, historical full pipeline 100%, failure matrix 60%,
runtime/observability verification 60%, retrieval-quality/scale evaluation
0%, and cloud/production deployment 0% = 60%. Documentation is 4/5 against
architecture/contracts, setup/API, operational risks, reproducible test and
benchmark evidence, and cross-document freshness. Ratings are explained more
fully in [REMAINING_TASKS.md](REMAINING_TASKS.md).

The audit made documentation changes only. It did not modify application
code, launch the full Compose stack, deploy Kubernetes, or run a benchmark
workload.

## Original 15 implementation phases

The percentages estimate the share of phase acceptance criteria implemented
and evidenced. “Verified” includes focused automated tests or previously
recorded runtime evidence; it does not mean production-scale validation.

| # | Phase / status | % | Implemented and evidence | Missing / remaining |
|---:|---|---:|---|---|
| 1 | Architecture and project planning - COMPLETE AND VERIFIED | 100 | Specification, architecture, plan, ADRs, API/event/database contracts and current status exist. See [ARCHITECTURE.md](ARCHITECTURE.md), [IMPLEMENTATION_PLAN.md](IMPLEMENTATION_PLAN.md), and `docs/decisions/`. | Some planned capabilities were deliberately deferred; keep status aligned across the docs. |
| 2 | Docker and infrastructure - PARTIALLY IMPLEMENTED | 85 | Compose dev/benchmark/isolated profiles, KRaft, Postgres, OpenSearch, Redis, MinIO, volumes, health checks, resource bounds, initializers and `.env.example`; all three Compose configs passed `config --quiet` in this audit. | Full Compose stack was not started in this audit; single-node/plaintext local services are not HA or production-secure. |
| 3 | Java document ingestion - PARTIALLY IMPLEMENTED | 80 | JSON, multipart, bulk, update, delete, status, hashes, document versions, PostgreSQL, S3 and outbox are covered by Java tests and historical end-to-end evidence. URL input is explicitly rejected. | URL ingestion and distributed rate limiting are absent. S3 and database operations are not atomic; no orphan sweeper exists. |
| 4 | Python document processing - PARTIALLY IMPLEMENTED | 85 | Text/JSON/HTML/PDF extraction, normalization, language, tokenization, chunking, SHA-256, SimHash, model inference, Kafka consumer and DLT paths have focused tests; the recorded pipeline processed real model vectors. | Lease-loss cannot cancel already in-flight S3/Kafka effects. Graceful process draining and multi-process races are not comprehensively verified. |
| 5 | OpenSearch indexing - PARTIALLY IMPLEMENTED | 85 | Java indexer validates artifacts and vectors; bulk writes, document versions, tombstones, aliases and completion events are covered by Java integration/unit tests and historical pipeline evidence. | Existing persistent v1 aliases need a controlled v2 reprocess/validate/switch. Full pipeline deadline-retry is not freshly verified. |
| 6 | Keyword search and Java IR algorithms - PARTIALLY IMPLEMENTED | 85 | Search API uses OpenSearch BM25. The educational Java library implements tokenization, postings, positions, TF-IDF, BM25, Top-K and phrase search; fixtures and OpenSearch comparisons pass. | Date filtering and arbitrary JSON metadata filtering are not supported. The educational implementation is not the production search engine. |
| 7 | Vector embeddings - COMPLETE AND VERIFIED | 90 | Pinned CPU sentence-transformer, normalized 384-D document/query vectors, model/revision checks, batch limits, health endpoints and dimension validation. Historical smoke generated real vectors; current API tests passed. | Current model smoke was skipped; 128-token sequence limit truncates longer input. No retrieval-quality benchmark. |
| 8 | Semantic/hybrid search and Redis - PARTIALLY IMPLEMENTED | 80 | OpenSearch ANN, BM25, RRF, scoped opt-in Redis TTL cache, request validation and fail-open cache behavior. Historical end-to-end flow verified semantic/hybrid search and a cache hit. | Cache update/delete invalidation is TTL-led; generation changes require coordinated operator action. Candidate totals are not corpus-wide. |
| 9 | Control plane and reliability - PARTIALLY IMPLEMENTED | 70 | Durable job/history transitions, event receipts, replay, DLT inspection, pause/resume, reindex, bounded reconciliation and indexing deadlines. Java integration tests cover many transitions and recovery cases. | Unresolved cross-store stale-attempt effects, fingerprint timing race, incomplete reconciliation, and untested PostgreSQL outage/natural lease expiry/graceful shutdown. |
| 10 | RAG and LLM integration - OPTIONAL | 70 | Optional FastAPI answer endpoint, hybrid-search integration, provider interface, context limits, source citation-ID validation, insufficient-evidence response and failure handling; 25 mocked/in-process tests passed. | No real provider or answer-quality evaluation was run. Citation membership does not prove factuality or entailment; the RAG ingress itself does not authenticate JWTs. |
| 11 | Prometheus/Grafana observability - PARTIALLY IMPLEMENTED | 70 | Exporters, application metrics, correlation IDs, Prometheus config and five dashboards exist. Historical synthetic Kafka workload showed lag in Grafana. | The dashboards were not all exercised with application traffic in this audit; no alert rules, long-term retention or protected metrics endpoint. |
| 12 | Kubernetes and CI/CD - PARTIALLY IMPLEMENTED | 65 | CI workflow defines Maven, Python, Docker, dependency-audit and Kubernetes validation jobs. Three Kustomize overlays rendered and passed strict schema validation (17/18/29 resources); Actionlint passed. | No Kind/Minikube deployment. GitHub Actions was not run here. Dependency scans have historical unresolved findings; local topology is one pod and cannot independently scale services. |
| 13 | Backend integration and reliability tests - PARTIALLY IMPLEMENTED | 75 | A prior Testcontainers pipeline test passed through ingestion, processing, vector indexing, keyword/semantic/hybrid search, Redis cache, update/delete and stale-event replay. Several outage/lease/DLT cases also exist. | The end-to-end test was not rerun in this audit. The documented fault matrix is incomplete; no HA/failover claim is supported. |
| 14 | Benchmarking and retrieval evaluation - PARTIALLY IMPLEMENTED | 35 | BEIR harness and tests exist. A 250-document/15-query SciFact smoke measured the standalone educational Java BM25 library. | Live platform preflight failed; no ingestion/indexing/search performance, cache, worker scaling, batch-size, failure recovery or 100k results. |
| 15 | Final review and documentation - PARTIALLY IMPLEMENTED | 90 | Existing code review, README, benchmark report, status and this audit's eight reports provide meaningful caveats and evidence. | Reconcile historical test results and planned scope consistently; no independent cloud or production evidence. |

The 15-phase mean is **78%**. The project plan's required MVP includes local
infrastructure, ingestion, workers, indexing, search, control plane, CI,
observability foundations and selected integration tests. Optional RAG,
production Kubernetes, multi-node scaling and 100k workloads are not treated
as MVP omissions.

## Service and module inventory

There are **six deployable application services**: five core services and
optional RAG. The Java retrieval-algorithms and event-contracts libraries are
modules, not deployable services.

| Service / language / framework | Responsibilities and HTTP surface | Kafka role | Durable / external dependencies | Health, build, tests and runtime evidence |
|---|---|---|---|---|
| `platform-api` - Java 21, Spring Boot 3.5 | Ingestion: `/api/v1/documents` (JSON/multipart POST, bulk POST, PUT, DELETE, GET and status). Control: `/api/v1/control/jobs`, job replay, dead letters, reindex, reconcile, reconciliation status, pause/resume and stats. | Produces ingestion requests from PostgreSQL outbox; consumes processing/index completions and DLTs as control-plane observers. | PostgreSQL, S3-compatible storage, Kafka. | Actuator health/Prometheus. Root Maven `verify` passed. Testcontainers tests and a historical authenticated end-to-end run cover the service. |
| `document-worker` - Python 3.11, asyncio Kafka consumer | No business REST API; exposes `/metrics` and readiness state for operations. Extracts, normalizes, deduplicates, chunks and embeds documents. | Consumer group `document-worker-v1` consumes ingestion requests; emits processing completions and processing DLT records. | Kafka, PostgreSQL job/receipt store, S3-compatible storage, embedding service. | Pytest 40 passed/1 skipped. Historical full pipeline used real dependencies and model vectors. Graceful shutdown code exists; its full drain behavior was not verified. |
| `indexing-service` - Java 21, Spring Boot 3.5 | No business REST API; Actuator health/metrics on its management port. Validates artifacts and writes root documents with nested chunks/tombstones. | Consumes processing completions; publishes index completions and indexing DLTs. | Kafka, S3-compatible storage, OpenSearch. | Root Maven `verify` passed with four optional external-service tests skipped. Testcontainers and historical end-to-end evidence exist. |
| `search-service` - Java 21, Spring Boot 3.5 | `POST /api/v1/search`, `/keyword`, `/explain`, `/semantic`, `/hybrid`. Requires JWT issuer/audience/expiry and `search.read`. | No Kafka role. | OpenSearch; optional Redis; embedding service for semantic/hybrid queries. | Actuator health/Prometheus. Included in root Maven tests and prior live pipeline. No current external search endpoint was started. |
| `embedding-service` - Python 3.11, FastAPI / sentence-transformers | `/health/live`, `/health/ready`, `/metrics`, `/v1/model`, `/v1/embeddings/documents`, `/v1/embeddings/query`. | No Kafka role. | Pinned local model/runtime; no mandatory paid API. | Current API tests 5 passed/1 skipped. The skip is the opt-in model download/load test. Historical live smoke generated valid 384-D vectors. |
| `rag-service` - Python 3.11, FastAPI | `/health/live`, `/metrics`, `POST /api/v1/answers`. Optional extension; does not gate core search. | No Kafka role. | Search API and configured local or explicitly enabled external OpenAI-compatible provider. | 25 Pytest cases passed using mocked search/provider transports. No real LLM provider or independent ingress authentication was verified. |
| `retrieval-algorithms` - Java library | In-memory educational inverted index, not a service and not on the production search request path. | None. | None. | Included in Maven tests; educational BEIR smoke has separate raw results. |
| `event-contracts` - Java library / JSON contracts | Shared Java event types and documented versioned Kafka envelopes; Python worker also validates the wire format. | Contracts for producer/consumer modules. | No schema registry. | Covered indirectly by Java/Python tests. Cross-language schema compatibility is not enforced by a registry or generated Python classes. |

## Architecture, contracts and correctness

- **Ownership/boundaries:** PostgreSQL is canonical for document versions and
  jobs; S3 stores raw/processed artifacts; Kafka carries versioned events;
  OpenSearch is the retrieval index; Redis is optional cache. This is a
  sensible modular design for a prototype. `platform-api` combines ingestion
  and control-plane responsibilities intentionally.
- **Event contracts:** Topics and event fields are documented in
  [Kafka topic contracts](docs/architecture/kafka-topics.md). Events include
  document version/hash/job identity. There is no schema registry or
  generated cross-language compatibility check. Kafka is at-least-once, not
  exactly-once. Ambiguous producer timeouts can duplicate or reorder event
  arrival; consumers rely on idempotency, version guards and receipts.
- **Data consistency:** Postgres outbox records are transactionally tied to
  metadata changes. S3 uploads are not in the same transaction, so DB failures
  can orphan objects. In-flight worker output cannot always be fenced after a
  lease is lost. A control observer may advance a job before fingerprint
  persistence, leaving deduplication metadata absent.
- **Index freshness:** OpenSearch writes use strict external versions and
  tombstones; duplicate retries are idempotent under the documented
  same-version immutable-data assumption. Existing v1 aliases are preserved;
  there is no completed controlled v1-to-v2 migration or atomic generation
  switch. Reconciliation checks only a bounded page of canonical documents and
  does not enumerate OpenSearch-only documents.
- **Retrieval:** Production keyword ranking is OpenSearch BM25. Semantic
  retrieval uses OpenSearch native approximate k-NN over nested cosine vectors
  generated by `sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2`
  (pinned revision `e8f8c211226b894fcb81acc59f3b34ba3efd5f42`, dimension 384,
  normalized vectors). Hybrid uses bounded BM25/ANN candidates and
  Reciprocal Rank Fusion (default RRF k=60). The separate Java educational
  implementation uses smoothed IDF, BM25 k1=1.2/b=0.75 in the recorded smoke,
  positional postings, a heap for Top-K, and is not the production scorer.
- **Caching:** Redis is opt-in. Keys include request parameters, identity,
  model and explicit index generation. TTL bounds ordinary stale updates and
  deletes; no document-level invalidation or automatic alias-change detection
  exists. Search intentionally does not fall back to keyword-only when a
  hybrid leg fails.
- **Concurrency/recovery:** PostgreSQL claims and leases fence receipt writes,
  and tests cover stale tokens and forced lease expiry. They do not cancel an
  external S3/Kafka request already in flight. No circuit breaker is
  implemented. Kafka consumers use manual offset handling and bounded
  retries/DLTs, but duplicate delivery remains expected.
- **RAG trust:** Retrieved text is framed as untrusted evidence, no tools are
  exposed, excerpt sizes are bounded, and citation IDs are checked against
  selected sources. This does not prove factuality, claim support or
  resistance to prompt injection.

The detailed findings and regression recommendations are in
[CODE_REVIEW.md](CODE_REVIEW.md), [SECURITY_AUDIT.md](SECURITY_AUDIT.md) and
[REMAINING_TASKS.md](REMAINING_TASKS.md).

## Infrastructure and deployment evidence

| Capability | Config exists | Validated in this audit | Runtime deployment evidence |
|---|---|---|---|
| Docker Compose local dev / benchmark / isolated benchmark | Yes | All three `docker compose config --quiet` checks passed. | No full stack started during this audit. Individual dependencies have prior Testcontainers integration evidence. |
| Docker images | Six application Dockerfiles/build matrix | Not rebuilt in this audit. | Historical project status records all six images built and checked; not a current deployment. |
| Prometheus/Grafana | Yes; five dashboards and exporters | Compose config checked; dashboard content not fully replayed. | Historical synthetic Kafka workload showed lag; full application dashboards were not verified. |
| Kubernetes local/RAG/observability | Kustomize manifests, PVCs, probes, resource bounds, Secret references | Rendered and strict kubeconform passed: 17, 18 and 29 resources. | No Kind/Minikube cluster deployment. |
| CI | Maven, Python, dependency audit, Docker and Kubernetes jobs | Actionlint passed. | GitHub Actions was not run as part of this audit. Historical dependency scans have unresolved findings. |
| AWS/EKS | No verified deployment | N/A | Not configured or deployed; do not claim cloud deployment. |

Compose exposes single-node local dependencies with plaintext development
settings. Kubernetes places the core services in a single Pod to preserve
loopback-only dependency restrictions, so this is not independently scalable
or highly available.

## Verified evidence at a glance

- Current audit test runs: **181 passed, 6 skipped, 0 failing assertions**
  across 187 discovered test results. Suite totals are not deduplicated against
  one another. See [TEST_EXECUTION_REPORT.md](TEST_EXECUTION_REPORT.md).
- Prior end-to-end Testcontainers report: **1 passed**; it is historical and
  was not rerun during this audit.
- Current Compose configurations passed validation; Kubernetes schemas passed
  for all three overlays; Actionlint passed.
- The only measured BEIR values are for the standalone educational BM25
  library on 250 SciFact documents and 15 eligible queries. No distributed
  search benchmark was completed. See
  [PERFORMANCE_AUDIT.md](PERFORMANCE_AUDIT.md).
- No verified Critical security finding. Production blockers include
  single-tenant authorization, unresolved historical dependency findings,
  S3/Postgres orphan windows, incomplete cross-store attempt fencing, no
  local Kubernetes runtime deployment and no production-scale evidence.

## Recommendation

Suitable for a professional portfolio as an **experimental local distributed
search prototype**, with explicit qualification of at-least-once delivery,
single-tenant security, unverified Kubernetes/cloud deployment and
non-platform benchmark figures. Do not describe it as production-ready,
highly available, exactly-once, 100k-scale, or as having proven search
performance gains.
