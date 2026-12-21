# Feature Completion Matrix

Audit date: 2026-12-20

The 37 rows below are evidence-backed capability groups, not individual
methods. A capability is “complete and verified” only when current code and
tests or recorded runtime evidence support it. An implementation test using a
mock does not count as real-provider/runtime validation. The counts are:

- **31/37** groups have at least some implementation or configuration.
- **17/37** are complete and verified.
- 6 are implemented but not currently runtime-verified, 6 are partial, 5 are
  not implemented, 2 are optional, and 1 is blocked on live-platform access.

| # | Capability | Status | Evidence / qualification |
|---:|---|---|---|
| 1 | Approved architecture, event/API contracts and decisions | COMPLETE AND VERIFIED | [ARCHITECTURE.md](ARCHITECTURE.md), [IMPLEMENTATION_PLAN.md](IMPLEMENTATION_PLAN.md), ADRs and contract docs. |
| 2 | Compose local infrastructure profiles and config | COMPLETE AND VERIFIED | `compose.yaml`, `compose.benchmark.yaml`, `benchmarks/compose.isolated.yaml`; all three config renders passed in this audit. |
| 3 | Full Compose stack startup/health/connectivity in this audit | IMPLEMENTED BUT NOT VERIFIED | Config is valid; the full stack was deliberately not started for this audit. Prior Testcontainers prove selected dependency integrations, not all Compose services. |
| 4 | Java JSON/multipart ingestion, bulk, update, delete, read and status | COMPLETE AND VERIFIED | `services/platform-api/.../DocumentController.java`, `IngestionService.java`; root Java reactor passed; historical pipeline exercised authenticated ingestion. |
| 5 | URL fetching and distributed request rate limiting | NOT IMPLEMENTED | URL input is rejected; no distributed rate limiter is wired into the APIs. |
| 6 | Postgres document/job/outbox state, idempotency and S3 raw object storage | COMPLETE AND VERIFIED | Platform Testcontainers and service integration tests pass. The S3/DB transaction boundary remains a risk. |
| 7 | Automated orphan-object inventory/cleanup | NOT IMPLEMENTED | No durable cross-store cleanup worker or sweeper; see [CODE_REVIEW.md](CODE_REVIEW.md), H5. |
| 8 | Transactional outbox relay and at-least-once Kafka publication | COMPLETE AND VERIFIED | `OutboxRelay.java`, platform integration tests and Kafka recovery tests. Delivery is not exactly-once. |
| 9 | Text, JSON, HTML and PDF extraction | COMPLETE AND VERIFIED | Worker extractor tests; input, extracted-character and PDF-page bounds are configured. |
| 10 | Normalization, tokenization, language identification and chunking | COMPLETE AND VERIFIED | Worker unit tests and historical end-to-end processing evidence. |
| 11 | Exact SHA-256 and near-duplicate SimHash detection | COMPLETE AND VERIFIED | Worker algorithm/store tests; near-duplicate matching is advisory, not destructive. |
| 12 | CPU document/query embeddings and model identity validation | COMPLETE AND VERIFIED | Pinned multilingual model, 384 dimensions, normalized vectors; historical real-model smoke and pipeline, current API tests. |
| 13 | Worker retry/DLT/offset handling and all stale-attempt effects | PARTIALLY IMPLEMENTED | Bounded retries, DLT and manual offset code are tested. Already-in-flight S3/Kafka effects are not fenced by the Postgres lease token. |
| 14 | Graceful shutdown and complete in-flight work drain | IMPLEMENTED BUT NOT VERIFIED | SIGINT/SIGTERM handling exists; the shutdown/drain behavior has not been verified under active processing. |
| 15 | Java OpenSearch indexing, bulk replacement, version guards and tombstones | COMPLETE AND VERIFIED | Indexer tests and historical live pipeline; v2 mapping validates 384-D cosine vectors. |
| 16 | Controlled v1-to-v2 reprocessing and atomic alias switch | NOT IMPLEMENTED | Existing aliases are preserved; operator-managed generation migration is not complete. |
| 17 | Educational Java postings, TF-IDF, BM25, phrase search and Top-K | COMPLETE AND VERIFIED | `libraries/retrieval-algorithms`; unit tests and small OpenSearch comparison. Not the production search implementation. |
| 18 | Keyword/phrase search, indexed-field filters, highlighting and pagination | COMPLETE AND VERIFIED | Search-service tests and historical live end-to-end test. Supported filters are a limited indexed-field list. |
| 19 | Semantic ANN retrieval using validated vectors | COMPLETE AND VERIFIED | OpenSearch nested k-NN and historical pipeline using the real embedding service. No quality result for the full service. |
| 20 | Hybrid retrieval and Reciprocal Rank Fusion | COMPLETE AND VERIFIED | Search tests and historical end-to-end test. Both retrieval legs must succeed. |
| 21 | Optional Redis cache and generation-scoped keys | PARTIALLY IMPLEMENTED | Cache hits and outage bypass have test evidence; document updates/deletes may remain stale until TTL expires. |
| 22 | Date-range and arbitrary JSON metadata search filters | NOT IMPLEMENTED | Current mapping does not index arbitrary metadata/date fields for filtering. |
| 23 | Control APIs: jobs, replay, DLT metadata, pause/resume, reindex and stats | COMPLETE AND VERIFIED | Platform controller/service integration tests and admin authorization checks. |
| 24 | Fully live indexing-timeout retry through worker to completed search | IMPLEMENTED BUT NOT VERIFIED | Recovery code and database/outbox tests exist; full-pipeline automatic retry is not verified. |
| 25 | Full bidirectional reconciliation, including OpenSearch-only records | PARTIALLY IMPLEMENTED | Bounded PostgreSQL page identifies missing/behind/ahead versions; it does not enumerate OpenSearch-only documents or page the full corpus. |
| 26 | Optional RAG endpoint and interchangeable provider interface | OPTIONAL | Implemented and covered by 25 tests with mocked provider/search; no real LLM provider was run. |
| 27 | RAG source selection, citation-ID validation and insufficient-evidence handling | OPTIONAL | Implemented and mock-tested. Citation membership does not establish factual accuracy or claim-level support. |
| 28 | Application metrics and five Grafana dashboards | PARTIALLY IMPLEMENTED | Metrics and dashboards are configured; historical synthetic Kafka lag was displayed, but end-to-end app dashboards/alerts were not fully verified. |
| 29 | Kubernetes manifests and probes | IMPLEMENTED BUT NOT VERIFIED | Kustomize output passed strict schema validation for local/RAG/observability overlays; no cluster deployment. |
| 30 | GitHub Actions CI and dependency checks | IMPLEMENTED BUT NOT VERIFIED | Workflow syntax passed Actionlint; workflow was not executed on GitHub in this audit. Historical scans found unresolved advisories. |
| 31 | Six application image builds | IMPLEMENTED BUT NOT VERIFIED | Historical status records builds; no image rebuild occurred during this audit. |
| 32 | Ingestion-to-index-to-search end-to-end pipeline | COMPLETE AND VERIFIED | Prior opt-in Testcontainers report: one pass through processing, semantic/hybrid search, Redis, update/delete and stale replay. Not rerun in this audit. |
| 33 | Reproducible BEIR distributed benchmark harness | PARTIALLY IMPLEMENTED | Script supports all search modes, multiple workload settings and raw JSON; current run stopped at service preflight. |
| 34 | 250-document educational BM25 SciFact smoke | COMPLETE AND VERIFIED | Raw measurements and charts exist; it only measures the in-memory Java library. |
| 35 | Live BM25/semantic/hybrid, cache, worker scaling and failure benchmark results | BLOCKED | No `BENCHMARK_TOKEN`; platform/search/OpenSearch/embedding endpoints unavailable. No workload was run. |
| 36 | Production HA, multi-node infrastructure and independent autoscaling | NOT IMPLEMENTED | Local broker/search are single-node; Kubernetes core services share a single replica Pod. |
| 37 | Complete reliability matrix (Postgres outage, natural lease expiry, shutdown, multi-node failover) | PARTIALLY IMPLEMENTED | Selected Kafka/OpenSearch/Redis outages, forced lease expiry, stale token and worker-kill scenarios are documented; the listed matrix is incomplete. |

## Status definitions

- **COMPLETE AND VERIFIED:** implementation and focused test/runtime evidence.
- **IMPLEMENTED BUT NOT VERIFIED:** code/configuration exists; required runtime
  or deployment proof was not performed.
- **PARTIALLY IMPLEMENTED:** a meaningful subset exists; explicitly listed
  behavior or guarantees remain absent.
- **NOT IMPLEMENTED:** no implementation exists for the capability.
- **BROKEN:** verified implementation fails its stated behavior. None was
  confirmed as a current feature in this audit.
- **BLOCKED:** the code path exists, but an external prerequisite prevented
  the requested verification.
- **OPTIONAL:** the feature is explicitly optional to the core platform; its
  implementation and verification are stated in the row.
