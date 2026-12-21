# Project Status

Last updated: 2026-12-21

## CI/CD remediation (2026-12-21)

The failed GitHub Actions run was investigated and the JDK/action pins and
Python dependencies were updated. The final Java reactor passed locally
(99 passed, 4 skipped) with documented Docker/MinIO overrides; all six Python
runtime and CI locks passed pip-audit, and embedding CPU inference passed.
Java SBOM findings fell from 60 to two **critical** Spring WebMVC advisories;
the security job remains expected to fail. The earlier code review's statement
that no critical exploit was established is not a clean dependency scan.
GitHub has not been rerun. See `CI_CD_REMEDIATION_REPORT.md` for evidence,
compatibility caveats, remaining blockers and the exact local verification.

## Current phase

The Java ingestion service, local infrastructure foundation, document
processing, local multilingual embedding service, and Java vector index mapping
are implemented. The control plane now tracks job transitions through indexing,
recovers expired worker leases and indexing deadlines, supports failed-job replay, DLT inspection,
current-index reprocessing, bounded reconciliation, pause/resume and operational
statistics. Phase 6 remains **in progress**: real PostgreSQL outage injection,
live indexing-stage retry verification, cross-store stale-attempt fencing and
graceful-shutdown verification remain. The live pipeline exercises concurrent
Python-store claims, a forcibly terminated worker, manually expired leases,
and single-node Kafka, OpenSearch and Redis outages. Reindexing intentionally targets the current active index and does not
perform physical generation creation or alias switching. Phase 2 remains
**in progress** for URL ingestion and distributed rate limiting; phase 3
remains **in progress** for controlled v1-to-v2 alias migration. Phases 4 and 5
have working keyword, semantic and hybrid retrieval, including a verified live
pipeline. Phase 5 remains **in progress** pending live-platform relevance evaluation and
benchmarking. The optional RAG service is implemented independently of
search; live validation with an actual LLM provider remains outstanding.
Optional local Prometheus/Grafana monitoring is implemented, but phase 8 remains
in progress because the local Kubernetes manifests have not been deployed and
end-to-end dashboard validation and production deployment are incomplete.
Phase 9 is in progress: a BEIR benchmark harness and standalone educational
BM25 smoke are available, but the live distributed comparisons remain unrun.

## Final production-readiness review

A rigorous architecture and source review was completed on 2026-12-20. See
`CODE_REVIEW.md` for Critical/High/Medium/Low findings and evidence. No
Critical finding was established. High-priority fixes implemented in this
review cover unmatched control receipt handling, status lease/retry fields,
concurrent index/alias startup, attempt-specific worker artifacts/completions,
bounded Kafka sends and attempt-encoded OpenSearch external versions.
Cross-store S3/DB orphan cleanup, full stale in-flight fencing, reconciliation
pagination, live tenant authorization and Kubernetes runtime deployment remain
open. The system is suitable for a documented local/single-tenant demo, not
an operational production claim.

## Phase status

| Phase | Status | Notes |
|---|---|---|
| 1. Architecture and foundation | Complete | Compose dev and benchmark profiles validate |
| 2. Document ingestion | In progress | Requested ingestion scope implemented and tested; planned URL ingestion and distributed rate limiting remain unimplemented |
| 3. Processing and indexing | In progress | Local embeddings and vector-aware v2 indexing implemented; existing-volume migration remains outstanding |
| 4. Keyword retrieval | In progress | Keyword API and educational algorithms implemented and verified; date-range and arbitrary JSON metadata filters are not supported by the current index mapping |
| 5. Semantic and hybrid retrieval | In progress | Semantic/hybrid APIs, RRF, scoped Redis cache and end-to-end pipeline verified; ground-truth quality evaluation remains outstanding |
| 6. Control plane and reliability | In progress | Durable job observers, lease fencing/recovery, replay, DLT inspection, reindex, reconciliation, pause/resume and stats implemented; outage/concurrency/shutdown fault matrix remains incomplete |
| 7. Optional RAG | In progress | Answer API, authenticated hybrid retrieval and citation validation implemented; live model integration and retrieval/answer quality evaluation remain outstanding |
| 8. Observability and deployment | In progress | Local metrics, dashboards, Kind manifests and CI configured; Kubernetes runtime validation and production deployment remain |
| 9. Benchmarking | In progress | SciFact educational-library smoke measured; live platform, scaling, cache, failure and 100k comparisons remain unavailable |

## Implemented ingestion capabilities

- Java 21 Spring Boot platform module and Maven 3.9.9 wrapper.
- JSON and multipart create/update, atomic JSON bulk create, metadata/status
  reads and versioned logical delete; mutations return 202 after database
  commit.
- Request validation, SHA-256, immutable versions and raw S3-compatible
  storage. URL inputs are rejected rather than fetched.
- Flyway PostgreSQL migrations, durable jobs and history, subject-scoped
  idempotency, transactional outbox and Kafka publication with retries.
- OAuth2 JWT issuer/audience/expiration verification, read/write scopes, structured errors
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
- Worker claims increment the job attempt and carry a lease token. Lease renewal
  and final receipt/fingerprint writes validate that token; expired leases are
  recoverable. The worker rewinds rather than commits while the pipeline is
  paused or when it loses its lease.
- Flyway V2 adds durable worker receipts and fingerprints. The Java service
  must start and apply migrations before the worker can persist processing
  state.
- The worker persists bounded processed artifacts containing document metadata,
  chunk text and embeddings in S3, and publishes their keys in completion
  events. Deletes produce completion events without artifacts. Platform
  observers now use processing/index completion events to update durable job
  state.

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

## Implemented control plane

- Durable job inspection and status transitions consume worker processing and
  index completion events. Control events are deduplicated by event ID and
  fenced by `jobAttempt`; index completion is emitted after OpenSearch success.
- Worker leases include a random fencing token and expiry. Expired processing
  leases are moved to retry or failed state, and stale workers cannot persist
  receipts/fingerprints. The worker rewinds records when paused or when a lease
  is lost.
- Indexing has a configurable deadline; expiry queues a new ingestion event
  transactionally or fails the job at its attempt limit. Database/outbox tests
  pass; a full worker-to-index retry after this deadline has not been run.
- Operators can inspect jobs/history/dead-letter metadata, replay failed
  current-version jobs, reindex into the configured active index, reconcile a
  bounded page against the read alias, pause/resume ingestion workers and view
  operational counts. Routes require `control.admin`.
- Replay is idempotently linked to its source failed job. Reindex and reconcile
  are repeatable, without request idempotency keys. Current-index reprocessing
  does not create an index generation or switch aliases.
- Indexer retries use bounded exponential backoff; DLT sends must be confirmed.
  Index DLT failure headers are persisted by the control plane. End-to-end
  delivery remains at least once, not exactly once.
- Processing completion IDs are deterministic per source event and job
  attempt; worker DLT deduplication also includes the attempt. Reconciliation
  commits queued jobs, history and outbox records atomically. Partial index
  completion-publication failures identify the failed Kafka batch record.
- Search caps OpenSearch response bodies at 128 MiB and applies its request
  deadline to body receipt, cancelling a stalled response.

## Implemented optional RAG

- `ai/rag-service` exposes `POST /api/v1/answers`, forwards the caller's bearer
  token to hybrid search and uses bounded, ordered highlighted snippets as
  untrusted evidence. It does not write search state or gate core services.
- Local or explicitly configured external OpenAI-compatible providers are
  supported through a provider interface. Provider/search deadlines, sanitized
  dependency errors and insufficient-evidence responses are implemented.
- Citation IDs must reference selected excerpts; responses include actual
  document ID and version, but `chunkId` is null because search does not
  expose chunk IDs. Citation validity is not proof of factual accuracy,
  claim-level support or resistance to prompt injection. Model-specific
  token counting and quality evaluation are not implemented.

## Implemented local observability

- The optional Compose observability profile provisions Prometheus, Grafana,
  Kafka exporter, persistent storage and five dashboards. It is not required
  for search or ingestion.
- Java Actuator, Python HTTP services and the document worker expose bounded
  metrics for request latency/errors, cache outcomes, processing, index
  completions, retries, dead letters, consumer lag, health and resources.
  Logs include structured correlation identifiers without using them as
  metric labels.
- Metrics endpoints are unauthenticated when enabled and must be isolated;
  Grafana's local password must be replaced. Setup, metric semantics and
  known limitations are in `docs/infrastructure/observability.md`.

## Local Kubernetes and CI

- Kind Kustomize manifests provide single-replica local dependencies, PVCs,
  configuration, Secret references, probes and resource bounds. The Java
  services, worker, embeddings, Redis and OpenSearch share a Pod to preserve
  existing loopback-only plaintext restrictions. Independent scaling is not
  supported in this local topology.
- Optional RAG and observability overlays, Java/RAG Dockerfiles, pinned Python
  runtime/test dependency locks and GitHub Actions checks are provided. The
  CI scans dependency vulnerabilities and reports failures rather than
  ignoring them. See `docs/infrastructure/kubernetes-local.md`.
- No Kubernetes cluster was available: none of these manifests, probes,
  storage, monitoring panels or end-to-end flows has been deployed or verified
  in Kubernetes. AWS/EKS deployment is neither provided nor tested.

## Benchmarking

- `benchmarks/benchmark.py` loads BEIR test judgments, selects reproducible
  samples, submits documents, waits for index visibility, exercises all three
  search modes twice, records cache outcomes and computes ranking metrics.
  Isolated Compose naming and opt-in worker termination are provided; worker
  counts and indexer batch sizes remain operator-declared, not verified.
- The real SciFact smoke used 250 sampled documents and 15 eligible queries.
  The standalone educational Java BM25 library indexed and searched this sample;
  its timings and relevance scores are in `BENCHMARK_REPORT.md` and the raw
  JSON. It is not the OpenSearch-backed service and is not a platform benchmark.
- The platform, search, OpenSearch and embedding endpoints were unavailable;
  no token was configured. The benchmark profile's aggregate memory limits
  exceed the local Docker allocation, and only about 2.2 GB host memory was
  available at the final preflight. Existing shared infrastructure was left
  untouched. Platform ingestion throughput, indexing, cached/uncached search,
  BM25/semantic/hybrid comparison, worker scaling, batch sizing and failure
  recovery have **not** been measured. No 100,000-document run was attempted.
- Nine harness tests passed, including mocked API integration and a real
  educational-library fixture. The isolated benchmark Compose configuration
  and CI workflow lint passed. The initializer now creates a correctly filtered
  read alias on fresh indexes; existing aliases are not modified.

## Production-readiness review (2026-12-20)

- The final default Java Maven reactor `verify` passed: **99 passed, 0 failed,
  4 skipped**. The live indexing-e2e profile passed **1 test, 0 failed** with
  disposable PostgreSQL/Kafka/MinIO/OpenSearch/Redis and the pinned local
  embedding service.
  The skipped external-service indexer tests require separately configured
  endpoints; container-backed Kafka/OpenSearch cases ran. Platform tests
  used disposable PostgreSQL, Kafka and MinIO; the MinIO image was
  `cgr.dev/chainguard/minio` with image ID
  `sha256:e4d7e793dd1057d6b5c1157100022f00b3f78ca562aded06e88a6c32f75cb9a6`,
  not the Compose MinIO image.
- Worker Pytest: **40 passed, 1 skipped** (authenticated live platform
  integration not configured). RAG: **25 passed**. Embedding API tests in a
  temporary CPU container with current source and separately installed test
  dependencies: **5 passed, 1 skipped** (real model smoke not enabled;
  this was not a fresh locked CI environment). Benchmark harness: **9 passed**.
  OpenSearch initializer mock tests: **3 passed**.
- Dev, benchmark and isolated benchmark Compose configurations validated.
  Actionlint passed; Kubernetes local/RAG/observability overlays passed strict
  kubeconform with **17/18/29** resources respectively. No cluster was
  deployed. The live pipeline was rerun successfully against disposable
  dependencies and the pinned embedding service.
- Focused tests also passed **24 platform and 2 indexer**
  cases, including a fresh OpenSearch 2.19.1 container running the actual
  initializer followed by indexer provisioning.
- Fixed fresh-index read-alias filtering, required JWT expiration, and a
  missing indexing deadline/outbox retry. Existing aliases are preserved.
  A database integration test covers the new retry event and rollback on a
  missing source event; it does not prove complete live pipeline recovery.
- Production readiness remains **blocked** by complete cross-store stale-attempt
  and in-flight S3/Kafka fencing, S3/DB orphan cleanup, single-tenant authorization,
  local-only infrastructure security and historical dependency-audit
  findings. See `CODE_REVIEW.md`; no new vulnerability scan was performed.

## Reliability audit results

- The complete Java reactor with the end-to-end profile ran **91 passed,
  1 failed, 4 skipped**. The failure was a Windows quoting error in the new
  Python-claim test harness, not a passing pipeline result. After correcting
  the harness, the complete live pipeline test was rerun: **1 passed,
  0 failed, 0 skipped**. The four reactor skips require externally configured
  Kafka/OpenSearch endpoints; the container-backed equivalents executed.
  The combined final results are **92 distinct tests passed, 0 remaining
  failures, 4 skipped**; this combines the reactor run and the corrected
  pipeline rerun rather than claiming a single all-green reactor execution.
- The worker suite ran **39 passed, 0 failed, 1 skipped**. The skip is the
  separately configured authenticated platform API integration.
- Reproduced and fixed attempt-colliding processing completion IDs and DLT
  deduplication, non-atomic reconciliation job/outbox writes, unidentified
  mid-batch index-completion publication failures, and OpenSearch responses
  that could stall beyond the configured deadline. Each has regression
  coverage. Search also rejects oversized OpenSearch response bodies.
- Live Testcontainers scenarios include ingestion, duplicate and stale event
  replay, update/delete, keyword/semantic/hybrid search, worker termination,
  forced lease expiry, actual Python `PostgresStore` concurrent claims and
  stale-token rejection, Kafka outbox recovery, OpenSearch recovery and Redis
  cache bypass. The lease race uses Python threads, not concurrent Kafka
  worker processes. Leases are expired manually, and outages affect
  disposable single-node services. Partial bulk and DLT failure cases also
  run in indexer tests with mocked OpenSearch or Kafka container dependencies.
- PostgreSQL network outage, natural clock-driven lease expiry, multi-node
  failover, graceful shutdown, and stale in-flight S3/Kafka effects across
  lease attempts were not verified. See **Limitations and recovery** below;
  no end-to-end exactly-once or complete stale-worker fencing is claimed.

Run the Java reactor and live profile using `tests/indexing-e2e/README.md`;
to execute all reactor tests, replace its selective Maven arguments with
`.\mvnw.cmd -Pindexing-e2e clean verify -B -ntp`. Run worker tests with
`Set-Location workers\document-processing; .\.venv\Scripts\python.exe -m pytest -q`.
The end-to-end profile requires Docker, the Python worker environment and a
ready local embedding service as described in that README.

Files changed for this audit: `workers/document-processing/src/document_worker/events.py`
and `tests/unit/test_pipeline.py`; `services/indexing-service/` processor and
processor test; `services/platform-api/` control-plane service, integration
test and `V5__dead_letter_job_attempt.sql`; `services/search-service/`
OpenSearch and embedding clients, new `LimitedBodySubscriber.java`, client
test and README; `tests/indexing-e2e/` test and README;
`docs/architecture/kafka-topics.md`, `docs/architecture/database-schema.md`,
`docs/infrastructure/control-plane.md` and `PROJECT_STATUS.md`.

## Earlier validation results

- Kubernetes local, RAG and observability overlays rendered and passed strict
  kubeconform validation for Kubernetes 1.30; their Prometheus configuration
  passed `promtool`. This is schema validation, not a runtime deployment.
- All six application images built; Java archives and Python imports were
  checked. Actionlint passed, and a clean Docker build generated the aggregate
  Maven SBOM. The workflow itself has not run on GitHub Actions.
- The complete Java reactor passed with **90 tests, 0 failures, 4 skipped**,
  using a digest-pinned Chainguard MinIO image and the Docker API compatibility
  setting. The default legacy MinIO test image could not be pulled; CI uses
  the verified alternative. Worker Pytest passed **38**, skipped **1**;
  RAG passed **25** with one dependency deprecation warning. The locked
  embedding suite passed **5**, skipped **1**; an offline model inference
  generated a real 384-dimensional vector.
- Dependency audits reported **8 advisories** in the RAG CI lock, **71** in
  the worker CI lock, **34** in the embedding CI lock (OSV), and
  **60 high/critical findings** in the aggregate Java SBOM. These CI checks
  are expected to fail until remediated. A separate Java
  image scan timed out downloading databases and is not reported as passing.
- Observability checks: worker **38 passed, 1 skipped**, RAG **25 passed**
  (one dependency deprecation warning), and embedding API **5 passed,
  1 skipped** using final source in a container. Focused Java tests passed:
  platform **9**, search **16**, and indexer management/processor/Kafka
  tests **13**. An earlier full Maven attempt was blocked by the local Docker
  API/Testcontainers compatibility issue, before the successful run above.
- All Compose profiles passed configuration validation; `promtool` accepted
  the Prometheus configuration and Grafana provisioned five dashboards. An
  isolated Kafka smoke workload produced five records and committed one:
  Prometheus reported lag **4**, shown in Grafana. Prometheus also collected a
  RAG health request and a successful real 384-D embedding request. Ingestion,
  index, search and worker dashboards were not validated with live application
  traffic; the synthetic Kafka series does not demonstrate the full pipeline.
- RAG Pytest: **25 passed**, including a loopback HTTP round-trip with mock
  search and provider servers, authorization forwarding, context budgets,
  citations, insufficient evidence, timeouts and provider failures. A prompt
  injection fixture verifies evidence is framed as data and no tools are
  exposed; it does not demonstrate a real model's resistance. No real LLM
  provider or live Java hybrid-search integration was run in this phase.
- Root Maven reactor `.\mvnw.cmd -B -ntp package`: **86 tests, 0 failures,
  4 skipped** across retrieval algorithms, platform API, indexing and search.
  The skipped cases are optional indexing tests; all executed tests passed.
- Live `indexing-e2e` Testcontainers pipeline: **1 test passed, 0 skipped**.
  It uploaded through the authenticated platform API, processed and indexed
  real model vectors, verified keyword/semantic/hybrid retrieval and source
  filtering, observed a Redis hybrid cache hit, then updated/deleted the
  document and replayed a stale event without restoring obsolete search hits.
  The test verified both dead-letter topics remained empty and that the
  ingestion job reached `COMPLETED` after the indexing completion event.
- Search-service coverage in the root reactor: **24 tests, 0 failures,
  0 skipped**, including Redis integration, vector validation, embedding
  timeout/failure handling, RRF and OpenSearch ANN integration.
- Current document-worker suite: **38 passed, 1 skipped**. The skip is the
  optional authenticated Java-ingestion integration test, gated on a
  configured API URL and JWT. Unit tests also cover an unavailable PostgreSQL
  job-claim operation, paused-worker offset rewind and stale-lease fencing.
- Control-plane platform suite: **27 tests, 0 failures, 0 errors, 0 skipped**,
  including Testcontainers PostgreSQL/Kafka/MinIO migrations and coverage for
  replay deduplication, duplicate completion events, stale DLT fencing,
  concurrent claims, OpenSearch outage handling, lease recovery,
  reconciliation, and admin authorization.
- Indexer suite: **26 tests, 0 failures, 0 errors, 4 skipped**, including
  completion-event publication, confirmed DLT publication, external
  OpenSearch integration and Kafka container retry behavior.
- The real embedding service was started from the existing local image/model
  cache for the end-to-end run and stopped afterward.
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
- Processing/index completion and DLT observers update job/document states
  using durable event receipts and attempt fencing. Repeated failed-job replay
  returns the existing replay job. Reindex and reconcile are repeatable
  operations without request-key idempotency; DLT raw payloads are retained in
  PostgreSQL but the list endpoint exposes only bounded metadata.
- Processing completion clears the worker lease on entry to `INDEXING`.
  Expired indexing deadlines queue a fresh ingestion event or fail at the
  attempt limit; full-pipeline retry is unverified. Observer receipts are
  inserted only after job/version/attempt matching. A regression test verifies
  that an unmatched event does not prevent a later valid redelivery.
- Completion may reach the control observer before the worker records its
  fingerprint, causing its lease-checked write to fail. Subsequent
  already-advanced acknowledgement can leave deduplication metadata absent.
  This race remains unresolved.
- Reconciliation examines only a bounded PostgreSQL document page through the
  configured read alias. It queues missing/behind live versions and reports an
  index version ahead of PostgreSQL; it does not enumerate OpenSearch-only
  documents. Manual reindex and replay use the currently configured physical
  index. A two-phase generation build and alias switch remain out of scope.
- Worker leases fence PostgreSQL receipt/fingerprint writes, but cannot fence
  an S3 artifact write or Kafka publish already in flight after lease loss.
  Processed artifact keys and completion IDs now include the job attempt, so
  distinct attempts no longer intentionally share those identifiers. An
  in-flight stale completion can still reach the indexer; external versioning
  does not distinguish attempts at the same document version, for which the
  first index write wins. Full cross-store stale-attempt fencing remains
  unresolved.
  The live suite races two actual Python `PostgresStore` claims against
  PostgreSQL and checks the old token after reclaim, but does not run two
  concurrent Kafka worker processes. It kills a worker and forces its lease
  to expire before recovery; it does not prove natural time-driven expiry.
  Real PostgreSQL outage injection and full graceful-shutdown behavior remain
  untested.
- Indexer retries use bounded exponential backoff and confirmed DLT publishing;
  no circuit breaker is implemented. Completion events are synchronously
  published with a bounded wait. A timeout may leave an in-flight broker send,
  so retries can duplicate delivery; deterministic event IDs and control-plane
  receipts make duplicate completion events harmless.
- New Compose deployments provision the `atomic-document-v2` index. Existing
  persistent volumes may still have the older `documents-v1-000001` index and
  aliases. The v2 index can be created beside it, but a controlled generation reprocess,
  validation and atomic alias switch are still required; the control-plane
  reindex operation alone only targets the configured current index. Never
  silently repoint existing aliases. Alias filters do not protect direct OpenSearch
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
- Observability has no alert rules, TLS, long-term retention or verified
  Kubernetes deployment. Custom Kafka consumer group names require updating the exporter
  filter; low-traffic graphs may display no data until samples exist.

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

## Files created or modified for the control plane

- `services/platform-api/src/main/java/com/retrieval/platform/control/`:
  `ControlPlaneService.java`, `ControlPlaneController.java` and
  `OpenSearchReconciliation.java`.
- `services/platform-api/src/main/resources/db/migration/`:
  `V3__control_plane.sql` and `V4__control_plane_replay_idempotency.sql`;
  platform security/configuration and `IngestionIntegrationTest.java`.
- `services/indexing-service/`: `IndexCompletionPublisher.java`, completion
  topic and timeout settings, bounded exponential Kafka retries, DLT failure
  headers, and JUnit coverage.
- `workers/document-processing/`: lease claim/renewal/fencing, pause handling,
  attempt metadata and tests for lease-loss fencing.
- `tests/indexing-e2e/`: end-to-end assertion for job completion after indexing.
- `ARCHITECTURE.md`, `IMPLEMENTATION_PLAN.md`, `PROJECT_STATUS.md`,
  `docs/architecture/api-contracts.md`, `docs/architecture/database-schema.md`,
  `docs/architecture/kafka-topics.md`, `docs/infrastructure/control-plane.md`,
  `docs/infrastructure/document-worker.md` and
  `docs/infrastructure/ingestion-service.md`.

## Files created or modified for observability

- `compose.yaml`, `.env.example`, `infrastructure/prometheus/` and
  `infrastructure/grafana/` provide the optional local monitoring stack.
- `services/platform-api/`, `services/indexing-service/`,
  `services/search-service/`, `services/embedding-service/`,
  `workers/document-processing/` and `ai/rag-service/` contain metrics,
  correlation logging, configuration and focused tests.
- `docs/infrastructure/observability.md`,
  `docs/infrastructure/local-development.md`, `ARCHITECTURE.md` and this file
  document setup, security and validation.

## Files created or modified for Kubernetes and CI

- `infrastructure/kubernetes/`, `infrastructure/docker/java/Dockerfile` and
  `ai/rag-service/Dockerfile`; Python service Dockerfiles and Linux dependency
  lock files.
- `.github/workflows/ci.yml`, `docs/infrastructure/kubernetes-local.md`,
  `ARCHITECTURE.md` and `PROJECT_STATUS.md`.

## Files created or modified for benchmarking

- `benchmarks/benchmark.py`, `benchmarks/LibrarySmoke.java`,
  `benchmarks/test_benchmark.py`, `benchmarks/compose.isolated.yaml` and
  `benchmarks/README.md`.
- `benchmarks/results/` contains actual preflight and educational-library raw
  results and charts. `BENCHMARK_REPORT.md` summarizes the final smoke run.
- `.github/workflows/ci.yml` and `PROJECT_STATUS.md` were updated. The
  downloaded dataset remains in the existing ignored downloads directory.

## Comprehensive implementation and verification audit (2026-12-20)

The source-backed audit and requested reports are:

- [PROJECT_AUDIT_REPORT.md](PROJECT_AUDIT_REPORT.md) - 15-phase, service,
  architecture, deployment and readiness assessment.
- [FEATURE_COMPLETION_MATRIX.md](FEATURE_COMPLETION_MATRIX.md) - 37
  evidence-backed capability groups and status counts.
- [TEST_EXECUTION_REPORT.md](TEST_EXECUTION_REPORT.md) - current suite
  outcomes, historical end-to-end evidence, skipped tests and validation.
- [PERFORMANCE_AUDIT.md](PERFORMANCE_AUDIT.md) - measured results and
  unavailable platform metrics.
- [SECURITY_AUDIT.md](SECURITY_AUDIT.md) - severity-ranked risks and observed
  controls.
- [AMAZON_AGI_ALIGNMENT.md](AMAZON_AGI_ALIGNMENT.md) and
  [RESUME_ACHIEVEMENTS.md](RESUME_ACHIEVEMENTS.md) - qualified technical
  alignment and evidence-limited portfolio claims.
- [REMAINING_TASKS.md](REMAINING_TASKS.md) - prioritized outstanding work and
  scoring rubric.

Current audit suite runs reported **181 passed, 6 skipped, 0 failed** across
187 test results from the Java reactor, worker, RAG, embedding API, benchmark
harness and OpenSearch initializer suites. Suite totals may overlap and are
not a deduplicated unique-test count. The first Java run could not pull its
configured MinIO test image; the complete reactor passed after rerunning with
the locally available compatible Chainguard MinIO image. No tests were
disabled or changed.

All three documented Compose profiles passed configuration validation.
Kubernetes local/RAG/observability overlays rendered and passed strict schema
validation for 17/18/29 resources; Actionlint passed. The full Compose stack,
Docker image builds, GitHub Actions, Kubernetes cluster and cloud deployment
were not run in this audit. A prior end-to-end pipeline test passed once and
is retained as historical evidence, not counted among the current suite
totals.

The only measured retrieval benchmark remains the incomplete 250-document,
15-query SciFact smoke against the standalone educational in-memory Java
BM25 library. Live platform endpoints were unavailable and
`BENCHMARK_TOKEN` was not configured; no platform, cache, worker-scaling,
failure-recovery or 100k benchmark is claimed. No resource-intensive
benchmark or full-stack deployment was started.

The overall implementation estimate is **78%**, MVP estimate **84%**,
advanced/optional estimate **38%**, testing-plan completion **60%** and
documentation completeness **80%**, using the explicit rubrics in
[REMAINING_TASKS.md](REMAINING_TASKS.md). These are estimates, not coverage
percentages. Portfolio readiness is **7/10** if positioned as an
experimental local prototype. No verified Critical exploit was established;
production remains blocked by single-tenant authorization, unresolved
cross-store effects, historical dependency-scan findings, no completed
generation migration, and absent HA/cloud/scale evidence.
