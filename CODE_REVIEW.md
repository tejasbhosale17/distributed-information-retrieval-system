# Architecture and production-readiness review

Reviewed 2026-12-20. This is a local-development system, **not production
ready**. Severity reflects impact if deployed beyond its documented trusted,
single-node environment. Findings describe code paths and operational risks;
they are not claims of independently demonstrated exploitation.

## Critical

No critical defect was established in this review. This is not a security
certification or a complete vulnerability assessment.

## High

### H1: stale attempts can affect S3 and Kafka — open

- **Evidence:** [worker pipeline](workers/document-processing/src/document_worker/pipeline.py)
  writes an artifact and publishes to Kafka outside the PostgreSQL lease
  transaction; [store](workers/document-processing/src/document_worker/store.py)
  fences only database writes. [Indexer](services/indexing-service/src/main/java/com/retrieval/indexing/OpenSearchIndex.java)
  uses strict external document versions, not attempt versions.
- **Impact:** after a lease expires, an already-in-flight old attempt can
  overwrite the shared artifact for the same input or publish a completion
  that wins the same-version index write. Attempt IDs and database fencing do
  not prevent those side effects.
- **Fix:** design durable, attempt-specific immutable artifacts and a
  transactionally fenced publication/index-acceptance protocol; handle
  replay, same-version conflicts and crashes across all stores.
- **Regression:** pause an old attempt during S3 write and Kafka publication,
  expire/reclaim its lease, finish a new attempt, then release the old
  attempt; assert the canonical artifact, index and status cannot regress.
  Existing tests do not establish this guarantee.

### H2: observer can prevent fingerprint persistence — open

- **Evidence:** the worker publishes a completion before calling `store.record`
  in [pipeline.py](workers/document-processing/src/document_worker/pipeline.py).
  The [control observer](services/platform-api/src/main/java/com/retrieval/platform/control/ControlPlaneService.java)
  can first advance the state and clear its token; `record` requires a live
  `PROCESSING` lease. Redelivery of an already-advanced job records
  `ALREADY_ADVANCED` without a fingerprint.
- **Impact:** timing can leave a completed indexed document without a
  fingerprint, so later exact and near-duplicate matches may be missed.
- **Fix:** redesign the completion/receipt handoff with durable publication
  and fencing so completion cannot invalidate a legitimate pending
  fingerprint transaction; retain at-least-once recovery on every crash
  boundary. Do not merely move the receipt before Kafka publication.
- **Regression:** coordinate real worker and observer transactions so both
  processing and index completion precede fingerprint persistence; verify
  the fingerprint survives, redelivery is safe, and failed publication
  cannot lose a document.

### H3: local security and dependency posture — open

- **Evidence:** [Compose](compose.yaml), [Kubernetes guide](docs/infrastructure/kubernetes-local.md)
  and [search guide](services/search-service/README.md) describe single-node,
  partly unauthenticated or plaintext dependencies and scope-wide access to
  all documents. [Ingestion guide](docs/infrastructure/ingestion-service.md)
  documents missing distributed rate limiting and pre-deserialization JSON
  body limits. Historical dependency scans in [status](PROJECT_STATUS.md)
  reported advisories and high/critical SBOM findings; those scans were not
  rerun here and are not proof that each finding is exploitable.
- **Impact:** exposing this local topology or using it for mutually untrusted
  tenants risks unauthorized access or resource exhaustion; dependency
  exposure remains unresolved.
- **Fix:** establish production trust boundaries, TLS and authenticated
  dependencies, tenant/document authorization where required, ingress body and
  rate limits, secrets management, and upgrade or explicitly disposition
  current scan findings.
- **Regression:** deployment security tests for denied cross-tenant access,
  oversized bodies, rate limits, TLS/credential failures and a clean,
  reproducible dependency scan.

### H4: unfiltered initializer alias prevented fresh indexer startup — fixed

- **Evidence:** [initializer](infrastructure/docker/opensearch/init-opensearch.sh)
  previously omitted the filter required by
  [indexer alias validation](services/indexing-service/src/main/java/com/retrieval/indexing/OpenSearchIndex.java).
- **Impact:** fresh infrastructure initialization could create an alias that
  the indexer refuses, blocking indexing.
- **Fix:** create `documents-read` with `deleted=false`; preserve existing
  aliases and require explicit migration when incompatible.
- **Regression:** [initializer tests](infrastructure/docker/opensearch/test_init_opensearch.py)
  check both alias requests, existing-alias preservation and error handling.
  A [container integration test](services/indexing-service/src/test/java/com/retrieval/indexing/OpenSearchIntegrationTest.java)
  also ran the initializer against OpenSearch 2.19.1 and verified indexer
  provisioning accepts the resulting aliases.

### H5: platform JWT expiration was optional — fixed

- **Evidence:** the platform relied on Spring's default timestamp validator,
  which accepts a correctly signed token without `exp`. A signed-token
  reproduction failed before the change.
- **Impact:** otherwise valid scoped tokens lacking expiration could remain
  usable indefinitely.
- **Fix:** [platform security configuration](services/platform-api/src/main/java/com/retrieval/platform/ingestion/InfrastructureConfiguration.java)
  requires `exp` while retaining signature, issuer, timestamp and audience
  validation and lazy discovery.
- **Regression:** [JWT test](services/platform-api/src/test/java/com/retrieval/platform/ingestion/JwtValidationTest.java)
  exercises valid, missing/expired `exp`, missing/wrong audience, wrong issuer
  and invalid-signature tokens.

### H6: lost indexing completion left jobs stuck — fixed, live retry unverified

- **Evidence:** processing completion previously cleared `lease_expires_at`
  while the recovery query required it. An integration regression reproduced
  the missing indexing deadline.
- **Impact:** a permanently lost completion or DLT could leave a job in
  `INDEXING` indefinitely.
- **Fix:** [control plane](services/platform-api/src/main/java/com/retrieval/platform/control/ControlPlaneService.java)
  sets a configurable deadline and atomically enqueues a fresh event on
  expiry, bounded by the job attempt limit; legacy null-deadline jobs are
  also considered. An absent source outbox event fails the transaction.
- **Regression:** [integration tests](services/platform-api/src/test/java/com/retrieval/platform/ingestion/IngestionIntegrationTest.java)
  cover deadline creation, new event identity/version, repeated recovery,
  exhaustion and rollback. The complete worker-to-index timeout retry has not
  been exercised; timeout selection must exceed expected queue delay.

## Medium

### M1: duplicate detection is best effort and scales linearly

- **Evidence:** [fingerprint lookup](workers/document-processing/src/document_worker/store.py)
  scans SimHash candidates and concurrent workers can both query before
  either persists a fingerprint.
- **Impact:** concurrent duplicates can be missed and near-duplicate lookup can
  become a processing bottleneck as the corpus grows; this is in addition to
  H2.
- **Fix:** define exact-match concurrency semantics, serialize or uniquely
  claim exact hashes as appropriate, and use a measured approximate candidate
  index for SimHash.
- **Regression:** barrier-synchronized identical documents and a representative
  corpus-size latency/load benchmark.

### M2: cached results and index migrations need operator coordination

- **Evidence:** [search guide](services/search-service/README.md) documents
  TTL-bounded update/delete staleness and explicit index-generation rotation;
  [control plane](docs/infrastructure/control-plane.md) reindexes only the
  active index and reconciliation examines only a bounded first page.
- **Impact:** stale search results persist until TTL expiry; a partial
  reconciliation or improperly coordinated alias switch can miss documents or
  serve an old generation.
- **Fix:** add cursor-based complete reconciliation and coordinated generation
  switching/invalidation or keep caching disabled where freshness is required.
- **Regression:** update/delete with cache populated, alias switch across
  multiple search instances, and corpus larger than one reconciliation page.

### M3: throughput, quality and recovery are not production characterized

- **Evidence:** [outbox relay](services/platform-api/src/main/java/com/retrieval/platform/outbox/OutboxRelay.java)
  sends at most one event per poll while holding a row lock. [benchmark report](BENCHMARK_REPORT.md)
  contains only a 250-document standalone library smoke, not platform results.
- **Impact:** default throughput, 100k-scale ingestion, distributed worker
  scaling, real retrieval quality and outage recovery cannot be inferred.
- **Fix:** run isolated, reproducible platform benchmarks with relevance
  judgments and fault injection before tuning batching or deployment sizing.
- **Regression:** record raw BM25/semantic/hybrid, cache, scaling, batch-size
  and recovery runs with resource and environment metadata.

### M4: resource and deployment limits need real validation

- **Evidence:** the [local Kubernetes topology](docs/infrastructure/kubernetes-local.md)
  co-locates multiple services and cannot scale them independently; manifests
  have only been rendered and schema-checked. The worker caps raw and
  serialized processed documents, and the 128-token embedding model truncates
  longer chunks.
- **Impact:** resource contention, unavailable scaling and truncation can
  affect availability or recall. Kubernetes and cloud behavior remain unknown.
- **Fix:** validate isolated deployment under load, establish per-service TLS
  and storage boundaries, measure memory and tune chunk/model selection.
- **Regression:** full deployment rollout, probes, restart/failover and
  long-document relevance tests.

## Low

### L1: Windows checkouts can alter shell-script line endings — fixed

- **Evidence:** a Windows Git configuration with `core.autocrlf=true` can
  check out `.sh` scripts with CRLF.
- **Impact:** shell entrypoints can fail under WSL or Linux containers.
- **Fix:** [.gitattributes](.gitattributes) requires LF for shell scripts.
- **Regression:** check out on Windows with autocrlf enabled and execute
  startup/initializer scripts in a Linux shell.

## Verification

The final Java reactor `verify` passed **96 tests, 4 skipped**. Worker:
**39 passed, 1 skipped**; RAG: **25 passed**; embedding API in a temporary
container with separately installed test dependencies: **5 passed, 1 skipped**
(not a fresh locked CI environment); initializer: **3 passed**; benchmark
harness: **9 passed**. The embedding model and authenticated live worker
pipeline were not rerun. Dev, benchmark and isolated benchmark Compose
configuration, actionlint, and three Kubernetes overlay schema checks passed.
Focused tests also passed **24 platform and 2 OpenSearch cases**, including
the fresh-container initializer and additional legacy-deadline coverage.
No Kubernetes deployment, current vulnerability scan, live benchmark or
full-pipeline indexing-timeout recovery was performed. See
[status](PROJECT_STATUS.md) and [benchmark report](BENCHMARK_REPORT.md).
