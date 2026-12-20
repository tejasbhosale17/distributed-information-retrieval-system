# Production-readiness code review

Reviewed: 2026-12-20

## Executive summary

The system has a coherent modular architecture and meaningful at-least-once, version-fenced recovery mechanics. It is not production-ready: unresolved cross-store recovery, single-node infrastructure assumptions, limited authorization, incomplete reconciliation and absent live distributed benchmarks are the main gaps.

## Critical findings

No independently verified exploit or code-path vulnerability was established. This is not a security certification or production deployment audit.

## High findings

| ID | Status | Finding | Affected files | Impact | Fix and regression test |
|---|---|---|---|---|---|
| H1 | Fixed — live stale-side-effect replay remains unverified | In-flight stale worker attempts could publish shared artifacts/completions after losing their lease. | `workers/document-processing/src/document_worker/{events.py,pipeline.py,settings.py,store.py}`; `services/indexing-service/src/main/java/com/retrieval/indexing/{DocumentProcessor.java,OpenSearchIndex.java}` | Stale artifacts or same-version index writes could survive. | Attempt-specific completion IDs and artifact keys were added. Kafka sends now have application-level deadlines. External OpenSearch versions now encode canonical version plus bounded job attempt. Python and Java regressions cover distinct attempts and monotonic external versions. A crash-release race with real Kafka/S3 remains untested. |
| H2 | Fixed | Control receipts were inserted before state/attempt validation. | `ControlPlaneService.java`; `IngestionIntegrationTest.java` | One unmatched event could suppress a later valid redelivery. | Receipt insertion now follows job/version/attempt validation. Added unmatched-event-then-valid-redelivery regression. |
| H3 | Fixed | Status omitted actual lease and worker retry fields. | `IngestionService.java`; `IngestionIntegrationTest.java` | Operators could not distinguish lease expiry or worker retry from outbox retry. | Status now reports actual lease expiry, retry time and job/outbox error fallback. Added a lease/retry-field integration test. |
| H4 | Fixed | Concurrent index/alias startup could race. | `OpenSearchIndex.java`; `OpenSearchIndexTest.java` | Two replicas could fail provisioning. | Already-created physical indexes and aliases are revalidated/tolerated. Unit tests cover versioned alias/bulk behavior. Concurrent real replicas remain untested. |
| H5 | Open | S3/MinIO writes are outside PostgreSQL transactions and there is no orphan sweeper. | `IngestionService.java`; `S3ObjectStorage.java`; migrations | Database failure or crash after upload can leave unreachable objects. | Add a durable object-upload state or compensating cleanup transaction/job and a DB-failure-after-put test. |
| H6 | Open | JWT, ingestion and search authorization is single-tenant/scope-wide. | platform/search/security configuration; RAG API; Compose/Kubernetes | Cross-document authorization and multi-tenant isolation are absent. | Add tenant/document ownership and policy checks, private metrics and TLS. Test cross-tenant denial and oversized/rate-limited bodies. |

## Medium findings

| ID | Finding | Impact | Suggested fix / regression |
|---|---|---|---|
| M1 | Reconciliation examines only a bounded first PostgreSQL page and does not list OpenSearch-only documents. | Drift outside the page or extra index documents may remain unseen. | Cursor/keyset pagination and bounded OpenSearch-only enumeration; test a corpus larger than one reconciliation page. |
| M2 | Redis stale data is TTL-led rather than document-invalidated. | Updates/deletes can remain visible until expiry or generation rotation. | Version-aware invalidation or explicit purge/shorter TTL; test update/delete after cache population. |
| M3 | Status has no confirmed latest-indexed version. | Clients cannot tell whether the canonical version is searchable. | Add a durable indexed-version state updated after confirmed completion and expose it in status. |
| M4 | In-flight completion/DLT and OpenSearch indexing are outside PostgreSQL transactions. | Timeout and crash windows can duplicate or delay completion. | Keep attempt fencing and reconciliation, but add bounded indexing-stage recovery and a live worker-index timeout test. |
| M5 | Outbox relay processes one event per poll and holds one row lock. | Bulk publication throughput may bottleneck. | Publish bounded batches while preserving per-document ordering; benchmark large outbox queues. |
| M6 | Search/reconciliation response bodies can differ in bounds. | Oversized/stalled reconciliation responses can consume resources. | Apply the search service's limited subscriber/deadline pattern to reconciliation. |
| M7 | RAG forwards caller bearer tokens but does not authenticate itself. | RAG is a pass-through; ingress identity is not enforced. | Add issuer/audience validation or mTLS/service identity and test unauthorized access. |
| M8 | The educational BM25 benchmark is not a live distributed benchmark. | Platform, cache and 100k performance remain unknown. | Keep current smoke isolated and run live BM25/semantic/hybrid benchmarks with raw machine-readable output. |

## Low findings

- Metrics endpoints are primarily network-isolated rather than authenticated; restrict them in deployment.
- The local Compose topology is intentionally plaintext/single-node and must not be presented as HA.
- CI dependency scans have been configured but advisories remain outstanding and must be dispositioned.
- Arbitrary metadata/date filtering and physical index-generation alias switching remain outside the implemented MVP.

## Positive findings

- PostgreSQL owns document versions, jobs, history and outbox in explicit transactions.
- Kafka keys are document IDs and event payloads carry versions and attempt fences.
- OpenSearch uses strict external versions and tombstones to prevent older canonical versions overwriting newer versions.
- Worker leases fence PostgreSQL receipt/fingerprint writes and stale tokens cannot renew or record state.
- Search validates embedding identity, vector dimension/norm, response structure and dependency boundaries.
- Redis cache keys include effective parameters, subject, scopes, model identity and explicit generation.
- Testcontainers and live pipeline tests exercise real PostgreSQL/Kafka/MinIO/OpenSearch/Redis behavior in the available environment.

## Verified final test state

- Java root reactor: **99 passed, 4 skipped, 0 failed**.
- Platform API integration suite: **25 passed** after adding the status and unmatched-control regressions.
- Indexer targeted suite: **16 passed** after attempt-encoded external-version changes.
- Worker suite: **40 passed, 1 skipped**.
- RAG suite: **25 passed** in a temporary locked environment.
- Live end-to-end pipeline: **1 passed, 0 failed** after rerun with the verified MinIO digest and pinned local embedding service.
- Kubernetes manifests and benchmark harness were previously schema/config validated, not runtime deployed.

## Resource and performance conclusions

No sustained ingestion throughput, 100k-scale, cache-hit latency or worker-scalability measurements are claimed. The only measured SciFact result is for the standalone in-memory educational library on 250 documents and must not be presented as an OpenSearch or distributed-platform result.
