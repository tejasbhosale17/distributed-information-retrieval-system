# Resume-Ready Project Achievements

Audit date: 2026-12-20

## Three concise bullets

- Built a modular Java/Python document-ingestion and hybrid-search prototype
  using PostgreSQL, Kafka, S3-compatible storage and OpenSearch, with durable
  outbox events, immutable document versions and at-least-once recovery.
- Implemented a Python processing pipeline for text/JSON/HTML/PDF extraction,
  normalization, chunking, SHA-256/SimHash deduplication and pinned CPU
  multilingual embeddings, then indexed versioned documents and tombstones.
- Added authenticated BM25, vector ANN and Reciprocal Rank Fusion search,
  optional generation-scoped Redis caching and a tested control plane for
  replay, DLT inspection and job-state tracking.

Use "prototype" and do not imply production deployment, HA, exactly-once
delivery or 100k-scale performance.

## Four detailed bullets

- Designed and implemented five core deployable services plus an optional
  FastAPI RAG service. Java Spring Boot APIs accept JSON/multipart and bulk
  document operations; PostgreSQL owns versions/jobs/outbox, S3-compatible
  storage holds raw/processed artifacts, and Kafka transports versioned events.
- Built an asyncio Python Kafka consumer with bounded document/extraction/PDF
  limits, document-language detection, token chunks, exact SHA-256 and
  persistent SimHash matching. It uses
  `sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2` at a pinned
  revision to generate normalized 384-D vectors on CPU.
- Implemented Java OpenSearch indexing with nested vector chunks, strict
  external document versions, tombstones, bounded bulk retries and completion
  events. The search API supports BM25, approximate vector retrieval, hybrid
  RRF, indexed-field filters and an optional TTL Redis cache.
- Added durable job state, retries, leases, DLT inspection, replay,
  pause/resume and bounded reconciliation. Current audit validation passed
  181 tests across separate suites (6 skipped, 0 failed); one previously
  recorded end-to-end Testcontainers run passed. The system remains a
  single-tenant local prototype with incomplete cross-store fencing and no
  Kubernetes/cloud deployment.

## Technology stack

- Java 21, Spring Boot 3.5, Maven, Spring JDBC, Flyway, Micrometer/Actuator.
- Python 3.11, FastAPI, asyncio Kafka client, Pytest, sentence-transformers,
  PyTorch CPU, NumPy.
- Apache Kafka in KRaft mode, PostgreSQL 16, OpenSearch 2.19, Redis 7,
  MinIO/S3-compatible storage.
- Docker Compose; Kubernetes/Kustomize manifests and GitHub Actions CI
  configuration.
- Prometheus, Grafana, Kafka exporter.
- BEIR SciFact dataset and a separate in-memory Java BM25 educational module.

## Verified quantitative achievements

- Current audit automated suites: 187 reported test results, 181 passed,
  6 skipped, 0 failed. Suite totals are not deduplicated unique tests.
- Historical end-to-end integration: one Testcontainers pipeline test passed;
  it covered authenticated ingestion, processing, real model vectors,
  indexing, keyword/semantic/hybrid search, Redis cache hit, update/delete
  and stale-event replay. It was not rerun in this audit.
- Educational-only benchmark: 250 sampled SciFact documents indexed in
  0.1260 s; 15 conditional queries; first-pass p50/p95/p99 of
  0.458/2.247/3.163 ms; nDCG@10 0.8412. This was an in-memory Java library,
  not OpenSearch or the distributed service.
- Historical single-batch embedding observation: 16 short texts in 84 ms
  (~190 texts/s); model process peak RSS about 794 MiB. This is not sustained
  throughput.
- Local Kubernetes manifests: 64 rendered resource instances across three
  overlays passed strict schema validation; no cluster deployment was tested.

## Professional project description

An experimental distributed information retrieval platform that accepts
versioned documents, stores source objects, processes Kafka events into
normalized chunks and multilingual embeddings, indexes them in OpenSearch,
and serves BM25, semantic and hybrid search. PostgreSQL outbox/job state,
leases, retries, DLTs and operational APIs make failure handling explicit.
The repository includes local infrastructure, tests, monitoring and
deployment manifests. It is not production-ready: local dependencies are
single-node, authorization is single-tenant, some cross-store failure windows
remain, and live platform performance has not been measured.

## 60-second technical interview explanation

“I built a local distributed search prototype around explicit data ownership.
The Java platform API stores document metadata, versions and an outbox in
PostgreSQL and puts raw bytes in S3-compatible storage. Kafka delivers
versioned events at least once to an async Python worker, which extracts and
normalizes text, chunks it, deduplicates by SHA-256 and SimHash, and generates
384-dimensional vectors with a pinned CPU multilingual model. A Java indexer
validates the artifact and uses strict external versions and tombstones in
OpenSearch. The search API combines OpenSearch BM25 and approximate vector
retrieval with Reciprocal Rank Fusion; Redis caching is opt-in and TTL-based.
The control plane tracks job state, retries, leases, dead letters and replay.
I validated the modules with Java/Python tests and a prior Testcontainers
end-to-end run. I would not call it production-ready: stale in-flight
cross-store effects, single-tenant access control, cache freshness and
platform-scale performance are still open, and the only completed benchmark
is a small educational-library smoke.”

See [PERFORMANCE_AUDIT.md](PERFORMANCE_AUDIT.md) and
[SECURITY_AUDIT.md](SECURITY_AUDIT.md) before using any metrics or deployment
claims.
