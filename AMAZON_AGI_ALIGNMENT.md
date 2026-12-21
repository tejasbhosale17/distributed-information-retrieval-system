# Amazon AGI Technical Alignment

Audit date: 2026-12-20

This is a project-to-role technical mapping, not a hiring assessment or claim
of production experience. Scores reflect evidence in this repository and are
not company ratings. Overall score is the mean of the 16 area scores:
105/16 = **6.6/10**.

| Engineering area | Score / 10 | Implemented evidence | Verification and remaining gap |
|---|---:|---|---|
| High-throughput data pipelines | 7 | PostgreSQL outbox, partitioned Kafka topics, asynchronous Python worker, Java indexer and batch OpenSearch writes. | Testcontainers and historical E2E; no measured platform throughput, backlog curve or capacity target. |
| Feature extraction | 7 | Text, JSON, HTML and PDF parsing; normalization, language identification, chunking and embedding. | Worker tests and historical real pipeline; extraction quality/fuzzing across broad corpora is not measured. |
| Information retrieval | 8 | BM25, semantic ANN and hybrid retrieval, filters and ranking APIs. | Live integrated search passed historically; live BEIR retrieval comparison is unavailable. |
| Search ranking algorithms | 7 | OpenSearch BM25 and Reciprocal Rank Fusion; educational Java TF-IDF, BM25 and phrase matching. | Algorithm tests and educational fixture; no tuned ranking or production relevance evaluation. |
| Efficient data structures | 7 | Immutable postings/positions, per-term maps, heap-based Top-K; document worker chunk batches. | Unit/fixture tests; no large-corpus memory or asymptotic benchmark. |
| Indexing techniques | 7 | OpenSearch bulk requests, nested chunk vectors, strict external versions, tombstones and filtered aliases. | Indexer tests and E2E; v1-to-v2 generation migration and full corpus reconciliation remain. |
| Distributed systems | 7 | Kafka at-least-once event flow, transactional outbox, leases, receipts, version fences and durable job states. | Several replay/outage tests; cross-store in-flight side effects and HA guarantees are unresolved. |
| Search performance optimization | 6 | Candidate bounds, BM25/ANN legs, RRF, Redis TTL cache, deadlines and response-size limits. | Cache hit was seen in historical E2E; no service latency/QPS/cache comparison. |
| ML model integration | 6 | CPU sentence-transformer with pinned multilingual model revision, normalized 384-D vectors and dimension checks. | Actual vectors were generated historically; no live-platform retrieval-quality, drift or model comparison. |
| Control-plane systems | 8 | Durable job/history APIs, replay, DLT inspection, pause/resume, reindex, reconciliation and stats. | Java integration tests; full outage, audit-trail and multi-tenant operations remain. |
| Incremental updates and freshness | 7 | Immutable versions, update/delete events, strict index versions and tombstones. | Historical E2E verified update/delete; cache may remain stale until TTL and alias generation is manual. |
| Streaming algorithms | 5 | Kafka consumer processing, per-document keys, retries and streaming completions. | Event pipeline is tested; no streaming aggregation/windowing or online algorithm is implemented. |
| Document deduplication | 7 | SHA-256 exact detection and persistent SimHash near-duplicate matching. | Unit/integration coverage exists; large-scale recall, index cost and false-positive rates not measured. |
| Fault tolerance | 6 | Outbox retries, manual offsets, bounded worker/indexer retries, DLTs, lease recovery and replay. | Selected disposable-service failures verified; PostgreSQL outage, natural lease expiry, stale external effects and multi-node failover remain. |
| Operational monitoring | 6 | Prometheus exporters, application metrics, Grafana dashboards, structured logs and correlation IDs. | Synthetic Kafka lag was displayed historically; full dashboard coverage, alerting and production retention are not verified. |
| Scalability | 4 | Partitioned topics and consumer-group design permit more workers in principle; resource limits are configurable. | No 2/4-worker test, HPA, multi-node deployment or 100k benchmark. Local K8s core services share one Pod. |

## Resume/interview use

Strongest technically defensible topics are end-to-end ingestion/index/search
design, at-least-once recovery semantics, version-aware indexing, retrieval
algorithms, bounded CPU model integration, Redis cache tradeoffs and deliberate
documentation of failure windows. Present this as a local prototype, not a
production service. Quantitative claims should be limited to test counts and
the narrowly scoped educational SciFact smoke in
[RESUME_ACHIEVEMENTS.md](RESUME_ACHIEVEMENTS.md).

The next evidence that would most increase relevance is a reproducible live
BEIR benchmark, multi-worker scaling and fault recovery measurements, plus
resolution of stale-attempt and cache freshness issues. Do not claim
high-throughput, high-availability, exactly-once, online streaming analytics
or production relevance gains without those results.
