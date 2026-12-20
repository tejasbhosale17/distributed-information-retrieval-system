# Distributed information retrieval platform

An experimental, single-tenant Java/Python document ingestion and hybrid
search platform. **Not production ready:** see [review](CODE_REVIEW.md) and
[project status](PROJECT_STATUS.md) for unresolved correctness, security and
deployment risks.

## Architecture

```mermaid
flowchart LR
  Client --> API[Java ingestion API]
  API --> PG[(PostgreSQL and outbox)]
  API --> S3[(S3 / MinIO)]
  PG --> Kafka[Kafka]
  Kafka --> Worker[Python processing worker]
  Worker --> S3
  Worker --> Embed[CPU embedding service]
  Worker --> Kafka
  Kafka --> Indexer[Java indexer]
  Indexer --> S3
  Indexer --> OS[(OpenSearch)]
  Indexer --> Kafka
  Kafka --> API
  Client --> Search[Java search API]
  Search --> OS
  Search --> Embed
  Search -. optional .-> Redis[(Redis cache)]
  Client -. optional .-> RAG[RAG service]
  RAG --> Search
  RAG --> LLM[Configured LLM provider]
```

Ingestion stores versioned source documents and an outbox event; workers
extract text, chunk, fingerprint and embed it. The indexer writes versioned
documents and tombstones. Search supports BM25, semantic retrieval and RRF
hybrid ranking. Kafka delivery is **at least once**, not exactly once.
The RAG service is optional and citation IDs do not prove factual accuracy.
See [architecture](ARCHITECTURE.md) and [event contracts](docs/architecture/kafka-topics.md).

## Local setup

Requirements: Java 21, Python 3.11, Docker/Compose and sufficient RAM.
An actual OIDC issuer and appropriately scoped short-lived bearer tokens are
required; none are supplied. Docker's dev stack can use roughly 6 GiB in
configured limits. On Linux/WSL configure `vm.max_map_count` as documented.
These dependencies disable security for local use: never expose them publicly.

PowerShell from the repository root:

```powershell
Copy-Item .env.example .env
# Replace local password placeholders in .env.
.\infrastructure\docker\start.ps1
docker compose --env-file .env --profile dev ps
```

WSL/Linux:

```sh
cp .env.example .env
# Replace local password placeholders in .env.
sh infrastructure/docker/start.sh
docker compose --env-file .env --profile dev ps
```

Then configure and start the host-run
[platform API](docs/infrastructure/ingestion-service.md),
[indexer](services/indexing-service/README.md) and
[search service](services/search-service/README.md). Export configuration in
their shell; Spring does not automatically load `.env`. The platform applies
database migrations needed by the worker. Use distinct ports for the platform
and search (for example 8080 and 8083). First model startup downloads the
pinned embedding model. Existing incompatible OpenSearch aliases are never
repointed automatically. One-shot initializers can make `up --wait` report
failure after they exit successfully; inspect their exit status and the
remaining service health.

Stop without deleting persistent volumes:

```powershell
.\infrastructure\docker\stop.ps1
```

WSL/Linux: `sh infrastructure/docker/stop.sh`. Detailed startup,
connectivity checks, benchmark profile and caveats are in
[local infrastructure](docs/infrastructure/local-development.md). The
[Kind deployment](docs/infrastructure/kubernetes-local.md) has only been
schema-validated, not deployed; AWS/EKS is not provided or verified.

## API examples

Use real tokens with `documents.write` and `search.read`; do not commit them.
In PowerShell:

```powershell
$headers = @{ Authorization = "Bearer $env:ACCESS_TOKEN"; 'Idempotency-Key' = 'example-1' }
$body = @{ title = 'Example'; source = 'local'; mimeType = 'text/plain'; content = 'distributed search' } | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri 'http://localhost:8080/api/v1/documents' -Headers $headers -ContentType 'application/json' -Body $body

$searchHeaders = @{ Authorization = "Bearer $env:ACCESS_TOKEN" }
Invoke-RestMethod -Method Post -Uri 'http://localhost:8083/api/v1/search' -Headers $searchHeaders -ContentType 'application/json' -Body '{"query":"distributed search","mode":"HYBRID","size":10}'
```

HTTP 202 means the database accepted the document, not that it is already
searchable. Use the returned status URL and appropriate read scope. For
optional answer generation see [RAG setup](ai/rag-service/README.md).

## Verification and benchmarks

The 2026-12-20 default Java reactor `verify` passed **96 tests, with 4
external-service tests skipped**. Worker tests: **39 passed, 1 skipped**;
RAG: **25 passed**; embedding API: **5 passed, 1 model smoke skipped**.
Focused tests also passed **24 platform and 2 indexer cases**, including
the actual initializer against disposable OpenSearch.
Compose configurations and Kubernetes schema checks passed; no Kubernetes
runtime deployment or complete live pipeline was rerun in this review.
Details and test prerequisites are in [project status](PROJECT_STATUS.md).

The only measured SciFact run indexed **250 documents** and queried **15**
using the standalone in-memory educational BM25 library. First-pass p50/p95
were **0.458/2.247 ms** and nDCG@10 was **0.8412** for this conditional
sample. These are **not platform, OpenSearch or production performance
results**. Live hybrid, scaling, cache and 100k comparisons are unavailable.
See [benchmark report](BENCHMARK_REPORT.md) and [raw results](benchmarks/results/scifact-smoke-final-20261220/run.json).

## Engineering decisions and limitations

- PostgreSQL outbox and version-fenced OpenSearch writes favor replayability
  over exactly-once claims. Cross-store stale-attempt fencing and a
  fingerprint race remain unresolved.
- Search is single-tenant. Redis caching is opt-in and may return stale
  updates/deletes until TTL expiry; alias switches require coordinated cache
  generation rotation.
- The pinned multilingual CPU model produces 384-dimensional vectors but has
  a 128-token maximum sequence length. Retrieval quality has not been
  benchmarked on the live platform.
- Local Kafka and OpenSearch are single-node without HA. RAG treats retrieved
  text as untrusted but cannot eliminate prompt injection or establish
  claim-level support.
- CI, metrics and dashboards are configured; current dependency advisories,
  Kubernetes execution and production hardening remain outstanding.
