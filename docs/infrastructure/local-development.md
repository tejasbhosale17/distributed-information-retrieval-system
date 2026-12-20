# Local Infrastructure

Compose starts the local infrastructure and the Python `document-worker` in the `dev` profile. The Java platform API remains host-run. Configuration follows the approved contracts in `docs/architecture/kafka-topics.md` and `docs/architecture/opensearch-index.md`.

For the independent Prometheus/Grafana monitoring profile, service management
ports, dashboard setup and security notes, see
[observability.md](observability.md).

## Components and local-only access

| Service | Pinned image | Host endpoint | Persistent data |
|---|---|---|---|
| PostgreSQL | `postgres:16.6-alpine` | `127.0.0.1:5433` (override with `POSTGRES_PORT`) | `postgres-data` |
| Kafka (single-node KRaft) | `confluentinc/cp-kafka:7.8.0` (Kafka 3.8) | `localhost:9094` | `kafka-data` |
| OpenSearch | `opensearchproject/opensearch:2.19.1` | `127.0.0.1:9200` | `opensearch-data` |
| Redis | `redis:7.4.1-alpine` | `127.0.0.1:6379` | `redis-data` |
| MinIO | `minio/minio@sha256:14cea493d9a34af32f524e538b8346cf79f3321eff8e708c1e2960462bd8936e` (`RELEASE.2025-09-07T16-13-09Z`) | `127.0.0.1:9000` (S3), `127.0.0.1:9001` (console) | `minio-data` |
| Embedding service | built from `services/embedding-service/Dockerfile` | `127.0.0.1:8081` | `embedding-model-cache` |
| document-worker | built from `workers/document-processing/Dockerfile` | Compose network only | PostgreSQL receipts and fingerprints |

Ports are bound to loopback, not all host interfaces. The Compose bridge network is private to the project. OpenSearch security and Kafka authentication are disabled for this isolated local stack; do not expose these ports to an untrusted network or reuse the development credentials outside local development.

## Prerequisites

- Docker Desktop with the Linux container engine running, or Docker Engine inside WSL 2.
- Docker Compose v2 or later.
- For OpenSearch under Linux/WSL, set the host kernel `vm.max_map_count` to at least `262144` (for example, `sudo sysctl -w vm.max_map_count=262144` in the Docker host/WSL environment).
- The development stack reserves up to about 6 GiB across its service limits, including the 2 GiB CPU embedding service. Docker Desktop should have sufficient memory available. The benchmark profile raises infrastructure limits and is intended for a larger machine.

## Start and stop (Windows PowerShell)

From the repository root:

```powershell
Copy-Item .env.example .env
# Edit .env and replace each local password placeholder.
.\infrastructure\docker\start.ps1
docker compose --env-file .env --profile dev ps
.\infrastructure\docker\stop.ps1
```

Benchmark resource profile:

```powershell
.\infrastructure\docker\start.ps1 -Benchmark
.\infrastructure\docker\stop.ps1 -Benchmark
```

## Start and stop (WSL / Linux shell)

From the repository root:

```sh
cp .env.example .env
# Edit .env and replace each local password placeholder.
sh infrastructure/docker/start.sh
docker compose --env-file .env --profile dev ps
sh infrastructure/docker/stop.sh
```

For the optional benchmark resource profile, pass `benchmark` to both scripts:

```sh
sh infrastructure/docker/start.sh benchmark
sh infrastructure/docker/stop.sh benchmark
```

Shutdown preserves named volumes. To intentionally remove all local state, use `docker compose --env-file .env --profile dev down --volumes` (or use the matching benchmark Compose file/profile). This permanently deletes the local database, Kafka, OpenSearch, Redis and object-storage data.

## Initialization

The `kafka-topics-init` one-shot service creates the eight versioned topics in the architecture contract, with 12 partitions, replication factor 1, seven-day event retention and 30-day dead-letter retention. Set `KAFKA_TOPIC_PARTITIONS` and retention values in `.env` to override local defaults. The document worker waits for PostgreSQL, Kafka topic initialization and the MinIO bucket initializer before starting its consumer.

The `minio-bucket-init` one-shot service uses the Python worker image and AWS SDK to create the configured `DOCUMENTS_BUCKET` bucket and enable versioning. The embedding service downloads the configured immutable multilingual model revision on first start, caches it in the `embedding-model-cache` volume, and becomes ready after its dimension is checked. The `opensearch-init` one-shot service installs the `atomic-document-v2` mapping template, creates `documents-indexer-v2`, and creates the `documents-read` and `documents-write` aliases if absent. These initializers are idempotent for a fresh local deployment; OpenSearch reindexing and alias switching remain operator-controlled workflows.

The read alias created on a fresh deployment filters `deleted=false`; the
write alias is unfiltered and has `is_write_index=true`. Existing aliases are
never changed, including aliases created by older versions of the initializer.
The indexer rejects incompatible aliases; inspect and migrate them explicitly.
The initializer and indexer were also verified together against a disposable
OpenSearch 2.19.1 Testcontainers instance in this review.

## Connectivity checks

After startup, check service health and the initialized resources:

```powershell
docker compose --env-file .env --profile dev ps
docker compose --env-file .env exec -T postgres pg_isready -U retrieval -d retrieval
docker compose --env-file .env exec -T kafka kafka-topics --bootstrap-server localhost:9092 --list
Invoke-RestMethod http://localhost:9200/_cluster/health
Invoke-RestMethod http://localhost:9200/_alias/documents-read,documents-write
Invoke-RestMethod http://localhost:8081/health/ready
Invoke-RestMethod http://localhost:8081/v1/model
docker compose --env-file .env exec -T redis sh -c 'REDISCLI_AUTH="$REDIS_PASSWORD" redis-cli ping'
Invoke-WebRequest http://localhost:9000/minio/health/ready
```

The MinIO console is available at `http://localhost:9001`; use `MINIO_ROOT_USER` and `MINIO_ROOT_PASSWORD` from `.env`. Kafka clients running on the host use `localhost:9094`; containers on the Compose network use `kafka:9092`.

## Configuration and security

- `.env.example` contains local-only placeholders. Keep real `.env` files out of source control; the repository `.gitignore` already ignores `.env` and `.env.*` while explicitly allowing `.env.example`.
- Compose requires PostgreSQL, Redis and MinIO credentials to be set in `.env`; do not commit actual secrets.
- PostgreSQL and Redis data, Kafka logs, OpenSearch data and MinIO objects use named Docker volumes. Container restarts and ordinary `down` preserve this state.
- Every service has a health check and CPU/memory limits. Benchmark overrides raise the resource limits and JVM heaps; they do not enable multi-node durability or represent production sizing.
- The embedding service uses a CPU-only PyTorch build, with a 2 GiB dev limit (3 GiB benchmark limit). Its first start downloads the pinned model and therefore needs external model-registry access. Existing data volumes created with the earlier `documents-v1-000001` mapping are not upgraded or repointed automatically; follow ADR 0006 to create a fresh vector index and switch aliases after validation.
- Kafka has one broker and replication factor 1; OpenSearch has one node and no replicas. This local setup is not highly available and does not provide production durability guarantees.
- Container tags are pinned to the architecture baseline. Review and update versions deliberately alongside compatibility and vulnerability validation.

## Validation status

On 2026-12-18, the full dev stack was started and its PostgreSQL, Kafka, MinIO,
Redis and OpenSearch connectivity was verified. The document worker joined
`document-worker-v1`; topic and bucket initialization completed. That stack is
not currently running.

On 2026-12-20, both Compose configurations validated successfully with:

```powershell
docker compose --env-file .env.example --profile dev config --quiet
docker compose --env-file .env.example -f compose.yaml -f compose.benchmark.yaml --profile benchmark config --quiet
```

The CPU embedding image built and the service became healthy after loading the
pinned model. Real query and 16-text batch requests returned finite normalized
384-dimensional vectors. The Java indexing integration test passed against
OpenSearch 2.19.1, and its temporary index was removed. The OpenSearch
initializer created the `atomic-document-v2` template/index. Existing
`documents-read`/`documents-write` aliases still point at
`documents-v1-000001`; no alias was switched. OpenSearch and embedding service were started for these checks and then
stopped; PostgreSQL, Kafka, MinIO, Redis and the worker were not running.

The worker tests reported **35 passed, 1 skipped**. Embedding API/configuration
tests reported **5 passed** and the actual model smoke test **1 passed**. The
live authenticated Java-ingestion-to-processed-event pipeline was not rerun
because no platform API URL/JWT was configured. Start PostgreSQL and apply the
Flyway worker migration, start Kafka/MinIO and the Java services, and complete
the explicit alias migration before validating full document indexing.

OpenSearch 2.19.1 previously rejected Elasticsearch's `flattened` mapping
type. The older bootstrap schema used OpenSearch's `flat_object`; the current
`atomic-document-v2` mapping uses the Java indexer's index-disabled metadata
object and nested chunk vectors. The Compose MinIO image remains pinned to the
locally verified digest
`minio/minio@sha256:14cea493d9a34af32f524e538b8346cf79f3321eff8e708c1e2960462bd8936e`
(`RELEASE.2025-09-07T16-13-09Z`); pulling that digest from a registry was not
verified. A one-shot initializer can exit 0 while `docker compose up --wait`
returns 1; inspect its exit state and health checks separately.
