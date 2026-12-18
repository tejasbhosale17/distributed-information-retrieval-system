# Local Infrastructure

Compose starts the local infrastructure and the Python `document-worker` in the `dev` profile. The Java platform API remains host-run. Configuration follows the approved contracts in `docs/architecture/kafka-topics.md` and `docs/architecture/opensearch-index.md`.

## Components and local-only access

| Service | Pinned image | Host endpoint | Persistent data |
|---|---|---|---|
| PostgreSQL | `postgres:16.6-alpine` | `127.0.0.1:5433` (override with `POSTGRES_PORT`) | `postgres-data` |
| Kafka (single-node KRaft) | `confluentinc/cp-kafka:7.8.0` (Kafka 3.8) | `localhost:9094` | `kafka-data` |
| OpenSearch | `opensearchproject/opensearch:2.19.1` | `127.0.0.1:9200` | `opensearch-data` |
| Redis | `redis:7.4.1-alpine` | `127.0.0.1:6379` | `redis-data` |
| MinIO | `minio/minio@sha256:14cea493d9a34af32f524e538b8346cf79f3321eff8e708c1e2960462bd8936e` (`RELEASE.2025-09-07T16-13-09Z`) | `127.0.0.1:9000` (S3), `127.0.0.1:9001` (console) | `minio-data` |
| document-worker | built from `workers/document-processing/Dockerfile` | Compose network only | PostgreSQL receipts and fingerprints |

Ports are bound to loopback, not all host interfaces. The Compose bridge network is private to the project. OpenSearch security and Kafka authentication are disabled for this isolated local stack; do not expose these ports to an untrusted network or reuse the development credentials outside local development.

## Prerequisites

- Docker Desktop with the Linux container engine running, or Docker Engine inside WSL 2.
- Docker Compose v2 or later.
- For OpenSearch under Linux/WSL, set the host kernel `vm.max_map_count` to at least `262144` (for example, `sudo sysctl -w vm.max_map_count=262144` in the Docker host/WSL environment).
- The development stack reserves up to about 4 GiB across its service limits, including the Python worker. Docker Desktop should have sufficient memory available. The benchmark profile raises infrastructure limits and is intended for a larger machine.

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

The `minio-bucket-init` one-shot service uses the Python worker image and AWS SDK to create the configured `DOCUMENTS_BUCKET` bucket and enable versioning. The `opensearch-init` one-shot service installs the versioned strict mapping template, creates `documents-v1-000001`, and creates the `documents-read` and `documents-write` aliases if they are absent. These initializers are idempotent for a fresh local deployment; OpenSearch reindexing and alias switching remain application/operations workflows.

## Connectivity checks

After startup, check service health and the initialized resources:

```powershell
docker compose --env-file .env --profile dev ps
docker compose --env-file .env exec -T postgres pg_isready -U retrieval -d retrieval
docker compose --env-file .env exec -T kafka kafka-topics --bootstrap-server localhost:9092 --list
Invoke-RestMethod http://localhost:9200/_cluster/health
Invoke-RestMethod http://localhost:9200/_alias/documents-read,documents-write
docker compose --env-file .env exec -T redis sh -c 'REDISCLI_AUTH="$REDIS_PASSWORD" redis-cli ping'
Invoke-WebRequest http://localhost:9000/minio/health/ready
```

The MinIO console is available at `http://localhost:9001`; use `MINIO_ROOT_USER` and `MINIO_ROOT_PASSWORD` from `.env`. Kafka clients running on the host use `localhost:9094`; containers on the Compose network use `kafka:9092`.

## Configuration and security

- `.env.example` contains local-only placeholders. Keep real `.env` files out of source control; the repository `.gitignore` already ignores `.env` and `.env.*` while explicitly allowing `.env.example`.
- Compose requires PostgreSQL, Redis and MinIO credentials to be set in `.env`; do not commit actual secrets.
- PostgreSQL and Redis data, Kafka logs, OpenSearch data and MinIO objects use named Docker volumes. Container restarts and ordinary `down` preserve this state.
- Every service has a health check and CPU/memory limits. Benchmark overrides raise the resource limits and JVM heaps; they do not enable multi-node durability or represent production sizing.
- Kafka has one broker and replication factor 1; OpenSearch has one node and no replicas. This local setup is not highly available and does not provide production durability guarantees.
- Container tags are pinned to the architecture baseline. Review and update versions deliberately alongside compatibility and vulnerability validation.

## Validation status

On 2026-12-18, the dev stack was started and checked against the local Docker
Engine. PostgreSQL, Kafka, MinIO, Redis and OpenSearch reported healthy; the
document worker joined Kafka consumer group `document-worker-v1`. The Kafka
topic and MinIO bucket initialization services exited successfully. OpenSearch
returned HTTP 200 for its cluster and aliases; its index template and initial
index were also verified. Cluster health is `yellow`, expected for the
single-node, zero-replica local configuration.

OpenSearch 2.19.1 initially rejected the `flattened` metadata mapping. It was
replaced with OpenSearch's supported `flat_object` type, and the initializer
then exited successfully. The configured MinIO image is pinned to the locally
verified digest
`minio/minio@sha256:14cea493d9a34af32f524e538b8346cf79f3321eff8e708c1e2960462bd8936e`
(`RELEASE.2025-09-07T16-13-09Z`); pulling that digest from a registry was not
verified.

Both Compose configurations validated successfully with:

```powershell
docker compose --env-file .env.example --profile dev config --quiet
docker compose --env-file .env.example -f compose.yaml -f compose.benchmark.yaml --profile benchmark config --quiet
```

Connectivity probes returned PostgreSQL accepting connections, Redis `PONG`,
MinIO readiness HTTP 200, and OpenSearch HTTP 200. Kafka reported all eight
application topics. The dev containers were left running for continued local
validation. The `docker compose up ... --wait` command returned exit code 1
after the one-shot OpenSearch initializer exited 0; `docker compose ps -a`,
service health checks and direct connectivity probes confirmed the running
services.

The worker's automated tests report **17 passed, 1 skipped**. Its live
Java-ingestion-to-processed-event test was not run because no platform API URL
or JWT token was configured. Start the Java service to apply the Flyway worker
state migration before attempting live document processing.
