# Local observability

The optional `observability` Compose profile runs Prometheus 2.55.1, Grafana
11.3.1 and kafka-exporter 1.8.0. It is not required by ingestion, indexing,
search, embeddings or RAG. Prometheus stores seven days of samples in a named
volume; Grafana configuration and dashboards are provisioned from this
repository and its database is persisted separately.

## Start

In the repository root, copy `.env.example` to `.env` if needed and replace
the local credentials, especially `GRAFANA_PASSWORD`. Do not commit `.env`.
Grafana only initializes the admin password on its first start: changing the
environment variable does not change an existing Grafana database password.

```powershell
docker compose --env-file .env --profile observability up -d
docker compose --env-file .env --profile observability ps
```

In WSL, the same Compose command works from the repository root. Start the
development infrastructure separately with `--profile dev` as documented in
`local-development.md`. The exporter connects to `kafka:9092`; it restarts
until Kafka is available. The worker exposes its metrics only to the Compose
network on port 9464, and the embedding service exposes `/metrics` on 8081.
Rebuild both images after updating:

```powershell
docker compose --env-file .env --profile dev build document-worker embedding-service
```

The Java APIs are host-run. In **separate shells**, before starting each
service using its normal documented command, export:

```powershell
# platform API
$env:MANAGEMENT_PORT="9101"
$env:MANAGEMENT_ENDPOINTS="health,prometheus"
# search API: use 9103 instead of 9101
# indexer: use 9102; prometheus and health are already included
```

For WSL/Linux use `export MANAGEMENT_PORT=9101` and
`export MANAGEMENT_ENDPOINTS=health,prometheus`. The indexer's management
server defaults to loopback; `MANAGEMENT_ADDRESS` overrides its bind address.
For the other services, set Spring's `MANAGEMENT_SERVER_ADDRESS` if needed.
Keep the normal authentication and application configuration for each service.
The RAG service, when run, exports `/metrics` on its normal port 8082. The
Prometheus targets for Java and RAG use `host.docker.internal`; the optional
Python worker and embedding targets use Compose DNS. For a Linux Docker Engine
without Docker Desktop host forwarding, a service bound only to host loopback
may not be reachable from the container: use a narrowly firewalled host
interface or a secure local proxy and configure the corresponding bind address.
Do not expose management interfaces on a public network.

Open Grafana at `http://localhost:3000` with the configured local admin
credentials. The **Distributed Retrieval** folder contains System overview,
Document ingestion pipeline, Search performance, Worker and Kafka health, and
Failure recovery. Prometheus is at `http://localhost:9090`.

```powershell
Invoke-RestMethod http://localhost:9090/-/ready
(Invoke-RestMethod http://localhost:9090/api/v1/targets).data.activeTargets |
  Select-Object @{N="job";E={$_.labels.job}},health,lastError
docker compose --env-file .env --profile observability stop prometheus grafana kafka-exporter
```

The stop command leaves all data volumes intact. `up` starts only the
monitoring services unless `dev` is also selected; Java services and the
optional RAG service must be started separately. Targets for stopped services
show `down`, not zero activity. The worker readiness gauge means its Kafka
consumer and producer started; it does not prove end-to-end processing or
dependency health.

## Signals and interpretation

- Micrometer provides Spring HTTP request counts, status and histogram latency
  for platform and search plus JVM CPU/memory/GC metrics. Indexer completion
  and scheduled-retry counters are application-specific. A completion counts successful
  publication after indexing and can count replay; it is not unique documents.
- Worker counters track published completions, scheduled retries and confirmed
  DLT publishes; its histogram measures extraction through artifact/duplicate
  processing, before completion publication. Python process CPU/RSS metrics
  require Linux's process collector. Embedding/RAG expose bounded HTTP route,
  method and status metrics. No IDs, tokens, queries or document values are
  metric labels.
- kafka-exporter reports topic partition offsets and consumer-group lag. The
  dashboard uses positive offset rates as event throughput and DLT volume,
  which are at-least-once event counts, not unique document counts. Exporter
  filters limit group labels to `document-worker-v1`, `indexing-service-v1`
  and `platform-control-plane-v1`; update the group filter deliberately if
  deployment group IDs change. Consumer lag requires a committed group offset.
- Search cache hit ratio excludes bypasses. A failed Redis lookup is included
  as a miss; the cache intentionally fails open. Low traffic, insufficient
  scrape samples or uncreated counters can cause `No data` rather than zero.
- Worker records include correlation/job/document IDs in structured logs;
  Java platform, search and indexer use structured ECS logs. Python HTTP
  request logs contain a validated/generated `X-Correlation-ID`; RAG forwards
  it to search. Do not use these IDs as labels. Uvicorn's independent access
  logs remain plain text; use `--no-access-log` if only JSON request logs are
  desired.

Prometheus and the exporter are local, unauthenticated operational endpoints;
Grafana is bound to loopback. Java Prometheus endpoints are opt-in via
management configuration and unauthenticated once exposed. Python `/metrics`
endpoints on embedding/RAG are unauthenticated too. Protect all metrics with
network isolation or an authenticated TLS proxy; they reveal operational
metadata. No TLS, alert rules, long-term storage, multi-tenant isolation or
Kubernetes deployment is supplied by this local profile.

## Validation performed

The `dev`/`observability` Compose configuration and `promtool check config`
passed. The five provisioned dashboards were returned by Grafana. A temporary
Kafka broker using in-memory storage received five synthetic records and a
test consumer committed one; Prometheus reported offset 5 and consumer lag 4.
Grafana's data source query returned that lag, and the Worker and Kafka health
dashboard displayed the actual group/topic series. A local RAG health request
was collected by Prometheus. A real CPU embedding query returned a 384-dimensional
vector, and Prometheus collected its successful request counter and healthy
scrape status. This embedding image predates the final request-log timestamp
change; the final source was separately tested. The broker and RAG test process
were temporary; the real ingestion/index/search/worker services were not
running for this smoke test, so their dashboard panels were not validated
with live traffic.
See `PROJECT_STATUS.md` for test results and remaining limitations.
