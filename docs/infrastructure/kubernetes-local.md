# Local Kubernetes deployment

The Kustomize manifests target a **disposable, private Kind cluster**, not
AWS/EKS or production. They have not been deployed to a cluster in this
environment. PostgreSQL, Kafka KRaft and MinIO run as single-replica
Deployments with persistent volume claims. OpenSearch, Redis, the Java APIs,
indexer, embedding API and worker share a single `retrieval-core` Pod.
OpenSearch and Redis bind only to that Pod's loopback interface.

This co-location is intentional: the existing Java and Python clients require
TLS for non-loopback OpenSearch, embedding and Redis endpoints. It avoids
disabling those checks. It also means the application cannot scale
independently, and one unready container makes the core Pod unready. All
replicas are fixed at one and use `Recreate` with ReadWriteOnce storage; do
not add an HPA or scale these Deployments. Independent scaling needs real
authenticated TLS endpoints, separate storage and a redesigned deployment.
The RAG and observability overlays are optional.

The local Kafka, PostgreSQL, MinIO and metrics connections are not TLS
protected. Kubernetes Secrets are not encrypted automatically. Do not expose
this namespace to untrusted workloads or public networks. There is no ingress,
network-policy enforcement, HA, backup, production identity provider or
cloud infrastructure here.

## Prerequisites

- Docker, Kind, kubectl with Kustomize support, and a default dynamic storage
  class. On Docker Desktop allocate at least 10 GiB RAM and adequate disk.
- The Kubernetes node must provide `vm.max_map_count >= 262144` for
  OpenSearch. On Kind inspect it with
  `docker exec retrieval-local-control-plane cat /proc/sys/vm/max_map_count`;
  configure the Docker host appropriately if necessary.
- A reachable HTTPS OIDC issuer and audience with valid tokens for the
  existing Java resource servers. Search performs issuer discovery at startup.
  Tokens require the existing `documents.*`, `search.read` or `control.admin`
  scopes as appropriate.
- The embedding model and pinned revision are downloaded on first startup.
  The model cache PVC is persistent. No local LLM is installed automatically.

## Build and create a cluster

Run in PowerShell from the repository root. Kind creation changes the current
kubectl context; review your existing contexts first. This example uses a new
cluster named `retrieval-local`; do not run it against a shared cluster.

```powershell
docker build -f infrastructure\docker\java\Dockerfile --build-arg MODULE=platform-api -t distributed-retrieval-platform-api:local .
docker build -f infrastructure\docker\java\Dockerfile --build-arg MODULE=indexing-service -t distributed-retrieval-indexing-service:local .
docker build -f infrastructure\docker\java\Dockerfile --build-arg MODULE=search-service -t distributed-retrieval-search-service:local .
docker build -f workers\document-processing\Dockerfile -t distributed-retrieval-document-worker:local .
docker build -f services\embedding-service\Dockerfile -t distributed-retrieval-embedding-service:local .
kind create cluster --name retrieval-local --image kindest/node:v1.30.10@sha256:4de75d0e82481ea846c0ed1de86328d821c1e6a6a91ac37bf804e5313670e507
kind load docker-image --name retrieval-local distributed-retrieval-platform-api:local distributed-retrieval-indexing-service:local distributed-retrieval-search-service:local distributed-retrieval-document-worker:local distributed-retrieval-embedding-service:local
kubectl --context kind-retrieval-local apply -f infrastructure\kubernetes\local\namespace.yaml
```

In WSL use the same commands with `/` separators. MinIO uses a digest-pinned
Chainguard image; this release was exercised by the Java integration suite.
The single-broker topic initializer creates the same versioned topics and
retention as Compose. The worker image initializes the versioned bucket.
The indexer creates and checks its v2 index and filtered aliases; it will not
silently repoint incompatible existing aliases.

## Configure identity and secrets

Create a **local, untracked** `.env.k8s` file; it is covered by `.gitignore`.
Provide strong values, not the angle-bracket examples below:

```text
DATABASE_PASSWORD=<password>
S3_ACCESS_KEY=<minio-user>
S3_SECRET_KEY=<minio-password>
REDIS_PASSWORD=<password>
GRAFANA_PASSWORD=<password-if-using-observability>
```

MinIO requires an access key of at least three characters and a password of
at least eight. To enable Redis caching, also add
`SEARCH_REDIS_URI=redis://:<url-encoded-redis-password>@127.0.0.1:6379`.
Without it, search caching remains disabled. Do not commit the file or place
real credentials in a manifest. Create the required Secret and ConfigMap:

```powershell
$issuer = "https://YOUR-ISSUER"
$audience = "YOUR-AUDIENCE"
kubectl --context kind-retrieval-local -n retrieval-local create secret generic retrieval-secrets --from-env-file=.env.k8s
kubectl --context kind-retrieval-local -n retrieval-local create configmap retrieval-identity --from-literal="JWT_ISSUER_URI=$issuer" --from-literal="JWT_ISSUER=$issuer" --from-literal="JWT_AUDIENCE=$audience"
kubectl --context kind-retrieval-local apply -k infrastructure\kubernetes\local
kubectl --context kind-retrieval-local -n retrieval-local rollout status deployment postgres --timeout=5m
kubectl --context kind-retrieval-local -n retrieval-local rollout status deployment kafka --timeout=5m
kubectl --context kind-retrieval-local -n retrieval-local rollout status deployment minio --timeout=5m
kubectl --context kind-retrieval-local -n retrieval-local rollout status deployment retrieval-core --timeout=25m
kubectl --context kind-retrieval-local -n retrieval-local get pods,pvc,services
```

`create` fails if an object already exists; explicitly update existing secrets
and restart affected pods when rotating credentials. PostgreSQL and Grafana
initialize credentials on first use: editing a Secret does not rotate existing
database users or Grafana's stored admin password. If initialization stalls,
inspect `kubectl -n retrieval-local describe pod <pod>` and the individual
container logs. The worker waits for the platform health endpoint after Flyway
migrations; the indexer may restart until OpenSearch is ready.

Port-forward each API in a separate shell. `kubectl port-forward` binds
localhost by default. A successful health probe does not establish that the
authenticated ingestion-to-search pipeline works.

```powershell
kubectl --context kind-retrieval-local -n retrieval-local port-forward service/platform-api 8080:8080
kubectl --context kind-retrieval-local -n retrieval-local port-forward service/search-service 8083:8083
```

Probe `/actuator/health`, then use a valid JWT and the API examples in
`ingestion-service.md` and the search README. Validate upload, worker
completion, indexing and authenticated hybrid search before claiming an
end-to-end deployment.

## Optional observability and RAG

To provision Grafana's existing dashboards, create their ConfigMap before
applying the overlay. Set `GRAFANA_PASSWORD` in the Secret first.

```powershell
kubectl --context kind-retrieval-local -n retrieval-local create configmap grafana-dashboards --from-file=infrastructure\grafana\dashboards
kubectl --context kind-retrieval-local apply -k infrastructure\kubernetes\observability
kubectl --context kind-retrieval-local -n retrieval-local rollout status deployment grafana --timeout=5m
kubectl --context kind-retrieval-local -n retrieval-local port-forward service/grafana 3000:3000
```

Prometheus and Grafana have dedicated PVCs. Metrics endpoints are
unauthenticated; port-forward only on a trusted host. The optional RAG target
is down until RAG is enabled. See `observability.md` for signal semantics.

The RAG overlay configures an **external** HTTPS provider and sends selected
document excerpts to it. Only enable it if that data transfer is acceptable.
Put `RAG_PROVIDER_URL`, `RAG_PROVIDER_API_KEY` and `RAG_PROVIDER_MODEL` in an
untracked `.env.rag`, then:

```powershell
docker build -f ai\rag-service\Dockerfile -t distributed-retrieval-rag-service:local .
kind load docker-image --name retrieval-local distributed-retrieval-rag-service:local
kubectl --context kind-retrieval-local -n retrieval-local create secret generic rag-provider --from-env-file=.env.rag
kubectl --context kind-retrieval-local apply -k infrastructure\kubernetes\rag
kubectl --context kind-retrieval-local -n retrieval-local port-forward service/rag-service 8082:8082
```

If using both overlays, apply observability **before** RAG. Reapplying the
base or observability overlay later removes the RAG container; reapply the RAG
overlay afterward. RAG does not authenticate callers itself; never expose it
without an authenticated TLS ingress. Its readiness probe checks the HTTP
process, not search or provider availability. Citation IDs do not prove answer
accuracy.

## CI and validation

`.github/workflows/ci.yml` runs the Java reactor, three Python test suites and
syntax checks, builds six images, scans a Maven-generated Java dependency SBOM
with Trivy and Python locked dependencies with `pip-audit`, and checks all
rendered overlays against Kubernetes 1.30.10 schemas. Java image packaging skips tests only
because the separate reactor job runs them; the independent SBOM job also
packages without tests. Integration/model tests gated by
external dependencies remain explicitly skipped with their reasons printed;
the pipeline does not suppress failures. Vulnerabilities, missing images,
registry failures and schema errors fail their respective checks.

Python runtime and test dependency versions are locked separately for Linux
x86-64/Python 3.11; Dockerfiles and CI consume those locks. The CPU PyTorch
wheel comes from the official PyTorch index. The embedding audit uses OSV so
the `+cpu` PyTorch version is audited rather than skipped by PyPI. Base images
and action versions are pinned, but lock entries do not contain artifact
hashes and advisory databases necessarily change; builds are not bit-for-bit reproducible. Update
both locks together when dependencies change, and run tests and `pip check`.

Validation in this environment: `kubectl kustomize` and strict kubeconform
passed for all three overlays; the Kubernetes Prometheus configuration passed
`promtool`. All six application images built and Actionlint passed; a clean
Docker build generated the aggregate Maven SBOM. The workflow has not run on
GitHub Actions. Java reactor verification passed with the pinned alternative
MinIO image; four external-service tests were skipped. A `pip-audit` run against the
RAG CI lock reported eight advisories in Starlette and pytest; the worker CI
lock reported 71 advisories in pypdf, pytest and soupsieve. OSV reported 34
advisories in the embedding CI lock, including the CPU PyTorch version. Trivy
reported 60 high/critical findings in the aggregate Java SBOM. These checks
are expected to fail until the dependencies are remediated. A separate Java image scan
timed out while downloading its databases; it is not counted as a pass.
There was no active Kind cluster or kubectl context, so no Kubernetes
deployment, probes, persistent volumes, scaling, RAG, or dashboards were
verified in Kubernetes. AWS/EKS was neither configured nor tested.

## Stop without deleting data

To stop the local core and dependencies while retaining PVCs, explicitly delete
their Deployments. Restart by reapplying the chosen overlay. Stop optional
Grafana, Prometheus and Kafka exporter Deployments separately if enabled.

```powershell
kubectl --context kind-retrieval-local -n retrieval-local delete deployment retrieval-core postgres kafka minio
```

Do not delete the namespace, PVCs or Kind cluster unless you intend to destroy
their local persistent data.
