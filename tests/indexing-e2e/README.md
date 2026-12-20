# Ingestion-to-search end-to-end test

This JUnit test starts disposable PostgreSQL 16.6, Kafka 7.8.0, MinIO,
OpenSearch 2.19.1 and Redis 7.4.1 with Testcontainers, then runs the real
platform, indexer and search Spring applications and the real Python worker.
It uses the locally running pinned-model embedding service. Test-only JWT
decoding is used and unauthenticated ingestion and search are rejected.
Nothing is mocked in the processing, indexing, embedding or search path.

The test uploads and indexes a multi-chunk document and exercises keyword,
semantic and hybrid retrieval, including source filtering, highlighting,
explanations and a repeat-query Redis cache hit. It replays a duplicate event,
updates and deletes the document, replays the original processing-completed
event, waits for indexer commits and verifies stale content is not returned.
It kills a worker during embedding, manually expires its lease and verifies
recovery; stops Redis and verifies cache bypass; pauses Kafka and verifies
outbox retry; and pauses OpenSearch and verifies timeout and recovery. Both
dead-letter topics are checked. Two concurrent calls to the actual Python
`PostgresStore.claim_job` race for one job, after which an expired lease is
reclaimed and its old token cannot renew or validate. The worker is restarted
to finish that job.

Lease expiry is forced in PostgreSQL rather than observed on the clock. The
claim race uses two Python threads, not two running Kafka worker processes.
Kafka and OpenSearch pauses affect disposable single-node containers, not
cluster failover. PostgreSQL outages, exhausted-retry recovery, in-flight
cross-store stale-worker races and graceful shutdown are not covered.

## Prerequisites and execution

- Java 21, Maven wrapper, and a working Docker daemon with enough memory for
  OpenSearch (512 MiB heap plus its native memory and the other containers).
- Python 3.11 and the dependencies in `workers/document-processing` installed
  in its `.venv`; alternatively set `PYTHON_EXECUTABLE` to an **absolute** path
  to a Python executable with those dependencies. A missing interpreter or
  Docker is a test failure, not a skip.
- Start the real pinned-model embedding service on host port 18081. Build its
  image and launch it with the persistent model cache (the first run downloads
  the model and requires network access):

```powershell
docker build -f services/embedding-service/Dockerfile -t distributed-retrieval-embedding-service:local .
docker volume create distributed-retrieval-embedding-model-cache
docker run -d --name retrieval-embedding-e2e -p 127.0.0.1:18081:8081 `
  --mount source=distributed-retrieval-embedding-model-cache,target=/models `
  -e HF_HOME=/models distributed-retrieval-embedding-service:local
Invoke-RestMethod http://127.0.0.1:18081/health/ready
```

Stop the service with `docker stop retrieval-embedding-e2e` after the test.
- Set `TEST_MINIO_IMAGE` if the default
  `minio/minio:RELEASE.2025-02-07T23-21-09Z` image is unavailable.

From the repository root, enable the optional end-to-end reactor profile:

```powershell
$env:PYTHON_EXECUTABLE = (Resolve-Path 'workers\document-processing\.venv\Scripts\python.exe').Path
$env:JAVA_TOOL_OPTIONS = '-Dapi.version=1.44'
$env:TEST_MINIO_IMAGE = 'minio/minio@sha256:14cea493d9a34af32f524e538b8346cf79f3321eff8e708c1e2960462bd8936e'
.\mvnw.cmd -Pindexing-e2e -pl tests/indexing-e2e -am '-Dtest=IndexingPipelineTest' '-Dsurefire.failIfNoSpecifiedTests=false' clean package
```

The Docker API override is needed for the current local Docker Desktop and
Testcontainers combination; omit it if your Docker daemon does not require it.
The MinIO digest above is the locally cached image; other environments may
use a different available MinIO image via `TEST_MINIO_IMAGE`.

On Unix, use the worker's `.venv/bin/python`, set `PYTHON_EXECUTABLE`, and run
`./mvnw` with the same Maven arguments. The Python process log is written to
`tests/indexing-e2e/target/worker-e2e.log`; Maven Surefire reports are in
`tests/indexing-e2e/target/surefire-reports`. All services and containers are
shut down after the test. The Spring applications are isolated contexts in the
test JVM; their normal `application.yml` files are deliberately replaced with
explicit test configuration to avoid classpath collisions.

The profile keeps ordinary service jars available as test dependencies and
attaches the executable Spring Boot jars with an `exec` classifier. Use
`clean` when switching between this profile and the normal build, since an
existing repackaged jar is not an ordinary dependency jar.
