# Test Execution Report

Audit date: 2026-12-20

## Current audit runs

| Suite / command | Result | Duration / notes |
|---|---:|---|
| Java root reactor: `.\mvnw.cmd -B -ntp verify` with `JAVA_TOOL_OPTIONS=-Dapi.version=1.44` and `TEST_MINIO_IMAGE=cgr.dev/chainguard/minio:latest` | **99 passed, 4 skipped, 0 failed** | Maven reported 1:49 total. Container-backed PostgreSQL/Kafka/MinIO/OpenSearch cases ran; four optional indexer tests require separately configured external endpoints. |
| Python document worker: `workers\document-processing\.venv\Scripts\python.exe -m pytest -q` | **40 passed, 1 skipped** | About 0.61 s test time. Skip requires configured authenticated live platform/Kafka integration. |
| RAG service: `python -m pytest -q` in its temporary test environment | **25 passed, 0 skipped** | About 1.45 s. Tests use mocked search/provider HTTP transports. One dependency deprecation warning was reported. |
| Embedding service API tests in bounded ephemeral container | **5 passed, 1 skipped** | 0.47 s. Real model download/load smoke was opt-in and skipped. Pytest reported an unregistered `model` marker and an `asyncio_default_fixture_loop_scope` deprecation warning. Test dependencies were installed into the ephemeral container; this was not a locked clean CI environment. |
| Benchmark harness: `python -m unittest discover -s benchmarks -p 'test_*.py' -v` | **9 passed** | About 4.2 s. Includes mocked API/harness and educational-library fixture behavior. |
| OpenSearch initializer: `python -m unittest discover -s infrastructure\docker\opensearch -p 'test_*.py' -v` | **3 passed** | 0.80 s. Mocked initializer/alias regression tests. |

### Aggregate for the current audit

Across those independently invoked suites: **187 discovered test results**,
**181 passed**, **6 skipped**, **0 failed**. The 187 count is a sum of suite
reports, not a deduplicated count of unique test cases; tests from different
commands can overlap in behavior. Executed tests had a 100% pass rate
(181/181). The suite durations above are command/test-run reports and should
not be compared as end-to-end runtime measurements.

The first default Maven attempt was blocked before a green result because the
configured MinIO test image could not be pulled. The reactor passed when
rerun with the locally available compatible `cgr.dev/chainguard/minio:latest`
image. No test was disabled or edited to obtain the passing result.

## Additional validation in this audit

- Docker Compose `config --quiet` passed for the dev profile, benchmark
  profile, and isolated benchmark project/profile.
- Kustomize rendering plus strict kubeconform validation for Kubernetes
  1.30 passed: 17 local, 18 RAG and 29 observability resources.
- Actionlint 1.7.7 passed for `.github/workflows/ci.yml`.
- No application Docker image was rebuilt, no full Compose stack was started,
  and no Kubernetes cluster was deployed.

## Historical end-to-end evidence (not part of current aggregate)

The existing Surefire report for `IndexingPipelineTest` records **1 test,
1 passed, 0 skipped, 0 failed**, with a 154.197-second test duration. The
recorded flow used disposable PostgreSQL, Kafka, MinIO, OpenSearch and Redis,
plus the pinned local embedding model; it uploaded a document, processed and
indexed vectors, verified keyword/semantic/hybrid search and a cache hit, then
updated/deleted and replayed a stale event. This test was not rerun during the
current audit. The historical report is in
`tests/indexing-e2e/target/surefire-reports/TEST-com.retrieval.e2e.IndexingPipelineTest.xml`;
the test procedure is documented in
[tests/indexing-e2e/README.md](tests/indexing-e2e/README.md).

Historical model testing also records successful real 384-dimensional
inference and a warm batch of 16 short texts in 84 ms. That is a single
observation, not a sustained performance benchmark.

## Coverage and unverified gates

**Verified by current automated runs:** Java module build/tests, worker unit
and integration tests, RAG tests, embedding HTTP/config tests, benchmark
harness tests and OpenSearch initializer tests.

**Not verified in this audit:** a fresh full end-to-end pipeline, full Compose
runtime health, actual model load in the current embedding test, real RAG
provider/answer quality, graceful shutdown while work is active, natural
clock-driven lease expiry, PostgreSQL network outage, complete stale
in-flight Kafka/S3 fencing, 100k search/ingestion workload, GitHub Actions
execution, image rebuilds, Kubernetes deployment, AWS/EKS deployment or a
fresh vulnerability scan.

No full workload was started because the benchmark preflight had no
`BENCHMARK_TOKEN` and unavailable service endpoints, and the task explicitly
requires approval before resource-intensive benchmark execution. No test
mutated persistent volumes.
