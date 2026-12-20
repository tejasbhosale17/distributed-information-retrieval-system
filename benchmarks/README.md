# Reproducible retrieval benchmarks

The harness uses the existing HTTP APIs and BEIR-format relevance judgments;
it does not replace the search or ingestion services. Python 3.11 and the
standard library are sufficient. The optional standalone smoke also needs
Java 21 and `javac`. See [the report](../BENCHMARK_REPORT.md) for what was
actually run.

## Dataset and selection

The `download` command fetches [BEIR SciFact](https://github.com/beir-cellar/beir)
from the URL used by the BEIR project. It extracts only `corpus.jsonl`,
`queries.jsonl`, and `qrels/test.tsv` into the ignored downloads directory.
The archive and input files are not committed. Check each dataset's own
license and terms before use or redistribution; BEIR's software license does
not automatically apply to all its datasets.

```powershell
python benchmarks\benchmark.py download
```

Python must trust the server's certificate. If the Windows Python certificate
store is incomplete, configure a trusted CA bundle using `SSL_CERT_FILE`;
never disable TLS verification. The local run used the installed `certifi`
bundle and the downloaded archive had SHA-256
`536e14446a0ba56ed1398ab1055f39fe852686ecad24a6306c80c490fa8e0165`.

The corpus is sorted by ID and randomly sampled with a recorded seed. Queries
are sorted by ID; only those with at least one positively judged sampled
document are selected. Judgments are restricted to the sampled corpus.
This conditional evaluation is **not comparable to official full-corpus BEIR
scores** and can be biased toward queries with few sampled relevant documents.
Document and query counts, seed, file hashes, software and machine information
are stored in the result. The entire input corpus is loaded in memory.

SciFact has only 5,183 documents. For a 100,000-document experiment, obtain a
larger public BEIR test dataset such as TREC-COVID separately, verify its
provenance and license, and provide its extracted directory to `--dataset`.
The directory must contain the same three files. This is not a streaming
loader; assess RAM and disk first. No 100,000-document run is claimed.

## Prepare a disposable platform

**Do not benchmark against a shared or existing index.** Each run inserts new
documents and leaves all state intact. A source filter does not isolate BM25
corpus statistics, so comparable runs need fresh isolated database, Kafka,
object storage, OpenSearch index, Redis and model configuration. Merely
changing the Compose project name does **not** isolate the original
`compose.yaml`: it fixes volume and network names. The benchmark overlay
overrides those names; use a new namespace for each isolated run. It does not
isolate host ports, Docker images or external Java processes. Do not start it
if those ports or resources are in use. No command below deletes data.

Use the benchmark profile only on a host with sufficient free RAM. Its
aggregate configured limits can exceed an 8 GiB Docker allocation, especially
with four workers. Create a local untracked `.env` as documented in
`docs/infrastructure/local-development.md`; provide PostgreSQL, Redis and
MinIO credentials, and build the worker and embedding images. For example, in
PowerShell from the repository root, after checking ports and resources:

```powershell
$env:BENCHMARK_NAMESPACE = 'retrieval-bench-run-001'
$compose = @('-p', 'retrieval-bench-run-001', '-f', 'compose.yaml',
  '-f', 'compose.benchmark.yaml', '-f', 'benchmarks\compose.isolated.yaml',
  '--profile', 'benchmark')
docker compose @compose build document-worker embedding-service
docker compose @compose up -d postgres kafka opensearch redis minio
docker compose @compose up -d kafka-topics-init minio-bucket-init embedding-service
```

Wait for the dependencies, topic/bucket initialization and embedding readiness.
Do **not** start `opensearch-init`: its existing script creates an unfiltered
read alias, which the Java indexer rejects. Start the Java indexer against the
empty OpenSearch instance so it creates the required filtered alias itself.
Existing incompatible aliases are not modified automatically.

Start the platform API, indexer and search service as separate local processes
using their existing configuration documented in
`docs/infrastructure/ingestion-service.md`,
`services/indexing-service/README.md` and `services/search-service/README.md`.
Point them at the new local dependencies, start the platform first so Flyway
migrations complete, then the indexer and search. Set `SERVER_PORT=8083` for
search and keep the platform on 8080; set `INDEXER_BATCH_SIZE` in the
indexer's environment **before it starts**. For cache measurements, configure
the search service's Redis URI, an explicit `SEARCH_INDEX_GENERATION`, and
an adequate cache TTL. Check `/actuator/health` and the embedding
`/v1/model` endpoint. Issuer/audience verification stays enabled.

After migrations complete, start the chosen number of workers:

```powershell
docker compose @compose up -d --scale document-worker=1 document-worker
docker compose @compose ps
```

Use a real short-lived token with `documents.write` and `search.read`, issued
for the configured audiences. Supply it only through the environment:

```powershell
$env:BENCHMARK_TOKEN = '<token-from-your-identity-provider>'
python benchmarks\benchmark.py run `
  --dataset benchmarks\datasets\downloads\scifact `
  --output benchmarks\results\run-001 --report benchmarks\results\run-001-report.md `
  --documents 250 --queries 30 --seed 42 --workers 1 --indexer-batch-size 10
Remove-Item Env:\BENCHMARK_TOKEN
```

The result directory must not exist beforehand. Tokens are not recorded or
sent through proxies or redirects; plaintext HTTP is restricted to literal
loopback/localhost. Remote endpoints require HTTPS. Failures produce a
nonzero exit code and an incomplete report; per-document acceptance events
are flushed to `ingestion.jsonl`, including failures. Do not blindly rerun a
partially accepted run: a timed-out POST may have committed and needs
operator reconciliation. Runs are not automatically resumable.

## Comparisons and failure injection

For scaling, run the **same dataset, seed, query count, model, batch size and
concurrency** on independent empty deployments with one, two and four
workers. For indexer batch sizing, hold worker count fixed and restart the
indexer with each selected `INDEXER_BATCH_SIZE`. Use a unique namespace and
fresh data for each run. Record the actual versions, resource limits,
background load, Redis settings and verification evidence alongside the
results. `--workers` and `--indexer-batch-size` are operator declarations;
the harness cannot prove the processes actually use them.

Compare completed, matching runs:

```powershell
python benchmarks\benchmark.py compare --runs `
  benchmarks\results\run-001\run.json benchmarks\results\run-002\run.json `
  --output benchmarks\results\comparison-001
```

The comparison rejects differing recorded dataset, sampling, search workload,
hardware identifiers, software revision and harness fingerprints. It cannot
prove index isolation, clean untracked source, actual worker/batch settings,
cache configuration or absence of competing workloads. Do not interpret a
failure-injected run as a normal scaling measurement.

For an **opt-in destructive fault test**, use only a disposable Compose
project and an exact running `document-worker` container ID:

```powershell
docker compose @compose ps -q document-worker
python benchmarks\benchmark.py run `
  --dataset benchmarks\datasets\downloads\scifact `
  --output benchmarks\results\failure-001 --report benchmarks\results\failure-001-report.md `
  --documents 250 --queries 30 --workers 1 --indexer-batch-size 10 `
  --failure-worker-id '<container-id>' --failure-project 'retrieval-bench-run-001'
```

The harness verifies the ID and Compose labels, kills and restarts that one
container after acceptance while documents remain unindexed, and measures
time to visibility. It does not prove that the stopped process owned an
in-flight lease; inspect job history and DLTs separately. If no backlog
remains, failure injection is marked not performed. Do not use this option
against shared containers. An interruption between kill and restart can still
require manual recovery.

## Metrics and limitations

- Ingestion throughput counts HTTP 202 acknowledgments per second, sequentially.
  Index visibility is measured through the filtered alias. End-to-end time is
  from the first ingestion request to the final visible count; drain is from
  the last acceptance attempt to visibility. Neither isolates indexer CPU time.
  The existing outbox relay publishes at most one event per poll (one second
  by default), so it can dominate worker or batch-size comparisons.
- Search uses the same query order, source filter, page size 100 and candidate
  defaults for each mode, first and repeated passes. It records wall-clock
  request latency (including errors), pass QPS, response cache outcomes, and
  per-query rankings. Cache hit rate is `HIT/(HIT+MISS)`; bypass is reported
  separately. First/repeat are not assumed to be cold/warm.
- P@10 divides by 10 even for fewer returned results. Recall@10 divides by all
  positively judged sampled documents. nDCG@10 uses gain `2^grade-1`;
  MRR@100 uses the first positively judged result in the returned top 100.
  Full-corpus MRR is unavailable. Quality means exclude failed requests and
  explicitly report coverage. Latency/QPS include failed requests.
- `run.json` contains actual configuration, per-query results and summaries.
  `ingestion.jsonl` retains per-document events. SVG charts have explicit
  no-data labels when platform measurements are unavailable.

The repository's separate educational Java BM25 implementation can be
measured without starting the platform:

```powershell
python benchmarks\benchmark.py library-smoke `
  --dataset benchmarks\datasets\downloads\scifact `
  --run benchmarks\results\run-001\run.json `
  --report benchmarks\results\run-001-report.md
```

This compiles sources in a temporary directory, indexes at most 2,000 sampled
documents in memory, and measures individual method calls. It does not use
OpenSearch, ingestion, workers, network calls or Redis and cannot represent
the platform's BM25 performance. Its queries/second is the reciprocal of
mean in-process service time, not externally achieved load throughput. It
adds its measurement to an existing run only once; use a new run to retain a
second measurement rather than overwriting the first.

Run the harness tests with:

```powershell
python -m unittest discover -s benchmarks -p 'test_*.py' -v
```
