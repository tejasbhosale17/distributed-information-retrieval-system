# Performance and Retrieval Audit

Audit date: 2026-12-20

## Benchmark evidence

The only completed measured retrieval result is an educational-library smoke,
not the distributed platform. Raw source:
[run.json](benchmarks/results/scifact-smoke-final-20261220/run.json);
methodology and charts:
[BENCHMARK_REPORT.md](BENCHMARK_REPORT.md).

| Measurement | Recorded value | Scope / qualification |
|---|---:|---|
| Dataset | BEIR SciFact test split | 5,183 corpus documents; seeded, ID-sorted sample of 250 documents; 15 eligible queries from up to 30 requested; seed 42. Positive judgments were restricted to sampled documents. |
| Index build | 0.1260 s | In-memory educational Java BM25 library only. |
| First pass p50 / p95 / p99 | 0.4584 / 2.2471 / 3.1628 ms | 15 sequential in-process queries, concurrency 1; not HTTP/OpenSearch latency. |
| First pass QPS | 1,359.87 | Requests divided by summed in-process service time; not wall-clock throughput. |
| Repeat pass p50 / p95 / p99 | 0.283 / 0.568 / 0.587 ms | Same educational library. Cache is not applicable; every request was `BYPASS`. The lower second-pass timing is not evidence of Redis cache speedup. |
| Repeat pass QPS | 3,045.62 | Same summed-service-time definition; not platform QPS. |
| Precision@10 | 0.1000 | Conditional sampled qrels. |
| Recall@10 | 1.0000 | Conditional sampled qrels; not full SciFact recall. |
| nDCG@10 | 0.8412 | Conditional sampled qrels; gain was `2^relevance - 1`. |
| MRR@100 | 0.7889 | Truncated at rank 100. |
| Errors | 0/15 per pass | Successful educational-library calls. |

The run was marked **incomplete**. Hardware metadata records Windows 10,
AMD64 family/model `25/116`, 16 logical CPUs, 16.4 GB physical RAM, about
2.2 GB available at run time, Docker 29.9.2 with a 16-CPU/7.95-GB allocation,
Compose 5.6.1, Python 3.11.9 and Java 21.0.10. The Git worktree was recorded
dirty; benchmark and tracked-diff hashes are preserved in raw JSON.

## Platform preflight and unavailable measurements

The same run attempted platform, search, OpenSearch and embedding health
requests; each endpoint returned a URL error. `BENCHMARK_TOKEN` was not
configured, so the script stopped before ingestion or search workload.
Failure injection was not requested. Worker count 1 and indexer batch size 10
were operator-declared values only, not verified deployed configuration.

| Requested metric / comparison | Result |
|---|---|
| Platform documents ingested / indexed / searchable chunks | Not measured |
| Ingestion and indexing duration / documents per second | Not measured |
| Duplicate detection outcomes | Not measured in a benchmark run |
| Live search p50/p95/p99, QPS and errors | Not measured |
| BM25 vs semantic vs hybrid relevance | Not measured |
| Cached vs uncached search / Redis hit rate | Not measured |
| 1 vs 2 vs 4 worker throughput and scaling efficiency | Not measured |
| Indexing batch-size comparison | Not measured |
| Failure recovery time, backlog and recovery correctness | Not measured |
| CPU and memory under benchmark workload | Not measured |
| 100,000-document workload | Not attempted |

Do not present the educational figures as OpenSearch, platform, production,
cached-query or sustained-throughput results. The only observed result
comparable to a portfolio metric is: the educational library indexed 250
sampled documents in 0.126 seconds and scored 15 conditional queries at
nDCG@10 0.8412.

## Model and system resource observations

`sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2` is pinned to
revision `e8f8c211226b894fcb81acc59f3b34ba3efd5f42`, runs on CPU and emits
normalized 384-dimensional vectors. Its maximum sequence length is 128
tokens, so longer chunks are truncated for embedding. Historical local
measurements recorded about 794 MiB peak process RSS (one status entry reports
812,796 kB), roughly 600 MiB current Docker memory under a 2-GiB limit, a
warm batch of 16 short texts in 84 ms (~190 texts/s) and a first measured
single query in 381 ms. Model weights alone are approximately 400 MB in
FP32. These observations are from a single local run and are not a sustained
throughput or retrieval-quality benchmark.

## Reproducible next run

The harness requires an already-running isolated deployment, a valid
`BENCHMARK_TOKEN`, a downloaded dataset and a new output directory. Commands
are examples; use a different fresh result directory for every run:

```powershell
python benchmarks\benchmark.py download
$env:BENCHMARK_TOKEN = '<short-lived benchmark token>'
python benchmarks\benchmark.py run `
  --dataset benchmarks\datasets\downloads\scifact `
  --output benchmarks\results\scifact-platform-smoke `
  --report benchmarks\results\scifact-platform-smoke\report.md `
  --documents 250 --queries 15 --seed 42 --concurrency 1 `
  --workers 1 --indexer-batch-size 10
```

The exact downloaded directory layout should be confirmed before execution.
The benchmark profile's aggregate configured memory exceeds the local Docker
allocation recorded above; use an isolated workload that fits the available
resources. Compare completed compatible JSON runs with:

```powershell
python benchmarks\benchmark.py compare --runs <run1.json> <run2.json> --output <comparison.json>
```

Run progressively larger workloads only after reviewing resource use and
obtaining explicit approval. Failure injection additionally requires selecting
the exact disposable worker container and Compose project using
`--failure-worker-id` and `--failure-project`; never target shared services.
