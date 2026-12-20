# Benchmark report

- Run: `18148c37a45b480aa805c70c2664e149`; status: **incomplete**.
- Started: 2026-12-20T08:05:28.841914+00:00.
- Dataset: BEIR scifact test split; 250 sampled documents, 15 eligible queries; seed 42.
- Environment: Windows-10-10.0.26300-SP0; 16 logical CPUs; Docker allocation: 16 CPUs; 7946305536 bytes RAM.
- Host memory: {'physical_bytes': 16415322112, 'available_physical_bytes': 2203222016}.
- Raw data: [run.json](benchmarks/results/scifact-smoke-final-20261220/run.json).

Queries are conditioned on positive judgments within the sampled corpus. nDCG uses graded gain 2^relevance-1. MRR is truncated at 100. Quality averages exclude failed requests; review coverage and errors.

## Standalone educational BM25 smoke

**Not the OpenSearch search service:** this measures the repository's in-memory educational library, without ingestion, workers, Redis, or network calls. Its scoring and title handling differ from the platform. It is not comparable to platform results.

- Indexed 250 sampled documents in 0.1260 s.
- first: 15 queries; p50/p95/p99 0.458/2.247/3.163 ms; 1359.87 queries/s (summed in-process service time); P@10 0.1000, R@10 1.0000, nDCG@10 0.8412, MRR@100 0.7889.
- repeat: 15 queries; p50/p95/p99 0.283/0.568/0.587 ms; 3045.62 queries/s (summed in-process service time); P@10 0.1000, R@10 1.0000, nDCG@10 0.8412, MRR@100 0.7889.

[Educational latency chart](benchmarks/results/scifact-smoke-final-20261220/charts/library-bm25.svg) | [Educational quality chart](benchmarks/results/scifact-smoke-final-20261220/charts/library-quality.svg)

## Ingestion and indexing

Unavailable: no platform documents were ingested or indexed.

## Retrieval

Unavailable: no search benchmark was completed.

[Search latency chart](benchmarks/results/scifact-smoke-final-20261220/charts/search-p95.svg) | [Relevance chart](benchmarks/results/scifact-smoke-final-20261220/charts/ndcg.svg)

## Incomplete comparisons

- One versus two versus four workers and indexing batch sizes require separate, isolated runs with the same corpus and verified operator settings.
- Worker failure recovery requires an explicitly selected disposable worker and a successful failure-injection run; no recovery is inferred from configuration. A backlog test does not prove that the killed worker held an active lease.
- A 100,000-document run, full-corpus MRR, and production-scale conclusions are unavailable unless separately recorded.

Results reflect only this environment and workload; they are not general performance claims.

**Blocker:** BENCHMARK_TOKEN is not configured; service preflight unavailable: platform, search, opensearch, embedding
