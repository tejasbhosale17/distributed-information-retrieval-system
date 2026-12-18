# ADR 0003: Hybrid Ranking with Reciprocal Rank Fusion

- Status: Accepted
- Date: 2026-12-18

## Context

BM25 and dense vector retrieval have complementary strengths. MVP needs explainable, tunable hybrid ranking without a trained relevance model or paid infrastructure.

## Decision

Implement Reciprocal Rank Fusion over candidate result lists:

`score(document) = sum(1 / (rrfK + rank(document)))`

The default `rrfK` is 60. `bm25Candidates` and `semanticCandidates` default to 100. Ranking parameters are request-configurable within validated bounds and included in explain responses.

## Alternatives considered

- Linear normalized-score fusion: sensitive to engine score scales and less portable.
- Cross-encoder reranking: stronger possible quality but higher latency and model operation cost.
- Learned ranker: requires relevant judgments and training/inference infrastructure beyond MVP.

## Consequences

- ranking is reproducible and explainable,
- ANN and BM25 candidate quality remains a key recall constraint,
- retrieval quality benchmarks compare each mode on the same data and configuration,
- a future learned ranker can replace or follow RRF fusion behind explainable API fields.
