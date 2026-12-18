# ADR 0004: Versioned OpenSearch Indices and Aliases

- Status: Accepted
- Date: 2026-12-18

## Context

Mappings and analyzers evolve, and bulk reindexing may fail or take significant time. Updating an active index in place creates partial availability and makes rollback difficult.

## Decision

Create a physical index named with a generation suffix for each mapping/model generation. Maintain `documents-read` and `documents-write` aliases. Atomically switch read alias after validation. Retain the previous index for a bounded rollback period and then expire it through reconciliation/operational policy.

Every chunk document carries `documentId`, `documentVersion`, `embeddingModel`, and `embeddingDimension`.

## Alternatives considered

- Reindex in place: simplest but unsafe for mapping changes and rollback.
- Store only canonical documents: loses chunk-level highlighting and semantic retrieval granularity.
- Elasticsearch cross-cluster aliasing: outside MVP infrastructure scope.

## Consequences

- safe reindex and alias switches,
- cache keys include active generation,
- stale versions cannot overwrite newer chunks,
- reconciliation must handle physical aliases and old generations explicitly.
