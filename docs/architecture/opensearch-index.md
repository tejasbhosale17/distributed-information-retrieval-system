# OpenSearch Index Design

## Aliases and index generations

MVP creates a versioned physical index per reindex generation, for example `documents-v20261218-0001`, and aliases:

- `documents-read`: points to the currently searchable generation.
- `documents-write`: points to the active write generation.

Updates require alias atomic update. Reindex writes to a new physical index and switches `documents-read` only after validation. Deletion and reconciliation work against `documents-write` and verify aliases.

## Logical chunk document

OpenSearch stores chunk records as the searchable unit. Canonical document metadata is duplicated into each chunk for filtering and result presentation.

## Index mapping

```json
{
  "settings": {
    "index": {"number_of_shards": 1, "number_of_replicas": 0, "refresh_interval": "1s"},
    "analysis": {
      "analyzer": {
        "standard_multilingual": {"type":"standard","stopwords":"_none_"}
      }
    }
  },
  "mappings": {
    "dynamic": "strict",
    "properties": {
      "documentId":{"type":"keyword"},
      "documentVersion":{"type":"integer"},
      "chunkId":{"type":"keyword"},
      "chunkIndex":{"type":"integer"},
      "title":{"type":"text","analyzer":"standard_multilingual","fields":{"keyword":{"type":"keyword","ignore_above":512}}},
      "content":{"type":"text","analyzer":"standard_multilingual","term_vector":"with_positions_offsets"},
      "source":{"type":"keyword"},
      "sourceUri":{"type":"keyword","ignore_above":2048},
      "language":{"type":"keyword"},
      "mimeType":{"type":"keyword"},
      "publishedAt":{"type":"date","ignore_malformed":true},
      "createdAt":{"type":"date"},
      "metadata":{"type":"flat_object"},
      "embedding":{"type":"knn_vector","dimension":384,"method":{"name":"hnsw","space_type":"cosinesimil","engine":"lucene","parameters":{"ef_construction":128,"m":16}}},
      "embeddingModel":{"type":"keyword"},
      "embeddingDimension":{"type":"integer"},
      "contentHash":{"type":"keyword"},
      "deleted":{"type":"boolean"}
    }
  }
}
```

MVP dimension is 384 for `sentence-transformers/all-MiniLM-L6-v2` as the default. Changing model dimension or HNSW engine requires a new index generation and mapping version. OpenSearch 2.19 calls its mapping type `flat_object` (introduced in 2.7); Elasticsearch's `flattened` type is not accepted by OpenSearch. See the [OpenSearch 2.19 flat object documentation](https://docs.opensearch.org/2.19/field-types/supported-field-types/flat-object/).

## Query behaviors

### Keyword

- BM25 on `title` and `content` using configured boosts.
- Phrase and exact matching use `match_phrase`/`term` where suitable.
- Highlight `content` and `title`.
- Metadata filters use `term`, `range` and `terms` clauses.
- Pagination uses `from`/`size` for MVP. `search_after` is an advanced implementation for deep stable pagination.

### Semantic

- Query vector is generated with the configured model.
- k-NN query is run against `embedding` with `ef_search` configuration.
- Candidate count is configurable; default MVP 100.
- A vector-only query returns only active non-deleted documents.

### Hybrid

- Run BM25 and k-NN candidate searches in parallel.
- Deduplicate chunk hits by `documentId` and choose each document's highest relevant chunk.
- Fuse ranks using Reciprocal Rank Fusion:

`score(d) = sum(1 / (60 + rank(d)))`

- `rrfK`, candidate sizes and final page size are validated and included in explain output.
- Initial snippet comes from the highest-scoring chunk containing matched text or the highest semantic chunk.

## Document version validation

OpenSearch `_id` is `documentId:chunkId` or `documentId:chunkIndex`. Before indexing each chunk:

1. read `_source.documentVersion` if existing,
2. compare against event version,
3. ignore event if event version is lower,
4. for equal version, use deterministic `_id` and update idempotently,
5. for higher version, bulk update.

Deletes remove chunks for `documentId` unless a newer version exists. A bulk delete-by-query is guarded by `documentId` and `documentVersion` if only a stale snapshot is removed.

## Bulk indexing

- Configurable batch size default 500 chunks, 5 MiB target, 100ms/operation timeout.
- `refresh=false` during bulk batch and normal configured refresh policy afterward.
- Partial failures are returned item-by-item and recorded; no global `COMPLETED` state until all chunks for the version succeed.
- Retrying a successful item is idempotent via deterministic `_id`.

## Reconciliation

A reconciliation run:

1. pages canonical document versions from PostgreSQL,
2. queries OpenSearch by `documentId` and verifies latest version,
3. identifies missing chunks, stale chunks and extra documents,
4. emits targeted reindex/delete commands,
5. verifies the repair and records counts.

Reconciliation is read-only until an explicit repair mode or control-plane approval.

## Cache key

Search cache key includes:

- normalized query,
- mode,
- filters canonical JSON,
- from/size,
- ranking parameters,
- index alias generation,
- embedding model ID and dimension,
- application search schema version.

Default TTL: 60 seconds. Advanced invalidation may use invalidation topics or versioned key generation. MVP uses TTL and alias-generation inclusion.
