# OpenSearch Index Design

**Indexing generation change:** ADR 0005 replaces the original flat
chunk-per-document layout shown below with a root document containing nested
chunks. The original mapping is retained here as a historical design; it is
not compatible with the new indexer. A new physical index and controlled alias
transition are required. The implementation's versioned mapping is the
authoritative definition for the new generation.

The current indexer's concrete mapping is defined in
`services/indexing-service/src/main/java/com/retrieval/indexing/OpenSearchIndex.java`.
Its keyword search fields are root `title` and aggregate `content`, both using
the standard analyzer and BM25 similarity. `source`, `language`, `mimeType`,
`documentId`, `documentVersion`, and `deleted` are filterable keyword/numeric
fields. The arbitrary `metadata` object is retained with indexing disabled;
its keys are not searchable or filterable. The read alias filters
`deleted=false`. Search uses only this alias and also adds the tombstone filter.

The standard analyzer applies Unicode word tokenization and lowercasing without
the educational module's stemming, stop-word removal, accent folding or
language-specific segmentation. The keyword API uses a boosted `multi_match`
over title and content (defaults 3:1), exact phrase mode when requested,
HTML-encoded highlights, exact totals and deterministic score/document-ID
ordering. It does not expose a custom BM25 implementation; OpenSearch/Lucene
computes the score and optional explanation. See `services/search-service/README.md`
for the controlled fixture comparison and the resulting scoring caveats.

The current implementation is `atomic-document-v2`: root-level
`embeddingModel`, `embeddingModelRevision` and `embeddingDimension`, plus one
configured-dimension `knn_vector` at `chunks.embedding` per nested chunk. The
default dimension is 384. Vector dimension is a physical-index invariant and
must match the embedding service output. The implementation and rollout
contract are documented in
[ADR 0006](../decisions/0006-local-multilingual-embeddings.md); do not add the
vector to an existing v1 index or repoint its aliases automatically.

## Aliases and index generations

MVP creates a versioned physical index per reindex generation, for example `documents-v20261218-0001`, and aliases:

- `documents-read`: points to the currently searchable generation.
- `documents-write`: points to the active write generation.

Updates require alias atomic update. Reindex writes to a new physical index and switches `documents-read` only after validation. Deletion and reconciliation work against `documents-write` and verify aliases.

## Historical logical chunk document

OpenSearch stores chunk records as the searchable unit. Canonical document metadata is duplicated into each chunk for filtering and result presentation.

## Historical index mapping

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

This block is a historical mapping proposal, not the current indexer schema.
The current vector field is nested at `chunks.embedding`; the configured model
is `sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2`, pinned to
revision `e8f8c211226b894fcb81acc59f3b34ba3efd5f42`. The old flat chunk mapping
used `metadata.flat_object`; the implemented atomic mapping uses an
index-disabled metadata object.

## Planned query behaviors

### Keyword

- BM25 on `title` and `content` using configured boosts.
- Phrase and exact matching use `match_phrase`/`term` where suitable.
- Highlight `content` and `title`.
- Metadata filters use `term`, `range` and `terms` clauses.
- Pagination uses `from`/`size` for MVP. `search_after` is an advanced implementation for deep stable pagination.

### Semantic

- Query vector is generated by the local embedding service with the same model
  identity as indexed vectors.
- k-NN query is run against nested `chunks.embedding` with `ef_search`
  configuration.
- Candidate count is configurable; default MVP 100.
- A vector-only query returns only active non-deleted documents.

### Hybrid

- Run BM25 and k-NN candidate searches in parallel.
- Deduplicate chunk hits by `documentId` and choose each document's highest relevant chunk.
- Fuse ranks using Reciprocal Rank Fusion:

`score(d) = sum(1 / (60 + rank(d)))`

- `rrfK`, candidate sizes and final page size are validated and included in explain output.
- Initial snippet comes from the highest-scoring chunk containing matched text or the highest semantic chunk.

## Historical document version proposal

The previously proposed read-then-compare on individual chunks is not safe
against concurrent writers or partial bulk failures. Do not implement that
algorithm. The new design uses one root document per `documentId`, an atomic
external-versioned replacement of its entire nested chunk collection, and a
versioned tombstone that survives deletion. See ADR 0005.

## Coordinated vector mapping (v2)

The v2 mapping keeps the atomic root-document design and adds vectors to each
nested chunk. The essential mapping shape is:

```json
{
  "mappings": {
    "_meta": {
      "indexer_schema": "atomic-document-v2",
      "embedding_dimension": 384
    },
    "properties": {
      "embeddingModel": { "type": "keyword" },
      "embeddingDimension": { "type": "integer" },
      "chunks": {
        "type": "nested",
        "dynamic": "strict",
        "properties": {
          "chunkId": { "type": "keyword" },
          "chunkIndex": { "type": "integer" },
          "content": { "type": "text" },
          "embedding": {
            "type": "knn_vector",
            "dimension": 384,
            "method": {
              "name": "hnsw",
              "space_type": "cosinesimil",
              "engine": "lucene",
              "parameters": { "ef_construction": 128, "m": 16 }
            }
          }
        }
      }
    }
  }
}
```

The mapping dimension is configured when creating a fresh physical index and
cannot be changed in place. A rollout provisions a new v2 index, regenerates
processed artifacts using the selected model revision, validates vectors and
sample search, then atomically switches aliases under operator control.
Existing aliases and v1 indices remain untouched until that transition is
approved. Search API semantic/hybrid endpoints are not implemented by this
change.

## Historical bulk indexing proposal

The original multi-chunk batching proposal does not describe the implemented
root-document replacement. Refer to the indexing service for its actual bulk
request and per-item retry behavior.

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
