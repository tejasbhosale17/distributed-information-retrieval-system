# ADR 0006: Local multilingual document and query embeddings

Status: Accepted

## Context

The processing completion contract already carries `embeddingModel` and
`embeddingDimension`, and the OpenSearch design reserves a 384-dimensional
cosine vector. The Java indexer, however, currently rejects vector data: its
`atomic-document-v1` strict mapping has nested chunk text but no nested vector
field. Adding vectors only in Python would leave them silently unindexed or
make the Java consumer reject the artifact.

## Decision

- Run a local CPU-only Python embedding HTTP service; no paid or external
  inference API is required.
- Default to
  `sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2`, pinned to
  Hugging Face revision
  `e8f8c211226b894fcb81acc59f3b34ba3efd5f42`. The model card describes a
  multilingual 384-dimensional sentence embedding model and declares Apache-2.0.
- Normalize vectors and use cosine similarity. The selected model, immutable
  model revision and measured output dimension are reported by health/model
  endpoints, included in the existing version-1 completion event fields, and
  stored at the root of each processed artifact/index document.
- Store one vector per nested chunk in the S3 processing artifact. Kafka
  carries the artifact reference and existing model/dimension fields, not the
  vectors or raw text.
- Coordinate the consumer and mapping: Java indexing schema becomes
  `atomic-document-v2`, with a `knn_vector` of configured dimension on
  `chunks.embedding`. The indexer validates vector count, finiteness,
  dimension, and event/artifact model identity before writing.
- Keep the configured index dimension fixed for an index generation. Any
  dimension change requires a new physical index, reprocessing, validation,
  and an explicit atomic alias transition. Do not mutate or automatically
  repoint an existing index/alias.
- The same service exposes query embedding requests using the same model,
  revision, normalization and vector dimension as document chunks.

## Consequences

- This is an additive payload extension to the existing
  `DocumentProcessingCompleted` version-1 contract. New UPSERT completions
  provide `embeddingModel` and `embeddingDimension`; chunk vectors remain in
  the referenced artifact.
- Existing `atomic-document-v1` indices cannot accept nested chunk vectors.
  Migration requires a fresh v2 generation and reprocessing/reindexing; the
  service must not switch aliases automatically.
- The model has a 128-token input limit per text. Existing chunks can be
  longer, so the embedding service truncates consistently to the model limit;
  document chunk text itself is unchanged.
- CPU inference reduces accelerator requirements but has lower throughput than
  a GPU. The roughly 0.1B-parameter float32 model requires about 400 MB for
  weights alone; tokenizer, PyTorch, activations, server and batching require
  additional memory. Runtime RSS and throughput must be measured locally
  before making deployment/performance claims.
- Changing model ID or revision changes vector meaning. Search must use the
  same embedding identity as indexed vectors; mixed model generations must not
  share a vector field.

## References

- [Hugging Face model card](https://huggingface.co/sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2)
- [Hugging Face pinned model revision](https://huggingface.co/sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2/tree/e8f8c211226b894fcb81acc59f3b34ba3efd5f42)
- [OpenSearch 2.19 k-NN vector field](https://docs.opensearch.org/2.19/field-types/supported-field-types/knn-vector/)
