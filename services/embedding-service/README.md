# Local embedding service

The CPU-only FastAPI service generates normalized sentence embeddings for
document chunks and search queries. It has no paid API dependency. Its default
model and immutable Hugging Face revision are configured by
`EMBEDDING_MODEL` and `EMBEDDING_MODEL_REVISION`:

- Model: `sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2`
- Revision: `e8f8c211226b894fcb81acc59f3b34ba3efd5f42`
- Dimension: 384
- License: Apache-2.0 (per the model card)
- Device: CPU; default PyTorch intra/inter-op thread count is 2
- Batch size: 16 inference items, up to 64 texts per HTTP batch
- Normalization: L2; the OpenSearch mapping uses cosine similarity

The service accepts:

- `GET /health/live` — process liveness.
- `GET /health/ready` — 200 only after the model loads and validates its
  configured dimension; 503 before readiness.
- `GET /v1/model` — model ID, pinned revision, dimension, sequence limit and
  execution device.
- `POST /v1/embeddings/documents` — `{"texts":["chunk one","chunk two"]}` for
  batched chunk vectors.
- `POST /v1/embeddings/query` — `{"text":"search query"}` for one query vector.

Responses include model ID, revision, dimension and the vectors. The document
worker validates that identity on each inference response, validates finite
normalized values and dimensions, batches chunk requests, and uses the
configurable `EMBEDDING_REQUEST_TIMEOUT_SECONDS` HTTP timeout. Callers must
treat a timeout as an unknown inference outcome and retry within their own
bounded policy; embeddings are deterministic for the pinned model/input but
the service does not provide a durable request queue.

## Model limits and resources

The model card reports 384-dimensional embeddings and a 128-token maximum
sequence length. Longer chunks are truncated by the model for inference; the
processed chunk text is retained unmodified. The vector therefore represents
at most the model's first 128 tokens of a chunk. This is a compact multilingual
baseline, not a guarantee of equal quality in every language or domain. It is
not domain-adapted, does not identify language-specific token limits, and
semantic quality has not yet been benchmarked against relevance judgments.
Switching model ID or revision changes vector semantics and requires a fresh
index generation and reprocessing.

The model has about 0.1B parameters; float32 weights alone are approximately
400 MB (parameter count × four bytes). Runtime memory also includes PyTorch,
tokenizer state, activations, request batches and the HTTP process. Compose
limits the service to 2 GiB and 2 CPUs in `dev`; `benchmark` raises that to
3 GiB and 4 CPUs. Model files are cached in the persistent
`embedding-model-cache` volume. The first run downloads the pinned model from
Hugging Face and needs network access; subsequent starts use the cache.

On the current Docker CPU run, a warm 16-text batch of short sentences took
84 ms (about 190 texts/s) and the first measured single query took 381 ms.
Peak process RSS after the batch was 812,796 kB; Docker reported about 600 MiB
current usage under the 2 GiB dev limit. This is a one-batch observation on a
16-vCPU / 7.9-GiB Docker host with the service limited to 2 CPUs and 2 PyTorch
threads, not a sustained throughput benchmark. See `PROJECT_STATUS.md` for
test and runtime results.

## Index contract and rollout

Document vectors are stored per nested chunk in the versioned S3 processing
artifact. Kafka carries only the artifact key and model ID/revision/dimension
metadata. The Java indexing service validates each vector and writes it into
`chunks.embedding` in a fresh `atomic-document-v2` index. The index's vector
dimension is fixed at creation; the model service's `EMBEDDING_DIMENSION` and
the indexer dimension must match. See
[ADR 0006](../../docs/decisions/0006-local-multilingual-embeddings.md).

Do not repoint existing `documents-read` or `documents-write` aliases
automatically. Rebuild a fresh index generation, reprocess documents, validate
the vectors and only then perform an operator-controlled atomic alias switch.
The Java search API does not yet expose semantic or hybrid endpoints; query
embeddings are available for that follow-on work.

## Local CPU tests

Create a Python 3.11 environment. Install the CPU-only PyTorch wheel first,
then this package and its tests:

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --index-url https://download.pytorch.org/whl/cpu "torch==2.5.1+cpu"
python -m pip install -e ".[test]"
python -m pytest -q
$env:RUN_MODEL_SMOKE_TEST = '1'
python -m pytest -m model -s
```

The model smoke test downloads/loads the pinned model if it is not cached,
generates actual multilingual vectors on CPU, and asserts dimension,
finiteness and unit normalization.
