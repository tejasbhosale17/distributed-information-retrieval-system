# Python Document Worker

The worker consumes `DocumentIngestionRequested` records from
`document.ingestion.requested.v1`, retrieves the exact object named by
`payload.objectStorageKey` from the configured S3-compatible bucket, and
publishes the existing `DocumentProcessingCompleted` envelope to
`document.processing.completed.v1`. It does not create or alter the Java
ingestion event schema. Document ID, immutable version, job ID, correlation ID
and content hash are preserved. Chunk IDs are deterministic for the
document/version/chunk index.

The worker currently extracts plain text, JSON, HTML and PDF text; removes
HTML script/style content; normalizes Unicode and whitespace; tokenizes text;
identifies language with a deterministic `langdetect` seed; chunks into
overlapping token windows; validates the downloaded bytes against the supplied
SHA-256; and performs exact duplicate and 64-bit SimHash near-duplicate checks.
For UPSERTs it requests batched, normalized CPU embeddings from the local
embedding service, validates model ID/revision/dimension and stores the vectors
beside chunk text in the processed S3 artifact. The Kafka completion event
carries only the artifact key and embedding identity, not vectors or document
text. The worker does not index OpenSearch records itself.

## Runtime and recovery behavior

- One explicit Kafka group (`document-worker-v1` by default) consumes the
  ingestion topic with automatic offset commits disabled.
- Output uses `acks=all` and Kafka producer idempotence. The worker commits the
  source offset only after the output send and durable PostgreSQL receipt, or
  after a stale event is recorded, or after a terminal error is published to
  the processing DLT.
- Before processing, a worker atomically claims the durable ingestion job,
  increments its `attempt` and receives a random lease token and expiry.
  Heartbeats renew the lease. Receipt/fingerprint persistence checks the
  current token and lease in the same PostgreSQL transaction; a worker that
  loses the lease rewinds the Kafka record and does not commit it.
- The worker checks the durable pause flag before claiming new work. A paused
  worker rewinds rather than advancing its consumer offset. In-flight work may
  finish, and an unavailable PostgreSQL database prevents claims/receipts.
- PostgreSQL `consumer_receipts` are keyed by consumer group and source event
  ID. Re-delivery with a stored receipt is acknowledged without fetching or
  processing the object again. Events older than the canonical
  `documents.current_version` are marked `STALE`; an event newer than canonical
  state is retried and then dead-lettered if the inconsistency persists.
- PostgreSQL `document_processing_fingerprints` provides durable fingerprints
  for exact and near-duplicate checks across worker restarts and local replicas.
  Fingerprint/receipt writes use the Java-owned Flyway schema and are limited to
  worker processing state.
- The worker requires `EMBEDDING_SERVICE_URL` and uses bounded batch requests
  with `EMBEDDING_REQUEST_TIMEOUT_SECONDS`. Embedding service failures follow
  the same bounded retry/DLT path as other processing failures. The configured
  model dimension must match both the indexer and physical index generation.
- Processing retries are bounded to five attempts by default. Delays use
  exponential backoff with jitter (up to 1, 5, 30 and 120 seconds for the
  applicable retries). A terminal event is copied to
  `document.processing.dlq.v1` with the contract's `failure` object; raw
  document text and stack traces are not logged or attached. Failure to publish
  the output or DLT leaves the source offset uncommitted for Kafka redelivery.
- SIGINT/SIGTERM stops intake and allows the current record handling to finish.
  Compose grants three minutes for shutdown, longer than the configured maximum
  inline retry delays.
- PostgreSQL and S3 calls have bounded connection/read timeouts. Document byte,
  extracted-character, token and PDF-page limits bound local memory/CPU use.

Delivery is at least once, not end-to-end exactly once. If output publication
succeeds but the subsequent PostgreSQL receipt write fails, the input record
is redelivered and the output may be published again. The derived output event
ID is deterministic from the input event ID and event type so downstream
consumers can deduplicate it using their event receipt.

The worker performs bounded inline retries rather than publishing retry
records to `document.processing.retry.v1`; an uncommitted failed record blocks
its assigned partition while retries run. A separate delayed retry scheduler is
future work.

## Indexing handoff

The completed-event payload retains its original fields and adds `operation`
and, for UPSERT, `artifactKey` and embedding model ID/revision/dimension. The
artifact is stored before event publication at
`processed/{documentId}/{version}/{ingestionEventId}.json`. It contains
document identity, version, raw content hash, metadata, detected language and
the ordered chunks with IDs, text and normalized vectors. Chunk text is formed
by joining the normalized tokens with spaces. DELETE produces a completion
event with no artifact and an empty chunk list. The Kafka key remains the
document ID.

Artifact writes are idempotent on source event ID; retries after an ambiguous
publish can produce the same completion event again. The worker's configured
document byte limit also bounds the encoded artifact, so chunk overlap or JSON
encoding can make an otherwise acceptable raw document exceed that limit.
Such events are sent to the processing DLT after the applicable retry policy.
Existing historical completion events without artifact references or model
metadata require reprocessing before vector indexing.

## Local run

The `dev` Compose profile builds and starts the embedding service and worker
with the existing Kafka, PostgreSQL and MinIO containers:

```powershell
.\infrastructure\docker\start.ps1
docker compose --env-file .env --profile dev ps
docker compose --env-file .env --profile dev logs -f document-worker
Invoke-RestMethod http://localhost:8081/v1/model
```

The Java platform API must be started as described in
`docs/infrastructure/ingestion-service.md` so Flyway applies
`V2__document_worker_receipts.sql`. Use the host endpoints for Kafka (`localhost:9094`)
and MinIO (`localhost:9000`) in the Java process; the worker uses service DNS
names inside Compose.

## Tests

From `workers/document-processing`:

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -e ".[test]"
python -m pytest tests\unit
```

The integration test drives the Java `POST /api/v1/documents` endpoint and
waits for the worker's processed event. It requires the development Compose
stack, the host-run Java service, and a valid write-scope JWT:

```powershell
$env:KAFKA_BOOTSTRAP_SERVERS = 'localhost:9094'
$env:PLATFORM_API_URL = 'http://localhost:8080'
$env:PLATFORM_API_TOKEN = '<valid-local-write-scope-token>'
python -m pytest -m integration tests\integration
```

Never put a real token in `.env.example`, source control, or test output.

The local embedding model, endpoint limits, model identity, memory and
measured CPU inference are documented in
`services/embedding-service/README.md` and `PROJECT_STATUS.md`.
