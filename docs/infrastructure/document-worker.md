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
It does not generate vector embeddings, write processed chunk content, or
index OpenSearch records.

## Runtime and recovery behavior

- One explicit Kafka group (`document-worker-v1` by default) consumes the
  ingestion topic with automatic offset commits disabled.
- Output uses `acks=all` and Kafka producer idempotence. The worker commits the
  source offset only after the output send and durable PostgreSQL receipt, or
  after a stale event is recorded, or after a terminal error is published to
  the processing DLT.
- PostgreSQL `consumer_receipts` are keyed by consumer group and source event
  ID. Re-delivery with a stored receipt is acknowledged without fetching or
  processing the object again. Events older than the canonical
  `documents.current_version` are marked `STALE`; an event newer than canonical
  state is retried and then dead-lettered if the inconsistency persists.
- PostgreSQL `document_processing_fingerprints` provides durable fingerprints
  for exact and near-duplicate checks across worker restarts and local replicas.
  Fingerprint/receipt writes use the Java-owned Flyway schema and are limited to
  worker processing state.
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

## Current contract boundaries

The documented completed-event payload provides `chunkCount`, duplicate
indicators, language, chunk IDs and processing duration. Chunk text is not
stored or sent because that field is absent from the existing event schema;
OpenSearch indexing therefore remains incomplete until the event contract is
extended and approved. Embedding fields are omitted because vector embeddings
are explicitly out of scope.

Java ingestion supports `DELETE`, and the Kafka topic catalog includes
`document.deleted.v1`, but the repository does not define the deletion event
payload. To avoid inventing a contract, a delete request is sent to the
processing DLT with `DELETE_OUTPUT_CONTRACT_UNDEFINED`; it is not silently
acknowledged as successfully processed.

## Local run

The `dev` Compose profile now builds and starts the worker with the existing
Kafka, PostgreSQL and MinIO containers:

```powershell
.\infrastructure\docker\start.ps1
docker compose --env-file .env --profile dev ps
docker compose --env-file .env --profile dev logs -f document-worker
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
