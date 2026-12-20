# Kafka Topics and Event Contracts

## Broker baseline

- Broker: Kafka 3.8.0 API baseline through Confluent 7.8.0 container.
- Replication factor: 1 local, production target >=3 when quorum nodes exist.
- Minimum in-sync replicas: 1 local, production target 2.
- Producer: acks=all, retries with bounded time, enable idempotence, unique event ID.
- Consumers: explicit group IDs, manual commits, bounded retry and DLT.
- Retention: 7 days ingestion/retry topics, 30 days DLT, configurable.
- Tombstone: deletion can use a typed deletion event rather than Kafka tombstones.

## Topic definitions

| Topic | Partitions MVP | Key | Producer | Consumer | Semantics |
|---|---:|---|---|---|---|
| `document.ingestion.requested.v1` | 12 | `documentId` | platform outbox relay | document-worker | New/update/delete request |
| `document.processing.completed.v1` | 12 | `documentId` | document-worker | Java indexing service | Parsed chunks or delete operation ready |
| `document.index.completed.v1` | 12 | `documentId` | indexing-service | platform-api observer/control plane | OpenSearch state result after indexing and confirmed publish |
| `document.index.requested.v1` | 12 | `documentId` | control plane/reindex | document-worker | Reserved; current control plane reuses ingestion request/outbox |
| `document.deleted.v1` | 12 | `documentId` | reserved | reconciliation/observer | Not currently emitted; deletion is a typed versioned completion/tombstone |
| `document.processing.retry.v1` | 12 | `documentId` | reserved | document-worker | Not currently used; worker retries inline with bounded delay |
| `document.processing.dlq.v1` | 12 | `documentId` | document-worker | operator/control replay | Terminal processing failure |
| `document.index.dlq.v1` | 12 | `documentId` | indexing-service | operator/control replay | Terminal indexing failure |

MVP can use 12 partitions on one local broker. The platform outbox only publishes ingestion; worker modules consume and emit completion. Separate completion/failed topics make ownership and replay visible.

## Partition key

The Kafka key is **always `documentId`** for these topics. Kafka key bytes are
the stable UUID string. Versions for one document go to the same partition
while the topic's partition count and partitioner remain unchanged. The relay
does not intentionally send a newer version while an earlier one is pending,
but a timed-out send can complete after a retry or a newer event. Kafka orders
records as appended, not necessarily by document version. Consumers must
deduplicate by event ID and compare `documentVersion`; they must not assume
strict application-version order across ambiguous sends, retries, or partition
count changes.

## Envelope

Every event uses a shared envelope:

```json
{
  "schemaVersion": "1.0",
  "eventId": "019...",
  "eventType": "DocumentIngestionRequested",
  "occurredAt": "2026-12-18T00:00:00Z",
  "producer": "platform-api",
  "correlationId": "019...",
  "documentId": "019...",
  "documentVersion": 1,
  "contentHash": "sha256-hex",
  "jobId": "019...",
  "payload": {}
}
```

CloudEvents-style metadata may be adopted only with a documented schema registry decision. `payload` is not a generic unvalidated map: Avro or JSON Schema with evolution rules will define each event type.

## Event: DocumentIngestionRequested

```json
{
  "operation": "UPSERT",
  "title": "Example",
  "source": "public-dataset",
  "sourceUri": "https://...",
  "mimeType": "text/plain",
  "languageHint": "en",
  "objectStorageKey": "documents/019.../v1/object",
  "metadata": {"category":"example"},
  "requestedAt": "2026-12-18T00:00:00Z"
}
```

`UPSERT|DELETE|REINDEX`. Reindex events may omit source storage fields if a canonical version object exists.

## Event: DocumentProcessingCompleted

The worker-to-indexer handoff extends the original payload additively. For an
UPSERT, `artifactKey` points into the configured S3-compatible documents bucket
to a UTF-8 JSON artifact containing document ID, version, raw content hash,
document metadata and chunk bodies with normalized dense embeddings. The object
is written before the Kafka event is published. Kafka records contain no raw
document text or vectors. The consumer validates identity, version and content
hash against the envelope. New UPSERT completion events include
`embeddingModel` and `embeddingDimension`, matching the artifact and each
chunk's vector length.

The `DELETE` operation has no artifact and represents a versioned tombstone.
Consumers that predate these additions cannot index the processed content; old
completion records with no artifact cannot be reconstructed by the indexer
alone and need reprocessing from their original ingestion event.

Completion IDs are deterministic per source event and job attempt. Attempt 1
retains the original UUIDv5 name `DocumentProcessingCompleted`; later attempts
use `DocumentProcessingCompleted:<jobAttempt>`. Retries within one attempt
reuse the ID, while a reclaimed lease emits a distinct ID. Older deployed
workers must be upgraded for this distinction to apply.

```json
{
  "operation": "UPSERT",
  "artifactKey": "processed/<document-id>/<version>/<event-id>.json",
  "chunkCount": 12,
  "exactDuplicate": false,
  "nearDuplicateOf": null,
  "language":"en",
  "chunkIds":["019..."],
  "processingDurationMs": 145,
  "embeddingModel":"sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2",
  "embeddingModelRevision":"e8f8c211226b894fcb81acc59f3b34ba3efd5f42",
  "embeddingDimension":384
}
```

The referenced artifact adds root `embeddingModel`, `embeddingModelRevision`
and `embeddingDimension` fields and one `embedding` array of finite normalized
float values to each
chunk object. The Java indexer verifies the array length, document/chunk
counts, and model metadata before indexing. The embedding service and new
`atomic-document-v2` vector mapping are specified in
[ADR 0006](../decisions/0006-local-multilingual-embeddings.md). The physical
index dimension is immutable; a dimension/model-generation change requires a
new index and controlled reindex/alias transition.

## Event: DocumentIndexCompleted

```json
{
  "schemaVersion":"1.0",
  "eventId":"deterministic UUID derived from processing event ID",
  "eventType":"DocumentIndexCompleted",
  "documentId":"019...",
  "documentVersion":3,
  "jobId":"019...",
  "jobAttempt":2,
  "contentHash":"sha256-hex",
  "payload":{
    "indexAlias":"documents-read",
    "chunksIndexed":12,
    "deleted":false,
    "completedAt":"2026-12-18T00:00:00Z"
  }
}
```

The indexer publishes this event synchronously after a successful bulk write
and before acknowledging the processing-completed record. Publication has a
bounded timeout. A failure retries the input; external versioning makes the
OpenSearch replay idempotent and deterministic event IDs let the platform
observer ignore duplicate completion events. Legacy processed events without
job identity can still index but do not advance a platform job.

The indexer DLT retains the original event and adds safe `control-failure-*`
headers for stage, code, bounded message and configured attempt count. The
platform control plane persists this metadata and fails the job only when the
dead-letter event's `jobAttempt` matches the current attempt. Processing DLTs
retain the original ingestion event ID; the control plane deduplicates DLTs by
source topic, event ID and job attempt, so a stale attempt cannot suppress a
later attempt's failure. Missing job attempts use a separate legacy bucket.

## Event: terminal failure

DLT payload is the original envelope plus:

```json
{
  "failure":{"component":"document-worker","stage":"PDF_PARSE","code":"PARSE_TIMEOUT","message":"safe summary","attempt":5,"retryable":false,"occurredAt":"..."}
}
```

Store stack traces in logs, not in Kafka, and never include secrets or raw document content.

## Delivery and retry

- First attempt immediate.
- Retry schedule: 1s, 5s, 30s, 2m, 10m with bounded jitter (MVP maximum 5 attempts).
- Retry topic retains original `eventId`, key and payload.
- Terminal event goes to DLT after attempt limit.
- Manual replay creates a new job and event ID because it is a new occurrence.
- Offset commit occurs after the consumer has written its receipt and side effect, or after explicitly deciding an old duplicate is ignored.

## Idempotency rules

Before processing, the consumer checks `(consumerGroup, eventId)` in PostgreSQL. If present, it acknowledges and commits. Otherwise it loads the canonical document version. Stale version is a no-op receipt, not a failure. For transactionally consistent PostgreSQL/OpenSearch side effects, the worker writes a receipt and processing state. OpenSearch state is still reconciled externally because distributed atomicity is impossible without XA.

## Schema evolution

- Backward-compatible field additions are preferred.
- Required fields are not removed or changed in place.
- Topics carry a major version.
- A breaking event creates a new topic version, a dual-read transition period and replay/reconciliation plan.
