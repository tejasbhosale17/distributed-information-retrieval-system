# Control plane operations

The Java `platform-api` owns durable job inspection, replay, current-index
reprocessing, reconciliation, pipeline pause state and operational counts.
Every `/api/v1/control/**` endpoint requires a JWT with `control.admin`.

## Job lifecycle

An accepted ingestion writes its job and outbox event in the same PostgreSQL
transaction. The outbox relay advances publication state after Kafka
acknowledgment. The Python worker claims a job with an incremented attempt,
owner, random lease token and expiry. It renews the lease during processing and
validates the token while persisting its receipt and fingerprint. The worker
does not commit its Kafka input until its output is published and receipt is
durable.

The platform consumes processing-completed events and moves the current job to
`INDEXING`. After a successful versioned OpenSearch write, the Java indexer
publishes `document.index.completed.v1`; the platform observer advances the
matching attempt to `COMPLETED`. Event receipts make observer delivery
idempotent. A DLT changes a job to `FAILED` only if its `jobAttempt` matches
the current database attempt. DLT deduplication includes the job attempt,
including for worker DLTs that retain the original ingestion event ID.
Deleted documents have a completed tombstone
indexing job and document status `DELETED`.

Expired `PROCESSING` leases are cleared and moved to `RETRY_WAIT` until the
attempt limit is reached, when the job becomes `FAILED`. The broker record is
not committed before a successful completion or DLT path, so a redelivery
claims a new token. A stale worker cannot persist receipt/fingerprint state
after its lease is lost. S3 writes and Kafka sends already in flight cannot be
cancelled by the fencing token. Attempts for the same input currently share an
artifact key, so an already-in-flight stale write can overwrite that artifact;
an already-in-flight stale completion can also reach the indexer. OpenSearch
external document versions prevent older document versions from overwriting
newer ones, but do not distinguish attempts at the same document version:
the first accepted same-version write wins. Thus stale cross-store side effects
are not fully fenced and require investigation/reconciliation.

On transition to `INDEXING`, the processing lease is cleared and an indexing
deadline is set. `INDEXING_TIMEOUT_SECONDS` defaults to 600 and must be positive;
choose it above expected queueing and indexing time. On expiry, the control
plane transactionally queues a new ingestion event for the same job and
document version, or marks the job failed when attempts are exhausted. Legacy
jobs without a deadline use their last-update time plus the configured timeout.
The new event can cause additional processing and does not fully fence stale
cross-store effects. This recovery was tested through the database and outbox;
automatic retry through the complete live pipeline has not been verified.
Observer receipts are written before state/attempt matching, so an unmatched
event is not reconsidered on redelivery with the same event ID.

A processing or index completion can reach the observer before the worker
persists its fingerprint. The observer clears the worker lease, so its
subsequent receipt/fingerprint transaction is rejected; redelivery can then
acknowledge the already-advanced job without storing the fingerprint. This
race remains unresolved; deduplication metadata is not guaranteed complete.

## Operator endpoints

Use the API contract in `docs/architecture/api-contracts.md` for request
parameters. The primary operations are:

```text
GET  /api/v1/control/jobs?state=FAILED&offset=0&limit=50
GET  /api/v1/control/jobs/{jobId}
POST /api/v1/control/jobs/{jobId}/replay
GET  /api/v1/control/dead-letters?offset=0&limit=50
POST /api/v1/control/reindex
POST /api/v1/control/reconcile
GET  /api/v1/control/reconciliations/{runId}
POST /api/v1/control/pipeline/pause
POST /api/v1/control/pipeline/resume
GET  /api/v1/control/stats
```

Failed-job replay is restricted to the document's current canonical version.
It creates a new job/outbox event and records the new job ID on the failed
source job; a repeated replay returns that same job. Dead-letter inspection
does not return stored event payloads through the list endpoint. Inspect
failure code/message and job history before replaying.

Reindex queues up to 500 current document versions into the configured active
physical index. Reconciliation checks up to 500 canonical documents against
the configured read alias and queues missing or behind live versions. Neither
operation creates a physical index generation or switches aliases. Reindex and
reconcile are intentionally repeatable and do not accept request idempotency
keys. Reconciliation does not enumerate extra OpenSearch-only documents and
currently has no cursor/offset parameter; it checks only the first bounded
document page, so it is not a full-corpus audit.
After the OpenSearch read, the reconciliation job, history, outbox records,
items and completed run state are committed together in PostgreSQL. If a
database write fails they roll back; the service attempts to mark the run
failed separately. A database outage or process crash may still leave a run
in `RUNNING` and requires operator inspection.

Pause is durable and prevents workers from claiming new work; workers rewind
fetched records rather than committing them. Already in-flight work may finish,
and the Java indexer continues consuming processing-completed records. Resume
allows worker claims to proceed.

## Failure response

| Condition | Durable outcome | Operator action |
|---|---|---|
| Kafka unavailable during ingestion | Outbox remains unpublished | Restore Kafka; relay retries and monitor oldest outbox age |
| Worker stops before committing input | Lease expires; record is redelivered | Check job history and wait for recovery or inspect attempt exhaustion |
| OpenSearch/indexer failure | Bounded exponential retry, then `document.index.dlq.v1` | Inspect the failed job/DLT and replay after dependency recovery |
| Processing permanent failure | `document.processing.dlq.v1`, then job `FAILED` | Inspect failure metadata and replay after correction |
| Completion publish timeout after index write | Input may be replayed; strict external versioning makes the index write safe | Allow retry; control observer deduplicates deterministic completion event IDs |
| Indexing completion or DLT lost | Deadline queues a fresh ingestion event, or fails at the attempt limit | Monitor job history and outbox; investigate repeated timeouts |
| PostgreSQL unavailable | Platform/worker database operations fail; no cross-store exactly-once guarantee | Restore PostgreSQL before attempting replay or reprocessing |
| OpenSearch unavailable during reconciliation | Run is marked failed and API returns retryable 503 | Restore OpenSearch and start a new bounded reconciliation |
| Database write fails during reconciliation | Job and outbox writes roll back; marking the run failed is best effort | Restore PostgreSQL, inspect any `RUNNING` run, and retry |

Kafka, PostgreSQL and OpenSearch do not share a transaction. The system
provides at-least-once delivery with idempotent/version-fenced effects, not
end-to-end exactly-once processing. Reindex and replay do not repair an
incompatible OpenSearch alias; use the documented controlled migration for an
existing persistent v1 index.

## Local validation

From the repository root, run the control-plane integration tests and worker
unit tests:

```powershell
$env:JAVA_TOOL_OPTIONS = '-Dapi.version=1.44'
$env:TEST_MINIO_IMAGE = 'minio/minio@sha256:14cea493d9a34af32f524e538b8346cf79f3321eff8e708c1e2960462bd8936e'
.\mvnw.cmd -pl services/platform-api -am test -B -ntp
workers\document-processing\.venv\Scripts\python.exe -m pytest workers\document-processing\tests\unit -q
```

Both Java integration services use Testcontainers and require Docker. The test
JWT decoder grants `control.admin` only to exercise the scope boundary; this
is not production identity-provider evidence.
