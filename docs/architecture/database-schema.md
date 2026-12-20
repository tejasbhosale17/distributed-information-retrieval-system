# PostgreSQL Database Schema

The SQL below is the original target design, not an executable migration.
The implemented schema is defined by the versioned Flyway migrations under
`services/platform-api/src/main/resources/db/migration/`.
In particular, idempotency is scoped by authenticated subject rather than
nullable tenant ID, and content hashes are not unique per document: reverting
to earlier content still creates a new immutable version.

## Ownership

The `platform-api` service owns the PostgreSQL schema and Flyway migrations.
The Python worker uses a deliberately narrow shared-database contract: it reads
the current immutable document version, owns processing receipts and
fingerprints, and claims/renews its ingestion-job lease with a fencing token.
The Java control plane owns job history, retry recovery, replay links, dead
letters, pause state, and reconciliation records. This is a shared database
boundary for the MVP, not separate service-owned schemas.

## Tables

### `documents`

```sql
CREATE TABLE documents (
  id UUID PRIMARY KEY,
  tenant_id UUID NULL,
  title VARCHAR(500) NOT NULL,
  source VARCHAR(200) NOT NULL,
  source_uri TEXT NULL,
  current_version INTEGER NOT NULL DEFAULT 1,
  latest_completed_version INTEGER NULL,
  latest_indexed_version INTEGER NULL,
  status VARCHAR(30) NOT NULL,
  deleted_at TIMESTAMPTZ NULL,
  created_at TIMESTAMPTZ NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL
);
```

MVP may remain single-tenant while preserving `tenant_id` for future isolation. It must be indexed and enforced at query time.

### `document_versions`

```sql
CREATE TABLE document_versions (
  id UUID PRIMARY KEY,
  document_id UUID NOT NULL REFERENCES documents(id),
  version INTEGER NOT NULL,
  sha256 CHAR(64) NOT NULL,
  mime_type VARCHAR(100) NOT NULL,
  language_hint VARCHAR(20) NULL,
  object_storage_key TEXT NOT NULL,
  object_storage_etag VARCHAR(200) NULL,
  size_bytes BIGINT NOT NULL,
  metadata JSONB NOT NULL DEFAULT '{}',
  content_hash_version VARCHAR(30) NOT NULL DEFAULT 'SHA256_V1',
  near_duplicate_of UUID NULL,
  processing_status VARCHAR(30) NOT NULL,
  created_at TIMESTAMPTZ NOT NULL,
  UNIQUE(document_id, version),
  UNIQUE(document_id, sha256)
);
```

A duplicate content hash may create no new version when an identical update is accepted through ingestion-idempotency rules, but exact duplicate detection must remain deterministic. The final implementation decides whether this becomes no-op or a version containing a new object key.

### `ingestion_jobs`

```sql
CREATE TABLE ingestion_jobs (
  id UUID PRIMARY KEY,
  document_id UUID NOT NULL REFERENCES documents(id),
  document_version INTEGER NOT NULL,
  job_type VARCHAR(30) NOT NULL,
  state VARCHAR(30) NOT NULL,
  attempt INTEGER NOT NULL DEFAULT 0,
  lease_owner VARCHAR(200) NULL,
  lease_expires_at TIMESTAMPTZ NULL,
  next_attempt_at TIMESTAMPTZ NULL,
  last_error_code VARCHAR(100) NULL,
  last_error_message TEXT NULL,
  created_at TIMESTAMPTZ NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL,
  UNIQUE(document_id, document_version, id)
);

CREATE INDEX idx_jobs_claim ON ingestion_jobs(state, next_attempt_at, lease_expires_at);
CREATE INDEX idx_jobs_document ON ingestion_jobs(document_id, document_version);
```

### `job_history`

```sql
CREATE TABLE job_history (
  id BIGSERIAL PRIMARY KEY,
  job_id UUID NOT NULL,
  from_state VARCHAR(30) NULL,
  to_state VARCHAR(30) NOT NULL,
  reason VARCHAR(500) NULL,
  attempt INTEGER NOT NULL,
  occurred_at TIMESTAMPTZ NOT NULL
);
```

### `outbox_events`

```sql
CREATE TABLE outbox_events (
  id UUID PRIMARY KEY,
  event_type VARCHAR(150) NOT NULL,
  aggregate_type VARCHAR(50) NOT NULL,
  aggregate_id UUID NOT NULL,
  partition_key UUID NOT NULL,
  document_version INTEGER NULL,
  payload JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL,
  published_at TIMESTAMPTZ NULL,
  publish_attempt INTEGER NOT NULL DEFAULT 0,
  next_publish_attempt_at TIMESTAMPTZ NULL,
  last_error TEXT NULL
);

CREATE INDEX idx_outbox_pending ON outbox_events(published_at, next_publish_attempt_at, created_at);
```

The relay updates `published_at` only after broker acknowledgement and never deletes rows immediately in MVP. Purging is age-based after retention policy.

### `processed_chunks`

```sql
CREATE TABLE processed_chunks (
  id UUID PRIMARY KEY,
  document_id UUID NOT NULL REFERENCES documents(id),
  document_version INTEGER NOT NULL,
  chunk_index INTEGER NOT NULL,
  content TEXT NOT NULL,
  token_count INTEGER NOT NULL,
  embedding_model VARCHAR(200) NULL,
  embedding_dimension INTEGER NULL,
  created_at TIMESTAMPTZ NOT NULL,
  UNIQUE(document_id, document_version, chunk_index)
);
```

Raw chunk text may be stored for reconciliation and debugging. Storage limits, redaction and data retention are configurable.

### `consumer_receipts`

```sql
CREATE TABLE consumer_receipts (
  consumer_group VARCHAR(200) NOT NULL,
  event_id UUID NOT NULL,
  document_id UUID NOT NULL,
  document_version INTEGER NOT NULL,
  status VARCHAR(30) NOT NULL,
  processed_at TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (consumer_group, event_id)
);

CREATE INDEX idx_receipts_document ON consumer_receipts(document_id, document_version);
```

A receipt is written for duplicate, stale and successful events so no event is retried for a side-effect already acknowledged.

`V2__document_worker_receipts.sql` provisions the receipt table for the Python
worker. The same migration adds `document_processing_fingerprints`, keyed by
document/version, to support durable exact and SimHash near-duplicate checks.
The Java platform API remains the owner of the migration history.

`V3__control_plane.sql` adds the job lease token/expiry, retry limits and error
details; `dead_letter_events`, `control_event_receipts`, `pipeline_control`,
`reconciliation_runs` and `reconciliation_items`. `V4` adds
`ingestion_jobs.replayed_by_job_id` to make failed-job replay single-create
under repeated operator requests. Indexer DLT safe failure metadata is stored
with the original event. `V5` adds `job_attempt` and changes DLT deduplication
to `(source_topic, event_id, job_attempt)`; existing event payloads are
backfilled, with 0 reserved for missing or invalid attempt information.

### `idempotency_requests`

```sql
CREATE TABLE idempotency_requests (
  idempotency_key VARCHAR(128) NOT NULL,
  tenant_id UUID NULL,
  method VARCHAR(10) NOT NULL,
  request_path VARCHAR(300) NOT NULL,
  request_hash CHAR(64) NOT NULL,
  response_status INTEGER NOT NULL,
  response_body JSONB NULL,
  created_at TIMESTAMPTZ NOT NULL,
  expires_at TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (tenant_id, idempotency_key, method, request_path)
);
```

If key and hash differ, return `409`. Response replay uses a stored 202/job representation. Retention 24 hours default.

### `reconciliation_runs`

```sql
CREATE TABLE reconciliation_runs (
  id UUID PRIMARY KEY,
  trigger_type VARCHAR(30) NOT NULL,
  state VARCHAR(30) NOT NULL,
  started_at TIMESTAMPTZ NOT NULL,
  completed_at TIMESTAMPTZ NULL,
  missing_count INTEGER NOT NULL DEFAULT 0,
  stale_count INTEGER NOT NULL DEFAULT 0,
  extra_count INTEGER NOT NULL DEFAULT 0,
  repaired_count INTEGER NOT NULL DEFAULT 0,
  error_summary JSONB NULL
);
```

## Job state machine

Observed job flow:

- `PENDING_OUTBOX -> QUEUED -> PROCESSING -> INDEXING -> COMPLETED`
- An expired processing lease moves the job to `RETRY_WAIT`; delivery of the
  uncommitted Kafka record claims a new lease and increments `attempt`.
- A matching current-attempt DLT changes a nonterminal job to `FAILED`.
- Failed-job replay creates a new `PENDING_OUTBOX` job and links it from the
  source job; replay does not mutate the failed job back to active.
- Stale document versions may become `CANCELLED`. Logical deletion is a
  document status (`DELETED`); the job becomes `COMPLETED` after the indexed
  tombstone event.

The worker's record transaction locks and validates state, lease token and
expiry before writing its receipt/fingerprint. Control events are deduplicated
and fenced by `jobAttempt`. Job history records control-plane transitions;
there is not yet a database-enforced complete state-transition graph, and
indexer writes remain outside PostgreSQL transactions.

## Consistency constraints

- document version and outbox event insert in one transaction.
- status and job history transition in one transaction.
- leases use `WHERE lease_owner=? AND lease_expires_at > ?` or conditional re-claim with expiry.
- PostgreSQL foreign keys protect canonical ownership.
- background reconciliation detects and repairs drift with OpenSearch.
