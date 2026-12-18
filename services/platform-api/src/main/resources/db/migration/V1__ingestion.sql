CREATE TABLE documents (
    id uuid PRIMARY KEY,
    title varchar(500) NOT NULL,
    source varchar(200) NOT NULL,
    source_uri text,
    current_version integer NOT NULL CHECK (current_version > 0),
    status varchar(30) NOT NULL,
    deleted_at timestamptz,
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL
);

CREATE TABLE document_versions (
    id uuid PRIMARY KEY,
    document_id uuid NOT NULL REFERENCES documents(id),
    version integer NOT NULL CHECK (version > 0),
    sha256 char(64) NOT NULL,
    mime_type varchar(100) NOT NULL,
    language_hint varchar(20),
    object_storage_key text NOT NULL,
    size_bytes bigint NOT NULL CHECK (size_bytes >= 0),
    metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at timestamptz NOT NULL,
    UNIQUE (document_id, version)
);

CREATE TABLE ingestion_jobs (
    id uuid PRIMARY KEY,
    document_id uuid NOT NULL REFERENCES documents(id),
    document_version integer NOT NULL CHECK (document_version > 0),
    job_type varchar(30) NOT NULL,
    state varchar(30) NOT NULL,
    attempt integer NOT NULL DEFAULT 0 CHECK (attempt >= 0),
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL
);

CREATE INDEX ingestion_jobs_document_version_idx
    ON ingestion_jobs (document_id, document_version, created_at DESC);

CREATE TABLE job_history (
    id bigserial PRIMARY KEY,
    job_id uuid NOT NULL REFERENCES ingestion_jobs(id),
    from_state varchar(30),
    to_state varchar(30) NOT NULL,
    reason varchar(500),
    attempt integer NOT NULL DEFAULT 0 CHECK (attempt >= 0),
    occurred_at timestamptz NOT NULL
);

CREATE INDEX job_history_job_id_id_idx ON job_history (job_id, id);

CREATE TABLE idempotency_requests (
    principal varchar(200) NOT NULL,
    idempotency_key varchar(128) NOT NULL,
    method varchar(10) NOT NULL,
    request_path varchar(300) NOT NULL,
    request_hash char(64) NOT NULL,
    response_body jsonb NOT NULL,
    created_at timestamptz NOT NULL,
    PRIMARY KEY (principal, idempotency_key, method, request_path)
);

CREATE TABLE outbox_events (
    id uuid PRIMARY KEY,
    event_type varchar(150) NOT NULL,
    aggregate_id uuid NOT NULL,
    partition_key uuid NOT NULL,
    document_version integer NOT NULL CHECK (document_version > 0),
    job_id uuid NOT NULL REFERENCES ingestion_jobs(id),
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL,
    published_at timestamptz,
    publish_attempt integer NOT NULL DEFAULT 0 CHECK (publish_attempt >= 0),
    next_publish_attempt_at timestamptz,
    last_error text
);

CREATE INDEX outbox_events_unpublished_order_idx
    ON outbox_events (aggregate_id, document_version, created_at, id)
    WHERE published_at IS NULL;

CREATE INDEX outbox_events_unpublished_due_idx
    ON outbox_events (next_publish_attempt_at, created_at, id)
    WHERE published_at IS NULL;
