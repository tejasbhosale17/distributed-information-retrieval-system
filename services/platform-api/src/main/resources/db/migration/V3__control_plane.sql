ALTER TABLE ingestion_jobs
    ADD COLUMN lease_owner varchar(200),
    ADD COLUMN lease_token uuid,
    ADD COLUMN lease_expires_at timestamptz,
    ADD COLUMN next_attempt_at timestamptz,
    ADD COLUMN max_attempts integer NOT NULL DEFAULT 5 CHECK (max_attempts BETWEEN 1 AND 20),
    ADD COLUMN last_error_code varchar(100),
    ADD COLUMN last_error_message varchar(1000),
    ADD COLUMN completed_at timestamptz;

CREATE INDEX ingestion_jobs_claim_idx
    ON ingestion_jobs (state, next_attempt_at, lease_expires_at, created_at);

CREATE TABLE dead_letter_events (
    id bigserial PRIMARY KEY,
    source_topic varchar(249) NOT NULL,
    event_id uuid,
    job_id uuid REFERENCES ingestion_jobs(id),
    document_id uuid,
    document_version integer CHECK (document_version IS NULL OR document_version > 0),
    failure_code varchar(100) NOT NULL,
    failure_message varchar(1000) NOT NULL,
    attempt integer NOT NULL DEFAULT 0 CHECK (attempt >= 0),
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    replayed_at timestamptz,
    UNIQUE (source_topic, event_id)
);

CREATE INDEX dead_letter_events_job_idx ON dead_letter_events (job_id, created_at DESC);
CREATE INDEX dead_letter_events_unreplayed_idx ON dead_letter_events (created_at DESC)
    WHERE replayed_at IS NULL;

CREATE TABLE control_event_receipts (
    consumer_group varchar(200) NOT NULL,
    event_id uuid NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_group, event_id)
);

CREATE TABLE pipeline_control (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    paused boolean NOT NULL DEFAULT false,
    reason varchar(500),
    changed_by varchar(200),
    changed_at timestamptz NOT NULL DEFAULT now()
);

INSERT INTO pipeline_control(singleton, paused) VALUES (true, false);

CREATE TABLE reconciliation_runs (
    id uuid PRIMARY KEY,
    state varchar(30) NOT NULL,
    requested_by varchar(200) NOT NULL,
    index_name varchar(255) NOT NULL,
    scanned integer NOT NULL DEFAULT 0,
    requeued integer NOT NULL DEFAULT 0,
    stale_indexed integer NOT NULL DEFAULT 0,
    failed integer NOT NULL DEFAULT 0,
    started_at timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz,
    error_code varchar(100)
);

CREATE TABLE reconciliation_items (
    run_id uuid NOT NULL REFERENCES reconciliation_runs(id),
    document_id uuid NOT NULL,
    canonical_version integer NOT NULL CHECK (canonical_version > 0),
    indexed_version integer,
    action varchar(30) NOT NULL,
    job_id uuid REFERENCES ingestion_jobs(id),
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, document_id)
);

CREATE INDEX reconciliation_runs_started_idx ON reconciliation_runs (started_at DESC);
