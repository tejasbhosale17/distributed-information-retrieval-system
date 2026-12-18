CREATE TABLE consumer_receipts (
    consumer_group varchar(200) NOT NULL,
    event_id uuid NOT NULL,
    document_id uuid NOT NULL REFERENCES documents(id),
    document_version integer NOT NULL CHECK (document_version > 0),
    status varchar(30) NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_group, event_id)
);

CREATE INDEX consumer_receipts_document_version_idx
    ON consumer_receipts (document_id, document_version);

CREATE TABLE document_processing_fingerprints (
    document_id uuid NOT NULL REFERENCES documents(id),
    document_version integer NOT NULL CHECK (document_version > 0),
    content_hash char(64) NOT NULL,
    simhash bit(64) NOT NULL,
    processed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (document_id, document_version)
);

CREATE INDEX document_processing_fingerprints_content_hash_idx
    ON document_processing_fingerprints (content_hash);
