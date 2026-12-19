# Indexing service

Consumes `document.processing.completed.v1`, reads bounded processed artifacts
from S3, and writes one versioned OpenSearch root document per logical document.
Each root contains nested chunks and aggregate BM25 text. Deletes are retained
as tombstones; never purge them while older events may be replayed. Identical
document versions must always describe identical immutable data, including
operation and artifact content. Strict `external` versioning makes the first
write at a given version win; retries and conflicting same-version writes
cannot replace it. To change processing output, allocate a new document version
or reindex into a fresh physical index generation. Conflicting same-version
events are treated as no-ops; upstream must prevent such conflicts for the
intended state to be guaranteed.

The service creates `documents-indexer-v2` and the `documents-read` (filtered)
and `documents-write` aliases only when absent. The strict v2 mapping includes
one 384-dimensional cosine `knn_vector` per nested chunk and records model ID,
pinned revision and dimension at the root. The configured
`EMBEDDING_DIMENSION` must match the embedding service and physical index
generation. The indexer validates artifact/event identity, vector dimensions,
finite values and normalization before writing. Existing aliases pointing
elsewhere or with incompatible settings cause startup failure; migration and
reindexing are operator-controlled. See ADR 0006 for the embedding contract
and controlled v1-to-v2 migration requirements. Processed records are acknowledged after a
successful bulk item or stale-version conflict. Failures are retried, then sent
to `document.index.dlq.v1`; an unsuccessful DLT publish prevents acknowledgement.
Retain and monitor the DLT and provide a replay procedure before production use.
Each Kafka poll is indexed in one bulk request. On a known failed item, preceding
successes are committed, the failed record is retried and eventually sent to the
DLT, and subsequent records are replayed. Preparation failures first write the
successfully prepared prefix. For request-level or malformed-response failures,
the entire poll is retried and may be sent to the DLT after exhaustion, since
the outcome of individual writes is unknown. Successful items may be replayed.
After a confirmed OpenSearch write, the indexer publishes
`document.index.completed.v1` with a deterministic event ID, `jobId` and
`jobAttempt` before acknowledging the source record. A publish timeout retries
the source record; external versioning makes its indexing side effect
idempotent. Completion events allow the platform control plane to move a job
to `COMPLETED`. Legacy completion events without a job identity do not update a
job. Retries use bounded exponential backoff; the default is three total
attempts with a 1-second initial delay and a 60-second delay cap.
`INDEXER_BATCH_SIZE`
controls the Kafka maximum poll size (default 10); tune it alongside artifact
limits and consumer poll interval to bound memory use and avoid rebalances.
The default 25 MiB artifact limit matches `WORKER_MAX_DOCUMENT_BYTES`; if
changing the worker limit, keep the indexer limit at least as large.

Search through `documents-read` uses its `deleted=false` filter; it does not
apply to direct GET-by-ID requests. Consumers using GET must inspect `deleted`
and treat tombstones as absent, or use a search query instead. This index uses
root-level `content` for BM25 search and nested `chunks`; chunk searches require
a nested query and inner hits, not queries written for a flat chunk index.

Configure `KAFKA_BOOTSTRAP_SERVERS`, `S3_ENDPOINT`, `S3_REGION`,
`DOCUMENTS_BUCKET`, `S3_ACCESS_KEY`, `S3_SECRET_KEY`, and `OPENSEARCH_URL`.
Optional `OPENSEARCH_USERNAME` and `OPENSEARCH_PASSWORD` enable Basic auth;
non-loopback OpenSearch endpoints require HTTPS and both credentials.
Unauthenticated HTTP is permitted only on loopback. `INDEXER_INDEX`,
`INDEXER_READ_ALIAS`, `INDEXER_WRITE_ALIAS`, `INDEXER_TOPIC`, `INDEXER_DLT`,
`INDEXER_RETRY_INTERVAL_MS`, `INDEXER_RETRY_ATTEMPTS`,
`INDEXER_MAX_ARTIFACT_BYTES`, `INDEXER_MAX_CHUNKS`, and
`INDEXER_MAX_CONTENT_CHARS`, `INDEXER_COMPLETION_TOPIC`, and
`INDEXER_COMPLETION_PUBLISH_TIMEOUT_MS` override defaults in `application.yml`. Provision
the input and DLT topics before starting when Kafka auto-creation is disabled.

From the repository root run `.\mvnw.cmd -pl services/indexing-service -am test`
and `.\mvnw.cmd -pl services/indexing-service -am package`. Set the environment
above and start the packaged Spring Boot jar with `java -jar
services\indexing-service\target\indexing-service-0.1.0-SNAPSHOT-exec.jar`.
The integration test requires Docker and the OpenSearch image. To use an
already-running **disposable empty** OpenSearch instance instead, set
`TEST_OPENSEARCH_URL` and run the `ExternalOpenSearchIntegrationTest` test.
This test creates indices and aliases in that instance. Kafka integration tests
use a disposable Testcontainers broker. Alternatively set
`TEST_KAFKA_BOOTSTRAP_SERVERS` and run `ExternalKafkaIntegrationTest` and
`ExternalKafkaDltFailureTest` against a **disposable empty** broker with topic
auto-creation disabled. These tests create topics and consumer groups.
