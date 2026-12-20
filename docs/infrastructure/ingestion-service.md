# Running the ingestion service

This service runs on Java 21. From the repository root, start the existing
development infrastructure as described in `local-development.md`. The Kafka
topic and MinIO bucket must already be initialized. Configure these environment
variables in the shell; do not commit real credentials:

```powershell
$env:DATABASE_URL = 'jdbc:postgresql://localhost:5433/retrieval'
$env:DATABASE_USER = 'retrieval'
$env:DATABASE_PASSWORD = '<local-postgres-password>'
$env:S3_ENDPOINT = 'http://localhost:9000'
$env:S3_ACCESS_KEY = '<local-minio-user>'
$env:S3_SECRET_KEY = '<local-minio-password>'
$env:DOCUMENTS_BUCKET = 'documents'
$env:KAFKA_BOOTSTRAP_SERVERS = 'localhost:9094'
$env:JWT_ISSUER_URI = 'https://your-issuer.example'
$env:JWT_AUDIENCE = 'platform-api'
.\mvnw.cmd -pl services\platform-api spring-boot:run
```

Configure a real issuer capable of issuing signed tokens with the configured
audience, an expiration claim, and the `documents.write` or `documents.read` scopes. No default
identity or credentials are provided. Use TLS at the external ingress, restrict
access to infrastructure, and provision least-privilege S3 credentials in a
non-local deployment. The local Compose stack is not production-secure.

Example request (replace the token):

```powershell
$headers = @{ Authorization = 'Bearer <token>'; 'Idempotency-Key' = 'example-1' }
$body = @{ title = 'Example'; source = 'local'; mimeType = 'text/plain'; content = 'hello' } | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri http://localhost:8080/api/v1/documents -Headers $headers -ContentType 'application/json' -Body $body
```

The returned status URL is readable using a token with `documents.read`.
`GET /api/v1/documents/{id}` returns an ETag usable as `If-Match` on update or
delete. Delete is a versioned logical tombstone propagated to the search
index; physical deletion of stored objects is not implemented.

## Failure and recovery boundaries

- The service uploads a unique immutable object before committing database
  state. A failed upload produces no accepted job; retry with the same key.
  An upload may have succeeded despite a timeout, or the database may fail or
  roll back afterward, leaving an unreferenced object. Do not automatically
  delete on an ambiguous commit: the transaction might have committed.
  Operators must compare object inventory with `document_versions` and
  remove only confirmed, sufficiently old unreferenced objects, including
  old S3 object versions when bucket versioning is enabled. Automated orphan
  sweeping is not implemented.
- Metadata, version, job, history, idempotency response and outbox insertion
  share one PostgreSQL transaction. If a response is lost after commit, repeat
  the same request and key to obtain the original response.
- Kafka outages leave the outbox entry pending for retry. A broker acknowledgment
  followed by a database failure can publish the same stable `eventId` again.
  Downstream consumers must be idempotent and compare document versions; this
  service provides at-least-once publication, not end-to-end exactly-once.
  A timed-out send may still reach Kafka later, including after a newer version;
  partition keys alone do not eliminate this reordering.
- The relay processes at most one event per poll and holds a database row lock
  while waiting for the broker. Its default one-second poll is deliberately
  conservative, not a throughput claim. Monitor outbox backlog and tune only
  after measuring load; scaling and batching are future work.
- PostgreSQL or S3 durability depends on their own storage and backup settings.
  The local single-node Compose stack is not highly available. Processing and
  indexing completion events update job status asynchronously through the
  platform control plane; HTTP 202 does not guarantee that the document has
  been indexed or is visible to search.

  The application does not yet implement distributed rate limiting or a
  streaming limit on JSON request bodies before deserialization. Deploy behind a
  trusted ingress enforcing authentication, request-rate limits, and a maximum
  request body size (no more than 105 MiB for bulk and 26 MiB for single
  uploads). Application-level byte limits apply after JSON deserialization.

## Validation commands

```powershell
.\mvnw.cmd -B test
.\mvnw.cmd -B package
```

Integration tests start PostgreSQL, Kafka and MinIO using Testcontainers and
require a responsive Docker Engine and access to their pinned images. They
must not be treated as passing if Docker or image downloads are unavailable.
In this environment Docker 29 also required
`$env:JAVA_TOOL_OPTIONS = '-Dapi.version=1.44'` for Testcontainers 1.20.4.
If the planned MinIO release cannot be downloaded, `TEST_MINIO_IMAGE` may
select an already available, compatible image for testing; record the exact
image and do not claim the planned image was tested. The currently pinned
Compose MinIO tag was unavailable from the registries here.
