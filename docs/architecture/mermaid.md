# Architecture Diagrams

## Ingestion sequence

```mermaid
sequenceDiagram
  actor Client
  participant Platform as platform-api
  participant PG as PostgreSQL
  participant S3 as S3 / MinIO
  participant Relay as Outbox relay
  participant Kafka
  participant Worker as document-worker
  participant Indexer as indexing-service
  participant Search as OpenSearch

  Client->>Platform: POST document + Idempotency-Key
  Platform->>Platform: Validate type, size, SSRF, metadata
  Platform->>S3: Store raw object
  Platform->>PG: Transaction: document/version/job/outbox
  Platform-->>Client: 202 documentId, version, jobId
  Relay->>PG: Read unpublished outbox
  Relay->>Kafka: Publish key=documentId
  Relay->>PG: Mark published after ack
  Kafka->>Worker: DocumentIngestionRequested
  Worker->>S3: Read raw object
  Worker->>Worker: Parse, deduplicate, chunk
  Worker->>S3: Store processed artifact
  Worker->>Kafka: DocumentProcessingCompleted
  Worker->>PG: Record processing receipt
  Kafka->>Indexer: Processing completion
  Indexer->>S3: Read processed artifact
  Indexer->>Search: Version-guarded atomic document replacement
```

## Search sequence

```mermaid
sequenceDiagram
  actor Client
  participant API as search-api
  participant Redis
  participant Embed as embedding endpoint
  participant OS as OpenSearch

  Client->>API: POST /search
  API->>API: Validate, normalize, resolve index alias
  API->>Redis: Get versioned cache key
  alt Cache hit
    Redis-->>API: cached response
  else Cache miss
    alt Semantic or hybrid
      API->>Embed: Embed query
      Embed-->>API: vector
      API->>OS: k-NN candidates
    end
    alt Keyword or hybrid
      API->>OS: BM25 candidates
    end
    API->>API: RRF or keyword ranking
    API->>Redis: Cache response with TTL
  end
  API-->>Client: SearchResponse
```

## Worker failure recovery

```mermaid
sequenceDiagram
  participant Kafka
  participant WorkerA as Worker A
  participant WorkerB as Worker B
  participant PG as PostgreSQL
  participant OS as OpenSearch

  Kafka->>WorkerA: Event (eventId E, doc V)
  WorkerA->>PG: Check consumer receipt
  WorkerA->>WorkerA: Parse/process and crash
  Note over Kafka,WorkerA: Offset uncommitted
  Kafka->>WorkerB: Redelivery E
  WorkerB->>PG: Check receipt / side effect
  alt Receipt absent
    WorkerB->>WorkerB: Process V
    WorkerB->>OS: Version-aware bulk index
    WorkerB->>PG: Receipt + status
  else Receipt present
    WorkerB->>PG: Acknowledge duplicate
  end
  WorkerB->>Kafka: Commit offset
```

## Reindex sequence

```mermaid
sequenceDiagram
  actor Operator
  participant Control as platform-api
  participant PG as PostgreSQL
  participant Kafka
  participant Worker as document-worker
  participant OS as OpenSearch

  Operator->>Control: POST reindex
  Control->>PG: Create reindex job
  Control->>OS: Create new physical index
  Control->>Kafka: Index requested events
  Kafka->>Worker: Reindex batch
  Worker->>OS: Bulk into new generation
  Worker->>OS: Validate and count
  Control->>OS: Atomic alias switch when ready
  Control->>PG: Mark reindex completed
  Control->>OS: Delete old index after retention window
```

## State diagram

```mermaid
stateDiagram-v2
  [*] --> PENDING_UPLOAD
  PENDING_UPLOAD --> PENDING_OUTBOX
  PENDING_OUTBOX --> QUEUED
  QUEUED --> PROCESSING
  PROCESSING --> INDEXING
  INDEXING --> COMPLETED

  PENDING_OUTBOX --> RETRY_WAIT
  PROCESSING --> RETRY_WAIT
  INDEXING --> RETRY_WAIT
  RETRY_WAIT --> PENDING_OUTBOX
  RETRY_WAIT --> PROCESSING
  RETRY_WAIT --> INDEXING

  RETRY_WAIT --> FAILED
  PROCESSING --> FAILED
  INDEXING --> FAILED
  COMPLETED --> REPLAY_REQUESTED
  REPLAY_REQUESTED --> QUEUED
  COMPLETED --> DELETED
  [*] --> CANCELLED
```
