# ADR 0001: MVP Service Boundaries

- Status: Partially superseded by ADR 0005 and the requested Java indexing service
- Date: 2026-12-18

## Context

The specification requests six logical capabilities and asynchronous infrastructure. Splitting all capabilities into independent runtime services would create network, schema, deployment and observability cost before throughput or domain boundaries justify it.

## Decision

The original decision used four deployables:

1. Java `platform-api` combines ingestion and control-plane modules.
2. Java `search-api` owns retrieval/ranking.
3. Python `document-worker` combines parsing, processing and indexing stages.
4. Python `rag-api` is optional and disabled in MVP.

The subsequent indexing phase explicitly separates Java indexing from Python
document processing. `indexing-service` is therefore an additional deployable;
the Python worker no longer owns OpenSearch writes.

The Java standalone retrieval library remains Maven-library only.

## Alternatives considered

- Six independent services: strongest isolation, but substantial operational and integration complexity.
- One Java/Python monolith: weak language boundaries and poor scaling for embeddings.
- Separate Python parser/indexer services: unnecessary Kafka hops and duplicated idempotency before independent throughput evidence.

## Consequences

- ingestion/control-plane deployment and ownership remain explicit through modules,
- processing and indexing scale as one worker group,
- Kafka completion and DLQ events preserve stage observability,
- each deployable may be split later behind stable HTTP/Kafka contracts.

## Revisit criteria

Split `document-worker` only if independent parsing/indexing scaling, distinct failure isolation or isolated dependency lifecycles are measured requirements.
