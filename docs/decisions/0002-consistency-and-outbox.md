# ADR 0002: Consistency and Transactional Outbox

- Status: Accepted
- Date: 2026-12-18

## Context

Kafka publication cannot be made atomic with a PostgreSQL transaction. Direct publish before commit can deliver an event that no canonical row exists for; publish after commit can lose events on process failure.

## Decision

Use PostgreSQL as the source of truth for document metadata/jobs and an outbox table. Platform state and outbox record commit atomically. A relay publishes and acknowledges records, retrying publication. Consumers use event IDs, document versions and consumer receipts for idempotency.

The system provides at-least-once Kafka delivery and does not claim end-to-end exactly once.

## Alternatives considered

- Direct Kafka publish after DB commit: simple but loses events on crash.
- Kafka transaction and DB XA: unsupported operational complexity and fragile recovery.
- Event sourcing for all state: stronger history but excessive MVP complexity.

## Consequences

- accepted ingestion may not yet be searchable,
- duplicate events are harmless,
- stale versions are ignored,
- reconciliation repairs PostgreSQL/OpenSearch drift.
