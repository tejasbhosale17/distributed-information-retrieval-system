# ADR 0005: Atomic document and chunk replacement

Status: Accepted for the indexing implementation

## Context

The original design indexed chunks as independent OpenSearch documents. A
version check followed by a bulk update and delete-by-query cannot atomically
replace a document's chunk set. A crash or competing older event could leave
obsolete chunks searchable or resurrect an already deleted document.

The Python worker publishes chunk text through a durable processing artifact,
not merely identifiers. The later embedding extension adds per-chunk vectors
to this artifact without changing the atomic root-document replacement rule.

## Decision

The worker publishes a reference to a versioned processing artifact in
S3-compatible storage, keeping the existing event envelope and fields and
adding operation and artifact-reference fields. The artifact includes the
document metadata and chunk content; large bodies do not travel over Kafka.
The indexer validates the artifact against the event before indexing.

Each logical document is one OpenSearch root document with nested chunks and
aggregate searchable text. Replacing the root replaces the entire chunk set
atomically. The document ID is the OpenSearch ID; its monotonically increasing
document version is used with strict OpenSearch `external` versioning. The
first successful write of a version wins; equal-version replays cannot
overwrite it. A deletion is an indexed, versioned tombstone rather than a
physical delete. The read alias filters out tombstones, while the write alias
addresses the same generation. External version checks protect against
out-of-order writes across consumer instances.

## Tradeoffs

- Atomic replacement costs a full root-document rewrite on every version; it
  avoids the much more complex multi-document publication and garbage
  collection protocol.
- Root text supports ordinary BM25 queries. Chunk-level retrieval requires a
  nested query and inner hits, unlike the former flat chunk-index proposal.
- Tombstones must not be purged while older events can be replayed. A future
  retention strategy must account for Kafka retention and backups.
- This is a new physical mapping generation. Existing aliases or indices must
  not be silently repointed or discarded; migration and reindexing need an
  explicit controlled operation. Reprocessing a version with different output
  requires a new index generation or a newly allocated document version.
- Publication and OpenSearch writes remain at least once, not end-to-end
  exactly once. Durable artifacts and tombstones are required for recovery.

## References

- [OpenSearch 2.19 external versioning](https://docs.opensearch.org/2.19/api-reference/document-apis/index-document/)
- [OpenSearch 2.19 nested fields](https://docs.opensearch.org/2.19/field-types/supported-field-types/nested/)
- [OpenSearch 2.19 bulk item results](https://docs.opensearch.org/2.19/api-reference/document-apis/bulk/)
