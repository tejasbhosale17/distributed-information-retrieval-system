# Project Status

Last updated: 2026-12-18

## Current phase

**Phase 1 — Architecture and Foundation** is planned, but application implementation has not started. Architecture and planning documents are being created as the current task.

## Status legend

- **Not started** — no implementation exists.
- **Designed** — contracts and decisions are documented, code not present.
- **In progress** — partial implementation exists.
- **Complete** — implementation and relevant validation evidence exist.
- **Blocked** — external prerequisite or unresolved decision prevents progress.

## Phase status

| Phase | Status | Evidence / blocker |
|---|---|---|
| 1. Architecture and foundation | In progress | Architecture and roadmap created; repository application skeleton not yet created |
| 2. Document ingestion | Not started | Requires approved architecture first |
| 3. Processing and indexing | Not started | Requires ingestion/outbox foundation |
| 4. Keyword retrieval | Not started | Requires index data |
| 5. Semantic and hybrid retrieval | Not started | Requires embeddings and index vectors |
| 6. Control plane and reliability | Not started | Requires job model and consumers |
| 7. Optional RAG | Not started | Advanced; core search is prerequisite |
| 8. Observability and deployment | Not started | Compose and services must first exist |
| 9. Benchmarking and documentation | Not started | Dataset and implementation results required |

## Capability status

| Area | Status | Notes |
|---|---|---|
| Java 21 environment | Available | Temurin 21.0.10 detected |
| Python environment | Available | Python 3.11.9 detected |
| Docker | Available | Docker 29.9.2 detected |
| Docker Compose | Available | Compose v5.6.1 detected |
| Maven CLI | Not available in PATH | Maven Wrapper must be added in implementation |
| Architecture | Designed | See `ARCHITECTURE.md` |
| REST contract | Designed | See `docs/architecture/api-contracts.md` |
| Kafka contract | Designed | See `docs/architecture/kafka-topics.md` |
| Database contract | Designed | See `docs/architecture/database-schema.md` |
| OpenSearch contract | Designed | See `docs/architecture/opensearch-index.md` |
| Consistency/recovery | Designed | See architecture and implementation plan |
| Application code | Not started | No application functionality implemented |
| Test suite | Not started | No fabricated test claims |
| Benchmarks | Not started | No performance numbers claimed |
| Deployment | Not started | Docker Compose and Kubernetes remain future work |

## Files created or modified in this phase

- `ARCHITECTURE.md` — complete MVP and advanced architecture proposal.
- `IMPLEMENTATION_PLAN.md` — phase plan, tradeoffs and acceptance criteria.
- `PROJECT_STATUS.md` — this status baseline.
- `docs/architecture/` — detailed architecture contracts.
- `docs/decisions/` — architecture decision records.

## Known limitations

- Maven is not currently available via `mvn` in PATH; implementation must include or use the Maven Wrapper.
- Exact dependency patch releases may be changed if official compatibility/build validation finds conflicts.
- Hardware and benchmark capacity are unknown and no benchmark target is guaranteed.
- No OpenSearch, Kafka or cloud deployment has been performed.
- RAG, Kubernetes and full benchmark profiles are advanced and not MVP requirements.

## Next step

After this architecture task is reviewed and approved, begin only **Phase 1: Architecture and Foundation**. Do not begin application functionality in the next response unless explicitly approved as part of the implementation phase.

## Validation instructions

Architecture documentation can be validated by:

- reviewing Mermaid diagrams with a Mermaid-compatible renderer,
- confirming service ownership and data ownership do not conflict,
- checking that every REST, Kafka, DB and index contract is present,
- checking that the MVP/advanced boundary is explicit,
- confirming all acceptance criteria are measurable and implementation-neutral.
