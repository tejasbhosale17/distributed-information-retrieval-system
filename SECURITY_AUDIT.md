# Security Audit

Audit date: 2026-12-20

## Executive summary

No independently verified exploitable Critical vulnerability was established
in this audit. This is not a penetration test, a complete secret scan or a
production security certification. The largest risks are lack of
per-document/tenant authorization, historical unresolved dependency scan
findings, the unauthenticated RAG service boundary, lack of request rate
limits, and cross-store reliability/security boundaries.

### Severity counts

| Severity | Verified findings |
|---|---:|
| Critical | 0 confirmed |
| High | 3 risk findings (conditional on deployment/exposure; see below) |
| Medium | 4 |
| Low | 2 |

The High count describes material risks requiring resolution before
production, not three confirmed remote exploits.

## Findings

### High

**S1 - Authorization is single-tenant and scope-wide.** Search authorization
checks the `search.read` scope, but there is no tenant or per-document access
policy; a valid reader can query all indexed documents. The platform and
control-plane scope checks similarly do not establish tenant ownership.
Impact: cross-tenant exposure if used for multiple customers or if tokens are
issued too broadly. Evidence: [search-service README](services/search-service/README.md)
and [platform security configuration](services/platform-api/src/main/java/com/retrieval/platform/ingestion/InfrastructureConfiguration.java).
Fix: add tenant/document ownership to canonical metadata, enforce it in every
search/control path and cache key, then test cross-tenant denial.

**S2 - Historical dependency scans are unresolved and no fresh scan was run.**
The prior status records 60 aggregate Java high/critical findings and Python
lock scans reporting 8 RAG, 71 worker and 34 embedding advisories. These are
historical scanner counts, may include overlapping/transitive packages, and
were not revalidated during this audit. The CI audit jobs are configured to
fail rather than suppress findings. Impact: an unknown set of vulnerable
dependencies may remain. Evidence: [CI workflow](.github/workflows/ci.yml)
and historical notes in [PROJECT_STATUS.md](PROJECT_STATUS.md). Fix: rerun
the locked scans, triage by package/usage/fix availability, upgrade and
regress; do not treat historical counts as current CVEs.

**S3 - RAG itself is a bearer-token pass-through, not an authenticated API.**
The caller token is forwarded to search, but RAG does not validate its own
issuer/audience or enforce an ingress identity. If exposed without a trusted
authenticated edge, callers may invoke the configured provider and consume
resources. Evidence: [RAG security documentation](ai/rag-service/README.md)
and [RAG API](ai/rag-service/src/rag_service/api.py). Fix: enforce identity
at the service or authenticated gateway, restrict network exposure, and
apply request quotas/rate limits.

### Medium

**S4 - No distributed API rate limiting.** Redis is used only for optional
search caching; URL ingestion and rate limiting are not implemented. Impact:
unbounded request, embedding and provider resource consumption under abuse.
Evidence: [PROJECT_STATUS.md](PROJECT_STATUS.md), [search configuration](services/search-service/README.md).
Fix: add identity-aware limits at an authenticated gateway or service layer;
test burst limits and multi-instance consistency.

**S5 - Application content-size validation happens after body parsing and
multipart materialization.** The controller calls `MultipartFile.getBytes()`;
the ingestion service applies application-level document limits after
receiving bytes. The status documentation notes JSON is parsed before the
application content-size check. Impact: memory pressure from oversized
requests unless the HTTP server and trusted ingress enforce request limits.
Evidence: [DocumentController.java](services/platform-api/src/main/java/com/retrieval/platform/ingestion/DocumentController.java#L43)
and [IngestionService.java](services/platform-api/src/main/java/com/retrieval/platform/ingestion/IngestionService.java#L295).
Fix: enforce server/proxy byte limits before deserialization and test
oversized JSON and multipart requests.

**S6 - Retrieved content can still prompt-inject an LLM.** RAG treats evidence
as data, bounds excerpts and exposes no tools, but a model may follow
malicious content or produce unsupported claims. Citation ID validation only
checks source membership. Impact: misleading answers, not execution through
tools in the current design. Evidence: [RAG limitations](ai/rag-service/README.md).
Fix: keep tools disabled, add adversarial evaluation and claim-level support
checks where required, and label generated text as untrusted.

**S7 - Cross-store upload and lease-loss windows.** S3 and PostgreSQL are not
atomic; an upload can be orphaned after DB failure. A worker can lose its
lease while an S3 write or Kafka publish remains in flight. Impact: stale or
unreferenced data and later recovery work. Evidence:
[CODE_REVIEW.md](CODE_REVIEW.md), H1/H5; [PROJECT_STATUS.md](PROJECT_STATUS.md).
Fix: durable upload state/compensation, immutable attempt-specific artifacts
and a reconciler; test crash boundaries against disposable services.

### Low

**S8 - Metrics/health endpoints rely primarily on network isolation.**
Actuator Prometheus and Python `/metrics` endpoints are not generally
authenticated. Local Compose binds dependency ports to loopback, but cluster
network policy and service exposure still matter. Impact: operational
metadata exposure if reachable by untrusted clients. Fix: private network
policy, ingress separation and authentication where appropriate.

**S9 - Local infra intentionally disables security controls.** Compose
OpenSearch runs with the security plugin disabled; Kafka is plaintext and
single-node; Grafana starts with a local placeholder password. Evidence:
[compose.yaml](compose.yaml), [.env.example](.env.example). These settings
are documented as local-only and must not be exposed publicly. Fix: retain
loopback-only exposure for local use and use TLS/authentication/secrets in a
production deployment.

## Controls observed

- `.env` and `.env.*` are ignored while `.env.example` is allowed; example
  values are explicitly placeholders. This lowers accidental-secret risk,
  but is not a complete history scan.
- Platform/search JWT configuration validates issuer, audience and required
  expiry; endpoint scopes are required. RAG forwards the caller token to
  search.
- Worker extraction has positive limits for raw bytes, extracted characters,
  tokens and PDF pages. HTML is parsed as text, not executed.
- Search validates fields and bounds, builds OpenSearch requests from typed
  request data, restricts non-loopback dependencies to HTTPS, and disables
  redirects. Redis credentials are configured separately.
- RAG disables HTTP redirects/proxies for provider calls, requires HTTPS for
  remote endpoints, and does not send bearer tokens to the LLM provider.
- Logs use structured route/status/correlation metadata; no raw document
  content was identified in the reviewed request-log paths.

## Areas not established as vulnerabilities

No SQL injection or unsafe OpenSearch query construction was confirmed in the
reviewed parameterized JDBC/typed query paths. URL fetching is not available,
so no user-controlled URL fetch/SSRF path was identified. File parsing is
bounded but has not received a dedicated fuzzing or malware-scanning audit.
No fresh CVE scan, full secret scan, penetration test or external provider
security assessment was performed.
