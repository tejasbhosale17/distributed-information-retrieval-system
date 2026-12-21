# Remaining Tasks and Readiness

Audit date: 2026-12-20

## Priority order

### P0 - Before any production or multi-tenant use

1. **Define tenant/document ownership and enforce it end-to-end.** Add tenant
   identity to canonical records, event contracts, OpenSearch documents,
   filters, cache keys, control-plane operations and RAG. Add cross-tenant
   denial tests.
2. **Close cross-store failure windows.** Introduce durable upload state or
   compensation/orphan cleanup; fence artifacts and outputs by attempt; fix
   the race where an index observer can advance a job before worker
   fingerprint persistence. Test crashes between each S3, Postgres, Kafka and
   OpenSearch side effect.
3. **Run and disposition current dependency scans.** Historical reports show
   unresolved aggregate Java high/critical findings and Python lock advisories.
   Re-scan exact current manifests, update compatible dependencies, and retain
   scanner output and regressions.
4. **Protect service edges.** Add request/body limits before JSON parsing,
   identity-aware rate limits, restricted metrics access, TLS and authenticated
   RAG ingress. Document secret management and service-to-service identity.
5. **Complete controlled index migration.** Reprocess canonical documents
   into a fresh v2 generation, validate counts/quality, then atomically switch
   aliases with coordinated cache-generation rotation and rollback steps.

### P1 - Before claiming reliable local operations

6. Make reconciliation paginated and bidirectional; detect OpenSearch-only
   documents and repair drift beyond one page.
7. Test complete indexing-deadline retry and recovery through a real worker,
   Kafka, indexer and control observer; persist/report indexed version.
8. Add automated scenarios for Postgres outage, natural lease expiry,
   active-work graceful shutdown, stale in-flight S3/Kafka sends, DLT publish
   failure, and duplicate/out-of-order versions.
9. Validate graceful worker drain and bounded resource behavior with
   representative large PDFs and malformed/parser-adversarial fixtures.
10. Resolve search cache staleness (document/version invalidation or
    explicitly tighter TTL) and test update/delete after a populated cache.
11. Add a schema registry or generated cross-language contract tests for Java
    and Python event producers/consumers.

### P2 - Before production-scale or cloud claims

12. Run reproducible live BEIR comparisons for BM25, semantic and hybrid
    retrieval, including Precision@10, Recall@10, nDCG@10 and MRR.
13. Measure ingestion/indexing throughput, p50/p95/p99 search latency,
    QPS/errors, cache hits, CPU/RSS and recovery time at 1/2/4 workers and
    multiple batch sizes. Increase corpus size only after a small smoke.
14. Deploy manifests to a disposable Kind/Minikube cluster; validate probes,
    PVCs, config/secrets, logs, metrics and full pipeline. This local chart is
    currently a single-Pod topology; redesign service isolation and scaling
    before cloud use.
15. Add operational alert rules, dashboard validation under actual app
    workload, metrics access policy, retention and backup/restore drills.
16. If AWS/EKS is a target, design and test AWS-specific managed Kafka,
    object-store, database, OpenSearch, IAM, secrets, ingress and network
    configuration independently. No AWS/EKS deployment is currently
    implemented or verified.
17. Add RAG live-provider safety/quality evaluations, token-aware context
    sizing and claim-level source support if answer generation is retained.

## Readiness score calculation

- **Overall completion: 78%.** Unweighted average of the 15 original
  implementation phase estimates: 1,165/15 = 77.7%, rounded to 78%.
- **MVP completion: 84%.** Mean of phases 1-9 plus backend integration and
  reliability phase 13: 835/10 = 83.5%, rounded to 84%.
- **Advanced/optional completion: 38%.** Mean of RAG 70%, Kubernetes runtime
  50%, production observability 70%, 100k benchmark 0%, and multi-node/
  autoscaling 0%.
- **Testing completion: 60%.** Seven-gate estimate: unit 100%, integration
  100%, historical E2E 100%, failure matrix 60%, runtime/observability 60%,
  retrieval-quality/scale 0%, production/cloud deployment 0%; mean 60%.
  This is not a test pass rate. Executed tests passed 181/181; six additional
  tests were skipped.
- **Documentation completeness: 80%.** Four of five groups are substantially
  present (architecture/contracts, setup/API, operational risks, test and
  benchmark evidence); the remaining group is consistency/freshness across
  historical claims and runtime status. This is a reviewer estimate.
- **Local deployment readiness: 4/10.** Compose and manifests exist; Compose
  syntax, manifest schemas, selected Testcontainers integrations and a
  historical E2E flow are verified. No complete Compose stack was started in
  this audit and no Kubernetes cluster was deployed.
- **Production readiness: 2/10.** Single-tenant authorization, local
  plaintext/single-node dependencies, unresolved cross-store effects,
  historical dependency findings, no HA topology and no load/failover
  evidence prevent operational claims.
- **Portfolio readiness: 7/10.** Strong scope, actual code, testing and
  transparent architectural tradeoffs. Deductions for no live platform
  benchmark, incomplete reliability fixes, local-only deployment and
  unresolved security/dependency work. Appropriate for a resume if described
  as an experimental prototype.
- **Amazon AGI alignment: 6.6/10.** Mean of the 16 area ratings in
  [AMAZON_AGI_ALIGNMENT.md](AMAZON_AGI_ALIGNMENT.md); strongest evidence is
  information retrieval, control plane, pipelines and indexing; weakest is
  measured scale and streaming optimization.

## Executive counts

- Deployable services: **6 total** (5 core plus optional RAG).
- Capability groups: **31/37 have some code/configuration**, **17/37 complete
  and verified**. The matrix lists each row and its evidence.
- Current audit tests: **181 passed, 6 skipped, 0 failed** across 187 reported
  test results; overlapping suites are not deduplicated.
- Confirmed Critical vulnerabilities: **0**. High-risk findings require
  remediation before production; historical dependency findings have not
  been freshly rescanned.
- Verified distributed platform benchmark: **none**. The one SciFact
  measurement is the educational Java library only.
- Local Kubernetes/AWS/EKS runtime deployment: **none verified**.

## Resume recommendation

**Yes, include it as an experimental local distributed search prototype** if
the description uses the qualified bullets in
[RESUME_ACHIEVEMENTS.md](RESUME_ACHIEVEMENTS.md). Do not state production
readiness, high availability, exactly-once processing, cloud deployment,
100k-scale performance or platform relevance improvements. The educational
SciFact result must be explicitly identified as an in-memory library result.
