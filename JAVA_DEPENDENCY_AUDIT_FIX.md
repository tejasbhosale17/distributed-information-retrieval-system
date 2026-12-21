# Java dependency audit investigation

## Result

**Not resolved:** the installer failure has a locally verified alternative, but the audit still detects two critical findings and must fail. No dependency vulnerability was suppressed. GitHub has not been rerun.

## GitHub failure

The only failed job in [run 50783772760](https://github.com/tejasbhosale17/distributed-information-retrieval-system/actions/runs/50783772760), commit `5db592fccada9372ef8d48a7204d523a82ad4f6e`, failed **before scanning**:

```text
installing Trivy binary
aquasecurity/trivy info checking GitHub for tag 'v0.69.1'
aquasecurity/trivy info found version: 0.69.1 for v0.69.1/Linux/64bit
Error: Process completed with exit code 1.
```

The `Run Trivy` step was skipped. The log does not show the underlying HTTP response or establish why installation failed. The installer subsequently observed from the exact checked-out Trivy commit downloads its archive via `get.trivy.dev` and its checksums from GitHub. A separate local request to the release archive returned HTTP 404; this does not prove what the GitHub runner received. There is no evidence in this run of a vulnerability-database or authentication failure.

GitHub CLI was unavailable; the job logs and run details were retrieved through the GitHub API.

## Workflow change

`.github/workflows/ci.yml` now runs Trivy 0.69.1 from an immutable official container image digest rather than the failing binary installer. The same aggregate SBOM, vulnerability scanner, HIGH/CRITICAL filter, exit code 1 and 20-minute scanner timeout remain. The SBOM mount is read-only. This avoids the binary installer but still requires registry and vulnerability-database connectivity; successful GitHub execution is unverified.

## Vulnerabilities and dependency analysis

The full Maven reactor dependency tree was generated. All three applications depend on `spring-boot-starter-web:3.5.16`, which transitively resolves `org.springframework:spring-webmvc:6.2.19`. A fresh Trivy 0.69.1 scan with the CI settings reported:

| Dependency | Affected installed version | Finding | Trivy severity / GHSA CVSS 3.1 | Fixed versions | Current version after this work |
|---|---|---|---|---|---|
| `org.springframework:spring-webmvc` | 6.2.19 | [CVE-2026-47884](https://spring.io/security/cve-2026-47884) | CRITICAL / 9.8 | 7.0.9 OSS; 6.2.20 enterprise support only | 6.2.19; unresolved |
| `org.springframework:spring-webmvc` | 6.2.19 | [CVE-2026-47890](https://spring.io/security/cve-2026-47890) | CRITICAL / 9.8 | 7.0.9 OSS; 6.2.20 enterprise support only | 6.2.19; unresolved |

Spring's advisories classify these as MEDIUM and LOW respectively; Trivy's GHSA severity and score above are what cause this CI gate to fail. The advisories list affected Framework 6.2.0–6.2.19 and 7.0.0–7.0.8. Exploitability depends on application use of the affected view features; it has not been established here, and neither advisory was suppressed.

Spring Framework 6.2.20 is not published to Maven Central and Spring identifies it as enterprise-support-only. An isolated evaluation of Spring Boot 4.0.11, which manages Spring Framework 7.0.12, failed at test compilation because Boot 3 MVC test and Mockito annotations are no longer available at their former package paths. No test was disabled to hide this. A safe upgrade needs an intentional Boot 4 migration, including test and runtime compatibility verification for Kafka, Redis, PostgreSQL and the application's external integrations. An unsupported Spring 7-only override on Boot 3 was not applied. No Maven dependency versions were changed in the working tree.

## Verification

| Check | Result |
|---|---|
| CI CycloneDX aggregate SBOM command | Passed; 139 components. |
| Trivy 0.69.1 using the proposed container command | Exit 1: 2 CRITICAL, 0 HIGH. Database download and scan completed. |
| `mvnw.cmd -B -ntp verify` | BUILD SUCCESS; 99 passed, 4 skipped, 0 failed. Local Docker needed `JAVA_TOOL_OPTIONS=-Dapi.version=1.44` and `TEST_MINIO_IMAGE=cgr.dev/chainguard/minio:latest`. |
| Skipped tests | Three external Kafka tests lack `TEST_KAFKA_BOOTSTRAP_SERVERS`; one external OpenSearch test lacks `TEST_OPENSEARCH_URL`. The optional indexing-e2e profile was not run. |
| Java Docker builds | Platform API, indexing and search builds passed; each executable archive listed its Spring Boot layers. |
| Workflow validation | actionlint 1.7.7 passed. |
| Boot 4 isolated compatibility trial | `mvnw.cmd -B -ntp verify -DskipTests` failed during test compilation; this was a migration probe, not the baseline test result. |

Representative PowerShell commands from the repository root:

```powershell
.\mvnw.cmd -B -ntp dependency:tree
.\mvnw.cmd -B -ntp package -DskipTests org.cyclonedx:cyclonedx-maven-plugin:2.9.1:makeAggregateBom -DincludeTestScope=false
docker run --rm -v "${PWD}\target:/work:ro" aquasec/trivy@sha256:1c78ed1ef824ab8bb05b04359d186e4c1229d0b3e67005faacb54a7d71974f73 sbom --scanners vuln --severity HIGH,CRITICAL --exit-code 1 --timeout 20m /work/bom.json
```

## Remaining work

Migrate and test against a supported patched Spring Framework/Boot combination, or obtain the vendor-supported 6.2.20 build and verify it with the scanner and full regression suite. Then rerun GitHub Actions. Until the scan is clean and GitHub verifies it, 16/16 checks cannot be claimed. No commit or push was made.
