# CI/CD investigation and remediation

Investigation of [run 50614633952](https://github.com/tejasbhosale17/distributed-information-retrieval-system/actions/runs/50614633952), commit `1dd1d92c3ad50bf634483ede4d8ab6ba050cf7b6`. GitHub CLI was unavailable; the failed-job logs were retrieved through the GitHub API. No new GitHub run has been executed.

## Original failures

| Job | Actual error or scan result | Cause and change |
|---|---|---|
| java | `Could not find satisfied version for SemVer '21.0.5+11'.` | setup-java did not match the available Temurin version; request `21.0.5`. |
| benchmarks | `Could not find satisfied version for SemVer '21.0.5+11'.` | Same setup-java failure, before benchmark tests. No dataset or deployment is required by these harness tests. |
| indexing-service Docker | `Non-resolvable parent POM ... spring-boot-starter-parent:pom:3.5.7 ... status code: 429, reason phrase: Too Many Requests (429)` | Maven Central throttling, not evidence of an invalid Dockerfile. The same build succeeded locally; remote throttling can recur. |
| java-dependency-audit | `Unable to resolve action aquasecurity/setup-trivy@v0.2.1, unable to find version v0.2.1` | The old Trivy action referenced an unavailable nested action. Update the pinned action and scanner. The now-runnable scan still fails on two critical findings below. |
| python-dependency-audit: RAG | `Found 8 known vulnerabilities in 2 packages` | Vulnerable pytest and Starlette pins; upgraded and relocked. |
| python-dependency-audit: worker | `Found 71 known vulnerabilities in 3 packages` | Vulnerable pypdf, pytest and soupsieve pins; upgraded and relocked. |
| python-dependency-audit: embedding | `Found 34 known vulnerabilities in 5 packages` | Vulnerable pytest, Starlette, sentence-transformers, torch and transformers pins; upgraded and relocked. |

CI is Ubuntu/Linux; local host is Windows with Java 21.0.10 and Linux Docker containers. The tracked `mvnw` has LF line endings and mode `100644`, but CI invokes it with `bash`, so executable permission is not required for those commands. The Windows wrapper was used locally. Testcontainers requires Docker; the successful local Java run used `JAVA_TOOL_OPTIONS=-Dapi.version=1.44` and `TEST_MINIO_IMAGE=cgr.dev/chainguard/minio:latest`. An earlier run using the configured MinIO image failed to pull that image. These overrides are not evidence that the default CI image pull will succeed.

## Dependency changes and residual risk

Spring Boot 3.5.7 was upgraded to 3.5.16; its managed Jackson BOM, Netty, Tomcat and PostgreSQL JDBC versions were overridden to 2.21.7, 4.1.137.Final, 10.1.59 and 42.7.12. Kafka's runtime lz4 and snappy dependencies are managed at 1.11.4 and 1.1.10.9. The original aggregate SBOM scan found 60 HIGH/CRITICAL findings; the final scan found two CRITICAL findings. The appendix records the original scanner results and fixed versions.

**Unresolved: `org.springframework:spring-webmvc:6.2.19`, CVE-2026-47884 and CVE-2026-47890 (CRITICAL).** The scanner lists 7.0.9 as the fixed version, outside the Spring Framework 6.2 line managed by Spring Boot 3.5. A compatible Spring Boot/Framework major migration and full regression testing are required; neither finding is suppressed. No exploitability conclusion is asserted. The Java audit job is expected to remain red until resolved.

FastAPI 0.115.6 was upgraded to 0.168.3 for RAG and embeddings, resolving Starlette to 1.11.2. The worker uses pypdf 6.21.4 and soupsieve 4.0. Python test dependencies use pytest 9.0.3 and pytest-asyncio 1.5.0. Embeddings now use sentence-transformers 5.6.0, torch 2.13.0+cpu and transformers 5.10.4. The Python upgrades include major-version changes; the tests and actual model smoke below passed, but they do not prove full workload compatibility. The model revision and 384-dimensional contract were retained. No vulnerability suppression was added.

## Verification

| Check | Actual local result |
|---|---|
| Maven reactor `verify` | BUILD SUCCESS; 99 passed, 4 skipped, 0 failed, with local Docker/MinIO overrides above. |
| Aggregate SBOM / Trivy HIGH,CRITICAL | Generated successfully; local scans with both 0.56.1 and the CI-pinned 0.69.1 exited 1 with the two unresolved critical Spring WebMVC advisories. The updated action has not run on GitHub. |
| RAG pytest / `pip check` | 25 passed; `pip check` passed. |
| Worker pytest / `pip check` | 40 passed, 1 skipped; `pip check` passed. |
| Embedding pytest / `pip check` | 6 passed including real offline CPU inference; `pip check` passed. The two multilingual inputs yielded normalized 384-dimensional vectors with the pinned model revision. Encoding took 0.286 seconds in this single smoke run; this is not a benchmark. A sentence-transformers deprecation warning remains. |
| Python audits | All six Linux runtime and CI lockfiles reported `No known vulnerabilities found` with pip-audit/OSV at scan time. The RAG and worker CI locks also passed using the default PyPI service used in CI. Lockfiles are not hash-pinned; audit results are time-dependent and do not establish exploitability or security completeness. |
| Docker images | All three Java images built and their Spring Boot archive layer listings passed with the final dependencies. RAG and worker builds and imports passed. Final embedding image build and import passed on retry after a `files.pythonhosted.org` read timeout. |
| Benchmark and initializer harness | 9 benchmark tests and 3 OpenSearch initializer tests passed. No distributed-platform benchmark was run. |
| Configuration | Actionlint and the dev, benchmark and isolated benchmark Docker Compose configurations passed validation. A GitHub-hosted run remains unverified. |

Representative commands, from the repository root:

```powershell
$env:JAVA_TOOL_OPTIONS='-Dapi.version=1.44'
$env:TEST_MINIO_IMAGE='cgr.dev/chainguard/minio:latest'
.\mvnw.cmd -B -ntp verify
.\mvnw.cmd -B -ntp package -DskipTests org.cyclonedx:cyclonedx-maven-plugin:2.9.1:makeAggregateBom -DincludeTestScope=false
docker build -f infrastructure/docker/java/Dockerfile --build-arg MODULE=indexing-service -t retrieval-ci-indexing-service:local .
docker build -f services/embedding-service/Dockerfile -t retrieval-ci-embedding-service:local .
python -m pip_audit --disable-pip --no-deps --vulnerability-service osv -r services/embedding-service/requirements-ci.lock
python -m unittest discover -s benchmarks -p 'test_*.py' -v
```

Python suites were run under Linux Python 3.11.9 containers with their regenerated CI locks, installed project packages, `pip check`, and `python -m pytest -ra`. For the embedding model smoke, `RUN_MODEL_SMOKE_TEST=1`, `HF_HUB_OFFLINE=1`, and the existing model cache was mounted read-only. Reproduce the Java scan with Trivy 0.56.1 against `target/bom.json`, `--scanners vuln --severity HIGH,CRITICAL --exit-code 1`; the nonzero exit is expected while advisories remain.

## Expected GitHub outcome and review

The original setup and Python audit defects are addressed locally; GitHub results remain unverified. The Java security job is **not expected to pass** with the two remaining findings, and external registries may again throttle or time out. Review the working-tree diff before any commit; no push or commit was made. Existing untracked audit reports and pre-existing status edits were preserved.

## Original scanner findings

The following tables are generated from the original local Trivy aggregate-SBOM and pip-audit OSV JSON outputs. Python severity was not supplied by that pip-audit output; a blank fix means no fix was supplied for that original advisory. A finding absent in the final scan is reported as no longer detected, not as proof of exploitability or of an upstream fix for every historical version.

### Java: original HIGH/CRITICAL scan

| Dependency | Original version | Advisory | Severity | Scanner-supplied fixed versions | Final scan |
|---|---|---|---|---|---|
| com.fasterxml.jackson.core:jackson-core | 2.19.2 | CVE-2026-68494 | HIGH | 2.18.8, 2.21.4 | Not detected |
| com.fasterxml.jackson.core:jackson-core | 2.19.2 | CVE-2026-89407 | HIGH | 2.18.11, 2.21.7, 2.22.3 | Not detected |
| com.fasterxml.jackson.core:jackson-core | 2.19.2 | CVE-2026-89425 | HIGH | 2.21.7, 2.22.3, 2.18.11 | Not detected |
| com.fasterxml.jackson.core:jackson-databind | 2.19.2 | CVE-2026-54512 | HIGH | 2.18.8, 3.1.4, 2.21.4 | Not detected |
| com.fasterxml.jackson.core:jackson-databind | 2.19.2 | CVE-2026-54513 | HIGH | 2.18.8, 2.21.4, 3.1.4 | Not detected |
| com.fasterxml.jackson.core:jackson-databind | 2.19.2 | CVE-2026-68497 | HIGH | 2.18.10, 2.21.6, 2.22.2 | Not detected |
| com.fasterxml.jackson.core:jackson-databind | 2.19.2 | CVE-2026-91776 | HIGH | 2.18.11, 2.21.7, 2.22.3 | Not detected |
| com.fasterxml.jackson.core:jackson-databind | 2.19.2 | CVE-2026-91777 | HIGH | 2.21.7, 2.18.11, 2.22.3 | Not detected |
| io.micrometer:micrometer-core | 1.15.5 | CVE-2026-40983 | HIGH | 1.16.6, 1.15.12 | Not detected |
| io.micrometer:micrometer-core | 1.15.5 | CVE-2026-40984 | HIGH | 1.16.6, 1.15.12 | Not detected |
| io.netty:netty-codec | 4.1.128.Final | CVE-2026-42583 | HIGH | 4.1.133.Final | Not detected |
| io.netty:netty-codec | 4.1.128.Final | CVE-2026-59901 | HIGH | 4.1.136.Final | Not detected |
| io.netty:netty-codec-http | 4.1.128.Final | CVE-2026-33870 | HIGH | 4.1.132.Final, 4.2.10.Final | Not detected |
| io.netty:netty-codec-http | 4.1.128.Final | CVE-2026-42584 | HIGH | 4.2.13.Final, 4.1.133.Final | Not detected |
| io.netty:netty-codec-http | 4.1.128.Final | CVE-2026-42587 | HIGH | 4.2.13.Final, 4.1.133.Final | Not detected |
| io.netty:netty-codec-http | 4.1.128.Final | CVE-2026-55831 | HIGH | 4.2.16.Final, 4.1.136.Final | Not detected |
| io.netty:netty-codec-http | 4.1.128.Final | CVE-2026-55833 | HIGH | 4.2.16.Final, 4.1.136.Final | Not detected |
| io.netty:netty-codec-http | 4.1.128.Final | CVE-2026-56745 | HIGH | 4.2.16.Final, 4.1.136.Final | Not detected |
| io.netty:netty-codec-http2 | 4.1.128.Final | CVE-2026-33871 | HIGH | 4.1.132.Final, 4.2.11.Final | Not detected |
| io.netty:netty-codec-http2 | 4.1.128.Final | CVE-2026-42587 | HIGH | 4.2.13.Final, 4.1.133.Final | Not detected |
| io.netty:netty-codec-http2 | 4.1.128.Final | CVE-2026-56819 | HIGH | 4.2.16.Final, 4.1.136.Final | Not detected |
| io.netty:netty-handler | 4.1.128.Final | CVE-2026-75595 | CRITICAL | 4.2.17.Final, 4.1.137.Final | Not detected |
| io.netty:netty-handler | 4.1.128.Final | CVE-2026-44249 | HIGH | 4.2.15.Final, 4.1.135.Final | Not detected |
| io.netty:netty-handler | 4.1.128.Final | CVE-2026-45416 | HIGH | 4.2.15.Final, 4.1.135.Final | Not detected |
| io.netty:netty-handler | 4.1.128.Final | CVE-2026-50010 | HIGH | 4.2.15.Final, 4.1.135.Final | Not detected |
| org.apache.kafka:kafka-clients | 3.9.1 | CVE-2026-35554 | HIGH | 3.9.2, 4.0.2, 4.1.2 | Not detected |
| org.apache.tomcat.embed:tomcat-embed-core | 10.1.48 | CVE-2026-41293 | CRITICAL | 9.0.118, 10.1.55, 11.0.22 | Not detected |
| org.apache.tomcat.embed:tomcat-embed-core | 10.1.48 | CVE-2026-43512 | CRITICAL | 9.0.118, 10.1.55, 11.0.22 | Not detected |
| org.apache.tomcat.embed:tomcat-embed-core | 10.1.48 | CVE-2026-43515 | CRITICAL | 9.0.118, 10.1.55, 11.0.22 | Not detected |
| org.apache.tomcat.embed:tomcat-embed-core | 10.1.48 | CVE-2026-55276 | CRITICAL | 11.0.23, 10.1.56, 9.0.119 | Not detected |
| org.apache.tomcat.embed:tomcat-embed-core | 10.1.48 | CVE-2026-65182 | CRITICAL | 11.0.25, 10.1.58, 9.0.121 | Not detected |
| org.apache.tomcat.embed:tomcat-embed-core | 10.1.48 | CVE-2026-65905 | CRITICAL | 11.0.25, 10.1.58, 9.0.121 | Not detected |
| org.apache.tomcat.embed:tomcat-embed-core | 10.1.48 | CVE-2026-68525 | CRITICAL | 11.0.25, 10.1.58, 9.0.121 | Not detected |
| org.apache.tomcat.embed:tomcat-embed-core | 10.1.48 | CVE-2026-24734 | HIGH | 11.0.18, 10.1.52, 9.0.115 | Not detected |
| org.apache.tomcat.embed:tomcat-embed-core | 10.1.48 | CVE-2026-24880 | HIGH | 9.0.116, 10.1.52, 11.0.20 | Not detected |
| org.apache.tomcat.embed:tomcat-embed-core | 10.1.48 | CVE-2026-34483 | HIGH | 9.0.116, 10.1.54, 11.0.21 | Not detected |
| org.apache.tomcat.embed:tomcat-embed-core | 10.1.48 | CVE-2026-34487 | HIGH | 9.0.117, 10.1.54, 11.0.21 | Not detected |
| org.apache.tomcat.embed:tomcat-embed-core | 10.1.48 | CVE-2026-41284 | HIGH | 9.0.118, 10.1.55, 11.0.22 | Not detected |
| org.apache.tomcat.embed:tomcat-embed-core | 10.1.48 | CVE-2026-42498 | HIGH | 9.0.118, 10.1.55, 11.0.22 | Not detected |
| org.apache.tomcat.embed:tomcat-embed-core | 10.1.48 | CVE-2026-43513 | HIGH | 9.0.118, 10.1.55, 11.0.22 | Not detected |
| org.apache.tomcat.embed:tomcat-embed-core | 10.1.48 | CVE-2026-53404 | HIGH | 11.0.23, 10.1.56, 9.0.119 | Not detected |
| org.lz4:lz4-java | 1.8.0 | CVE-2025-12183 | HIGH | 1.8.1 | Not detected |
| org.lz4:lz4-java | 1.8.0 | CVE-2025-66566 | HIGH | Not supplied | Not detected |
| org.lz4:lz4-java | 1.8.0 | CVE-2026-106451 | HIGH | Not supplied | Not detected |
| org.postgresql:postgresql | 42.7.8 | CVE-2026-42198 | HIGH | 42.7.11 | Not detected |
| org.postgresql:postgresql | 42.7.8 | CVE-2026-54291 | HIGH | 42.7.12 | Not detected |
| org.springframework.boot:spring-boot | 3.5.7 | CVE-2026-40973 | HIGH | 4.0.6, 3.5.14 | Not detected |
| org.springframework.boot:spring-boot-starter-actuator | 3.5.7 | CVE-2026-22731 | HIGH | 3.5.12, 4.0.4 | Not detected |
| org.springframework.boot:spring-boot-starter-actuator | 3.5.7 | CVE-2026-22733 | HIGH | 4.0.4, 3.5.12 | Not detected |
| org.springframework.data:spring-data-commons | 3.5.5 | CVE-2026-41695 | HIGH | 4.0.6, 3.5.12 | Not detected |
| org.springframework.data:spring-data-commons | 3.5.5 | CVE-2026-41716 | HIGH | 4.0.6, 3.5.12 | Not detected |
| org.springframework.kafka:spring-kafka | 3.3.10 | CVE-2026-41731 | HIGH | 4.0.6, 3.3.16 | Not detected |
| org.springframework.security:spring-security-web | 6.5.6 | CVE-2026-22732 | CRITICAL | 6.5.9, 7.0.4 | Not detected |
| org.springframework:spring-expression | 6.2.12 | CVE-2026-41850 | HIGH | 7.0.8, 6.2.19 | Not detected |
| org.springframework:spring-webmvc | 6.2.12 | CVE-2026-47884 | CRITICAL | 7.0.9 | Still detected |
| org.springframework:spring-webmvc | 6.2.12 | CVE-2026-47890 | CRITICAL | 7.0.9 | Still detected |
| org.springframework:spring-webmvc | 6.2.12 | CVE-2026-41842 | HIGH | 7.0.8, 6.2.19 | Not detected |
| org.springframework:spring-webmvc | 6.2.12 | CVE-2026-41845 | HIGH | 7.0.8, 6.2.19 | Not detected |
| org.xerial.snappy:snappy-java | 1.1.10.5 | CVE-2026-108106 | HIGH | 1.1.10.9 | Not detected |
| org.xerial.snappy:snappy-java | 1.1.10.5 | CVE-2026-93451 | HIGH | 1.1.10.9 | Not detected |

### Python: original CI lock scans

| Service | Dependency | Original version | Advisory | Severity | Scanner-supplied fixed versions | Final scan |
|---|---|---|---|---|---|---|
| RAG | pytest | 8.3.4 | PYSEC-2026-1845 | Not supplied | 9.0.3 | Not detected |
| RAG | starlette | 0.41.3 | PYSEC-2026-161 | Not supplied | 1.0.1 | Not detected |
| RAG | starlette | 0.41.3 | PYSEC-2026-249 | Not supplied | 1.3.1 | Not detected |
| RAG | starlette | 0.41.3 | PYSEC-2026-248 | Not supplied | 1.3.0 | Not detected |
| RAG | starlette | 0.41.3 | PYSEC-2026-1942 | Not supplied | 0.49.1 | Not detected |
| RAG | starlette | 0.41.3 | PYSEC-2026-1941 | Not supplied | 0.47.2 | Not detected |
| RAG | starlette | 0.41.3 | PYSEC-2026-2281 | Not supplied | 1.1.0 | Not detected |
| RAG | starlette | 0.41.3 | PYSEC-2026-2280 | Not supplied | 1.1.0 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-1833 | Not supplied | 6.1.3 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-1829 | Not supplied | 6.6.0 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-1832 | Not supplied | 6.4.0 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-1830 | Not supplied | 6.0.0 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-1831 | Not supplied | 6.1.3 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-1827 | Not supplied | 6.6.2 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-1828 | Not supplied | 6.6.0 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-3023 | Not supplied | 6.9.1 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-3022 | Not supplied | 6.13.0 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-3017 | Not supplied | 6.7.4 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-3019 | Not supplied | 6.8.0 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-3020 | Not supplied | 6.12.2 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-3018 | Not supplied | 6.13.1 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-3021 | Not supplied | 6.10.1 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-3011 | Not supplied | 6.10.2 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-3007 | Not supplied | 6.10.2 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-3004 | Not supplied | 6.12.0 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-3005 | Not supplied | 6.7.2 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-3006 | Not supplied | 6.10.0 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-3014 | Not supplied | 6.7.5 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-3024 | Not supplied | 6.7.1 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-3026 | Not supplied | 6.10.2 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-3016 | Not supplied | 6.12.0 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-3010 | Not supplied | 6.12.2 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-3015 | Not supplied | 6.7.1 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-3025 | Not supplied | 6.12.1 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-3013 | Not supplied | 6.7.1 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-3009 | Not supplied | 6.13.0 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-3012 | Not supplied | 6.9.2 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-3027 | Not supplied | 6.7.3 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-3613 | Not supplied | 6.14.2 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-3610 | Not supplied | 6.14.0 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-3612 | Not supplied | 6.14.1 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-3611 | Not supplied | 6.14.0 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-3655 | Not supplied | 6.15.0 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-3656 | Not supplied | 6.15.0 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-3910 | Not supplied | 6.16.1 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-3912 | Not supplied | 6.15.0 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-3911 | Not supplied | 6.16.1 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-3913 | Not supplied | 6.16.0 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-4153 | Not supplied | 6.18.0 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-4160 | Not supplied | 6.19.0 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-4154 | Not supplied | 6.18.1 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-4159 | Not supplied | 6.19.0 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-4156 | Not supplied | 6.18.1 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-4158 | Not supplied | 6.17.0 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-4155 | Not supplied | 6.18.1 | Not detected |
| worker | pypdf | 5.1.0 | PYSEC-2026-4157 | Not supplied | 6.19.0 | Not detected |
| worker | pypdf | 5.1.0 | GHSA-jm82-fx9c-mx94 | Not supplied | 6.13.3 | Not detected |
| worker | pypdf | 5.1.0 | GHSA-qfv9-64jg-mh7p | Not supplied | 6.20.1 | Not detected |
| worker | pypdf | 5.1.0 | GHSA-7mh2-4gg2-979f | Not supplied | 6.20.0 | Not detected |
| worker | pypdf | 5.1.0 | GHSA-9mx8-4j7g-633p | Not supplied | 6.20.1 | Not detected |
| worker | pypdf | 5.1.0 | GHSA-39mj-jf6j-2qj3 | Not supplied | 6.20.0 | Not detected |
| worker | pypdf | 5.1.0 | GHSA-5hx5-vpf9-5wcv | Not supplied | 6.21.1 | Not detected |
| worker | pypdf | 5.1.0 | GHSA-cgf9-327m-v77c | Not supplied | 6.21.0 | Not detected |
| worker | pypdf | 5.1.0 | GHSA-f54x-cmq8-qg57 | Not supplied | 6.21.0 | Not detected |
| worker | pypdf | 5.1.0 | GHSA-6vvc-x485-93v7 | Not supplied | 6.21.0 | Not detected |
| worker | pypdf | 5.1.0 | GHSA-6c7f-9265-g8fw | Not supplied | 6.21.2 | Not detected |
| worker | pypdf | 5.1.0 | GHSA-jr96-gvgh-j3r4 | Not supplied | 6.21.2 | Not detected |
| worker | pypdf | 5.1.0 | GHSA-gmh7-3g9r-mjh5 | Not supplied | 6.21.2 | Not detected |
| worker | pypdf | 5.1.0 | GHSA-62m5-6wh8-28x7 | Not supplied | 6.21.3 | Not detected |
| worker | pypdf | 5.1.0 | GHSA-42gh-23hr-vphw | Not supplied | 6.21.3 | Not detected |
| worker | pypdf | 5.1.0 | GHSA-x3rh-gjgm-fmqc | Not supplied | 6.21.3 | Not detected |
| worker | pypdf | 5.1.0 | GHSA-4vqv-7265-gm2w | Not supplied | 6.21.3 | Not detected |
| worker | pypdf | 5.1.0 | GHSA-5849-834g-hvw5 | Not supplied | 6.21.4 | Not detected |
| worker | pypdf | 5.1.0 | GHSA-mfr5-77xh-9j7h | Not supplied | 6.21.4 | Not detected |
| worker | pypdf | 5.1.0 | GHSA-cggf-277g-3q54 | Not supplied | 6.21.4 | Not detected |
| worker | pytest | 8.3.4 | PYSEC-2026-1845 | Not supplied | 9.0.3 | Not detected |
| worker | soupsieve | 2.10 | GHSA-mmhr-3c5m-f64f | Not supplied | 4.0.0 | Not detected |
| worker | soupsieve | 2.10 | GHSA-7g44-g9rc-x53w | Not supplied | 3.0.2 | Not detected |
| worker | soupsieve | 2.10 | GHSA-6655-6qjp-jx7x | Not supplied | 3.0.2 | Not detected |
| embedding | pytest | 8.3.4 | PYSEC-2026-1845 | Not supplied | 9.0.3 | Not detected |
| embedding | sentence-transformers | 3.3.1 | PYSEC-2026-4164 | Not supplied | 5.6.0 | Not detected |
| embedding | starlette | 0.41.3 | PYSEC-2026-161 | Not supplied | 1.0.1 | Not detected |
| embedding | starlette | 0.41.3 | PYSEC-2026-1941 | Not supplied | 0.47.2 | Not detected |
| embedding | starlette | 0.41.3 | PYSEC-2026-1942 | Not supplied | 0.49.1 | Not detected |
| embedding | starlette | 0.41.3 | PYSEC-2026-2280 | Not supplied | 1.1.0 | Not detected |
| embedding | starlette | 0.41.3 | PYSEC-2026-2281 | Not supplied | 1.1.0 | Not detected |
| embedding | starlette | 0.41.3 | PYSEC-2026-248 | Not supplied | 1.3.0 | Not detected |
| embedding | starlette | 0.41.3 | PYSEC-2026-249 | Not supplied | 1.3.1 | Not detected |
| embedding | torch | 2.5.1+cpu | PYSEC-2025-191 | Not supplied | Not supplied | Not detected |
| embedding | torch | 2.5.1+cpu | PYSEC-2025-198 | Not supplied | 2.7.0 | Not detected |
| embedding | torch | 2.5.1+cpu | PYSEC-2025-203 | Not supplied | 2.9.0 | Not detected |
| embedding | torch | 2.5.1+cpu | PYSEC-2025-204 | Not supplied | 2.9.0 | Not detected |
| embedding | torch | 2.5.1+cpu | PYSEC-2025-205 | Not supplied | 2.7.1 | Not detected |
| embedding | torch | 2.5.1+cpu | PYSEC-2025-206 | Not supplied | 2.9.0 | Not detected |
| embedding | torch | 2.5.1+cpu | PYSEC-2025-207 | Not supplied | 2.7.1 | Not detected |
| embedding | torch | 2.5.1+cpu | PYSEC-2025-208 | Not supplied | 2.7.1 | Not detected |
| embedding | torch | 2.5.1+cpu | PYSEC-2025-209 | Not supplied | 2.7.1 | Not detected |
| embedding | torch | 2.5.1+cpu | PYSEC-2025-41 | Not supplied | 2.6.0 | Not detected |
| embedding | torch | 2.5.1+cpu | PYSEC-2026-139 | Not supplied | Not supplied | Not detected |
| embedding | torch | 2.5.1+cpu | PYSEC-2026-1970 | Not supplied | 2.8.0 | Not detected |
| embedding | torch | 2.5.1+cpu | PYSEC-2026-2286 | Not supplied | 2.10.0 | Not detected |
| embedding | torch | 2.5.1+cpu | GHSA-c678-jfcj-6jmf | Not supplied | Not supplied | Not detected |
| embedding | torch | 2.5.1+cpu | GHSA-f4hp-rmr7-r7v8 | Not supplied | Not supplied | Not detected |
| embedding | torch | 2.5.1+cpu | GHSA-qfhq-4f3w-5fph | Not supplied | 2.10.0 | Not detected |
| embedding | torch | 2.5.1+cpu | GHSA-rrmf-rvhw-rf47 | Not supplied | 2.13.0 | Not detected |
| embedding | torch | 2.5.1+cpu | GHSA-vgrw-7cvw-pwgx | Not supplied | 2.9.1 | Not detected |
| embedding | torch | 2.5.1+cpu | GHSA-x3gm-94wq-g975 | Not supplied | Not supplied | Not detected |
| embedding | transformers | 4.57.6 | PYSEC-2025-217 | Not supplied | Not supplied | Not detected |
| embedding | transformers | 4.57.6 | PYSEC-2026-2288 | Not supplied | 5.0.0 | Not detected |
| embedding | transformers | 4.57.6 | PYSEC-2026-2289 | Not supplied | 5.3.0 | Not detected |
| embedding | transformers | 4.57.6 | PYSEC-2026-2290 | Not supplied | Not supplied | Not detected |
| embedding | transformers | 4.57.6 | PYSEC-2026-3929 | Not supplied | 5.10.0 | Not detected |
| embedding | transformers | 4.57.6 | PYSEC-2026-4174 | Not supplied | Not supplied | Not detected |
