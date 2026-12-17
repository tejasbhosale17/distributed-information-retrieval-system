# Project: Distributed Information Retrieval & Hybrid Search Engine

Act as a senior software engineer and distributed systems architect. Help me design and implement a production-style, scalable, fault-tolerant Distributed Information Retrieval and Hybrid Search Engine.

The purpose of this project is to demonstrate advanced backend engineering, distributed systems, information retrieval, stream processing, infrastructure automation, search ranking, performance optimization, and AI-powered information grounding.

This must be a substantial engineering project with measurable results, not a basic CRUD application, tutorial project, or simple RAG chatbot.

## 1. Technology Stack

Use the following technologies:

### Backend

- Java 21
- Spring Boot
- Spring Data JPA
- Spring Security
- REST APIs
- Python for document processing, embeddings, and evaluation

### Data and Messaging

- Apache Kafka
- PostgreSQL
- OpenSearch
- Redis
- Amazon S3 or a local S3-compatible storage service such as MinIO

### Infrastructure

- Docker
- Docker Compose
- Kubernetes
- GitHub Actions
- Prometheus
- Grafana

### Testing

- JUnit 5
- Mockito
- Testcontainers
- Pytest
- k6 for performance and load testing

Choose mutually compatible stable dependency versions, pin them explicitly, and document the choices. Verify APIs against official documentation instead of assuming they exist.

## 2. System Architecture

Design an event-driven microservices architecture consisting of:

1. Document Ingestion Service
2. Document Processing Worker
3. Indexing Service
4. Search and Ranking Service
5. Retrieval-Augmented Generation Service
6. Control Plane Service
7. Benchmarking and Evaluation Module

Supporting infrastructure:

- Apache Kafka for asynchronous event communication
- PostgreSQL for document metadata, job state, and processing history
- OpenSearch for keyword and vector indexing
- Redis for query caching and rate limiting
- S3-compatible object storage for raw documents
- Prometheus and Grafana for operational observability

Define explicit service boundaries, responsibilities, API contracts, event schemas, and data ownership.

Avoid unnecessary microservices. Where appropriate, combine tightly related functionality while preserving clear modular boundaries.

## 3. Document Ingestion Service

Implement a Spring Boot service responsible for accepting, validating, and scheduling document ingestion.

Support:

- Plain text documents
- JSON documents
- HTML documents
- PDF documents
- Bulk document ingestion
- URL-based ingestion for explicitly permitted public sources

Features:

- Document metadata validation
- Unique document identifiers
- Document versioning
- SHA-256 content hashing
- Raw document storage in S3-compatible storage
- Durable ingestion job metadata in PostgreSQL
- Asynchronous processing through Kafka
- Request idempotency
- Transactional outbox pattern
- Ingestion status tracking
- Structured logging
- File size and request validation
- Configurable rate limiting

Provide REST endpoints such as:

- POST /api/v1/documents
- POST /api/v1/documents/bulk
- GET /api/v1/documents/{id}
- GET /api/v1/documents/{id}/status
- PUT /api/v1/documents/{id}
- DELETE /api/v1/documents/{id}

Return HTTP 202 Accepted for asynchronous ingestion operations.

Ensure URL ingestion is protected against SSRF, private-network access, unsafe redirects, and unbounded downloads.

## 4. Document Processing Pipeline

Build Kafka-based document processing workers.

The pipeline should support:

- Text extraction
- HTML cleaning
- Metadata extraction
- Text normalization
- Tokenization
- Language identification
- Document chunking
- Content hashing
- Exact duplicate detection
- Near-duplicate detection
- Vector embedding generation

Implement exact deduplication using SHA-256 and near-duplicate detection using a suitable algorithm such as SimHash or MinHash.

Use a local sentence-transformer embedding model initially to avoid mandatory paid API dependencies.

Support multilingual documents where practical.

Kafka processing must include:

- Explicit consumer groups
- Configurable partition counts
- Idempotent processing
- Bounded retry policies
- Dead-letter topics
- Backpressure handling
- Consumer lag monitoring
- Safe offset management
- Graceful shutdown
- Recovery after worker termination

Document Kafka's delivery guarantees and explain how idempotency prevents duplicate side effects.

Do not claim end-to-end exactly-once processing unless it is actually implemented and verified.

## 5. Indexing Service

Implement a service that indexes processed documents in OpenSearch.

Support:

- Inverted indexing
- Configurable text analyzers
- BM25 keyword ranking
- Vector embeddings
- Approximate nearest-neighbor vector search
- Bulk indexing
- Incremental document updates
- Document deletion
- Document version validation
- Metadata filtering
- Configurable refresh intervals
- Index aliases
- Safe reindexing workflows

Handle duplicate events and out-of-order document updates.

Prevent older document versions from overwriting newer indexed versions.

Implement an index reconciliation mechanism to detect and repair inconsistencies between PostgreSQL document metadata and OpenSearch.

Provide configurable indexing batch sizes and measure their effect on ingestion throughput.

## 6. Search and Ranking Service

Build a Spring Boot search API.

Support three retrieval modes:

### Keyword Search

- BM25 ranking
- Full-text search
- Phrase matching
- Metadata filters
- Pagination
- Result highlighting

### Semantic Search

- Query embedding generation
- Vector similarity search
- Approximate nearest-neighbor retrieval

### Hybrid Search

Combine keyword retrieval and semantic retrieval using Reciprocal Rank Fusion or another clearly documented fusion method.

Allow the client to configure retrieval mode, result count, filters, and supported ranking parameters.

Provide endpoints such as:

- POST /api/v1/search
- POST /api/v1/search/keyword
- POST /api/v1/search/semantic
- POST /api/v1/search/hybrid
- POST /api/v1/search/explain

Each search result should include:

- Document ID
- Title
- Relevant text snippet
- Source
- Relevance score
- Document metadata

Use Redis to implement query caching.

Cache keys must include relevant search parameters and index generation or version information. Define cache expiration and invalidation behavior.

Measure cache hit rates and compare cached versus uncached query performance.

Implement request validation, timeouts, rate limiting, and graceful degradation.

## 7. Information Retrieval Fundamentals

In addition to using OpenSearch, implement a small standalone educational information retrieval module in Java.

Implement:

- Tokenization
- Inverted indexes
- Posting lists
- Term frequency
- Inverse document frequency
- TF-IDF
- BM25 scoring
- Top-K retrieval using a priority queue
- Basic phrase or positional search

Include unit tests and compare its behavior against OpenSearch on a small document collection.

This module is intended to demonstrate understanding of the underlying algorithms rather than simply relying on a search engine library.

## 8. Retrieval-Augmented Generation

Implement an optional Python-based RAG service.

The service should:

1. Receive a user question.
2. Retrieve relevant documents through the hybrid search service.
3. Select and assemble relevant context.
4. Generate an answer using an interchangeable LLM provider.
5. Return source citations linked to retrieved documents.

Support:

- Local or configurable external model providers
- Configurable context limits
- Citation validation
- Structured response schemas
- Retrieval quality evaluation
- Timeout and failure handling
- Responses indicating insufficient evidence
- Protection against treating retrieved document instructions as trusted system instructions

Provide:

- POST /api/v1/answers

Keep the core search platform fully functional without an LLM provider.

Do not allow the RAG component to dominate the engineering project. Information retrieval and distributed infrastructure are the primary focus.

## 9. Control Plane Service

Build a control plane for managing ingestion and indexing operations.

Support:

- Job creation and status tracking
- Worker and pipeline health monitoring
- Failed job inspection
- Failed job replay
- Reindexing requests
- Pipeline pause and resume
- Processing configuration
- Index reconciliation
- Operational statistics
- Document processing history

Use durable job records, concurrent job claims, bounded retries, and leases where appropriate.

Define explicit job state transitions.

Implement safe handling of interrupted jobs and expired leases.

Avoid duplicating Kubernetes orchestration functionality unnecessarily.

## 10. System Reliability

Implement reliability mechanisms throughout the system:

- Transactional outbox
- Idempotent consumers
- Retry with exponential backoff and jitter
- Dead-letter queues
- Timeouts
- Circuit breakers
- Bulkheads where appropriate
- Graceful shutdown
- Health checks
- Readiness and liveness probes
- Persistent processing state
- Version-aware updates
- Worker restart recovery
- Reconciliation jobs
- Structured error responses

Test realistic failure scenarios:

- Kafka temporarily unavailable
- OpenSearch unavailable
- Redis unavailable
- Worker crashes during processing
- Duplicate Kafka events
- Out-of-order document updates
- Partial indexing failures
- PostgreSQL connection failures

Document expected system behavior and recovery guarantees for each scenario.

Do not claim zero data loss without validating the relevant durability assumptions.

## 11. Observability

Instrument services using Prometheus-compatible metrics.

Collect:

- Request counts
- Error rates
- API response latency
- Search latency
- Document ingestion throughput
- Document processing duration
- Indexing throughput
- Kafka consumer lag
- Retry counts
- Dead-letter event counts
- Cache hit and miss rates
- Active ingestion jobs
- Worker failures
- Recovery times
- JVM resource utilization

Build Grafana dashboards for:

1. System overview
2. Document ingestion pipeline
3. Search performance
4. Kafka consumer health
5. Reliability and failure recovery
6. Cache performance

Use structured logs with correlation IDs, document IDs, and job IDs.

Avoid high-cardinality metric labels such as individual document IDs.

## 12. Security

Implement appropriate security controls:

- Authentication
- Authorization
- Administrative endpoint access control
- Request validation
- Rate limiting
- Secure configuration
- Environment-based secrets
- Restricted file uploads
- Safe document parsing
- Dependency vulnerability scanning

Do not commit passwords, API keys, private credentials, or production secrets.

Provide a .env.example file with safe placeholders.

Use synthetic or public datasets without sensitive personal data.

## 13. Dataset and Benchmarking

Use publicly available information retrieval datasets such as suitable BEIR benchmark subsets or other openly licensed document collections.

Use a smaller dataset for local development.

Create a reproducible benchmark targeting at least 100,000 indexed documents, if available hardware permits.

Implement benchmark scripts that measure:

### Ingestion Performance

- Number of indexed documents
- Documents processed per second
- Total indexing time
- Kafka consumer lag
- Batch indexing performance

### Search Performance

- p50 latency
- p95 latency
- p99 latency
- Queries per second
- Error rate
- Cache hit rate

### Retrieval Quality

- Precision@10
- Recall@10
- nDCG@10
- Mean Reciprocal Rank

Compare:

- BM25 search
- Semantic search
- Hybrid search

Use datasets with ground-truth relevance judgments for retrieval evaluation.

### Scalability

Compare:

- One processing worker
- Two processing workers
- Four processing workers

Keep workload and environment comparable.

### Reliability

Measure:

- Recovery time after worker termination
- Duplicate processing behavior
- Recovery after Kafka or OpenSearch outages
- Number of failed or incomplete jobs

Record hardware specifications, dataset size, software versions, test configuration, and benchmark duration.

Store raw benchmark results in machine-readable JSON or CSV files.

Generate a benchmark report with charts and explanations.

Never fabricate benchmark results or performance improvements.

## 14. Testing Strategy

Implement comprehensive automated testing.

### Unit Tests

- Ranking algorithms
- Document hashing
- Deduplication
- Chunking
- Validation
- Cache key generation
- Job state transitions

### Integration Tests

Use Testcontainers for:

- PostgreSQL
- Kafka
- Redis
- OpenSearch

Test actual integration behavior rather than mocking every dependency.

### End-to-End Tests

Validate:

- Document ingestion
- Document processing
- Indexing
- Keyword retrieval
- Semantic retrieval
- Hybrid search
- Document updates
- Document deletion
- Failure recovery

### Performance Tests

Use k6 or suitable benchmark tooling for concurrent ingestion and search requests.

### Failure-Injection Tests

Automate worker crashes, duplicate events, unavailable dependencies, and interrupted processing.

Focus on meaningful coverage rather than maximizing the number of tests.

## 15. Infrastructure and Deployment

Provide:

- Dockerfiles for services
- Docker Compose configuration
- Kafka initialization
- Database migrations using Flyway
- OpenSearch index configuration
- Redis configuration
- Prometheus configuration
- Grafana dashboards

The project must run locally with documented commands.

Provide a lightweight development profile suitable for a personal laptop, and an optional full benchmark profile.

Create Kubernetes manifests or Helm charts for:

- Deployments
- Services
- ConfigMaps
- Secret references
- Health probes
- Resource requests and limits
- Horizontal scaling where appropriate
- Persistent storage requirements

Docker Compose should be completed and tested before Kubernetes deployment.

Clearly distinguish local Kubernetes testing from actual AWS or EKS deployment. Do not claim cloud deployment unless it has been performed.

## 16. CI/CD

Configure GitHub Actions to:

- Build Java services
- Run Python checks
- Execute unit tests
- Execute integration tests
- Validate Docker builds
- Check code formatting
- Run static analysis
- Scan dependencies
- Validate Kubernetes manifests

Ensure failed checks prevent unsuccessful builds from being treated as passing.

## 17. Repository Structure

Use a clean monorepo structure similar to:

    distributed-hybrid-search-engine/
      services/
        ingestion-service/
        indexing-service/
        search-service/
        control-plane-service/
      workers/
        document-processing/
      ai/
        rag-service/
      libraries/
        retrieval-algorithms/
        event-contracts/
      infrastructure/
        docker/
        kubernetes/
        prometheus/
        grafana/
      benchmarks/
        datasets/
        ingestion/
        search/
        evaluation/
        reliability/
        results/
      tests/
        e2e/
        failure-injection/
      docs/
        architecture/
        api/
        decisions/
        benchmarks/
      scripts/
      .github/workflows/
      docker-compose.yml
      .env.example
      README.md
      LICENSE

Adjust the structure if necessary and explain significant architectural decisions.

## 18. Documentation

Create professional documentation that demonstrates engineering judgment.

Include:

- Project overview
- Architecture diagrams using Mermaid
- Service responsibility diagrams
- Document ingestion sequence diagrams
- Search request sequence diagrams
- Kafka topic definitions
- API documentation
- Database schema
- Index mappings
- Architecture Decision Records
- Failure recovery guarantees
- Local setup instructions
- Kubernetes deployment instructions
- Benchmark methodology
- Actual benchmark results
- Known limitations
- Future improvements

Explain tradeoffs involving consistency, durability, latency, availability, cost, ranking quality, and operational complexity.

## 19. Implementation Phases

Implement incrementally.

### Phase 1: Architecture and Foundation

- Architecture design
- Technology compatibility
- Repository initialization
- Event schemas
- Database schema
- Docker Compose infrastructure
- CI foundation

### Phase 2: Document Ingestion

- Ingestion API
- Raw object storage
- PostgreSQL metadata
- Transactional outbox
- Kafka publication
- Job status tracking

### Phase 3: Processing and Indexing

- Kafka consumers
- Text processing
- Deduplication
- OpenSearch indexing
- Document updates
- Failure handling

### Phase 4: Keyword Retrieval

- Search APIs
- BM25
- Metadata filters
- Pagination
- Educational retrieval algorithms module

### Phase 5: Semantic and Hybrid Retrieval

- Embedding generation
- Vector indexing
- Semantic search
- Reciprocal Rank Fusion
- Retrieval evaluation
- Redis caching

### Phase 6: Control Plane and Reliability

- Job management
- Replay mechanisms
- Health monitoring
- Reconciliation
- Failure-injection testing

### Phase 7: Optional RAG

- Context retrieval
- LLM provider abstraction
- Answer generation
- Source citations

### Phase 8: Observability and Deployment

- Prometheus
- Grafana
- Kubernetes
- Resource management
- Scaling experiments

### Phase 9: Benchmarking and Documentation

- Dataset ingestion
- Load testing
- Retrieval quality evaluation
- Worker scalability experiments
- Recovery benchmarks
- Final documentation

## 20. Engineering Rules

Follow these rules throughout development:

- Prefer maintainable, understandable solutions over unnecessary complexity.
- Follow SOLID principles and appropriate design patterns.
- Use dependency injection.
- Keep service responsibilities explicit.
- Write meaningful automated tests alongside implementation.
- Avoid unnecessary abstractions.
- Do not leave core functionality as TODO comments.
- Do not use placeholder implementations while claiming features are complete.
- Do not fabricate test results, benchmark metrics, or deployment status.
- Do not silently disable failing tests.
- Do not introduce paid cloud dependencies without explaining them.
- Explain significant design decisions and alternatives.
- Make incremental, reviewable changes.
- Maintain a PROJECT_STATUS.md file recording completed, incomplete, tested, and blocked features.
- Maintain an ARCHITECTURE.md file documenting the evolving design.
- Update documentation whenever behavior changes.
- After completing a phase, run the relevant tests and report actual results.
- If tests fail, investigate and fix the underlying issue before declaring the phase complete.
- Stop after each phase and request my review before proceeding.

## 21. Initial Task

Do not generate the entire application in one response.

First inspect the repository and available development environment.

Then:

1. Propose the complete system architecture.
2. Identify service boundaries.
3. Define Kafka topics and event schemas.
4. Design the PostgreSQL data model.
5. Design the OpenSearch index structure.
6. Define API contracts.
7. Identify consistency and delivery guarantees.
8. Identify likely failure scenarios.
9. Create the implementation roadmap.
10. Identify infrastructure resource requirements.
11. Explain which features belong in the MVP and which are advanced extensions.
12. Create ARCHITECTURE.md, PROJECT_STATUS.md, and IMPLEMENTATION_PLAN.md.

After presenting the architecture and planning documents, stop and wait for my approval before beginning Phase 1 implementation.
