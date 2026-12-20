package com.retrieval.platform.control;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.retrieval.platform.ingestion.ApiException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.Principal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

@Service
public class ControlPlaneService {
    private static final Logger log = LoggerFactory.getLogger(ControlPlaneService.class);
    private static final String INDEXING = "INDEXING";
    private final JdbcTemplate db;
    private final ObjectMapper json;
    private final String indexName;
    private final int indexingTimeoutSeconds;
    private final TransactionTemplate transactions;

    public ControlPlaneService(JdbcTemplate db, ObjectMapper json, TransactionTemplate transactions,
            @Value("${control-plane.index-name:documents-indexer-v2}") String indexName,
            @Value("${control-plane.recovery.indexing-timeout-seconds:600}") int indexingTimeoutSeconds) {
        if (indexingTimeoutSeconds < 1) throw new IllegalArgumentException("Indexing timeout must be positive");
        this.db = db;
        this.json = json;
        this.transactions = transactions;
        this.indexName = indexName;
        this.indexingTimeoutSeconds = indexingTimeoutSeconds;
    }

    @Transactional(readOnly = true)
    public List<Map<String, Object>> jobs(String state, int offset, int limit) {
        if (state != null && !SetOfStates.VALID.contains(state)) throw invalid("Unknown job state");
        return db.query("""
                SELECT id, document_id, document_version, job_type, state, attempt, max_attempts,
                       lease_owner, lease_expires_at, next_attempt_at, last_error_code,
                       last_error_message, created_at, updated_at, completed_at
                FROM ingestion_jobs
                WHERE (? IS NULL OR state = ?)
                ORDER BY created_at DESC, id DESC
                OFFSET ? LIMIT ?
                """, (rs, row) -> {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("jobId", rs.getObject("id", UUID.class));
            item.put("documentId", rs.getObject("document_id", UUID.class));
            item.put("documentVersion", rs.getInt("document_version"));
            item.put("type", rs.getString("job_type"));
            item.put("state", rs.getString("state"));
            item.put("attempt", rs.getInt("attempt"));
            item.put("maxAttempts", rs.getInt("max_attempts"));
            item.put("leaseOwner", rs.getString("lease_owner"));
            item.put("leaseExpiresAt", rs.getTimestamp("lease_expires_at"));
            item.put("retryAt", rs.getTimestamp("next_attempt_at"));
            item.put("lastErrorCode", rs.getString("last_error_code"));
            item.put("lastError", rs.getString("last_error_message"));
            item.put("createdAt", rs.getTimestamp("created_at"));
            item.put("updatedAt", rs.getTimestamp("updated_at"));
            item.put("completedAt", rs.getTimestamp("completed_at"));
            return item;
        }, state, state, offset, limit);
    }

    @Transactional(readOnly = true)
    public Map<String, Object> job(UUID id) {
        Map<String, Object> result;
        try {
            result = db.queryForMap("""
                    SELECT j.id, j.document_id, j.document_version, j.job_type, j.state, j.attempt,
                           j.max_attempts, j.lease_owner, j.lease_expires_at, j.next_attempt_at,
                           j.last_error_code, j.last_error_message, j.created_at, j.updated_at, j.completed_at
                    FROM ingestion_jobs j WHERE j.id = ?
                    """, id);
        } catch (org.springframework.dao.EmptyResultDataAccessException e) {
            throw notFound("Job was not found");
        }
        Map<String, Object> response = new LinkedHashMap<>(result);
        response.put("history", db.query("""
                SELECT from_state, to_state, reason, attempt, occurred_at
                FROM job_history WHERE job_id = ? ORDER BY id
                """, (rs, row) -> Map.of(
                "from", rs.getString("from_state") == null ? "" : rs.getString("from_state"),
                "to", rs.getString("to_state"),
                "reason", rs.getString("reason") == null ? "" : rs.getString("reason"),
                "attempt", rs.getInt("attempt"),
                "at", rs.getTimestamp("occurred_at")), id));
        response.put("deadLetters", db.query("""
                SELECT id, source_topic, failure_code, failure_message, attempt, created_at, replayed_at
                FROM dead_letter_events WHERE job_id = ? ORDER BY created_at DESC
                """, (rs, row) -> Map.of(
                "id", rs.getLong("id"), "topic", rs.getString("source_topic"),
                "code", rs.getString("failure_code"), "message", rs.getString("failure_message"),
                "attempt", rs.getInt("attempt"), "createdAt", rs.getTimestamp("created_at"),
                "replayedAt", rs.getTimestamp("replayed_at") == null ? "" : rs.getTimestamp("replayed_at")), id));
        return response;
    }

    @Transactional
    public Map<String, Object> replay(UUID failedJobId, String principal) {
        Map<String, Object> failed;
        try {
            failed = db.queryForMap("SELECT * FROM ingestion_jobs WHERE id = ? FOR UPDATE", failedJobId);
        } catch (org.springframework.dao.EmptyResultDataAccessException e) {
            throw notFound("Job was not found");
        }
        if (!"FAILED".equals(failed.get("state"))) {
            throw new ApiException(HttpStatus.CONFLICT, "JOB_NOT_REPLAYABLE",
                    "Only failed jobs can be replayed", false);
        }
        UUID priorReplay = (UUID) failed.get("replayed_by_job_id");
        if (priorReplay != null) {
            UUID priorEvent = db.queryForObject("""
                    SELECT id FROM outbox_events WHERE job_id=? ORDER BY created_at, id LIMIT 1
                    """, UUID.class, priorReplay);
            return Map.of("jobId", priorReplay, "sourceJobId", failedJobId,
                    "state", db.queryForObject("SELECT state FROM ingestion_jobs WHERE id=?", String.class, priorReplay),
                    "eventId", priorEvent, "replayed", true);
        }
        UUID documentId = (UUID) failed.get("document_id");
        int version = ((Number) failed.get("document_version")).intValue();
        Map<String, Object> document;
        try {
            document = db.queryForMap("""
                    SELECT d.current_version, d.deleted_at, d.title, d.source, d.source_uri,
                           v.sha256, v.mime_type, v.language_hint, v.object_storage_key, v.metadata::text AS metadata
                    FROM documents d JOIN document_versions v
                      ON v.document_id = d.id AND v.version = d.current_version
                    WHERE d.id = ? FOR UPDATE OF d
                    """, documentId);
        } catch (org.springframework.dao.EmptyResultDataAccessException e) {
            throw notFound("Document was not found");
        }
        if (((Number) document.get("current_version")).intValue() != version) {
            throw new ApiException(HttpStatus.CONFLICT, "JOB_VERSION_SUPERSEDED",
                    "The failed job is not for the current document version", false);
        }
        UUID newJob = UUID.randomUUID();
        String operation = document.get("deleted_at") == null ? "REINDEX" : "DELETE";
        String state = "PENDING_OUTBOX";
        int nextAttempt = 0;
        db.update("""
                INSERT INTO ingestion_jobs(id, document_id, document_version, job_type, state, attempt,
                                           created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, now(), now())
                """, newJob, documentId, version, operation, state, nextAttempt);
        insertHistory(newJob, null, state, "operator replay requested by " + safePrincipal(principal), nextAttempt);
        UUID eventId = insertOutbox(newJob, documentId, version, operation, document, "operator-replay");
        db.update("UPDATE ingestion_jobs SET replayed_by_job_id=? WHERE id=?", newJob, failedJobId);
        db.update("UPDATE documents SET status = ?, updated_at = now() WHERE id = ? AND current_version = ?",
                state, documentId, version);
        db.update("UPDATE dead_letter_events SET replayed_at = now() WHERE job_id = ?", failedJobId);
        log.atInfo().addKeyValue("jobId", newJob).addKeyValue("sourceJobId", failedJobId)
                .addKeyValue("eventId", eventId).log("Failed job replay queued");
        return Map.of("jobId", newJob, "sourceJobId", failedJobId, "documentId", documentId,
                "documentVersion", version, "state", state, "eventId", eventId, "replayed", false);
    }

    @Transactional
    public Map<String, Object> reindex(UUID documentId, int limit, String principal) {
        UUID runId = UUID.randomUUID();
        db.update("""
                INSERT INTO reconciliation_runs(id, state, requested_by, index_name)
                VALUES (?, 'QUEUING', ?, ?)
                """, runId, safePrincipal(principal), indexName);
        List<Document> documents = documentId == null
                ? db.query("""
                    SELECT d.id, d.current_version, d.deleted_at, d.title, d.source, d.source_uri,
                           v.sha256, v.mime_type, v.language_hint, v.object_storage_key, v.metadata::text AS metadata
                    FROM documents d JOIN document_versions v
                      ON v.document_id = d.id AND v.version = d.current_version
                    ORDER BY d.id LIMIT ?
                    """, (rs, row) -> document(rs), limit)
                : db.query("""
                    SELECT d.id, d.current_version, d.deleted_at, d.title, d.source, d.source_uri,
                           v.sha256, v.mime_type, v.language_hint, v.object_storage_key, v.metadata::text AS metadata
                    FROM documents d JOIN document_versions v
                      ON v.document_id = d.id AND v.version = d.current_version
                    WHERE d.id = ?
                    """, (rs, row) -> document(rs), documentId);
        int queued = 0;
        for (Document document : documents) {
            String operation = document.deletedAt() == null ? "REINDEX" : "DELETE";
            UUID jobId = UUID.randomUUID();
            db.update("""
                    INSERT INTO ingestion_jobs(id, document_id, document_version, job_type, state,
                                               created_at, updated_at)
                    VALUES (?, ?, ?, ?, 'PENDING_OUTBOX', now(), now())
                    """, jobId, document.id(), document.version(), operation);
            insertHistory(jobId, null, "PENDING_OUTBOX", "reindex requested by " + safePrincipal(principal), 0);
            insertOutbox(jobId, document.id(), document.version(), operation, document.asMap(), "reindex");
            db.update("UPDATE documents SET status='PENDING_OUTBOX', updated_at=now() WHERE id=? AND current_version=?",
                    document.id(), document.version());
            db.update("""
                    INSERT INTO reconciliation_items(run_id, document_id, canonical_version, action, job_id)
                    VALUES (?, ?, ?, 'REINDEX_QUEUED', ?)
                    """, runId, document.id(), document.version(), jobId);
            queued++;
        }
        db.update("UPDATE reconciliation_runs SET state='QUEUED', scanned=?, requeued=?, completed_at=now() WHERE id=?",
                documents.size(), queued, runId);
        return Map.of("runId", runId, "state", "QUEUED", "indexName", indexName,
                "scanned", documents.size(), "queued", queued);
    }

    @Transactional(readOnly = true)
    public Map<String, Object> reconciliation(UUID runId) {
        try {
            Map<String, Object> run = db.queryForMap("SELECT * FROM reconciliation_runs WHERE id=?", runId);
            var items = db.query("""
                    SELECT document_id, canonical_version, indexed_version, action, job_id
                    FROM reconciliation_items WHERE run_id=? ORDER BY document_id
                    """, (rs, row) -> Map.of(
                    "documentId", rs.getObject("document_id", UUID.class),
                    "canonicalVersion", rs.getInt("canonical_version"),
                    "indexedVersion", rs.getObject("indexed_version") == null ? 0 : rs.getInt("indexed_version"),
                    "action", rs.getString("action"),
                    "jobId", rs.getObject("job_id") == null ? "" : rs.getObject("job_id", UUID.class)), runId);
            Map<String, Object> response = new LinkedHashMap<>(run);
            response.put("items", items);
            return response;
        } catch (org.springframework.dao.EmptyResultDataAccessException e) {
            throw notFound("Reconciliation run was not found");
        }
    }

    public Map<String, Object> reconcile(int limit, String principal, OpenSearchReconciliation reconciler) {
        UUID runId = UUID.randomUUID();
        db.update("INSERT INTO reconciliation_runs(id,state,requested_by,index_name) VALUES (?,'RUNNING',?,?)",
                runId, safePrincipal(principal), indexName);
        List<Document> documents = db.query("""
                SELECT d.id, d.current_version, d.deleted_at, d.title, d.source, d.source_uri,
                       v.sha256, v.mime_type, v.language_hint, v.object_storage_key, v.metadata::text AS metadata
                FROM documents d JOIN document_versions v
                  ON v.document_id=d.id AND v.version=d.current_version
                ORDER BY d.id LIMIT ?
                """, (rs, row) -> document(rs), limit);
        Map<UUID, Long> indexed;
        try {
            indexed = reconciler.versions(documents.stream().map(Document::id).toList());
        } catch (RuntimeException e) {
            db.update("UPDATE reconciliation_runs SET state='FAILED', failed=?, completed_at=now(), error_code='OPENSEARCH_UNAVAILABLE' WHERE id=?",
                    documents.size(), runId);
            throw new ApiException(HttpStatus.SERVICE_UNAVAILABLE, "OPENSEARCH_UNAVAILABLE",
                    "OpenSearch reconciliation dependency failed", true);
        }
        try {
            return transactions.execute(status -> {
                int queued = 0;
                int stale = 0;
                for (Document document : documents) {
                    Long indexedVersion = indexed.get(document.id());
                    String action;
                    UUID jobId = null;
                    boolean missing = indexedVersion == null && document.deletedAt() == null;
                    boolean behind = indexedVersion != null && indexedVersion < document.version();
                    boolean unexpectedDeleted = indexedVersion != null && document.deletedAt() != null;
                    if (missing || behind || unexpectedDeleted) {
                        String operation = document.deletedAt() == null ? "REINDEX" : "DELETE";
                        jobId = queueReindexJob(document, operation, principal);
                        action = "REINDEX_QUEUED";
                        queued++;
                    } else if (indexedVersion != null && indexedVersion > document.version()) {
                        action = "INDEX_VERSION_AHEAD";
                        stale++;
                    } else {
                        action = "CONSISTENT";
                    }
                    db.update("""
                            INSERT INTO reconciliation_items(run_id, document_id, canonical_version, indexed_version, action, job_id)
                            VALUES (?, ?, ?, ?, ?, ?)
                            """, runId, document.id(), document.version(), indexedVersion, action, jobId);
                }
                db.update("""
                        UPDATE reconciliation_runs SET state='COMPLETED', scanned=?, requeued=?, stale_indexed=?,
                               completed_at=now() WHERE id=?
                        """, documents.size(), queued, stale, runId);
                return Map.<String, Object>of("runId", runId, "state", "COMPLETED", "indexName", indexName,
                        "scanned", documents.size(), "requeued", queued, "indexVersionAhead", stale);
            });
        } catch (DataAccessException failure) {
            try {
                db.update("""
                        UPDATE reconciliation_runs SET state='FAILED', failed=?, completed_at=now(),
                               error_code='DATABASE_ERROR' WHERE id=?
                        """, documents.size(), runId);
            } catch (DataAccessException markingFailure) {
                failure.addSuppressed(markingFailure);
            }
            throw failure;
        }
    }

    @Transactional(readOnly = true)
    public Map<String, Object> statistics() {
        Map<String, Object> counts = db.queryForMap("""
                SELECT count(*) FILTER (WHERE state='PENDING_OUTBOX') AS pending_outbox,
                       count(*) FILTER (WHERE state='QUEUED') AS queued,
                       count(*) FILTER (WHERE state='PROCESSING') AS processing,
                       count(*) FILTER (WHERE state='INDEXING') AS indexing,
                       count(*) FILTER (WHERE state='RETRY_WAIT') AS retry_wait,
                       count(*) FILTER (WHERE state='FAILED') AS failed,
                       count(*) FILTER (WHERE state='COMPLETED') AS completed,
                       count(*) AS total
                FROM ingestion_jobs
                """);
        counts.put("documents", db.queryForObject("SELECT count(*) FROM documents", Long.class));
        counts.put("deadLettersUnreplayed", db.queryForObject(
                "SELECT count(*) FROM dead_letter_events WHERE replayed_at IS NULL", Long.class));
        counts.put("outboxUnpublished", db.queryForObject(
                "SELECT count(*) FROM outbox_events WHERE published_at IS NULL", Long.class));
        counts.put("pipelinePaused", db.queryForObject("SELECT paused FROM pipeline_control WHERE singleton=true", Boolean.class));
        counts.put("oldestPendingOutboxAt", db.queryForObject(
                "SELECT min(created_at) FROM outbox_events WHERE published_at IS NULL", java.sql.Timestamp.class));
        return counts;
    }

    @Transactional
    public Map<String, Object> pipeline(boolean paused, String reason, String principal) {
        if (reason != null && reason.length() > 500) throw invalid("Reason is too long");
        db.update("""
                UPDATE pipeline_control SET paused=?, reason=?, changed_by=?, changed_at=now()
                WHERE singleton=true
                """, paused, reason, safePrincipal(principal));
        return Map.of("paused", paused, "reason", reason == null ? "" : reason,
                "changedBy", safePrincipal(principal));
    }

    @Transactional(readOnly = true)
    public List<Map<String, Object>> deadLetters(int offset, int limit) {
        return db.query("""
                SELECT id, source_topic, event_id, job_id, document_id, document_version,
                       failure_code, failure_message, attempt, created_at, replayed_at
                FROM dead_letter_events ORDER BY created_at DESC, id DESC OFFSET ? LIMIT ?
                """, (rs, row) -> {
            Map<String, Object> item = new LinkedHashMap<>();
            item.put("id", rs.getLong("id"));
            item.put("topic", rs.getString("source_topic"));
            item.put("eventId", rs.getObject("event_id", UUID.class));
            item.put("jobId", rs.getObject("job_id", UUID.class));
            item.put("documentId", rs.getObject("document_id", UUID.class));
            item.put("documentVersion", (Integer) rs.getObject("document_version"));
            item.put("code", rs.getString("failure_code"));
            item.put("message", rs.getString("failure_message"));
            item.put("attempt", rs.getInt("attempt"));
            item.put("createdAt", rs.getTimestamp("created_at"));
            item.put("replayedAt", rs.getTimestamp("replayed_at"));
            return item;
        }, offset, limit);
    }

    @Transactional
    @Scheduled(fixedDelayString = "${control-plane.recovery.poll-ms:10000}")
    public void recoverExpiredLeases() {
        List<ExpiredJob> expired = db.query("""
                SELECT id, document_id, document_version, state, attempt, max_attempts
                FROM ingestion_jobs
                WHERE (state='PROCESSING' AND lease_expires_at <= now())
                   OR (state='INDEXING'
                       AND COALESCE(lease_expires_at, updated_at + (? * interval '1 second')) <= now())
                ORDER BY COALESCE(lease_expires_at, updated_at)
                LIMIT 100
                FOR UPDATE SKIP LOCKED
                """, (rs, row) -> new ExpiredJob(rs.getObject("id", UUID.class),
                rs.getObject("document_id", UUID.class), rs.getInt("document_version"),
                rs.getString("state"), rs.getInt("attempt"), rs.getInt("max_attempts")), indexingTimeoutSeconds);
        for (ExpiredJob job : expired) {
            boolean exhausted = job.attempt() >= job.maxAttempts();
            String target = exhausted ? "FAILED" : "RETRY_WAIT";
            long delay = exhausted ? 0 : retryDelayMs(job.attempt());
            if (!exhausted && INDEXING.equals(job.state())) {
                enqueueIndexingRetry(job.id());
            }
            String reason = INDEXING.equals(job.state()) ? "indexing deadline expired" : "worker lease expired";
            db.update("""
                    UPDATE ingestion_jobs SET state=?, lease_owner=NULL, lease_token=NULL, lease_expires_at=NULL,
                           next_attempt_at=CASE WHEN ?='RETRY_WAIT' THEN now() + (? * interval '1 millisecond') ELSE NULL END,
                           last_error_code=?, last_error_message=?,
                           completed_at=CASE WHEN ?='FAILED' THEN now() ELSE NULL END, updated_at=now()
                    WHERE id=?
                    """, target, target, delay, INDEXING.equals(job.state()) ? "INDEXING_TIMEOUT" : "LEASE_EXPIRED",
                    reason, target, job.id());
            insertHistory(job.id(), job.state(), target, reason, job.attempt());
            if (exhausted) {
                db.update("UPDATE documents SET status='FAILED', updated_at=now() WHERE id=? AND current_version=?",
                        job.documentId(), job.version());
            }
            log.atWarn().addKeyValue("jobId", job.id()).addKeyValue("attempt", job.attempt())
                    .addKeyValue("state", target).log("Expired job lease recovered");
        }
    }

    private void enqueueIndexingRetry(UUID jobId) {
        UUID eventId = UUID.randomUUID();
        int inserted = db.update("""
                INSERT INTO outbox_events(id,event_type,aggregate_id,partition_key,document_version,job_id,payload,created_at)
                SELECT ?, event_type, aggregate_id, partition_key, document_version, job_id,
                       jsonb_set(jsonb_set(payload, '{eventId}', to_jsonb(cast(? as text))),
                                 '{occurredAt}', to_jsonb(cast(? as text))), now()
                FROM outbox_events WHERE job_id=? ORDER BY created_at DESC, id DESC LIMIT 1
                """, eventId, eventId.toString(), java.time.Instant.now().toString(), jobId);
        if (inserted != 1) throw new IllegalStateException("Cannot retry indexing without an ingestion event");
    }

    @KafkaListener(topics = "${control-plane.processing-topic:document.processing.completed.v1}",
            groupId = "${control-plane.consumer-group:platform-control-plane-v1}")
    @Transactional
    public void processingCompleted(String payload) {
        observe(payload, "PROCESSING_COMPLETED");
    }

    @KafkaListener(topics = "${control-plane.index-completed-topic:document.index.completed.v1}",
            groupId = "${control-plane.consumer-group:platform-control-plane-v1}")
    @Transactional
    public void indexCompleted(String payload) {
        observe(payload, "INDEX_COMPLETED");
    }

    @KafkaListener(topics = "${control-plane.processing-dlt-topic:document.processing.dlq.v1}",
            groupId = "${control-plane.consumer-group:platform-control-plane-v1}")
    @Transactional
    public void processingDeadLetter(String payload) {
        deadLetter(payload, "document.processing.dlq.v1");
    }

    @KafkaListener(topics = "${control-plane.index-dlt-topic:document.index.dlq.v1}",
            groupId = "${control-plane.consumer-group:platform-control-plane-v1}")
    @Transactional
    public void indexingDeadLetter(ConsumerRecord<String, String> record) {
        deadLetter(record.value(), "document.index.dlq.v1",
                header(record, "control-failure-code"), header(record, "control-failure-stage"),
                header(record, "control-failure-message"), header(record, "control-failure-attempt"));
    }

    private void observe(String payload, String kind) {
        JsonNode event = parseEvent(payload);
        UUID eventId = uuid(event, "eventId");
        UUID jobId = uuid(event, "jobId");
        UUID documentId = uuid(event, "documentId");
        int version = positiveInt(event, "documentVersion");
        int attempt = event.path("jobAttempt").isIntegralNumber() ? event.path("jobAttempt").asInt() : 1;
        if (attempt < 1) throw invalid("Invalid job attempt in event");
        String target = "PROCESSING_COMPLETED".equals(kind) ? INDEXING : "COMPLETED";
        List<String> allowed = "PROCESSING_COMPLETED".equals(kind)
                ? List.of("PROCESSING", "INDEXING") : List.of("PROCESSING", "INDEXING");
        String current = db.query("SELECT state FROM ingestion_jobs WHERE id=? AND document_id=? AND document_version=? AND attempt=?",
                rs -> rs.next() ? rs.getString(1) : null, jobId, documentId, version, attempt);
        if (current == null || !allowed.contains(current)) {
            log.atWarn().addKeyValue("jobId", jobId).addKeyValue("jobAttempt", attempt)
                    .addKeyValue("eventType", kind).log("Ignored stale or unmatched control event");
            return;
        }
        if (!receipt("platform-control-plane-v1", eventId)) return;
        if (target.equals(current)) return;
        int changed = db.update("""
                UPDATE ingestion_jobs SET state=?, lease_owner=NULL, lease_token=NULL,
                       lease_expires_at=CASE WHEN ?='INDEXING' THEN now() + (? * interval '1 second') ELSE NULL END,
                       next_attempt_at=NULL, last_error_code=NULL, last_error_message=NULL,
                       completed_at=CASE WHEN ?='COMPLETED' THEN now() ELSE NULL END, updated_at=now()
                WHERE id=? AND state=? AND attempt=?
                """, target, target, indexingTimeoutSeconds, target, jobId, current, attempt);
        if (changed == 1) {
            insertHistory(jobId, current, target, "control event acknowledged", attempt);
            if ("COMPLETED".equals(target)) {
                boolean deleted = event.path("payload").path("deleted").asBoolean(false);
                db.update("UPDATE documents SET status=?, updated_at=now() WHERE id=? AND current_version=?",
                        deleted ? "DELETED" : "COMPLETED", documentId, version);
            }
        }
    }

    private void deadLetter(String payload, String topic) {
        deadLetter(payload, topic, null, null, null, null);
    }

    private void deadLetter(String payload, String topic, String headerCode, String headerStage,
                            String headerMessage, String headerAttempt) {
        JsonNode event = parseEvent(payload);
        UUID eventId = optionalUuid(event, "eventId");
        UUID jobId = optionalUuid(event, "jobId");
        UUID documentId = optionalUuid(event, "documentId");
        Integer version = event.path("documentVersion").canConvertToInt()
                ? event.path("documentVersion").asInt() : null;
        JsonNode failure = event.path("failure");
        String component = failure.path("component").asText(
                topic.contains("index") ? "indexing-service" : "document-worker");
        String stage = headerStage == null ? failure.path("stage").asText("UNKNOWN") : headerStage;
        String code = headerCode == null ? failure.path("code").asText("DEAD_LETTERED") : headerCode;
        String message = bounded(headerMessage == null
                ? failure.path("message").asText("Event sent to dead letter") : headerMessage, 1000);
        int attempt = parseNonNegative(headerAttempt,
                Math.max(0, failure.path("attempt").asInt(0)));
        Integer jobAttempt = event.path("jobAttempt").isIntegralNumber() && event.path("jobAttempt").canConvertToInt()
                ? event.path("jobAttempt").asInt() : null;
        if (jobAttempt != null && jobAttempt < 1) jobAttempt = null;
        int inserted = db.update("""
                INSERT INTO dead_letter_events(source_topic,event_id,job_id,document_id,document_version,
                                               failure_code,failure_message,attempt,payload,job_attempt)
                VALUES (?,?,?,?,?,?,?,?,cast(? as jsonb),?)
                ON CONFLICT (source_topic,event_id,job_attempt) DO NOTHING
                """, topic, eventId, jobId, documentId, version, code, message, attempt, payload,
                jobAttempt == null ? 0 : jobAttempt);
        if (inserted == 0) return;
        if (jobId != null) {
            var current = db.query("SELECT state, attempt FROM ingestion_jobs WHERE id=? FOR UPDATE",
                    rs -> rs.next() ? Map.entry(rs.getString(1), rs.getInt(2)) : null, jobId);
            if (current != null && jobAttempt != null && current.getValue() == jobAttempt
                    && !SetOfStates.TERMINAL.contains(current.getKey())) {
                db.update("""
                        UPDATE ingestion_jobs SET state='FAILED', lease_owner=NULL, lease_token=NULL,
                               lease_expires_at=NULL, next_attempt_at=NULL, last_error_code=?,
                               last_error_message=?, completed_at=now(), updated_at=now()
                        WHERE id=? AND attempt=?
                        """, code, message, jobId, jobAttempt);
                insertHistory(jobId, current.getKey(), "FAILED", component + "/" + stage, jobAttempt);
                if (documentId != null && version != null) {
                    db.update("UPDATE documents SET status='FAILED', updated_at=now() WHERE id=? AND current_version=?",
                            documentId, version);
                }
            } else if (current != null) {
                log.atWarn().addKeyValue("jobId", jobId).addKeyValue("jobAttempt", jobAttempt)
                        .addKeyValue("currentAttempt", current.getValue())
                        .log("Recorded dead letter without changing a different job attempt");
            }
        }
        log.atError().addKeyValue("jobId", jobId).addKeyValue("eventId", eventId)
                .addKeyValue("deadLetterTopic", topic).addKeyValue("failureCode", code)
                .log("Dead-letter event recorded for operator inspection");
    }

    private boolean receipt(String group, UUID eventId) {
        return db.update("""
                INSERT INTO control_event_receipts(consumer_group,event_id) VALUES (?,?)
                ON CONFLICT DO NOTHING
                """, group, eventId) == 1;
    }

    private static String header(ConsumerRecord<String, String> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }

    private static int parseNonNegative(String value, int fallback) {
        if (value == null) return fallback;
        try {
            return Math.max(0, Integer.parseInt(value));
        } catch (NumberFormatException ignored) {
            return fallback;
        }
    }

    private UUID queueReindexJob(Document document, String operation, String principal) {
        UUID jobId = UUID.randomUUID();
        db.update("""
                INSERT INTO ingestion_jobs(id,document_id,document_version,job_type,state,created_at,updated_at)
                VALUES (?,?,?,?,'PENDING_OUTBOX',now(),now())
                """, jobId, document.id(), document.version(), operation);
        insertHistory(jobId, null, "PENDING_OUTBOX", "reconciliation requested by " + safePrincipal(principal), 0);
        insertOutbox(jobId, document.id(), document.version(), operation, document.asMap(), "reconciliation");
        db.update("UPDATE documents SET status='PENDING_OUTBOX',updated_at=now() WHERE id=? AND current_version=?",
                document.id(), document.version());
        return jobId;
    }

    private UUID insertOutbox(UUID jobId, UUID documentId, int version, String operation,
                              Map<String, Object> source, String reason) {
        UUID eventId = UUID.randomUUID();
        ObjectNode payload = json.createObjectNode();
        payload.put("operation", operation);
        payload.put("title", ObjectsToString.get(source, "title"));
        payload.put("source", ObjectsToString.get(source, "source"));
        payload.put("sourceUri", (String) source.get("source_uri"));
        payload.put("mimeType", ObjectsToString.get(source, "mime_type"));
        payload.put("languageHint", (String) source.get("language_hint"));
        payload.put("objectStorageKey", ObjectsToString.get(source, "object_storage_key"));
        Object metadata = source.get("metadata");
        try {
            payload.set("metadata", metadata instanceof String text
                    ? json.readTree(text) : json.valueToTree(metadata));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Canonical metadata is invalid", e);
        }
        payload.put("requestedAt", java.time.Instant.now().toString());
        ObjectNode envelope = json.createObjectNode();
        envelope.put("schemaVersion", "1.0");
        envelope.put("eventId", eventId.toString());
        envelope.put("eventType", "DocumentIngestionRequested");
        envelope.put("occurredAt", java.time.Instant.now().toString());
        envelope.put("producer", "platform-api");
        envelope.put("documentId", documentId.toString());
        envelope.put("documentVersion", version);
        envelope.put("contentHash", ObjectsToString.get(source, "sha256"));
        envelope.put("jobId", jobId.toString());
        envelope.put("reason", reason);
        envelope.set("payload", payload);
        db.update("""
                INSERT INTO outbox_events(id,event_type,aggregate_id,partition_key,document_version,job_id,payload,created_at)
                VALUES (?,'DocumentIngestionRequested',?,?,?,?,cast(? as jsonb),now())
                """, eventId, documentId, documentId, version, jobId, write(envelope));
        return eventId;
    }

    private static Document document(java.sql.ResultSet rs) throws java.sql.SQLException {
        return new Document(rs.getObject("id", UUID.class), rs.getInt("current_version"),
                rs.getTimestamp("deleted_at"), rs.getString("title"), rs.getString("source"),
                rs.getString("source_uri"), rs.getString("sha256").trim(), rs.getString("mime_type"),
                rs.getString("language_hint"), rs.getString("object_storage_key"), rs.getString("metadata"));
    }

    private void insertHistory(UUID job, String from, String to, String reason, int attempt) {
        db.update("""
                INSERT INTO job_history(job_id,from_state,to_state,reason,attempt,occurred_at)
                VALUES (?,?,?,?,?,now())
                """, job, from, to, bounded(reason, 500), attempt);
    }

    private static long retryDelayMs(int attempt) {
        long ceiling = Math.min(300_000, 1_000L << Math.min(Math.max(attempt, 0), 8));
        return java.util.concurrent.ThreadLocalRandom.current().nextLong(Math.max(1, ceiling / 2), ceiling + 1);
    }

    private JsonNode parseEvent(String value) {
        try {
            JsonNode result = json.readTree(value);
            if (result == null || !result.isObject()) throw invalid("Invalid event envelope");
            return result;
        } catch (JsonProcessingException e) {
            throw invalid("Invalid event JSON");
        }
    }

    private static UUID uuid(JsonNode node, String field) {
        UUID value = optionalUuid(node, field);
        if (value == null) throw invalid("Missing event " + field);
        return value;
    }

    private static UUID optionalUuid(JsonNode node, String field) {
        try { return node.path(field).isTextual() ? UUID.fromString(node.path(field).asText()) : null; }
        catch (IllegalArgumentException e) { return null; }
    }

    private static int positiveInt(JsonNode node, String field) {
        JsonNode value = node.get(field);
        if (value == null || !value.isIntegralNumber() || !value.canConvertToInt() || value.asInt() < 1)
            throw invalid("Missing or invalid event " + field);
        return value.asInt();
    }

    private String write(JsonNode value) {
        try { return json.writeValueAsString(value); }
        catch (JsonProcessingException e) { throw new IllegalStateException("Event serialization failed", e); }
    }

    private static String safePrincipal(String principal) {
        return bounded(principal == null ? "unknown" : principal, 200);
    }

    private static String bounded(String value, int max) {
        return value == null ? "" : value.substring(0, Math.min(value.length(), max));
    }

    private static ApiException invalid(String message) {
        return new ApiException(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", message, false);
    }

    private static ApiException notFound(String message) {
        return new ApiException(HttpStatus.NOT_FOUND, "NOT_FOUND", message, false);
    }

    private record ExpiredJob(UUID id, UUID documentId, int version, String state, int attempt, int maxAttempts) {}
    private record Document(UUID id, int version, java.sql.Timestamp deletedAt, String title, String source,
            String sourceUri, String sha256, String mimeType, String languageHint,
            String objectStorageKey, String metadata) {
        Map<String, Object> asMap() {
            Map<String, Object> value = new LinkedHashMap<>();
            value.put("title", title); value.put("source", source); value.put("source_uri", sourceUri);
            value.put("sha256", sha256); value.put("mime_type", mimeType); value.put("language_hint", languageHint);
            value.put("object_storage_key", objectStorageKey); value.put("metadata", metadata);
            value.put("deleted_at", deletedAt);
            return value;
        }
    }

    private static final class SetOfStates {
        private static final java.util.Set<String> VALID = java.util.Set.of(
                "PENDING_OUTBOX", "QUEUED", "PROCESSING", "INDEXING", "RETRY_WAIT",
                "FAILED", "COMPLETED", "DELETED", "CANCELLED");
        private static final java.util.Set<String> TERMINAL = java.util.Set.of("FAILED", "COMPLETED", "DELETED", "CANCELLED");
    }

    private static final class ObjectsToString {
        static String get(Map<String, Object> source, String key) {
            Object value = source.get(key);
            if (value == null) throw new IllegalStateException("Canonical " + key + " is missing");
            return value.toString();
        }
    }
}
