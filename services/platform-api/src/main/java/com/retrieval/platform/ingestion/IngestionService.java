package com.retrieval.platform.ingestion;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class IngestionService {
    private static final Logger log = LoggerFactory.getLogger(IngestionService.class);
    private static final int MAX_BYTES = 25 * 1024 * 1024;
    private static final int MAX_BULK_BYTES = 100 * 1024 * 1024;
    private static final Set<String> TYPES = Set.of("text/plain", "application/json", "text/html", "application/pdf");
    private final JdbcTemplate db;
    private final ObjectStorage storage;
    private final ObjectMapper json;

    public IngestionService(JdbcTemplate db, ObjectStorage storage, ObjectMapper json) {
        this.db = db;
        this.storage = storage;
        this.json = json;
    }

    @Transactional
    public JsonNode create(String principal, String key, DocumentRequest request, byte[] upload) {
        byte[] content = content(request, upload);
        String path = "/api/v1/documents";
        String hash = fingerprint(request, content, null);
        JsonNode replay = lookup(principal, key, "POST", path, hash);
        if (replay != null) return replay;
        JsonNode result = save(request, content, null, null);
        remember(principal, key, "POST", path, hash, result);
        return result;
    }

    @Transactional
    public JsonNode bulk(String principal, String key, BulkRequest bulk) {
        if (bulk.continueOnError()) {
            throw bad("continueOnError is not supported; bulk requests are atomic");
        }
        List<byte[]> contents = new ArrayList<>();
        long total = 0;
        for (DocumentRequest request : bulk.documents()) {
            byte[] bytes = content(request, null);
            total += bytes.length;
            if (total > MAX_BULK_BYTES) throw bad("Bulk content exceeds 100 MiB");
            contents.add(bytes);
        }
        String path = "/api/v1/documents/bulk";
        String hash = sha256(serialize(bulk).getBytes(StandardCharsets.UTF_8));
        JsonNode replay = lookup(principal, key, "POST", path, hash);
        if (replay != null) return replay;
        var accepted = json.createArrayNode();
        for (int i = 0; i < bulk.documents().size(); i++) {
            accepted.add(save(bulk.documents().get(i), contents.get(i), null, null));
        }
        ObjectNode result = json.createObjectNode();
        result.set("accepted", accepted);
        result.set("rejected", json.createArrayNode());
        remember(principal, key, "POST", path, hash, result);
        return result;
    }

    @Transactional
    public JsonNode update(String principal, String key, UUID id, String ifMatch,
                           DocumentRequest request, byte[] upload) {
        byte[] bytes = content(request, upload);
        String path = "/api/v1/documents/" + id;
        String hash = fingerprint(request, bytes, ifMatch);
        JsonNode replay = lookup(principal, key, "PUT", path, hash);
        if (replay != null) return replay;
        Map<String, Object> current = lockDocument(id);
        checkVersion(current, ifMatch);
        JsonNode result = save(request, bytes, id, current);
        remember(principal, key, "PUT", path, hash, result);
        return result;
    }

    @Transactional
    public JsonNode delete(String principal, String key, UUID id, String ifMatch, boolean force) {
        if (ifMatch == null && !force) throw bad("If-Match or force=true is required");
        String path = "/api/v1/documents/" + id;
        String hash = sha256((String.valueOf(ifMatch) + ":" + force).getBytes(StandardCharsets.UTF_8));
        JsonNode replay = lookup(principal, key, "DELETE", path, hash);
        if (replay != null) return replay;
        Map<String, Object> current = lockDocument(id);
        checkVersion(current, ifMatch);
        int version = ((Number) current.get("current_version")).intValue() + 1;
        Map<String, Object> previous = db.queryForMap(
                "select * from document_versions where document_id=? and version=?", id, version - 1);
        Instant now = Instant.now();
        db.update("insert into document_versions(id,document_id,version,sha256,mime_type,language_hint,object_storage_key,size_bytes,metadata,created_at) "
                        + "values (?,?,?,?,?,?,?,?,cast(? as jsonb),?)",
                UUID.randomUUID(), id, version, previous.get("sha256"), previous.get("mime_type"),
                previous.get("language_hint"), previous.get("object_storage_key"), previous.get("size_bytes"),
                previous.get("metadata").toString(), java.sql.Timestamp.from(now));
        db.update("update documents set current_version=?,status='PENDING_OUTBOX',deleted_at=?,updated_at=? where id=?",
                version, java.sql.Timestamp.from(now), java.sql.Timestamp.from(now), id);
        JsonNode result = jobAndEvent(id, version, "DELETE", current.get("title").toString(),
                current.get("source").toString(), (String) current.get("source_uri"),
                previous.get("mime_type").toString(), (String) previous.get("language_hint"),
                previous.get("object_storage_key").toString(), previous.get("sha256").toString(),
                parse(previous.get("metadata").toString()), now);
        remember(principal, key, "DELETE", path, hash, result);
        return result;
    }

    @Transactional(readOnly = true)
    public Map<String, Object> document(UUID id) {
        try {
            Map<String, Object> row = db.queryForMap("select d.*,v.metadata from documents d "
                    + "join document_versions v on v.document_id=d.id and v.version=d.current_version where d.id=?", id);
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("id", row.get("id"));
            result.put("title", row.get("title"));
            result.put("source", row.get("source"));
            result.put("sourceUri", row.get("source_uri"));
            result.put("currentVersion", row.get("current_version"));
            result.put("status", row.get("status"));
            result.put("latestIndexedVersion", null);
            result.put("metadata", parse(row.get("metadata").toString()));
            result.put("createdAt", row.get("created_at"));
            result.put("updatedAt", row.get("updated_at"));
            result.put("deleted", row.get("deleted_at") != null);
            return result;
        } catch (EmptyResultDataAccessException e) {
            throw missing();
        }
    }

    @Transactional(readOnly = true)
    public Map<String, Object> status(UUID id) {
        try {
            Map<String, Object> row = db.queryForMap("select j.* from ingestion_jobs j join documents d "
                    + "on d.id=j.document_id and d.current_version=j.document_version where d.id=? "
                    + "order by j.created_at desc limit 1", id);
            Map<String, Object> result = new LinkedHashMap<>();
            result.put("documentId", id);
            result.put("documentVersion", row.get("document_version"));
            result.put("jobId", row.get("id"));
            result.put("state", row.get("state"));
            result.put("attempt", row.get("attempt"));
            Map<String, Object> outbox = db.queryForMap(
                    "select next_publish_attempt_at,last_error from outbox_events where job_id=? "
                            + "order by created_at desc,id desc limit 1", row.get("id"));
            result.put("leaseExpiresAt", row.get("lease_expires_at"));
            result.put("retryAt", row.get("next_attempt_at") == null
                    ? outbox.get("next_publish_attempt_at") : row.get("next_attempt_at"));
            result.put("lastError", row.get("last_error_message") == null
                    ? outbox.get("last_error") : row.get("last_error_message"));
            result.put("history", db.query("select from_state,to_state,occurred_at,reason from job_history "
                    + "where job_id=? order by id", (rs, n) -> {
                        Map<String, Object> item = new LinkedHashMap<>();
                        item.put("from", rs.getString(1));
                        item.put("to", rs.getString(2));
                        item.put("at", rs.getTimestamp(3).toInstant());
                        item.put("reason", rs.getString(4));
                        return item;
                    }, row.get("id")));
            return result;
        } catch (EmptyResultDataAccessException e) {
            throw missing();
        }
    }

    private JsonNode save(DocumentRequest request, byte[] bytes, UUID existingId, Map<String, Object> current) {
        UUID id = existingId == null ? UUID.randomUUID() : existingId;
        int version = current == null ? 1 : ((Number) current.get("current_version")).intValue() + 1;
        String sha = sha256(bytes);
        String objectKey = "documents/" + id + "/" + UUID.randomUUID();
        storage.put(objectKey, bytes, request.mimeType());
        Instant now = Instant.now();
        var timestamp = java.sql.Timestamp.from(now);
        if (current == null) {
            db.update("insert into documents(id,title,source,source_uri,current_version,status,created_at,updated_at) "
                            + "values (?,?,?,?,?,'PENDING_OUTBOX',?,?)",
                    id, request.title(), request.source(), request.sourceUri(), version, timestamp, timestamp);
        } else {
            db.update("update documents set title=?,source=?,source_uri=?,current_version=?,status='PENDING_OUTBOX',updated_at=? where id=?",
                    request.title(), request.source(), request.sourceUri(), version, timestamp, id);
        }
        JsonNode metadata = json.valueToTree(request.metadata() == null ? Map.of() : request.metadata());
        db.update("insert into document_versions(id,document_id,version,sha256,mime_type,language_hint,object_storage_key,size_bytes,metadata,created_at) "
                        + "values (?,?,?,?,?,?,?,?,cast(? as jsonb),?)",
                UUID.randomUUID(), id, version, sha, request.mimeType(), request.languageHint(),
                objectKey, bytes.length, serialize(metadata), timestamp);
        return jobAndEvent(id, version, "UPSERT", request.title(), request.source(), request.sourceUri(),
                request.mimeType(), request.languageHint(), objectKey, sha, metadata, now);
    }

    private JsonNode jobAndEvent(UUID id, int version, String operation, String title, String source,
                                 String sourceUri, String mimeType, String language, String objectKey,
                                 String sha, JsonNode metadata, Instant now) {
        UUID job = UUID.randomUUID();
        UUID event = UUID.randomUUID();
        var timestamp = java.sql.Timestamp.from(now);
        db.update("insert into ingestion_jobs(id,document_id,document_version,job_type,state,created_at,updated_at) "
                        + "values (?,?,?,?,'PENDING_OUTBOX',?,?)", job, id, version, operation, timestamp, timestamp);
        db.update("insert into job_history(job_id,to_state,reason,occurred_at) values (?,'PENDING_OUTBOX','accepted',?)",
                job, timestamp);
        ObjectNode payload = json.createObjectNode();
        payload.put("operation", operation);
        payload.put("title", title);
        payload.put("source", source);
        payload.put("sourceUri", sourceUri);
        payload.put("mimeType", mimeType);
        payload.put("languageHint", language);
        payload.put("objectStorageKey", objectKey);
        payload.set("metadata", metadata);
        payload.put("requestedAt", now.toString());
        ObjectNode envelope = json.createObjectNode();
        envelope.put("schemaVersion", "1.0");
        envelope.put("eventId", event.toString());
        envelope.put("eventType", "DocumentIngestionRequested");
        envelope.put("occurredAt", now.toString());
        envelope.put("producer", "platform-api");
        envelope.put("correlationId", MDC.get("correlationId"));
        envelope.put("documentId", id.toString());
        envelope.put("documentVersion", version);
        envelope.put("contentHash", sha);
        envelope.put("jobId", job.toString());
        envelope.set("payload", payload);
        db.update("insert into outbox_events(id,event_type,aggregate_id,partition_key,document_version,job_id,payload,created_at) "
                        + "values (?,'DocumentIngestionRequested',?,?,?,?,cast(? as jsonb),?)",
                event, id, id, version, job, serialize(envelope), timestamp);
        ObjectNode response = json.createObjectNode();
        response.put("documentId", id.toString());
        response.put("version", version);
        response.put("jobId", job.toString());
        response.put("status", "PENDING_OUTBOX");
        response.put("statusUrl", "/api/v1/documents/" + id + "/status");
        log.atInfo().addKeyValue("documentId", id).addKeyValue("jobId", job)
                .addKeyValue("documentVersion", version).log("Ingestion transaction prepared");
        return response;
    }

    private JsonNode lookup(String principal, String key, String method, String path, String hash) {
        if (key == null || key.isBlank() || key.length() > 128 || !key.matches("[\\x21-\\x7e]+")) {
            throw bad("Idempotency-Key must contain 1-128 visible ASCII characters");
        }
        db.queryForObject("select pg_advisory_xact_lock(hashtextextended(?,0))", Object.class,
                principal + "\u001f" + method + "\u001f" + path + "\u001f" + key);
        var rows = db.query("select request_hash,response_body from idempotency_requests "
                        + "where principal=? and idempotency_key=? and method=? and request_path=?",
                (rs, n) -> Map.entry(rs.getString(1), rs.getString(2)), principal, key, method, path);
        if (rows.isEmpty()) return null;
        if (!rows.getFirst().getKey().equals(hash)) {
            throw new ApiException(HttpStatus.CONFLICT, "IDEMPOTENCY_CONFLICT", "Idempotency key was used for a different request", false);
        }
        return parse(rows.getFirst().getValue());
    }

    private void remember(String principal, String key, String method, String path, String hash, JsonNode response) {
        db.update("insert into idempotency_requests(principal,idempotency_key,method,request_path,request_hash,response_body,created_at) "
                        + "values (?,?,?,?,?,cast(? as jsonb),now())",
                principal, key, method, path, hash, serialize(response));
    }

    private Map<String, Object> lockDocument(UUID id) {
        try {
            Map<String, Object> row = db.queryForMap("select * from documents where id=? for update", id);
            if (row.get("deleted_at") != null) throw missing();
            return row;
        } catch (EmptyResultDataAccessException e) {
            throw missing();
        }
    }

    private void checkVersion(Map<String, Object> row, String ifMatch) {
        if (ifMatch != null && !ifMatch.equals("\"" + row.get("current_version") + "\"")) {
            throw new ApiException(HttpStatus.PRECONDITION_FAILED, "VERSION_MISMATCH", "ETag does not match the current version", false);
        }
    }

    private byte[] content(DocumentRequest request, byte[] upload) {
        if (request.url() != null) throw bad("URL ingestion is not enabled");
        if (!TYPES.contains(request.mimeType())) throw bad("Unsupported mimeType");
        if (request.metadata() != null
                && serialize(request.metadata()).getBytes(StandardCharsets.UTF_8).length > 64 * 1024) {
            throw bad("Metadata exceeds 64 KiB");
        }
        if ((request.content() == null) == (upload == null)) throw bad("Provide exactly one content or file");
        byte[] bytes = upload == null ? request.content().getBytes(StandardCharsets.UTF_8) : upload;
        if (bytes.length == 0 || bytes.length > MAX_BYTES) throw bad("Document must be between 1 byte and 25 MiB");
        if (request.mimeType().equals("application/pdf") && (bytes.length < 5
                || !new String(bytes, 0, 5, StandardCharsets.US_ASCII).equals("%PDF-"))) {
            throw bad("Invalid PDF signature");
        }
        if (request.mimeType().equals("application/json")) {
            try (var parser = json.getFactory().createParser(bytes)) {
                if (json.readTree(parser) == null || parser.nextToken() != null) throw bad("Invalid JSON document");
            } catch (java.io.IOException e) {
                throw bad("Invalid JSON document");
            }
        }
        return bytes;
    }

    private String fingerprint(DocumentRequest request, byte[] bytes, String condition) {
        return sha256((serialize(request) + ":" + sha256(bytes) + ":" + condition).getBytes(StandardCharsets.UTF_8));
    }

    static String sha256(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is unavailable", e);
        }
    }

    private String serialize(Object value) {
        try { return json.writeValueAsString(value); }
        catch (JsonProcessingException e) { throw new IllegalStateException("JSON serialization failed", e); }
    }

    private JsonNode parse(String value) {
        try { return json.readTree(value); }
        catch (JsonProcessingException e) { throw new IllegalStateException("Stored JSON is invalid", e); }
    }

    private static ApiException bad(String message) {
        return new ApiException(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", message, false);
    }
    private static ApiException missing() {
        return new ApiException(HttpStatus.NOT_FOUND, "DOCUMENT_NOT_FOUND", "Document was not found", false);
    }
}
