package com.retrieval.indexing;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.micrometer.core.instrument.Metrics;
import java.util.HashSet;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.regex.Pattern;
import org.springframework.kafka.annotation.KafkaListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.listener.BatchListenerFailedException;
import org.springframework.stereotype.Component;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

@Component
class DocumentProcessor {
    private static final Logger log = LoggerFactory.getLogger(DocumentProcessor.class);
    private static final Pattern SHA = Pattern.compile("[0-9a-f]{64}");
    private static final Pattern MODEL_REVISION = Pattern.compile("[0-9a-f]{40}");
    private final ObjectMapper mapper;
    private final ArtifactStore artifacts;
    private final OpenSearchIndex index;
    private final IndexCompletionPublisher completionPublisher;
    private final IndexerProperties properties;

    DocumentProcessor(ObjectMapper mapper, ArtifactStore artifacts, OpenSearchIndex index,
            IndexCompletionPublisher completionPublisher, IndexerProperties properties) {
        this.mapper = mapper;
        this.artifacts = artifacts;
        this.index = index;
        this.completionPublisher = completionPublisher;
        this.properties = properties;
    }

    @KafkaListener(topics = "${indexer.topic}")
    void consume(List<ConsumerRecord<String, String>> records, Acknowledgment acknowledgment) throws Exception {
        var documents = new ArrayList<PreparedDocument>(records.size());
        for (int i = 0; i < records.size(); i++) {
            var record = records.get(i);
            try {
                JsonNode event = mapper.readTree(record.value());
                documents.add(new PreparedDocument(event, prepare(record.value(), record.key())));
            } catch (Exception failure) {
                writePrepared(documents);
                throw new BatchListenerFailedException("Failed to prepare document", failure, i);
            }
        }
        writePrepared(documents);
        acknowledgment.acknowledge();
    }

    private void writePrepared(List<PreparedDocument> prepared) throws Exception {
        if (prepared.isEmpty()) return;
        var documents = prepared.stream().map(PreparedDocument::document).toList();
        int indexed = documents.size();
        try {
            index.writeBatch(documents);
        } catch (OpenSearchIndex.BulkItemException failure) {
            indexed = failure.index();
            publishCompletions(prepared, indexed);
            throw new BatchListenerFailedException("Bulk item failed", failure, failure.index());
        }
        publishCompletions(prepared, indexed);
    }

    private void publishCompletions(List<PreparedDocument> prepared, int count) throws Exception {
        for (int i = 0; i < count; i++) {
            PreparedDocument item = prepared.get(i);
            String correlation = item.event().path("correlationId").asText("");
            String job = item.event().path("jobId").asText("");
            if (correlation.matches("[A-Za-z0-9._-]{1,128}")) MDC.put("correlationId", correlation);
            try {
                completionPublisher.publish(item.event(), item.document());
                Metrics.counter("retrieval.index.completions").increment();
                log.atInfo().addKeyValue("documentId", item.document().id())
                        .addKeyValue("documentVersion", item.document().version())
                        .addKeyValue("jobId", job.matches("[A-Za-z0-9._-]{1,128}") ? job : "")
                        .log("Document indexing completion published");
            } catch (Exception failure) {
                if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
                throw new BatchListenerFailedException("Index completion publication failed", failure, i);
            } finally {
                MDC.remove("correlationId");
            }
        }
    }

    private record PreparedDocument(JsonNode event, OpenSearchIndex.Document document) {}

    OpenSearchIndex.Document prepare(String value, String key) throws Exception {
        JsonNode event = mapper.readTree(value);
        if (event == null || !event.isObject() || !"1.0".equals(text(event, "schemaVersion"))
                || !"DocumentProcessingCompleted".equals(text(event, "eventType"))) {
            throw new IllegalArgumentException("Invalid completed event");
        }
        String id = text(event, "documentId");
        if (!UUID.fromString(id).toString().equals(id) || !id.equals(key)) {
            throw new IllegalArgumentException("Invalid document ID or Kafka key");
        }
        JsonNode versionNode = event.get("documentVersion");
        if (versionNode == null || !versionNode.isIntegralNumber() || !versionNode.canConvertToLong()
                || versionNode.longValue() < 1) throw new IllegalArgumentException("Invalid document version");
        long version = versionNode.longValue();
        int attempt = event.path("jobAttempt").isIntegralNumber() && event.path("jobAttempt").canConvertToInt()
                ? event.path("jobAttempt").asInt() : 1;
        if (attempt < 1 || attempt > 20) throw new IllegalArgumentException("Invalid job attempt");
        String hash = text(event, "contentHash");
        if (!SHA.matcher(hash).matches()) throw new IllegalArgumentException("Invalid content hash");
        JsonNode payload = event.get("payload");
        if (payload == null || !payload.isObject()) throw new IllegalArgumentException("Missing payload");
        String operation = text(payload, "operation");
        ObjectNode document;
        if ("DELETE".equals(operation)) {
            document = mapper.createObjectNode();
            document.put("documentId", id);
            document.put("documentVersion", version);
            document.put("contentHash", hash);
            document.put("deleted", true);
            document.put("jobAttempt", attempt);
            document.set("chunks", mapper.createArrayNode());
        } else if ("UPSERT".equals(operation)) {
            String embeddingModel = text(payload, "embeddingModel");
            String embeddingModelRevision = text(payload, "embeddingModelRevision");
            int embeddingDimension = positiveInt(payload, "embeddingDimension");
            if (!MODEL_REVISION.matcher(embeddingModelRevision).matches()
                    || embeddingDimension != properties.embeddingDimension()) {
                throw new IllegalArgumentException("Invalid embedding model identity or dimension");
            }
            String artifactKey = text(payload, "artifactKey");
            String prefix = "processed/" + id + "/" + version + "/";
            if (!artifactKey.startsWith(prefix)
                    || !artifactKey.substring(prefix.length()).matches("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\\.json")) {
                throw new IllegalArgumentException("Invalid processed artifact key");
            }
            document = prepareArtifact(
                    mapper.readTree(artifacts.get(artifactKey)),
                    id, version, hash, payload, embeddingModel, embeddingModelRevision, embeddingDimension);
        } else {
            throw new IllegalArgumentException("Unsupported operation");
        }
        document.put("jobAttempt", attempt);
        return new OpenSearchIndex.Document(id, version, attempt, document);
    }

    ObjectNode prepareArtifact(
            JsonNode artifact, String id, long version, String hash, JsonNode payload,
            String embeddingModel, String embeddingModelRevision, int embeddingDimension) {
        if (artifact == null || !artifact.isObject() || !id.equals(text(artifact, "documentId"))
                || !hash.equals(text(artifact, "contentHash"))
                || !artifact.path("documentVersion").isIntegralNumber()
                || !artifact.path("documentVersion").canConvertToLong()
                || artifact.path("documentVersion").longValue() != version) {
            throw new IllegalArgumentException("Artifact does not match event");
        }
        if (!embeddingModel.equals(text(artifact, "embeddingModel"))
                || !embeddingModelRevision.equals(text(artifact, "embeddingModelRevision"))
                || positiveInt(artifact, "embeddingDimension") != embeddingDimension) {
            throw new IllegalArgumentException("Artifact embedding identity does not match event");
        }
        for (String field : new String[] {"title", "source", "mimeType", "language"}) text(artifact, field);
        JsonNode sourceUri = artifact.get("sourceUri");
        if (sourceUri == null || !(sourceUri.isNull() || sourceUri.isTextual()))
            throw new IllegalArgumentException("Invalid sourceUri");
        if (!artifact.path("metadata").isObject()) throw new IllegalArgumentException("Invalid metadata");
        JsonNode chunks = artifact.get("chunks");
        if (chunks == null || !chunks.isArray() || chunks.size() > properties.maxChunks())
            throw new IllegalArgumentException("Invalid chunks");
        if (!payload.path("chunkCount").isIntegralNumber() || payload.path("chunkCount").asLong() != chunks.size()
                || !payload.path("chunkIds").isArray() || payload.path("chunkIds").size() != chunks.size())
            throw new IllegalArgumentException("Chunk count does not match event");
        ArrayNode cleaned = mapper.createArrayNode();
        StringBuilder content = new StringBuilder();
        var ids = new HashSet<String>();
        for (int i = 0; i < chunks.size(); i++) {
            JsonNode chunk = chunks.get(i);
            String chunkId = text(chunk, "chunkId");
            String chunkText = text(chunk, "content");
            JsonNode chunkIndex = chunk.get("chunkIndex");
            if (!ids.add(chunkId) || chunkIndex == null || !chunkIndex.isIntegralNumber()
                    || !chunkIndex.canConvertToInt() || chunkIndex.intValue() != i
                    || !chunkId.equals(payload.path("chunkIds").get(i).asText())) {
                throw new IllegalArgumentException("Invalid or inconsistent chunk");
            }
            if ((long) content.length() + chunkText.length() + (i == 0 ? 0 : 1) > properties.maxContentChars())
                throw new IllegalArgumentException("Content exceeds size limit");
            JsonNode vector = chunk.get("embedding");
            if (vector == null || !vector.isArray() || vector.size() != embeddingDimension)
                throw new IllegalArgumentException("Invalid chunk embedding dimension");
            double normSquared = 0.0;
            for (JsonNode value : vector) {
                if (!value.isNumber() || !Double.isFinite(value.doubleValue()))
                    throw new IllegalArgumentException("Invalid chunk embedding value");
                normSquared += value.doubleValue() * value.doubleValue();
            }
            if (!Double.isFinite(normSquared) || Math.abs(Math.sqrt(normSquared) - 1.0) > 1e-3)
                throw new IllegalArgumentException("Chunk embedding is not normalized");
            if (i != 0) content.append('\n');
            content.append(chunkText);
            ObjectNode cleanedChunk = cleaned.addObject();
            cleanedChunk.put("chunkId", chunkId);
            cleanedChunk.put("chunkIndex", i);
            cleanedChunk.put("content", chunkText);
            cleanedChunk.set("embedding", vector.deepCopy());
        }
        ObjectNode document = mapper.createObjectNode();
        for (String field : new String[] {"documentId", "documentVersion", "contentHash", "title", "source",
                "sourceUri", "mimeType", "metadata", "language"}) document.set(field, artifact.get(field));
        document.put("deleted", false);
        document.put("content", content.toString());
        document.set("chunks", cleaned);
        document.put("embeddingModel", embeddingModel);
        document.put("embeddingModelRevision", embeddingModelRevision);
        document.put("embeddingDimension", embeddingDimension);
        return document;
    }

    private static int positiveInt(JsonNode node, String key) {
        JsonNode value = node == null ? null : node.get(key);
        if (value == null || !value.isIntegralNumber() || !value.canConvertToInt()
                || value.intValue() < 1) {
            throw new IllegalArgumentException("Missing or invalid " + key);
        }
        return value.intValue();
    }

    private static String text(JsonNode node, String key) {
        JsonNode value = node == null ? null : node.get(key);
        if (value == null || !value.isTextual() || value.textValue().isBlank())
            throw new IllegalArgumentException("Missing or invalid " + key);
        return value.textValue();
    }
}
