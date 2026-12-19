package com.retrieval.indexing;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
class IndexCompletionPublisher {
    private static final Logger log = LoggerFactory.getLogger(IndexCompletionPublisher.class);
    private final KafkaTemplate<Object, Object> kafka;
    private final ObjectMapper mapper;
    private final String topic;
    private final String readAlias;
    private final long timeoutMs;

    IndexCompletionPublisher(
            KafkaTemplate<Object, Object> kafka,
            ObjectMapper mapper,
            @Value("${indexer.completion-topic:document.index.completed.v1}") String topic,
            @Value("${indexer.read-alias:documents-read}") String readAlias,
            @Value("${indexer.completion-publish-timeout-ms:10000}") long timeoutMs) {
        this.kafka = kafka;
        this.mapper = mapper;
        this.topic = topic;
        this.readAlias = readAlias;
        this.timeoutMs = timeoutMs;
        if (timeoutMs < 1) throw new IllegalArgumentException("Completion publish timeout must be positive");
    }

    void publish(JsonNode sourceEvent, OpenSearchIndex.Document document) throws Exception {
        JsonNode sourceEventId = sourceEvent.get("eventId");
        JsonNode sourceJobId = sourceEvent.get("jobId");
        JsonNode sourceAttempt = sourceEvent.get("jobAttempt");
        if (sourceEventId == null || !sourceEventId.isTextual()
                || sourceJobId == null || !sourceJobId.isTextual()
                || sourceAttempt == null || !sourceAttempt.isIntegralNumber()
                || !sourceAttempt.canConvertToInt()
                || sourceAttempt.intValue() < 1) {
            log.atWarn().addKeyValue("documentId", document.id()).addKeyValue("documentVersion", document.version())
                    .log("Indexed legacy event without job identity; no control completion was published");
            return;
        }

        UUID sourceId = UUID.fromString(sourceEventId.textValue());
        UUID jobId = UUID.fromString(sourceJobId.textValue());
        UUID completionId = UUID.nameUUIDFromBytes(
                (sourceId + ":DocumentIndexCompleted").getBytes(StandardCharsets.UTF_8));
        var completion = mapper.createObjectNode();
        completion.put("schemaVersion", "1.0");
        completion.put("eventId", completionId.toString());
        completion.put("eventType", "DocumentIndexCompleted");
        String completedAt = Instant.now().toString();
        completion.put("occurredAt", completedAt);
        completion.put("producer", "indexing-service");
        completion.put("correlationId", sourceEvent.path("correlationId").asText(sourceId.toString()));
        completion.put("documentId", document.id());
        completion.put("documentVersion", document.version());
        completion.put("contentHash", sourceEvent.path("contentHash").asText(""));
        completion.put("jobId", jobId.toString());
        completion.put("jobAttempt", sourceAttempt.intValue());
        var payload = completion.putObject("payload");
        payload.put("indexAlias", readAlias);
        payload.put("chunksIndexed", document.body().path("chunks").size());
        payload.put("deleted", document.body().path("deleted").asBoolean(false));
        payload.put("completedAt", completedAt);

        kafka.send(topic, document.id(), mapper.writeValueAsString(completion))
                .get(timeoutMs, TimeUnit.MILLISECONDS);
    }
}
