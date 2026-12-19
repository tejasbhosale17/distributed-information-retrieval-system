package com.retrieval.indexing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

class IndexCompletionPublisherTest {
    private final ObjectMapper mapper = new ObjectMapper();

    @Test
    void publishesDeterministicControlEventWithJobFence() throws Exception {
        @SuppressWarnings("unchecked")
        KafkaTemplate<Object, Object> kafka = mock(KafkaTemplate.class);
        when(kafka.send(anyString(), any(), any()))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));
        var publisher = new IndexCompletionPublisher(kafka, mapper, "document.index.completed.v1",
                "documents-read", 1000);
        ObjectNode source = (ObjectNode) mapper.readTree("""
                {"eventId":"bfcbb31f-f386-41a3-82b5-31d114480ae5","jobId":"cfcbb31f-f386-41a3-82b5-31d114480ae5",
                 "jobAttempt":3,"contentHash":"abc","correlationId":"trace-1"}
                """);
        var body = mapper.createObjectNode();
        body.put("deleted", false);
        body.putArray("chunks").addObject();
        var document = new OpenSearchIndex.Document("04cbb31f-f386-41a3-82b5-31d114480ae5", 4, body);

        publisher.publish(source, document);

        var key = org.mockito.ArgumentCaptor.forClass(Object.class);
        var payload = org.mockito.ArgumentCaptor.forClass(Object.class);
        verify(kafka).send(eq("document.index.completed.v1"), key.capture(), payload.capture());
        assertThat(key.getValue()).isEqualTo(document.id());
        var event = mapper.readTree((String) payload.getValue());
        assertThat(event.path("eventType").asText()).isEqualTo("DocumentIndexCompleted");
        assertThat(event.path("jobId").asText()).isEqualTo("cfcbb31f-f386-41a3-82b5-31d114480ae5");
        assertThat(event.path("jobAttempt").asInt()).isEqualTo(3);
        assertThat(event.path("payload").path("indexAlias").asText()).isEqualTo("documents-read");
        assertThat(event.path("payload").path("chunksIndexed").asInt()).isEqualTo(1);
        assertThat(event.path("payload").path("deleted").asBoolean()).isFalse();
    }

    @Test
    void doesNotPublishCompletionForLegacyEventsWithoutJobIdentity() throws Exception {
        @SuppressWarnings("unchecked")
        KafkaTemplate<Object, Object> kafka = mock(KafkaTemplate.class);
        var publisher = new IndexCompletionPublisher(kafka, mapper, "document.index.completed.v1",
                "documents-read", 1000);

        publisher.publish(mapper.createObjectNode(), new OpenSearchIndex.Document(
                "04cbb31f-f386-41a3-82b5-31d114480ae5", 1, mapper.createObjectNode()));

        verifyNoInteractions(kafka);
    }
}
