package com.retrieval.indexing;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.micrometer.core.instrument.Metrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.support.Acknowledgment;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import java.util.List;

class DocumentProcessorTest {
    private static final String ID = "04cbb31f-f386-41a3-82b5-31d114480ae5";
    private static final String HASH = "a".repeat(64);
    private static final String KEY = "processed/" + ID + "/2/24cbb31f-f386-41a3-82b5-31d114480ae5.json";
    private final ObjectMapper mapper = new ObjectMapper();
    private final ArtifactStore store = mock(ArtifactStore.class);
    private final OpenSearchIndex index = mock(OpenSearchIndex.class);
    private final IndexCompletionPublisher completionPublisher = mock(IndexCompletionPublisher.class);
    private final Acknowledgment acknowledgment = mock(Acknowledgment.class);
    private final IndexerProperties p = new IndexerProperties("topic", "dlt", 1, 3,
            "http://localhost:9200", "", "", "documents-indexer-v2", "documents-read",
            "documents-write", "http://localhost:9000", "us-east-1", "docs", "a", "b", 10000, 5, 100, 384);
    private final DocumentProcessor processor = new DocumentProcessor(mapper, store, index, completionPublisher, p);
    private ObjectNode event;
    private ObjectNode artifact;
    private void consume(String value, String key) throws Exception {
        processor.consume(List.of(new ConsumerRecord<>("topic", 0, 0, key, value)), acknowledgment);
    }

    @BeforeEach
    void setUp() throws Exception {
        event = (ObjectNode) mapper.readTree("""
                {"schemaVersion":"1.0","eventType":"DocumentProcessingCompleted",
                 "documentId":"%s","documentVersion":2,"contentHash":"%s",
                "payload":{"operation":"UPSERT","artifactKey":"%s","chunkCount":2,"chunkIds":["a","b"],
                  "embeddingModel":"test/model","embeddingModelRevision":"%s","embeddingDimension":384}}
                """.formatted(ID, HASH, KEY, "a".repeat(40)));
        artifact = (ObjectNode) mapper.readTree("""
                {"documentId":"%s","documentVersion":2,"contentHash":"%s",
                 "title":"Title","source":"upload","sourceUri":null,"mimeType":"text/plain",
                 "metadata":{"a":"b"},"language":"en",
                 "chunks":[{"chunkId":"a","chunkIndex":0,"content":"first"},
                           {"chunkId":"b","chunkIndex":1,"content":"second"}]}
                """.formatted(ID, HASH));
        artifact.put("embeddingModel", "test/model");
        artifact.put("embeddingModelRevision", "a".repeat(40));
        artifact.put("embeddingDimension", 384);
        for (var chunk : artifact.path("chunks")) {
            unitVector((ObjectNode) chunk);
        }
        when(store.get(KEY)).thenAnswer(invocation -> mapper.writeValueAsBytes(artifact));
    }

    @Test
    void writesAtomicDocumentAndReplaysDeterministically() throws Exception {
        consume(event.toString(), ID);
        consume(event.toString(), ID);
        @SuppressWarnings("unchecked") ArgumentCaptor<List<OpenSearchIndex.Document>> documents = ArgumentCaptor.forClass(List.class);
        verify(index, times(2)).writeBatch(documents.capture());
        assertThat(documents.getAllValues().get(0)).isEqualTo(documents.getAllValues().get(1));
        ObjectNode doc = documents.getValue().get(0).body();
        assertThat(doc.path("content").asText()).isEqualTo("first\nsecond");
        assertThat(doc.path("chunks")).hasSize(2);
        assertThat(doc.path("chunks").get(0).path("embedding")).hasSize(384);
        assertThat(doc.path("embeddingModelRevision").asText()).isEqualTo("a".repeat(40));
        assertThat(doc.path("embeddingDimension").asInt()).isEqualTo(384);
        assertThat(doc.path("deleted").asBoolean()).isFalse();
        verify(acknowledgment, times(2)).acknowledge();
    }

    @Test
    void deletionCreatesVersionedTombstoneWithoutReadingArtifact() throws Exception {
        ((ObjectNode) event.path("payload")).put("operation", "DELETE");
        consume(event.toString(), ID);
        @SuppressWarnings("unchecked") ArgumentCaptor<List<OpenSearchIndex.Document>> documents = ArgumentCaptor.forClass(List.class);
        verify(index).writeBatch(documents.capture());
        ObjectNode document = documents.getValue().get(0).body();
        assertThat(document.path("deleted").asBoolean()).isTrue();
        assertThat(document.has("content")).isFalse();
        assertThat(document.path("chunks")).isEmpty();
        verifyNoInteractions(store);
        verify(acknowledgment).acknowledge();
    }

    @Test
    void publishesIndexCompletionAfterIndexingAndBeforeAcknowledging() throws Exception {
        event.put("eventId", "bfcbb31f-f386-41a3-82b5-31d114480ae5");
        event.put("jobId", "cfcbb31f-f386-41a3-82b5-31d114480ae5");
        event.put("jobAttempt", 2);
        var registry = new SimpleMeterRegistry();
        Metrics.addRegistry(registry);
        try {
            double before = registry.counter("retrieval.index.completions").count();
            org.mockito.InOrder order = inOrder(index, completionPublisher, acknowledgment);
            consume(event.toString(), ID);
            order.verify(index).writeBatch(anyList());
            order.verify(completionPublisher).publish(any(JsonNode.class), any(OpenSearchIndex.Document.class));
            order.verify(acknowledgment).acknowledge();
            assertThat(registry.counter("retrieval.index.completions").count()).isEqualTo(before + 1);
        } finally {
            Metrics.removeRegistry(registry);
            registry.close();
        }
    }

    @Test
    void rejectsWrongKeyArtifactIdentityAndInconsistentChunks() throws Exception {
        assertThatThrownBy(() -> consume(event.toString(), "wrong")).hasRootCauseInstanceOf(IllegalArgumentException.class);
        artifact.put("documentVersion", 1);
        assertThatThrownBy(() -> consume(event.toString(), ID)).hasRootCauseInstanceOf(IllegalArgumentException.class);
        artifact.put("documentVersion", 2);
        ((ObjectNode) artifact.path("chunks").get(1)).put("chunkId", "a");
        assertThatThrownBy(() -> consume(event.toString(), ID)).hasRootCauseInstanceOf(IllegalArgumentException.class);
        ((ObjectNode) artifact.path("chunks").get(1)).put("chunkId", "b");
        ((ObjectNode) artifact.path("chunks").get(1)).putArray("embedding").add(1.0);
        assertThatThrownBy(() -> consume(event.toString(), ID)).hasRootCauseInstanceOf(IllegalArgumentException.class);
        verifyNoInteractions(index);
        verifyNoInteractions(acknowledgment);
    }

    @Test
    void rejectsBadHashAndOversizedContentAndPropagatesDependencyErrors() throws Exception {
        event.put("contentHash", "bad");
        assertThatThrownBy(() -> consume(event.toString(), ID)).hasRootCauseInstanceOf(IllegalArgumentException.class);
        event.put("contentHash", HASH);
        ((ObjectNode) artifact.path("chunks").get(0)).put("content", "x".repeat(101));
        assertThatThrownBy(() -> consume(event.toString(), ID)).hasRootCauseInstanceOf(IllegalArgumentException.class);
        when(store.get(KEY)).thenThrow(new IllegalStateException("S3 unavailable"));
        assertThatThrownBy(() -> consume(event.toString(), ID)).hasRootCauseMessage("S3 unavailable");
        verifyNoInteractions(index);
        verifyNoInteractions(acknowledgment);
    }

    @Test
    void rejectsUntrustedArtifactKeysBeforeReadingStorage() throws Exception {
        for (String invalid : List.of("other/key", "processed/" + ID + "/2/../secret",
                "processed/" + ID + "/3/24cbb31f-f386-41a3-82b5-31d114480ae5.json",
                "processed/other/2/24cbb31f-f386-41a3-82b5-31d114480ae5.json")) {
            ((ObjectNode) event.path("payload")).put("artifactKey", invalid);
            assertThatThrownBy(() -> consume(event.toString(), ID)).hasRootCauseInstanceOf(IllegalArgumentException.class);
        }
        verifyNoInteractions(store, index, acknowledgment);
    }

    @Test
    void processesMultipleRecordsAsOneBatchAndDoesNotAcknowledgeFailure() throws Exception {
        var records = List.of(new ConsumerRecord<>("topic", 0, 0, ID, event.toString()),
                new ConsumerRecord<>("topic", 0, 1, ID, event.toString()));
        doThrow(new IllegalStateException("partial bulk failure")).when(index).writeBatch(anyList());
        assertThatThrownBy(() -> processor.consume(records, acknowledgment)).hasMessageContaining("partial");
        @SuppressWarnings("unchecked") ArgumentCaptor<List<OpenSearchIndex.Document>> captured = ArgumentCaptor.forClass(List.class);
        verify(index).writeBatch(captured.capture());
        assertThat(captured.getValue()).hasSize(2);
        verifyNoInteractions(acknowledgment);
        verifyNoInteractions(completionPublisher);
    }

    @Test
    void publishesOnlyConfirmedPrefixWhenBulkItemFails() throws Exception {
        event.put("eventId", "bfcbb31f-f386-41a3-82b5-31d114480ae5");
        event.put("jobId", "cfcbb31f-f386-41a3-82b5-31d114480ae5");
        event.put("jobAttempt", 2);
        var records = List.of(new ConsumerRecord<>("topic", 0, 0, ID, event.toString()),
                new ConsumerRecord<>("topic", 0, 1, ID, event.toString()));
        doThrow(new OpenSearchIndex.BulkItemException(1, 500)).when(index).writeBatch(anyList());

        assertThatThrownBy(() -> processor.consume(records, acknowledgment))
                .isInstanceOf(org.springframework.kafka.listener.BatchListenerFailedException.class);

        verify(completionPublisher, times(1)).publish(any(JsonNode.class), any(OpenSearchIndex.Document.class));
        verifyNoInteractions(acknowledgment);
    }

    @Test
    void completionPublicationFailureIdentifiesFailedRecordInBatch() throws Exception {
        var records = List.of(new ConsumerRecord<>("topic", 0, 0, ID, event.toString()),
                new ConsumerRecord<>("topic", 0, 1, ID, event.toString()),
                new ConsumerRecord<>("topic", 0, 2, ID, event.toString()));
        doNothing().doThrow(new IllegalStateException("completion broker unavailable"))
                .when(completionPublisher).publish(any(JsonNode.class), any(OpenSearchIndex.Document.class));

        assertThatThrownBy(() -> processor.consume(records, acknowledgment))
                .isInstanceOfSatisfying(
                        org.springframework.kafka.listener.BatchListenerFailedException.class,
                        failure -> assertThat(failure.getIndex()).isEqualTo(1))
                .hasRootCauseMessage("completion broker unavailable");
        verify(completionPublisher, times(2)).publish(any(JsonNode.class), any(OpenSearchIndex.Document.class));
        verifyNoInteractions(acknowledgment);
    }

    @Test
    void writesValidPrefixBeforeReportingPreparationFailure() throws Exception {
        var records = List.of(new ConsumerRecord<>("topic", 0, 0, ID, event.toString()),
                new ConsumerRecord<>("topic", 0, 1, ID, "invalid-json"));
        assertThatThrownBy(() -> processor.consume(records, acknowledgment))
                .isInstanceOf(org.springframework.kafka.listener.BatchListenerFailedException.class);
        @SuppressWarnings("unchecked") ArgumentCaptor<List<OpenSearchIndex.Document>> captured = ArgumentCaptor.forClass(List.class);
        verify(index).writeBatch(captured.capture());
        assertThat(captured.getValue()).hasSize(1);
        verifyNoInteractions(acknowledgment);
    }

    private static void unitVector(ObjectNode chunk) {
        var vector = chunk.putArray("embedding");
        vector.add(1.0);
        for (int i = 1; i < 384; i++) vector.add(0.0);
    }
}
