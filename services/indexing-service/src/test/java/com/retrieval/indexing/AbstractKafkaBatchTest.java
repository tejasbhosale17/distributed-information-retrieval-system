package com.retrieval.indexing;

import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

@SpringBootTest(properties = {
        "indexer.topic=indexer-batch-input", "indexer.dead-letter-topic=indexer-batch-dlt",
        "indexer.retry-attempts=3", "indexer.retry-interval-ms=100",
        "spring.kafka.listener.auto-startup=false",
        "spring.kafka.consumer.group-id=indexer-batch-group",
        "spring.kafka.consumer.max-poll-records=10",
        "indexer.s3-access-key=test", "indexer.s3-secret-key=test"
})
abstract class AbstractKafkaBatchTest {
    @MockitoBean OpenSearchIndex index;
    @MockitoBean ArtifactStore artifacts;
    @Autowired KafkaTemplate<Object, Object> kafka;
    @Autowired KafkaListenerEndpointRegistry registry;
    @Value("${spring.kafka.bootstrap-servers}") String bootstrap;

    @Test
    void isolatesFailedItemWithoutDeadLetteringSuccessfulRecords() throws Exception {
        String topic = "indexer-batch-input";
        String id = "04cbb31f-f386-41a3-82b5-31d114480ae5";
        String event = """
                {"schemaVersion":"1.0","eventType":"DocumentProcessingCompleted",
                 "documentId":"%s","documentVersion":%d,"contentHash":"%s",
                 "payload":{"operation":"DELETE"}}
                """;
        try (AdminClient admin = AdminClient.create(Map.of("bootstrap.servers", bootstrap))) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1),
                    new NewTopic("indexer-batch-dlt", 1, (short) 1))).all().get(15, TimeUnit.SECONDS);
            kafka.send(topic, id, event.formatted(id, 1, "a".repeat(64))).get(15, TimeUnit.SECONDS);
            kafka.send(topic, id, event.formatted(id, 2, "a".repeat(64))).get(15, TimeUnit.SECONDS);
            kafka.send(topic, id, event.formatted(id, 3, "a".repeat(64))).get(15, TimeUnit.SECONDS);
            doAnswer(invocation -> {
                List<OpenSearchIndex.Document> documents = invocation.getArgument(0);
                for (int i = 0; i < documents.size(); i++) {
                    if (documents.get(i).version() == 2) throw new OpenSearchIndex.BulkItemException(i, 429);
                }
                return null;
            }).when(index).writeBatch(anyList());
            registry.start();
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
                var offsets = admin.listConsumerGroupOffsets("indexer-batch-group").partitionsToOffsetAndMetadata()
                        .get(5, TimeUnit.SECONDS);
                assertThat(offsets.get(new TopicPartition(topic, 0))).isNotNull();
                assertThat(offsets.get(new TopicPartition(topic, 0)).offset()).isEqualTo(3);
            });
            var props = new java.util.Properties();
            props.put("bootstrap.servers", bootstrap);
            props.put("group.id", java.util.UUID.randomUUID().toString());
            props.put("auto.offset.reset", "earliest");
            try (var consumer = new org.apache.kafka.clients.consumer.KafkaConsumer<String, String>(props,
                    new org.apache.kafka.common.serialization.StringDeserializer(),
                    new org.apache.kafka.common.serialization.StringDeserializer())) {
                consumer.subscribe(List.of("indexer-batch-dlt"));
                await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
                    var records = consumer.poll(Duration.ofMillis(500));
                    assertThat(records).hasSize(1);
                    assertThat(records.iterator().next().value()).contains("\"documentVersion\":2");
                });
            }
            @SuppressWarnings("unchecked") var capture = org.mockito.ArgumentCaptor.forClass(List.class);
            verify(index, atLeast(2)).writeBatch(capture.capture());
            assertThat(capture.getAllValues()).anySatisfy(batch -> assertThat(batch).hasSize(3));
        }
    }
}
