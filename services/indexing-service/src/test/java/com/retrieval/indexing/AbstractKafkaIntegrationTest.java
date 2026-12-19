package com.retrieval.indexing;

import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

@SpringBootTest(properties = {
        "indexer.topic=indexer-integration-input",
        "indexer.dead-letter-topic=indexer-integration-dlt",
        "indexer.retry-attempts=3",
        "indexer.retry-interval-ms=100",
        "spring.kafka.consumer.group-id=indexer-integration-group",
        "indexer.s3-access-key=test",
        "indexer.s3-secret-key=test"
})
abstract class AbstractKafkaIntegrationTest {
    private static final String TOPIC = "indexer-integration-input";
    private static final String DLT = "indexer-integration-dlt";
    private static final String GROUP = "indexer-integration-group";
    private static final String ID = "04cbb31f-f386-41a3-82b5-31d114480ae5";
    private static final String HASH = "a".repeat(64);
    @MockitoBean OpenSearchIndex index;
    @MockitoBean ArtifactStore artifacts;
    @Autowired KafkaTemplate<Object, Object> kafka;
    @Autowired ObjectMapper mapper;
    @org.springframework.beans.factory.annotation.Value("${spring.kafka.bootstrap-servers}")
    String bootstrap;

    @BeforeEach
    void createTopics() throws Exception {
        try (AdminClient admin = AdminClient.create(Map.of("bootstrap.servers", bootstrap))) {
            for (String topic : List.of(TOPIC, DLT)) {
                try {
                    admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(15, TimeUnit.SECONDS);
                } catch (java.util.concurrent.ExecutionException e) {
                    if (!(e.getCause() instanceof org.apache.kafka.common.errors.TopicExistsException)) throw e;
                }
            }
        }
    }

    @Test
    void consumesRetriesAndCommitsOnlyAfterDeadLetterPublish() throws Exception {
        var envelope = mapper.createObjectNode()
                .put("schemaVersion", "1.0").put("eventType", "DocumentProcessingCompleted")
                .put("documentId", ID).put("documentVersion", 1).put("contentHash", HASH);
        envelope.putObject("payload").put("operation", "DELETE");
        doThrow(new IllegalStateException("dependency unavailable")).doNothing()
                .doThrow(new IllegalStateException("dependency unavailable"))
                .doThrow(new IllegalStateException("dependency unavailable"))
                .doThrow(new IllegalStateException("dependency unavailable"))
                .when(index).writeBatch(anyList());

        var first = kafka.send(TOPIC, ID, envelope.toString()).get(15, TimeUnit.SECONDS);
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> verify(index, times(2)).writeBatch(anyList()));
        awaitOffset(first.getRecordMetadata().offset() + 1);
        envelope.put("documentVersion", 2);
        var second = kafka.send(TOPIC, ID, envelope.toString()).get(15, TimeUnit.SECONDS);
        try (var consumer = consumer()) {
            consumer.subscribe(List.of(DLT));
            await().atMost(Duration.ofSeconds(40)).untilAsserted(() -> {
                var records = consumer.poll(Duration.ofMillis(500));
                assertThat(records).hasSize(1);
                assertThat(records.iterator().next().value()).isEqualTo(envelope.toString());
                assertThat(records.iterator().next().key()).isEqualTo(ID);
                assertThat(records.iterator().next().headers().lastHeader(
                        org.springframework.kafka.support.KafkaHeaders.DLT_EXCEPTION_STACKTRACE)).isNull();
                assertThat(records.iterator().next().headers().lastHeader(
                        org.springframework.kafka.support.KafkaHeaders.DLT_EXCEPTION_MESSAGE)).isNull();
            });
        }
        verify(index, times(5)).writeBatch(anyList());
        awaitOffset(second.getRecordMetadata().offset() + 1);
    }

    private void awaitOffset(long expected) {
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            try (AdminClient admin = AdminClient.create(Map.of("bootstrap.servers", bootstrap))) {
                var offsets = admin.listConsumerGroupOffsets(GROUP).partitionsToOffsetAndMetadata()
                        .get(5, TimeUnit.SECONDS);
                assertThat(offsets.get(new TopicPartition(TOPIC, 0))).isNotNull();
                assertThat(offsets.get(new TopicPartition(TOPIC, 0)).offset()).isEqualTo(expected);
            }
        });
    }

    private KafkaConsumer<String, String> consumer() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, UUID.randomUUID().toString());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        return new KafkaConsumer<>(props, new StringDeserializer(), new StringDeserializer());
    }
}
