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
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

@SpringBootTest(properties = {
        "indexer.topic=indexer-dlt-failure-input",
        "indexer.dead-letter-topic=indexer-dlt-failure-output",
        "indexer.retry-attempts=1", "indexer.retry-interval-ms=100",
        "spring.kafka.consumer.group-id=indexer-dlt-failure-group",
        "spring.kafka.producer.properties.max.block.ms=3000",
        "spring.kafka.producer.properties.delivery.timeout.ms=5000",
        "spring.kafka.producer.properties.request.timeout.ms=1000",
        "indexer.s3-access-key=test", "indexer.s3-secret-key=test"
})
abstract class AbstractKafkaDltFailureTest {
    private static final String TOPIC = "indexer-dlt-failure-input";
    private static final String DLT = "indexer-dlt-failure-output";
    private static final String GROUP = "indexer-dlt-failure-group";
    @MockitoBean OpenSearchIndex index;
    @MockitoBean ArtifactStore artifacts;
    @Autowired KafkaTemplate<Object, Object> kafka;
    @Value("${spring.kafka.bootstrap-servers}") String bootstrap;

    @Test
    void doesNotCommitWhenDltUnavailableAndRecoversAfterTopicCreated() throws Exception {
        try (AdminClient admin = AdminClient.create(Map.of("bootstrap.servers", bootstrap))) {
            admin.createTopics(List.of(new NewTopic(TOPIC, 1, (short) 1))).all().get(15, TimeUnit.SECONDS);
            String id = "04cbb31f-f386-41a3-82b5-31d114480ae5";
            String event = """
                    {"schemaVersion":"1.0","eventType":"DocumentProcessingCompleted",
                     "documentId":"%s","documentVersion":1,"contentHash":"%s",
                     "payload":{"operation":"DELETE"}}
                    """.formatted(id, "a".repeat(64));
            doThrow(new IllegalStateException("dependency unavailable")).when(index).writeBatch(anyList());
            kafka.send(TOPIC, id, event).get(15, TimeUnit.SECONDS);
            await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> verify(index, atLeastOnce()).writeBatch(anyList()));
            Thread.sleep(8000);
            var before = admin.listConsumerGroupOffsets(GROUP).partitionsToOffsetAndMetadata().get(10, TimeUnit.SECONDS);
            assertThat(before.get(new TopicPartition(TOPIC, 0))).isNull();
            admin.createTopics(List.of(new NewTopic(DLT, 1, (short) 1))).all().get(15, TimeUnit.SECONDS);
            await().atMost(Duration.ofSeconds(40)).untilAsserted(() -> {
                var offsets = admin.listConsumerGroupOffsets(GROUP).partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS);
                assertThat(offsets.get(new TopicPartition(TOPIC, 0))).isNotNull();
                assertThat(offsets.get(new TopicPartition(TOPIC, 0)).offset()).isEqualTo(1);
            });
        }
    }
}
