package com.retrieval.indexing;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.support.SendResult;

class KafkaConfigurationTest {
    @Test
    @SuppressWarnings({"unchecked", "rawtypes"})
    void countsFallbackBatchRetries() {
        var registry = new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
        io.micrometer.core.instrument.Metrics.addRegistry(registry);
        try {
            KafkaTemplate<Object, Object> template = mock(KafkaTemplate.class);
            Consumer consumer = mock(Consumer.class);
            MessageListenerContainer container = mock(MessageListenerContainer.class);
            when(container.isRunning()).thenReturn(true);
            when(consumer.assignment()).thenReturn(java.util.Set.of(new TopicPartition("topic", 0)));
            when(consumer.poll(any(java.time.Duration.class))).thenReturn(ConsumerRecords.empty());
            var properties = new IndexerProperties("topic", "dlt", 1, 3, "http://localhost:9200",
                    "", "", "idx", "read", "write", "http://localhost:9000", "us-east-1",
                    "docs", "a", "b", 10000, 5, 100, 384);
            var handler = new KafkaConfiguration().indexingErrorHandler(template, properties);
            var record = new ConsumerRecord<>("topic", 0, 0, "key", "value");
            var records = new ConsumerRecords<>(java.util.Map.of(
                    new TopicPartition("topic", 0), java.util.List.of(record)));
            Runnable retry = mock(Runnable.class);
            handler.handleBatch(new IllegalStateException("index failed"), records, consumer, container, retry);
            verify(retry).run();
            assertThat(registry.counter("retrieval.index.retries").count()).isEqualTo(1);
        } finally {
            io.micrometer.core.instrument.Metrics.removeRegistry(registry);
            registry.close();
        }
    }

    @Test
    @SuppressWarnings({"unchecked", "rawtypes"})
    void countsScheduledRetriesEvenWhenTheNextDeliverySucceeds() {
        var registry = new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
        io.micrometer.core.instrument.Metrics.addRegistry(registry);
        try {
            KafkaTemplate<Object, Object> template = mock(KafkaTemplate.class);
            Consumer consumer = mock(Consumer.class);
            MessageListenerContainer container = mock(MessageListenerContainer.class);
            var properties = new IndexerProperties("topic", "dlt", 1, 3, "http://localhost:9200",
                    "", "", "idx", "read", "write", "http://localhost:9000", "us-east-1",
                    "docs", "a", "b", 10000, 5, 100, 384);
            var handler = new KafkaConfiguration().indexingErrorHandler(template, properties);
            var record = new ConsumerRecord<>("topic", 0, 0, "key", "value");
            assertThat(handler.handleOne(new IllegalStateException("index failed"), record, consumer, container)).isFalse();
            assertThat(registry.counter("retrieval.index.retries").count()).isEqualTo(1);
            verify(template, never()).send(any(ProducerRecord.class));
        } finally {
            io.micrometer.core.instrument.Metrics.removeRegistry(registry);
            registry.close();
        }
    }

    @Test
    @SuppressWarnings({"unchecked", "rawtypes"})
    void recoverySucceedsOnlyAfterDltPublishSucceeds() {
        KafkaTemplate<Object, Object> template = mock(KafkaTemplate.class);
        Consumer consumer = mock(Consumer.class);
        MessageListenerContainer container = mock(MessageListenerContainer.class);
        var properties = new IndexerProperties("topic", "dlt", 0, 1, "http://localhost:9200",
                "", "", "idx", "read", "write", "http://localhost:9000", "us-east-1",
                "docs", "a", "b", 10000, 5, 100, 384);
        var handler = new KafkaConfiguration().indexingErrorHandler(template, properties);
        var record = new ConsumerRecord<>("topic", 0, 0, "key", "value");
        when(template.send(any(ProducerRecord.class))).thenReturn(
                CompletableFuture.failedFuture(new IllegalStateException("DLT unavailable")));
        assertThat(handler.handleOne(new IllegalStateException("index failed"), record, consumer, container)).isFalse();
        var result = mock(SendResult.class);
        when(template.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(result));
        assertThat(handler.handleOne(new IllegalStateException("index failed"), record, consumer, container)).isTrue();
        verify(template, times(2)).send(any(ProducerRecord.class));
    }
}
