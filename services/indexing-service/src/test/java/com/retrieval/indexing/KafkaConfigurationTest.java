package com.retrieval.indexing;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.support.SendResult;

class KafkaConfigurationTest {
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
