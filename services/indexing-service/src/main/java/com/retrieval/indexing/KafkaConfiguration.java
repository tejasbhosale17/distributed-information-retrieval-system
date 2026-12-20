package com.retrieval.indexing;

import io.micrometer.core.instrument.Metrics;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer.HeaderNames.HeadersToAdd;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.util.backoff.BackOff;
import org.springframework.util.backoff.BackOffExecution;
import org.springframework.boot.autoconfigure.kafka.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;

@Configuration
class KafkaConfiguration {
    @Bean
    DefaultErrorHandler indexingErrorHandler(KafkaTemplate<Object, Object> template, IndexerProperties properties) {
        var recoverer = new DeadLetterPublishingRecoverer(template,
                (record, exception) -> new TopicPartition(properties.deadLetterTopic(), -1));
        recoverer.setFailIfSendResultIsError(true);
        recoverer.setWaitForSendResultTimeout(java.time.Duration.ofSeconds(30));
        recoverer.setHeadersFunction((record, exception) -> new RecordHeaders()
                .add("control-failure-code", "INDEXING_FAILED".getBytes(java.nio.charset.StandardCharsets.UTF_8))
                .add("control-failure-stage", "INDEX".getBytes(java.nio.charset.StandardCharsets.UTF_8))
                .add("control-failure-message", "Indexing retries exhausted".getBytes(java.nio.charset.StandardCharsets.UTF_8))
                .add("control-failure-attempt", Long.toString(properties.retryAttempts())
                        .getBytes(java.nio.charset.StandardCharsets.UTF_8)));
        recoverer.excludeHeader(HeadersToAdd.EX_STACKTRACE, HeadersToAdd.EX_MSG);
        var delegate = new ExponentialBackOffWithMaxRetries((int) properties.retryAttempts() - 1);
        delegate.setInitialInterval(properties.retryIntervalMs());
        delegate.setMultiplier(2.0);
        delegate.setMaxInterval(Math.max(properties.retryIntervalMs(), 60_000));
        var trackingEnabled = new java.util.concurrent.atomic.AtomicBoolean();
        BackOff backOff = () -> {
            BackOffExecution execution = delegate.start();
            return () -> {
                long delay = execution.nextBackOff();
                if (trackingEnabled.get() && delay != BackOffExecution.STOP)
                    Metrics.counter("retrieval.index.retries").increment();
                return delay;
            };
        };
        var handler = new DefaultErrorHandler(recoverer, backOff);
        // Spring probes the backoff during construction; this is not a retry.
        trackingEnabled.set(true);
        handler.setCommitRecovered(true);
        handler.setAckAfterHandle(true);
        return handler;
    }

    @Bean
    ConcurrentKafkaListenerContainerFactory<Object, Object> kafkaListenerContainerFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer, ConsumerFactory<Object, Object> consumerFactory,
            DefaultErrorHandler indexingErrorHandler) {
        var factory = new ConcurrentKafkaListenerContainerFactory<Object, Object>();
        configurer.configure(factory, consumerFactory);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        factory.setBatchListener(true);
        factory.setCommonErrorHandler(indexingErrorHandler);
        return factory;
    }
}
