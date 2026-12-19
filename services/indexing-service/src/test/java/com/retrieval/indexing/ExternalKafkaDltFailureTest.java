package com.retrieval.indexing;

import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@EnabledIfEnvironmentVariable(named = "TEST_KAFKA_BOOTSTRAP_SERVERS", matches = ".+")
class ExternalKafkaDltFailureTest extends AbstractKafkaDltFailureTest {
    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", () -> System.getenv("TEST_KAFKA_BOOTSTRAP_SERVERS"));
    }
}
