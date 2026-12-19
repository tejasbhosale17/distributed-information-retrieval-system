package com.retrieval.indexing;

import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

@EnabledIfEnvironmentVariable(named = "TEST_KAFKA_BOOTSTRAP_SERVERS", matches = ".+")
class ExternalKafkaBatchTest extends AbstractKafkaBatchTest {
    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", () -> System.getenv("TEST_KAFKA_BOOTSTRAP_SERVERS"));
    }
}
