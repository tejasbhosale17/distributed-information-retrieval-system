package com.retrieval.indexing;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;

@EnabledIfEnvironmentVariable(named = "TEST_OPENSEARCH_URL", matches = ".+")
class ExternalOpenSearchIntegrationTest {
    @Test
    void testsVersionAndTombstone() throws Exception {
        new OpenSearchIntegrationTest().runAgainst(System.getenv("TEST_OPENSEARCH_URL"));
    }
}
