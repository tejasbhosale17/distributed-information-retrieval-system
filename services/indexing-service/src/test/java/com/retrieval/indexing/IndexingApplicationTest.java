package com.retrieval.indexing;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

@SpringBootTest(properties = {"spring.kafka.listener.auto-startup=false",
        "indexer.s3-access-key=test", "indexer.s3-secret-key=test"})
class IndexingApplicationTest {
    @MockitoBean
    OpenSearchIndex index;
    @MockitoBean
    ArtifactStore artifacts;

    @Test
    void applicationContextStarts() {
    }
}
