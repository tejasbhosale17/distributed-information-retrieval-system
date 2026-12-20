package com.retrieval.indexing;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalManagementPort;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.DEFINED_PORT, properties = {
        "server.port=-1", "management.server.port=0",
        "spring.kafka.listener.auto-startup=false",
        "indexer.s3-access-key=test", "indexer.s3-secret-key=test"})
@org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability
class ManagementEndpointTest {
    @MockitoBean OpenSearchIndex index;
    @MockitoBean ArtifactStore artifacts;
    @LocalManagementPort int port;

    @Test
    void metricsAvailableOnSeparateManagementPort() throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/actuator/prometheus")).GET().build();
        var response = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).contains("jvm_memory_used_bytes");
    }
}
