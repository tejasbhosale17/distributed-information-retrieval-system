package com.retrieval.search;

import static org.assertj.core.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

@Testcontainers(disabledWithoutDocker = true)
class OpenSearchIntegrationTest {
    @Container static final GenericContainer<?> OS = new GenericContainer<>(DockerImageName.parse("opensearchproject/opensearch:2.19.1"))
            .withEnv("discovery.type", "single-node").withEnv("DISABLE_SECURITY_PLUGIN", "true")
            .withEnv("OPENSEARCH_JAVA_OPTS", "-Xms512m -Xmx512m")
            .withExposedPorts(9200).withStartupTimeout(Duration.ofMinutes(3))
            .waitingFor(org.testcontainers.containers.wait.strategy.Wait.forHttp("/").forStatusCode(200));
    static String url;
    static HttpClient http = HttpClient.newHttpClient();
    static OpenSearchClient client;

    @BeforeAll static void setup() throws Exception {
        url = "http://" + OS.getHost() + ":" + OS.getMappedPort(9200);
        send("PUT", "/documents-v1", """
                {"mappings":{"properties":{"documentId":{"type":"keyword"},"documentVersion":{"type":"long"},
                 "title":{"type":"text"},"content":{"type":"text"},"source":{"type":"keyword"},
                 "language":{"type":"keyword"},"mimeType":{"type":"keyword"},"deleted":{"type":"boolean"},
                 "metadata":{"type":"object","enabled":false}}}}
                """);
        send("POST", "/_aliases", """
                {"actions":[{"add":{"index":"documents-v1","alias":"documents-read",
                "filter":{"term":{"deleted":false}}}}]}
                """);
        send("PUT", "/documents-v1/_doc/1?refresh=true", """
                {"documentId":"1","documentVersion":2,"title":"alpha beta","content":"<script>alpha beta</script>",
                "source":"dataset","language":"en","mimeType":"text/plain","deleted":false,"metadata":{"category":"test"}}
                """);
        send("PUT", "/documents-v1/_doc/2?refresh=true", """
                {"documentId":"2","documentVersion":1,"title":"alpha something beta","content":"unrelated",
                "source":"dataset","language":"en","mimeType":"text/plain","deleted":false}
                """);
        send("PUT", "/documents-v1/_doc/3?refresh=true", """
                {"documentId":"3","documentVersion":1,"title":"alpha beta","content":"alpha beta",
                "source":"dataset","language":"en","mimeType":"text/plain","deleted":true}
                """);
        client = new OpenSearchClient(new SearchProperties(url, "documents-read", "", "", "https://issuer.example", "aud",
                3, 1, Duration.ofSeconds(5), Duration.ofSeconds(20)), new ObjectMapper());
    }

    static void send(String method, String path, String body) throws Exception {
        HttpResponse<String> response = http.send(HttpRequest.newBuilder(URI.create(url + path))
                .header("Content-Type", "application/json").method(method, HttpRequest.BodyPublishers.ofString(body)).build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).as("setup").isBetween(200, 299);
    }

    @Test void phraseFilterHighlightAndExplanation() {
        SearchRequest r = new SearchRequest("alpha beta", 10, 0,
                new SearchRequest.Filters(List.of("en"), List.of("dataset"), null, null, null), true, true, true, null);
        SearchResponse result = client.search(r, true, "test");
        assertThat(result.total()).isEqualTo(1);
        assertThat(result.hits()).hasSize(1);
        assertThat(result.hits().getFirst().documentId()).isEqualTo("1");
        assertThat(result.hits().getFirst().snippet()).contains("&lt;script&gt;").doesNotContain("<script>");
        assertThat(result.hits().getFirst().highlights().content()).isNotEmpty();
        assertThat(result.hits().getFirst().highlights().title()).isNotEmpty();
        assertThat(result.hits().getFirst().matchedQueries()).containsExactly("keyword_phrase");
        assertThat(result.hits().getFirst().explanation()).isNotNull();
    }

    @Test void filtersAndPaginationApplyToOrdinaryKeywordSearch() {
        SearchRequest.Filters filters = new SearchRequest.Filters(List.of("en"), List.of("dataset"),
                List.of("text/plain"), List.of("1", "2"), List.of(1L, 2L));
        SearchResponse all = client.search(new SearchRequest("alpha beta", 10, 0, filters, false, false, false, null), false, "r");
        assertThat(all.total()).isEqualTo(2);
        assertThat(all.hits()).extracting(SearchResponse.Hit::documentId).containsExactly("1", "2");
        SearchResponse page = client.search(new SearchRequest("alpha beta", 1, 1, filters, false, false, false, null), false, "r");
        assertThat(page.hits()).extracting(SearchResponse.Hit::documentId).containsExactly("2");
        SearchRequest.Filters absent = new SearchRequest.Filters(List.of("fr"), null, null, null, null);
        assertThat(client.search(new SearchRequest("alpha", 10, 0, absent, false, false, false, null), false, "r").total()).isZero();
    }
}
