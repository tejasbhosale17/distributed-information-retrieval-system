package com.retrieval.search;

import static org.assertj.core.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;

class OpenSearchClientTest {
    final ObjectMapper mapper = new ObjectMapper();
    SearchProperties properties(String url) {
        return new SearchProperties(url, "documents-read", "", "", "https://issuer.example", "aud", 3, 1,
                Duration.ofSeconds(2), Duration.ofSeconds(2));
    }
    SearchRequest request(boolean phrase, boolean highlight) {
        return new SearchRequest("alpha beta", 10, 0,
                new SearchRequest.Filters(List.of("en"), List.of("dataset"), List.of("text/plain"), List.of("id"), List.of(1L)),
                highlight, phrase, false, null);
    }

    @Test void queryIsWhitelistedFilteredAndDeterministic() {
        JsonNode q = new OpenSearchClient(properties("http://localhost:9200"), mapper).query(request(true, true), true);
        assertThat(q.at("/query/bool/must/0/multi_match/type").asText()).isEqualTo("phrase");
        assertThat(q.at("/query/bool/must/0/multi_match/_name").asText()).isEqualTo("keyword_phrase");
        assertThat(q.at("/query/bool/filter/0/term/deleted").asBoolean()).isFalse();
        assertThat(q.at("/query/bool/filter")).hasSize(6);
        assertThat(q.at("/sort/1/documentId/order").asText()).isEqualTo("asc");
        assertThat(q.at("/highlight/encoder").asText()).isEqualTo("html");
        assertThat(q.at("/highlight/pre_tags/0").asText()).isEqualTo("<em>");
        assertThat(q.path("explain").asBoolean()).isTrue();
        assertThat(q.toString()).doesNotContain("chunks", "metadata.category");
    }

    @Test void validatesTransportConfiguration() {
        assertThatThrownBy(() -> properties("http://remote.example:9200")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> properties("https://remote.example:9200")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> properties("http://localhost:9200/path")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SearchProperties("http://localhost:9200", "../x", "", "", "i", "a", 1, 1,
                Duration.ofSeconds(1), Duration.ofSeconds(1))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SearchProperties("http://localhost:9200", "documents-read", "", "", "", "a", 1, 1,
                Duration.ofSeconds(1), Duration.ofSeconds(1))).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new SearchProperties("http://localhost:9200", "documents-read", "", "",
                "http://identity.example", "a", 1, 1, Duration.ofSeconds(1), Duration.ofSeconds(1)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test void sanitizedExplanationAndPartialFailure() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        AtomicReference<String> body = new AtomicReference<>("""
          {"took":1,"timed_out":false,"_shards":{"failed":0},"hits":{"total":{"value":1,"relation":"eq"},"hits":[
          {"_score":1.0,"_source":{"documentId":"id","documentVersion":1},"_explanation":{"value":1.0,
          "description":"secret http://internal password", "details":[{"value":0.5,"description":"private text","details":[]}]}}]}}
          """);
        AtomicReference<String> path = new AtomicReference<>();
        AtomicInteger status = new AtomicInteger(200);
        server.createContext("/", exchange -> {
            path.set(exchange.getRequestURI().toString());
            byte[] data = body.get().getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status.get(), data.length);
            exchange.getResponseBody().write(data);
            exchange.close();
        });
        server.start();
        try {
            OpenSearchClient client = new OpenSearchClient(properties("http://127.0.0.1:" + server.getAddress().getPort()), mapper);
            SearchResponse response = client.search(request(false, false), true, "r");
            assertThat(path.get()).isEqualTo("/documents-read/_search?allow_partial_search_results=false");
            assertThat(mapper.writeValueAsString(response)).doesNotContain("secret", "internal", "private", "password");
            body.set("{\"timed_out\":false,\"_shards\":{\"failed\":1}}");
            assertThatThrownBy(() -> client.search(request(false, false), false, "r"))
                    .isInstanceOfSatisfying(DependencyException.class, e -> assertThat(e.status).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE));
            body.set("{\"timed_out\":true,\"_shards\":{\"failed\":0}}");
            assertThatThrownBy(() -> client.search(request(false, false), false, "r"))
                    .isInstanceOfSatisfying(DependencyException.class, e -> assertThat(e.status).isEqualTo(HttpStatus.GATEWAY_TIMEOUT));
            status.set(500);
            body.set("{\"error\":\"password host internal\"}");
            assertThatThrownBy(() -> client.search(request(false, false), false, "r"))
                    .isInstanceOfSatisfying(DependencyException.class,
                            e -> assertThat(e.publicMessage).doesNotContain("password", "internal"));
        } finally { server.stop(0); }
    }
}
