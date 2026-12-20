package com.retrieval.indexing;

import static org.assertj.core.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class OpenSearchIndexTest {
    private final ObjectMapper mapper = new ObjectMapper();
    private HttpServer server;
    private OpenSearchIndex index;
    private final AtomicReference<String> requestBody = new AtomicReference<>();
    private final AtomicReference<String> response = new AtomicReference<>();

    @BeforeEach
    void start() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            requestBody.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            byte[] body = response.get().getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        server.start();
        var p = new IndexerProperties("topic", "dlt", 1, 3, "http://127.0.0.1:" + server.getAddress().getPort(),
                "", "", "documents-indexer-v2", "documents-read", "documents-write",
                "http://localhost:9000", "us-east-1", "docs", "a", "b", 10000, 5, 100, 384);
        index = new OpenSearchIndex(mapper, p);
    }

    @AfterEach
    void stop() { server.stop(0); }

    @Test
    void usesVersionedAliasBulkAndTreatsStaleVersionAsSuccess() throws Exception {
        response.set("""
                {"errors":true,"items":[{"index":{"_id":"id","status":409,"error":{"type":"version_conflict_engine_exception"}}}]}
                """);
        index.write("id", 17, mapper.createObjectNode().put("deleted", true));
        String[] lines = requestBody.get().split("\n");
        assertThat(mapper.readTree(lines[0]).path("index").path("_index").asText()).isEqualTo("documents-write");
        assertThat(mapper.readTree(lines[0]).path("index").path("version").asLong()).isEqualTo(337);
        assertThat(mapper.readTree(lines[0]).path("index").path("version_type").asText()).isEqualTo("external");
    }

    @Test
    void encodesAttemptIntoExternalVersionToFenceStaleSameVersionWrites() throws Exception {
        response.set("{\"errors\":false,\"items\":[{\"index\":{\"_id\":\"id\",\"status\":201}}]}");
        index.write("id", 2, mapper.createObjectNode());
        long attemptOne = mapper.readTree(requestBody.get().split("\n")[0]).path("index").path("version").asLong();
        var attemptTwo = new OpenSearchIndex.Document("id", 2, 2, mapper.createObjectNode());
        index.writeBatch(java.util.List.of(attemptTwo));
        long attemptTwoVersion = mapper.readTree(requestBody.get().split("\n")[0]).path("index").path("version").asLong();
        assertThat(attemptTwoVersion).isGreaterThan(attemptOne);
        assertThat(attemptTwoVersion).isEqualTo(23);
    }

    @Test
    void rejectsPartialFailuresAndMalformedResponses() {
        response.set("""
                {"errors":true,"items":[{"index":{"_id":"id","status":429,"error":{"type":"rejected"}}}]}
                """);
        assertThatThrownBy(() -> index.write("id", 1, mapper.createObjectNode()))
                .isInstanceOf(IllegalStateException.class);
        response.set("{\"errors\":false,\"items\":[]}");
        assertThatThrownBy(() -> index.write("id", 1, mapper.createObjectNode()))
                .isInstanceOf(IllegalStateException.class);
        response.set("""
                {"errors":true,"items":[{"index":{"_id":"id","status":409,"error":{"type":"another_conflict"}}}]}
                """);
        assertThatThrownBy(() -> index.write("id", 1, mapper.createObjectNode()))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void submitsMultipleItemsAndRejectsPartialFailures() throws Exception {
        var docs = java.util.List.of(new OpenSearchIndex.Document("one", 1, mapper.createObjectNode()),
                new OpenSearchIndex.Document("two", 2, mapper.createObjectNode()));
        response.set("""
                {"errors":true,"items":[{"index":{"_id":"one","status":201}},{"index":{"_id":"two","status":429,"error":{"type":"rejected"}}}]}
                """);
        assertThatThrownBy(() -> index.writeBatch(docs)).hasMessageContaining("position 1");
        assertThat(requestBody.get().split("\n")).hasSize(4);
        response.set("""
                {"errors":true,"items":[{"index":{"_id":"one","status":201}},{"index":{"_id":"two","status":409,"error":{"type":"version_conflict_engine_exception"}}}]}
                """);
        index.writeBatch(docs);
    }

    @Test
    void refusesToRepointAnExistingAlias() {
        response.set("{\"another-index\":{\"aliases\":{\"documents-read\":{}}}}");
        assertThatThrownBy(() -> index.provision()).hasMessageContaining("different index");
    }

    @Test
    void rejectsInsecureRemoteEndpointAndMissingCredentials() {
        var insecure = new IndexerProperties("topic", "dlt", 1, 3, "http://search.example:9200",
                "user", "password", "index", "read", "write", "http://localhost:9000",
                "us-east-1", "docs", "a", "b", 10000, 5, 100, 384);
        assertThatThrownBy(() -> new OpenSearchIndex(mapper, insecure).provision()).hasMessageContaining("HTTPS");
        var anonymous = new IndexerProperties("topic", "dlt", 1, 3, "https://search.example:9200",
                "", "", "index", "read", "write", "http://localhost:9000",
                "us-east-1", "docs", "a", "b", 10000, 5, 100, 384);
        assertThatThrownBy(() -> new OpenSearchIndex(mapper, anonymous).provision()).hasMessageContaining("credentials");
    }
}
