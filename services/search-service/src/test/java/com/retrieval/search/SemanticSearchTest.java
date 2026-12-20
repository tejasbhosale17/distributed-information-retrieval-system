package com.retrieval.search;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.test.util.ReflectionTestUtils;

class SemanticSearchTest {
    static SemanticProperties properties(String url, String redis, String generation) {
        return new SemanticProperties(url, "model", "revision", 2, Duration.ofSeconds(1),
                Duration.ofSeconds(2), 60, 3, 3, redis, Duration.ofMillis(200), Duration.ofSeconds(1),
                "test", generation);
    }
    @Test void validatesEmbeddingMetadataUnitNormAndSanitizesFailures() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        AtomicReference<String> response = new AtomicReference<>();
        AtomicReference<String> posted = new AtomicReference<>();
        server.createContext("/v1/embeddings/query", exchange -> {
            posted.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            byte[] data = response.get().getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, data.length);
            exchange.getResponseBody().write(data);
            exchange.close();
        });
        server.start();
        try {
            EmbeddingClient client = new EmbeddingClient(properties("http://127.0.0.1:" + server.getAddress().getPort(), "", ""), new ObjectMapper());
            String valid = "{\"model\":\"model\",\"revision\":\"revision\",\"dimension\":2,\"normalized\":true,\"embedding\":[0.6,0.8]}";
            response.set(valid);
            assertThat(client.embed("hello")).containsExactly(0.6, 0.8);
            assertThat(posted.get()).isEqualTo("{\"text\":\"hello\"}");
            for (String invalid : List.of(valid.replace("\"model\":\"model\"", "\"model\":\"secret\""),
                    valid.replace("\"revision\":\"revision\"", "\"revision\":\"old\""),
                    valid.replace("\"dimension\":2", "\"dimension\":3"),
                    valid.replace("\"normalized\":true", "\"normalized\":false"),
                    valid.replace("[0.6,0.8]", "[0.6]"), valid.replace("[0.6,0.8]", "[0,0]"),
                    valid.replace("[0.6,0.8]", "[\"NaN\",0.8]"), "x".repeat(262145))) {
                response.set(invalid);
                assertThatThrownBy(() -> client.embed("hello")).isInstanceOfSatisfying(DependencyException.class,
                        e -> assertThat(e.publicMessage).isEqualTo("Embedding dependency unavailable"));
            }
        } finally { server.stop(0); }
    }

    @Test void reciprocalRankFusionIsDeterministicAndUsesOneBasedRanks() {
        SearchResponse.Hit a = hit("a"), b = hit("b"), c = hit("c");
        List<SearchResponse.Hit> hits = SearchExecutor.fuse(List.of(a, b), List.of(b, c), 60);
        assertThat(hits).extracting(SearchResponse.Hit::documentId).containsExactly("b", "a", "c");
        assertThat(hits.getFirst().score()).isCloseTo(1.0 / 62 + 1.0 / 61, within(1e-12));
        assertThat(hits.get(1).score()).isCloseTo(1.0 / 61, within(1e-12));
        SearchResponse.Hit stale = new SearchResponse.Hit("a", 2, null, null, null, 1, null, null, null, null);
        assertThatThrownBy(() -> SearchExecutor.fuse(List.of(a), List.of(stale), 60))
                .isInstanceOf(DependencyException.class);
    }
    private static SearchResponse.Hit hit(String id) {
        return new SearchResponse.Hit(id, 1, null, null, null, 1, null, null, null, null);
    }
    @Test void redisFailureBypassesAndProgrammingErrorsAreNotMasked() {
        var registry = new io.micrometer.core.instrument.simple.SimpleMeterRegistry();
        io.micrometer.core.instrument.Metrics.addRegistry(registry);
        SemanticProperties p = properties("http://localhost:8000", "redis://127.0.0.1:1", "generation");
        SearchCache cache = new SearchCache(p, new ObjectMapper());
        try {
            OpenSearchClient client = mock(OpenSearchClient.class);
            SearchRequest r = new SearchRequest("alpha", 1, 0, null, false, false, false, null);
            when(client.search(any(), anyBoolean(), anyString())).thenReturn(new SearchResponse("old", "KEYWORD", 1, "BYPASS", 0, List.of()));
            SearchExecutor executor = new SearchExecutor(client, mock(EmbeddingClient.class), cache, p,
                    new SearchProperties("http://localhost:9200", "documents-read", "", "", "https://issuer.example",
                            "aud", 3, 1, Duration.ofSeconds(1), Duration.ofSeconds(1)));
            var auth = UsernamePasswordAuthenticationToken.authenticated("alice", "", List.of(new SimpleGrantedAuthority("SCOPE_search.read")));
            assertThat(executor.run(r, SearchRequest.Mode.KEYWORD, false, "new", auth).cache()).isEqualTo("BYPASS");
            assertThat(registry.counter("retrieval.search.cache.lookups", "result", "miss").count()).isEqualTo(1);
            verify(client).search(any(), anyBoolean(), eq("new"));
            SearchCache broken = mock(SearchCache.class);
            when(broken.key(any())).thenThrow(new IllegalStateException("programming error"));
            SearchExecutor bad = new SearchExecutor(client, mock(EmbeddingClient.class), broken, p,
                    new SearchProperties("http://localhost:9200", "documents-read", "", "", "https://issuer.example",
                            "aud", 3, 1, Duration.ofSeconds(1), Duration.ofSeconds(1)));
            assertThatThrownBy(() -> bad.run(r, SearchRequest.Mode.KEYWORD, false, "new", auth))
                    .isInstanceOf(IllegalStateException.class);
        } finally {
            cache.close();
            io.micrometer.core.instrument.Metrics.removeRegistry(registry);
            registry.close();
        }
    }
    @Test void transportAndGenerationAreValidated() {
        assertThatThrownBy(() -> properties("http://remote.example:8000", "", ""))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> properties("http://localhost:8000", "redis://user:secret@remote.example:6379", "gen"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> properties("https://user:secret@remote.example", "", "gen"))
                .isInstanceOf(IllegalArgumentException.class);
        SearchCache disabled = new SearchCache(properties("http://localhost:8000", "redis://localhost:6379", ""), new ObjectMapper());
        try { assertThat(disabled.key("anything")).isNull(); }
        finally { disabled.close(); }
    }

    @Test void redisUriConfiguresTlsDatabaseAndEncodedCredentialsWithoutConnecting() {
        SemanticProperties p = properties("http://localhost:8000",
                "rediss://user:p%40ss%3Aword@remote.example:6380/3", "generation");
        assertThat(p.toString()).doesNotContain("p%40ss%3Aword");
        SearchCache cache = new SearchCache(p, new ObjectMapper());
        try {
            LettuceConnectionFactory factory = (LettuceConnectionFactory) ReflectionTestUtils.getField(cache, "factory");
            assertThat(factory.isUseSsl()).isTrue();
            assertThat(factory.isVerifyPeer()).isTrue();
            assertThat(factory.getDatabase()).isEqualTo(3);
            assertThat(factory.getStandaloneConfiguration().getUsername()).isEqualTo("user");
            assertThat(factory.getStandaloneConfiguration().getPassword().get()).isEqualTo("p@ss:word".toCharArray());
            assertThat(factory.getEagerInitialization()).isFalse();
        } finally { cache.close(); }
        assertThatThrownBy(() -> properties("http://localhost:8000",
                "rediss://user:secret@remote.example/0?verifyPeer=false", "generation"))
                .isInstanceOf(IllegalArgumentException.class).hasMessageNotContaining("secret");
    }

    @Test void redisOperationsTimeOutWhenServerAcceptsButDoesNotRespond() throws Exception {
        try (ServerSocket server = new ServerSocket(0)) {
            server.setSoTimeout(200);
            SemanticProperties p = properties("http://localhost:8000",
                    "redis://127.0.0.1:" + server.getLocalPort(), "generation");
            SearchCache cache = new SearchCache(p, new ObjectMapper());
            try {
                assertThatThrownBy(server::accept).isInstanceOf(SocketTimeoutException.class);
                long started = System.nanoTime();
                assertThat(cache.get(cache.key("stall"))).isNull();
                assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(3));
                started = System.nanoTime();
                assertThat(cache.put(cache.key("stall"), new SearchResponse(null, "KEYWORD", 1, "BYPASS", 1,
                        List.of(hit("doc"))))).isFalse();
                assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(3));
            } finally { cache.close(); }
        }
    }

    @Test void embeddingResponseDeadlineIncludesBody() throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/embeddings/query", exchange -> {
            try {
                exchange.sendResponseHeaders(200, 0);
                exchange.getResponseBody().flush();
                Thread.sleep(800);
                exchange.getResponseBody().write("{}".getBytes(StandardCharsets.UTF_8));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (java.io.IOException ignored) {
            } finally { exchange.close(); }
        });
        server.start();
        try {
            SemanticProperties p = new SemanticProperties("http://127.0.0.1:" + server.getAddress().getPort(),
                    "model", "revision", 2, Duration.ofSeconds(1), Duration.ofMillis(200), 60, 3, 3, "",
                    Duration.ofMillis(200), Duration.ofSeconds(1), "test", "");
            assertThatThrownBy(() -> new EmbeddingClient(p, new ObjectMapper()).embed("x"))
                    .isInstanceOf(DependencyException.class);
        } finally { server.stop(0); }
    }
}
