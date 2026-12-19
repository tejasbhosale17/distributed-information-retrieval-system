package com.retrieval.search;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

@Testcontainers(disabledWithoutDocker = true)
class RedisCacheIntegrationTest {
    @Container static final GenericContainer<?> REDIS = new GenericContainer<>(DockerImageName.parse("redis:7.4.1-alpine"))
            .withCommand("redis-server", "--requirepass", "p@ss:word")
            .withExposedPorts(6379);

    @Test void cacheIsSubjectScopeGenerationAndOptionAwareAndExpires() throws Exception {
        assertThat(REDIS.execInContainer("redis-cli", "-a", "p@ss:word", "ACL", "SETUSER", "search",
                "on", ">p@ss:word", "~*", "+@all").getExitCode()).isZero();
        String uri = "redis://search:p%40ss%3Aword@" + REDIS.getHost() + ":" + REDIS.getMappedPort(6379) + "/3";
        SemanticProperties p = SemanticSearchTest.properties("http://localhost:8000", uri, "gen1");
        SearchCache cache = new SearchCache(p, new ObjectMapper());
        SearchCache otherGeneration = new SearchCache(SemanticSearchTest.properties("http://localhost:8000", uri, "gen2"), new ObjectMapper());
        try {
            OpenSearchClient client = mock(OpenSearchClient.class);
            when(client.search(any(), anyBoolean(), anyString())).thenAnswer(inv ->
                    new SearchResponse(inv.getArgument(2), "KEYWORD", 5, "BYPASS", 1, List.of(hit())));
            SearchProperties search = new SearchProperties("http://localhost:9200", "documents-read", "", "",
                    "https://issuer.example", "aud", 3, 1, Duration.ofSeconds(1), Duration.ofSeconds(1));
            SearchExecutor executor = new SearchExecutor(client, mock(EmbeddingClient.class), cache, p, search);
            SearchExecutor rotated = new SearchExecutor(client, mock(EmbeddingClient.class), otherGeneration,
                    SemanticSearchTest.properties("http://localhost:8000", uri, "gen2"), search);
            var alice = auth("alice", "SCOPE_search.read");
            var bob = auth("bob", "SCOPE_search.read");
            var aliceMore = auth("alice", "SCOPE_search.read", "SCOPE_other");
            SearchRequest r = new SearchRequest("alpha", 1, 0, null, false, false, false, null);
            assertThat(executor.run(r, SearchRequest.Mode.KEYWORD, false, "first", alice).cache()).isEqualTo("MISS");
            SearchResponse hit = executor.run(r, SearchRequest.Mode.KEYWORD, false, "second", alice);
            assertThat(hit.cache()).isEqualTo("HIT");
            assertThat(hit.requestId()).isEqualTo("second");
            SearchRequest equivalent = new SearchRequest("alpha", 1, 0,
                    new SearchRequest.Filters(List.of(), null, null, null, null), false, false, false,
                    new SearchRequest.Ranking(60, 3, 3), SearchRequest.Mode.KEYWORD);
            assertThat(executor.run(equivalent, SearchRequest.Mode.KEYWORD, false, "equivalent", alice).cache()).isEqualTo("HIT");
            assertThat(executor.run(r, SearchRequest.Mode.KEYWORD, false, "bob", bob).cache()).isEqualTo("MISS");
            assertThat(executor.run(r, SearchRequest.Mode.KEYWORD, false, "scope", aliceMore).cache()).isEqualTo("MISS");
            assertThat(rotated.run(r, SearchRequest.Mode.KEYWORD, false, "rotated", alice).cache()).isEqualTo("MISS");
            SearchRequest changed = new SearchRequest("alpha", 1, 0, null, true, false, false, null);
            assertThat(executor.run(changed, SearchRequest.Mode.KEYWORD, false, "changed", alice).cache()).isEqualTo("MISS");
            assertThat(executor.run(r, SearchRequest.Mode.KEYWORD, false, "anon", null).cache()).isEqualTo("BYPASS");
            SearchRequest failed = new SearchRequest("failure", 1, 0, null, false, false, false, null);
            doThrow(new DependencyException(org.springframework.http.HttpStatus.SERVICE_UNAVAILABLE, "SEARCH_DEPENDENCY_FAILURE", "Search dependency failed"))
                    .doReturn(new SearchResponse("old", "KEYWORD", 1, "BYPASS", 1, List.of(hit())))
                    .when(client).search(argThat(req -> req != null && req.query().equals("failure")), anyBoolean(), anyString());
            assertThatThrownBy(() -> executor.run(failed, SearchRequest.Mode.KEYWORD, false, "failed", alice))
                    .isInstanceOf(DependencyException.class);
            assertThat(executor.run(failed, SearchRequest.Mode.KEYWORD, false, "retry", alice).cache()).isEqualTo("MISS");
            SearchRequest empty = new SearchRequest("empty", 1, 0, null, false, false, false, null);
            when(client.search(argThat(req -> req != null && req.query().equals("empty")), anyBoolean(), anyString()))
                    .thenReturn(new SearchResponse("old", "KEYWORD", 1, "BYPASS", 0, List.of()));
            assertThat(executor.run(empty, SearchRequest.Mode.KEYWORD, false, "empty1", alice).cache()).isEqualTo("BYPASS");
            assertThat(executor.run(empty, SearchRequest.Mode.KEYWORD, false, "empty2", alice).cache()).isEqualTo("BYPASS");
            String otherDbUri = uri.substring(0, uri.length() - 1) + "0";
            SearchCache otherDb = new SearchCache(SemanticSearchTest.properties("http://localhost:8000", otherDbUri, "gen1"), new ObjectMapper());
            try {
                String key = cache.key("database-check");
                assertThat(cache.put(key, new SearchResponse(null, "KEYWORD", 1, "BYPASS", 1, List.of(hit())))).isTrue();
                assertThat(cache.get(key)).isNotNull();
                assertThat(otherDb.get(key)).isNull();
            }
            finally { otherDb.close(); }
            Thread.sleep(1200);
            assertThat(executor.run(r, SearchRequest.Mode.KEYWORD, false, "expired", alice).cache()).isEqualTo("MISS");
            verify(client, times(11)).search(any(), anyBoolean(), anyString());
        } finally { cache.close(); otherGeneration.close(); }
    }
    private static SearchResponse.Hit hit() {
        return new SearchResponse.Hit("doc", 1, null, null, null, 1, null, null, null, null);
    }
    private static UsernamePasswordAuthenticationToken auth(String name, String... authorities) {
        return UsernamePasswordAuthenticationToken.authenticated(name, "", java.util.Arrays.stream(authorities)
                .map(SimpleGrantedAuthority::new).toList());
    }
}
