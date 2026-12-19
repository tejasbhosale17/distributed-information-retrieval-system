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

    @Test void nestedLuceneAnnFiltersBeforeSelectingRootCandidatesAndRespectsAlias() throws Exception {
        send("PUT", "/vectors-v2", """
                {"settings":{"index":{"knn":true,"number_of_shards":1}},"mappings":{"properties":{
                "documentId":{"type":"keyword"},"documentVersion":{"type":"long"},"title":{"type":"text"},
                "content":{"type":"text"},"language":{"type":"keyword"},"deleted":{"type":"boolean"},
                "visible":{"type":"boolean"},"embeddingModel":{"type":"keyword"},
                "embeddingModelRevision":{"type":"keyword"},"embeddingDimension":{"type":"integer"},
                "chunks":{"type":"nested","properties":{"embedding":{"type":"knn_vector","dimension":2,
                "method":{"name":"hnsw","space_type":"cosinesimil","engine":"lucene",
                "parameters":{"ef_construction":128,"m":16}}}}}}}}
                """);
        send("POST", "/_aliases", """
                {"actions":[{"add":{"index":"vectors-v2","alias":"vectors-read","filter":{"term":{"visible":true}}}}]}
                """);
        for (String[] row : List.of(
                new String[]{"a","en","false","true","model","rev","[1,0]"},
                new String[]{"b","en","false","true","model","rev","[0.8,0.6]"},
                new String[]{"c","fr","false","true","model","rev","[1,0]"},
                new String[]{"d","en","false","true","model","rev","[0.6,0.8]"},
                new String[]{"e","en","true","true","model","rev","[1,0]"},
                new String[]{"f","en","false","false","model","rev","[1,0]"},
                new String[]{"g","en","false","true","other","rev","[1,0]"},
                new String[]{"h","en","false","true","model","old","[1,0]"})) {
            send("PUT", "/vectors-v2/_doc/" + row[0] + "?refresh=true", """
                    {"documentId":"%s","documentVersion":1,"title":"alpha","content":"alpha",
                    "language":"%s","deleted":%s,"visible":%s,"embeddingModel":"%s",
                    "embeddingModelRevision":"%s","embeddingDimension":2,"chunks":[{"embedding":%s}]}
                    """.formatted((Object[]) row));
        }
        send("PUT", "/vectors-v2/_doc/a?refresh=true", """
                {"documentId":"a","documentVersion":1,"title":"alpha","content":"alpha",
                "language":"en","deleted":false,"visible":true,"embeddingModel":"model",
                "embeddingModelRevision":"rev","embeddingDimension":2,
                "chunks":[{"embedding":[0,1]},{"embedding":[1,0]}]}
                """);
        send("PUT", "/vectors-v2/_doc/i?refresh=true", """
                {"documentId":"i","documentVersion":1,"title":"alpha","content":"alpha",
                "language":"en","deleted":false,"visible":true,"embeddingModel":"model",
                "embeddingModelRevision":"rev","embeddingDimension":3,"chunks":[{"embedding":[1,0]}]}
                """);
        SemanticProperties s = new SemanticProperties("http://localhost:8000", "model", "rev", 2,
                Duration.ofSeconds(1), Duration.ofSeconds(2), 60, 2, 2, "", Duration.ofSeconds(1),
                Duration.ofSeconds(60), "test", "");
        OpenSearchClient vectors = new OpenSearchClient(new SearchProperties(url, "vectors-read", "", "",
                "https://issuer.example", "aud", 3, 1, Duration.ofSeconds(5), Duration.ofSeconds(20)), new ObjectMapper());
        SearchRequest request = new SearchRequest("alpha", 2, 0,
                new SearchRequest.Filters(List.of("en"), null, null, List.of("b", "c", "d", "e", "g", "h", "i"), null),
                false, false, false, null);
        SearchResponse result = vectors.semanticCandidates(request, new double[]{1, 0}, 2, s, "test");
        assertThat(result.hits()).extracting(SearchResponse.Hit::documentId).containsExactly("b", "d");
        assertThat(result.total()).isEqualTo(2);
        SearchRequest multiChunk = new SearchRequest("alpha", 2, 0,
                new SearchRequest.Filters(null, null, null, List.of("a", "b"), null), false, false, false, null);
        SearchResponse bestChunk = vectors.semanticCandidates(multiChunk, new double[]{1, 0}, 2, s, "test");
        assertThat(bestChunk.hits()).extracting(SearchResponse.Hit::documentId).containsExactly("a", "b");
        assertThat(bestChunk.hits().getFirst().score()).isGreaterThan(bestChunk.hits().getLast().score());
        assertThat(vectors.keywordCandidates(request, 10, s, "test").hits())
                .extracting(SearchResponse.Hit::documentId).containsExactlyInAnyOrder("b", "d");
        SearchRequest aliasRequest = new SearchRequest("alpha", 2, 0,
                new SearchRequest.Filters(List.of("en"), null, null, List.of("b", "d", "f"), null),
                false, false, false, null);
        assertThat(vectors.semanticCandidates(aliasRequest, new double[]{1, 0}, 2, s, "test").hits())
                .extracting(SearchResponse.Hit::documentId).doesNotContain("f");
        com.sun.net.httpserver.HttpServer embeddings = com.sun.net.httpserver.HttpServer.create(
                new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        embeddings.createContext("/v1/embeddings/query", exchange -> {
            byte[] data = """
                    {"model":"model","revision":"rev","dimension":2,"normalized":true,"embedding":[1,0]}
                    """.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, data.length);
            exchange.getResponseBody().write(data);
            exchange.close();
        });
        embeddings.start();
        SemanticProperties live = new SemanticProperties("http://127.0.0.1:" + embeddings.getAddress().getPort(),
                "model", "rev", 2, Duration.ofSeconds(1), Duration.ofSeconds(2), 60, 2, 2, "",
                Duration.ofSeconds(1), Duration.ofSeconds(60), "test", "");
        SearchCache cache = new SearchCache(live, new ObjectMapper());
        try {
            SearchProperties search = new SearchProperties(url, "vectors-read", "", "", "https://issuer.example",
                    "aud", 3, 1, Duration.ofSeconds(5), Duration.ofSeconds(20));
            SearchExecutor executor = new SearchExecutor(vectors, new EmbeddingClient(live, new ObjectMapper()), cache, live, search);
            var auth = org.springframework.security.authentication.UsernamePasswordAuthenticationToken.authenticated(
                    "subject", "", List.of(new org.springframework.security.core.authority.SimpleGrantedAuthority("SCOPE_search.read")));
            SearchResponse hybrid = executor.run(request, SearchRequest.Mode.HYBRID, false, "hybrid", auth);
            assertThat(hybrid.total()).isEqualTo(2);
            assertThat(hybrid.hits()).extracting(SearchResponse.Hit::documentId).containsExactly("b", "d");
            SearchRequest page = new SearchRequest("alpha", 1, 1, request.filters(), false, false, false, null);
            SearchResponse semantic = executor.run(page, SearchRequest.Mode.SEMANTIC, false, "semantic", auth);
            assertThat(semantic.total()).isEqualTo(2);
            assertThat(semantic.hits()).extracting(SearchResponse.Hit::documentId).containsExactly("d");
        } finally { embeddings.stop(0); cache.close(); }
    }
}
