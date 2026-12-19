package com.retrieval.search;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.retrieval.algorithms.InvertedIndex;
import com.retrieval.algorithms.SearchResult;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

@Testcontainers(disabledWithoutDocker = true)
class RetrievalComparisonTest {
    @Container static final GenericContainer<?> OS = new GenericContainer<>(
            DockerImageName.parse("opensearchproject/opensearch:2.19.1"))
            .withEnv("discovery.type", "single-node")
            .withEnv("DISABLE_SECURITY_PLUGIN", "true")
            .withEnv("OPENSEARCH_JAVA_OPTS", "-Xms512m -Xmx512m")
            .withExposedPorts(9200).withStartupTimeout(Duration.ofMinutes(3))
            .waitingFor(org.testcontainers.containers.wait.strategy.Wait.forHttp("/").forStatusCode(200));

    static final Map<String, String> CORPUS = corpus();
    static final ObjectMapper JSON = new ObjectMapper();
    static String url;
    static OpenSearchClient client;

    private static Map<String, String> corpus() {
        Map<String, String> documents = new LinkedHashMap<>();
        documents.put("a", "alpha beta");
        documents.put("b", "alpha alpha beta");
        documents.put("c", "alpha beta gamma delta");
        documents.put("d", "alpha gamma delta epsilon");
        documents.put("e", "gamma delta epsilon zeta");
        return documents;
    }

    @BeforeAll static void setup() throws Exception {
        url = "http://" + OS.getHost() + ":" + OS.getMappedPort(9200);
        send("PUT", "/comparison-v1", """
                {"settings":{"number_of_shards":1,"number_of_replicas":0,
                  "analysis":{"analyzer":{"standard_multilingual":{"type":"standard"}}}},
                 "mappings":{"properties":{
                  "documentId":{"type":"keyword"},"documentVersion":{"type":"long"},
                  "title":{"type":"text","analyzer":"standard_multilingual","similarity":"BM25"},
                  "content":{"type":"text","analyzer":"standard_multilingual","similarity":"BM25"},
                  "deleted":{"type":"boolean"}}}}
                """);
        send("POST", "/_aliases", """
                {"actions":[{"add":{"index":"comparison-v1","alias":"documents-read",
                "filter":{"term":{"deleted":false}}}}]}
                """);
        for (var entry : CORPUS.entrySet()) {
            var doc = JSON.createObjectNode().put("documentId", entry.getKey()).put("documentVersion", 1)
                    .put("content", entry.getValue()).put("deleted", false);
            send("PUT", "/comparison-v1/_doc/" + entry.getKey(), JSON.writeValueAsString(doc));
        }
        send("POST", "/comparison-v1/_refresh", "");
        client = new OpenSearchClient(new SearchProperties(url, "documents-read", "", "",
                "https://issuer.example", "aud", 3, 1, Duration.ofSeconds(5), Duration.ofSeconds(20)), JSON);
    }

    private static void send(String method, String path, String body) throws Exception {
        HttpResponse<String> response = HttpClient.newHttpClient().send(HttpRequest.newBuilder(URI.create(url + path))
                .header("Content-Type", "application/json").method(method, HttpRequest.BodyPublishers.ofString(body)).build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).as("fixture operation %s", path).isBetween(200, 299);
    }

    @Test void comparesRankingsAndExplanationUsingReadAlias() {
        String query = "alpha beta";
        InvertedIndex index = new InvertedIndex(CORPUS);
        List<SearchResult> bm25 = index.searchBm25(query, 5, 1.2, 0.75);
        List<SearchResult> tfidf = index.searchTfIdf(query, 5);
        SearchResponse result = client.search(new SearchRequest(query, 5, 0, null,
                false, false, true, null), true, "comparison");

        assertThat(result.total()).isEqualTo(4);
        assertThat(result.hits()).extracting(SearchResponse.Hit::documentId)
                .containsExactlyElementsOf(bm25.stream().map(SearchResult::documentId).toList());
        assertThat(result.hits().getFirst().documentId()).isEqualTo("a");
        assertThat(tfidf).extracting(SearchResult::documentId).containsExactly("a", "b", "c", "d");
        for (SearchResponse.Hit hit : result.hits()) {
            assertThat(hit.explanation()).isNotNull();
            assertThat(hit.explanation().value()).isCloseTo(hit.score(), org.assertj.core.data.Offset.offset(1e-5));
            assertThat(hit.matchedQueries()).containsExactly("keyword_full_text");
            assertThat(explanationTypes(hit.explanation())).contains("content weight", "term frequency", "inverse document frequency");
        }
        System.out.println("Comparison BM25: " + bm25);
        System.out.println("Comparison TF-IDF: " + tfidf);
        System.out.println("Comparison OpenSearch: " + result.hits().stream()
                .map(hit -> hit.documentId() + "=" + hit.score()).toList());
    }

    private static List<String> explanationTypes(SearchResponse.Explanation explanation) {
        return java.util.stream.Stream.concat(java.util.stream.Stream.of(explanation.description()),
                explanation.details().stream().flatMap(child -> explanationTypes(child).stream())).toList();
    }
}
