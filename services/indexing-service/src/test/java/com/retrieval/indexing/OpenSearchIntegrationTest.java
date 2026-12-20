package com.retrieval.indexing;

import static org.assertj.core.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.BindMode;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

@Testcontainers(disabledWithoutDocker = true)
class OpenSearchIntegrationTest {
    @Container
    static final GenericContainer<?> OS = new GenericContainer<>(DockerImageName.parse("opensearchproject/opensearch:2.19.1"))
            .withEnv("discovery.type", "single-node")
            .withEnv("DISABLE_SECURITY_PLUGIN", "true")
            .withEnv("OPENSEARCH_JAVA_OPTS", "-Xms512m -Xmx512m")
            .withFileSystemBind(Path.of("..", "..", "infrastructure", "docker", "opensearch")
                    .toAbsolutePath().normalize().toString(), "/scripts", BindMode.READ_ONLY)
            .withExposedPorts(9200)
            .waitingFor(org.testcontainers.containers.wait.strategy.Wait.forHttp("/").forStatusCode(200))
            .withStartupTimeout(java.time.Duration.ofMinutes(3));
    private final ObjectMapper mapper = new ObjectMapper();
    private final HttpClient http = HttpClient.newHttpClient();

    @Test
    void initializerCreatesAliasesAcceptedByIndexer() throws Exception {
        var result = OS.execInContainer("sh", "-c",
                "OPENSEARCH_URL=http://localhost:9200 sh /scripts/init-opensearch.sh");
        assertThat(result.getExitCode()).as(result.getStderr()).isZero();
        String base = "http://" + OS.getHost() + ":" + OS.getMappedPort(9200);
        var properties = new IndexerProperties("topic", "dlt", 1, 3, base, "", "",
                "documents-indexer-v2", "documents-read", "documents-write", "http://localhost:9000",
                "us-east-1", "docs", "a", "b", 10000, 5, 100, 384);
        new OpenSearchIndex(mapper, properties).provision();
        assertThat(get(base + "/_alias/documents-read").path("documents-indexer-v2")
                .path("aliases").path("documents-read").path("filter"))
                .isEqualTo(mapper.readTree("{\"term\":{\"deleted\":false}}"));
    }

    @Test
    void replacesWholeDocumentAndTombstonePreventsResurrection() throws Exception {
        String base = "http://" + OS.getHost() + ":" + OS.getMappedPort(9200);
        runAgainst(base);
    }

    void runAgainst(String base) throws Exception {
        String suffix = UUID.randomUUID().toString().replace("-", "");
        String indexName = "documents-indexer-v2-test-" + suffix;
        String readAlias = "documents-read-test-" + suffix;
        String writeAlias = "documents-write-test-" + suffix;
        try {
            runAgainst(base, indexName, readAlias, writeAlias);
        } finally {
            var result = http.send(HttpRequest.newBuilder(URI.create(base + "/" + indexName))
                    .DELETE().build(), HttpResponse.BodyHandlers.ofString());
            if (result.statusCode() != 404 && (result.statusCode() < 200 || result.statusCode() >= 300))
                throw new IllegalStateException("Unable to remove temporary integration index");
        }
    }

    private void runAgainst(String base, String indexName, String readAlias, String writeAlias) throws Exception {
        var properties = new IndexerProperties("topic", "dlt", 1, 3, base, "", "", indexName,
                readAlias, writeAlias, "http://localhost:9000", "us-east-1",
                "docs", "a", "b", 10000, 5, 100, 384);
        var index = new OpenSearchIndex(mapper, properties);
        index.provision();
        index.provision();
        index.writeBatch(java.util.List.of(
                new OpenSearchIndex.Document("bulk-a", 1, mapper.createObjectNode().put("documentId", "bulk-a").put("deleted", true)),
                new OpenSearchIndex.Document("bulk-b", 1, mapper.createObjectNode().put("documentId", "bulk-b").put("deleted", true))));
        assertThat(get(base + "/" + indexName + "/_doc/bulk-a").path("_source").path("deleted").asBoolean()).isTrue();
        assertThat(get(base + "/" + indexName + "/_doc/bulk-b").path("_source").path("deleted").asBoolean()).isTrue();
        assertThat(get(base + "/" + indexName + "/_mapping").path(indexName)
                .path("mappings").path("properties").path("chunks").path("properties")
                .path("embedding").path("dimension").asInt()).isEqualTo(384);
        index.write("doc", 1, (com.fasterxml.jackson.databind.node.ObjectNode) mapper.readTree("""
                {"documentId":"doc","documentVersion":1,"deleted":false,"content":"old",
                 "chunks":[{"chunkId":"a","chunkIndex":0,"content":"old"}]}
                """));
        index.write("doc", 2, (com.fasterxml.jackson.databind.node.ObjectNode) mapper.readTree("""
                {"documentId":"doc","documentVersion":2,"deleted":false,"content":"new",
                 "chunks":[{"chunkId":"b","chunkIndex":0,"content":"new"}]}
                """));
        index.write("doc", 2, mapper.createObjectNode().put("documentId", "doc").put("deleted", true));
        index.write("doc", 1, mapper.createObjectNode().put("documentId", "doc").put("deleted", false).put("content", "stale"));
        JsonNode source = get(base + "/" + indexName + "/_doc/doc").path("_source");
        assertThat(source.path("content").asText()).isEqualTo("new");
        assertThat(source.path("chunks").get(0).path("chunkId").asText()).isEqualTo("b");
        refresh(base, indexName);
        assertThat(search(base, readAlias, "{\"query\":{\"match\":{\"content\":\"old\"}}}")).isZero();
        assertThat(search(base, readAlias, "{\"query\":{\"match\":{\"content\":\"new\"}}}")).isEqualTo(1);
        assertThat(search(base, readAlias, """
                {"query":{"nested":{"path":"chunks","query":{"match":{"chunks.content":"old"}}}}}
                """)).isZero();
        assertThat(search(base, readAlias, """
                {"query":{"nested":{"path":"chunks","query":{"match":{"chunks.content":"new"}}}}}
                """)).isEqualTo(1);
        var tombstone = mapper.createObjectNode().put("documentId", "doc").put("documentVersion", 3).put("deleted", true);
        tombstone.putArray("chunks");
        index.write("doc", 3, tombstone);
        index.write("doc", 3, mapper.createObjectNode().put("documentId", "doc").put("deleted", false).put("content", "conflict"));
        index.write("doc", 2, mapper.createObjectNode().put("documentId", "doc").put("deleted", false).put("content", "stale"));
        assertThat(get(base + "/" + indexName + "/_doc/doc").path("_source").path("deleted").asBoolean()).isTrue();
        refresh(base, indexName);
        assertThat(get(base + "/" + readAlias + "/_search").path("hits").path("total").path("value").asInt()).isZero();
        assertThat(get(base + "/" + readAlias + "/_doc/doc").path("_source").path("deleted").asBoolean()).isTrue();
        var good = mapper.createObjectNode().put("documentId", "bulk-replay-a").put("deleted", false);
        var bad = mapper.createObjectNode().put("documentId", "bulk-replay-b").put("deleted", "invalid-boolean");
        var partial = java.util.List.of(new OpenSearchIndex.Document("bulk-replay-a", 1, good),
                new OpenSearchIndex.Document("bulk-replay-b", 1, bad));
        assertThatThrownBy(() -> index.writeBatch(partial)).isInstanceOf(OpenSearchIndex.BulkItemException.class);
        var repaired = java.util.List.of(new OpenSearchIndex.Document("bulk-replay-a", 1, good),
                new OpenSearchIndex.Document("bulk-replay-b", 1,
                        mapper.createObjectNode().put("documentId", "bulk-replay-b").put("deleted", false)));
        index.writeBatch(repaired);
        assertThat(get(base + "/" + indexName + "/_doc/bulk-replay-a").path("_version").asLong()).isEqualTo(1);
        assertThat(get(base + "/" + indexName + "/_doc/bulk-replay-b").path("_version").asLong()).isEqualTo(1);
    }

    private void refresh(String base, String indexName) throws Exception {
        var result = http.send(HttpRequest.newBuilder(URI.create(base + "/" + indexName + "/_refresh"))
                .POST(HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString());
        assertThat(result.statusCode()).isEqualTo(200);
    }

    private int search(String base, String readAlias, String query) throws Exception {
        var result = http.send(HttpRequest.newBuilder(URI.create(base + "/" + readAlias + "/_search"))
                .header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(query)).build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(result.statusCode()).isEqualTo(200);
        return mapper.readTree(result.body()).path("hits").path("total").path("value").asInt();
    }

    private JsonNode get(String uri) throws Exception {
        HttpResponse<String> result = http.send(HttpRequest.newBuilder(URI.create(uri)).GET().build(), HttpResponse.BodyHandlers.ofString());
        assertThat(result.statusCode()).isEqualTo(200);
        return mapper.readTree(result.body());
    }
}
