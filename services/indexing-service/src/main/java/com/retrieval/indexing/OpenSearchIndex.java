package com.retrieval.indexing;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import jakarta.annotation.PostConstruct;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import org.springframework.stereotype.Component;

@Component
class OpenSearchIndex {
    private final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    private final ObjectMapper mapper;
    private final IndexerProperties p;
    OpenSearchIndex(ObjectMapper mapper, IndexerProperties p) {
        this.mapper = mapper;
        this.p = p;
    }

    @PostConstruct
    void provision() throws Exception {
        URI endpoint = URI.create(p.opensearchUrl());
        String scheme = endpoint.getScheme();
        String host = endpoint.getHost();
        if (host == null || endpoint.getUserInfo() != null || endpoint.getQuery() != null || endpoint.getFragment() != null
                || !("https".equalsIgnoreCase(scheme) || ("http".equalsIgnoreCase(scheme)
                && ("localhost".equalsIgnoreCase(host) || "127.0.0.1".equals(host) || "[::1]".equals(host) || "::1".equals(host)))))
            throw new IllegalArgumentException("OpenSearch requires HTTPS except on loopback");
        boolean hasUsername = p.opensearchUsername() != null && !p.opensearchUsername().isBlank();
        boolean hasPassword = p.opensearchPassword() != null && !p.opensearchPassword().isBlank();
        if (hasUsername != hasPassword || (!hasUsername && !("localhost".equalsIgnoreCase(host)
                || "127.0.0.1".equals(host) || "[::1]".equals(host) || "::1".equals(host))))
            throw new IllegalArgumentException("Non-loopback OpenSearch requires credentials");
        requireSafeName(p.index());
        requireSafeName(p.readAlias());
        requireSafeName(p.writeAlias());
        if (p.index().equals(p.readAlias()) || p.index().equals(p.writeAlias()) || p.readAlias().equals(p.writeAlias()))
            throw new IllegalArgumentException("Index and alias names must differ");
        checkAlias(p.readAlias(), true);
        checkAlias(p.writeAlias(), false);
        HttpResponse<String> found = request("GET", "/" + p.index(), null);
        if (found.statusCode() == 404) {
            HttpResponse<String> create = request("PUT", "/" + p.index(), mapping());
            if (create.statusCode() / 100 != 2
                    && !create.body().contains("resource_already_exists_exception")) {
                throw failure("create index", create);
            }
            HttpResponse<String> concurrentFound = request("GET", "/" + p.index(), null);
            if (concurrentFound.statusCode() / 100 != 2) throw failure("inspect concurrently created index", concurrentFound);
        } else if (found.statusCode() / 100 == 2) {
            JsonNode meta = mapper.readTree(found.body()).path(p.index()).path("mappings").path("_meta");
            if (!"atomic-document-v2".equals(meta.path("indexer_schema").asText())
                    || meta.path("embedding_dimension").asInt(-1) != p.embeddingDimension())
                throw new IllegalStateException("Existing physical index has incompatible mapping");
        } else throw failure("inspect index", found);
        checkAlias(p.readAlias(), true);
        checkAlias(p.writeAlias(), false);
        ObjectNode changes = mapper.createObjectNode();
        var actions = changes.putArray("actions");
        if (!aliasExists(p.readAlias())) {
            ObjectNode add = actions.addObject().putObject("add");
            add.put("index", p.index()).put("alias", p.readAlias());
            add.putObject("filter").putObject("term").put("deleted", false);
        }
        if (!aliasExists(p.writeAlias())) {
            actions.addObject().putObject("add").put("index", p.index()).put("alias", p.writeAlias()).put("is_write_index", true);
        }
        if (!actions.isEmpty()) {
            HttpResponse<String> result = request("POST", "/_aliases", mapper.writeValueAsString(changes));
            if (result.statusCode() / 100 != 2) {
                checkAlias(p.readAlias(), true);
                checkAlias(p.writeAlias(), false);
                if (!aliasExists(p.readAlias()) || !aliasExists(p.writeAlias())) {
                    throw failure("create aliases", result);
                }
            }
        }
        checkAlias(p.readAlias(), true);
        checkAlias(p.writeAlias(), false);
    }

    private boolean aliasExists(String alias) throws Exception {
        HttpResponse<String> result = request("GET", "/_alias/" + alias, null);
        if (result.statusCode() == 404) return false;
        if (result.statusCode() / 100 != 2) throw failure("inspect alias", result);
        return true;
    }

    private void checkAlias(String alias, boolean read) throws Exception {
        HttpResponse<String> result = request("GET", "/_alias/" + alias, null);
        if (result.statusCode() == 404) return;
        if (result.statusCode() / 100 != 2) throw failure("inspect alias", result);
        JsonNode aliases = mapper.readTree(result.body());
        if (aliases.size() != 1 || !aliases.has(p.index()))
            throw new IllegalStateException("Alias " + alias + " points to a different index");
        JsonNode definition = aliases.path(p.index()).path("aliases").path(alias);
        if (read && (!definition.path("filter").equals(mapper.readTree("{\"term\":{\"deleted\":false}}"))
                || definition.has("routing") || definition.has("search_routing") || definition.has("index_routing")))
            throw new IllegalStateException("Read alias has invalid tombstone filter or routing");
        if (!read && (!definition.path("is_write_index").asBoolean(false) || definition.has("filter")
                || definition.has("routing") || definition.has("search_routing") || definition.has("index_routing")))
            throw new IllegalStateException("Write alias is not an unfiltered write index");
    }

    record Document(String id, long version, int attempt, ObjectNode body) {
        Document(String id, long version, ObjectNode body) {
            this(id, version, 1, body);
        }
    }

    static final class BulkItemException extends IllegalStateException {
        private final int index;
        BulkItemException(int index, int status) {
            super("Bulk item failed at position " + index + " with HTTP " + status);
            this.index = index;
        }
        int index() { return index; }
    }

    void write(String id, long version, ObjectNode document) throws Exception {
        writeBatch(List.of(new Document(id, version, document)));
    }

    private static long externalVersion(Document document) {
        if (document.attempt() < 1 || document.attempt() > 20)
            throw new IllegalArgumentException("Invalid job attempt");
        return ((document.version() - 1L) * 21L) + document.attempt();
    }

    void writeBatch(List<Document> documents) throws Exception {
        if (documents.isEmpty()) return;
        var body = new StringBuilder();
        for (Document document : documents) {
            ObjectNode action = mapper.createObjectNode();
            action.putObject("index").put("_index", p.writeAlias()).put("_id", document.id())
                    .put("version", externalVersion(document)).put("version_type", "external");
            body.append(mapper.writeValueAsString(action)).append('\n')
                    .append(mapper.writeValueAsString(document.body())).append('\n');
        }
        HttpResponse<String> response = request("POST", "/_bulk?require_alias=true", body.toString());
        if (response.statusCode() / 100 != 2) throw failure("bulk index", response);
        JsonNode result = mapper.readTree(response.body());
        JsonNode items = result.path("items");
        if (!items.isArray() || items.size() != documents.size())
            throw new IllegalStateException("Invalid bulk response");
        for (int i = 0; i < items.size(); i++) {
            JsonNode item = items.get(i).path("index");
            if (!item.path("status").isIntegralNumber()
                    || !documents.get(i).id().equals(item.path("_id").asText()))
                throw new IllegalStateException("Invalid bulk item response at position " + i);
            int status = item.path("status").asInt();
            if (status == 409 && "version_conflict_engine_exception".equals(item.path("error").path("type").asText())) continue;
            if (status < 200 || status >= 300 || item.has("error"))
                throw new BulkItemException(i, status);
        }
    }

    private HttpResponse<String> request(String method, String path, String body) throws Exception {
        var builder = HttpRequest.newBuilder(URI.create(p.opensearchUrl().replaceAll("/+$", "") + path))
                .timeout(Duration.ofSeconds(30));
        if (p.opensearchUsername() != null && !p.opensearchUsername().isEmpty()) {
            String credentials = p.opensearchUsername() + ":" + p.opensearchPassword();
            builder.header("Authorization", "Basic " + Base64.getEncoder().encodeToString(credentials.getBytes(StandardCharsets.UTF_8)));
        }
        if (body != null) builder.header("Content-Type", path.startsWith("/_bulk") ? "application/x-ndjson" : "application/json");
        builder.method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body));
        return client.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    private static void requireSafeName(String name) {
        if (name == null || !name.matches("[a-z0-9][a-z0-9._-]{0,254}"))
            throw new IllegalArgumentException("Invalid OpenSearch name");
    }

    private static IllegalStateException failure(String action, HttpResponse<String> response) {
        return new IllegalStateException("OpenSearch " + action + " failed: HTTP " + response.statusCode() + " " + response.body());
    }

    private String mapping() {
        return """
                {"settings":{"index":{"knn":true},"analysis":{"analyzer":{"standard_multilingual":{"type":"standard"}}}},
                 "mappings":{"dynamic":"strict","_meta":{"indexer_schema":"atomic-document-v2","embedding_dimension":%d},"properties":{
                  "documentId":{"type":"keyword"},"documentVersion":{"type":"long"},
                  "title":{"type":"text","analyzer":"standard_multilingual","similarity":"BM25"},
                  "source":{"type":"keyword"},"sourceUri":{"type":"keyword","ignore_above":4096},
                  "mimeType":{"type":"keyword"},"metadata":{"type":"object","enabled":false},
                  "language":{"type":"keyword"},"contentHash":{"type":"keyword"},"deleted":{"type":"boolean"},
                  "embeddingModel":{"type":"keyword"},"embeddingModelRevision":{"type":"keyword"},
                  "embeddingDimension":{"type":"integer"},"jobAttempt":{"type":"integer"},
                  "content":{"type":"text","analyzer":"standard_multilingual","similarity":"BM25"},
                  "chunks":{"type":"nested","dynamic":"strict","properties":{
                    "chunkId":{"type":"keyword"},"chunkIndex":{"type":"integer"},
                    "content":{"type":"text","analyzer":"standard_multilingual","similarity":"BM25"},
                    "embedding":{"type":"knn_vector","dimension":%d,"method":{"name":"hnsw","space_type":"cosinesimil","engine":"lucene","parameters":{"ef_construction":128,"m":16}}}
                  }}
                 }}}
                """.formatted(p.embeddingDimension(), p.embeddingDimension());
    }
}
