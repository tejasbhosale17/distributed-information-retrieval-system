package com.retrieval.platform.control;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.retrieval.platform.ingestion.ApiException;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;

@Component
public class OpenSearchReconciliation {
    private final String baseUrl;
    private final String alias;
    private final String username;
    private final String password;
    private final ObjectMapper json;
    private final HttpClient client;

    public OpenSearchReconciliation(ObjectMapper json,
            @Value("${control-plane.opensearch-url:${OPENSEARCH_URL:http://localhost:9200}}") String baseUrl,
            @Value("${control-plane.read-alias:documents-read}") String alias,
            @Value("${control-plane.opensearch-username:${OPENSEARCH_USERNAME:}}") String username,
            @Value("${control-plane.opensearch-password:${OPENSEARCH_PASSWORD:}}") String password) {
        this.json = json;
        this.baseUrl = safeOrigin(baseUrl);
        if (alias == null || !alias.matches("[a-z0-9][a-z0-9._-]{0,254}"))
            throw new IllegalArgumentException("Invalid control-plane read alias");
        this.alias = alias;
        this.username = username == null ? "" : username;
        this.password = password == null ? "" : password;
        if (this.username.isBlank() != this.password.isBlank())
            throw new IllegalArgumentException("OpenSearch credentials must be configured together");
        this.client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3))
                .followRedirects(HttpClient.Redirect.NEVER).build();
    }

    public Map<UUID, Long> versions(List<UUID> ids) {
        if (ids.isEmpty()) return Map.of();
        ObjectNode body = json.createObjectNode();
        body.put("size", ids.size()).put("track_total_hits", false);
        body.putArray("_source").add("documentId").add("documentVersion");
        ArrayNode values = body.putObject("query").putObject("ids").putArray("values");
        ids.forEach(id -> values.add(id.toString()));
        try {
            HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(baseUrl + "/" + alias
                            + "/_search?allow_partial_search_results=false"))
                    .timeout(Duration.ofSeconds(10)).header("Content-Type", "application/json");
            if (!username.isBlank()) {
                String credentials = username + ":" + password;
                request.header("Authorization", "Basic " + Base64.getEncoder()
                        .encodeToString(credentials.getBytes(StandardCharsets.UTF_8)));
            }
            HttpResponse<String> response = client.send(request.POST(
                    HttpRequest.BodyPublishers.ofString(json.writeValueAsString(body))).build(),
                    HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() < 200 || response.statusCode() >= 300)
                throw unavailable();
            JsonNode root = json.readTree(response.body());
            if (root.path("timed_out").asBoolean(true)
                    || root.path("_shards").path("failed").asInt(-1) != 0
                    || !root.path("hits").path("hits").isArray()) throw unavailable();
            Map<UUID, Long> result = new LinkedHashMap<>();
            for (JsonNode hit : root.path("hits").path("hits")) {
                JsonNode source = hit.path("_source");
                UUID id = UUID.fromString(source.path("documentId").asText());
                if (!source.path("documentVersion").isIntegralNumber()
                        || source.path("documentVersion").asLong() < 1
                        || !ids.contains(id)) throw unavailable();
                result.put(id, source.path("documentVersion").asLong());
            }
            return result;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw unavailable();
        } catch (IOException | RuntimeException e) {
            if (e instanceof ApiException api) throw api;
            throw unavailable();
        }
    }

    private static String safeOrigin(String value) {
        URI uri;
        try { uri = URI.create(value); }
        catch (RuntimeException e) { throw new IllegalArgumentException("Invalid OpenSearch URL"); }
        boolean loopback = "localhost".equalsIgnoreCase(uri.getHost()) || "127.0.0.1".equals(uri.getHost())
                || "::1".equals(uri.getHost()) || "[::1]".equals(uri.getHost());
        if (uri.getHost() == null || uri.getUserInfo() != null || uri.getQuery() != null
                || uri.getFragment() != null || (uri.getPath() != null && !uri.getPath().isEmpty())
                || !("https".equalsIgnoreCase(uri.getScheme())
                || ("http".equalsIgnoreCase(uri.getScheme()) && loopback)))
            throw new IllegalArgumentException("OpenSearch requires HTTPS except on loopback");
        return uri.toString().replaceAll("/+$", "");
    }

    private static ApiException unavailable() {
        return new ApiException(HttpStatus.SERVICE_UNAVAILABLE, "OPENSEARCH_UNAVAILABLE",
                "OpenSearch reconciliation dependency failed", true);
    }
}
