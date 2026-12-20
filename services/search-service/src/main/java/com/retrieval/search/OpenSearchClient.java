package com.retrieval.search;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;

@Component
class OpenSearchClient {
    private static final long MAX_RESPONSE_BYTES = 128L * 1024 * 1024;
    private final SearchProperties p;
    private final ObjectMapper mapper;
    private final HttpClient client;

    OpenSearchClient(SearchProperties p, ObjectMapper mapper) {
        this.p = p;
        this.mapper = mapper;
        this.client = HttpClient.newBuilder().connectTimeout(p.connectTimeout())
                .followRedirects(HttpClient.Redirect.NEVER).build();
    }

    ObjectNode query(SearchRequest r, boolean explain) {
        ObjectNode body = mapper.createObjectNode();
        body.put("from", r.from()).put("size", r.size()).put("track_total_hits", true).put("explain", explain);
        body.putArray("_source").add("documentId").add("documentVersion").add("title").add("source").add("metadata");
        ArrayNode sorts = body.putArray("sort");
        sorts.addObject().putObject("_score").put("order", "desc");
        sorts.addObject().putObject("documentId").put("order", "asc");
        ObjectNode bool = body.putObject("query").putObject("bool");
        ObjectNode match = bool.putArray("must").addObject().putObject("multi_match");
        match.put("query", r.query()).put("type", r.phrase() ? "phrase" : "best_fields")
                .put("_name", r.phrase() ? "keyword_phrase" : "keyword_full_text");
        match.putArray("fields").add("title^" + p.titleBoost()).add("content^" + p.contentBoost());
        addFilters(bool.putArray("filter"), r);
        if (r.highlight()) {
            ObjectNode highlight = body.putObject("highlight");
            highlight.put("encoder", "html");
            highlight.putArray("pre_tags").add("<em>");
            highlight.putArray("post_tags").add("</em>");
            ObjectNode fields = highlight.putObject("fields");
            fields.putObject("content").put("fragment_size", 150).put("number_of_fragments", 1);
            fields.putObject("title").put("number_of_fragments", 1);
        }
        return body;
    }

    private void addFilters(ArrayNode filter, SearchRequest r) {
        filter.addObject().putObject("term").put("deleted", false);
        if (r.filters() != null) {
            terms(filter, "language", r.filters().language());
            terms(filter, "source", r.filters().source());
            terms(filter, "mimeType", r.filters().mimeType());
            terms(filter, "documentId", r.filters().documentId());
            terms(filter, "documentVersion", r.filters().documentVersion());
        }
    }

    private void identityFilters(ArrayNode filter, SemanticProperties s) {
        filter.addObject().putObject("term").put("embeddingModel", s.model());
        filter.addObject().putObject("term").put("embeddingModelRevision", s.revision());
        filter.addObject().putObject("term").put("embeddingDimension", s.dimension());
    }

    ObjectNode semanticQuery(SearchRequest request, double[] vector, int candidates, SemanticProperties s) {
        ObjectNode body = mapper.createObjectNode();
        body.put("from", 0).put("size", candidates).put("track_total_hits", true);
        body.putArray("_source").add("documentId").add("documentVersion").add("title").add("source").add("metadata");
        ArrayNode sorts = body.putArray("sort");
        sorts.addObject().putObject("_score").put("order", "desc");
        sorts.addObject().putObject("documentId").put("order", "asc");
        ObjectNode root = body.putObject("query").putObject("bool");
        ArrayNode outer = root.putArray("filter");
        addFilters(outer, request);
        identityFilters(outer, s);
        ObjectNode nested = root.putArray("must").addObject().putObject("nested");
        nested.put("path", "chunks").put("score_mode", "max");
        ObjectNode knn = nested.putObject("query").putObject("knn").putObject("chunks.embedding");
        ArrayNode values = knn.putArray("vector");
        for (double value : vector) values.add(value);
        knn.put("k", candidates);
        ArrayNode filters = knn.putObject("filter").putObject("bool").putArray("filter");
        addFilters(filters, request);
        identityFilters(filters, s);
        return body;
    }

    private void terms(ArrayNode filter, String field, List<?> values) {
        if (values != null && !values.isEmpty())
            filter.addObject().putObject("terms").set(field, mapper.valueToTree(values));
    }

    SearchResponse search(SearchRequest request, boolean explain, String requestId) {
        return execute(query(request, explain), requestId, explain);
    }

    SearchResponse keywordCandidates(SearchRequest request, int candidates, SemanticProperties s, String id) {
        ObjectNode body = query(request, request.explain());
        body.put("from", 0).put("size", candidates);
        identityFilters((ArrayNode) body.at("/query/bool/filter"), s);
        return execute(body, id, request.explain());
    }

    SearchResponse semanticCandidates(SearchRequest request, double[] vector, int candidates, SemanticProperties s, String id) {
        return execute(semanticQuery(request, vector, candidates, s), id, false);
    }

    private SearchResponse execute(ObjectNode body, String requestId, boolean explain) {
        HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(p.opensearchUrl().replaceAll("/+$", "")
                        + "/" + p.readAlias() + "/_search?allow_partial_search_results=false"))
                .timeout(p.requestTimeout()).header("Content-Type", "application/json");
        if (p.username() != null && !p.username().isBlank()) {
            String credentials = p.username() + ":" + p.password();
            builder.header("Authorization", "Basic " + Base64.getEncoder().encodeToString(credentials.getBytes(StandardCharsets.UTF_8)));
        }
        try {
            HttpRequest request = builder.POST(HttpRequest.BodyPublishers.ofString(
                    mapper.writeValueAsString(body))).build();
            CompletableFuture<HttpResponse<byte[]>> pending =
                    client.sendAsync(request, info -> new LimitedBodySubscriber(MAX_RESPONSE_BYTES));
            HttpResponse<byte[]> response;
            try {
                response = pending.get(p.requestTimeout().toMillis(), TimeUnit.MILLISECONDS);
            } catch (TimeoutException e) {
                pending.cancel(true);
                throw timeout();
            } catch (InterruptedException e) {
                pending.cancel(true);
                throw e;
            }
            if (response.statusCode() < 200 || response.statusCode() >= 300) throw unavailable();
            return parse(mapper.readTree(response.body()), requestId, explain);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof HttpTimeoutException) throw timeout();
            throw unavailable();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw unavailable();
        } catch (IOException | RuntimeException e) {
            if (e instanceof DependencyException de) throw de;
            throw unavailable();
        }

    }

    private static DependencyException timeout() {
        return new DependencyException(HttpStatus.GATEWAY_TIMEOUT, "SEARCH_TIMEOUT", "Search dependency timed out");
    }

    private SearchResponse parse(JsonNode root, String id, boolean explain) {
        if (root != null && root.path("timed_out").isBoolean() && root.path("timed_out").asBoolean())
            throw new DependencyException(HttpStatus.GATEWAY_TIMEOUT, "SEARCH_TIMEOUT", "Search dependency timed out");
        if (root == null || !root.path("timed_out").isBoolean()
                || !root.path("_shards").path("failed").isIntegralNumber() || root.path("_shards").path("failed").asInt() != 0
                || root.path("terminated_early").asBoolean(false))
            throw unavailable();
        JsonNode hits = root.path("hits");
        JsonNode total = hits.path("total");
        if (!"eq".equals(total.path("relation").asText()) || !total.path("value").isIntegralNumber()
                || !root.path("took").isIntegralNumber() || !hits.path("hits").isArray())
            throw unavailable();
        List<SearchResponse.Hit> result = new ArrayList<>();
        for (JsonNode hit : hits.path("hits")) {
            JsonNode source = hit.path("_source");
            if (!source.path("documentId").isTextual() || !source.path("documentVersion").isIntegralNumber()
                    || !hit.path("_score").isNumber() || !Double.isFinite(hit.path("_score").asDouble()))
                throw unavailable();
            JsonNode highlights = hit.path("highlight");
            List<String> contentHighlights = fragments(highlights.path("content"));
            List<String> titleHighlights = fragments(highlights.path("title"));
            String snippet = !contentHighlights.isEmpty() ? contentHighlights.getFirst()
                    : !titleHighlights.isEmpty() ? titleHighlights.getFirst() : null;
            SearchResponse.Highlights returnedHighlights = contentHighlights.isEmpty() && titleHighlights.isEmpty()
                    ? null : new SearchResponse.Highlights(titleHighlights, contentHighlights);
            SearchResponse.Explanation tree = explain ? explanation(hit.path("_explanation"), 0, new int[]{0}) : null;
            List<String> matchedQueries = new ArrayList<>();
            if (explain && hit.path("matched_queries").isArray()) {
                for (JsonNode name : hit.path("matched_queries")) {
                    if (name.isTextual() && (name.asText().equals("keyword_phrase")
                            || name.asText().equals("keyword_full_text"))) matchedQueries.add(name.asText());
                }
            }
            result.add(new SearchResponse.Hit(source.path("documentId").asText(), source.path("documentVersion").asLong(),
                    text(source, "title"), snippet, text(source, "source"), hit.path("_score").asDouble(),
                    source.get("metadata"), returnedHighlights, explain ? matchedQueries : null, tree));
        }
        return new SearchResponse(id, "KEYWORD", root.path("took").asLong(), "BYPASS", total.path("value").asLong(), result);
    }

    private SearchResponse.Explanation explanation(JsonNode node, int depth, int[] count) {
        if (!node.isObject() || !node.path("value").isNumber() || !Double.isFinite(node.path("value").asDouble())
                || !node.path("details").isArray()) throw unavailable();
        List<SearchResponse.Explanation> details = new ArrayList<>();
        if (depth < 8 && count[0] < 256) {
            for (JsonNode child : node.path("details")) {
                if (++count[0] > 256) break;
                details.add(explanation(child, depth + 1, count));
            }
        }
        return new SearchResponse.Explanation(node.path("value").asDouble(), explanationType(node.path("description").asText()), details);
    }

    private static List<String> fragments(JsonNode node) {
        List<String> result = new ArrayList<>();
        if (node.isArray()) {
            for (JsonNode fragment : node) if (fragment.isTextual()) result.add(fragment.asText());
        }
        return result;
    }

    private static String explanationType(String description) {
        if (description.startsWith("weight(title:")) return "title weight";
        if (description.startsWith("weight(content:")) return "content weight";
        if (description.startsWith("idf,")) return "inverse document frequency";
        if (description.startsWith("tf,")) return "term frequency";
        if (description.startsWith("boost")) return "boost";
        if (description.startsWith("sum of:")) return "sum";
        if (description.startsWith("product of:")) return "product";
        if (description.startsWith("max of:")) return "maximum";
        return "score contribution";
    }
    private static String text(JsonNode node, String field) {
        return node.path(field).isTextual() ? node.path(field).asText() : null;
    }
    private static DependencyException unavailable() {
        return new DependencyException(HttpStatus.SERVICE_UNAVAILABLE, "SEARCH_DEPENDENCY_FAILURE", "Search dependency failed");
    }
}
