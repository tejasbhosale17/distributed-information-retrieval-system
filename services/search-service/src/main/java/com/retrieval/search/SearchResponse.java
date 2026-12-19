package com.retrieval.search;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.databind.JsonNode;
import java.util.List;

public record SearchResponse(String requestId, String mode, long tookMs, String cache, long total, List<Hit> hits,
        @JsonInclude(JsonInclude.Include.NON_NULL) RankingInfo ranking) {
    public SearchResponse(String requestId, String mode, long tookMs, String cache, long total, List<Hit> hits) {
        this(requestId, mode, tookMs, cache, total, hits, null);
    }
    public record RankingInfo(int rrfK, int bm25Candidates, int semanticCandidates) {}
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public record Hit(String documentId, long documentVersion, String title, String snippet, String source,
            double score, JsonNode metadata, Highlights highlights, List<String> matchedQueries, Explanation explanation) {}
    public record Highlights(List<String> title, List<String> content) {}
    public record Explanation(double value, String description, List<Explanation> details) {}
}
