package com.retrieval.search;

import com.fasterxml.jackson.annotation.JsonIgnore;
import jakarta.validation.Valid;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import java.util.List;

public record SearchRequest(
        @NotBlank @Size(max = 1000) String query,
        @Min(1) @Max(100) Integer size,
        @Min(0) @Max(10000) Integer from,
        @Valid Filters filters,
        Boolean highlight,
        Boolean phrase,
        Boolean explain,
        @Valid Ranking ranking,
        Mode mode) {
    public enum Mode { KEYWORD, SEMANTIC, HYBRID }
    public SearchRequest(String query, Integer size, Integer from, Filters filters, Boolean highlight,
            Boolean phrase, Boolean explain, Ranking ranking) {
        this(query, size, from, filters, highlight, phrase, explain, ranking, null);
    }
    public SearchRequest {
        if (size == null) size = 10;
        if (from == null) from = 0;
        if (highlight == null) highlight = false;
        if (phrase == null) phrase = false;
        if (explain == null) explain = false;
    }

    @AssertTrue(message = "from plus size must not exceed 10000")
    @JsonIgnore
    public boolean isWindowValid() { return (long) from + size <= 10000; }

    public record Filters(
            @Size(max = 100) List<@NotBlank @Size(max = 256) String> language,
            @Size(max = 100) List<@NotBlank @Size(max = 256) String> source,
            @Size(max = 100) List<@NotBlank @Size(max = 256) String> mimeType,
            @Size(max = 100) List<@NotBlank @Size(max = 256) String> documentId,
            @Size(max = 100) List<@NotNull @Min(1) Long> documentVersion) {}
    public record Ranking(@Min(1) Integer rrfK, @Min(1) Integer bm25Candidates,
            @Min(1) Integer semanticCandidates) {}
}
