package com.retrieval.algorithms;

import java.util.Objects;

public record SearchResult(String documentId, double score) {
    public SearchResult {
        Objects.requireNonNull(documentId, "documentId");
        if (documentId.isBlank() || !Double.isFinite(score) || score < 0) {
            throw new IllegalArgumentException("result requires a nonblank document ID and a finite nonnegative score");
        }
    }
}
