package com.retrieval.algorithms;

import java.util.List;
import java.util.Objects;

/** Occurrences of one term in one document, in zero-based token positions. */
public record Posting(String documentId, List<Integer> positions) {
    public Posting {
        Objects.requireNonNull(documentId, "documentId");
        if (documentId.isBlank()) {
            throw new IllegalArgumentException("documentId must not be blank");
        }
        positions = List.copyOf(positions);
        if (positions.isEmpty()) {
            throw new IllegalArgumentException("positions must not be empty");
        }
        int previous = -1;
        for (int position : positions) {
            if (position <= previous) {
                throw new IllegalArgumentException("positions must be nonnegative and strictly increasing");
            }
            previous = position;
        }
    }

    public int termFrequency() {
        return positions.size();
    }
}
